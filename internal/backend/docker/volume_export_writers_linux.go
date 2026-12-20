package docker

import (
	"context"
	"path/filepath"

	"github.com/moby/sys/mountinfo"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/util"
)

// Preserve both names. A bind established while the lease was live
// can still reference the retained directory after its name changed.
type retainedWriterRoot struct {
	retainedPath  string
	canonicalPath string
	physicalRoot  fsidentity.Identity
}

func (v retainedWriterRoot) writerOverlaps(source string) bool {
	return pathContains(v.retainedPath, source) || pathContains(source, v.retainedPath) ||
		pathContains(v.canonicalPath, source) || pathContains(source, v.canonicalPath)
}
func (v retainedWriterRoot) writerPath() string                  { return v.retainedPath }
func (v retainedWriterRoot) writerIdentity() fsidentity.Identity { return v.physicalRoot }

type writerInventory struct {
	rootsByName map[string]retainedWriterRoot
	physicalIDs map[string]fsidentity.Identity
	lease       string
	dataMount   transferMountID
	dataDevice  uint64
}

// A listed source can be a directory or a single file. Match all
// three fields across the writable path's ancestor checks.
type writerMountIdentity struct {
	device  uint64
	mountID transferMountID
	inode   uint64
}

func inspectWriterMount(path string) (writerMountIdentity, error) {
	var none writerMountIdentity
	if !filepath.IsAbs(path) {
		return none, errExportStorage
	}
	// Refuse links in every component, including the leaf.
	fd, err := unix.Openat2(unix.AT_FDCWD, path, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return none, errExportStorage
	}
	defer func() { _ = unix.Close(fd) }()
	var st unix.Statx_t
	if unix.Statx(fd, "", unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BASIC_STATS|transferMountMask, &st) != nil ||
		st.Mask&unix.STATX_INO == 0 || st.Ino == 0 {
		return none, errExportStorage
	}
	mountID := mountIDFromStatx(st)
	if !mountID.valid() {
		return none, errExportStorage
	}
	return writerMountIdentity{device: unix.Mkdev(st.Dev_major, st.Dev_minor), mountID: mountID, inode: st.Ino}, nil
}

func (r *retainedReservation) writerInventory(lease string) (writerInventory, error) {
	var none writerInventory
	if r == nil || lease == "" {
		return none, errExportStorage
	}
	x, owned := r.retainedManager, r.reservedRoots
	if x == nil || owned == nil || owned.reservation == nil || owned.reservation.lifetime == nil ||
		owned.reservation.lifetime.released.Load() || len(owned.identities) == 0 || len(owned.identities) != len(owned.reservation.ids) {
		return none, errExportStorage
	}
	data, err := inspectWriterMount(x.dataPath)
	if err != nil || x.VerifyIdentityRoot() != nil {
		return none, errExportStorage
	}
	x.mu.Lock()
	scannedRoot := x.scannedVolumeRoot
	scannedMount := x.scannedVolumeMount
	x.mu.Unlock()
	if !scannedRoot.Valid() || !scannedMount.valid() ||
		data.device != scannedRoot.Device || data.inode != scannedRoot.Inode || data.mountID != scannedMount {
		return none, errExportStorage
	}
	w := writerInventory{
		rootsByName: make(map[string]retainedWriterRoot, len(owned.identities)),
		physicalIDs: make(map[string]fsidentity.Identity, len(owned.identities)),
		lease:       lease, dataDevice: data.device, dataMount: data.mountID,
	}
	for name, id := range owned.identities {
		raw := name.value()
		canonical, err := parseManagedVolumeName(canonicalFromRetained(raw))
		if err != nil || retainedName(canonical.value()) != raw || managedVolumeLeaseUUID(name) != lease ||
			!id.Valid() || id.Device != data.device || owned.reservation.entries[id] == nil {
			return none, errExportStorage
		}
		w.physicalIDs[raw] = id
		w.rootsByName[raw] = retainedWriterRoot{
			retainedPath: name.hostPath(x.dataPath), canonicalPath: canonical.hostPath(x.dataPath), physicalRoot: id,
		}
	}
	return w, nil
}

// Reuse the launch checks for writable ancestors and physical root
// aliases without trusting a managed tenant's path tail. A nested
// bind can also hide its original path and parent inode.
func (w writerInventory) checkWriters(ctx context.Context, writers []ContainerInfo) error {
	if util.IsNilInterface(ctx) || len(w.rootsByName) == 0 || w.lease == "" || !w.dataMount.valid() || w.dataDevice == 0 {
		return errExportStorage
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// A recursive bind can also include a mount beneath the advertised
	// source. The source inode alone cannot exclude that case.
	mounts, err := mountinfo.GetMounts(func(m *mountinfo.Info) (bool, bool) {
		return m.Major != int(unix.Major(w.dataDevice)) || m.Minor != int(unix.Minor(w.dataDevice)), false
	})
	if err != nil || len(mounts) == 0 {
		return errExportStorage
	}
	for _, writer := range writers {
		if err := ctx.Err(); err != nil {
			return err
		}
		if writer.LeaseUUID == w.lease || writer.ContainerID == "" {
			return errExportStorage
		}
		for _, m := range writer.Mounts {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := w.checkWriterMount(writer.LeaseUUID, m, mounts); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (w writerInventory) checkWriterMount(lease string, m ContainerMount, mounts []*mountinfo.Info) error {
	if m.Type == "tmpfs" {
		return nil
	}
	if (m.Type != "bind" && m.Type != "volume") || !filepath.IsAbs(m.Source) || filepath.Clean(m.Source) != m.Source {
		return errExportStorage
	}
	source := volumeWriterMountEvidence(lease, m.Source)
	// Refuse links before the launch classifier can open a target.
	// After rename the reported path may resolve outside both roots
	// while a bind still reaches retained data.
	before, err := inspectWriterMount(source)
	if err != nil {
		return errExportStorage
	}
	if m.ReadOnly {
		// Docker reports only the root flag. A child may still be writable.
		if w.formerSource(source) {
			return errExportStorage
		}
	} else {
		if before.device == w.dataDevice && before.mountID != w.dataMount {
			return errExportStorage
		}
		affected, err := protectedVolumesAffectSource(w.rootsByName, source)
		if err != nil || affected {
			return errExportStorage
		}
		after, err := inspectWriterMount(source)
		if err != nil || after != before {
			return errExportStorage
		}
	}
	for _, child := range mounts {
		if !filepath.IsAbs(child.Mountpoint) {
			return errExportStorage
		}
		if pathContains(source, child.Mountpoint) && (!m.ReadOnly || filepath.Clean(child.Mountpoint) != source) {
			return errExportStorage
		}
	}
	return nil
}

// The mount table follows a renamed directory. Docker can still
// report its previous name, even after a new directory replaces it.
func (w writerInventory) formerSource(path string) bool {
	for _, v := range w.rootsByName {
		if pathContains(v.canonicalPath, path) {
			return true
		}
	}
	return false
}
