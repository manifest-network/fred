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
	dataMount   uint64
	dataDevice  uint64
}

func inspectWriterMount(path string) (uint64, uint64, error) {
	if !filepath.IsAbs(path) {
		return 0, 0, errExportStorage
	}
	// A previously resolved component may have become a link. Inspect
	// the classified path without following replacements at any depth.
	fd, err := unix.Openat2(unix.AT_FDCWD, path, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return 0, 0, errExportStorage
	}
	defer func() { _ = unix.Close(fd) }()
	var st unix.Statx_t
	if unix.Statx(fd, "", unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BASIC_STATS|unix.STATX_MNT_ID, &st) != nil ||
		st.Mask&unix.STATX_MNT_ID == 0 || st.Mnt_id == 0 {
		return 0, 0, errExportStorage
	}
	return unix.Mkdev(st.Dev_major, st.Dev_minor), st.Mnt_id, nil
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
	device, mount, err := inspectWriterMount(x.dataPath)
	if err != nil || x.VerifyIdentityRoot() != nil {
		return none, errExportStorage
	}
	w := writerInventory{
		rootsByName: make(map[string]retainedWriterRoot, len(owned.identities)),
		physicalIDs: make(map[string]fsidentity.Identity, len(owned.identities)),
		lease:       lease, dataDevice: device, dataMount: mount,
	}
	for name, id := range owned.identities {
		raw := name.value()
		canonical, err := parseManagedVolumeName(canonicalFromRetained(raw))
		if err != nil || retainedName(canonical.value()) != raw || managedVolumeLeaseUUID(name) != lease ||
			!id.Valid() || id.Device != device || owned.reservation.entries[id] == nil {
			return none, errExportStorage
		}
		w.physicalIDs[raw] = id
		w.rootsByName[raw] = retainedWriterRoot{
			retainedPath: name.hostPath(x.dataPath), canonicalPath: canonical.hostPath(x.dataPath), physicalRoot: id,
		}
	}
	return w, nil
}

// The ordinary launch classifier handles ancestors, physical root
// aliases and links without trusting a managed tenant's path tail.
// Additionally refuse unresolved sources and other mounts of this
// filesystem. A bind of a nested directory can hide both the original
// path and its parent inode from a path walk.
func (w writerInventory) checkWriters(ctx context.Context, writers []ContainerInfo) error {
	if util.IsNilInterface(ctx) || len(w.rootsByName) == 0 || w.lease == "" || w.dataMount == 0 || w.dataDevice == 0 {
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
	if m.Type != "bind" && m.Type != "volume" {
		return errExportStorage
	}
	source := volumeWriterMountEvidence(lease, m.Source)
	if !filepath.IsAbs(source) {
		return errExportStorage
	}
	var resolved string
	var err error
	if m.ReadOnly {
		// The root itself may overlap. The Docker list does not prove
		// that descendants of a recursive bind are also read-only.
		if w.formerSource(source) {
			return errExportStorage
		}
		resolved, err = filepath.EvalSymlinks(source)
		if err != nil || w.formerSource(resolved) {
			return errExportStorage
		}
	} else {
		var affected bool
		resolved, affected, err = classifyWriterSource(w.rootsByName, source)
		if err != nil || affected || resolved == "" {
			return errExportStorage
		}
	}
	dev, mount, err := inspectWriterMount(resolved)
	if err != nil || (!m.ReadOnly && dev == w.dataDevice && mount != w.dataMount) {
		return errExportStorage
	}
	for _, child := range mounts {
		if !filepath.IsAbs(child.Mountpoint) {
			return errExportStorage
		}
		if pathContains(resolved, child.Mountpoint) && (!m.ReadOnly || filepath.Clean(child.Mountpoint) != resolved) {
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
