package docker

import (
	"context"
	"fmt"
	"math"
	"os"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

var errExportStorage = fmt.Errorf("%w: cannot attest stopped XFS data", backend.ErrInvalidState)

// The outer owner excludes namespace changes and physical aliases for
// the whole set. Only the selected directory and marker stay open for
// the command. No path or project number comes from the peer.
type retainedReservation struct {
	retainedManager *xfsVolumeManager
	reservedRoots   *managedVolumeReservation
	inspectGrant    func(context.Context) error
}

type retainedFiles struct {
	filesLock        sync.Mutex
	stoppedDirectory *os.File
	stoppedMarker    *os.File
	lastStoppedRead  retainedObservation
	stoppedReadErr   error
}

type retainedObservation struct {
	retainedIdentity fsidentity.Identity
	sourceMarker     uint64
	sourceQuota      linuxProjectQuota
}

// A heldExport exists only inside the storage callback, after every
// volume passed the stopped measurement. It cannot activate a copy.
type heldExport struct {
	selectedSource    plannedInstance
	sourceFiles       *retainedFiles
	sourceFacts       retainedObservation
	sourceReservation *retainedReservation
}

func (p *retainedFiles) releaseSourceFiles() {
	p.filesLock.Lock()
	defer p.filesLock.Unlock()
	if p.stoppedMarker != nil {
		_ = p.stoppedMarker.Close()
		p.stoppedMarker = nil
	}
	if p.stoppedDirectory != nil {
		_ = p.stoppedDirectory.Close()
		p.stoppedDirectory = nil
	}
}

// Admission checks account for previous tombstones independently.
// A tombstone for an older incarnation may share a name but must never
// share the live project. Verify both directions of the current map.
func (x *xfsVolumeManager) sourceProject(name managedVolumeName, parent fsidentity.Identity) (uint32, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	raw := name.value()
	id, ok, err := x.mappedProjectIDLocked(raw)
	if err != nil || !ok || id == math.MaxUint32 || !x.scannedVolumeRoot.Equal(parent) || x.scannedVolumeMount == 0 {
		return 0, errExportStorage
	}
	_, staged := x.durableStages[raw]
	_, recovered := x.recoveredStages[raw]
	_, deleting := x.durableTombstones[id]
	_, tombstone := x.recoveredTombstones[id]
	_, held := x.deleteHolds[id]
	if staged || recovered || deleting || tombstone || held {
		return 0, errExportStorage
	}
	for other, mapped := range x.volumeToID {
		if mapped == id && other != raw {
			return 0, errExportStorage
		}
	}
	for _, n := range x.importNames {
		if n.importID == id {
			return 0, errExportStorage
		}
	}
	for _, n := range x.liveImports {
		if n.importID == id {
			return 0, errExportStorage
		}
	}
	return id, nil
}

// The namespace reservation can legitimately record an absent directory
// for a create. Export requires the whole planned set to exist, with a
// distinct physical lock for every name, before measuring even one root.
func (r *managedVolumeReservation) coversRetainedVolumes(volumes []migrationVolume) bool {
	if !r.stillReserved() || len(volumes) == 0 || len(r.identities) != len(volumes) {
		return false
	}
	set := r.reservation
	if set.owner == nil || len(set.ids) != len(volumes) || len(set.entries) != len(volumes) {
		return false
	}
	remaining := make(map[fsidentity.Identity]struct{}, len(volumes))
	for _, id := range set.ids {
		if !id.Valid() || set.entries[id] == nil {
			return false
		}
		remaining[id] = struct{}{}
	}
	for _, volume := range volumes {
		id := r.identities[volume.retainedInstanceName]
		if _, ok := remaining[id]; !ok {
			return false
		}
		delete(remaining, id)
	}
	return r.stillReserved()
}

func (r *retainedReservation) openSourceFiles(name managedVolumeName, pinnedParent *os.File) (*retainedFiles, error) {
	if r == nil || !r.reservedRoots.stillReserved() || r.retainedManager == nil || pinnedParent == nil ||
		r.reservedRoots.reservation.entries[r.reservedRoots.identities[name]] == nil || r.retainedManager.VerifyIdentityRoot() != nil {
		return nil, errExportStorage
	}
	d, err := r.reservedRoots.openRoot(name, name.hostPath(r.retainedManager.dataPath))
	if err != nil {
		return nil, errExportStorage
	}
	defer func() { _ = d.Close() }()
	dir, err := d.OpenSelf()
	if err != nil {
		return nil, errExportStorage
	}
	files := &retainedFiles{stoppedDirectory: dir}
	if !r.retainedManager.sameTransferMount(pinnedParent, dir) {
		files.releaseSourceFiles()
		return nil, errExportStorage
	}
	st, err := importEntryStat(dir, projectIDFile)
	if err != nil || st.Mode != unix.S_IFREG|0o600 || st.Nlink != 1 || st.Uid != uint32(os.Geteuid()) {
		files.releaseSourceFiles()
		return nil, errExportStorage
	}
	fd, err := unix.Openat2(int(dir.Fd()), projectIDFile, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_NOCTTY | unix.O_NOATIME,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		files.releaseSourceFiles()
		return nil, errExportStorage
	}
	files.stoppedMarker = os.NewFile(uintptr(fd), "retained project marker")
	var opened unix.Stat_t
	if unix.Fstat(fd, &opened) != nil || opened.Dev != st.Dev || opened.Ino != st.Ino || d.VerifyPath() != nil ||
		!r.retainedManager.sameTransferMount(pinnedParent, files.stoppedDirectory, files.stoppedMarker) {
		files.releaseSourceFiles()
		return nil, errExportStorage
	}
	return files, nil
}

// The source's limits can differ from the booked destination limits.
// Require an accountable non-realtime project. Compare counts before
// multiplying so no kernel value can wrap into a plausible byte count.
func (q linuxProjectQuota) stoppedUsage(v migrationVolume) (int64, error) {
	if !q.forProject(q.id) || q.inodeCount < 2 || q.realtimeCount != 0 ||
		q.blockHard == 0 || q.inodeHard == 0 || q.blockCount > q.blockHard || q.inodeCount > q.inodeHard ||
		v.bookedInodes < 2 || v.bookedDiskBytes <= 0 {
		return 0, errExportStorage
	}
	if q.inodeCount > uint64(v.bookedInodes) || q.blockCount > math.MaxInt64/xfsQuotaBasicBlock {
		return 0, backend.ErrDemoteDataExceedsTier
	}
	return int64(q.blockCount * xfsQuotaBasicBlock), nil
}

// The same project may shrink as XFS reclaims an unlinked file.
// Neither count may rise, even if both stay under the initial fit.
func (next retainedObservation) followsStoppedRead(prior retainedObservation) bool {
	if next.sourceQuota.blockCount > prior.sourceQuota.blockCount ||
		next.sourceQuota.inodeCount > prior.sourceQuota.inodeCount {
		return false
	}
	next.sourceQuota.blockCount = prior.sourceQuota.blockCount
	next.sourceQuota.inodeCount = prior.sourceQuota.inodeCount
	return next == prior
}

// Serialize raw descriptor operations against callback return. Check
// the current namespace through a mount-confined lookup. A same-device
// bind can preserve the inode numbers of both pinned files.
func (r *retainedReservation) inspectSourceFiles(ctx context.Context, v migrationVolume, files *retainedFiles, original *retainedObservation, pinnedParent *os.File) (retainedObservation, error) {
	var none retainedObservation
	if files == nil {
		return none, errExportStorage
	}
	files.filesLock.Lock()
	defer files.filesLock.Unlock()
	if files.stoppedReadErr != nil {
		return none, files.stoppedReadErr
	}
	// Only a complete observation keeps the borrow usable. Leave all
	// copies retired on an error or panic, with both handles still
	// pinned until the owner returns.
	files.stoppedReadErr = errExportStorage
	if r == nil || r.retainedManager == nil || r.reservedRoots == nil || util.IsNilInterface(ctx) ||
		(original == nil && pinnedParent == nil) {
		return none, errExportStorage
	}
	name := v.retainedInstanceName
	x := r.retainedManager
	owned := r.reservedRoots
	dir, marker := files.stoppedDirectory, files.stoppedMarker
	if dir == nil || marker == nil || !owned.stillReserved() || x.VerifyIdentityRoot() != nil {
		return none, errExportStorage
	}
	// A cancellation can race release or the quota read. Preserve
	// cancellation only while this observation still has custody.
	status := func() error {
		err := ctx.Err()
		if !owned.stillReserved() {
			return errExportStorage
		}
		return err
	}
	if err := status(); err != nil {
		return none, err
	}
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return none, errExportStorage
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()
	device, err := x.openTransferDevice(root, parent)
	if err != nil {
		return none, errExportStorage
	}
	defer func() { _ = device.Close() }()
	entry, err := parseStoragePathComponent(name.value())
	if err != nil {
		return none, errExportStorage
	}
	id, err := x.sourceProject(name, parent.Identity())
	if err != nil {
		return none, err
	}
	identity := owned.identities[name]
	st, err := importEntryStat(device, entry)
	var pinned unix.Stat_t
	if err != nil || !ownedImportRoot(st, parent.Identity().Device) || !identity.Valid() ||
		owned.reservation.entries[identity] == nil || st.Dev != identity.Device || st.Ino != identity.Inode ||
		unix.Fstat(int(dir.Fd()), &pinned) != nil || pinned.Dev != st.Dev || pinned.Ino != st.Ino {
		return none, errExportStorage
	}
	attr, err := readXFSProjectAttributes(dir)
	if err != nil || attr.ProjectID != id || attr.XFlags&(linuxFSXFlagProjInherit|linuxRTInherit) != linuxFSXFlagProjInherit {
		return none, errExportStorage
	}
	ino, err := checkProjectMarker(dir, identity, marker, id)
	if err != nil || !containsProjectID(marker, id) {
		return none, errExportStorage
	}
	q, err := readImportQuota(ctx, dir, id)
	if err != nil {
		if stopped := status(); stopped != nil {
			return none, stopped
		}
		return none, errExportStorage
	}
	current, err := x.sourceProject(name, parent.Identity())
	var sameMount bool
	if pinnedParent != nil {
		sameMount = x.sameTransferMount(pinnedParent, device, dir, marker)
	} else {
		sameMount = x.sameTransferMount(device, dir, marker)
	}
	if err != nil || current != id || parent.VerifyPath() != nil || x.VerifyIdentityRoot() != nil || !sameMount {
		return none, errExportStorage
	}
	if err := status(); err != nil {
		return none, err
	}
	// All copies of heldExport share these exact files. Advance the
	// ceiling inside the same critical section as the quota read.
	got := retainedObservation{retainedIdentity: identity, sourceMarker: ino, sourceQuota: q}
	if original == nil {
		// Only the first measurement can report a tier refusal to the
		// fit checker. A recheck must carry the original observation.
		if files.lastStoppedRead.sourceMarker != 0 {
			return none, errExportStorage
		}
	} else if _, err := q.stoppedUsage(v); err != nil ||
		!got.followsStoppedRead(*original) || !got.followsStoppedRead(files.lastStoppedRead) {
		return none, errExportStorage
	}
	files.lastStoppedRead = got
	files.stoppedReadErr = nil
	return got, nil
}

func (h heldExport) recheckSourceFiles(ctx context.Context) error {
	v := h.selectedSource.instanceVolume
	_, err := h.sourceReservation.inspectSourceFiles(ctx, v, h.sourceFiles, &h.sourceFacts, nil)
	return err
}

func (r *retainedReservation) measureSource(ctx context.Context, plan transferPlan, t migration.Transfer, use func(heldExport) error) error {
	if r == nil || r.retainedManager == nil || !r.reservedRoots.stillReserved() || r.inspectGrant == nil ||
		util.IsNilInterface(ctx) || use == nil {
		return errExportStorage
	}
	selected, err := plan.selectInstance(t)
	if err != nil {
		return err
	}
	volumes := plan.plannedLayout.volumes()
	if !r.reservedRoots.coversRetainedVolumes(volumes) {
		return errExportStorage
	}
	// Pin the parent directory before the first volume so a bind mount
	// between volumes cannot shift the starting mount before the
	// selected volume is opened. Close it once the selected pins take over.
	pinnedParent, err := r.retainedManager.pinTransferParent()
	if err != nil {
		return err
	}
	closeParent := func() {
		if pinnedParent != nil {
			_ = pinnedParent.Close()
			pinnedParent = nil
		}
	}
	defer closeParent()
	var chosen *retainedFiles
	defer func() {
		if chosen != nil {
			chosen.releaseSourceFiles()
		}
	}()
	var facts retainedObservation
	var lost error
	n := 0
	fit, err := plan.plannedLayout.measureStopped(ctx, func(ctx context.Context, raw string) (int64, error) {
		if n >= len(volumes) || raw != volumes[n].retainedInstanceName.value() {
			return 0, errExportStorage
		}
		v := volumes[n]
		n++
		lost = r.inspectGrant(ctx)
		if !r.reservedRoots.stillReserved() {
			lost = errExportStorage
		}
		if lost != nil {
			return 0, lost
		}
		files, err := r.openSourceFiles(v.retainedInstanceName, pinnedParent)
		if err != nil {
			return 0, err
		}
		if n == t.Volume {
			chosen = files
		} else {
			defer files.releaseSourceFiles()
		}
		current, err := r.inspectSourceFiles(ctx, v, files, nil, pinnedParent)
		if err != nil {
			return 0, err
		}
		if n == t.Volume {
			facts = current
		}
		return current.sourceQuota.stoppedUsage(v)
	})
	// A release during an observation is a loss of custody, even if
	// the fit checker sanitized the read error for a smaller tier.
	if !r.reservedRoots.stillReserved() {
		return errExportStorage
	}
	if lost != nil {
		return lost
	}
	if err != nil {
		return err
	}
	if n != len(volumes) || chosen == nil || fit.stoppedLayout != plan.plannedLayout.layoutDigest {
		return errExportStorage
	}
	h := heldExport{selectedSource: selected, sourceFiles: chosen, sourceFacts: facts, sourceReservation: r}
	if err := h.recheckSourceFiles(ctx); err != nil {
		return err
	}
	err = r.inspectGrant(ctx)
	if !r.reservedRoots.stillReserved() {
		return errExportStorage
	}
	if err != nil {
		return err
	}
	if !r.retainedManager.sameTransferMount(pinnedParent) {
		return errExportStorage
	}
	closeParent()
	return use(h)
}
