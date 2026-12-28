package docker

import (
	"context"
	"os"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// One setup attempt owns both read handles until the receiving action
// returns. Close them on every path, including a failed postcheck.
// Holding both inodes excludes reuse of either number in this interval.
type importFiles struct {
	pinLock       sync.Mutex
	pinsReturned  bool
	heldDirectory *os.File
	heldMarker    *os.File
}

// Only the outer storage bracket can lend a check to the receiver.
// The independent claim, session and command checks still apply.
type heldImport struct {
	setupFacts    freshImport
	observeImport func(context.Context, importContents) error
	holdDelivery  func(context.Context) (func(), error)
}

type importContents uint8

const (
	importEmpty importContents = iota + 1
	importDelivered
)

// One journal owns every observation and comparison for the same store.
// The storage adapter cannot open a transaction, reserve capacity or
// advance the transfer through this interface.
type recordedJournal interface {
	CheckRecordedImport(context.Context, shared.RecordedImport) (migration.Transfer, error)
	CheckRecordedStage(context.Context, shared.RecordedImport, shared.RecordedStageFacts) error
	RecheckRecordedImport(context.Context, shared.RecordedReader, *os.File, *os.File, shared.StageLayout, func(context.Context) error) (shared.RecordedComparison, error)
	RecheckRecordedSet(context.Context, shared.RecordedReader, func(context.Context, shared.RecordedReader) (shared.RecordedComparison, error)) error
}

type storageInspection struct {
	stageJournal   recordedJournal
	stagePeer      migration.Peer
	stageManager   *xfsVolumeManager
	refreshBackend func(context.Context) error
	stillLocal     func(context.Context) error
}

// Recheck both the setup token and the storage bracket. No caller
// supplies a path, project, file handle, target list or quota limit.
func (h heldImport) CheckEmptyImport(ctx context.Context, pin shared.StagePin) error {
	return h.inspectStorage(ctx, pin, importEmpty)
}

func (h heldImport) CheckDeliveredImport(ctx context.Context, pin shared.StagePin) error {
	return h.inspectStorage(ctx, pin, importDelivered)
}

func (h heldImport) HoldDeliveredImport(ctx context.Context, pin shared.StagePin) (func(), error) {
	if util.IsNilInterface(ctx) || h.holdDelivery == nil || pin == (shared.StagePin{}) || pin != h.setupFacts.stageBinding {
		return nil, errImportSetup
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return h.holdDelivery(ctx)
}

func (h heldImport) inspectStorage(ctx context.Context, pin shared.StagePin, phase importContents) error {
	var zero shared.StagePin
	if util.IsNilInterface(ctx) || h.observeImport == nil || pin == zero || pin != h.setupFacts.stageBinding {
		return errImportSetup
	}
	return h.observeImport(ctx, phase)
}

func (v storageInspection) checkHeldImport(ctx context.Context, selected plannedInstance, stage freshImport, files *importFiles, phase importContents) error {
	if util.IsNilInterface(ctx) || v.refreshBackend == nil || v.stillLocal == nil {
		return errImportSetup
	}
	return files.whilePinned(func() error {
		return v.inspectLockedImport(ctx, selected, stage, files, phase)
	})
}

// Call only inside whilePinned. The sync path holds the same lock
// across all four operations, including their storage rechecks.
func (v storageInspection) inspectLockedImport(ctx context.Context, selected plannedInstance, stage freshImport, files *importFiles, phase importContents) error {
	if err := v.stillLocal(ctx); err != nil {
		return err
	}
	if err := v.refreshBackend(ctx); err != nil {
		return err
	}
	if err := v.stageManager.inspectPinnedImport(ctx, selected, stage, files, phase); err != nil {
		return err
	}
	return v.stillLocal(ctx)
}

// A copy may outlive the receiving callback. Serialize its raw XFS
// descriptor checks against close so fd reuse cannot change the target.
func (p *importFiles) whilePinned(check func() error) error {
	if p == nil || check == nil {
		return errImportSetup
	}
	p.pinLock.Lock()
	defer p.pinLock.Unlock()
	if p.pinsReturned || p.heldDirectory == nil || p.heldMarker == nil {
		return errImportSetup
	}
	return check()
}

// A commit never queues behind another pin user. A competing caller
// can retry with the original comparison. Close still joins an active
// check, including a transaction that is waiting on the journal.
func (p *importFiles) holdForJournal(check func() error) (release func(), err error) {
	if p == nil || check == nil || !p.pinLock.TryLock() {
		return nil, errImportSetup
	}
	defer func() {
		if release == nil {
			p.pinLock.Unlock()
		}
	}()
	if p.pinsReturned || p.heldDirectory == nil || p.heldMarker == nil {
		return nil, errImportSetup
	}
	if err := check(); err != nil {
		return nil, err
	}
	// A copied release belongs to this hold only. Replaying it must
	// never unlock the next journal holder.
	return sync.OnceFunc(p.pinLock.Unlock), nil
}

func (p *importFiles) unusedImportFiles() bool {
	if p == nil {
		return false
	}
	p.pinLock.Lock()
	defer p.pinLock.Unlock()
	return !p.pinsReturned && p.heldDirectory == nil && p.heldMarker == nil
}

func (p *importFiles) releaseImportFiles() {
	if p == nil {
		return
	}
	p.pinLock.Lock()
	defer p.pinLock.Unlock()
	if p.pinsReturned {
		return
	}
	p.pinsReturned = true
	if p.heldMarker != nil {
		_ = p.heldMarker.Close()
	}
	if p.heldDirectory != nil {
		_ = p.heldDirectory.Close()
	}
}

// Take independent read references while both the original directory and
// the marker writer are open. No writable file passes to the receiver.
// The owner closes even a partial result if the second open fails.
func (a *allocatedImport) holdCreatedImport(writer *os.File) error {
	p := a.stageWork.pendingFiles
	if !p.unusedImportFiles() {
		return errImportSetup
	}
	ino, err := a.pinnedImportMarker(writer)
	if err != nil {
		return err
	}
	p.heldDirectory, err = a.allocatedRoot.Open(".")
	if err != nil {
		return err
	}
	var root unix.Stat_t
	if unix.Fstat(int(p.heldDirectory.Fd()), &root) != nil || root.Dev != a.allocatedIdentity.Device || root.Ino != a.allocatedIdentity.Inode {
		return errImportSetup
	}
	fd, err := unix.Openat2(int(p.heldDirectory.Fd()), projectIDFile, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_NOCTTY,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return err
	}
	p.heldMarker = os.NewFile(uintptr(fd), "private import marker")
	got, err := a.pinnedImportMarker(p.heldMarker)
	if err != nil || got != ino {
		return errImportSetup
	}
	return nil
}

// Reconcile the path, the still-open objects and the project after
// attestation. A bind mount can preserve device and inode, so use
// mount-confined lookups even with continuous pins.
func (x *xfsVolumeManager) confirmFreshImport(ctx context.Context, selected plannedInstance, stage freshImport, files *importFiles) error {
	return x.inspectPinnedImport(ctx, selected, stage, files, importEmpty)
}

func (x *xfsVolumeManager) inspectPinnedImport(ctx context.Context, selected plannedInstance, stage freshImport, files *importFiles, phase importContents) error {
	if x == nil || util.IsNilInterface(ctx) {
		return errImportSetup
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if x.checkLiveImport(selected, stage.freshName) != nil {
		return errImportSetup
	}
	id := importIdentity{directoryName: stage.freshName, directoryID: stage.freshRoot, importMarkerInode: stage.freshMarker}
	if err := x.inspectImportObjects(ctx, selected, id, files, phase); err != nil {
		return err
	}
	if err := x.checkLiveImport(selected, stage.freshName); err != nil {
		return err
	}
	return ctx.Err()
}

// A pair of filesystem identities carries no setup receipt or worker
// authority. Recovery shares the object checks without minting freshImport.
type importIdentity struct {
	directoryName     xfsImportName
	directoryID       fsidentity.Identity
	importMarkerInode uint64
}

func (x *xfsVolumeManager) inspectImportObjects(ctx context.Context, selected plannedInstance, id importIdentity, files *importFiles, phase importContents) error {
	if x == nil || util.IsNilInterface(ctx) || files == nil || files.heldDirectory == nil || files.heldMarker == nil ||
		!id.directoryID.Valid() || id.importMarkerInode == 0 {
		return errImportSetup
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n := id.directoryName
	if x.VerifyIdentityRoot() != nil {
		return errImportSetup
	}
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()
	x.mu.Lock()
	scanned := x.scannedVolumeRoot.Equal(parent.Identity()) && x.scannedVolumeMount != 0
	x.mu.Unlock()
	if !scanned || parent.VerifyPath() != nil {
		return errImportSetup
	}
	dir, err := x.openTransferDevice(root, parent)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	if !x.sameTransferMount(dir, files.heldDirectory, files.heldMarker) {
		return errImportSetup
	}
	st, err := importEntryStat(dir, n.importEntry)
	var pinned unix.Stat_t
	if err != nil || !ownedImportRoot(st, parent.Identity().Device) ||
		st.Dev != id.directoryID.Device || st.Ino != id.directoryID.Inode ||
		unix.Fstat(int(files.heldDirectory.Fd()), &pinned) != nil || pinned.Dev != st.Dev || pinned.Ino != st.Ino {
		return errImportSetup
	}
	attr, err := readXFSProjectAttributes(files.heldDirectory)
	if err != nil || attr.ProjectID != n.importID || attr.XFlags&(linuxFSXFlagProjInherit|linuxRTInherit) != linuxFSXFlagProjInherit {
		return errImportSetup
	}
	marker, err := n.confirmImportMarker(files.heldDirectory, id.directoryID, files.heldMarker)
	if err != nil || marker != id.importMarkerInode || !containsProjectID(files.heldMarker, n.importID) {
		return errImportSetup
	}
	row, err := readImportQuota(ctx, files.heldDirectory, n.importID)
	if err != nil {
		return err
	}
	if err := selected.checkImportQuota(n.importID, row); err != nil {
		return err
	}
	switch phase {
	case importEmpty:
		if st.Nlink != 2 || row.inodeCount != 2 {
			return errImportQuota
		}
		if err := checkImportEntries(files.heldDirectory, projectIDFile); err != nil {
			return err
		}
	case importDelivered:
		// Every durable instance has at least one top-level directory.
		// The independent reader still checks every name and digest.
		if st.Nlink < 3 || row.inodeCount < 3 {
			return errImportQuota
		}
	default:
		return errImportSetup
	}
	if parent.VerifyPath() != nil || x.VerifyIdentityRoot() != nil ||
		!x.sameTransferMount(dir, files.heldDirectory, files.heldMarker) {
		return errImportSetup
	}
	return ctx.Err()
}
