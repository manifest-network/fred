package docker

import (
	"context"
	"os"
	"strconv"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/util"
)

// checkRecordedStage only observes the current storage envelope. No
// descriptor, reader, grant or transferable proof leaves this scope.
// In particular the daemon never walks the recovered payload.
func (v storageInspection) checkRecordedStage(ctx context.Context, plan transferPlan, record shared.RecordedImport) error {
	owner, err := v.forRecordedImport()
	if err != nil {
		return err
	}
	stage, err := owner.selectRecordedStage(ctx, plan, record)
	if err != nil {
		return err
	}
	_, err = stage.inspectRecordedStage(ctx, nil)
	return err
}

// recordedStorage is constructed once for a complete storage binding.
// Live authority can still change during a journal, XFS or worker wait.
type recordedStorage struct{ storageInspection }

func (v storageInspection) forRecordedImport() (*recordedStorage, error) {
	if v.stageManager == nil || v.stillLocal == nil || v.refreshBackend == nil ||
		util.IsNilInterface(v.stageJournal) || v.stagePeer.Validate() != nil {
		return nil, errImportSetup
	}
	return &recordedStorage{storageInspection: v}, nil
}

// A selected stage binds the journal observation to one locally planned
// instance. Selection opens no stage and cannot grant a worker claim.
type selectedStage struct {
	stageOwner *recordedStorage
	stageEntry shared.RecordedImport
	stagePlan  plannedInstance
}

func (v *recordedStorage) selectRecordedStage(ctx context.Context, plan transferPlan, record shared.RecordedImport) (selectedStage, error) {
	var none selectedStage
	if v == nil || v.stillLocal == nil || util.IsNilInterface(ctx) {
		return none, errImportSetup
	}
	if err := v.stillLocal(ctx); err != nil {
		return none, err
	}
	scope, err := v.stageJournal.CheckRecordedImport(ctx, record)
	if err != nil {
		return none, err
	}
	if scope.Source.Intent.Destination != v.stagePeer {
		return none, shared.ErrTransferConflict
	}
	selected, err := plan.selectInstance(scope)
	if err != nil {
		return none, err
	}
	if err := v.refreshBackend(ctx); err != nil {
		return none, err
	}
	if err := v.stillLocal(ctx); err != nil {
		return none, err
	}
	return selectedStage{stageOwner: v, stageEntry: record, stagePlan: selected}, nil
}

// plannedReader pairs one destination layout with its local worker
// assignment. The journal selects the member, including its ordinal.
type plannedReader struct {
	readerPlan     transferPlan
	assignedReader shared.RecordedReader
}

// recheckRecordedStage owns the read-only pins until the local worker
// has exited and the group has been joined. Only the disposable reader
// traverses the payload. No result grants permission to adopt it.
func (p importPreparer) recheckRecordedStage(ctx context.Context, target plannedReader) error {
	return p.withRecordedReader(ctx, func(work context.Context, v *recordedStorage) error {
		reader := target.assignedReader
		stage, err := v.selectRecordedStage(work, target.readerPlan, reader.Observation())
		if err != nil {
			return err
		}
		_, err = stage.inspectRecordedStage(work, &reader)
		return err
	})
}

func (p importPreparer) recheckRecordedSet(ctx context.Context, target plannedReader) error {
	return p.withRecordedReader(ctx, func(work context.Context, v *recordedStorage) error {
		return v.compareSet(work, target)
	})
}

// Only the parent mount stays pinned between members. This prevents
// legacy mount ID reuse between closing one pair and opening the next.
// A complete pass is a fresh observation, never a durable seal.
func (v *recordedStorage) compareSet(ctx context.Context, target plannedReader) (err error) {
	if v == nil || v.stillLocal == nil || util.IsNilInterface(ctx) {
		return errImportSetup
	}
	var parent *os.File
	defer func() {
		if parent != nil {
			if closeErr := parent.Close(); closeErr != nil && err == nil {
				err = errImportSetup
			}
		}
	}()
	x := v.stageManager
	err = v.stageJournal.RecheckRecordedSet(ctx, target.assignedReader, func(c context.Context, r shared.RecordedReader) (shared.RecordedComparison, error) {
		var none shared.RecordedComparison
		if r == (shared.RecordedReader{}) {
			return none, shared.ErrTransferConflict
		}
		stage, err := v.selectRecordedStage(c, target.readerPlan, r.Observation())
		if err != nil {
			return none, err
		}
		// Only a current member of this plan may open the first pin.
		if parent == nil {
			pin, err := x.pinTransferParent()
			if err != nil {
				return none, errImportSetup
			}
			parent = pin
			if err := v.stillLocal(c); err != nil {
				return none, err
			}
		}
		return stage.inspectRecordedStage(c, &r)
	})
	if err != nil {
		return err
	}
	if !x.sameTransferMount(parent) {
		return errImportSetup
	}
	// Keep the pin through the last ownership check. Close errors only
	// replace success and must never obscure a known refusal.
	return v.stillLocal(ctx)
}

func (p importPreparer) withRecordedReader(ctx context.Context, use func(context.Context, *recordedStorage) error) error {
	v, err := p.importInspection.forRecordedImport()
	if err != nil || util.IsNilInterface(ctx) || use == nil {
		return errImportSetup
	}
	local := v.stillLocal
	if _, bounded := ctx.Deadline(); !bounded {
		return shared.ErrTransferConflict
	}
	return withAdapterScope(ctx, p.importShutdown, local, func(work context.Context) error {
		// The worker's derived context can lag either original owner.
		// Keep the two direct checks even during a storage wait.
		v.stillLocal = func(c context.Context) error {
			if err := checkAdapterLifetime(ctx, p.importShutdown); err != nil {
				return err
			}
			if err := local(c); err != nil {
				return err
			}
			return checkAdapterLifetime(ctx, p.importShutdown)
		}
		return use(work, v)
	})
}

// An optional reader is tied to the very same journal observation.
// Keep the open and inspect sequence identical for both operations.
func (stage selectedStage) inspectRecordedStage(ctx context.Context, reader *shared.RecordedReader) (shared.RecordedComparison, error) {
	var none, result shared.RecordedComparison
	v, record, selected := stage.stageOwner, stage.stageEntry, stage.stagePlan
	if v == nil || v.stillLocal == nil || util.IsNilInterface(ctx) || reader != nil && reader.Observation() != record {
		return none, errImportSetup
	}
	x := v.stageManager
	err := withImportFiles(func(files *importFiles) error {
		id, err := x.openRecordedPair(ctx, selected, files)
		if err != nil {
			return err
		}
		// Compare both measured inodes before reading even the private
		// marker. Leave the pool and journal unlocked during XFS I/O.
		facts := shared.RecordedStageFacts{Durable: selected.durableCount, ProjectID: id.directoryName.importID,
			RootInode: id.directoryID.Inode, MarkerInode: id.importMarkerInode}
		if err := v.stageJournal.CheckRecordedStage(ctx, record, facts); err != nil {
			return err
		}
		// During the journal hold a fresh member lookup must report busy.
		// The journal owner brackets this callback with active-row checks.
		inspect := func(c context.Context) error {
			if err := v.stillLocal(c); err != nil {
				return err
			}
			if err := v.refreshBackend(c); err != nil {
				return err
			}
			if err := v.stillLocal(c); err != nil {
				return err
			}
			if err := x.inspectImportObjects(c, selected, id, files, importDelivered); err != nil {
				return err
			}
			n, err := x.recordedImportName(selected)
			if err != nil || n != id.directoryName {
				return errImportSetup
			}
			return v.stillLocal(c)
		}
		if err := inspect(ctx); err != nil {
			return err
		}
		if err := v.stageJournal.CheckRecordedStage(ctx, record, facts); err != nil {
			return err
		}
		if err := v.stillLocal(ctx); err != nil {
			return err
		}
		if reader == nil {
			return nil
		}
		layout := shared.StageLayout{
			Bindings:  selected.instanceVolume.durableBindings,
			Durable:   selected.durableCount,
			ProjectID: id.directoryName.importID,
		}
		result, err = v.stageJournal.RecheckRecordedImport(ctx, *reader, files.heldDirectory, files.heldMarker, layout, inspect)
		if err != nil {
			return err
		}
		if !result.AnswersReader(*reader) {
			return shared.ErrTransferConflict
		}
		return v.stillLocal(ctx)
	})
	if err != nil {
		return none, err
	}
	return result, nil
}

// Both directions of the startup index must agree with the transfer.
// A lookup never registers the name as a new in-process allocation.
func (x *xfsVolumeManager) recordedImportName(selected plannedInstance) (xfsImportName, error) {
	sum, err := selected.instanceScope.Digest()
	if err != nil {
		return xfsImportName{}, err
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	n := x.importNames[sum]
	live, exists := x.liveImports[sum]
	if n.attemptHash != sum || !x.indexedImportLocked(n) || (exists && live != n) {
		return xfsImportName{}, errImportSetup
	}
	return n, nil
}

// Always called with fresh, private files in withImportFiles. The
// enclosing scope closes partial results as well as a complete pair.
func (x *xfsVolumeManager) openRecordedPair(ctx context.Context, selected plannedInstance, files *importFiles) (importIdentity, error) {
	var none importIdentity
	if x == nil || util.IsNilInterface(ctx) || !files.unusedImportFiles() {
		return none, errImportSetup
	}
	if err := ctx.Err(); err != nil {
		return none, err
	}
	if x.VerifyIdentityRoot() != nil {
		return none, errImportSetup
	}
	n, err := x.recordedImportName(selected)
	if err != nil {
		return none, err
	}
	base, err := x.openTransferParent()
	if err != nil {
		return none, err
	}
	defer base.closeTransferParent()
	if err := ctx.Err(); err != nil {
		return none, err
	}
	fd, err := unix.Openat2(int(base.transferDevice.Fd()), n.value(), &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC | unix.O_NOFOLLOW | unix.O_NOATIME,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return none, err
	}
	files.heldDirectory = os.NewFile(uintptr(fd), "recorded import directory")
	var st unix.Stat_t
	if unix.Fstat(fd, &st) != nil || !ownedImportRoot(st, base.transferWitness.Identity().Device) || st.Nlink < 3 {
		return none, errImportSetup
	}
	id := fsidentity.Identity{Device: st.Dev, Inode: st.Ino}
	marker, err := files.openRecordedMarker(id)
	if err != nil {
		return none, err
	}
	if !base.currentTransferParent(files.heldDirectory, files.heldMarker) {
		return none, errImportSetup
	}
	return importIdentity{directoryName: n, directoryID: id, importMarkerInode: marker}, nil
}

// Classify the entry without opening a possible device or pipe. Reopen
// only the pinned regular inode, never the mutable directory entry.
func (p *importFiles) openRecordedMarker(id fsidentity.Identity) (uint64, error) {
	path, err := unix.Openat2(int(p.heldDirectory.Fd()), projectIDFile, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_CLOEXEC | unix.O_NOFOLLOW,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_XDEV | unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return 0, err
	}
	defer func() { _ = unix.Close(path) }()
	var st unix.Stat_t
	if unix.Fstat(path, &st) != nil || st.Dev != id.Device || st.Ino == 0 || st.Ino == id.Inode ||
		st.Mode != unix.S_IFREG|0o600 || st.Uid != uint32(os.Geteuid()) || st.Nlink != 1 {
		return 0, errImportSetup
	}
	// Use a pinned procfs directory for this process. The descriptor
	// number remains allocated through the reopen and identity check.
	proc, err := unix.Open("/proc/self/fd", unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = unix.Close(proc) }()
	var fs unix.Statfs_t
	if unix.Fstatfs(proc, &fs) != nil || fs.Type != unix.PROC_SUPER_MAGIC {
		return 0, errImportSetup
	}
	fd, err := unix.Openat(proc, strconv.Itoa(path),
		unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOCTTY|unix.O_NOATIME, 0)
	if err != nil {
		return 0, err
	}
	p.heldMarker = os.NewFile(uintptr(fd), "recorded import marker")
	var opened unix.Stat_t
	if unix.Fstat(fd, &opened) != nil || opened.Dev != st.Dev || opened.Ino != st.Ino {
		return 0, errImportSetup
	}
	return st.Ino, nil
}
