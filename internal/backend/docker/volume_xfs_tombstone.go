package docker

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"time"

	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/fsidentity"
)

// Deletion by rename.
//
// A volume is deleted by renaming its directory to a tombstone name in the
// same parent and syncing that parent. From then on the volume's name is free
// and the deletion cannot be undone by a crash. Everything else is cleanup of
// the tombstone, and may take any number of attempts:
//
//  1. take the tombstone's root out of the volume's project, so that the
//     directory itself no longer charges it;
//  2. remove the content, with the bounded tree removal;
//  3. prove the project's usage zero: a file that is still open keeps
//     charging its project, and the project's limit stays until then;
//  4. clear the limit;
//  5. remove the empty tombstone and sync the parent.
//
// The project ID stays reserved by the tombstone's name until step 5, so no
// other volume can be given a project that still has usage or a limit. The
// name also carries what admission counts for the tombstone until it is gone
// (xfsTombstoneName).

// xfsTombstoneBound is one reading of what admission must count for a
// volume's project until its tombstone is gone, with the project it was read
// for. Only sizeXFSTombstone builds one (pinned by
// TestDeleteHoldTypesHaveSingleConstructors).
type xfsTombstoneBound struct {
	sizedProjID uint32
	sizedMB     int64
}

// sizeXFSTombstone reads the block quota row of projID and returns the bound
// of its tombstone: the larger of what the project uses and what it may still
// use. The rename closes no descriptor, so a writer that survives it can
// still grow up to the limit, which stays. A row that cannot be read, or that
// carries no limits, sizes nothing.
func (x *xfsVolumeManager) sizeXFSTombstone(ctx context.Context, projID uint32) (xfsTombstoneBound, error) {
	row, err := x.readProjectQuotaRow(ctx, projID, xfsQuotaBlocks)
	if err != nil {
		return xfsTombstoneBound{}, err
	}
	footprint, sized := residualFootprintFromRow(row)
	if !sized {
		return xfsTombstoneBound{}, fmt.Errorf("the block quota row of project %d carries no limit", projID)
	}
	return xfsTombstoneBound{sizedProjID: projID, sizedMB: footprint.mb}, nil
}

// residualFootprintFromTombstone is what admission counts for a tombstone:
// the bound in its name, which sizeXFSTombstone read before the rename, or
// which the startup scan read back from the volume root. A name that is not
// a valid tombstone's sizes nothing, so nothing can be held, counted or
// answered on it.
func residualFootprintFromTombstone(tombstone xfsTombstoneName) residualFootprintMB {
	if !tombstone.valid() {
		return residualFootprintMB{}
	}
	return residualFootprintMB{mb: tombstone.boundMB, fromTombstoneName: true}
}

// commitXFSTombstoneRename renames one already-attested managed volume to its
// tombstone name and proves the result: the tombstone must be that volume's
// directory, with its project marker unchanged. The parent sync that follows
// is the commit of the deletion.
func commitXFSTombstoneRename(
	root *os.Root,
	volume managedVolumeName,
	tombstone xfsTombstoneName,
	sourceInfo os.FileInfo,
	rename func(string, string) error,
	syncParent func() error,
) error {
	if !tombstone.valid() || tombstone.volumeID != volume {
		return fmt.Errorf("refuse to rename xfs volume %q to %q: not its tombstone name", volume.value(), tombstone.value())
	}
	return commitXFSDirectoryRename(root, xfsDirectoryRename{
		oldName:    storagePathComponent(volume),
		newName:    tombstone.entry,
		sourceInfo: sourceInfo,
		attestDestination: func() error {
			tombstoneRoot, err := openAttestedXFSTombstoneRoot(root, tombstone)
			if err != nil {
				return fmt.Errorf("attest xfs tombstone: %w", err)
			}
			defer func() { _ = tombstoneRoot.Close() }()
			markerID, err := readProjectIDFileInVolumeRoot(tombstoneRoot)
			if err != nil {
				return fmt.Errorf("attest xfs tombstone marker: %w", err)
			}
			if markerID != tombstone.projID {
				return fmt.Errorf("xfs tombstone marker names project ID %d, want %d", markerID, tombstone.projID)
			}
			return nil
		},
	}, rename, syncParent)
}

// inspectXFSTombstone is the startup scan's proof of one tombstone: a real
// directory under the tombstone's name whose project marker, when the cleanup
// has not removed it yet, names the tombstone's project. Its content is
// tenant data in any state of removal and is not inspected.
func inspectXFSTombstone(root *os.Root, tombstone xfsTombstoneName) error {
	tombstoneRoot, err := openAttestedXFSTombstoneRoot(root, tombstone)
	if err != nil {
		return err
	}
	defer func() { _ = tombstoneRoot.Close() }()
	markerID, err := readProjectIDFileInVolumeRoot(tombstoneRoot)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("read project marker: %w", err)
	case markerID != tombstone.projID:
		return fmt.Errorf("the name encodes project ID %d but the marker names %d", tombstone.projID, markerID)
	}
	return nil
}

// rememberPendingTombstone records a tombstone before its rename. From here
// on the listing that settlement readers use keeps the volume's name
// (removalVisibleDeleteNamesLocked), whatever the disk shows, until admission
// has counted the tombstone.
//
// It refuses a project ID that already has a pending deletion, this
// tombstone's own name included: a record that is already there is a rename
// whose outcome this process never learned, and a second attempt on top of it
// could drop that record while the tombstone is on disk.
func (x *xfsVolumeManager) rememberPendingTombstone(tombstone xfsTombstoneName) error {
	if !tombstone.valid() {
		return fmt.Errorf("refuse to record %q as a pending deletion: not a tombstone name", tombstone.value())
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if existing, ok := x.durableTombstones[tombstone.projID]; ok {
		return fmt.Errorf("%w: xfs project ID %d already has pending deletion %q, refusing tombstone %q",
			ErrVolumeMutationRecoveryPending, tombstone.projID, existing.value(), tombstone.value())
	}
	if recovered, ok := x.recoveredTombstones[tombstone.projID]; ok {
		return fmt.Errorf("%w: xfs project ID %d already has recovered deletion %q, refusing tombstone %q",
			ErrVolumeMutationRecoveryPending, tombstone.projID, recovered.tombstone.value(), tombstone.value())
	}
	if x.durableTombstones == nil {
		x.durableTombstones = make(map[uint32]xfsTombstoneName)
	}
	x.durableTombstones[tombstone.projID] = tombstone
	return nil
}

// forgetUnrenamedTombstone drops the record of a tombstone whose rename
// positively did not happen. The volume keeps its name and its project.
func (x *xfsVolumeManager) forgetUnrenamedTombstone(tombstone xfsTombstoneName) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if durable, ok := x.durableTombstones[tombstone.projID]; ok && durable == tombstone {
		delete(x.durableTombstones, tombstone.projID)
	}
}

// moveProjectToTombstoneLocked hands the volume's project to its tombstone:
// the ID stays taken, now under the tombstone's name, and the volume's name
// owns no project. A volume created again under that name is then given a
// project of its own. The caller holds x.mu.
func (x *xfsVolumeManager) moveProjectToTombstoneLocked(tombstone xfsTombstoneName) error {
	volume := tombstone.volumeID.value()
	if x.volumeToID[volume] != tombstone.projID || x.activeIDs[tombstone.projID] != volume {
		return fmt.Errorf("xfs tombstone %q: project-ID authority changed during the rename", tombstone.value())
	}
	delete(x.volumeToID, volume)
	x.activeIDs[tombstone.projID] = tombstone.value()
	return nil
}

// removeTombstoneAuthorityLocked releases the project of a tombstone that is
// durably gone, with its records. Every record is compared with the exact
// tombstone: a project ID alone is not an identity. The caller holds x.mu.
func (x *xfsVolumeManager) removeTombstoneAuthorityLocked(tombstone xfsTombstoneName) error {
	if x.activeIDs[tombstone.projID] != tombstone.value() {
		return fmt.Errorf("xfs tombstone %q project-ID authority changed before cleanup commit", tombstone.value())
	}
	delete(x.activeIDs, tombstone.projID)
	if durable, ok := x.durableTombstones[tombstone.projID]; ok && durable == tombstone {
		delete(x.durableTombstones, tombstone.projID)
	}
	if recovered, ok := x.recoveredTombstones[tombstone.projID]; ok && recovered.tombstone == tombstone {
		delete(x.recoveredTombstones, tombstone.projID)
	}
	if hold, ok := x.deleteHolds[tombstone.projID]; ok && hold.tombstone == tombstone {
		delete(x.deleteHolds, tombstone.projID)
	}
	return nil
}

// destroyByRename commits the deletion of an attested volume by renaming it
// to its tombstone, and makes the first cleanup attempt. The caller has
// registered projID as the volume's project.
//
// The read that sizes the tombstone and the first attempt share inlineBudget:
// the caller holds its lease's namespace throughout, and some callers (the
// retention reaper) pass a context with no deadline of their own, so nothing
// here may wait on the quota subsystem without a bound. A size read that does
// not answer in time renames nothing, and the caller's next destroy starts
// from the volume again.
func (x *xfsVolumeManager) destroyByRename(
	ctx context.Context,
	root *os.Root,
	parent *fsidentity.Directory,
	volumeID managedVolumeName,
	projID uint32,
	exists bool,
	removeContent xfsRemoveTree,
	inlineBudget time.Duration,
) error {
	ctx, cancel := context.WithTimeout(ctx, inlineBudget)
	defer cancel()
	bound, err := x.sizeXFSTombstone(ctx, projID)
	if err != nil {
		// A quota command killed at the budget's end reports only its signal.
		return fmt.Errorf("size xfs volume %q before its deletion: %w", volumeID.value(), errors.Join(err, ctx.Err()))
	}
	tombstone, err := newXFSTombstoneName(bound, volumeID)
	if err != nil {
		return err
	}
	if err := x.rememberPendingTombstone(tombstone); err != nil {
		return err
	}
	if exists {
		sourceInfo, err := root.Lstat(volumeID.value())
		if err != nil {
			x.forgetUnrenamedTombstone(tombstone)
			return fmt.Errorf("stat xfs volume %q before its deletion: %w", volumeID.value(), err)
		}
		if err := commitXFSTombstoneRename(root, volumeID, tombstone, sourceInfo, parent.RenameNoReplace, parent.Sync); err != nil {
			if !errors.Is(err, backendidentity.ErrMutationOutcomeAmbiguous) {
				// The volume is still there under its own name.
				x.forgetUnrenamedTombstone(tombstone)
			}
			return err
		}
	} else if err := createEmptyXFSTombstone(root, tombstone, parent.Sync); err != nil {
		if !errors.Is(err, backendidentity.ErrMutationOutcomeAmbiguous) {
			x.forgetUnrenamedTombstone(tombstone)
		}
		return err
	}
	x.mu.Lock()
	moveErr := x.moveProjectToTombstoneLocked(tombstone)
	x.mu.Unlock()
	if moveErr != nil {
		return fmt.Errorf("%w: %w", ErrVolumeMutationRecoveryPending, moveErr)
	}
	return x.firstDeleteAttempt(ctx, tombstone, removeContent)
}

// createEmptyXFSTombstone makes the tombstone of a volume whose directory is
// already gone while its project is still recorded. There is nothing to
// rename, but the project may still have usage, so the deletion needs the same
// durable authority as any other: an empty directory under the tombstone's
// name. It is created in the volume root, which hands down no project, so it
// charges nothing.
func createEmptyXFSTombstone(root *os.Root, tombstone xfsTombstoneName, syncParent func() error) error {
	if err := root.Mkdir(tombstone.value(), 0o700); err != nil {
		return fmt.Errorf("create empty xfs tombstone %q: %w", tombstone.value(), err)
	}
	if err := syncParent(); err != nil {
		return fmt.Errorf("%w: xfs tombstone %q was created but the parent sync failed: %w",
			backendidentity.ErrMutationOutcomeAmbiguous, tombstone.value(), err)
	}
	return nil
}

// runXFSTombstoneCleanup is one cleanup attempt of a tombstone. A failure
// confined to this one deletion is wrapped with holdable, and anything else
// returns an unmarked error, which latches.
// What the attempt reaches does not change how the tombstone is counted:
// classifyXFSTombstoneCleanup counts every tombstone at its name's bound.
func (x *xfsVolumeManager) runXFSTombstoneCleanup(
	ctx context.Context,
	tombstone xfsTombstoneName,
	removeContent xfsRemoveTree,
	removeTombstone xfsRemove,
	attempt *xfsDeleteAttempt,
) error {
	root, parent, err := openXFSRootCapabilities(x.dataPath)
	if err != nil {
		return fmt.Errorf("open xfs root for tombstone cleanup: %w", err)
	}
	defer func() { _ = root.Close() }()
	defer func() { _ = parent.Close() }()

	held, wasHeld := x.heldDeletionOf(tombstone)
	condemned, err := x.openXFSTombstone(root, tombstone)
	if errors.Is(err, fs.ErrNotExist) {
		return x.commitVanishedTombstone(parent, tombstone, held, wasHeld)
	}
	if err != nil {
		return err
	}
	tombstoneRoot := condemned.condemnedDir
	tombstoneRootOpen := true
	defer func() {
		if tombstoneRootOpen {
			_ = tombstoneRoot.Close()
		}
	}()

	if err := x.detachXFSTombstoneRoot(condemned); err != nil {
		return err
	}
	if err := stopHold(ctx, tombstone, "after detaching the tombstone's root"); err != nil {
		return err
	}
	if err := x.emptyCondemnedXFSDirectory(ctx, root, condemned, removeContent, attempt); err != nil {
		return err
	}
	if err := stopHold(ctx, tombstone, "before the usage proof"); err != nil {
		return err
	}
	if err := x.proveZeroUsageAndClearXFSLimits(ctx, condemned); err != nil {
		return err
	}

	entries, err := readXFSRootEntries(tombstoneRoot)
	if err != nil {
		return fmt.Errorf("re-list xfs tombstone %q after quota clear: %w", tombstone.value(), err)
	}
	if len(entries) != 0 {
		return holdable(holdReasonWriterActive, fmt.Errorf("xfs tombstone %q gained content after it was emptied", tombstone.value()))
	}
	tombstoneRootOpen = false
	if err := tombstoneRoot.Close(); err != nil {
		return fmt.Errorf("close xfs tombstone %q after quota clear: %w", tombstone.value(), err)
	}
	removeErr := removeTombstone(root, tombstone.value())
	_, rereadErr := root.Lstat(tombstone.value())
	switch {
	case rereadErr == nil:
		// Only a re-read that positively shows the tombstone still there makes
		// the failure holdable; the limits are already cleared, and the
		// tombstone keeps its project ID reserved.
		if removeErr == nil {
			return holdable(holdReasonTombstoneRemovalFailed, fmt.Errorf(
				"remove xfs tombstone %q reported success but the directory remains", tombstone.value()))
		}
		return holdable(holdReasonTombstoneRemovalFailed, fmt.Errorf(
			"remove xfs tombstone %q after quota clear: %w", tombstone.value(), removeErr))
	case !errors.Is(rereadErr, fs.ErrNotExist):
		return errors.Join(
			fmt.Errorf("remove xfs tombstone %q: %w", tombstone.value(), removeErr),
			fmt.Errorf("%w: re-read xfs tombstone after removal: %w",
				backendidentity.ErrMutationOutcomeAmbiguous, rereadErr),
		)
	}
	if err := parent.Sync(); err != nil {
		return fmt.Errorf("%w: xfs tombstone %q is absent but the parent sync failed: %w",
			backendidentity.ErrMutationOutcomeAmbiguous, tombstone.value(), err)
	}
	x.mu.Lock()
	err = x.removeTombstoneAuthorityLocked(tombstone)
	x.mu.Unlock()
	return err
}

// openXFSTombstone opens one tombstone for cleanup and returns the capability
// its destructive steps take. It is the only way to one: the tombstone must
// be recorded as a pending deletion of this manager (made by a destroy of
// this process, or found on disk by the startup scan), must still hold its
// project ID, and must be a real directory under its own name. A tombstone
// that is no longer on disk answers fs.ErrNotExist. The caller closes root.
func (x *xfsVolumeManager) openXFSTombstone(volumeRoot *os.Root, tombstone xfsTombstoneName) (condemnedXFSRoot, error) {
	if !tombstone.valid() {
		return condemnedXFSRoot{}, fmt.Errorf("refuse to open %q for cleanup: not a tombstone name", tombstone.value())
	}
	x.mu.Lock()
	durable, isDurable := x.durableTombstones[tombstone.projID]
	recovered, isRecovered := x.recoveredTombstones[tombstone.projID]
	recorded := (isDurable && durable == tombstone) || (isRecovered && recovered.tombstone == tombstone)
	authorityOK := x.activeIDs[tombstone.projID] == tombstone.value()
	x.mu.Unlock()
	if !recorded {
		return condemnedXFSRoot{}, fmt.Errorf("refuse to clean xfs tombstone %q: no pending deletion records it", tombstone.value())
	}
	if !authorityOK {
		return condemnedXFSRoot{}, fmt.Errorf(
			"refuse to clean xfs tombstone %q: project-ID authority conflicts with the active map", tombstone.value())
	}
	tombstoneRoot, err := openAttestedXFSTombstoneRoot(volumeRoot, tombstone)
	if err != nil {
		return condemnedXFSRoot{}, fmt.Errorf("open xfs tombstone %q for cleanup: %w", tombstone.value(), err)
	}
	info, err := tombstoneRoot.Stat(".")
	if err != nil {
		_ = tombstoneRoot.Close()
		return condemnedXFSRoot{}, fmt.Errorf("stat opened xfs tombstone %q: %w", tombstone.value(), err)
	}
	return condemnedXFSRoot{tombstone: tombstone, name: tombstone.entry, condemnedDir: tombstoneRoot, condemnedInfo: info}, nil
}

// detachXFSTombstoneRoot takes the tombstone's root out of the volume's
// project and proves it. A root that is already out needs nothing. A root that
// is still in the volume's project after the attempt is a failure of this one
// deletion: the tombstone stays, stays counted, keeps its limit, and the next
// attempt tries again. A root in any other project, or one whose attributes
// cannot be read, is not this deletion's to judge: the error is unmarked.
func (x *xfsVolumeManager) detachXFSTombstoneRoot(condemned condemnedXFSRoot) error {
	tombstone, tombstoneRoot := condemned.tombstone, condemned.condemnedDir
	detached := func(attr linuxFSXAttr) bool {
		return attr.ProjectID == 0 && attr.XFlags&linuxFSXFlagProjInherit == 0
	}
	// The root is the volume's own, or already project 0 with the flag an
	// interrupted attempt has not cleared yet.
	ours := func(attr linuxFSXAttr) bool {
		return attr.ProjectID == tombstone.projID || attr.ProjectID == 0
	}
	before, err := x.projectAttributes.ReadProjectAttributes(tombstoneRoot)
	if err != nil {
		return fmt.Errorf("read project attributes of xfs tombstone %q: %w", tombstone.value(), err)
	}
	if detached(before) {
		return nil
	}
	if !ours(before) {
		return fmt.Errorf("xfs tombstone %q is in project %d, neither its own project %d nor none",
			tombstone.value(), before.ProjectID, tombstone.projID)
	}
	detachErr := x.projectAttributes.DetachTombstoneRoot(tombstoneRoot)
	after, err := x.projectAttributes.ReadProjectAttributes(tombstoneRoot)
	if err != nil {
		return errors.Join(
			fmt.Errorf("re-read project attributes of xfs tombstone %q: %w", tombstone.value(), err), detachErr)
	}
	switch {
	case detached(after):
		if err := syncOSRoot(tombstoneRoot); err != nil {
			return fmt.Errorf("%w: sync detached xfs tombstone %q: %w",
				backendidentity.ErrMutationOutcomeAmbiguous, tombstone.value(), err)
		}
		return nil
	case ours(after):
		refusal := fmt.Errorf("xfs tombstone %q is still in project %d (xflags=%#x) after its detach",
			tombstone.value(), after.ProjectID, after.XFlags)
		return holdable(holdReasonRootDetachFailed, errors.Join(refusal, detachErr))
	default:
		return errors.Join(fmt.Errorf("xfs tombstone %q is in project %d after its detach, neither its own project %d nor none",
			tombstone.value(), after.ProjectID, tombstone.projID), detachErr)
	}
}

// commitVanishedTombstone releases the project of a tombstone that is no
// longer on disk. Fred removes a tombstone only as the last step of its
// cleanup, after the zero-usage proof and the limit clear, so one may be gone
// only after an attempt of this process reached that step and left it held as
// tombstone_removal_failed. Anything else is a tombstone removed from outside: the
// error is unmarked, and the project ID stays reserved.
func (x *xfsVolumeManager) commitVanishedTombstone(
	parent *fsidentity.Directory,
	tombstone xfsTombstoneName,
	held xfsDeleteHold,
	wasHeld bool,
) error {
	if !wasHeld || held.reason != holdReasonTombstoneRemovalFailed {
		return fmt.Errorf("xfs tombstone %q disappeared before its cleanup reached its removal", tombstone.value())
	}
	if err := parent.Sync(); err != nil {
		return fmt.Errorf("%w: xfs tombstone %q is absent but the parent sync failed: %w",
			backendidentity.ErrMutationOutcomeAmbiguous, tombstone.value(), err)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.removeTombstoneAuthorityLocked(tombstone)
}

// proveZeroUsageAndClearXFSLimits proves that nothing is charged to the
// opened tombstone's project any more and then clears that project's limits.
func (x *xfsVolumeManager) proveZeroUsageAndClearXFSLimits(ctx context.Context, condemned condemnedXFSRoot) error {
	tombstone := condemned.tombstone
	// Zero means no linked or open-unlinked project inode remains. The
	// higher-level teardown gate also requires containers to be stopped; this
	// is the XFS defense in depth.
	usage, usageErr := x.waitForZeroProjectQuotaUsage(ctx, tombstone.projID)
	switch {
	case usage.complete && (usage.blocks != 0 || usage.inodes != 0):
		// A positive observation of nonzero usage is a refusal even when the
		// attempt's budget then ended the wait: it backs off, unlike an
		// interrupted read.
		refusal := fmt.Errorf(
			"refuse to clear xfs project quota for tombstone %q: project %d still uses %d blocks and %d inodes",
			tombstone.value(), tombstone.projID, usage.blocks, usage.inodes,
		)
		if usageErr != nil {
			refusal = errors.Join(refusal, fmt.Errorf("wait for pending xfs inode cleanup: %w", usageErr))
		}
		return holdable(holdReasonUsageNonzero, refusal)
	case usageErr != nil:
		return holdable(usageFailureReason(ctx, usageErr),
			fmt.Errorf("prove zero usage for xfs tombstone %q: %w", tombstone.value(), usageErr))
	}
	if err := stopHold(ctx, tombstone, "before the quota clear"); err != nil {
		return err
	}
	// The clear is one quotactl. Run it detached from cancellation, under its
	// own short bound, so an ending budget never kills it half-way.
	clearCtx, cancelClear := context.WithTimeout(context.WithoutCancel(ctx), xfsQuotaClearTimeout)
	clearCmd := xfsLimitClearCmd(tombstone.projID)
	out, clearErr := exec.CommandContext(clearCtx, "xfs_quota", xfsQuotaArgs(clearCmd, x.mountPoint)...).CombinedOutput()
	cancelClear()
	if clearErr != nil {
		volumeQuotaClearFailedTotal.Inc()
		return holdable(holdReasonQuotaClearFailed, fmt.Errorf(
			"clear xfs project quota for tombstone %q (id=%d): %w: %s",
			tombstone.value(), tombstone.projID, clearErr, out))
	}
	return nil
}
