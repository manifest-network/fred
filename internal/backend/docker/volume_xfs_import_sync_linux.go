package docker

import (
	"context"
	"errors"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/util"
)

// Only the adapter gets the delivery operation. The worker borrows
// the read-only inspection, never this operation or the descriptors.
type importDelivery struct {
	deliveryView   heldImport
	receiveAndSync func(context.Context, shared.StageReceiver) (syncedImport, error)
}

// A comparison may leave the mutation step only after storage sync.
// The outer authority postcheck and the worker return are still due.
type syncedImport struct {
	syncedComparison shared.ReceivedStage
}

func (v storageInspection) receiveImport(ctx context.Context, selected plannedInstance, stage freshImport, files *importFiles, receiver shared.StageReceiver) (syncedImport, error) {
	var none syncedImport
	if util.IsNilInterface(ctx) || v.stageManager == nil || v.refreshBackend == nil || v.stillLocal == nil || files == nil {
		return none, errImportSetup
	}
	received, err := receiver.ReceiveStage(ctx)
	if err != nil {
		return none, err
	}
	err = received.WithStageSync(stage.stageBinding, func(grant shared.StageSync) error {
		return v.syncPinnedImport(ctx, selected, stage, files, grant)
	})
	if err != nil {
		return none, err
	}
	return syncedImport{syncedComparison: received}, nil
}

// Check the original comparison on both sides of each storage wait.
// CheckStageSync takes no storage callbacks and returns with all journal
// and worker locks released. Only the two private pins stay locked here.
func (v storageInspection) syncPinnedImport(ctx context.Context, selected plannedInstance, stage freshImport, files *importFiles, grant shared.StageSync) error {
	return files.whilePinned(func() (err error) {
		check := func() error {
			if err := grant.CheckStageSync(stage.stageBinding); err != nil {
				return err
			}
			if err := v.inspectLockedImport(ctx, selected, stage, files, importDelivered); err != nil {
				return err
			}
			if err := grant.CheckStageSync(stage.stageBinding); err != nil {
				return err
			}
			return v.stillLocal(ctx)
		}

		if err := check(); err != nil {
			return err
		}
		if err := files.heldMarker.Sync(); err != nil {
			return err
		}

		// Give XFS a fresh inode transaction after the independent tree
		// flush, including symlink changes. Toggle one nanosecond so a
		// coarse or repeated wall clock cannot turn the update into a
		// no-op. The private staging root lies outside the tenant payload.
		fd := int(files.heldDirectory.Fd())
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil {
			return err
		}
		updated := st.Mtim
		updated.Nsec ^= 1
		times := []unix.Timespec{{Nsec: unix.UTIME_OMIT}, updated}
		if err := check(); err != nil {
			return err
		}
		if err := unix.UtimesNanoAt(fd, "", times, unix.AT_EMPTY_PATH); err != nil {
			return err
		}
		if err := unix.Fstat(fd, &st); err != nil {
			return err
		}
		if st.Mtim != updated {
			return errImportSetup
		}
		if err := check(); err != nil {
			return err
		}
		if err := files.heldDirectory.Sync(); err != nil {
			return err
		}

		// Sync the containing directory through a descriptor bound to
		// the scanned root on the same mount as both original pins.
		x := v.stageManager
		x.mu.Lock()
		scanned := x.scannedVolumeRoot
		x.mu.Unlock()
		if !scanned.Valid() {
			return errImportSetup
		}
		parent, err := fsidentity.OpenBoundDirectory(x.dataPath, scanned)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, parent.Close()) }()
		dir, err := parent.OpenSelf()
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, dir.Close()) }()
		if err := check(); err != nil {
			return err
		}
		if parent.VerifyPath() != nil || !x.sameTransferMount(dir, files.heldDirectory, files.heldMarker) {
			return errImportSetup
		}
		if err := dir.Sync(); err != nil {
			return err
		}
		return check()
	})
}
