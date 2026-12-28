package docker

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/fsidentity"
	"github.com/manifest-network/fred/internal/util"
)

// Only the adapter gets the delivery operation. The worker borrows
// the read-only inspection, never this operation or the descriptors.
type importDelivery struct {
	deliveryView   heldImport
	receiveAndSync func(context.Context, shared.StageReceiver) (shared.SyncedStage, error)
}

func (v storageInspection) receiveImport(ctx context.Context, selected plannedInstance, stage freshImport, files *importFiles, receiver shared.StageReceiver) (shared.SyncedStage, error) {
	var none shared.SyncedStage
	if util.IsNilInterface(ctx) || v.stageManager == nil || v.refreshBackend == nil || v.stillLocal == nil {
		return none, errImportSetup
	}
	// A copied delivery must fail after prepareStage returns. Release
	// this lock before ReceiveStage reenters the pin checks.
	if err := files.whilePinned(ctx.Err); err != nil {
		return none, err
	}
	received, err := receiver.ReceiveStage(ctx)
	if err != nil {
		return none, err
	}
	return received.WithStageSync(stage.stageBinding, func(grant shared.StageSync) error {
		return v.syncPinnedImport(ctx, selected, stage, files, grant)
	})
}

// Check the original comparison on both sides of each storage wait.
// CheckStageSync takes no storage callbacks and returns with all journal
// and worker locks released. Only the two private pins stay locked here.
func (v storageInspection) syncPinnedImport(ctx context.Context, selected plannedInstance, stage freshImport, files *importFiles, grant shared.StageSync) error {
	if util.IsNilInterface(ctx) || v.stageManager == nil || v.refreshBackend == nil || v.stillLocal == nil {
		return errImportSetup
	}
	return files.whilePinned(func() (err error) {
		live := func() error {
			if err := grant.CheckStageSync(stage.stageBinding); err != nil {
				return err
			}
			return v.stillLocal(ctx)
		}
		check := func() error {
			if err := grant.CheckStageSync(stage.stageBinding); err != nil {
				return err
			}
			if err := v.inspectLockedImport(ctx, selected, stage, files, importDelivered); err != nil {
				return err
			}
			return live()
		}

		if err := check(); err != nil {
			return err
		}
		if err := files.heldMarker.Sync(); err != nil {
			return err
		}

		root, err := files.heldDirectory.Stat()
		if err != nil {
			return err
		}
		if err := check(); err != nil {
			return err
		}
		if err := files.stampImportRoot(root.ModTime()); err != nil {
			return err
		}
		if err := check(); err != nil {
			return err
		}
		if err := files.heldDirectory.Sync(); err != nil {
			return err
		}

		// Sync the containing directory through a descriptor bound to
		// the scanned root on the same mount as both original pins.
		// Check local authority before opening it read-only. Refresh
		// backend inventory after open and before syncing the parent.
		x := v.stageManager
		x.mu.Lock()
		scanned := x.scannedVolumeRoot
		scannedMount := x.scannedVolumeMount
		x.mu.Unlock()
		if !scanned.Valid() || scannedMount == 0 {
			return errImportSetup
		}
		if err := live(); err != nil {
			return err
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
		if err := live(); err != nil {
			return err
		}
		if err := dir.Sync(); err != nil {
			return err
		}
		return check()
	})
}

// Give XFS a fresh inode transaction after the independent tree flush,
// including symlink changes. Only the private root is touched. Reject a
// change during the storage recheck and keep the descriptor scoped to
// the syscalls, with no journal or storage callbacks inside Control.
func (p *importFiles) stampImportRoot(observed time.Time) error {
	raw, err := p.heldDirectory.SyscallConn()
	if err != nil {
		return err
	}
	var opErr error
	err = raw.Control(func(fd uintptr) {
		var st unix.Stat_t
		if opErr = unix.Fstat(int(fd), &st); opErr != nil {
			return
		}
		if st.Mode&unix.S_IFMT != unix.S_IFDIR || !time.Unix(st.Mtim.Unix()).Equal(observed) {
			opErr = errImportSetup
			return
		}
		// Toggling the low bit stays in range even at 999999999 ns
		// and cannot be a no-op on a repeated wall clock tick.
		updated := st.Mtim
		updated.Nsec ^= 1
		times := []unix.Timespec{{Nsec: unix.UTIME_OMIT}, updated}
		if opErr = unix.UtimesNanoAt(int(fd), "", times, unix.AT_EMPTY_PATH); opErr != nil {
			return
		}
		if opErr = unix.Fstat(int(fd), &st); opErr == nil && st.Mtim != updated {
			opErr = errImportSetup
		}
	})
	return errors.Join(err, opErr)
}
