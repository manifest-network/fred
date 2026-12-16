package shared

import (
	"context"
	"os"
	"sync/atomic"

	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// StagePin correlates the original storage borrow with a later setup
// receipt. It cannot expose either file or authorize a launch.
type StagePin struct{ pinnedSetup *setupBinding }

type setupBinding struct {
	setupOrigin   *importLaunch
	setupTree     worker.StageRoot
	setupAttached atomic.Bool
}

// PinStage observes both files once under the same exclusive borrow
// that created the stage. After the guard matches, even a failed
// capture spends the pin.
func (g StageGuard) PinStage(s *RetentionStore, t migration.Transfer, device uint64, dir, marker *os.File, paths volumetree.Bindings) (StagePin, error) {
	var none StagePin
	if err := g.Check(s, t, device); err != nil {
		return none, err
	}
	a := g.activePreparation
	if !a.pinSpent.CompareAndSwap(false, true) {
		return none, ErrTransferBusy
	}
	tree, err := worker.CaptureStage(t, device, dir, marker, paths)
	if err != nil {
		return none, err
	}
	if err := g.Check(s, t, device); err != nil {
		return none, err
	}
	return StagePin{pinnedSetup: &setupBinding{setupOrigin: a.launch, setupTree: tree}}, nil
}

// The storage owner independently checks allocation, project, quota
// and both directory entries. Only the empty check may require exactly
// two charged inodes. The original command determines the phase.
type stageStorage interface {
	CheckEmptyImport(context.Context, StagePin) error
	CheckDeliveredImport(context.Context, StagePin) error
}

type attachedImport struct {
	journalOwner preparedImport
	attachedTree worker.StageRoot
	checkStorage func(worker.StagePhase) error
}

// Obtain this value only inside the storage postcheck's synchronous
// borrow. Match the exact guard even when copies of a launch are equal.
// The original setup context has ended. Use the receiving scope now.
func (l importLaunch) attachStorage(ctx context.Context, r StageReceipt, pin StagePin, owner stageStorage) (attachedImport, error) {
	var none attachedImport
	p := pin.pinnedSetup
	if util.IsNilInterface(ctx) || util.IsNilInterface(owner) || p == nil || p.setupOrigin != r.completedSetup {
		return none, ErrTransferConflict
	}
	journal, err := l.afterSetup(r)
	if err != nil {
		return none, err
	}
	if !p.setupAttached.CompareAndSwap(false, true) {
		return none, ErrTransferBusy
	}
	check := func(phase worker.StagePhase) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		switch phase {
		case worker.StageEmpty:
			err = owner.CheckEmptyImport(ctx, pin)
		case worker.StageDelivered:
			err = owner.CheckDeliveredImport(ctx, pin)
		default:
			return ErrTransferConflict
		}
		if err != nil {
			return err
		}
		return ctx.Err()
	}
	if err := check(worker.StageEmpty); err != nil {
		return none, err
	}
	return attachedImport{journalOwner: journal, attachedTree: p.setupTree, checkStorage: check}, nil
}

// CheckImportClaim joins independent checks at both starts, both root
// submissions and the comparison. Never run a storage callback while
// holding a bbolt transaction, the capacity mutex or the worker mutex.
func (i attachedImport) CheckImportClaim(link stream.ReceiverLink, t migration.Transfer, attempt worker.LaunchAttempt) error {
	if i.checkStorage == nil {
		return ErrTransferConflict
	}
	if err := i.journalOwner.checkImportJournal(link, t, attempt); err != nil {
		return err
	}
	phase, err := i.attachedTree.PhaseAt(attempt, t)
	if err != nil {
		return ErrTransferConflict
	}
	if err := i.checkStorage(phase); err != nil {
		return err
	}
	return i.journalOwner.checkImportJournal(link, t, attempt)
}
