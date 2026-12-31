package shared

import (
	"context"
	"os"
	"sync/atomic"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/internal/volumetree"
	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// StageLayout comes from the local storage owner. It binds one project
// allocated on this host to the selected instance of the independently
// derived layout. Durable excludes services without a persistent volume.
type StageLayout struct {
	Bindings  volumetree.Bindings
	Durable   int
	ProjectID uint32
}

func (l StageLayout) coversInstance(t migration.Transfer, limit int) bool {
	return t.Volume > 0 && t.Volume <= l.Durable && l.Durable <= limit && limit <= backend.MaxOperationQuantity &&
		(t.Volume == 1 || l.Durable == limit) &&
		validImportProject(l.ProjectID)
}

// StagePin correlates the original storage borrow with a later setup
// receipt. It cannot expose either file or authorize a launch.
type StagePin struct{ pinnedSetup *setupBinding }

type setupBinding struct {
	setupOrigin   *importLaunch
	setupTree     worker.StageRoot
	setupLayout   StageLayout
	setupAttached atomic.Bool
}

// PinStage observes both files once under the same exclusive borrow
// that created the stage. After the guard matches, even a failed
// capture spends the pin.
func (g StageGuard) PinStage(s *RetentionStore, t migration.Transfer, device uint64, dir, marker *os.File, layout StageLayout) (StagePin, error) {
	var none StagePin
	if err := g.Check(s, t, device); err != nil {
		return none, err
	}
	a := g.activePreparation
	if !a.pinSpent.CompareAndSwap(false, true) {
		return none, ErrTransferBusy
	}
	if !layout.coversInstance(t, a.launch.layoutLimit) {
		return none, ErrTransferConflict
	}
	tree, err := worker.CaptureStage(t, device, dir, marker, layout.Bindings)
	if err != nil {
		return none, err
	}
	root, stamp := tree.CapturedInodes()
	if !a.launch.earlierMembers.distinctStage(layout.ProjectID, root, stamp) {
		return none, ErrTransferConflict
	}
	if err := g.Check(s, t, device); err != nil {
		return none, err
	}
	return StagePin{pinnedSetup: &setupBinding{setupOrigin: a.launch, setupTree: tree, setupLayout: layout}}, nil
}

// The storage owner independently checks allocation, project, quota
// and both directory entries. Only the empty check may require exactly
// two charged inodes. The original command determines the phase.
type stageStorage interface {
	CheckEmptyImport(context.Context, StagePin) error
	CheckDeliveredImport(context.Context, StagePin) error
	// Recheck the original allocation after drain. On success the
	// caller owes one release, including on journal error or panic.
	HoldDeliveredImport(context.Context, StagePin) (release func(), err error)
}

type attachedImport struct {
	attachmentCaller context.Context
	journalOwner     preparedImport
	attachedTree     worker.StageRoot
	checkStorage     func(context.Context, worker.StagePhase) error
}

// Obtain this value only inside the storage postcheck's synchronous
// borrow. Match the exact guard even when copies of a launch are equal.
// The original setup context has ended. Use the receiving scope now.
func (l importLaunch) attachStorage(ctx, initial context.Context, r StageReceipt, pin StagePin, owner stageStorage) (attachedImport, error) {
	var none attachedImport
	p := pin.pinnedSetup
	if util.IsNilInterface(ctx) || util.IsNilInterface(initial) || util.IsNilInterface(owner) || p == nil || p.setupOrigin != r.completedSetup {
		return none, ErrTransferConflict
	}
	journal, err := l.afterSetup(r)
	if err != nil {
		return none, err
	}
	if !p.setupAttached.CompareAndSwap(false, true) {
		return none, ErrTransferBusy
	}
	check := func(work context.Context, phase worker.StagePhase) error {
		if err := l.launchGuard.checkStorageWork(ctx, work); err != nil {
			return err
		}
		var err error
		switch phase {
		case worker.StageEmpty:
			err = owner.CheckEmptyImport(work, pin)
		case worker.StageDelivered:
			err = owner.CheckDeliveredImport(work, pin)
		default:
			return ErrTransferConflict
		}
		if stopped := l.launchGuard.checkStorageWork(ctx, work); stopped != nil {
			return stopped
		}
		return err
	}
	if err := check(initial, worker.StageEmpty); err != nil {
		return none, err
	}
	return attachedImport{attachmentCaller: ctx, journalOwner: journal, attachedTree: p.setupTree, checkStorage: check}, nil
}

// The caller that lent the stage can end independently of the worker.
// Observe both contexts directly across blocking operations.
func (i attachedImport) checkAttachment(work context.Context) error {
	return i.journalOwner.preparedLaunch.launchGuard.checkStorageWork(i.attachmentCaller, work)
}

// CheckImportClaim joins independent checks at both starts, both root
// submissions and the comparison. Never run a storage callback while
// holding a bbolt transaction, the capacity mutex or the worker mutex.
func (i attachedImport) CheckImportClaim(ctx context.Context, link stream.ReceiverLink, t migration.Transfer, attempt worker.LaunchAttempt) error {
	if i.checkStorage == nil {
		return ErrTransferConflict
	}
	if err := i.checkAttachment(ctx); err != nil {
		return err
	}
	if err := i.journalOwner.checkImportJournal(ctx, link, t, attempt); err != nil {
		return err
	}
	if err := i.checkAttachment(ctx); err != nil {
		return err
	}
	phase, err := i.attachedTree.PhaseAt(attempt, t)
	if err != nil {
		return ErrTransferConflict
	}
	if err := i.checkStorage(ctx, phase); err != nil {
		return err
	}
	if err := i.journalOwner.checkImportJournal(ctx, link, t, attempt); err != nil {
		return err
	}
	return i.checkAttachment(ctx)
}

// checkImportReturn stays inside the receiving borrow and the storage
// reservation. Only the second observation may escape the storage wait.
// A failed check leaves the claim charged for independent reconciliation.
func (i attachedImport) checkImportReturn(ctx context.Context, x worker.Exclusive, received worker.ImportReturn) (worker.CheckedImport, error) {
	var none worker.CheckedImport
	if i.checkStorage == nil {
		return none, ErrTransferConflict
	}
	if _, err := i.checkReturnedImportOwner(ctx, x, received); err != nil {
		return none, err
	}
	// The worker has checked authenticated delivery and a successful
	// comparison. The stage is no longer eligible for the empty check.
	if err := i.checkStorage(ctx, worker.StageDelivered); err != nil {
		return none, err
	}
	return i.checkReturnedImportOwner(ctx, x, received)
}

func (i attachedImport) checkReturnedImportOwner(ctx context.Context, x worker.Exclusive, received worker.ImportReturn) (worker.CheckedImport, error) {
	var none worker.CheckedImport
	if err := i.checkAttachment(ctx); err != nil {
		return none, err
	}
	l := i.journalOwner.preparedLaunch
	link := l.pullingPair.receiverLink
	checked, err := l.executionClaim.CheckImportReturn(x, received, i.attachedTree, link, l.transfer, l.launchGuard.volumeDevice)
	if stopped := i.checkAttachment(ctx); stopped != nil {
		return none, stopped
	}
	if err != nil {
		return none, ErrTransferBusy
	}
	_, err = i.journalOwner.confirmReader(checked)
	if stopped := i.checkAttachment(ctx); stopped != nil {
		return none, stopped
	}
	if err != nil {
		return none, err
	}
	return checked, nil
}

// The pool and journal can block after the file observations. Only
// the original command can provide a comparison after that wait.
func (i preparedImport) confirmReader(checked worker.CheckedImport) (worker.Comparison, error) {
	l := i.preparedLaunch
	var result worker.Comparison
	err := i.withImportOwner(l.pullingPair.receiverLink, l.transfer, func(domain claimedWorkerDomain) error {
		stamp, compared, err := checked.CheckReturnedImportDomain()
		if err := domain.requireDomain(stamp, err); err != nil {
			return err
		}
		result = compared
		return nil
	})
	if err != nil {
		return worker.Comparison{}, err
	}
	return result, nil
}
