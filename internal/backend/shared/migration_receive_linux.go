package shared

import (
	"context"
	"sync"
	"time"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// ReceivePermit is the destination counterpart of SendPermit. Only
// this permit can continue from its own successful stage preparation.
type ReceivePermit struct{ setupPermit StagePermit }

// StageReceiver operates on the attached files only once. It cannot
// select a session, substitute another stage or return a comparison.
type StageReceiver struct{ receivingOpening *receiveOpening }

type receiveOpening struct {
	receiveContext  context.Context
	stopReceive     context.CancelFunc
	receiverBorrow  worker.Exclusive
	receiverOwner   attachedImport
	receiveState    sync.Mutex
	receiveStarted  bool
	receiveRetiring bool
	receiveDone     chan struct{}
	syncWindow      stageSyncWindow
}

func (a *receiveOpening) beginReceive() (func(), bool) {
	a.receiveState.Lock()
	defer a.receiveState.Unlock()
	if a.receiveStarted || a.receiveRetiring {
		return nil, false
	}
	done := make(chan struct{})
	a.receiveStarted = true
	a.receiveDone = done
	return func() { close(done) }, true
}

func (a *receiveOpening) retireReceive() {
	a.receiveState.Lock()
	a.receiveRetiring = true
	done := a.receiveDone
	a.receiveState.Unlock()
	if a.stopReceive != nil {
		a.stopReceive()
	}
	if done != nil {
		<-done
	}
}

// ReceivedStage identifies a completed worker inside storage. There is
// no observation until the storage owner also finishes successfully.
type ReceivedStage struct {
	receivedOpening *receiveOpening
	receivedDomain  worker.CheckedImport
	receivedUntil   time.Time
	receivedWork    context.Context
	receivedStep    context.Context
}

// ComparedStage records only a local comparison. It grants no right
// to activate, settle or release the instance.
type ComparedStage struct {
	localComparison worker.Comparison
	comparedSetup   StageReceipt
	comparedLayout  StageLayout
	comparedUntil   time.Time
	// Seal the original owner and pin inside this comparison. The
	// receipt alone cannot select a replacement on replay.
	holdReceipt func(context.Context) (func(), error)
}

func (l importLaunch) receivePermit() ReceivePermit {
	return ReceivePermit{setupPermit: l.stagePermit()}
}

// Preparation grants only setup. Copies share the original reservation.
func (p ReceivePermit) Preparation() StagePermit { return p.setupPermit }

// WithReceiver holds the original worker through the storage step and
// its postcheck. A failed or missing receipt never exports a comparison.
func (p ReceivePermit) WithReceiver(ctx context.Context, r StageReceipt, pin StagePin, owner stageStorage,
	action func(StageReceiver) (SyncedStage, error)) (ComparedStage, error) {
	var none ComparedStage
	l, b := p.setupPermit.claimedImport, pin.pinnedSetup
	if l == nil || r.completedSetup != l || b == nil || b.setupOrigin != l ||
		util.IsNilInterface(ctx) || util.IsNilInterface(owner) || action == nil {
		return none, ErrTransferConflict
	}
	if err := l.launchGuard.checkStorageContext(ctx); err != nil {
		return none, err
	}
	if _, err := l.afterSetup(r); err != nil {
		return none, err
	}
	v := l.pullingPair.importAttemptReceipt.pulling
	if v == nil || v.store == nil {
		return none, ErrTransferConflict
	}
	g := l.launchGuard
	var result ComparedStage
	err := g.idleGroup.WithExclusive(l.transfer.Source.Intent.Destination, g.volumeDevice, func(x worker.Exclusive) error {
		if err := l.checkStageBorrow(ctx, x, v.store); err != nil {
			return err
		}
		work, stop, err := g.storageWork(ctx)
		if err != nil {
			return err
		}
		defer stop()
		i, err := l.attachStorage(ctx, work, r, pin, owner)
		if err != nil {
			return err
		}
		a := &receiveOpening{receiveContext: work, stopReceive: stop, receiverBorrow: x, receiverOwner: i, syncWindow: stageSyncWindow{windowPin: pin}}
		// A callback can return without starting, return while a receive
		// is still active, or unwind in a panic. Retire every copy and
		// join any active receive before releasing the worker borrow.
		defer a.retireReceive()
		var issued *ReceivedStage
		got, err := func() (SyncedStage, error) {
			defer func() { issued = a.syncWindow.closeSyncWindow(a.stopReceive) }()
			return action(StageReceiver{receivingOpening: a})
		}()
		if err != nil {
			return err
		}
		if issued == nil || got.syncResult != issued || issued.receivedOpening != a {
			return ErrTransferConflict
		}
		if err := i.checkAttachment(issued.receivedWork); err != nil {
			return err
		}
		observed, err := i.journalOwner.confirmReader(issued.receivedDomain)
		if stopped := i.checkAttachment(issued.receivedWork); stopped != nil {
			return stopped
		}
		if err != nil {
			return err
		}
		// Normal storage cleanup can cancel the step after successful
		// sync. Its earlier deadline still applies after the journal wait.
		if err := checkAdapterReturn(ctx, issued.receivedUntil); err != nil {
			return err
		}
		result = ComparedStage{
			localComparison: observed, comparedSetup: r,
			comparedLayout: b.setupLayout, comparedUntil: issued.receivedUntil,
			holdReceipt: func(caller context.Context) (func(), error) {
				return owner.HoldDeliveredImport(caller, pin)
			},
		}
		return nil
	})
	if err != nil {
		return none, err
	}
	// The per-opening context was canceled during retirement. Recheck
	// both parents and the possibly earlier step deadline after joining.
	if err := g.checkStorageContext(ctx); err != nil {
		return none, err
	}
	if err := checkReturnDeadline(result.comparedUntil); err != nil {
		return none, err
	}
	return result, nil
}

// Cancellation of the storage step may propagate asynchronously. Check
// its context directly on both sides of each blocking claim inspection.
type receivingStep struct {
	stepContext context.Context
	stepOwner   attachedImport
}

func (s receivingStep) CheckImportClaim(ctx context.Context, link stream.ReceiverLink, t migration.Transfer, attempt worker.LaunchAttempt) error {
	if err := checkClaimContext(s.stepContext); err != nil {
		return err
	}
	if err := s.stepOwner.CheckImportClaim(ctx, link, t, attempt); err != nil {
		return err
	}
	return checkClaimContext(s.stepContext)
}

// ReceiveStage joins cancellation of the storage mutation while the
// worker is active. Normal cleanup of that step cancels its own context.
// Preserve any earlier deadline and the outer caller through the final
// check, even after detaching the cancellation callback.
func (v StageReceiver) ReceiveStage(bound context.Context) (ReceivedStage, error) {
	var none ReceivedStage
	a := v.receivingOpening
	if a == nil || util.IsNilInterface(bound) {
		return none, ErrTransferConflict
	}
	finish, ok := a.beginReceive()
	if !ok {
		return none, ErrTransferBusy
	}
	defer finish()
	detach := context.AfterFunc(bound, a.stopReceive)
	defer detach()
	if err := checkClaimContext(bound); err != nil {
		return none, err
	}
	work := a.receiveContext
	if by, ok := bound.Deadline(); ok {
		// The domain receipt still depends on this deadline while the
		// storage owner is doing its postcheck. The outer opening owns
		// cleanup of the derived context, even on a failed receive.
		limited, cancel := context.WithDeadline(work, by)
		context.AfterFunc(work, cancel)
		work = limited
	}
	i := a.receiverOwner
	l := i.journalOwner.preparedLaunch
	pair := l.pullingPair
	session := pair.importAttemptReceipt.pulling
	step := receivingStep{stepContext: bound, stepOwner: i}
	proof, err := l.executionClaim.ReceiveImport(work, a.receiverBorrow, l.launchGuard.volumeDevice,
		pair.receiverLink, session.channel, session.store.migrationAuthority, step, i.attachedTree)
	if err != nil {
		return none, err
	}
	// The cancellation callback can lag behind the step itself.
	if err := checkClaimContext(bound); err != nil {
		return none, err
	}
	checked, err := i.checkImportReturn(work, a.receiverBorrow, proof)
	if err != nil {
		return none, err
	}
	detached := detach()
	if err := checkClaimContext(bound); err != nil {
		return none, err
	}
	if !detached {
		return none, ErrTransferBusy
	}
	if err := i.checkAttachment(work); err != nil {
		return none, err
	}
	by, _ := work.Deadline()
	return ReceivedStage{receivedOpening: a, receivedDomain: checked, receivedWork: work, receivedUntil: by, receivedStep: bound}, nil
}
