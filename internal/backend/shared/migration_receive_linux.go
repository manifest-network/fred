package shared

import (
	"context"
	"sync/atomic"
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
	receiveContext context.Context
	stopReceive    context.CancelFunc
	receiverBorrow worker.Exclusive
	receiverOwner  attachedImport
	receiverSpent  atomic.Bool
	syncWindow     stageSyncWindow
}

// ReceivedStage identifies a completed worker inside storage. There is
// no observation until the storage owner also finishes successfully.
type ReceivedStage struct {
	receivedOpening *receiveOpening
	receivedDomain  worker.CheckedImport
	receivedUntil   time.Time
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
	if err := ctx.Err(); err != nil {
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
		work, stop := context.WithCancel(ctx)
		defer stop()
		i, err := l.attachStorage(ctx, r, pin, owner)
		if err != nil {
			return err
		}
		a := &receiveOpening{receiveContext: work, stopReceive: stop, receiverBorrow: x, receiverOwner: i, syncWindow: stageSyncWindow{windowPin: pin}}
		var issued *ReceivedStage
		got, err := func() (SyncedStage, error) {
			defer func() { issued = a.syncWindow.closeSyncWindow() }()
			return action(StageReceiver{receivingOpening: a})
		}()
		if err != nil {
			return err
		}
		if issued == nil || got.syncResult != issued || issued.receivedOpening != a {
			return ErrTransferConflict
		}
		observed, err := i.journalOwner.confirmReader(issued.receivedDomain)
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
	return result, nil
}

// Cancellation of the storage step may propagate asynchronously. Check
// its context directly on both sides of each blocking claim inspection.
type receivingStep struct {
	stepContext context.Context
	stepOwner   attachedImport
}

func (s receivingStep) CheckImportClaim(ctx context.Context, link stream.ReceiverLink, t migration.Transfer, attempt worker.LaunchAttempt) error {
	if util.IsNilInterface(s.stepContext) || s.stepContext.Err() != nil {
		return ErrTransferConflict
	}
	if err := s.stepOwner.CheckImportClaim(ctx, link, t, attempt); err != nil {
		return err
	}
	return s.stepContext.Err()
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
	if !a.receiverSpent.CompareAndSwap(false, true) {
		return none, ErrTransferBusy
	}
	detach := context.AfterFunc(bound, a.stopReceive)
	defer detach()
	if err := bound.Err(); err != nil {
		return none, err
	}
	work := a.receiveContext
	if by, ok := bound.Deadline(); ok {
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
	checked, err := i.checkImportReturn(work, a.receiverBorrow, proof)
	if err != nil {
		return none, err
	}
	if !detach() || bound.Err() != nil || work.Err() != nil {
		return none, ErrTransferBusy
	}
	by, _ := work.Deadline()
	return ReceivedStage{receivedOpening: a, receivedDomain: checked, receivedUntil: by, receivedStep: bound}, nil
}
