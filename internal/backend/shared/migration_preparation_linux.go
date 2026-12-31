package shared

import (
	"context"
	"sync/atomic"

	bolt "go.etcd.io/bbolt"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// StagePermit grants one local preparation attempt. All copies of the
// underlying launch share the same spent bit. A failed or interrupted
// operation still requires independent reconciliation of the claim.
type StagePermit struct{ claimedImport *importLaunch }

// StageReceipt is issued to the storage owner only after successful
// setup under the original borrow. It proves neither the identity of a
// reopened volume nor permission to publish its contents.
type StageReceipt struct{ completedSetup *importLaunch }

// StageGuard is borrowed only by the storage owner for one operation.
// It grants no process, cleanup or publication rights.
type StageGuard struct{ activePreparation *preparationScope }

type preparationScope struct {
	ctx      context.Context
	launch   *importLaunch
	borrow   worker.Exclusive
	pinSpent atomic.Bool
}

func (l importLaunch) stagePermit() StagePermit {
	if l.preparationSpent == nil {
		return StagePermit{}
	}
	return StagePermit{claimedImport: &l}
}

func (l *importLaunch) matchesStage(s *RetentionStore, t migration.Transfer, device uint64) bool {
	if l == nil || l.preparationSpent == nil || s == nil || t != l.transfer || device == 0 || t.Validate() != nil {
		return false
	}
	p := l.pullingPair
	v := p.importAttemptReceipt.pulling
	dev := l.launchGuard.volumeDevice
	return v != nil && v.store == s && p.receiverLink.Matches(v.channel) &&
		device == unix.Mkdev(dev.Major, dev.Minor)
}

// WithStage keeps the exact kernel lock until the action returns. The
// storage owner derives the transfer and filesystem device locally and
// must check the guard again at every mutation boundary. Do not hold the
// capacity mutex, the worker mutex or a bbolt transaction during disk I/O.
func (p StagePermit) WithStage(ctx context.Context, s *RetentionStore, t migration.Transfer, device uint64, action func(StageGuard) error) (StageReceipt, error) {
	var none StageReceipt
	l := p.claimedImport
	if util.IsNilInterface(ctx) || action == nil || !l.matchesStage(s, t, device) {
		return none, ErrTransferConflict
	}
	g := l.launchGuard
	if err := g.checkStorageContext(ctx); err != nil {
		return none, err
	}
	if l.preparationSpent.Load() {
		return none, ErrTransferBusy
	}
	// A different borrower can temporarily occupy this worker. Only
	// spend the attempt once we have entered the exclusive section.
	entered := false
	err := g.idleGroup.WithExclusive(t.Source.Intent.Destination, g.volumeDevice, func(x worker.Exclusive) error {
		entered = true
		if err := g.checkStorageContext(ctx); err != nil {
			return err
		}
		if !l.preparationSpent.CompareAndSwap(false, true) {
			return ErrTransferBusy
		}
		guard := StageGuard{activePreparation: &preparationScope{ctx: ctx, launch: l, borrow: x}}
		if err := guard.Check(s, t, device); err != nil {
			return err
		}
		if err := action(guard); err != nil {
			return err
		}
		return guard.Check(s, t, device)
	})
	if !entered {
		return none, ErrTransferBusy
	}
	if err != nil {
		return none, err
	}
	if err := g.checkStorageContext(ctx); err != nil {
		return none, err
	}
	return StageReceipt{completedSetup: l}, nil
}

// Check joins the original session to the exact claimed epoch and
// charged booking after taking exclusive access. A copied Idle cannot
// drain it between this check and the synchronous disk operation.
func (g StageGuard) Check(s *RetentionStore, t migration.Transfer, device uint64) error {
	a := g.activePreparation
	if a == nil || !a.launch.matchesStage(s, t, device) {
		return ErrTransferConflict
	}
	return a.launch.checkStageBorrow(a.ctx, a.borrow, s)
}

// Check the unused slot under the booking before setup or receiving.
// The caller has already matched the store, scope and local device.
func (l *importLaunch) checkStageBorrow(ctx context.Context, x worker.Exclusive, s *RetentionStore) error {
	t := l.transfer
	if err := l.launchGuard.checkStorageContext(ctx); err != nil {
		return err
	}
	p, err := s.destinationPool()
	if err != nil {
		return err
	}
	// Storage can already be holding a private stage. As for a
	// running reader, leave the claim charged on pool contention.
	if !p.mu.TryLock() {
		return ErrTransferBusy
	}
	defer p.mu.Unlock()
	return s.view(func(tx *bolt.Tx) error {
		domain, err := s.importClaimAt(tx, t, l.earlierMembers)
		if err != nil {
			return err
		}
		if err := domain.requireDomain(l.executionClaim.CheckBorrow(x, t.Source.Intent.Destination, l.launchGuard.volumeDevice)); err != nil {
			return err
		}
		v := l.pullingPair.importAttemptReceipt.pulling
		grant, err := stream.ConfirmImport(v.channel, s.migrationAuthority)
		if err != nil || grant != t {
			return ErrTransferConflict
		}
		return l.launchGuard.checkStorageContext(ctx)
	})
}
