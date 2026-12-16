package shared

import (
	"context"

	bolt "go.etcd.io/bbolt"
	"golang.org/x/sys/unix"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

// StagePermit grants one local preparation attempt. All copies of the
// underlying launch share the same spent bit. A failed or interrupted
// operation still requires independent reconciliation of the claim.
type StagePermit struct{ claimedImport *importLaunch }

// StageGuard is borrowed only by the storage owner for one operation.
// It grants no process, cleanup or publication rights.
type StageGuard struct{ activePreparation *preparationScope }

type preparationScope struct {
	ctx    context.Context
	launch *importLaunch
	borrow worker.Exclusive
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
func (p StagePermit) WithStage(ctx context.Context, s *RetentionStore, t migration.Transfer, device uint64, action func(StageGuard) error) error {
	l := p.claimedImport
	if ctx == nil || action == nil || !l.matchesStage(s, t, device) {
		return ErrTransferConflict
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.preparationSpent.Load() {
		return ErrTransferBusy
	}
	g := l.launchGuard
	// A different borrower can temporarily occupy this worker. Only
	// spend the attempt once we have entered the exclusive section.
	entered := false
	err := g.idleGroup.WithExclusive(t.Source.Intent.Destination, g.volumeDevice, func(x worker.Exclusive) error {
		entered = true
		if !l.preparationSpent.CompareAndSwap(false, true) {
			return ErrTransferBusy
		}
		guard := StageGuard{activePreparation: &preparationScope{ctx: ctx, launch: l, borrow: x}}
		if err := guard.Check(s, t, device); err != nil {
			return err
		}
		return action(guard)
	})
	if !entered {
		return ErrTransferBusy
	}
	return err
}

// Check joins the original session to the exact claimed epoch and
// charged booking after taking exclusive access. A copied Idle cannot
// drain it between this check and the synchronous disk operation.
func (g StageGuard) Check(s *RetentionStore, t migration.Transfer, device uint64) error {
	a := g.activePreparation
	if a == nil || !a.launch.matchesStage(s, t, device) {
		return ErrTransferConflict
	}
	if err := a.ctx.Err(); err != nil {
		return err
	}
	p, err := s.destinationPool()
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return s.view(func(tx *bolt.Tx) error {
		r, err := s.importOwner(tx, s, t.Source.Intent.Key(), t.DestinationFence)
		if err != nil {
			return err
		}
		if err := r.checkImportInstance(t); err != nil {
			return err
		}
		e := r.importCheckpoint
		set, err := transferSet(t)
		if err != nil || e.Phase != workerClaimed || e.Epoch != t.Epoch || e.Volume != t.Volume || e.SetSHA256 != set {
			return ErrTransferConflict
		}
		stamp, err := a.borrow.Check(t.Source.Intent.Destination, a.launch.launchGuard.volumeDevice)
		if err != nil || stamp != e.DomainSHA256 {
			return ErrTransferBusy
		}
		v := a.launch.pullingPair.importAttemptReceipt.pulling
		grant, err := stream.ConfirmImport(v.channel, s.migrationAuthority)
		if err != nil || grant != t {
			return ErrTransferConflict
		}
		return a.ctx.Err()
	})
}
