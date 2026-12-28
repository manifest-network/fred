package shared

import (
	"context"
	"slices"
	"sync/atomic"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

// Keep the launch comparable by identity even when a caller supplies
// a context whose concrete value contains a slice or map. All permit
// copies refer to the lifetime of the original kernel borrow.
type workerLifetime struct{ ctx context.Context }

// A guard borrows the kernel lock for the duration of one operation.
// It carries no authority to open a volume or to launch a program.
type workerGuard struct {
	idleGroup     worker.Idle
	volumeDevice  worker.Device
	domainContext *workerLifetime
}

// The kernel lease is scoped to this call. An escaped guard cannot
// recheck on another device or after the descriptor has been closed.
func withinWorkerDomain(ctx context.Context, domain worker.Domain, local migration.Peer, device worker.Device, action func(workerGuard) error) error {
	if action == nil {
		return ErrTransferConflict
	}
	return domain.WithIdle(ctx, local, device, func(idle worker.Idle) error {
		return action(workerGuard{idleGroup: idle, volumeDevice: device, domainContext: &workerLifetime{ctx: ctx}})
	})
}

// The adapter may supply a context unrelated to the domain. Neither
// lifetime substitutes for the other at a storage boundary.
func (g workerGuard) checkStorageContext(ctx context.Context) error {
	if g.domainContext == nil {
		return ErrTransferConflict
	}
	return checkClaimPair(ctx, g.domainContext.ctx)
}

// Cancellation of the derived work can lag either parent. Read all
// three directly before and after a storage or journal wait.
func (g workerGuard) checkStorageWork(caller, work context.Context) error {
	if err := g.checkStorageContext(caller); err != nil {
		return err
	}
	return checkClaimContext(work)
}

// Storage can shorten the lifetime with a shutdown or mutation
// context. Even a separate context cannot extend the worker's domain.
// Check the original storage caller separately around blocking reads.
func (g workerGuard) storageWork(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if err := g.checkStorageContext(ctx); err != nil {
		return nil, nil, err
	}
	var work context.Context
	var stop context.CancelFunc
	if by, ok := g.domainContext.ctx.Deadline(); ok {
		work, stop = context.WithDeadline(ctx, by)
	} else {
		work, stop = context.WithCancel(ctx)
	}
	detach := context.AfterFunc(g.domainContext.ctx, stop)
	release := func() {
		detach()
		stop()
	}
	if err := g.checkStorageContext(ctx); err != nil {
		release()
		return nil, nil, err
	}
	return work, release, nil
}

func (g workerGuard) checkWorker(peer migration.Peer) (string, error) {
	return g.idleGroup.Check(peer, g.volumeDevice)
}

// Keep roles and the exact borrowed lock separate even after commit.
// A copied paired receipt no longer passes Current after a successful
// claim. A launch must still check the grant and lock at point of use.
type exportLaunch struct {
	sourceOpenSpent *atomic.Bool
	sendingPair     PairedExport
	launchGuard     workerGuard
	executionClaim  worker.LaunchClaim
	transfer        migration.Transfer
}
type importLaunch struct {
	earlierMembers   *receivedPrefix
	layoutLimit      int
	preparationSpent *atomic.Bool
	pullingPair      PairedImport
	launchGuard      workerGuard
	executionClaim   worker.LaunchClaim
	transfer         migration.Transfer
}

func (g workerGuard) claimExport(p PairedExport) (exportLaunch, error) {
	var none exportLaunch
	scope, err := p.Current()
	if err != nil {
		return none, err
	}
	v := p.exportAttemptReceipt.sending
	s := v.settlement
	unlock := s.lockMigrationSource(v.pin.sourceClaim.Request.Intent.SourceLease)
	defer unlock()
	source, volumes, err := s.currentExportLocked(v.pin, v.target)
	if err != nil {
		return none, err
	}
	var claim worker.LaunchClaim
	err = s.retentions.update(func(tx *bolt.Tx) error {
		current, err := v.pin.exportOwner(tx)
		if err != nil {
			return err
		}
		if err := v.pin.checkExportScope(source, volumes, scope); err != nil {
			return err
		}
		var stamp string
		claim, stamp, err = g.idleGroup.ReserveLaunch(scope.Source.Intent.Source, g.volumeDevice)
		if err != nil {
			return err
		}
		grant, err := stream.ConfirmExport(v.channel, s.retentions.migrationAuthority)
		if err != nil || grant != scope {
			return ErrTransferConflict
		}
		current.exportCheckpoint, err = current.exportCheckpoint.spendLaunch(scope, stamp)
		if err != nil {
			return err
		}
		return writeMigrationSource(tx.Bucket(migrationSourcesBucket), *current)
	})
	if err != nil {
		return none, err
	}
	return exportLaunch{sourceOpenSpent: new(atomic.Bool), sendingPair: p, launchGuard: g, executionClaim: claim, transfer: scope}, nil
}

func (g workerGuard) claimImport(p PairedImport) (importLaunch, error) {
	var none importLaunch
	scope, err := p.Current()
	if err != nil {
		return none, err
	}
	v := p.importAttemptReceipt.pulling
	s := v.store
	var claim worker.LaunchClaim
	var limit int
	var earlier *receivedPrefix
	err = s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		r, err := s.importOwner(tx, s, scope.Source.Intent.Key(), scope.DestinationFence)
		if err != nil {
			return nil, err
		}
		if err := r.checkImportInstance(scope); err != nil {
			return nil, err
		}
		// The booking includes services without volumes. Once the first
		// receipt commits, its durable count fixes the rest of the set.
		if r.Received == nil {
			limit, err = backend.ValidateOperationQuantities(r.Booking.Target.Items)
			if err != nil {
				return nil, ErrTransferConflict
			}
		} else {
			// Keep a detached prefix for both pinning and final comparison.
			// Subsequent owner reads must match every prior member.
			previous := *r.Received
			previous.Members = slices.Clone(r.Received.Members)
			earlier = &previous
			limit = previous.Durable
		}
		var stamp string
		claim, stamp, err = g.idleGroup.ReserveLaunch(scope.Source.Intent.Destination, g.volumeDevice)
		if err != nil {
			return nil, err
		}
		grant, err := stream.ConfirmImport(v.channel, s.migrationAuthority)
		if err != nil || grant != scope {
			return nil, ErrTransferConflict
		}
		r.importCheckpoint, err = r.importCheckpoint.spendLaunch(scope, stamp)
		if err != nil {
			return nil, err
		}
		return r, nil
	})
	if err != nil {
		return none, err
	}
	return importLaunch{
		preparationSpent: new(atomic.Bool), pullingPair: p, launchGuard: g,
		executionClaim: claim, transfer: scope, layoutLimit: limit, earlierMembers: earlier,
	}, nil
}
