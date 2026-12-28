package shared

import (
	"context"
	"fmt"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
	"github.com/manifest-network/fred/internal/util"
)

// A paired receipt ceases to be current at claim time. A claimed
// worker needs the other side of that transition. The checkpoint was
// read and authenticated by the journal owner inside this transaction.
type claimedWorkerDomain struct{ expectedDomain string }

func (e epochCheckpoint) requireWorkerClaim(t migration.Transfer) (claimedWorkerDomain, error) {
	set, err := transferSet(t)
	if err != nil || e.Phase != workerClaimed || e.Epoch != t.Epoch || e.Volume != t.Volume ||
		e.SetSHA256 != set || !validCheckpointDigest(e.DomainSHA256) {
		return claimedWorkerDomain{}, ErrTransferConflict
	}
	return claimedWorkerDomain{expectedDomain: e.DomainSHA256}, nil
}

func (d claimedWorkerDomain) requireDomain(stamp string, err error) error {
	if err != nil || stamp != d.expectedDomain || stamp == "" {
		return ErrTransferBusy
	}
	return nil
}

// Caller holds the pool mutex. Reconcile the charged ledger, exact
// booking and next instance for both stage setup and worker effects.
func (s *RetentionStore) importClaimAt(tx *bolt.Tx, t migration.Transfer, previous *receivedPrefix) (claimedWorkerDomain, error) {
	var none claimedWorkerDomain
	r, err := s.importOwner(tx, s, t.Source.Intent.Key(), t.DestinationFence)
	if err != nil {
		return none, err
	}
	if err := r.checkImportInstance(t); err != nil {
		return none, err
	}
	if !previous.sameMembers(r.Received) {
		return none, ErrTransferConflict
	}
	return r.importCheckpoint.requireWorkerClaim(t)
}

// A session or mutation can expire while a local read is blocked. The
// timer that cancels work may run later than the actual deadline.
func checkClaimContext(ctx context.Context) error {
	if util.IsNilInterface(ctx) {
		return ErrTransferConflict
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if by, ok := ctx.Deadline(); ok && !time.Now().Before(by) {
		return context.DeadlineExceeded
	}
	return nil
}

// The worker may observe its cancellation later than the caller that
// opened the storage reservation. Check each lifetime directly.
func checkClaimPair(caller, work context.Context) error {
	if err := checkClaimContext(caller); err != nil {
		return err
	}
	return checkClaimContext(work)
}

// checkExportJournal checks local custody only. The stream owner still
// checks the live grant and session after these potentially blocking
// reads. No source lock or transaction crosses process creation.
func (l exportLaunch) checkExportJournal(ctx context.Context, link stream.SenderLink, t migration.Transfer, x worker.Exclusive, a worker.LaunchAttempt) error {
	if err := checkClaimContext(ctx); err != nil {
		return err
	}
	return l.withExportOwner(link, t, func(domain claimedWorkerDomain) error {
		if err := checkClaimContext(ctx); err != nil {
			return err
		}
		return domain.requireDomain(l.executionClaim.CheckSendingAttempt(x, a, t.Source.Intent.Source, l.launchGuard.volumeDevice))
	})
}

// Only lock contention can leave the initial source opening unspent.
// A stale worker claim also reports ErrTransferBusy, but requires drain.
var errExportLockBusy = fmt.Errorf("%w: source journal lock held", ErrTransferBusy)

// These reads can run inside a storage reservation. Never wait for a
// lease owner or a journal command that could need the reserved roots.
// Only the borrow and command checks run under the journal locks.
func (l exportLaunch) withExportOwner(link stream.SenderLink, t migration.Transfer, check func(claimedWorkerDomain) error) error {
	p := l.sendingPair
	v := p.exportAttemptReceipt.sending
	if check == nil || v == nil || !v.settlement.valid() || link != p.senderLink || !link.Matches(v.channel) || t != l.transfer || t.Validate() != nil {
		return ErrTransferConflict
	}
	s := v.settlement
	unlock, ok := s.tryLockLease(v.pin.sourceClaim.Request.Intent.SourceLease)
	if !ok {
		return errExportLockBusy
	}
	defer unlock()
	if !s.retentions.sourceCommands.TryLock() {
		return errExportLockBusy
	}
	defer s.retentions.sourceCommands.Unlock()
	source, volumes, err := s.currentExportLocked(v.pin, v.target)
	if err != nil {
		return err
	}
	return s.retentions.view(func(tx *bolt.Tx) error {
		r, err := v.pin.exportOwner(tx)
		if err != nil {
			return err
		}
		if err := v.pin.checkExportScope(source, volumes, t); err != nil {
			return err
		}
		domain, err := r.exportCheckpoint.requireWorkerClaim(t)
		if err != nil {
			return err
		}
		return check(domain)
	})
}

// A bare importLaunch can request preparation. Only a completed stage
// for this very claim yields an owner for the receiving worker.
type preparedImport struct{ preparedLaunch importLaunch }

func (l importLaunch) afterSetup(r StageReceipt) (preparedImport, error) {
	if l.preparationSpent == nil || r.completedSetup == nil || *r.completedSetup != l || !l.preparationSpent.Load() {
		return preparedImport{}, ErrTransferConflict
	}
	return preparedImport{preparedLaunch: l}, nil
}

// checkImportJournal remains required after the data exchange. The reader
// checks the original session window separately. Neither the checkpoint
// nor a spent preparation can renew a grant or extend the session.
func (i preparedImport) checkImportJournal(ctx context.Context, link stream.ReceiverLink, t migration.Transfer, a worker.LaunchAttempt) error {
	if err := checkClaimContext(ctx); err != nil {
		return err
	}
	return i.withImportOwner(link, t, func(domain claimedWorkerDomain) error {
		if err := checkClaimContext(ctx); err != nil {
			return err
		}
		l := i.preparedLaunch
		return domain.requireDomain(l.executionClaim.CheckAttempt(a, t.Source.Intent.Destination, l.launchGuard.volumeDevice))
	})
}

// Both the live command and the completed reader require this exact
// booking, epoch, instance and domain. Only the worker check runs with
// the pool and journal locked. Neither path calls storage here.
func (i preparedImport) withImportOwner(link stream.ReceiverLink, t migration.Transfer, check func(claimedWorkerDomain) error) error {
	l := i.preparedLaunch
	p := l.pullingPair
	v := p.importAttemptReceipt.pulling
	if check == nil || v == nil || v.store == nil || link != p.receiverLink || !link.Matches(v.channel) || t != l.transfer || t.Validate() != nil {
		return ErrTransferConflict
	}
	s := v.store
	pool, err := s.destinationPool()
	if err != nil {
		return err
	}
	// An active loader may be waiting for its volume. As on the source,
	// leave the claim in place on contention, without waiting for a
	// competing capacity transaction on the process-creating thread.
	if !pool.mu.TryLock() {
		return ErrTransferBusy
	}
	defer pool.mu.Unlock()
	return s.view(func(tx *bolt.Tx) error {
		domain, err := s.importClaimAt(tx, t, l.earlierMembers)
		if err != nil {
			return err
		}
		return check(domain)
	})
}
