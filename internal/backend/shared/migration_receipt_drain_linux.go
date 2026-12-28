package shared

import (
	"context"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

// DrainedImport ties a local receiver result to a separately authenticated
// drain. The worker lock has been released. This value is neither a current
// storage check nor authority to refund, expose data or advance the epoch.
type DrainedImport struct{ drainedReceipt PrivateImportReceipt }

// receiptOwner is stricter than ordinary drain reconciliation. Do not
// issue progress evidence on a host with incomplete accounting. Cleanup
// can still use the normal drain command without minting a receipt.
func (s *RetentionStore) receiptOwner(tx *bolt.Tx, v PrivateImportReceipt) (*destinationRecord, error) {
	if s.destinationConfig.Pool.accountingBlockedLocked() {
		return nil, ErrResourceAccountingIncomplete
	}
	t := v.receiptScope
	return s.importOwner(tx, v.receiptStore, t.Source.Intent.Key(), t.DestinationFence)
}

// DrainPrivateImport reacquires the original worker group on the original
// device, independently of the completed transfer. Replaying a lost reply
// requires the same checks, including the live drain grant. Persist only
// the dirty checkpoint. A later receipt transaction still owes storage
// verification and the exact predecessor.
func (s *RetentionStore) DrainPrivateImport(ctx context.Context, r PrivateImportReceipt, group worker.Domain, cmd migration.DrainImport) (DrainedImport, error) {
	var none DrainedImport
	if s == nil || r.receiptStore != s {
		return none, ErrTransferConflict
	}
	t := r.receiptScope
	authorize := func() error {
		if err := checkClaimContext(ctx); err != nil {
			return err
		}
		scope, err := s.migrationAuthority.DrainImport(cmd)
		if err != nil {
			return err
		}
		if scope != t {
			return ErrTransferConflict
		}
		return nil
	}
	if err := authorize(); err != nil {
		return none, err
	}
	local := t.Source.Intent.Destination
	err := withinWorkerDomain(ctx, group, local, r.receiptDevice, func(g workerGuard) error {
		return s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
			record, err := s.receiptOwner(tx, r)
			if err != nil {
				return nil, err
			}
			e := record.importCheckpoint
			// A stale receipt can name the same worker group as its
			// successor. Reject it before consulting the live domain.
			if (e.Phase != workerClaimed && e.Phase != workerDirty) || !record.nextInstance(t.Volume) {
				return nil, ErrTransferConflict
			}
			current, err := record.describedImport(e.Volume, e.Epoch)
			if err != nil {
				return nil, err
			}
			if current != t {
				return nil, ErrTransferConflict
			}
			if err := r.receiptDomain.requireDomain(e.DomainSHA256, nil); err != nil {
				return nil, err
			}
			if err := authorize(); err != nil {
				return nil, err
			}
			if e.Phase == workerDirty {
				// Plain reconciliation is idempotent here. A new evidence
				// value also requires a fresh check on this locked group.
				err = r.receiptDomain.requireDomain(g.checkWorker(local))
			}
			var changed *destinationRecord
			if err == nil {
				// For a claim, drainImport checks vacancy and the stamp.
				changed, err = s.drainImport(record, cmd, g)
			}
			// The kernel check may itself have failed because the caller
			// expired. Preserve that error instead of reporting a busy group.
			if lifetimeErr := authorize(); lifetimeErr != nil {
				return nil, lifetimeErr
			}
			return changed, err
		})
	})
	if err != nil {
		return none, err
	}
	// Cancellation during commit can leave a durable dirty record.
	// Withhold the local result and allow the exact drain to be retried.
	if err := authorize(); err != nil {
		return none, err
	}
	return DrainedImport{drainedReceipt: r}, nil
}
