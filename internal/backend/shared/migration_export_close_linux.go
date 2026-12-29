package shared

import (
	"context"
	"errors"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

// ClosedExportSet reports a durable stop on A. A later abort may already
// have transferred the pin to protected recovery. This historical result
// grants no file access, ownership, deletion or activation rights.
type ClosedExportSet struct {
	closingStore    *RetentionStore
	finalExport     transferPosition
	closingChecksum string
}

// ClosesTransfer compares an observed stop with A's exact final scope.
// It does not check current ownership or any fact about B.
func (v ClosedExportSet) ClosesTransfer(last migration.Transfer) bool {
	return v.closingStore != nil && validCheckpointDigest(v.closingChecksum) && v.finalExport.matchesTransfer(last)
}

var ErrExportClosureUnknown = errors.New("source export closure requires reconciliation")

// CloseExports retires no grant itself. Finish or revoke every admission
// first, then name the exact last local epoch with a separate command.
// A lost response can be retried with a fresh pin and command.
func (s *CloseSettlement) CloseExports(ctx context.Context, pin RetainedSourcePin, target migration.Target, cmd migration.CloseExports) (ClosedExportSet, error) {
	var none, result ClosedExportSet
	if !s.valid() || pin.issuer != s.retentions || pin.Fence() == 0 {
		return none, ErrTransferConflict
	}
	if err := checkClaimContext(ctx); err != nil {
		return none, err
	}
	if _, ok := ctx.Deadline(); !ok {
		return none, ErrTransferConflict
	}
	store := s.retentions
	last, err := store.migrationAuthority.CloseExports(cmd)
	if err != nil {
		return none, err
	}
	authorize := func() error {
		if err := checkClaimContext(ctx); err != nil {
			return err
		}
		_, err := store.migrationAuthority.CloseExports(cmd)
		return err
	}
	wrote := false
	err = func() error {
		unlock := s.lockMigrationSource(pin.sourceClaim.Request.Intent.SourceLease)
		defer unlock()
		source, volumes, err := s.currentExportLocked(pin, target)
		if err != nil {
			return err
		}
		if err := pin.checkExportScope(source, volumes, last); err != nil {
			return err
		}
		if err := store.update(func(tx *bolt.Tx) error {
			r, err := pin.exportOwner(tx)
			if err != nil {
				return err
			}
			stopped, err := r.exportCheckpoint.closeExportSet(last)
			if err != nil {
				return err
			}
			if err := authorize(); err != nil {
				return err
			}
			if stopped == r.exportCheckpoint {
				return nil
			}
			r.exportCheckpoint = stopped
			if err := writeMigrationSource(tx.Bucket(migrationSourcesBucket), *r); err != nil {
				return err
			}
			// The closure can now commit. Refusals above roll back, and a
			// replay that observed the same stop made no change.
			wrote = true
			return nil
		}); err != nil {
			return err
		}
		return store.view(func(tx *bolt.Tx) error {
			r, err := pin.exportOwner(tx)
			if err != nil {
				return err
			}
			got := r.exportCheckpoint
			if _, err := got.closeExportSet(last); err != nil || got.Phase != workerExportClosed {
				return errInvalidCheckpoint
			}
			result = ClosedExportSet{closingStore: store, finalExport: got.transferPosition(), closingChecksum: got.Checksum}
			return nil
		})
	}()
	// Waiting for commit, readback or lock release may outlast either
	// lifetime. Never report success from an earlier authority check.
	if err == nil {
		err = authorize()
	}
	if err != nil {
		if wrote {
			return none, errors.Join(ErrExportClosureUnknown, err)
		}
		return none, err
	}
	return result, nil
}
