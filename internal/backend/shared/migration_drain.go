package shared

import (
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

// A drain is a separate command. A late ordinary retirement cannot revoke
// an admitted session. Only the local owner can establish absence of a
// launch. The admission must be atomically spent before a launch becomes
// possible, so revoking an unspent admission also fences copied receipts.
const (
	workerDrained      workerPhase      = "drained"
	destinationDrained destinationPhase = "idle"
)

func (e epochCheckpoint) epochSettled() bool {
	return e.Reading == (readerHold{}) && e.workerSettled()
}

func (e epochCheckpoint) workerSettled() bool {
	switch e.Phase {
	case workerUnused, workerDrained, workerReceived, workerCleared, workerExportClosed:
		return true
	default:
		return false
	}
}

func (s *CloseSettlement) DrainExport(pin RetainedSourcePin, target migration.Target, command migration.DrainExport) error {
	return (workerGuard{}).drainExport(s, pin, target, command)
}

func (g workerGuard) drainExport(s *CloseSettlement, pin RetainedSourcePin, target migration.Target, command migration.DrainExport) error {
	if !s.valid() || pin.issuer != s.retentions || pin.Fence() == 0 {
		return ErrTransferConflict
	}
	store := s.retentions
	if _, err := store.migrationAuthority.DrainExport(command); err != nil {
		return err
	}
	unlock := s.lockMigrationSource(pin.sourceClaim.Request.Intent.SourceLease)
	defer unlock()
	source, volumes, err := s.currentExportLocked(pin, target)
	if err != nil {
		return err
	}
	return store.update(func(tx *bolt.Tx) error {
		current, err := pin.exportOwner(tx)
		if err != nil {
			return err
		}
		scope, err := store.migrationAuthority.DrainExport(command)
		if err != nil {
			return err
		}
		if err := pin.checkExportScope(source, volumes, scope); err != nil {
			return err
		}
		next, err := exportEpochs.reconcileWorker(current.exportCheckpoint, scope, g)
		if err != nil {
			return err
		}
		// Reading cgroup identity, limits and occupancy can block
		// past the signed command's deadline.
		if _, err := store.migrationAuthority.DrainExport(command); err != nil {
			return err
		}
		if next == current.exportCheckpoint {
			return nil
		}
		current.exportCheckpoint = next
		return writeMigrationSource(tx.Bucket(migrationSourcesBucket), *current)
	})
}

func (s *RetentionStore) DrainRetainedImport(receipt DestinationReservation, command migration.DrainImport) error {
	return (workerGuard{}).drainRetainedImport(s, receipt, command)
}

func (g workerGuard) drainRetainedImport(s *RetentionStore, receipt DestinationReservation, command migration.DrainImport) error {
	return s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		record, err := s.importOwner(tx, receipt.issuer, receipt.bookingKey, receipt.bookingFence)
		if err != nil {
			return nil, err
		}
		if record.Phase != destinationHeld {
			return nil, ErrTransferConflict
		}
		return s.drainImport(record, command, g)
	})
}

func (s *RetentionStore) DrainBoundImport(bound BoundDestination, command migration.DrainImport) error {
	return (workerGuard{}).drainBoundImport(s, bound, command)
}

func (g workerGuard) drainBoundImport(s *RetentionStore, bound BoundDestination, command migration.DrainImport) error {
	return s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		r := bound.boundReservation
		record, err := s.importOwner(tx, r.issuer, r.liveBookingKey, r.liveBookingFence)
		if err != nil {
			return nil, err
		}
		stop, err := record.stopped()
		if err != nil || stop != bound.boundCohort {
			return nil, ErrTransferConflict
		}
		return s.drainImport(record, command, g)
	})
}

func (s *RetentionStore) drainImport(record *destinationRecord, command migration.DrainImport, g workerGuard) (*destinationRecord, error) {
	scope, err := s.migrationAuthority.DrainImport(command)
	if err != nil {
		return nil, err
	}
	if err := record.checkImportScope(scope); err != nil {
		return nil, err
	}
	next, err := importEpochs.reconcileWorker(record.importCheckpoint, scope, g)
	if err != nil || next == record.importCheckpoint {
		return nil, err
	}
	record.importCheckpoint = next
	return record, nil
}
