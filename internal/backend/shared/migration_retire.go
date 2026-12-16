package shared

import (
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

func (pin RetainedSourcePin) exportOwner(tx *bolt.Tx) (*migrationSourceRecord, error) {
	if pin.issuer == nil || pin.issuer.db != tx.DB() || pin.Fence() == 0 {
		return nil, ErrTransferConflict
	}
	current, err := readMigrationSource(tx, pin.sourceClaim.Request.Intent.Key())
	if err != nil {
		return nil, err
	}
	if current == nil || current.Phase != sourceHeld || current.pinIdentity() != pin.sourceClaim {
		return nil, ErrTransferConflict
	}
	return current, nil
}

// RetireExport records a barrier against a late grant on A. The provider
// must independently obtain B's barrier for the very same transfer.
func (s *CloseSettlement) RetireExport(pin RetainedSourcePin, target migration.Target, command migration.RetireExport) error {
	if !s.valid() || pin.issuer != s.retentions || pin.Fence() == 0 {
		return ErrTransferConflict
	}
	store := s.retentions
	if _, err := store.migrationAuthority.RetireExport(command); err != nil {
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
		scope, err := store.migrationAuthority.RetireExport(command)
		if err != nil {
			return err
		}
		if err := pin.checkExportScope(source, volumes, scope); err != nil {
			return err
		}
		next, err := current.exportCheckpoint.retireUnused(scope)
		if err != nil || next == current.exportCheckpoint {
			return err
		}
		current.exportCheckpoint = next
		return writeMigrationSource(tx.Bucket(migrationSourcesBucket), *current)
	})
}

// A reservation for a running lease is insufficient. Only its stopped
// binding can name a transfer that B may retire.
func (s *RetentionStore) RetireBoundImport(bound BoundDestination, command migration.RetireImport) error {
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
		return s.retireImport(record, command)
	})
}

func (s *RetentionStore) RetireRetainedImport(receipt DestinationReservation, command migration.RetireImport) error {
	return s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		record, err := s.importOwner(tx, receipt.issuer, receipt.bookingKey, receipt.bookingFence)
		if err != nil {
			return nil, err
		}
		if record.Phase != destinationHeld {
			return nil, ErrTransferConflict
		}
		return s.retireImport(record, command)
	})
}

func (s *RetentionStore) importOwner(tx *bolt.Tx, issuer *RetentionStore, key string, fence uint64) (*destinationRecord, error) {
	if s == nil || issuer != s || fence == 0 || tx.DB() != s.db {
		return nil, ErrTransferConflict
	}
	record, err := s.currentDestination(tx, key)
	if err != nil {
		return nil, err
	}
	if record == nil || !record.active() || record.Fence != fence {
		return nil, ErrTransferConflict
	}
	return record, nil
}

func (s *RetentionStore) retireImport(record *destinationRecord, command migration.RetireImport) (*destinationRecord, error) {
	scope, err := s.migrationAuthority.RetireImport(command)
	if err != nil {
		return nil, err
	}
	if err := record.checkImportScope(scope); err != nil {
		return nil, err
	}
	next, err := record.importCheckpoint.retireUnused(scope)
	if err != nil || next == record.importCheckpoint {
		return nil, err
	}
	record.importCheckpoint = next
	return record.bindImportSet(scope)
}
