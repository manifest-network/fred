package shared

import (
	"bytes"
	"encoding/json"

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
	return e.Phase == workerUnused || e.Phase == workerDrained
}

func (e epochCheckpoint) drainUnstarted(scope migration.Transfer) (epochCheckpoint, error) {
	set, err := transferSet(scope)
	if err != nil || e.SetSHA256 != set || e.Volume != scope.Volume || e.Epoch != scope.Epoch {
		return epochCheckpoint{}, ErrTransferConflict
	}
	switch e.Phase {
	case workerDrained:
		return e, nil
	case workerAdmitted:
		// No channel or process-local knowledge is required on restart.
		// Retain the old checksum until the transaction checks its input.
		e.Phase = workerDrained
		return e, nil
	default:
		return epochCheckpoint{}, ErrTransferConflict
	}
}

// Change phase without advancing the epoch counter only from this exact
// prior row. The owner's decoder already checked its checksum and custody
// in the same transaction. A replay does not write anything.
func (e epochCheckpoint) requireUnspent(previous []byte) error {
	if e.Phase != workerDrained || e.Checksum == "" {
		return errInvalidCheckpoint
	}
	e.Phase = workerAdmitted
	expected, err := json.Marshal(e)
	if err != nil || !bytes.Equal(previous, expected) {
		return errInvalidCheckpoint
	}
	return nil
}

func (s *CloseSettlement) DrainExport(pin RetainedSourcePin, target migration.Target, command migration.DrainExport) error {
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
		next, err := current.exportCheckpoint.drainUnstarted(scope)
		if err != nil || next == current.exportCheckpoint {
			return err
		}
		current.exportCheckpoint = next
		return writeMigrationSource(tx.Bucket(migrationSourcesBucket), *current)
	})
}

func (s *RetentionStore) DrainRetainedImport(receipt DestinationReservation, command migration.DrainImport) error {
	return s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		record, err := s.importOwner(tx, receipt.issuer, receipt.bookingKey, receipt.bookingFence)
		if err != nil {
			return nil, err
		}
		if record.Phase != destinationHeld {
			return nil, ErrTransferConflict
		}
		return s.drainImport(record, command)
	})
}

func (s *RetentionStore) DrainBoundImport(bound BoundDestination, command migration.DrainImport) error {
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
		return s.drainImport(record, command)
	})
}

func (s *RetentionStore) drainImport(record *destinationRecord, command migration.DrainImport) (*destinationRecord, error) {
	scope, err := s.migrationAuthority.DrainImport(command)
	if err != nil {
		return nil, err
	}
	if err := record.checkImportScope(scope); err != nil {
		return nil, err
	}
	next, err := record.importCheckpoint.drainUnstarted(scope)
	if err != nil || next == record.importCheckpoint {
		return nil, err
	}
	record.importCheckpoint = next
	return record, nil
}
