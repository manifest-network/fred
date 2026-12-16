package shared

import (
	"slices"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/stream"
	"github.com/manifest-network/fred/internal/migration"
)

// The store commits a possible worker before minting a process-local
// receipt. A lost reply, a failed launch or a closed TLS session cannot
// revoke that obligation. Redelivering the grant never remints a receipt.
type ExportAttempt struct{ sending *exportAttempt }
type ImportAttempt struct{ pulling *importAttempt }

type exportAttempt struct {
	settlement *CloseSettlement
	pin        RetainedSourcePin
	target     migration.Target
	channel    stream.ExportSession
}

type importAttempt struct {
	store   *RetentionStore
	channel stream.ImportSession
}

// A private admission has exactly one of the two signed session types.
// The owner verifies the exact set and next contiguous epoch separately
// from the cryptographic confirmation of the peer.
func (e epochCheckpoint) admitWorker(scope migration.Transfer) (epochCheckpoint, error) {
	if err := e.next(scope); err != nil {
		return epochCheckpoint{}, err
	}
	set, err := transferSet(scope)
	if err != nil {
		return epochCheckpoint{}, err
	}
	return epochCheckpoint{SetSHA256: set, Epoch: scope.Epoch, Volume: scope.Volume, Phase: workerAdmitted}, nil
}

func (e epochCheckpoint) requireWorker(scope migration.Transfer) error {
	set, err := transferSet(scope)
	if err != nil || e.Phase != workerAdmitted || e.SetSHA256 != set || e.Volume != scope.Volume || e.Epoch != scope.Epoch {
		return ErrTransferConflict
	}
	return nil
}

func (s *CloseSettlement) AdmitExport(pin RetainedSourcePin, target migration.Target, channel stream.ExportSession) (ExportAttempt, error) {
	var none ExportAttempt
	if !s.valid() || pin.issuer != s.retentions || pin.Fence() == 0 {
		return none, ErrTransferConflict
	}
	store := s.retentions
	if _, err := stream.ConfirmExport(channel, store.migrationAuthority); err != nil {
		return none, err
	}
	target.Items = slices.Clone(target.Items)
	unlock := s.lockMigrationSource(pin.sourceClaim.Request.Intent.SourceLease)
	defer unlock()
	source, volumes, err := s.currentExportLocked(pin, target)
	if err != nil {
		return none, err
	}
	err = store.update(func(tx *bolt.Tx) error {
		current, err := pin.exportOwner(tx)
		if err != nil {
			return err
		}
		scope, err := stream.ConfirmExport(channel, store.migrationAuthority)
		if err != nil {
			return err
		}
		if err := pin.checkExportScope(source, volumes, scope); err != nil {
			return err
		}
		current.exportCheckpoint, err = current.exportCheckpoint.admitWorker(scope)
		if err != nil {
			return err
		}
		return writeMigrationSource(tx.Bucket(migrationSourcesBucket), *current)
	})
	if err != nil {
		return none, err
	}
	return ExportAttempt{sending: &exportAttempt{settlement: s, pin: pin, target: target, channel: channel}}, nil
}

func (s *RetentionStore) AdmitRetainedImport(receipt DestinationReservation, channel stream.ImportSession) (ImportAttempt, error) {
	err := s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		record, err := s.importOwner(tx, receipt.issuer, receipt.bookingKey, receipt.bookingFence)
		if err != nil {
			return nil, err
		}
		if record.Phase != destinationHeld {
			return nil, ErrTransferConflict
		}
		return s.admitImport(record, channel)
	})
	if err != nil {
		return ImportAttempt{}, err
	}
	return ImportAttempt{pulling: &importAttempt{store: s, channel: channel}}, nil
}

func (s *RetentionStore) AdmitBoundImport(bound BoundDestination, channel stream.ImportSession) (ImportAttempt, error) {
	err := s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		r := bound.boundReservation
		record, err := s.importOwner(tx, r.issuer, r.liveBookingKey, r.liveBookingFence)
		if err != nil {
			return nil, err
		}
		stop, err := record.stopped()
		if err != nil || stop != bound.boundCohort {
			return nil, ErrTransferConflict
		}
		return s.admitImport(record, channel)
	})
	if err != nil {
		return ImportAttempt{}, err
	}
	return ImportAttempt{pulling: &importAttempt{store: s, channel: channel}}, nil
}

func (s *RetentionStore) admitImport(record *destinationRecord, channel stream.ImportSession) (*destinationRecord, error) {
	scope, err := stream.ConfirmImport(channel, s.migrationAuthority)
	if err != nil {
		return nil, err
	}
	if err := record.checkImportInstance(scope); err != nil {
		return nil, err
	}
	record.importCheckpoint, err = record.importCheckpoint.admitWorker(scope)
	if err != nil {
		return nil, err
	}
	return record.bindImportSet(scope)
}

// Current returns a detached description, never the transport or process
// authority. A launch must check again after acquiring its local guards.
func (a ExportAttempt) Current() (migration.Transfer, error) {
	var none migration.Transfer
	v := a.sending
	if v == nil || !v.settlement.valid() {
		return none, ErrTransferConflict
	}
	s := v.settlement
	unlock := s.lockMigrationSource(v.pin.sourceClaim.Request.Intent.SourceLease)
	defer unlock()
	source, volumes, err := s.currentExportLocked(v.pin, v.target)
	if err != nil {
		return none, err
	}
	var scope migration.Transfer
	err = s.retentions.view(func(tx *bolt.Tx) error {
		current, err := v.pin.exportOwner(tx)
		if err != nil {
			return err
		}
		scope, err = stream.ConfirmExport(v.channel, s.retentions.migrationAuthority)
		if err != nil {
			return err
		}
		if err := v.pin.checkExportScope(source, volumes, scope); err != nil {
			return err
		}
		return current.exportCheckpoint.requireWorker(scope)
	})
	if err != nil {
		return none, err
	}
	return scope, nil
}

func (a ImportAttempt) Current() (migration.Transfer, error) {
	var none migration.Transfer
	v := a.pulling
	if v == nil {
		return none, ErrTransferConflict
	}
	s := v.store
	p, err := s.destinationPool()
	if err != nil {
		return none, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var scope migration.Transfer
	err = s.view(func(tx *bolt.Tx) error {
		var err error
		scope, err = stream.ConfirmImport(v.channel, s.migrationAuthority)
		if err != nil {
			return err
		}
		current, err := s.importOwner(tx, s, scope.Source.Intent.Key(), scope.DestinationFence)
		if err != nil {
			return err
		}
		if err := current.checkImportInstance(scope); err != nil {
			return err
		}
		return current.importCheckpoint.requireWorker(scope)
	})
	if err != nil {
		return none, err
	}
	return scope, nil
}
