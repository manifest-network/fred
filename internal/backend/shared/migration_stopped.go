package shared

import (
	"errors"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

// A raw runningRecord is never sufficient to promote or cancel a stopped
// cohort. These receipts are minted under the source lock for one journal.
type closedRunningReceipt struct {
	issuer      *RetentionStore
	reservation runningRecord
}

type armedCloseReceipt struct {
	settled closedRunningReceipt
}

// closedRunningOwner is called under the source command and lease locks.
// Only the permanent receipt can join the reservation to a stopped set.
// Neither a missing release nor a retention observation is a close receipt.
func (s *CloseSettlement) closedRunningOwner(source migration.RunningSource) (*closedRunningReceipt, error) {
	var closed *runningRecord
	err := s.callbacks.view(func(tx *bolt.Tx) error {
		r, err := readRunningRequest(tx, source.Intent.Key())
		if err != nil {
			return err
		}
		if r == nil || !r.closed() {
			return nil
		}
		if r.Source != source {
			return ErrRunningSourceConflict
		}
		if err := r.verifyCloseHead(tx); err != nil {
			return err
		}
		closed = r
		return nil
	})
	if err != nil || closed == nil {
		return nil, err
	}
	_, _, found, err := s.releases.claimForClose(source.Intent.SourceLease)
	if err != nil {
		return nil, err
	}
	if found {
		return nil, ErrRunningSourceConflict
	}
	return &closedRunningReceipt{issuer: s.retentions, reservation: *closed}, nil
}

// Only the transaction armed before close may acquire the original
// reservation. An unarmed expiry must go through recovery and a new ID.
func (s *CloseSettlement) requireArmedReceipt(binding migration.CloseBinding) (*armedCloseReceipt, error) {
	if err := binding.Validate(); err != nil {
		return nil, err
	}
	if !s.retentions.ownsMigrationSource(binding.Source.Intent) {
		return nil, ErrRunningSourceConflict
	}
	r, err := s.closedRunningOwner(binding.Source)
	if err != nil {
		return nil, err
	}
	if r == nil || r.reservation.Phase != runningClosed || r.reservation.binding() != binding {
		return nil, ErrRunningSourceConflict
	}
	return &armedCloseReceipt{settled: *r}, nil
}

func (a *armedCloseReceipt) stoppedRecord(tx *bolt.Tx) (migrationSourceRecord, migration.StoppedSource, error) {
	var empty migration.StoppedSource
	if a == nil || a.settled.issuer == nil || a.settled.issuer.db != tx.DB() {
		return migrationSourceRecord{}, empty, ErrRunningSourceConflict
	}
	r := a.settled.reservation
	record, err := readMigrationSource(tx, r.Source.Intent.Key())
	if err != nil {
		return migrationSourceRecord{}, empty, err
	}
	if !r.protection().ownsOriginal(record) || (record.Phase != sourceSealing && record.Phase != sourceHeld) {
		return migrationSourceRecord{}, empty, ErrRunningSourceConflict
	}
	return *record, migration.StoppedSource{
		Close: r.binding(), CloseIntentID: r.CloseIntentID, RetentionFence: record.Fence,
		Generation: record.Request.Generation, RowSHA256: record.ProtectedSHA256,
	}, nil
}

// ObserveStoppedSource returns only the identity to bind in a subsequent
// authenticated command. It discloses neither a callback nor a volume path.
func (s *CloseSettlement) ObserveStoppedSource(binding migration.CloseBinding) (migration.StoppedSource, error) {
	var observed migration.StoppedSource
	if !s.valid() || binding.Validate() != nil || !s.retentions.ownsMigrationSource(binding.Source.Intent) {
		return observed, ErrRunningSourceConflict
	}
	unlock := s.lockMigrationSource(binding.Source.Intent.SourceLease)
	defer unlock()
	closed, err := s.requireArmedReceipt(binding)
	if err != nil {
		return observed, err
	}
	err = s.retentions.view(func(tx *bolt.Tx) error {
		var err error
		_, observed, err = closed.stoppedRecord(tx)
		return err
	})
	if err != nil {
		return migration.StoppedSource{}, err
	}
	return observed, nil
}

// BindStoppedSource changes only the stopped journal. The running record
// remains the immutable origin of the recovery allowance, so a lost answer,
// cancellation or retry cannot debit or refund it a second time.
func (s *CloseSettlement) BindStoppedSource(command migration.BindStopped) (RetainedSourcePin, error) {
	var none RetainedSourcePin
	if !s.valid() {
		return none, ErrRunningSourceConflict
	}
	store := s.retentions
	request, err := store.migrationAuthority.BindStopped(command)
	if err != nil {
		return none, err
	}
	if !store.ownsMigrationSource(request.Close.Source.Intent) {
		return none, ErrRunningSourceConflict
	}
	unlock := s.lockMigrationSource(request.Close.Source.Intent.SourceLease)
	defer unlock()
	closed, err := s.requireArmedReceipt(request.Close)
	if err != nil {
		return none, err
	}
	var pin migrationSourceRecord
	err = store.update(func(tx *bolt.Tx) error {
		verified, err := store.migrationAuthority.BindStopped(command)
		if err != nil {
			return err
		}
		record, current, err := closed.stoppedRecord(tx)
		if err != nil {
			return err
		}
		if current != verified {
			return ErrRunningSourceConflict
		}
		pin = record
		if record.Phase == sourceHeld {
			return nil
		}
		pin.Phase = sourceHeld
		return writeMigrationSource(tx.Bucket(migrationSourcesBucket), pin)
	})
	if err != nil {
		return none, err
	}
	return RetainedSourcePin{issuer: store, sourceClaim: pin.pinIdentity(), stopBinding: request.Close}, nil
}

// Once a closed receipt exists, the retention journal is the single
// arbitrator of binding versus abort. An earlier cancellation on the close
// head also forbids binding while waiting for this recovery transition.
func (s *RetentionStore) abortClosedRunning(command migration.AbortRunning, receipt closedRunningReceipt) error {
	if receipt.issuer != s {
		return ErrRunningSourceConflict
	}
	closed := receipt.reservation
	return s.update(func(tx *bolt.Tx) error {
		verified, err := s.migrationAuthority.AbortRunning(command)
		if err != nil {
			return err
		}
		if !closed.closed() || closed.Source != verified {
			return ErrRunningSourceConflict
		}
		record, err := readMigrationSource(tx, verified.Intent.Key())
		if err != nil {
			return err
		}
		if !closed.protection().ownsOriginal(record) {
			return ErrRunningSourceConflict
		}
		switch record.Phase {
		case sourceHeld, sourceSealing:
			record.Phase = sourceRecoverable
			return writeMigrationSource(tx.Bucket(migrationSourcesBucket), *record)
		case sourceRecoverable, sourceReplaced:
			return nil
		default:
			return ErrRunningSourceConflict
		}
	})
}

// Check the origin in constant space, including across many successors.
// Only the first record can own a running fence. It never points onwards,
// and every successor points directly to it, avoiding an unbounded walk.
func (r migrationSourceRecord) verifyOrigin(tx *bolt.Tx) error {
	if r.OriginKey == "" {
		return nil
	}
	if r.RunningFence != 0 || r.Phase == sourceCanceled || r.Phase == sourceSealing || r.OriginKey == r.Request.Intent.Key() {
		return ErrRunningSourceConflict
	}
	origin, err := readSourceMetadata(tx, r.OriginKey)
	if err != nil {
		return err
	}
	if origin == nil || origin.OriginKey != "" || origin.Phase != sourceReplaced || origin.RunningFence == 0 ||
		origin.Fence >= r.Fence || origin.Request.Intent.SourceLease != r.Request.Intent.SourceLease ||
		origin.Request.Intent.Source != r.Request.Intent.Source ||
		origin.Request.Intent.ProviderUUID != r.Request.Intent.ProviderUUID || origin.Request.Intent.Tenant != r.Request.Intent.Tenant {
		return errors.New("migration successor has no matching recovery allowance")
	}
	return nil
}

func (r migrationSourceRecord) originKey() string {
	if r.RunningFence > 0 {
		return r.Request.Intent.Key()
	}
	return r.OriginKey
}

func (r runningRecord) verifyStoppedRetention(tx *bolt.Tx, entry RetentionEntry) error {
	i := r.Source.Intent
	if !r.closed() || entry.Status != RetentionStatusMigrating || entry.Partition != r.Partition ||
		entry.OriginalLeaseUUID != i.SourceLease || entry.Tenant != i.Tenant || entry.ProviderUUID != i.ProviderUUID {
		return ErrRunningSourceConflict
	}
	origin, err := readMigrationSource(tx, i.Key())
	if err != nil {
		return err
	}
	if !r.protection().ownsOriginal(origin) {
		return ErrRunningSourceConflict
	}
	if origin.Phase == sourceReplaced {
		current, err := readMigrationSource(tx, entry.MigrationKey)
		if err != nil {
			return err
		}
		if current == nil || current.OriginKey != i.Key() || (current.Phase != sourceHeld && current.Phase != sourceRecoverable) {
			return ErrRunningSourceConflict
		}
		return nil
	}
	if entry.MigrationKey != i.Key() || (origin.Phase == sourceHeld && (r.Phase != runningClosed || r.Submission == nil)) {
		return ErrRunningSourceConflict
	}
	return nil
}

// A stopped successor inherits only the allowance tied to the exact
// permanent close receipt of that lease, even on authenticated replay.
func (r migrationSourceRecord) requireOriginalReceipt(tx *bolt.Tx, closed ClosedLeaseReceipt) error {
	key := r.originKey()
	if key == "" {
		return nil
	}
	origin, err := readSourceMetadata(tx, key)
	if err != nil {
		return err
	}
	if origin == nil || origin.RunningFence == 0 || origin.CloseIntentID != closed.entry.CloseIntentID {
		return ErrNotRestorable
	}
	return nil
}
