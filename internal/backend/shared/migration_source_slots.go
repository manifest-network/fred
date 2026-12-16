package shared

import (
	"errors"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

// A live reservation owes one future stopped-source record. All first
// writes to either source journal hold lockMigrationSource. That permits
// two successive views without nesting bbolt transactions. Neither a
// stopped pin nor an abort tombstone may spend the last promised slot.
type sourceSlot struct {
	sourceStore  *RetentionStore
	slotKey      string
	slotSequence uint64
}

func (s *CloseSettlement) sourceSlotFor(i migration.Intent) (sourceSlot, error) {
	seq, available, err := s.checkSourceCapacity(i.Key())
	if err != nil || !available {
		// Replay can check an existing record but cannot issue a second fence.
		var none sourceSlot
		return none, err
	}
	return sourceSlot{sourceStore: s.retentions, slotKey: i.Key(), slotSequence: seq}, nil
}

// Check the combined budget once at startup, including a restore of two
// individually valid journals from different snapshots. All first writes
// take sourceCommands, so the two views cannot race a new obligation.
// No lease lock is acquired while holding the source command lock.
func (s *CloseSettlement) verifySourceCapacity() error {
	s.retentions.sourceCommands.Lock()
	defer s.retentions.sourceCommands.Unlock()
	_, _, err := s.checkSourceCapacity("")
	return err
}

// An empty key requests inspection only. Otherwise count the requested
// key once, whether new or already promised by a running reservation.
func (s *CloseSettlement) checkSourceCapacity(key string) (uint64, bool, error) {
	var pending []string
	seals := make(map[string]closeProtection)
	if err := s.callbacks.view(func(tx *bolt.Tx) error {
		_, owners, err := runningBuckets(tx)
		if err != nil || owners == nil {
			return err
		}
		err = owners.ForEach(func(lease, _ []byte) error {
			r, err := runningOwner(tx, string(lease))
			if err != nil {
				return err
			}
			if r == nil {
				return ErrRunningSourceConflict
			}
			pending = append(pending, r.Source.Intent.Key())
			if key == "" && (r.closing() || r.closed()) {
				seals[r.Source.Intent.Key()] = r.protection()
			}
			return nil
		})
		if err != nil {
			return err
		}
		if uint64(len(pending)) != owners.Sequence() {
			return errors.New("running migration owner count mismatch")
		}
		return nil
	}); err != nil {
		return 0, false, err
	}
	var sequence uint64
	var allocate bool
	err := s.retentions.view(func(tx *bolt.Tx) error {
		journal := tx.Bucket(migrationSourcesBucket)
		if journal != nil {
			sequence = journal.Sequence()
			// Check the reverse edge as well. A restored callback database
			// may predate the whole close, including the running marker.
			if key == "" {
				if err := journal.ForEach(func(k, _ []byte) error {
					r, err := readMigrationSource(tx, string(k))
					if err != nil {
						return err
					}
					if r == nil || (r.RunningFence != 0 && !seals[string(k)].ownsOriginal(r)) {
						return ErrRunningSourceConflict
					}
					return nil
				}); err != nil {
					return err
				}
			}
		}
		allocate = key != "" && (journal == nil || journal.Get([]byte(key)) == nil)
		reserved := sequence
		for _, k := range pending {
			// During close the same hold appears in both journals.
			if k == key || (journal != nil && journal.Get([]byte(k)) != nil) {
				continue
			}
			if reserved >= maxAuthoritativeInspectionRows {
				return errors.New("migration source journal is full")
			}
			reserved++
		}
		if reserved > maxAuthoritativeInspectionRows || (allocate && reserved == maxAuthoritativeInspectionRows) {
			return errors.New("migration source journal is full")
		}
		return nil
	})
	return sequence, allocate, err
}

func (slot sourceSlot) matches(store *RetentionStore, i migration.Intent) bool {
	return slot.sourceStore != nil && slot.sourceStore == store && slot.slotKey == i.Key() &&
		store.ownsMigrationSource(i)
}

func (slot sourceSlot) allocateSourceFence(store *RetentionStore, journal *bolt.Bucket, i migration.Intent) (uint64, error) {
	if !slot.matches(store, i) || journal == nil || journal.Tx().DB() != store.db ||
		journal.Tx().Bucket(migrationSourcesBucket) != journal || journal.Sequence() != slot.slotSequence ||
		journal.Get([]byte(slot.slotKey)) != nil || journal.Sequence() >= maxAuthoritativeInspectionRows {
		return 0, ErrRunningSourceConflict
	}
	return journal.NextSequence()
}
