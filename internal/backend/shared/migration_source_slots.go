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
	sourceStore *RetentionStore
	slotKey     string
	sequence    uint64
}

func (s *CloseSettlement) sourceSlotFor(i migration.Intent) (sourceSlot, error) {
	var none sourceSlot
	key := i.Key()
	var pending []string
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
		return none, err
	}
	var slot sourceSlot
	err := s.retentions.view(func(tx *bolt.Tx) error {
		journal := tx.Bucket(migrationSourcesBucket)
		var used uint64
		if journal != nil {
			if journal.Get([]byte(key)) != nil {
				// The replay path must check the existing record. It
				// receives no authority to allocate a second fence.
				return nil
			}
			used = journal.Sequence()
		}
		reserved := used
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
		if reserved >= maxAuthoritativeInspectionRows {
			return errors.New("migration source journal is full")
		}
		slot = sourceSlot{sourceStore: s.retentions, slotKey: key, sequence: used}
		return nil
	})
	if err != nil {
		return none, err
	}
	return slot, nil
}

func (slot sourceSlot) matches(store *RetentionStore, i migration.Intent) bool {
	return slot.sourceStore != nil && slot.sourceStore == store && slot.slotKey == i.Key() &&
		store.ownsMigrationSource(i)
}

func (slot sourceSlot) allocateSourceFence(store *RetentionStore, journal *bolt.Bucket, i migration.Intent) (uint64, error) {
	if !slot.matches(store, i) || journal == nil || journal.Tx().DB() != store.db ||
		journal.Tx().Bucket(migrationSourcesBucket) != journal || journal.Sequence() != slot.sequence ||
		journal.Get([]byte(slot.slotKey)) != nil || journal.Sequence() >= maxAuthoritativeInspectionRows {
		return 0, ErrRunningSourceConflict
	}
	return journal.NextSequence()
}
