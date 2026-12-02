package shared

import (
	"fmt"
	"slices"

	bolt "go.etcd.io/bbolt"
)

// Historical and malformed fixtures deliberately bypass typed authority only in tests.

// putUnsafe persists a RetentionEntry, upserting by OriginalLeaseUUID, so a
// test can write a row in any state, including one no transition produces.
// It reads the pre-image in-txn so the index drops the stale membership of a
// record it overwrites.
func (s *RetentionStore) putUnsafe(e RetentionEntry) error {
	if err := validateRetentionEntryResourceProfiles(&e); err != nil {
		return err
	}
	e.Items = slices.Clone(e.Items)
	e.ResourceProfiles = CloneSKUResourceSnapshot(e.ResourceProfiles)
	e.DestinationItems = slices.Clone(e.DestinationItems)
	e.DestinationResourceProfiles = CloneSKUResourceSnapshot(e.DestinationResourceProfiles)
	data, err := marshalRetentionEntry(e)
	if err != nil {
		return fmt.Errorf("failed to marshal retention entry: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var oldE *RetentionEntry
	err = s.update(func(tx *bolt.Tx) error {
		bkt := tx.Bucket(retentionBucketName)
		if raw := bkt.Get([]byte(e.OriginalLeaseUUID)); raw != nil {
			oldE = &RetentionEntry{}
			if uerr := unmarshalRetentionEntry(raw, oldE); uerr != nil {
				return fmt.Errorf("malformed retention record %q: %w", e.OriginalLeaseUUID, uerr)
			}
		}
		return bkt.Put([]byte(e.OriginalLeaseUUID), data)
	})
	if err != nil {
		return err
	}
	s.indexApply(e.OriginalLeaseUUID, oldE, &e)
	return nil
}

// Delete removes a RetentionEntry by original lease UUID. It is idempotent:
// no error is returned when the entry is absent. It reads the pre-image in-txn
// so the index can drop the deleted record's partition membership.
func (s *RetentionStore) deleteUnsafe(orig string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var oldE *RetentionEntry
	err := s.update(func(tx *bolt.Tx) error {
		bkt := tx.Bucket(retentionBucketName)
		if raw := bkt.Get([]byte(orig)); raw != nil {
			oldE = &RetentionEntry{}
			if uerr := unmarshalRetentionEntry(raw, oldE); uerr != nil {
				return fmt.Errorf("malformed retention record %q: %w", orig, uerr)
			}
		}
		return bkt.Delete([]byte(orig))
	})
	if err != nil {
		return err
	}
	s.indexApply(orig, oldE, nil) // oldE=nil when absent → no-op
	return nil
}

func (mailbox *callbackReplayMailbox) pendingCount() int {
	if mailbox == nil {
		return 0
	}
	mailbox.mu.Lock()
	defer mailbox.mu.Unlock()
	return len(mailbox.pending)
}
