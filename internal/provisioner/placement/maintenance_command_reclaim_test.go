package placement

import (
	"bytes"
	"fmt"

	bolt "go.etcd.io/bbolt"
)

// reclaimDetachedMaintenanceCommands removes every maintenance command whose
// lease has no placement or lifecycle authority left, and returns how many it
// removed. Production reclaims a lease's commands in the transaction that
// removes its last authority, so tests use this whole-journal pass as an
// oracle: it must find nothing.
func (s *Store) reclaimDetachedMaintenanceCommands() (int, error) {
	if s == nil {
		return 0, ErrMaintenanceJournalCorrupt
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	err := s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
		_, records, err := maintenanceCommandBuckets(tx)
		if err != nil {
			return err
		}
		placements := tx.Bucket(bucketName)
		lifecycles := tx.Bucket(lifecycleCapabilityBucketName)
		if placements == nil || lifecycles == nil {
			return fmt.Errorf("%w: placement or lifecycle bucket missing", ErrMaintenanceJournalCorrupt)
		}
		cursor := records.Cursor()
		for key, value := cursor.First(); key != nil; key, value = cursor.Next() {
			command, outcome, _, _, _, decodeErr := decodeMaintenanceCommand(value)
			if decodeErr != nil {
				return fmt.Errorf("%w: decode receipt during reclamation: %w", ErrMaintenanceJournalCorrupt, decodeErr)
			}
			if !bytes.Equal(key, maintenanceReceiptKey(command.leaseUUID, command.id)) {
				return fmt.Errorf("%w: command record key mismatch", ErrMaintenanceJournalCorrupt)
			}
			leaseKey := []byte(command.leaseUUID)
			if outcome == MaintenanceOutcomePending || placements.Get(leaseKey) != nil ||
				lifecycles.Get(leaseKey) != nil {
				continue
			}
			if err := cursor.Delete(); err != nil {
				return err
			}
			removed++
		}
		return nil
	})
	return removed, err
}
