package shared

import (
	"context"
	"fmt"
	"time"
)

// Production writes a callback through CallbackPublisher or an intent's
// settle, and removes one through CallbackSender's drain. These helpers take
// the lease lock and call the same locked primitives, so a test can put the
// outbox in a given state.

// store persists an observation-only callback.
func (s *CallbackStore) store(entry CallbackEntry) error {
	_, err := s.storeEntry(entry)
	return err
}

// storeEntry persists an observation-only lifecycle callback and returns it
// as stored. An operation or maintenance completion is refused: only its
// intent's settle may write one.
func (s *CallbackStore) storeEntry(entry CallbackEntry) (CallbackEntry, error) {
	backendName, storageID := s.journalBackendIdentity(entry.Backend)
	if storageID.Valid() {
		entry.Backend = backendName
		entry.BackendStorageID = storageID.String()
	}
	if entry.LeaseUUID == "" {
		return CallbackEntry{}, fmt.Errorf("callback lease identity is required")
	}
	if entry.DeliveryKind == CallbackDeliveryKindOperation ||
		entry.DeliveryKind == CallbackDeliveryKindMaintenance {
		return CallbackEntry{}, fmt.Errorf(
			"a %s callback is written by its intent's settle", entry.DeliveryKind,
		)
	}
	unlock := s.lockDeliveryLease(entry.LeaseUUID)
	defer unlock()
	return s.storeEntryLocked(entry)
}

// removeEntry deletes exactly one callback, as the sender does once it is
// delivered.
func (s *CallbackStore) removeEntry(entry CallbackEntry) error {
	if entry.storageLease == "" {
		return fmt.Errorf("callback entry has no durable lease capability")
	}
	if entry.LeaseUUID != entry.storageLease {
		return fmt.Errorf("callback lease identity %q does not match durable lease %q",
			entry.LeaseUUID, entry.storageLease)
	}
	unlock := s.lockDeliveryLease(entry.storageLease)
	defer unlock()
	return s.removeEntryLocked(entry)
}

// removeOlderThan is removeOlderThanContext without a deadline.
func (s *CallbackStore) removeOlderThan(maxAge time.Duration) (int, error) {
	return s.removeOlderThanContext(context.Background(), maxAge)
}
