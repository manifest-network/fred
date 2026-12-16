package shared

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/migration"
)

// Old binaries reject this root. It is created only by the first accepted
// command, including an abort delivered before the corresponding pin.
// Terminal records outlive the retention row and serve as replay fences.
var migrationSourcesBucket = []byte("migration_sources_v1")

type sourcePhase string

const (
	sourceSealing     sourcePhase = "sealing"
	sourceHeld        sourcePhase = "held"
	sourceRecoverable sourcePhase = "recoverable"
	sourceCanceled    sourcePhase = "canceled"
	sourceReplaced    sourcePhase = "replaced"
)

type migrationSourceRecord struct {
	exportCheckpoint epochCheckpoint
	Request          migration.RetainedSource `json:"request"`
	Phase            sourcePhase              `json:"phase"`
	Fence            uint64                   `json:"fence"`
	ProtectedSHA256  string                   `json:"protected_sha256,omitempty"`
	ExportSHA256     string                   `json:"export_sha256,omitempty"`
	RunningFence     uint64                   `json:"running_fence,omitempty"`
	CloseIntentID    string                   `json:"close_intent_id,omitempty"`
	OriginKey        string                   `json:"origin_key,omitempty"`
}

// RetainedSourcePin is a store-local observation of a held source. The
// journal must still own the exact row at consumption. In particular this
// value cannot authorize a volume read, a rename or a deletion.
type RetainedSourcePin struct {
	issuer      *RetentionStore
	sourceClaim migrationSourceRecord
	stopBinding migration.CloseBinding
}

func (p RetainedSourcePin) Fence() uint64 { return p.sourceClaim.Fence }

func sourceDigest(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func (s *RetentionStore) ownsMigrationSource(i migration.Intent) bool {
	return retentionStoreIsOpen(s) && i.Source.Backend == s.binding.backendName &&
		i.Source.StorageID == s.binding.storageID.String()
}

// ObserveRetainedSource returns the exact revision to include in a subsequent
// signed pin. It grants no new rights. The source may expire, merge, be
// claimed, or enter cleanup immediately after this view.
func (s *RetentionStore) ObserveRetainedSource(i migration.Intent) (migration.RetainedSource, error) {
	if err := i.Validate(); err != nil {
		return migration.RetainedSource{}, err
	}
	if !s.ownsMigrationSource(i) {
		return migration.RetainedSource{}, ErrNotRestorable
	}
	var snapshot migration.RetainedSource
	err := s.view(func(tx *bolt.Tx) error {
		entry, raw, err := s.eligibleMigrationSource(tx, i)
		if err != nil {
			return err
		}
		snapshot = migration.RetainedSource{Intent: i, Generation: entry.Generation, RowSHA256: sourceDigest(raw)}
		return nil
	})
	if err != nil {
		return migration.RetainedSource{}, err
	}
	return snapshot, nil
}

func (s *RetentionStore) eligibleMigrationSource(tx *bolt.Tx, i migration.Intent) (RetentionEntry, []byte, error) {
	var none RetentionEntry
	key := []byte(i.SourceLease)
	raw := tx.Bucket(retentionBucketName).Get(key)
	if raw == nil {
		return none, nil, ErrNoRetention
	}
	entry, err := decodeRetentionEntry(raw)
	if err != nil {
		return none, nil, err
	}
	if err := validateAuthoritativeRetentionIdentity(key, &entry); err != nil {
		return none, nil, err
	}
	if entry.Tenant != i.Tenant || entry.ProviderUUID != i.ProviderUUID || !entry.HoldsRetainedDisk() {
		return none, nil, ErrNotRestorable
	}
	if err := validateRetentionSourceAuthorityForBinding(&entry); err != nil {
		return none, nil, err
	}
	if err := validateRetentionEntryResourceProfiles(&entry); err != nil {
		return none, nil, err
	}
	if len(entry.ResourceProfiles) == 0 || entry.StackManifest == nil || len(entry.RetainedVolumeNames) == 0 ||
		len(entry.RetainedVolumeNames) > backend.MaxOperationQuantity || entry.Generation == math.MaxInt ||
		entry.NewLeaseUUID != "" || !entry.RestoringSince.IsZero() || !entry.ReapingSince.IsZero() {
		return none, nil, ErrNotRestorable
	}
	if entry.Status == RetentionStatusMigrating {
		current, err := readMigrationSource(tx, entry.MigrationKey)
		if err != nil {
			return none, nil, err
		}
		// A stopped source retained on abort remains protected until a
		// fresh authenticated successor takes it in this same transaction.
		if current == nil || current.Phase != sourceRecoverable || current.Request.Intent.SourceLease != i.SourceLease {
			return none, nil, ErrNotRestorable
		}
	} else if s.retentionMaxAge < 0 || (s.retentionMaxAge > 0 && time.Since(entry.CreatedAt) >= s.retentionMaxAge) {
		return none, nil, ErrNoRetention
	}
	return entry, raw, nil
}

// PinRetainedSource shares the source gate with local restore and close.
// An Active row is written before close finishes moving the volumes. Until
// the close head is gone even the correct row digest is insufficient.
func (s *CloseSettlement) PinRetainedSource(command migration.PinRetained) (RetainedSourcePin, error) {
	if !s.valid() {
		return RetainedSourcePin{}, errors.New("missing close settlement")
	}
	request, err := s.retentions.migrationAuthority.Pin(command)
	if err != nil {
		return RetainedSourcePin{}, err
	}
	if !s.retentions.ownsMigrationSource(request.Intent) {
		return RetainedSourcePin{}, ErrNotRestorable
	}
	lease := request.Intent.SourceLease
	unlock := s.lockMigrationSource(lease)
	defer unlock()
	if err := s.rejectRunningKey(request.Intent); err != nil {
		return RetainedSourcePin{}, err
	}
	receipts, err := s.callbacks.LookupClosedLeaseReceipts([]string{lease})
	if err != nil {
		return RetainedSourcePin{}, err
	}
	if len(receipts) != 1 {
		return RetainedSourcePin{}, fmt.Errorf("%w: source has no settled close", ErrNotRestorable)
	}
	slot, err := s.sourceSlotFor(request.Intent)
	if err != nil {
		return RetainedSourcePin{}, err
	}
	return s.retentions.pinRetainedSource(command, receipts[0], slot)
}

func (s *RetentionStore) pinRetainedSource(command migration.PinRetained, closed ClosedLeaseReceipt, slot sourceSlot) (RetainedSourcePin, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var record migrationSourceRecord
	var before, after RetentionEntry
	err := s.update(func(tx *bolt.Tx) error {
		request, err := s.migrationAuthority.Pin(command)
		if err != nil {
			return err
		}
		intent := request.Intent
		if !s.ownsMigrationSource(intent) || !closed.Valid() || closed.CleanupOnly() ||
			closed.Backend() != s.binding.backendName || closed.BackendStorageID() != s.binding.storageID ||
			closed.LeaseUUID() != intent.SourceLease || closed.Tenant() != intent.Tenant ||
			closed.ProviderUUID() != intent.ProviderUUID {
			return ErrNotRestorable
		}
		key := request.Intent.Key()
		existing, err := readMigrationSource(tx, key)
		if err != nil {
			return err
		}
		if existing != nil {
			if existing.Request != request || existing.Phase != sourceHeld {
				return ErrNotRestorable
			}
			if err := existing.requireOriginalReceipt(tx, closed); err != nil {
				return err
			}
			record = *existing
			return nil
		}
		entry, raw, err := s.eligibleMigrationSource(tx, request.Intent)
		if err != nil {
			return err
		}
		if entry.Generation != request.Generation || sourceDigest(raw) != request.RowSHA256 {
			return ErrNotRestorable
		}
		journal, err := tx.CreateBucketIfNotExists(migrationSourcesBucket)
		if err != nil {
			return err
		}
		var originKey string
		if entry.Status == RetentionStatusMigrating {
			previous, err := readMigrationSource(tx, entry.MigrationKey)
			if err != nil {
				return err
			}
			if previous == nil || previous.Phase != sourceRecoverable {
				return ErrNotRestorable
			}
			if err := previous.requireOriginalReceipt(tx, closed); err != nil {
				return err
			}
			originKey = previous.originKey()
			previous.Phase = sourceReplaced
			if err := writeMigrationSource(journal, *previous); err != nil {
				return err
			}
		}
		fence, err := slot.allocateSourceFence(s, journal, intent)
		if err != nil {
			return err
		}
		before, after = entry, entry
		after.Status = RetentionStatusMigrating
		after.MigrationKey = key
		after.Generation++
		encoded, err := marshalRetentionEntry(after)
		if err != nil {
			return err
		}
		record = migrationSourceRecord{Request: request, Phase: sourceHeld, Fence: fence, ProtectedSHA256: sourceDigest(encoded), OriginKey: originKey}
		if err := writeMigrationSource(journal, record); err != nil {
			return err
		}
		retentions := tx.Bucket(retentionBucketName)
		if err := retentions.Put([]byte(entry.OriginalLeaseUUID), encoded); err != nil {
			return err
		}
		// The marker lengthens the primary row. Preserve the offline
		// inspection bounds in this same transaction, before issuing a pin.
		budget := newStoppedAuthoritativeInspectionBudget()
		return retentions.ForEach(budget.observe)
	})
	if err != nil {
		return RetainedSourcePin{}, err
	}
	if after.OriginalLeaseUUID != "" {
		s.indexApply(after.OriginalLeaseUUID, &before, &after)
	}
	return RetainedSourcePin{issuer: s, sourceClaim: record.pinIdentity()}, nil
}

// PinnedSource returns a detached snapshot only for the current holder.
// Any future effect must repeat the check under its own admission lock.
func (s *RetentionStore) PinnedSource(pin RetainedSourcePin) (RetentionEntry, error) {
	if s == nil || pin.issuer != s || pin.sourceClaim.Fence == 0 || !s.ownsMigrationSource(pin.sourceClaim.Request.Intent) {
		return RetentionEntry{}, ErrNotRestorable
	}
	var entry RetentionEntry
	err := s.view(func(tx *bolt.Tx) error {
		current, err := readMigrationSource(tx, pin.sourceClaim.Request.Intent.Key())
		if err != nil {
			return err
		}
		if current == nil || current.Phase != sourceHeld || current.pinIdentity() != pin.sourceClaim {
			return ErrNotRestorable
		}
		raw := tx.Bucket(retentionBucketName).Get([]byte(current.Request.Intent.SourceLease))
		entry, err = decodeRetentionEntry(raw)
		return err
	})
	if err != nil {
		return RetentionEntry{}, err
	}
	return entry, nil
}

// AbortRetainedSource never returns a stopped source to ordinary eviction.
// An abort delivered first records a tombstone. A replay after a successor
// won can only acknowledge the original abort.
func (s *CloseSettlement) AbortRetainedSource(command migration.AbortSource) error {
	if !s.valid() {
		return errors.New("missing close settlement")
	}
	store := s.retentions
	request, err := store.migrationAuthority.Abort(command)
	if err != nil {
		return err
	}
	if !store.ownsMigrationSource(request.Intent) {
		return ErrNotRestorable
	}
	unlock := s.lockMigrationSource(request.Intent.SourceLease)
	defer unlock()
	if err := s.rejectRunningKey(request.Intent); err != nil {
		return err
	}
	slot, err := s.sourceSlotFor(request.Intent)
	if err != nil {
		return err
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.update(func(tx *bolt.Tx) error {
		request, err := store.migrationAuthority.Abort(command)
		if err != nil {
			return err
		}
		existing, err := readMigrationSource(tx, request.Intent.Key())
		if err != nil {
			return err
		}
		journal, err := tx.CreateBucketIfNotExists(migrationSourcesBucket)
		if err != nil {
			return err
		}
		if existing == nil {
			fence, err := slot.allocateSourceFence(store, journal, request.Intent)
			if err != nil {
				return err
			}
			return writeMigrationSource(journal, migrationSourceRecord{Request: request, Phase: sourceCanceled, Fence: fence})
		}
		if existing.Request != request {
			return ErrNotRestorable
		}
		switch existing.Phase {
		case sourceHeld:
			existing.Phase = sourceRecoverable
			return writeMigrationSource(journal, *existing)
		case sourceRecoverable, sourceReplaced, sourceCanceled:
			return nil
		default:
			return ErrNotRestorable
		}
	})
}

func writeMigrationSource(journal *bolt.Bucket, record migrationSourceRecord) error {
	encoded, err := record.encodeExportEpoch(journal.Tx(), record.Request.Intent.Key())
	if err != nil {
		return err
	}
	key := []byte(record.Request.Intent.Key())
	if !fitsSourceSlot(len(key), len(encoded), record.Phase) {
		return errors.New("migration source exceeds its journal slot")
	}
	if err := journal.Put(key, encoded); err != nil {
		return err
	}
	// A first write must not mask an orphaned checkpoint. The protected
	// retention itself can still be pending in this transaction.
	_, err = readSourceMetadata(journal.Tx(), string(key))
	return err
}

func fitsSourceSlot(keyBytes, rowBytes int, phase sourcePhase) bool {
	const slot = maxAuthoritativeInspectionBytes / maxAuthoritativeInspectionRows
	growth := max(0, len(sourceRecoverable)-len(phase))
	if phase == sourceSending {
		// Abort restores the longer field name as well as the phase.
		growth += len("protected_sha256") - len("export_sha256")
	}
	return keyBytes+rowBytes+growth <= slot
}

// readSourceMetadata validates one standalone record. It never follows
// another reference, so following the immutable origin is bounded.
func readSourceMetadata(tx *bolt.Tx, key string) (*migrationSourceRecord, error) {
	journal := tx.Bucket(migrationSourcesBucket)
	if journal == nil {
		return nil, nil
	}
	raw := journal.Get([]byte(key))
	if raw == nil {
		if journal.Bucket([]byte(key)) != nil {
			return nil, errors.New("nested migration source bucket")
		}
		return nil, nil
	}
	var record migrationSourceRecord
	if err := decodeStrictAuthoritativeObject(raw, maxAuthoritativeRecordBytes, &record); err != nil {
		return nil, err
	}
	if err := record.Request.Validate(); err != nil {
		return nil, err
	}
	canonical, err := json.Marshal(record)
	if err != nil || !bytes.Equal(canonical, raw) || !fitsSourceSlot(len(key), len(raw), record.Phase) {
		return nil, errors.New("invalid migration source encoding or length")
	}
	if err := record.decodeExportEpoch(tx, key, raw); err != nil {
		return nil, err
	}
	identity := tx.Bucket(storeIdentityBucketName)
	intent := record.Request.Intent
	if identity == nil || string(identity.Get(storeIdentityStorageIDKey)) != intent.Source.StorageID || intent.Key() != key {
		return nil, errors.New("migration source identity mismatch")
	}
	if record.Fence == 0 || record.Fence > journal.Sequence() {
		return nil, errors.New("invalid migration source fence")
	}
	if record.RunningFence != 0 {
		if record.OriginKey != "" || !backend.IsCanonicalLeaseUUID(record.CloseIntentID) || record.Request.RowSHA256 != record.ProtectedSHA256 {
			return nil, errors.New("invalid running source close protection")
		}
	} else if record.CloseIntentID != "" || record.Phase == sourceSealing {
		return nil, errors.New("missing running source fence")
	}
	switch record.Phase {
	case sourceCanceled:
		if record.ProtectedSHA256 != "" || record.OriginKey != "" || record.RunningFence != 0 {
			return nil, errors.New("invalid unclaimed migration cancellation")
		}
	case sourceReplaced, sourceSealing, sourceHeld, sourceRecoverable:
		if len(record.ProtectedSHA256) != sha256.Size*2 {
			return nil, errors.New("invalid protected retention digest")
		}
	default:
		return nil, errors.New("unsupported migration source phase")
	}
	return &record, nil
}

// readMigrationSource validates both directions of a live ownership edge.
// No record is distinct from a corrupt record, including after a restart.
func readMigrationSource(tx *bolt.Tx, key string) (*migrationSourceRecord, error) {
	record, err := readSourceMetadata(tx, key)
	if err != nil || record == nil {
		return nil, err
	}
	if err := record.verifyOrigin(tx); err != nil {
		return nil, err
	}
	if record.Phase == sourceCanceled || record.Phase == sourceReplaced {
		return record, nil
	}
	intent := record.Request.Intent
	// A protected close creates its original row in the same transaction.
	// Each successor advances that generation once, as for a stopped pin.
	generation := record.Request.Generation
	if record.RunningFence == 0 {
		if generation == math.MaxInt {
			return nil, errors.New("migration source generation overflow")
		}
		generation++
	}
	retained := tx.Bucket(retentionBucketName)
	if retained == nil {
		return nil, errors.New("missing retention bucket")
	}
	lease := []byte(intent.SourceLease)
	protected := retained.Get(lease)
	if protected == nil || sourceDigest(protected) != record.ProtectedSHA256 {
		return nil, errors.New("migration source differs from protected retention")
	}
	entry, err := decodeRetentionEntry(protected)
	if err != nil {
		return nil, err
	}
	if entry.OriginalLeaseUUID != intent.SourceLease || entry.ProviderUUID != intent.ProviderUUID || entry.Tenant != intent.Tenant ||
		entry.Status != RetentionStatusMigrating || entry.MigrationKey != key ||
		entry.Generation != generation ||
		entry.StackManifest == nil || len(entry.ResourceProfiles) == 0 || len(entry.RetainedVolumeNames) == 0 {
		return nil, errors.New("migration source protection mismatch")
	}
	return record, nil
}

func verifyProtectedRetention(tx *bolt.Tx, entry RetentionEntry) error {
	if entry.Status != RetentionStatusMigrating {
		return nil
	}
	record, err := readMigrationSource(tx, entry.MigrationKey)
	if err != nil {
		return err
	}
	if record == nil || (record.Phase != sourceHeld && record.Phase != sourceRecoverable && record.Phase != sourceSealing) ||
		record.Request.Intent.SourceLease != entry.OriginalLeaseUUID {
		return errors.New("protected retention has no current migration source")
	}
	return nil
}

func validateMigrationSources(tx *bolt.Tx, backendName string) error {
	if err := exportEpochs.requireEpochOwners(tx, migrationSourcesBucket); err != nil {
		return err
	}
	journal := tx.Bucket(migrationSourcesBucket)
	if journal == nil {
		return nil
	}
	budget := newStoppedAuthoritativeInspectionBudget()
	seen := make(map[uint64]struct{})
	err := journal.ForEach(func(key, raw []byte) error {
		if err := budget.observe(key, raw); err != nil {
			return err
		}
		record, err := readMigrationSource(tx, string(key))
		if err != nil {
			return err
		}
		if record == nil || (backendName != "" && record.Request.Intent.Source.Backend != backendName) {
			return errors.New("missing or foreign migration source record")
		}
		if _, ok := seen[record.Fence]; ok {
			return errors.New("repeated migration source fence")
		}
		seen[record.Fence] = struct{}{}
		return nil
	})
	if err != nil {
		return err
	}
	if uint64(len(seen)) != journal.Sequence() {
		return errors.New("migration source journal has a missing replay fence")
	}
	return nil
}
