package shared

import (
	"encoding/hex"
	"errors"
	"slices"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

// closeProtection binds a retaining close to the exact pre-funded source.
// Only the callback journal can mint one. The zero value is an ordinary
// close and cannot be used with a migration retention row.
type closeProtection struct {
	intent    migration.Intent
	fence     uint64
	closeID   string
	partition string
}

func (p closeProtection) required() bool { return p != (closeProtection{}) }

func (r runningRecord) matchesClose(c CloseIntentClaim) bool {
	i := r.Source.Intent
	digest := c.ActiveReleaseDigest()
	disk, err := SumSKUResourceSnapshotDiskMB(c.Items(), c.ResourceProfiles())
	return err == nil && disk == r.DiskMB && c.RetainOnClose() && !c.CleanupOnly() &&
		c.LeaseUUID() == i.SourceLease && c.Tenant() == i.Tenant && c.ProviderUUID() == i.ProviderUUID &&
		c.Backend() == i.Source.Backend && c.BackendStorageID().String() == i.Source.StorageID &&
		c.ActiveReleaseOperationID().Valid() && c.ActiveReleaseVersion() == r.Source.ReleaseVersion &&
		hex.EncodeToString(digest[:]) == r.Source.ReleaseSHA256 &&
		(r.CloseIntentID == "" || c.IntentID() == r.CloseIntentID)
}

func (r runningRecord) verifyCloseHead(tx *bolt.Tx) error {
	i := r.Source.Intent
	head, _, err := getLeaseMutationHeadTx(tx, i.SourceLease)
	if err != nil {
		return err
	}
	switch h := head.(type) {
	case closeLeaseMutationHead:
		if r.closing() && r.matchesClose(h.claim) {
			return nil
		}
	case closedLeaseMutationHead:
		e := h.entry
		if r.closed() && e.CloseIntentID == r.CloseIntentID && !e.CleanupOnly &&
			e.LeaseUUID == i.SourceLease && e.Tenant == i.Tenant && e.ProviderUUID == i.ProviderUUID &&
			e.Backend == i.Source.Backend && e.BackendStorageID == i.Source.StorageID {
			return nil
		}
	}
	return ErrRunningSourceConflict
}

func (r runningRecord) protection() closeProtection {
	return closeProtection{intent: r.Source.Intent, fence: r.Fence, closeID: r.CloseIntentID, partition: r.Partition}
}

// The lease lock serializes all ordinary closes, including expiry, with
// the initial pin. A policy change cannot downgrade a funded retention.
func (s *CloseSettlement) protectedLease(lease string) (bool, error) {
	var protected bool
	err := s.callbacks.view(func(tx *bolt.Tx) error {
		owner, err := runningOwner(tx, lease)
		protected = owner != nil
		return err
	})
	return protected, err
}

func (s *CloseSettlement) closeProtectionFor(claim CloseIntentClaim) (closeProtection, error) {
	var p closeProtection
	err := s.callbacks.view(func(tx *bolt.Tx) error {
		if err := verifyCloseIntentTx(tx, claim); err != nil {
			return err
		}
		r, err := runningOwner(tx, claim.LeaseUUID())
		if err != nil || r == nil {
			return err
		}
		if !r.closing() || !r.matchesClose(claim) {
			return ErrRunningSourceConflict
		}
		p = r.protection()
		return nil
	})
	return p, err
}

// This runs in the same transaction as the aggregate mutation head and
// before any receipt, history or callback can commit. The running UUID
// slot already replaces the ordinary reservation for the entire close.
func advanceProtectedClose(tx *bolt.Tx, r runningRecord, transition leaseMutationTransition, next leaseMutationHead) error {
	switch t := transition.(type) {
	case publishCloseLeaseMutation, replaceOperationWithCloseLeaseMutation:
		head, ok := next.(closeLeaseMutationHead)
		if !ok || !r.matchesClose(head.claim) {
			return ErrRunningSourceConflict
		}
		digest, op, err := runningHead(tx, r.Source.Intent)
		if err != nil {
			return err
		}
		if digest != r.Source.HeadSHA256 || (op.Valid() && op != head.claim.ActiveReleaseOperationID()) {
			return ErrRunningSourceConflict
		}
		r.CloseIntentID = head.claim.IntentID()
		if r.Phase == runningPending {
			r.Phase = runningCancelClosing
		} else {
			r.Phase = runningClosing
		}
	case advanceCloseLeaseMutation:
		if !r.closing() || !r.matchesClose(t.previous) || !r.matchesClose(t.next) {
			return ErrRunningSourceConflict
		}
		return nil
	case completeCloseLeaseMutation:
		if !r.closing() || !r.matchesClose(t.previous) || t.protection != r.protection() {
			return ErrRunningSourceConflict
		}
		if r.Phase == runningCancelClosing {
			r.Phase = runningCancelClosed
		} else {
			r.Phase = runningClosed
		}
	default:
		return ErrRunningSourceConflict
	}
	_, err := writeRunningRequest(tx, r)
	return err
}

func (p closeProtection) owns(record *migrationSourceRecord) bool {
	return p.ownsOriginal(record) && record.Phase == sourceSealing
}

func (p closeProtection) ownsOriginal(record *migrationSourceRecord) bool {
	return p.required() && record != nil && record.OriginKey == "" &&
		record.RunningFence == p.fence && record.CloseIntentID == p.closeID && record.Request.Intent == p.intent
}

func (p closeProtection) verifyRetention(tx *bolt.Tx, entry RetentionEntry) error {
	if entry.Status != RetentionStatusMigrating || entry.OriginalLeaseUUID != p.intent.SourceLease ||
		entry.MigrationKey != p.intent.Key() || entry.Partition != p.partition {
		return ErrRunningSourceConflict
	}
	record, err := readMigrationSource(tx, entry.MigrationKey)
	if err != nil {
		return err
	}
	if !p.owns(record) {
		return ErrRunningSourceConflict
	}
	return nil
}

// Install both sides of the ownership edge before the first rename. A
// crash can expose an incomplete physical cohort, never an Active row. A
// retry may see only the unmoved suffix. Its names must be a subset of the
// complete original inventory and it must not rewrite the original row.
func (s *CloseSettlement) recordProtectedClose(p closeProtection, claim CloseIntentClaim, entry RetentionEntry) (bool, error) {
	// RecordRetention already holds the lease lock. Ordinary retention
	// does not contend on this lock with source reservation accounting.
	s.retentions.sourceCommands.Lock()
	defer s.retentions.sourceCommands.Unlock()
	slot, err := s.sourceSlotFor(p.intent)
	if err != nil {
		return false, err
	}
	store := s.retentions
	store.mu.Lock()
	defer store.mu.Unlock()
	entry.Partition = p.partition
	entry.Status = RetentionStatusMigrating
	entry.MigrationKey = p.intent.Key()
	if err := validateRetentionEntryResourceProfiles(&entry); err != nil {
		return false, err
	}
	if err := validateRetentionSourceAuthorityForBinding(&entry); err != nil {
		return false, err
	}
	key := []byte(entry.OriginalLeaseUUID)
	if err := validateAuthoritativeRetentionIdentity(key, &entry); err != nil {
		return false, err
	}
	created := false
	err = store.update(func(tx *bolt.Tx) error {
		rows := tx.Bucket(retentionBucketName)
		if rows == nil {
			return errors.New("missing retention bucket")
		}
		if raw := rows.Get(key); raw != nil {
			prior, err := decodeRetentionEntry(raw)
			if err != nil {
				return err
			}
			if err := p.verifyRetention(tx, prior); err != nil {
				return err
			}
			if err := retentionEntryMatchesClose(prior, claim); err != nil {
				return err
			}
			for _, name := range entry.RetainedVolumeNames {
				if !slices.Contains(prior.RetainedVolumeNames, name) {
					return ErrRunningSourceConflict
				}
			}
			return nil
		}
		journal, err := tx.CreateBucketIfNotExists(migrationSourcesBucket)
		if err != nil {
			return err
		}
		fence, err := slot.allocateSourceFence(store, journal, p.intent)
		if err != nil {
			return err
		}
		raw, err := marshalRetentionEntry(entry)
		if err != nil {
			return err
		}
		digest := sourceDigest(raw)
		record := migrationSourceRecord{
			Request: migration.RetainedSource{Intent: p.intent, Generation: entry.Generation, RowSHA256: digest},
			Phase:   sourceSealing, Fence: fence, ProtectedSHA256: digest, RunningFence: p.fence, CloseIntentID: p.closeID,
		}
		if err := writeMigrationSource(journal, record); err != nil {
			return err
		}
		if err := rows.Put(key, raw); err != nil {
			return err
		}
		if err := p.verifyRetention(tx, entry); err != nil {
			return err
		}
		budget := newStoppedAuthoritativeInspectionBudget()
		if err := rows.ForEach(budget.observe); err != nil {
			return err
		}
		created = true
		return nil
	})
	if err != nil {
		return false, err
	}
	if created {
		store.indexApply(entry.OriginalLeaseUUID, nil, &entry)
	}
	return true, nil
}

// Release retirement and the closed receipt live in separate databases.
// The only recoverable gap after retirement has both a live close head
// and the exact protected cohort. Absence alone never proves completion.
func (s *CloseSettlement) verifyClosingSource(r runningRecord) error {
	i := r.Source.Intent
	if !s.retentions.ownsMigrationSource(i) {
		return ErrRunningSourceConflict
	}
	if err := s.callbacks.view(r.verifyCloseHead); err != nil {
		return err
	}
	_, claim, found, err := s.releases.claimForClose(i.SourceLease)
	if err != nil {
		return err
	}
	if found {
		digest := claim.Digest()
		if r.closed() || claim.Version() != r.Source.ReleaseVersion || hex.EncodeToString(digest[:]) != r.Source.ReleaseSHA256 {
			return ErrRunningSourceConflict
		}
	}
	return s.retentions.view(func(tx *bolt.Tx) error {
		journal := tx.Bucket(retentionBucketName)
		if journal == nil {
			return errors.New("missing retention bucket")
		}
		raw := journal.Get([]byte(i.SourceLease))
		if raw == nil {
			rec, err := readMigrationSource(tx, i.Key())
			if err != nil {
				return err
			}
			if !found || rec != nil {
				return ErrRunningSourceConflict
			}
			return nil
		}
		entry, err := decodeRetentionEntry(raw)
		if err != nil {
			return err
		}
		disk, err := SumSKUResourceSnapshotDiskMB(entry.Items, entry.ResourceProfiles)
		if err != nil || disk != r.DiskMB {
			return ErrRunningSourceConflict
		}
		if r.closed() {
			return r.verifyStoppedRetention(tx, entry)
		}
		return r.protection().verifyRetention(tx, entry)
	})
}

// ProtectedVolumeNames exposes the immutable plan to a started physical
// execution. Its detached names cannot stand in for post-rename evidence.
func (s *CloseSettlement) ProtectedVolumeNames(subject ClosePhysicalSubject) ([]string, error) {
	if !subject.validFor(s) || !subject.ProtectedRetention() {
		return nil, ErrRunningSourceConflict
	}
	claim := subject.Intent()
	unlock := s.lockLease(claim.LeaseUUID())
	defer unlock()
	p, err := s.closeProtectionFor(claim)
	if err != nil {
		return nil, err
	}
	if p != subject.state.protection {
		return nil, ErrRunningSourceConflict
	}
	var names []string
	err = s.retentions.view(func(tx *bolt.Tx) error {
		rows := tx.Bucket(retentionBucketName)
		if rows == nil || rows.Get([]byte(claim.LeaseUUID())) == nil {
			return ErrNoRetention
		}
		entry, err := decodeRetentionEntry(rows.Get([]byte(claim.LeaseUUID())))
		if err != nil {
			return err
		}
		if err := p.verifyRetention(tx, entry); err != nil {
			return err
		}
		if err := retentionEntryMatchesClose(entry, claim); err != nil {
			return err
		}
		names = slices.Clone(entry.RetainedVolumeNames)
		return nil
	})
	return names, err
}
