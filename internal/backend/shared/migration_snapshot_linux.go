package shared

import (
	"context"
	"encoding/json"
	"errors"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

// ImportSnapshot is a local observation. Only the hash of the exact
// retained stack may leave this boundary. It cannot activate a target,
// acknowledge custody, retire the source or release the reservation.
type ImportSnapshot struct {
	snapshotSeal     PrivateImportSeal
	snapshotManifest string
}

var (
	ErrImportSnapshotAbsent  = errors.New("no layout saved for this private import")
	ErrImportSnapshotUnknown = errors.New("destination snapshot requires reconciliation")
)

func (v ImportSnapshot) issuedSnapshot() bool {
	return v.snapshotSeal.sealStore != nil && validCheckpointDigest(v.snapshotSeal.sealCheckpoint) &&
		validCheckpointDigest(v.snapshotManifest)
}

// MatchesSealedBooking checks the issuer, booking and terminal position.
// A first save advances the owner checksum. Only ReplaysSeal tests that
// checksum for equality. Neither comparison proves current ownership.
func (v ImportSnapshot) MatchesSealedBooking(seal PrivateImportSeal) bool {
	got := v.snapshotSeal
	return v.issuedSnapshot() && validCheckpointDigest(seal.sealCheckpoint) &&
		got.sealStore == seal.sealStore && got.sealKey == seal.sealKey &&
		got.sealFence == seal.sealFence && got.sealPosition == seal.sealPosition
}

// ManifestSHA256 describes the canonical retained stack only for B's
// exact last transfer. It can differ from an earlier upload.
func (v ImportSnapshot) ManifestSHA256(last migration.Transfer) string {
	if !v.issuedSnapshot() || !v.snapshotSeal.sealPosition.matchesTransfer(last) {
		return ""
	}
	return v.snapshotManifest
}

// ReplaysSeal identifies an unchanged checkpoint after a successful save.
func (v ImportSnapshot) ReplaysSeal(seal PrivateImportSeal) bool {
	return v.snapshotSeal == seal && v.issuedSnapshot()
}

// ReadImportSnapshot needs a current local seal. A retained or bound
// booking can recover that seal without contacting the source. A stale
// checkpoint cannot establish either absence or successful storage.
func (s *RetentionStore) ReadImportSnapshot(ctx context.Context, seal PrivateImportSeal) (ImportSnapshot, error) {
	var none ImportSnapshot
	r, err := s.recordedOwner(ctx, seal.sealStore, seal.sealKey, seal.sealFence)
	if err != nil {
		return none, err
	}
	current, err := r.privateSeal(s, seal.sealKey)
	if err != nil || current != seal {
		return none, ErrTransferConflict
	}
	if r.Phase == destinationSealed {
		return none, ErrImportSnapshotAbsent
	}
	if r.Phase != destinationFrozen || r.FrozenLayout == nil || r.FrozenLayout.Manifest == nil {
		return none, errInvalidCheckpoint
	}
	raw, err := json.Marshal(r.FrozenLayout.Manifest)
	if err != nil {
		return none, errInvalidCheckpoint
	}
	result := ImportSnapshot{snapshotSeal: current, snapshotManifest: sourceDigest(raw)}
	if err := checkClaimContext(ctx); err != nil {
		return none, err
	}
	return result, nil
}

// SaveImportSnapshot checks the exact sealed predecessor in the owner's
// transaction. A fresh observation can replay an identical layout. After
// any uncertain commit, recover a new seal and read the local journal.
func (s *RetentionStore) SaveImportSnapshot(ctx context.Context, seal PrivateImportSeal, description TransferLayout) (ImportSnapshot, error) {
	var none ImportSnapshot
	if err := checkClaimContext(ctx); err != nil {
		return none, err
	}
	if _, ok := ctx.Deadline(); !ok || s == nil || seal.sealStore != s || seal.sealFence == 0 ||
		!validCheckpointDigest(seal.sealCheckpoint) || description.EncodedBytes() == 0 || description.EncodedBytes() > maxAuthoritativeRecordBytes {
		return none, ErrTransferConflict
	}
	// Decode outside the lock. The private bytes came directly from
	// the planner. Never hydrate a permission from the description.
	var layout transferLayoutV2
	body := []byte(description.layoutBody)
	if err := decodeStrictAuthoritativeObject(body, maxAuthoritativeRecordBytes, &layout); err != nil {
		return none, ErrTransferConflict
	}
	canonical, err := json.Marshal(layout)
	if err != nil || string(canonical) != description.layoutBody {
		return none, ErrTransferConflict
	}
	digest := sourceDigest(body)
	// Only the transaction can select the checkpoint for readback.
	var expected PrivateImportSeal
	admitted := false
	err = s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		if s.destinationConfig.Pool.accountingBlockedLocked() {
			return nil, ErrResourceAccountingIncomplete
		}
		r, err := s.importOwner(tx, seal.sealStore, seal.sealKey, seal.sealFence)
		if err != nil {
			return nil, err
		}
		current, err := r.privateSeal(s, seal.sealKey)
		if err != nil || current != seal || r.Booking == nil || r.Booking.ImportSet == nil ||
			r.Booking.ImportSet.LayoutSHA256 != digest || len(body) > r.Booking.Target.LayoutBytes {
			return nil, ErrTransferConflict
		}
		if r.Phase == destinationFrozen {
			expected = current
			return nil, checkClaimContext(ctx)
		}
		if r.Phase != destinationSealed {
			return nil, ErrTransferConflict
		}
		r.Phase, r.FrozenLayout, r.snapshotting = destinationFrozen, &layout, seal
		// Check semantic fit before classifying any error as an uncertain
		// write. The store repeats this inspection on every subsequent read.
		normalized := *r
		normalized.Phase, err = r.validatedSealOrigin()
		if err != nil || normalized.validateSnapshot() != nil {
			return nil, ErrTransferConflict
		}
		raw, err := json.Marshal(r)
		if err != nil {
			return nil, err
		}
		checkpoint, err := importEpochs.checksum(raw, r.importCheckpoint)
		if err != nil {
			return nil, err
		}
		if err := checkClaimContext(ctx); err != nil {
			return nil, err
		}
		expected = current
		expected.sealCheckpoint = checkpoint
		admitted = true
		return r, nil
	})
	// The same result can be read after a write or a pure replay.
	// Only a write admitted by this invocation can have lost its commit.
	var result ImportSnapshot
	if err == nil {
		result, err = s.ReadImportSnapshot(ctx, expected)
	}
	if err != nil && admitted {
		return none, errors.Join(ErrImportSnapshotUnknown, err)
	}
	return result, err
}
