package shared

import (
	"context"
	"encoding/json"
	"errors"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/util"
)

// PrivateImportSeal is an observation of one sealed, still fully charged
// booking at this open store. It grants neither activation nor cleanup.
type PrivateImportSeal struct {
	sealStore      *RetentionStore
	sealKey        string
	sealFence      uint64
	sealCheckpoint string
}

// A missing seal is a confirmed observation. An ambiguous commit, a
// failed readback or an expired caller after admission is different.
var (
	ErrImportNotSealed   = errors.New("destination remains unsealed")
	ErrImportSealUnknown = errors.New("destination seal requires reconciliation")
)

// PrivateSetStorage is the local storage owner's synchronous inspection.
// The owner keeps the private namespace excluded until SealRecordedSet
// returns. Only the reader supervisor can issue a RecordedComparison.
type PrivateSetStorage interface {
	ReservePrivateSet(context.Context, PrivateInventory) (PrivateReservationCheck, error)
	CheckPrivateSet(context.Context, PrivateInventory) (PrivateReservationCheck, error)
	ComparePrivateMember(context.Context, RecordedReader) (RecordedComparison, error)
}

// Prepare one detached inventory before touching the filesystem. Later
// observations get new reader revisions. Their original identities are
// still protected by the reservation for this exact ordered prefix.
func (s *RetentionStore) privateInventory(ctx context.Context, first RecordedImport) (PrivateInventory, error) {
	t := first.recordedScope
	row, err := s.recordedOwner(ctx, first.recordedStore, t.Source.Intent.Key(), t.DestinationFence)
	if err != nil {
		return PrivateInventory{}, err
	}
	if _, err := row.startReaderSet(); err != nil {
		return PrivateInventory{}, err
	}
	members := make([]RecordedImport, len(row.Received.Members))
	for i := range members {
		members[i], err = row.recordedAt(s, i+1)
		if err != nil {
			return PrivateInventory{}, err
		}
	}
	if members[0] != first {
		return PrivateInventory{}, ErrTransferConflict
	}
	if err := checkClaimContext(ctx); err != nil {
		return PrivateInventory{}, err
	}
	return PrivateInventory{inventoryPrefix: &privatePrefix{inventoryMembers: members}, inventoryCheckpoint: first.recordedChecksum}, nil
}

// SealRecordedSet never accepts a saved pass. Perform an entire new
// comparison under the caller's storage exclusion and commit only its
// exact successor. No filesystem callback runs under a journal lock.
func (s *RetentionStore) SealRecordedSet(ctx context.Context, first RecordedReader, storage PrivateSetStorage) (PrivateImportSeal, error) {
	var none PrivateImportSeal
	if err := checkClaimContext(ctx); err != nil {
		return none, err
	}
	v := first.readerObservation
	if _, ok := ctx.Deadline(); !ok || s == nil || s != v.recordedStore ||
		first.recordedSequence != nil || v.recordedScope.Volume != 1 || util.IsNilInterface(storage) {
		return none, ErrTransferConflict
	}
	inventory, err := s.privateInventory(ctx, v)
	if err != nil {
		return none, err
	}
	reserved, err := storage.ReservePrivateSet(ctx, inventory)
	if err != nil {
		return none, err
	}
	if reserved.checkedInventory != inventory || reserved.checkedDevice == 0 {
		return none, ErrTransferConflict
	}
	pass, err := s.compareRecordedSet(ctx, first, storage.ComparePrivateMember)
	if err != nil {
		return none, err
	}
	// The fresh ordered pass advanced the reader revision. Bind the
	// second inspection to that exact successor and the original roots.
	inventory.inventoryCheckpoint = pass.priorCheckpoint
	checked, err := storage.CheckPrivateSet(ctx, inventory)
	if err != nil {
		return none, err
	}
	if checked.checkedInventory != inventory || checked.checkedDevice != reserved.checkedDevice {
		return none, ErrTransferConflict
	}
	key, fence := v.recordedScope.Source.Intent.Key(), v.recordedScope.DestinationFence
	var expected string
	err = s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		if s.destinationConfig.Pool.accountingBlockedLocked() {
			return nil, ErrResourceAccountingIncomplete
		}
		r, err := s.importOwner(tx, s, key, fence)
		if err != nil {
			return nil, err
		}
		if !pass.matchesPass(r) {
			return nil, ErrTransferConflict
		}
		r.Phase, r.sealing = destinationSealed, pass
		raw, err := json.Marshal(r)
		if err != nil {
			return nil, err
		}
		checksum, err := importEpochs.checksum(raw, r.importCheckpoint)
		if err != nil {
			return nil, err
		}
		if err := checkClaimContext(ctx); err != nil {
			return nil, err
		}
		expected = checksum
		return r, nil
	})
	if expected == "" {
		if err == nil {
			return none, ErrTransferConflict
		}
		return none, err
	}
	if err != nil {
		return none, errors.Join(ErrImportSealUnknown, err)
	}
	owner, err := s.recordedOwner(ctx, s, key, fence)
	if err != nil {
		return none, errors.Join(ErrImportSealUnknown, err)
	}
	seal, err := owner.privateSeal(s, key)
	if err != nil || seal.sealCheckpoint != expected {
		return none, ErrImportSealUnknown
	}
	if err := checkClaimContext(ctx); err != nil {
		return none, errors.Join(ErrImportSealUnknown, err)
	}
	return seal, nil
}

func (r destinationRecord) privateSeal(s *RetentionStore, key string) (PrivateImportSeal, error) {
	if r.Phase != destinationSealed {
		return PrivateImportSeal{}, ErrImportNotSealed
	}
	return PrivateImportSeal{sealStore: s, sealKey: key, sealFence: r.Fence,
		sealCheckpoint: r.importCheckpoint.Checksum}, nil
}

// RetainedImportSeal requires a fresh booking receipt after restart.
func (s *RetentionStore) RetainedImportSeal(ctx context.Context, receipt DestinationReservation) (PrivateImportSeal, error) {
	r, err := s.recordedOwner(ctx, receipt.issuer, receipt.bookingKey, receipt.bookingFence)
	if err != nil {
		return PrivateImportSeal{}, err
	}
	if r.Source == nil {
		return PrivateImportSeal{}, ErrTransferConflict
	}
	return r.privateSeal(s, receipt.bookingKey)
}

// BoundImportSeal cannot use an unbound running reservation. It requires
// the same stopped cohort, including both fences and the source record.
func (s *RetentionStore) BoundImportSeal(ctx context.Context, receipt BoundDestination) (PrivateImportSeal, error) {
	b := receipt.boundReservation
	r, err := s.recordedOwner(ctx, b.issuer, b.liveBookingKey, b.liveBookingFence)
	if err != nil {
		return PrivateImportSeal{}, err
	}
	stop, err := r.bindingCohort()
	if err != nil || stop != receipt.boundCohort {
		return PrivateImportSeal{}, ErrTransferConflict
	}
	return r.privateSeal(s, b.liveBookingKey)
}
