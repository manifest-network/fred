package shared

import (
	"context"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

// RecordedImport is one journal observation for the current open store.
// The checksum covers the whole booking and latest checkpoint, including
// any later worker. This value carries no grant, file or live comparison.
type RecordedImport struct {
	recordedStore    *RetentionStore
	recordedScope    migration.Transfer
	recordedDurable  int
	recordedMember   receivedMember
	recordedChecksum string
}

// RecordedRetainedImport describes a committed member of a retained booking.
func (s *RetentionStore) RecordedRetainedImport(ctx context.Context, receipt DestinationReservation, ordinal int) (RecordedImport, error) {
	var none RecordedImport
	r, err := s.retainedRecordedOwner(ctx, receipt)
	if err != nil {
		return none, err
	}
	return r.recordedAt(s, ordinal)
}

func (s *RetentionStore) retainedRecordedOwner(ctx context.Context, receipt DestinationReservation) (*destinationRecord, error) {
	r, err := s.recordedOwner(ctx, receipt.issuer, receipt.bookingKey, receipt.bookingFence)
	if err != nil {
		return nil, err
	}
	if r.Phase != destinationHeld {
		return nil, ErrTransferConflict
	}
	return r, nil
}

// RecordedBoundImport requires the exact stopped cohort. A capacity
// reservation alone cannot select an instance for recovery.
func (s *RetentionStore) RecordedBoundImport(ctx context.Context, receipt BoundDestination, ordinal int) (RecordedImport, error) {
	var none RecordedImport
	r, err := s.boundRecordedOwner(ctx, receipt)
	if err != nil {
		return none, err
	}
	return r.recordedAt(s, ordinal)
}

func (s *RetentionStore) boundRecordedOwner(ctx context.Context, receipt BoundDestination) (*destinationRecord, error) {
	b := receipt.boundReservation
	r, err := s.recordedOwner(ctx, b.issuer, b.liveBookingKey, b.liveBookingFence)
	if err != nil {
		return nil, err
	}
	stop, err := r.stopped()
	if err != nil || stop != receipt.boundCohort {
		return nil, ErrTransferConflict
	}
	return r, nil
}

// CheckRecordedImport returns the original scope only while the journal
// still matches. A newer epoch requires a fresh observation even when the
// selected member is unchanged. A physical check is a separate obligation.
func (s *RetentionStore) CheckRecordedImport(ctx context.Context, v RecordedImport) (migration.Transfer, error) {
	t := v.recordedScope
	r, err := s.recordedOwner(ctx, v.recordedStore, t.Source.Intent.Key(), t.DestinationFence)
	if err != nil {
		return migration.Transfer{}, err
	}
	current, err := r.recordedAt(s, t.Volume)
	if err != nil {
		return migration.Transfer{}, err
	}
	if current != v {
		return migration.Transfer{}, ErrTransferConflict
	}
	return current.recordedScope, nil
}

// RecordedStageFacts are measurements from a local XFS inspection. They
// describe no path, grant, tenant contents or permission to use a stage.
type RecordedStageFacts struct {
	Durable     int
	ProjectID   uint32
	RootInode   uint64
	MarkerInode uint64
}

// CheckRecordedStage compares the measured identities to a still-current
// member. Even success says nothing about the contents of the tree.
func (s *RetentionStore) CheckRecordedStage(ctx context.Context, v RecordedImport, got RecordedStageFacts) error {
	if _, err := s.CheckRecordedImport(ctx, v); err != nil {
		return err
	}
	m := v.recordedMember
	want := RecordedStageFacts{
		Durable: v.recordedDurable, ProjectID: m.ProjectID,
		RootInode: m.RootInode, MarkerInode: m.MarkerInode,
	}
	if got != want {
		return ErrTransferConflict
	}
	return nil
}

// Read a detached, validated record. The only work under the pool lock
// is the same accounting and journal inspection used for admission.
// No caller callbacks, filesystem walk or worker wait under that lock.
func (s *RetentionStore) recordedOwner(ctx context.Context, issuer *RetentionStore, key string, fence uint64) (*destinationRecord, error) {
	if err := checkClaimContext(ctx); err != nil {
		return nil, err
	}
	if s == nil || issuer != s || fence == 0 {
		return nil, ErrTransferConflict
	}
	p, err := s.destinationPool()
	if err != nil {
		return nil, err
	}
	var owner *destinationRecord
	err = func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.accountingBlockedLocked() {
			return ErrResourceAccountingIncomplete
		}
		return s.view(func(tx *bolt.Tx) error {
			var readErr error
			owner, readErr = s.importOwner(tx, issuer, key, fence)
			return readErr
		})
	}()
	// Check the caller after unlocking, including on an accounting
	// refusal or a journal mismatch. Neither outcome grants custody.
	if stopped := checkClaimContext(ctx); stopped != nil {
		return nil, stopped
	}
	if err != nil {
		return nil, err
	}
	return owner, nil
}

// Always use the chosen member's epoch. Unused grants can advance the
// fence without adding a member. Even a later dirty attempt keeps all
// recovery reads on hold until the worker and stage have been settled.
func (r *destinationRecord) recordedAt(s *RetentionStore, ordinal int) (RecordedImport, error) {
	if r.Phase == destinationSealed {
		return RecordedImport{}, ErrTransferConflict
	}
	if !r.importCheckpoint.epochSettled() {
		return RecordedImport{}, ErrTransferBusy
	}
	p := r.Received
	if p == nil || ordinal < 1 || ordinal > len(p.Members) {
		return RecordedImport{}, ErrTransferConflict
	}
	m := p.Members[ordinal-1]
	t, err := r.describedImport(ordinal, m.Epoch)
	if err != nil {
		return RecordedImport{}, err
	}
	return RecordedImport{
		recordedStore: s, recordedScope: t, recordedDurable: p.Durable,
		recordedMember: m, recordedChecksum: r.importCheckpoint.Checksum,
	}, nil
}
