package shared

import (
	"context"
	"math"

	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/migration"
)

// pendingReader is an observation of possible reader activity. Even an
// exact match can only be reconciled under the original vacant domain.
// It cannot start a worker or restore a lost comparison.
type pendingReader struct {
	pendingStore    *RetentionStore
	pendingScope    migration.Transfer
	pendingHold     readerHold
	pendingRevision uint64
	pendingChecksum string
}

func (r destinationRecord) readerAt(s *RetentionStore) (pendingReader, error) {
	h := r.importCheckpoint.Reading
	if s == nil || h == (readerHold{}) || !r.validReaderRevision() {
		return pendingReader{}, ErrTransferConflict
	}
	m := r.Received.Members[h.Ordinal-1]
	t, err := r.describedImport(h.Ordinal, m.Epoch)
	if err != nil {
		return pendingReader{}, err
	}
	return pendingReader{pendingStore: s, pendingScope: t, pendingHold: h,
		pendingRevision: r.Received.ReaderRevision, pendingChecksum: r.importCheckpoint.Checksum}, nil
}

// Check cancellation before waiting for the store. A zero guard still
// has to distinguish a stale observation from a missing worker. Only
// readerGroup may confirm the live borrow inside the transaction.
func (g workerGuard) checkReaderEntry(ctx context.Context) error {
	if g.domainContext == nil {
		return checkClaimContext(ctx)
	}
	return g.checkStorageContext(ctx)
}

// A refused wait can race cancellation just like a successful one.
// Check the original caller and domain before returning either outcome.
// A missing guard may still report a stale request, never success.
func (g workerGuard) finishReaderWait(ctx context.Context, result error) error {
	if result == nil {
		return g.checkStorageContext(ctx)
	}
	if stopped := g.checkReaderEntry(ctx); stopped != nil {
		return stopped
	}
	return result
}

func (g workerGuard) readerGroup(ctx context.Context, t migration.Transfer) (readerHold, error) {
	if g.domainContext == nil {
		return readerHold{}, ErrTransferBusy
	}
	stamp, err := g.checkWorker(t.Source.Intent.Destination)
	// Even a successful kernel check can race cancellation of either
	// parent. Check both immediately before publishing the transition.
	if stopped := g.checkStorageContext(ctx); stopped != nil {
		return readerHold{}, stopped
	}
	if err != nil {
		return readerHold{}, ErrTransferBusy
	}
	h := readerHold{Ordinal: t.Volume, DeviceMajor: g.volumeDevice.Major, DeviceMinor: g.volumeDevice.Minor, GroupSHA256: stamp}
	if !h.valid() {
		return readerHold{}, ErrTransferBusy
	}
	return h, nil
}

// Reserve only on the exact observed owner. A canceled or failed reply
// can leave the reader recorded even if creation was never attempted.
func (g workerGuard) claimRecordedReader(ctx context.Context, v RecordedImport) (pendingReader, error) {
	var none pendingReader
	if err := g.checkReaderEntry(ctx); err != nil {
		return none, err
	}
	s, t := v.recordedStore, v.recordedScope
	if s == nil || t.Validate() != nil {
		return none, ErrTransferConflict
	}
	var hold readerHold
	var revision uint64
	err := s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		if s.destinationConfig.Pool.accountingBlockedLocked() {
			return nil, ErrResourceAccountingIncomplete
		}
		r, err := s.importOwner(tx, s, t.Source.Intent.Key(), t.DestinationFence)
		if err != nil {
			return nil, err
		}
		current, err := r.recordedAt(s, t.Volume)
		if err != nil {
			return nil, err
		}
		if current != v || r.Received.ReaderRevision >= math.MaxUint64-1 {
			return nil, ErrTransferConflict
		}
		hold, err = g.readerGroup(ctx, t)
		if err != nil {
			return nil, err
		}
		revision = r.Received.ReaderRevision + 1
		r.Received.ReaderRevision = revision
		r.importCheckpoint.Reading = hold
		return r, nil
	})
	if err := g.finishReaderWait(ctx, err); err != nil {
		return none, err
	}
	// Obtain the committed checksum. Never predict it from a mutable
	// projection or continue with a different reader after a lost reply.
	r, err := s.recordedOwner(ctx, s, t.Source.Intent.Key(), t.DestinationFence)
	if err != nil {
		return none, g.finishReaderWait(ctx, err)
	}
	pending, err := r.readerAt(s)
	if err == nil && (pending.pendingHold != hold || pending.pendingScope != t || pending.pendingRevision != revision) {
		err = ErrTransferConflict
	}
	if err := g.finishReaderWait(ctx, err); err != nil {
		return none, err
	}
	return pending, nil
}

// The same lock must cover this check and the transaction. A different
// boot, device or group cannot retire the old reader. Clearing the hold
// preserves the charged prefix and never records a successful comparison.
func (g workerGuard) retireRecordedReader(ctx context.Context, p pendingReader) error {
	if err := g.checkReaderEntry(ctx); err != nil {
		return err
	}
	s, t := p.pendingStore, p.pendingScope
	if s == nil || t.Validate() != nil {
		return ErrTransferConflict
	}
	err := s.changeDestination(func(tx *bolt.Tx) (*destinationRecord, error) {
		if s.destinationConfig.Pool.accountingBlockedLocked() {
			return nil, ErrResourceAccountingIncomplete
		}
		r, err := s.importOwner(tx, s, t.Source.Intent.Key(), t.DestinationFence)
		if err != nil {
			return nil, err
		}
		current, err := r.readerAt(s)
		if err != nil {
			return nil, err
		}
		if current != p {
			return nil, ErrTransferConflict
		}
		h, err := g.readerGroup(ctx, t)
		if err != nil {
			return nil, err
		}
		if h != p.pendingHold {
			return nil, ErrTransferBusy
		}
		r.Received.ReaderRevision++
		r.importCheckpoint.Reading = readerHold{}
		return r, nil
	})
	return g.finishReaderWait(ctx, err)
}

// ReconcileRetainedReader settles an interrupted local recheck for the
// retained booking. Reacquire the booking from this store after restart.
// Success proves no reader remains, never that the contents matched.
func (s *RetentionStore) ReconcileRetainedReader(ctx context.Context, receipt DestinationReservation, group worker.Domain) error {
	r, err := s.retainedRecordedOwner(ctx, receipt)
	if err != nil {
		return err
	}
	return s.reconcileReader(ctx, r, group)
}

// ReconcileBoundReader requires the stopped cohort on the current
// booking, including when the original claim reply never arrived.
func (s *RetentionStore) ReconcileBoundReader(ctx context.Context, receipt BoundDestination, group worker.Domain) error {
	r, err := s.boundRecordedOwner(ctx, receipt)
	if err != nil {
		return err
	}
	return s.reconcileReader(ctx, r, group)
}

// Release the pool lock before obtaining the kernel lock. The transaction
// then compares the full pending observation under both locks, so a newer
// claim on the same member and group cannot be cleared by this attempt.
func (s *RetentionStore) reconcileReader(ctx context.Context, r *destinationRecord, group worker.Domain) error {
	p, err := r.readerAt(s)
	if err != nil {
		return err
	}
	local := p.pendingScope.Source.Intent.Destination
	h := p.pendingHold
	device := worker.Device{Major: h.DeviceMajor, Minor: h.DeviceMinor}
	return withinWorkerDomain(ctx, group, local, device, func(g workerGuard) error {
		return g.retireRecordedReader(ctx, p)
	})
}
