package shared

import (
	"context"
	"encoding/hex"
	"errors"
	"os"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

// RecordedReader selects an assigned domain for one journal observation.
// The files and allocator checks remain with the storage owner.
type RecordedReader struct {
	recordedSequence  *readerSequence
	readerObservation RecordedImport
	recheckGroup      worker.Domain
	recheckDevice     worker.Device
}

func (v RecordedImport) ReaderOn(group worker.Domain, device worker.Device) RecordedReader {
	return RecordedReader{readerObservation: v, recheckGroup: group, recheckDevice: device}
}

// Observation returns only the original lookup. A new reader revision
// invalidates it even when the member itself remains unchanged.
func (r RecordedReader) Observation() RecordedImport { return r.readerObservation }

// A pendingReader recovered from the journal can only be retired. The
// live capability below also needs the exact lease that made the new
// claim. It never escapes the synchronous owner of the original pins.
type activeReader struct {
	assignment      workerGuard
	committedReader pendingReader
	localClaim      worker.ReaderClaim
	localRecord     worker.ReaderRecord
	inspectRecorded func(context.Context) error
}

// Reserve only here, immediately after the write and its authoritative
// readback. No API takes an existing pendingReader to issue a launch.
func (g workerGuard) startRecordedCheck(ctx context.Context, v RecordedImport, inspect func(context.Context) error) (activeReader, error) {
	var none activeReader
	if inspect == nil {
		return none, ErrTransferConflict
	}
	if err := g.checkStorageContext(ctx); err != nil {
		return none, err
	}
	p, err := g.claimRecordedReader(ctx, v)
	if err != nil {
		return none, err
	}
	m := v.recordedMember
	record := worker.ReaderRecord{Scope: p.pendingScope, RootInode: m.RootInode, MarkerInode: m.MarkerInode}
	if !validCheckpointDigest(p.pendingChecksum) || !validCheckpointDigest(m.TreeSHA256) {
		return none, ErrTransferConflict
	}
	if _, err := hex.Decode(record.CheckpointSHA256[:], []byte(p.pendingChecksum)); err != nil {
		return none, ErrTransferConflict
	}
	if _, err := hex.Decode(record.TreeSHA256[:], []byte(m.TreeSHA256)); err != nil {
		return none, ErrTransferConflict
	}
	claim, stamp, err := g.idleGroup.ReserveRecheck(record, g.volumeDevice)
	if err := g.checkReaderStamp(ctx, p.pendingHold, stamp, err); err != nil {
		return none, err
	}
	return activeReader{assignment: g, committedReader: p, localClaim: claim, localRecord: record, inspectRecorded: inspect}, nil
}

// Both the initial reservation and the final match may wait on the
// kernel. Classify a stale label only after checking both lifetimes.
func (g workerGuard) checkReaderStamp(ctx context.Context, hold readerHold, stamp string, readErr error) error {
	if stopped := g.checkStorageContext(ctx); stopped != nil {
		return stopped
	}
	if readErr != nil || !hold.valid() || stamp != hold.GroupSHA256 {
		return ErrTransferBusy
	}
	return nil
}

// Reading the active checkpoint is distinct from selecting a settled
// member. The ordinary lookup must continue to report busy throughout.
func (a activeReader) currentReader(ctx context.Context) error {
	if err := a.assignment.checkStorageContext(ctx); err != nil {
		return err
	}
	p := a.committedReader
	s, t := p.pendingStore, p.pendingScope
	if s == nil || t != a.localRecord.Scope || t.Validate() != nil {
		return ErrTransferConflict
	}
	row, err := s.recordedOwner(ctx, s, t.Source.Intent.Key(), t.DestinationFence)
	if err != nil {
		return a.assignment.finishReaderWait(ctx, err)
	}
	now, err := row.readerAt(s)
	if err != nil || now != p {
		return a.assignment.finishReaderWait(ctx, ErrTransferConflict)
	}
	return a.assignment.checkStorageContext(ctx)
}

// Never call storage under a pool, journal or lease mutex. Bracket the
// wait with an exact journal read. Storage still owns both original
// descriptors and rechecks its project, quota, allocation and mount.
func (a activeReader) inspectReader(ctx context.Context) error {
	if a.inspectRecorded == nil {
		return ErrTransferConflict
	}
	if err := a.currentReader(ctx); err != nil {
		return err
	}
	if err := a.inspectRecorded(ctx); err != nil {
		return a.assignment.finishReaderWait(ctx, err)
	}
	return a.currentReader(ctx)
}

// Only an inspection by this owner may carry its local error through
// the supervisor. The child sees no error data. Worker failures still
// collapse to a custody conflict at the storage boundary.
type readerRefusal struct{ inspectionErr error }

func (readerRefusal) Error() string { return "recorded reader inspection refused" }

func (a activeReader) CheckReaderClaim(ctx context.Context, attempt worker.ReaderAttempt) (worker.CheckedReaderClaim, error) {
	var none worker.CheckedReaderClaim
	check := func() (worker.CheckedReaderClaim, error) {
		proof, err := a.localClaim.CheckReaderAttempt(attempt, a.localRecord,
			a.assignment.volumeDevice, a.committedReader.pendingHold.GroupSHA256)
		if err != nil {
			return none, ErrTransferBusy
		}
		return proof, nil
	}
	if _, err := check(); err != nil {
		return none, err
	}
	if err := a.inspectReader(ctx); err != nil {
		return none, readerRefusal{inspectionErr: err}
	}
	return check()
}

func (a activeReader) verifyLocalMatch(ctx context.Context, match worker.LocalMatch) error {
	if err := a.assignment.checkStorageContext(ctx); err != nil {
		return err
	}
	stamp, err := a.localClaim.CheckLocalMatch(a.assignment.idleGroup, match, a.localRecord, a.assignment.volumeDevice)
	return a.assignment.checkReaderStamp(ctx, a.committedReader.pendingHold, stamp, err)
}

func (a activeReader) compareRecorded(ctx context.Context, dir, marker *os.File, layout StageLayout) error {
	g, p := a.assignment, a.committedReader
	var match worker.LocalMatch
	err := g.idleGroup.WithExclusive(p.pendingScope.Source.Intent.Destination, g.volumeDevice, func(x worker.Exclusive) error {
		var err error
		match, err = a.localClaim.Recheck(ctx, x, a, dir, marker, layout.Bindings)
		return err
	})
	if err != nil {
		if stopped := g.checkStorageContext(ctx); stopped != nil {
			return stopped
		}
		if refused, ok := errors.AsType[readerRefusal](err); ok && refused.inspectionErr != nil {
			return refused.inspectionErr
		}
		return ErrTransferConflict
	}
	if err := a.verifyLocalMatch(ctx, match); err != nil {
		return err
	}
	if err := a.inspectReader(ctx); err != nil {
		return err
	}
	if err := a.verifyLocalMatch(ctx, match); err != nil {
		return err
	}
	if err := g.retireRecordedReader(ctx, p); err != nil {
		return err
	}
	return a.verifyLocalMatch(ctx, match)
}

// RecheckRecordedImport compares one existing member without a peer
// connection, a new transfer grant or a write to the stage. On error
// after claiming, reconciliation may be needed even if no child ran.
// Success is local to this check. It cannot authorize adoption or refund.
func (s *RetentionStore) RecheckRecordedImport(ctx context.Context, reader RecordedReader, dir, marker *os.File, layout StageLayout, inspect func(context.Context) error) (RecordedComparison, error) {
	var none RecordedComparison
	if err := checkClaimContext(ctx); err != nil {
		return none, err
	}
	v := reader.readerObservation
	if s == nil || s != v.recordedStore || dir == nil || marker == nil || dir == marker || inspect == nil ||
		layout.Durable != v.recordedDurable || layout.ProjectID != v.recordedMember.ProjectID {
		return none, ErrTransferConflict
	}
	if _, bounded := ctx.Deadline(); !bounded {
		return none, ErrTransferConflict
	}
	scope, err := s.CheckRecordedImport(ctx, v)
	if err != nil {
		return none, err
	}
	m := v.recordedMember
	if err := reader.recheckDevice.CheckReaderPins(dir, marker, layout.Bindings, m.RootInode, m.MarkerInode); err != nil {
		return none, ErrTransferConflict
	}
	err = withinWorkerDomain(ctx, reader.recheckGroup, scope.Source.Intent.Destination, reader.recheckDevice, func(g workerGuard) error {
		a, err := g.startRecordedCheck(ctx, v, inspect)
		if err != nil {
			return err
		}
		return a.compareRecorded(ctx, dir, marker, layout)
	})
	if err != nil {
		return none, err
	}
	if err := checkClaimContext(ctx); err != nil {
		return none, err
	}
	return RecordedComparison{comparedReading: reader}, nil
}
