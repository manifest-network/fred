package shared

import (
	"context"
	"encoding/json"
	"math"
)

// RecordedComparison answers one local comparison. It carries no
// files, durable seal, admission rights or authority to release a hold.
type RecordedComparison struct{ comparedReading RecordedReader }

// AnswersReader matches the complete assignment, including the journal
// revision, local worker domain and any in-process set sequence. A lost
// reply cannot answer even the zero request.
func (c RecordedComparison) AnswersReader(r RecordedReader) bool {
	var none RecordedComparison
	return c != none && c.comparedReading == r
}

// Every member belongs to the same in-process pass. Starting another
// pass, even from the same observation, cannot reuse its answers.
type readerSequence struct {
	sequenceOwner    string
	sequenceRevision uint64
}

// Pin all owner and epoch fields except the reader revision. The
// revision is checked separately against exactly two transitions per
// successful member. Work on a copy of the decoded owner. This digest
// is never written to either journal.
func (r destinationRecord) completeReaderSet() (string, error) {
	if !r.importCheckpoint.epochSettled() {
		return "", ErrTransferBusy
	}
	p := r.Received
	if r.Phase == destinationSealed || !r.completeImportPrefix() {
		return "", ErrTransferConflict
	}
	prefix := *p
	prefix.ReaderRevision = 0
	r.Received = &prefix
	owner, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	return importEpochs.checksum(owner, r.importCheckpoint)
}

// Check capacity only at the start. A completed pass can consume the
// last available pair of revisions and must still be confirmable.
func (r destinationRecord) startReaderSet() (string, error) {
	owner, err := r.completeReaderSet()
	if err != nil {
		return "", err
	}
	if r.Received.ReaderRevision > math.MaxUint64-2*uint64(len(r.Received.Members)) {
		return "", ErrTransferConflict
	}
	return owner, nil
}

// RecheckRecordedSet validates the whole recorded prefix in order,
// using one bounded reader at a time. A failed or lost reply starts
// over at member one. The final observation linearizes at the last
// journal read. It cannot establish the continued presence of files
// after the storage callback returns.
func (s *RetentionStore) RecheckRecordedSet(ctx context.Context, first RecordedReader,
	read func(context.Context, RecordedReader) (RecordedComparison, error)) error {
	_, err := s.compareRecordedSet(ctx, first, read)
	return err
}

func (s *RetentionStore) compareRecordedSet(ctx context.Context, first RecordedReader,
	read func(context.Context, RecordedReader) (RecordedComparison, error)) (sealTransition, error) {
	if err := checkClaimContext(ctx); err != nil {
		return sealTransition{}, err
	}
	v := first.readerObservation
	scope := v.recordedScope
	if _, ok := ctx.Deadline(); !ok || s == nil || s != v.recordedStore || read == nil ||
		scope.Volume != 1 || scope.Validate() != nil || first.recordedSequence != nil {
		return sealTransition{}, ErrTransferConflict
	}
	load := func() (*destinationRecord, error) {
		return s.recordedOwner(ctx, s, scope.Source.Intent.Key(), scope.DestinationFence)
	}
	row, err := load()
	if err != nil {
		return sealTransition{}, err
	}
	owner, err := row.startReaderSet()
	if err != nil {
		return sealTransition{}, err
	}
	count := len(row.Received.Members)
	initial := row.Received.ReaderRevision
	sequence := &readerSequence{sequenceOwner: owner, sequenceRevision: initial}
	for i := 1; i <= count; i++ {
		member, err := row.recordedAt(s, i)
		if err != nil {
			return sealTransition{}, err
		}
		if i == 1 && member != v {
			return sealTransition{}, ErrTransferConflict
		}
		request := first
		request.readerObservation = member
		request.recordedSequence = sequence
		if err := checkClaimContext(ctx); err != nil {
			return sealTransition{}, err
		}
		answer, err := read(ctx, request)
		if err != nil {
			return sealTransition{}, err
		}
		if !answer.AnswersReader(request) {
			return sealTransition{}, ErrTransferConflict
		}
		// No pool mutex, database transaction or worker lease spans the
		// storage call. Both the owner and its exact successor matter.
		row, err = load()
		if err != nil {
			return sealTransition{}, err
		}
		actual, err := row.completeReaderSet()
		if err != nil {
			return sealTransition{}, err
		}
		if actual != sequence.sequenceOwner || row.Received.ReaderRevision != sequence.sequenceRevision+2*uint64(i) {
			return sealTransition{}, ErrTransferConflict
		}
	}
	if err := checkClaimContext(ctx); err != nil {
		return sealTransition{}, err
	}
	return sealTransition{priorCheckpoint: row.importCheckpoint.Checksum, startRevision: initial}, nil
}
