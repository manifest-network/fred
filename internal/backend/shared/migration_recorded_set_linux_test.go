package shared

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
)

func recordedPair(t *testing.T) *receivedFixture {
	t.Helper()
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	f.scope.Epoch++
	f.scope.Volume++
	f.dirty(t)
	f.submit(t)
	return f
}

func (f *receivedFixture) lookupReader(t *testing.T, ordinal int) RecordedReader {
	t.Helper()
	v, err := f.b.store.RecordedRetainedImport(t.Context(), f.receipt, ordinal)
	require.NoError(t, err)
	return v.ReaderOn(worker.Domain{}, worker.Device{})
}

// Drive the same two journal transitions as a real comparison. No test
// domain here can open a stage. The XFS test runs the actual readers.
func (f *receivedFixture) answerReader(t *testing.T, r RecordedReader) RecordedComparison {
	t.Helper()
	scope, err := f.b.store.CheckRecordedImport(t.Context(), r.Observation())
	require.NoError(t, err)
	require.NoError(t, f.edit(func(row *destinationRecord) {
		changeReaderForTest(row)
		row.importCheckpoint.Reading.Ordinal = scope.Volume
	}))
	require.NoError(t, f.edit(changeReaderForTest))
	return RecordedComparison{comparedReading: r}
}

func TestRecordedComparisonRequiresExactRequest(t *testing.T) {
	var missing RecordedComparison
	require.False(t, missing.AnswersReader(RecordedReader{}))
	f := recordedPair(t)
	first := f.lookupReader(t, 1)
	require.False(t, missing.AnswersReader(first))
	assigned := first
	assigned.recordedSequence = new(readerSequence)
	reply := f.answerReader(t, assigned)
	require.True(t, reply.AnswersReader(assigned))
	require.False(t, reply.AnswersReader(first))
	retry := assigned
	retry.recordedSequence = new(readerSequence)
	require.False(t, reply.AnswersReader(retry))
	retry = assigned
	retry.readerObservation = f.lookupReader(t, 1).Observation()
	require.False(t, reply.AnswersReader(retry))
}

func TestRecordedSetSuccess(t *testing.T) {
	for _, name := range []string{"retained", "retired", "bound"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var f *receivedFixture
			var first RecordedReader
			count := 2
			if name == "bound" {
				var bound BoundDestination
				f, _, bound = newDirtyBoundFixture(t)
				require.NoError(t, f.edit(func(r *destinationRecord) {
					f.appendReceived(r)
					r.Received.Durable = 1
				}))
				one, err := f.b.store.RecordedBoundImport(ctx, bound, 1)
				require.NoError(t, err)
				first = one.ReaderOn(worker.Domain{}, worker.Device{})
				count = 1
			} else {
				f = recordedPair(t)
				if name == "retired" {
					f.scope.Epoch++
					require.NoError(t, f.b.store.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
				}
				f.reopen(t)
				first = f.lookupReader(t, 1)
			}
			s := f.b.store
			before, seq := f.readerState(t)
			held, budget := f.b.pool.destinations.total, f.b.pool.destinations.budget
			calls := 0
			var pass *readerSequence
			read := func(work context.Context, r RecordedReader) (RecordedComparison, error) {
				require.Same(t, ctx, work)
				calls++
				require.Equal(t, calls, r.Observation().recordedScope.Volume)
				require.NotNil(t, r.recordedSequence)
				if calls == 1 {
					pass = r.recordedSequence
				}
				require.Same(t, pass, r.recordedSequence)
				return f.answerReader(t, r), nil
			}
			require.NoError(t, s.RecheckRecordedSet(ctx, first, read))
			require.ErrorIs(t, s.RecheckRecordedSet(ctx, first, read), ErrTransferConflict)
			require.Equal(t, count, calls)
			after, now := f.readerState(t)
			require.Equal(t, seq, now)
			require.Equal(t, before.Received.ReaderRevision+2*uint64(count), after.Received.ReaderRevision)
			require.Equal(t, before.Received.Members, after.Received.Members)
			require.Equal(t, before.importCheckpoint.Epoch, after.importCheckpoint.Epoch)
			require.Equal(t, before.importCheckpoint.Phase, after.importCheckpoint.Phase)
			require.True(t, after.importCheckpoint.epochSettled())
			require.Equal(t, held, f.b.pool.destinations.total)
			require.Equal(t, budget, f.b.pool.destinations.budget)
			if name != "bound" {
				f.denyRefund(t)
			}
		})
	}
}

func TestRecordedSetNoSkippedOrSubstitutedMember(t *testing.T) {
	for _, name := range []string{"empty", "unchanged", "unscoped", "other-device", "same-stamp", "other-member", "extra-reader", "reader-in-progress", "retirement", "owner-drift", "canceled", "error-after-read", "panic"} {
		t.Run(name, func(t *testing.T) {
			f := recordedPair(t)
			s := f.b.store
			first := f.lookupReader(t, 1)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			held := f.b.pool.destinations.total
			var prior RecordedComparison
			// Obtain the exact first request from an abandoned pass.
			// Neither pass has advanced a single revision yet.
			refused := errors.New("comparison failed")
			if name == "same-stamp" {
				err := s.RecheckRecordedSet(ctx, first, func(_ context.Context, r RecordedReader) (RecordedComparison, error) {
					prior = RecordedComparison{comparedReading: r}
					return prior, refused
				})
				require.ErrorIs(t, err, refused)
			}
			calls := 0
			read := func(_ context.Context, r RecordedReader) (RecordedComparison, error) {
				calls++
				require.Equal(t, calls, r.Observation().recordedScope.Volume)
				if name == "unchanged" {
					return RecordedComparison{comparedReading: r}, nil
				}
				result := f.answerReader(t, r)
				switch name {
				case "empty":
					return RecordedComparison{}, nil
				case "unscoped":
					result.comparedReading.recordedSequence = nil
				case "other-device":
					result.comparedReading.recheckDevice.Minor++
				case "same-stamp":
					require.Equal(t, prior.comparedReading.Observation(), r.Observation())
					return prior, nil
				case "other-member":
					if calls == 2 {
						return prior, nil
					}
					prior = result
				case "extra-reader":
					f.answerReader(t, f.lookupReader(t, 1))
				case "reader-in-progress":
					require.NoError(t, f.edit(changeReaderForTest))
				case "retirement":
					f.scope.Epoch++
					require.NoError(t, s.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
				case "owner-drift":
					f.rewriteReaderForTest(t, func(row *destinationRecord) {
						row.Received.Members[1].TreeSHA256 = strings.Repeat("8", 64)
					})
				case "canceled":
					cancel()
				case "error-after-read":
					return result, refused
				case "panic":
					panic(refused)
				}
				return result, nil
			}
			run := func() error { return s.RecheckRecordedSet(ctx, first, read) }
			switch name {
			case "owner-drift":
				require.EqualError(t, run(), "destination reservation projection disagrees with durable state")
				f.reopen(t)
			case "panic":
				require.PanicsWithValue(t, refused, func() { _ = run() })
			case "canceled":
				require.ErrorIs(t, run(), context.Canceled)
			case "reader-in-progress":
				require.ErrorIs(t, run(), ErrTransferBusy)
			case "error-after-read":
				require.ErrorIs(t, run(), refused)
			default:
				require.ErrorIs(t, run(), ErrTransferConflict)
			}
			expected := 1
			if name == "other-member" {
				expected = 2
			}
			require.Equal(t, expected, calls)
			require.Equal(t, held, f.b.pool.destinations.total)
			f.denyRefund(t)
		})
	}
}

func TestRecordedSetRequiresCompleteCurrentBooking(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	s := f.b.store
	read := func(context.Context, RecordedReader) (RecordedComparison, error) {
		t.Fatal("invalid set reached a reader")
		return RecordedComparison{}, nil
	}
	first := f.lookupReader(t, 1)
	require.ErrorIs(t, s.RecheckRecordedSet(ctx, first, read), ErrTransferConflict)
	f.scope.Epoch++
	f.scope.Volume++
	f.dirty(t)
	f.submit(t)
	require.ErrorIs(t, s.RecheckRecordedSet(ctx, first, read), ErrTransferConflict)
	require.ErrorIs(t, s.RecheckRecordedSet(ctx, f.lookupReader(t, 2), read), ErrTransferConflict)
	first = f.lookupReader(t, 1)
	require.ErrorIs(t, s.RecheckRecordedSet(ctx, RecordedReader{}, read), ErrTransferConflict)
	require.ErrorIs(t, s.RecheckRecordedSet(ctx, first, nil), ErrTransferConflict)
	require.ErrorIs(t, s.RecheckRecordedSet(context.WithoutCancel(ctx), first, read), ErrTransferConflict)
	require.ErrorIs(t, (*RetentionStore)(nil).RecheckRecordedSet(ctx, first, read), ErrTransferConflict)
	scoped := first
	scoped.recordedSequence = &readerSequence{}
	require.ErrorIs(t, s.RecheckRecordedSet(ctx, scoped, read), ErrTransferConflict)
	f.reopen(t)
	require.ErrorIs(t, f.b.store.RecheckRecordedSet(ctx, first, read), ErrTransferConflict)
	f.rewriteReaderForTest(t, func(row *destinationRecord) { row.Received.ReaderRevision = math.MaxUint64 - 3 })
	f.reopen(t)
	first = f.lookupReader(t, 1)
	require.ErrorIs(t, f.b.store.RecheckRecordedSet(ctx, first, read), ErrTransferConflict)
	cancel()
	require.ErrorIs(t, f.b.store.RecheckRecordedSet(ctx, first, read), context.Canceled)
}

func TestRecordedSetOwnerIncludesAllMembers(t *testing.T) {
	f := recordedPair(t)
	row, _ := f.readerState(t)
	want, err := row.completeReaderSet()
	require.NoError(t, err)
	row.Received.ReaderRevision += 2
	row.importCheckpoint.Checksum = strings.Repeat("a", 64)
	got, err := row.completeReaderSet()
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, uint64(2), row.Received.ReaderRevision)
	row.Received.Members[1].TreeSHA256 = strings.Repeat("8", 64)
	changed, err := row.completeReaderSet()
	require.NoError(t, err)
	require.NotEqual(t, want, changed)
}
