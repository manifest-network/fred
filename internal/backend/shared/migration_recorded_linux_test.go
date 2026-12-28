package shared

import (
	"context"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/migration"
)

func TestReceiptRecordedOriginalEpoch(t *testing.T) {
	f := newReceivedFixture(t)
	s := f.b.store
	first := f.scope
	charge := f.b.pool.destinations.total
	refuse := func(ordinal int, cause error) {
		t.Helper()
		before, rows := f.b.snapshot(t), epochRows(t, s, importEpochs)
		got, err := s.RecordedRetainedImport(t.Context(), f.receipt, ordinal)
		require.ErrorIs(t, err, cause)
		require.Zero(t, got)
		require.Equal(t, before, f.b.snapshot(t))
		require.Equal(t, rows, epochRows(t, s, importEpochs))
	}
	refuse(1, ErrTransferConflict)
	f.dirty(t)
	refuse(1, ErrTransferBusy)
	require.NoError(t, s.recordPrivateImport(f.inspected(t)))
	for _, ordinal := range []int{math.MinInt, -1, 0, 2, math.MaxInt} {
		refuse(ordinal, ErrTransferConflict)
	}
	v, err := s.RecordedRetainedImport(t.Context(), f.receipt, 1)
	require.NoError(t, err)
	require.Equal(t, first, v.recordedScope)
	require.Equal(t, 2, v.recordedDurable)
	require.Equal(t, f.inspected(t).inspectedDrain.drainedReceipt.receiptMember, v.recordedMember)
	got, err := s.CheckRecordedImport(t.Context(), v)
	require.NoError(t, err)
	require.Equal(t, first, got)

	// An unused grant invalidates the old snapshot even though the
	// earlier member and its original transfer have not changed.
	f.scope.Epoch++
	require.NoError(t, s.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
	got, err = s.CheckRecordedImport(t.Context(), v)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, got)
	again, err := s.RecordedRetainedImport(t.Context(), f.receipt, 1)
	require.NoError(t, err)
	require.NotEqual(t, v.recordedChecksum, again.recordedChecksum)
	require.Equal(t, v.recordedMember, again.recordedMember)
	require.Equal(t, first, again.recordedScope)
	f.scope.Volume++
	f.scope.Epoch++
	require.NoError(t, f.admit(t, f.scope))
	refuse(1, ErrTransferBusy)
	got, err = s.CheckRecordedImport(t.Context(), again)
	require.ErrorIs(t, err, ErrTransferBusy)
	require.Zero(t, got)
	require.NoError(t, s.DrainRetainedImport(f.receipt, f.b.drain(t, f.scope)))
	drained, err := s.RecordedRetainedImport(t.Context(), f.receipt, 1)
	require.NoError(t, err)
	require.Equal(t, first, drained.recordedScope)
	refuse(2, ErrTransferConflict)
	f.scope.Epoch++
	f.dirty(t)
	refuse(1, ErrTransferBusy)
	refuse(2, ErrTransferBusy)
	require.NoError(t, s.recordPrivateImport(f.inspected(t)))
	stale := f.receipt
	f.reopen(t)
	s = f.b.store
	before, rows := f.b.snapshot(t), epochRows(t, s, importEpochs)
	invalid, err := s.RecordedRetainedImport(t.Context(), stale, 1)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, invalid)
	for i, scope := range []migration.Transfer{first, f.scope} {
		saved, err := s.RecordedRetainedImport(t.Context(), f.receipt, i+1)
		require.NoError(t, err)
		require.Equal(t, scope, saved.recordedScope)
		current, err := s.CheckRecordedImport(t.Context(), saved)
		require.NoError(t, err)
		require.Equal(t, scope, current)
		require.Equal(t, 2, saved.recordedDurable)
	}
	require.Equal(t, before, f.b.snapshot(t))
	require.Equal(t, rows, epochRows(t, s, importEpochs))
	require.Equal(t, charge, f.b.pool.destinations.total)
	f.denyRefund(t)
}

func TestReceiptRecordedClaimAndClear(t *testing.T) {
	for _, ordinal := range []int{1, 2} {
		t.Run(strconv.Itoa(ordinal), func(t *testing.T) {
			f := newReceivedFixture(t)
			s := f.b.store
			first := f.scope
			charge := f.b.pool.destinations.total
			var old RecordedImport
			if ordinal == 2 {
				f.dirty(t)
				f.submit(t)
				var err error
				old, err = s.RecordedRetainedImport(t.Context(), f.receipt, 1)
				require.NoError(t, err)
				f.scope.Epoch++
				f.scope.Volume++
			}
			require.NoError(t, f.admit(t, f.scope))
			require.NoError(t, f.edit(func(r *destinationRecord) {
				r.importCheckpoint.Phase = workerClaimed
				r.importCheckpoint.DomainSHA256 = strings.Repeat("1", 64)
			}))
			claimed, pending := f.b.snapshot(t), epochRows(t, s, importEpochs)
			for i := 1; i <= ordinal; i++ {
				got, err := s.RecordedRetainedImport(t.Context(), f.receipt, i)
				require.ErrorIs(t, err, ErrTransferBusy)
				require.Zero(t, got)
			}
			if ordinal == 2 {
				stale, err := s.CheckRecordedImport(t.Context(), old)
				require.ErrorIs(t, err, ErrTransferBusy)
				require.Zero(t, stale)
			}
			require.Equal(t, claimed, f.b.snapshot(t))
			require.Equal(t, pending, epochRows(t, s, importEpochs))
			require.Equal(t, charge, f.b.pool.destinations.total)
			require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerDirty }))
			require.NoError(t, f.edit(func(r *destinationRecord) { r.importCheckpoint.Phase = workerCleared }))
			before, rows := f.b.snapshot(t), epochRows(t, s, importEpochs)
			cleared, err := s.RecordedRetainedImport(t.Context(), f.receipt, ordinal)
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, cleared)
			if ordinal == 2 {
				stale, err := s.CheckRecordedImport(t.Context(), old)
				require.ErrorIs(t, err, ErrTransferConflict)
				require.Zero(t, stale)
				fresh, err := s.RecordedRetainedImport(t.Context(), f.receipt, 1)
				require.NoError(t, err)
				require.NotEqual(t, old.recordedChecksum, fresh.recordedChecksum)
				require.Equal(t, old.recordedMember, fresh.recordedMember)
				require.Equal(t, old.recordedDurable, fresh.recordedDurable)
				scope, err := s.CheckRecordedImport(t.Context(), fresh)
				require.NoError(t, err)
				require.Equal(t, first, scope)
			}
			require.Equal(t, before, f.b.snapshot(t))
			require.Equal(t, rows, epochRows(t, s, importEpochs))
			require.Equal(t, charge, f.b.pool.destinations.total)
		})
	}
}

func TestReceiptRecordedChecksExactMemberAndOwner(t *testing.T) {
	f := newReceivedFixture(t)
	other := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	s := f.b.store
	v, err := s.RecordedRetainedImport(t.Context(), f.receipt, 1)
	require.NoError(t, err)
	before, rows := f.b.snapshot(t), epochRows(t, s, importEpochs)
	refuse := func(store *RetentionStore, entry RecordedImport, cause error) {
		t.Helper()
		got, err := store.CheckRecordedImport(t.Context(), entry)
		require.ErrorIs(t, err, cause)
		require.Zero(t, got)
	}
	refuse(nil, v, ErrTransferConflict)
	refuse(s, RecordedImport{}, ErrTransferConflict)
	refuse(other.b.store, v, ErrTransferConflict)
	for _, change := range []func(*RecordedImport){
		func(m *RecordedImport) { m.recordedScope.Source.SourceFence++ },
		func(m *RecordedImport) { m.recordedScope.DestinationFence++ },
		func(m *RecordedImport) { m.recordedScope.Epoch++ },
		func(m *RecordedImport) { m.recordedScope.Volume++ },
		func(m *RecordedImport) { m.recordedScope.LayoutSHA256 = strings.Repeat("e", 64) },
		func(m *RecordedImport) { m.recordedDurable++ },
		func(m *RecordedImport) { m.recordedMember.Epoch++ },
		func(m *RecordedImport) { m.recordedMember.ProjectID++ },
		func(m *RecordedImport) { m.recordedMember.RootInode++ },
		func(m *RecordedImport) { m.recordedMember.MarkerInode++ },
		func(m *RecordedImport) { m.recordedMember.TreeSHA256 = strings.Repeat("9", 64) },
		func(m *RecordedImport) { m.recordedChecksum = "" },
	} {
		bad := v
		change(&bad)
		require.NotEqual(t, v, bad)
		refuse(s, bad, ErrTransferConflict)
	}
	hold := f.b.pool.HoldUnaccountedFootprint()
	blocked, err := s.RecordedRetainedImport(t.Context(), f.receipt, 1)
	require.ErrorIs(t, err, ErrResourceAccountingIncomplete)
	require.Zero(t, blocked)
	refuse(s, v, ErrResourceAccountingIncomplete)
	hold.Release()
	for _, tc := range []struct {
		ctx  context.Context
		want error
	}{
		{pastClaimDeadline{t.Context()}, context.DeadlineExceeded},
		{(*receiptDeadline)(nil), ErrTransferConflict},
	} {
		got, err := s.CheckRecordedImport(tc.ctx, v)
		require.ErrorIs(t, err, tc.want)
		require.Zero(t, got)
	}
	for _, at := range []int{1, 2} {
		caller, cancel := context.WithCancel(t.Context())
		expire := &receiptDeadline{Context: caller, remaining: at, cancel: cancel}
		got, err := s.RecordedRetainedImport(expire, f.receipt, 1)
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, got)
	}
	for _, at := range []int{1, 2} {
		caller, cancel := context.WithCancel(t.Context())
		expire := &receiptDeadline{Context: caller, remaining: at, cancel: cancel}
		got, err := s.CheckRecordedImport(expire, v)
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, got)
	}
	require.Equal(t, before, f.b.snapshot(t))
	require.Equal(t, rows, epochRows(t, s, importEpochs))
	f.reopen(t)
	closed, err := s.CheckRecordedImport(t.Context(), v)
	require.EqualError(t, err, "destination ledger unavailable")
	require.Zero(t, closed)
	refuse(f.b.store, v, ErrTransferConflict)
}

func TestReceiptRecordedNeedsBoundCohort(t *testing.T) {
	b := newDestinationFixture(t, testDestinationConfig())
	r := b.liveRequest(t)
	hold, _ := b.liveCommands(t, r)
	waiting, err := b.store.ReserveRunningDestination(hold)
	require.NoError(t, err)
	before, rows := b.snapshot(t), epochRows(t, b.store, importEpochs)
	charge := b.pool.destinations.total
	// Supply the exact cohort the upcoming bind will use. Even a
	// correctly predicted receipt cannot stand in for that write.
	predicted := BoundDestination{
		boundReservation: waiting,
		boundCohort:      destinationStopForTest(r, waiting.Fence()),
	}
	got, err := b.store.RecordedBoundImport(t.Context(), predicted, 1)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, got)
	forged := DestinationReservation{
		issuer: b.store, bookingKey: waiting.liveBookingKey, bookingFence: waiting.Fence(),
	}
	got, err = b.store.RecordedRetainedImport(t.Context(), forged, 1)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, got)
	require.Equal(t, before, b.snapshot(t))
	require.Equal(t, rows, epochRows(t, b.store, importEpochs))
	require.Equal(t, charge, b.pool.destinations.total)
	actual, err := b.store.BindRunningDestination(waiting, b.bind(t, predicted.boundCohort))
	require.NoError(t, err)
	require.Equal(t, predicted, actual)
}

func TestReceiptRecordedRefusedReadReturn(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	s := f.b.store
	v, err := s.RecordedRetainedImport(t.Context(), f.receipt, 1)
	require.NoError(t, err)
	before, rows := f.b.snapshot(t), epochRows(t, s, importEpochs)

	for _, mode := range []string{"foreign-fence", "accounting"} {
		t.Run(mode, func(t *testing.T) {
			entry, want := v, ErrTransferConflict
			if mode == "accounting" {
				defer f.b.pool.HoldUnaccountedFootprint().Release()
				want = ErrResourceAccountingIncomplete
			} else {
				entry.recordedScope.DestinationFence++
			}
			// With a live caller the refusal must still reach the reader.
			got, err := s.CheckRecordedImport(t.Context(), entry)
			require.ErrorIs(t, err, want)
			require.Zero(t, got)

			// Cancel at the first observation after the pool and journal wait.
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			trip := &receiptDeadline{Context: ctx, remaining: 2, cancel: cancel}
			got, err = s.CheckRecordedImport(trip, entry)
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, got)
			require.Zero(t, trip.remaining)
		})
	}
	require.Equal(t, before, f.b.snapshot(t))
	require.Equal(t, rows, epochRows(t, s, importEpochs))
}

func TestReceiptRecordedStoppedCohort(t *testing.T) {
	f, r, bound := newDirtyBoundFixture(t)
	b, scope, stop := f.b, f.scope, bound.boundCohort
	require.NoError(t, b.store.recordPrivateImport(f.inspected(t)))
	b.reopen(t, testDestinationConfig())
	order, _ := b.liveCommands(t, r)
	reserved, err := b.store.ReserveRunningDestination(order)
	require.NoError(t, err)
	fresh, err := b.store.BindRunningDestination(reserved, b.bind(t, stop))
	require.NoError(t, err)
	before, rows := b.snapshot(t), epochRows(t, b.store, importEpochs)
	wrong := fresh
	wrong.boundCohort.RetentionFence++
	for _, bad := range []BoundDestination{{}, bound, wrong} {
		got, err := b.store.RecordedBoundImport(t.Context(), bad, 1)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, got)
	}
	forged := DestinationReservation{issuer: b.store, bookingKey: scope.Source.Intent.Key(), bookingFence: scope.DestinationFence}
	got, err := b.store.RecordedRetainedImport(t.Context(), forged, 1)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, got)
	v, err := b.store.RecordedBoundImport(t.Context(), fresh, 1)
	require.NoError(t, err)
	current, err := b.store.CheckRecordedImport(t.Context(), v)
	require.NoError(t, err)
	require.Equal(t, scope, current)
	require.Equal(t, before, b.snapshot(t))
	require.Equal(t, rows, epochRows(t, b.store, importEpochs))
}

func TestReceiptRecordedOwnerChecksumCoversPhaseAndCohort(t *testing.T) {
	f, _, bound := newDirtyBoundFixture(t)
	b, scope := f.b, f.scope
	key := scope.Source.Intent.Key()
	require.NoError(t, b.store.recordPrivateImport(f.inspected(t)))
	v, err := b.store.RecordedBoundImport(t.Context(), bound, 1)
	require.NoError(t, err)
	got, err := b.store.CheckRecordedImport(t.Context(), v)
	require.NoError(t, err)
	require.Equal(t, scope, got)

	// Rewrite the serialized owner in place with freshly computed SetSHA256
	// and epochJournal.checksum (plus matching pool ledger entry) so the
	// journal stays valid and Healthy() while the owner phase/cohort changes
	// in the same open store.
	rewriteOwner := func(change func(*destinationRecord)) {
		t.Helper()
		var updated heldBooking
		require.NoError(t, b.store.update(func(tx *bolt.Tx) error {
			rec, _, err := readDestination(tx, key)
			if err != nil {
				return err
			}
			change(rec)
			e := rec.importCheckpoint
			src, err := rec.importSource(rec.Booking.ImportSet.SourceFence, rec.Booking.ImportSet.RowSHA256)
			if err != nil {
				return err
			}
			setDigest, err := transferSet(migration.Transfer{
				Source: src, DestinationFence: rec.Fence, LayoutSHA256: rec.Booking.ImportSet.LayoutSHA256,
				Volume: e.Volume, Epoch: e.Epoch,
			})
			if err != nil {
				return err
			}
			e.SetSHA256 = setDigest
			rec.Phase = e.importMarker()
			raw, err := json.Marshal(rec)
			if err != nil {
				return err
			}
			sum, err := importEpochs.checksum(raw, e)
			if err != nil {
				return err
			}
			e.Checksum = sum
			epRaw, err := json.Marshal(e)
			if err != nil {
				return err
			}
			if err := tx.Bucket(migrationDestinationsBucket).Put([]byte(key), raw); err != nil {
				return err
			}
			if err := tx.Bucket([]byte(importEpochs)).Put([]byte(key), epRaw); err != nil {
				return err
			}
			_, held, err := readDestination(tx, key)
			if err != nil {
				return err
			}
			updated = held
			return nil
		}))
		b.pool.mu.Lock()
		b.pool.destinations.held[key] = updated
		b.pool.mu.Unlock()
	}

	// Rewriting the stopped cohort with a valid recomputed epoch checksum
	// changes both OriginSHA256 and recordedChecksum, so CheckRecordedImport
	// refuses the old handle while the journal remains healthy.
	otherCloseID := "11111111-1111-4111-8111-111111111111"
	if bound.boundCohort.CloseIntentID == otherCloseID {
		otherCloseID = "22222222-2222-4222-8222-222222222222"
	}
	rewriteOwner(func(rec *destinationRecord) {
		rec.Booking.Stopped.CloseIntentID = otherCloseID
	})
	require.NoError(t, b.store.Healthy())
	got, err = b.store.CheckRecordedImport(t.Context(), v)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, got)

	updatedBound := bound
	updatedBound.boundCohort.CloseIntentID = otherCloseID
	again, err := b.store.RecordedBoundImport(t.Context(), updatedBound, 1)
	require.NoError(t, err)
	require.NotEqual(t, v.recordedScope.Source.OriginSHA256, again.recordedScope.Source.OriginSHA256)
	require.Equal(t, v.recordedDurable, again.recordedDurable)
	require.Equal(t, v.recordedMember, again.recordedMember)
	require.NotEqual(t, v.recordedChecksum, again.recordedChecksum)
	got, err = b.store.CheckRecordedImport(t.Context(), again)
	require.NoError(t, err)
	require.Equal(t, again.recordedScope, got)

	// Rewriting the booking origin/phase (destinationBound -> destinationHeld)
	// with a valid recomputed epoch checksum also changes recordedChecksum.
	priorRow := strings.Repeat("a", 64)
	if bound.boundCohort.RowSHA256 == priorRow {
		priorRow = strings.Repeat("d", 64)
	}
	retainedSource := migration.RetainedSource{
		Intent:     scope.Source.Intent,
		Generation: bound.boundCohort.Generation - 1,
		RowSHA256:  priorRow,
	}
	rewriteOwner(func(rec *destinationRecord) {
		rec.Phase = destinationHeld
		rec.Running = nil
		rec.Source = &retainedSource
		rec.Booking.Stopped = nil
	})
	require.NoError(t, b.store.Healthy())
	got, err = b.store.CheckRecordedImport(t.Context(), again)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, got)

	retainedReceipt := DestinationReservation{
		issuer: b.store, bookingKey: key, bookingFence: scope.DestinationFence,
	}
	wrongOrigin, err := b.store.RecordedBoundImport(t.Context(), updatedBound, 1)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, wrongOrigin)
	held, err := b.store.RecordedRetainedImport(t.Context(), retainedReceipt, 1)
	require.NoError(t, err)
	require.NotEqual(t, again.recordedScope.Source.OriginSHA256, held.recordedScope.Source.OriginSHA256)
	require.Equal(t, again.recordedDurable, held.recordedDurable)
	require.Equal(t, again.recordedMember, held.recordedMember)
	require.NotEqual(t, again.recordedChecksum, held.recordedChecksum)
	got, err = b.store.CheckRecordedImport(t.Context(), held)
	require.NoError(t, err)
	require.Equal(t, held.recordedScope, got)

	// Mutating the serialized owner on disk without updating the epoch checksum
	// is rejected as a corrupt checkpoint before confirmation succeeds.
	require.NoError(t, b.store.update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(migrationDestinationsBucket)
		var rec destinationRecord
		if err := json.Unmarshal(bucket.Get([]byte(key)), &rec); err != nil {
			return err
		}
		rec.Source.Generation++
		raw, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		return bucket.Put([]byte(key), raw)
	}))
	got, err = b.store.CheckRecordedImport(t.Context(), held)
	require.ErrorIs(t, err, errInvalidCheckpoint)
	require.Zero(t, got)
}

func TestReceiptRecordedStageRequiresExactLocalFacts(t *testing.T) {
	f := newReceivedFixture(t)
	f.dirty(t)
	f.submit(t)
	s := f.b.store
	v, err := s.RecordedRetainedImport(t.Context(), f.receipt, 1)
	require.NoError(t, err)
	m := f.inspected(t).inspectedDrain.drainedReceipt.receiptMember
	facts := RecordedStageFacts{Durable: 2, ProjectID: m.ProjectID, RootInode: m.RootInode, MarkerInode: m.MarkerInode}
	before, rows := f.b.snapshot(t), epochRows(t, s, importEpochs)
	require.NoError(t, s.CheckRecordedStage(t.Context(), v, facts))
	for _, change := range []func(*RecordedStageFacts){
		func(g *RecordedStageFacts) { g.Durable++ },
		func(g *RecordedStageFacts) { g.ProjectID++ },
		func(g *RecordedStageFacts) { g.RootInode++ },
		func(g *RecordedStageFacts) { g.MarkerInode++ },
		func(g *RecordedStageFacts) { g.RootInode, g.MarkerInode = g.MarkerInode, g.RootInode },
		func(g *RecordedStageFacts) { *g = RecordedStageFacts{} },
	} {
		got := facts
		change(&got)
		require.ErrorIs(t, s.CheckRecordedStage(t.Context(), v, got), ErrTransferConflict)
	}
	require.ErrorIs(t, newReceivedFixture(t).b.store.CheckRecordedStage(t.Context(), v, facts), ErrTransferConflict)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, s.CheckRecordedStage(ctx, v, facts), context.Canceled)
	require.Equal(t, before, f.b.snapshot(t))
	require.Equal(t, rows, epochRows(t, s, importEpochs))
	f.scope.Epoch++
	require.NoError(t, s.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
	require.ErrorIs(t, s.CheckRecordedStage(t.Context(), v, facts), ErrTransferConflict)
	f.denyRefund(t)
}
