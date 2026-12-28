package shared

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/internal/worker"
	"github.com/manifest-network/fred/internal/backend/shared/transfertest"
	"github.com/manifest-network/fred/internal/fsidentity"
)

// Exercise the journal protocol independently of the real isolated reader.
// Change the same durable revision twice for every successful comparison.
type testSealStorage struct {
	t                 *testing.T
	f                 *receivedFixture
	checked, compared int
	interfere         func() error
}

func (p *testSealStorage) ReservePrivateSet(ctx context.Context, inventory PrivateInventory) (PrivateReservationCheck, error) {
	p.t.Helper()
	members := inventory.inventoryPrefix.inventoryMembers
	require.NotEmpty(p.t, members)
	require.Equal(p.t, members[0].recordedChecksum, inventory.inventoryCheckpoint)
	require.Equal(p.t, len(members), inventory.PrivateCount())
	for _, ordinal := range []int{0, -1, len(members) + 1} {
		scope, facts, err := inventory.PrivateMember(ordinal)
		require.ErrorIs(p.t, err, ErrTransferConflict)
		require.Zero(p.t, scope)
		require.Zero(p.t, facts)
	}
	for i, member := range members {
		scope, err := p.f.b.store.CheckRecordedImport(ctx, member)
		require.NoError(p.t, err)
		observed, facts, err := inventory.PrivateMember(i + 1)
		require.NoError(p.t, err)
		require.Equal(p.t, scope, observed)
		require.NoError(p.t, p.f.b.store.CheckRecordedStage(ctx, member, facts))
		require.Equal(p.t, i+1, scope.Volume)
		require.Equal(p.t, len(members), member.recordedDurable)
	}
	return p.inspect(ctx, inventory)
}

func (p *testSealStorage) CheckPrivateSet(ctx context.Context, inventory PrivateInventory) (PrivateReservationCheck, error) {
	p.t.Helper()
	require.Equal(p.t, p.compared, inventory.PrivateCount())
	require.NotEqual(p.t, inventory.inventoryPrefix.inventoryMembers[0].recordedChecksum, inventory.inventoryCheckpoint)
	owner, _ := p.f.readerState(p.t)
	require.Equal(p.t, owner.importCheckpoint.Checksum, inventory.inventoryCheckpoint)
	check, err := p.inspect(ctx, inventory)
	if err == nil && p.interfere != nil {
		if err := p.interfere(); err != nil {
			return PrivateReservationCheck{}, err
		}
	}
	return check, err
}

func (p *testSealStorage) inspect(ctx context.Context, inventory PrivateInventory) (PrivateReservationCheck, error) {
	p.t.Helper()
	p.checked++
	return p.f.sealSettlement(p.t).CheckPrivateReservations(ctx, inventory, privateRootsForTest(p.t, inventory), func() error { return nil })
}

func (f *receivedFixture) sealSettlement(t *testing.T) *CloseSettlement {
	t.Helper()
	stores := f.b.stores
	stores.retentions = f.b.store
	return newCloseSettlementForTest(t, stores)
}

func privateRootsForTest(t *testing.T, inventory PrivateInventory) []fsidentity.Identity {
	t.Helper()
	roots := make([]fsidentity.Identity, inventory.PrivateCount())
	for i := range roots {
		_, member, err := inventory.PrivateMember(i + 1)
		require.NoError(t, err)
		roots[i] = fsidentity.Identity{Device: 8, Inode: member.RootInode}
	}
	return roots
}

func (p *testSealStorage) ComparePrivateMember(_ context.Context, member RecordedReader) (RecordedComparison, error) {
	p.t.Helper()
	p.compared++
	require.Equal(p.t, p.compared, member.Observation().recordedScope.Volume)
	return p.f.answerReader(p.t, member), nil
}

func TestPrivateSealRetainedRestart(t *testing.T) {
	for _, later := range []bool{false, true} {
		name := "received"
		if later {
			name = "retired"
		}
		t.Run(name, func(t *testing.T) {
			f := recordedPair(t)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			if later {
				f.scope.Epoch++
				require.NoError(t, f.b.store.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
			}
			store := f.b.store
			start := f.lookupReader(t, 1)
			p := &testSealStorage{t: t, f: f}
			cost, budget := f.b.pool.destinations.total, f.b.pool.destinations.budget
			request, quote, err := store.ReservedDestination(f.receipt)
			require.NoError(t, err)
			before, seq := f.readerState(t)
			_, err = store.RetainedImportSeal(ctx, f.receipt)
			require.ErrorIs(t, err, ErrImportNotSealed)
			seal, err := store.SealRecordedSet(ctx, start, p)
			require.NoError(t, err)
			require.Equal(t, 2, p.compared)
			require.Equal(t, 2, p.checked)
			after, now := f.readerState(t)
			require.Equal(t, seq, now)
			require.Equal(t, destinationSealed, after.Phase)
			require.Zero(t, after.sealing)
			require.Equal(t, before.Received.Members, after.Received.Members)
			require.Equal(t, before.Received.ReaderRevision+4, after.Received.ReaderRevision)
			require.Equal(t, before.importCheckpoint.Phase, after.importCheckpoint.Phase)
			require.Equal(t, before.importCheckpoint.Epoch, after.importCheckpoint.Epoch)
			require.Equal(t, cost, f.b.pool.destinations.total)
			require.Equal(t, budget, f.b.pool.destinations.budget)
			require.Equal(t, store, seal.sealStore)
			require.Equal(t, after.importCheckpoint.Checksum, seal.sealCheckpoint)
			require.NotEqual(t, before.importCheckpoint.Checksum, seal.sealCheckpoint)
			require.Equal(t, f.scope.Source.Intent.Key(), seal.sealKey)
			require.Equal(t, f.receipt.Fence(), seal.sealFence)
			read, err := store.RetainedImportSeal(ctx, f.receipt)
			require.NoError(t, err)
			require.Equal(t, seal, read)
			other := BoundDestination{boundReservation: RunningDestinationReservation{issuer: store, liveBookingKey: seal.sealKey, liveBookingFence: seal.sealFence}}
			_, err = store.BoundImportSeal(ctx, other)
			require.ErrorIs(t, err, ErrTransferConflict)
			f.expectRefusal(t, func() error {
				again, err := store.SealRecordedSet(ctx, start, p)
				require.Zero(t, again)
				require.Equal(t, 2, p.checked)
				require.Equal(t, 2, p.compared)
				return err
			})
			old := f.receipt
			f.reopen(t)
			store = f.b.store
			_, err = store.RetainedImportSeal(ctx, old)
			require.ErrorIs(t, err, ErrTransferConflict)
			current, err := store.RetainedImportSeal(ctx, f.receipt)
			require.NoError(t, err)
			require.NotSame(t, seal.sealStore, current.sealStore)
			replay, priced, err := store.ReservedDestination(f.receipt)
			require.NoError(t, err)
			require.Equal(t, request, replay)
			require.Equal(t, quote, priced)
			require.Equal(t, seal.sealCheckpoint, current.sealCheckpoint)
			f.denyRefund(t)
			_, err = store.RecordedRetainedImport(ctx, f.receipt, 1)
			require.ErrorIs(t, err, ErrTransferConflict)
			f.scope.Epoch++
			f.scope.Volume = 1
			f.expectRefusal(t, func() error { return f.admit(t, f.scope) })
			f.expectRefusal(t, func() error { return store.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)) })
			f.expectRefusal(t, func() error { return f.edit(func(r *destinationRecord) { r.Phase = destinationHeld }) })
			f.expectRefusal(t, func() error { return f.edit(changeReaderForTest) })
			require.Equal(t, cost, f.b.pool.destinations.total)
			require.NoError(t, store.Healthy())
		})
	}
}

func TestPrivateSealBoundRestart(t *testing.T) {
	t.Run("received", func(t *testing.T) { checkBoundSealRestart(t, false) })
	t.Run("retired", func(t *testing.T) { checkBoundSealRestart(t, true) })
}

func checkBoundSealRestart(t *testing.T, retired bool) {
	t.Helper()
	f, request, bound := newDirtyBoundFixture(t)
	require.NoError(t, f.edit(func(r *destinationRecord) { f.appendReceived(r); r.Received.Durable = 1 }))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	s := f.b.store
	if retired {
		f.scope.Epoch++
		require.NoError(t, s.RetireBoundImport(bound, f.b.retire(t, f.scope)))
	}
	original, quote, err := s.ReservedRunningDestination(bound.boundReservation)
	require.NoError(t, err)
	require.Equal(t, request, original)
	item, err := s.RecordedBoundImport(ctx, bound, 1)
	require.NoError(t, err)
	p := &testSealStorage{t: t, f: f}
	cost := f.b.pool.destinations.total
	seal, err := s.SealRecordedSet(ctx, item.ReaderOn(worker.Domain{}, worker.Device{}), p)
	require.NoError(t, err)
	require.Equal(t, 1, p.compared)
	// A live-origin record must not be read as a retained booking.
	_, _, err = s.ReservedDestination(DestinationReservation{issuer: s, bookingKey: seal.sealKey, bookingFence: seal.sealFence})
	require.Error(t, err)
	_, err = s.RetainedImportSeal(ctx, DestinationReservation{issuer: s, bookingKey: seal.sealKey, bookingFence: seal.sealFence})
	require.ErrorIs(t, err, ErrTransferConflict)
	recovered, err := s.BoundImportSeal(ctx, bound)
	require.NoError(t, err)
	require.Equal(t, seal, recovered)
	wrong := bound
	wrong.boundCohort.Generation++
	_, err = s.BoundImportSeal(ctx, wrong)
	require.ErrorIs(t, err, ErrTransferConflict)
	f.b.reopen(t, testDestinationConfig())
	reserve, abort := f.b.liveCommands(t, request)
	s = f.b.store
	waiting, err := s.ReserveRunningDestination(reserve)
	require.NoError(t, err)
	current, err := s.BindRunningDestination(waiting, f.b.bind(t, bound.boundCohort))
	require.NoError(t, err)
	stop, err := s.DestinationBinding(current)
	require.NoError(t, err)
	require.Equal(t, bound.boundCohort, stop)
	read, err := s.BoundImportSeal(ctx, current)
	require.NoError(t, err)
	require.Equal(t, seal.sealCheckpoint, read.sealCheckpoint)
	_, err = s.BoundImportSeal(ctx, bound)
	require.ErrorIs(t, err, ErrTransferConflict)
	_, err = s.RecordedBoundImport(ctx, current, 1)
	require.ErrorIs(t, err, ErrTransferConflict)
	replay, pricing, err := s.ReservedRunningDestination(waiting)
	require.NoError(t, err)
	require.Equal(t, original, replay)
	require.Equal(t, quote, pricing)
	f.scope.Epoch++
	f.expectRefusal(t, func() error {
		err := s.RetireBoundImport(current, f.b.retire(t, f.scope))
		require.ErrorIs(t, err, ErrTransferConflict)
		return err
	})
	peers := transfertest.Link(t, f.scope.Source.Intent, f.a.stores.retentions.migrationAuthority, s.migrationAuthority)
	_, in := peers.Connect(t, t.Context(), f.a.export(t, f.scope), f.b.receive(t, f.scope))
	f.expectRefusal(t, func() error {
		_, err := s.AdmitBoundImport(current, in)
		require.ErrorIs(t, err, ErrTransferConflict)
		return err
	})
	f.expectRefusal(t, func() error { return s.AbortRunningDestination(abort) })
	require.Equal(t, cost, f.b.pool.destinations.total)
	require.NoError(t, s.Healthy())
}

func TestPrivateSealRejectsInconsistentReopen(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*destinationRecord)
	}{
		{"short-pass", func(r *destinationRecord) { r.Received.ReaderRevision -= 2 }},
		{"partial", func(r *destinationRecord) { r.Received.Members = r.Received.Members[:1] }},
		{"active-reader", changeReaderForTest},
		{"origin-missing", func(r *destinationRecord) { r.Source = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := recordedPair(t)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			_, err := f.b.store.SealRecordedSet(ctx, f.lookupReader(t, 1), &testSealStorage{t: t, f: f})
			require.NoError(t, err)
			err = f.invalidReaderRestart(t, func(r *destinationRecord) {
				require.Equal(t, destinationSealed, r.Phase)
				tc.change(r)
			})
			if tc.name == "origin-missing" {
				require.ErrorContains(t, err, "expected one migration destination origin")
			} else {
				require.ErrorIs(t, err, errInvalidCheckpoint)
			}
		})
	}
}

func TestPrivateSealRejectsLostBinding(t *testing.T) {
	f, _, bound := newDirtyBoundFixture(t)
	require.NoError(t, f.edit(func(r *destinationRecord) { f.appendReceived(r); r.Received.Durable = 1 }))
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	item, err := f.b.store.RecordedBoundImport(ctx, bound, 1)
	require.NoError(t, err)
	_, err = f.b.store.SealRecordedSet(ctx, item.ReaderOn(worker.Domain{}, worker.Device{}), &testSealStorage{t: t, f: f})
	require.NoError(t, err)
	err = f.invalidReaderRestart(t, func(r *destinationRecord) { r.Booking.Stopped = nil })
	require.ErrorContains(t, err, "destination has no stopped binding")
}

func TestPrivateSealRefusesChangedOwner(t *testing.T) {
	for _, name := range []string{"lost-storage", "cancel", "retired", "active", "retired-reader", "wrong-store", "partial", "unbounded", "typed-nil"} {
		t.Run(name, func(t *testing.T) {
			f := recordedPair(t)
			if name == "partial" {
				f = newReceivedFixture(t)
				f.dirty(t)
				f.submit(t)
			}
			s := f.b.store
			start := f.lookupReader(t, 1)
			cost := f.b.pool.destinations.total
			p := &testSealStorage{t: t, f: f}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			p.interfere = func() error {
				switch name {
				case "lost-storage":
					return errors.New("lost private volume exclusion")
				case "cancel":
					cancel()
				case "retired":
					f.scope.Epoch++
					require.NoError(t, s.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
				case "active":
					require.NoError(t, f.edit(changeReaderForTest))
				case "retired-reader":
					require.NoError(t, f.edit(changeReaderForTest))
					require.NoError(t, f.edit(changeReaderForTest))
				default:
					t.Fatal("unexpected final storage check")
				}
				return nil
			}
			var storage PrivateSetStorage = p
			switch name {
			case "wrong-store":
				start.readerObservation.recordedStore = nil
			case "unbounded":
				ctx = t.Context()
			case "typed-nil":
				storage = (*testSealStorage)(nil)
			}
			seal, err := s.SealRecordedSet(ctx, start, storage)
			require.Error(t, err)
			require.Zero(t, seal)
			if name == "partial" || name == "typed-nil" || name == "unbounded" || name == "wrong-store" {
				require.Zero(t, p.compared)
			} else {
				require.Equal(t, 2, p.compared)
				require.Equal(t, 2, p.checked)
			}
			_, err = s.RetainedImportSeal(t.Context(), f.receipt)
			require.ErrorIs(t, err, ErrImportNotSealed)
			require.Equal(t, cost, f.b.pool.destinations.total)
			f.denyRefund(t)
		})
	}
}

func TestPrivateSealTransactionBoundary(t *testing.T) {
	// Arm cancellation at the final storage callback. A cancellation
	// after admission may hide a durable success from the original caller.
	for _, at := range []int{1, 2, 3, 4} {
		f := recordedPair(t)
		cost := f.b.pool.destinations.total
		original, cancel := context.WithTimeout(t.Context(), time.Minute)
		ctx := &receiptDeadline{Context: original, cancel: cancel}
		start := f.lookupReader(t, 1)
		p := &testSealStorage{t: t, f: f, interfere: func() error { ctx.remaining = at; return nil }}
		value, err := f.b.store.SealRecordedSet(ctx, start, p)
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, value)
		require.Equal(t, at != 1, errors.Is(err, ErrImportSealUnknown))
		f.reopen(t)
		observed, err := f.b.store.RetainedImportSeal(t.Context(), f.receipt)
		if at == 1 {
			require.ErrorIs(t, err, ErrImportNotSealed)
			require.Zero(t, observed)
		} else {
			require.NoError(t, err)
			require.NotZero(t, observed)
		}
		require.Equal(t, cost, f.b.pool.destinations.total)
		f.denyRefund(t)
	}
}

func TestPrivateSealWriteBoundary(t *testing.T) {
	f := recordedPair(t)
	// Force the first reader claim and retirement for both members, so
	// each refusal below must check more than an untouched prefix.
	for range 4 {
		require.NoError(t, f.edit(changeReaderForTest))
	}
	for _, name := range []string{"no-pass", "stale-row", "old-revision", "wrapped", "member", "changed-worker", "wrong-phase", "unexpected-pass"} {
		t.Run(name, func(t *testing.T) {
			f.expectRefusal(t, func() error {
				return f.edit(func(r *destinationRecord) {
					r.Phase = destinationSealed
					r.sealing = sealTransition{priorCheckpoint: r.importCheckpoint.Checksum}
					switch name {
					case "no-pass":
						r.sealing = sealTransition{}
					case "stale-row":
						r.sealing.priorCheckpoint = strings.Repeat("9", 64)
					case "old-revision":
						r.sealing.startRevision = 2
					case "wrapped":
						r.sealing.startRevision = ^uint64(0) - 3
					case "member":
						r.Received.Members[0].RootInode++
					case "changed-worker":
						r.importCheckpoint.Epoch++
					case "wrong-phase":
						r.Phase = destinationCanceled
					case "unexpected-pass":
						r.Phase = destinationHeld
					}
				})
			})
			require.NoError(t, f.b.store.Healthy())
		})
	}
}
