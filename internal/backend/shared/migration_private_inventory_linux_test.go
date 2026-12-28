package shared

import (
	"context"
	"errors"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared/substratemutation"
	"github.com/manifest-network/fred/internal/fsidentity"
)

func (f *receivedFixture) privateInventoryForTest(t *testing.T) PrivateInventory {
	t.Helper()
	v, err := f.b.store.privateInventory(t.Context(), f.lookupReader(t, 1).Observation())
	require.NoError(t, err)
	return v
}

func TestPrivateReservationsRequireExactRoots(t *testing.T) {
	f := recordedPair(t)
	j := f.sealSettlement(t)
	v := f.privateInventoryForTest(t)
	roots := privateRootsForTest(t, v)
	forbid := func() error { t.Fatal("invalid reservation reached storage"); return nil }
	refuse := func(j *CloseSettlement, v PrivateInventory, ids []fsidentity.Identity) {
		t.Helper()
		check, err := j.CheckPrivateReservations(t.Context(), v, ids, forbid)
		require.ErrorIs(t, err, ErrTransferConflict)
		require.Zero(t, check)
	}
	refuse(nil, v, roots)
	refuse(&CloseSettlement{}, v, roots)
	refuse(recordedPair(t).sealSettlement(t), v, roots)
	refuse(j, PrivateInventory{}, roots)
	refuse(j, v, nil)
	refuse(j, v, roots[:1])
	refuse(j, v, []fsidentity.Identity{roots[1], roots[0]})
	refuse(j, v, []fsidentity.Identity{roots[0], roots[0]})
	for _, change := range []func(*fsidentity.Identity){
		func(id *fsidentity.Identity) { id.Inode++ },
		func(id *fsidentity.Identity) { id.Device++ },
		func(id *fsidentity.Identity) { id.Inode = 0 },
		func(id *fsidentity.Identity) { id.Device = 0 },
	} {
		bad := slices.Clone(roots)
		change(&bad[1])
		refuse(j, v, bad)
	}
	for _, change := range []func(*RecordedImport){
		func(m *RecordedImport) { m.recordedStore = nil },
		func(m *RecordedImport) { m.recordedScope.Volume = 1 },
		func(m *RecordedImport) { m.recordedDurable++ },
		func(m *RecordedImport) { m.recordedChecksum = "" },
		func(m *RecordedImport) { m.recordedMember.RootInode = roots[0].Inode },
		func(m *RecordedImport) { m.recordedMember.MarkerInode = 0 },
		func(m *RecordedImport) { m.recordedMember.MarkerInode = m.recordedMember.RootInode },
		func(m *RecordedImport) { m.recordedMember.MarkerInode = roots[0].Inode },
		func(m *RecordedImport) {
			m.recordedMember.MarkerInode = v.inventoryPrefix.inventoryMembers[0].recordedMember.MarkerInode
		},
		func(m *RecordedImport) {
			m.recordedMember.RootInode = v.inventoryPrefix.inventoryMembers[0].recordedMember.MarkerInode
		},
	} {
		bad := f.privateInventoryForTest(t)
		change(&bad.inventoryPrefix.inventoryMembers[1])
		refuse(j, bad, privateRootsForTest(t, bad))
	}
	incorrect := v
	incorrect.inventoryCheckpoint = ""
	refuse(j, incorrect, roots)
	check, err := j.CheckPrivateReservations(t.Context(), v, roots, nil)
	require.ErrorIs(t, err, ErrTransferConflict)
	require.Zero(t, check)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check, err = j.CheckPrivateReservations(ctx, v, roots, forbid)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, check)
	failure := errors.New("inspection refused")
	check, err = j.CheckPrivateReservations(t.Context(), v, roots, func() error { return failure })
	require.ErrorIs(t, err, failure)
	require.Zero(t, check)
}

func TestPrivateReservationsRecheckAfterInspection(t *testing.T) {
	for _, name := range []string{"canceled", "reader-held", "reader-retired", "changed-owner"} {
		t.Run(name, func(t *testing.T) {
			f := recordedPair(t)
			j := f.sealSettlement(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			v := f.privateInventoryForTest(t)
			want := ErrTransferConflict
			calls := 0
			check, err := j.CheckPrivateReservations(ctx, v, privateRootsForTest(t, v), func() error {
				calls++
				switch name {
				case "canceled":
					cancel()
					want = context.Canceled
				case "reader-held":
					require.NoError(t, f.edit(changeReaderForTest))
					want = ErrTransferBusy
				case "reader-retired":
					require.NoError(t, f.edit(changeReaderForTest))
					require.NoError(t, f.edit(changeReaderForTest))
				case "changed-owner":
					f.scope.Epoch++
					require.NoError(t, f.b.store.RetireRetainedImport(f.receipt, f.b.retire(t, f.scope)))
				}
				return nil
			})
			require.Equal(t, 1, calls)
			require.ErrorIs(t, err, want)
			require.Zero(t, check)
		})
	}
}

// Inject a real, unsettled daemon launch into the callback store before
// or during the storage check. A different directory on the same device
// must stay usable for paid work.
func TestPrivateReservationsCheckLaunchJournal(t *testing.T) {
	for _, name := range []string{"earlier", "during", "unrelated"} {
		t.Run(name, func(t *testing.T) {
			f := recordedPair(t)
			j := f.sealSettlement(t)
			v := f.privateInventoryForTest(t)
			roots := privateRootsForTest(t, v)
			h := newVolumeDebtHarness(t, f.b.stores)
			blocked := roots[1]
			if name == "unrelated" {
				blocked.Inode += 1234
			}
			var lease string
			launch := func() {
				h.execute(t, "private", func(_ context.Context, _ substratemutation.Runner, subject OperationPhysicalSubject) error {
					origin := VolumeLaunchForOperation(subject)
					lease = origin.operation.LeaseUUID()
					_, err := h.journal.Begin(origin, []fsidentity.Identity{blocked})
					require.NoError(t, err)
					return errors.New("launch reply lost")
				})
				require.NotEmpty(t, lease)
			}
			if name != "during" {
				launch()
			}
			calls := 0
			check, err := j.CheckPrivateReservations(t.Context(), v, roots, func() error {
				calls++
				if name == "during" {
					launch()
					// The postcheck must use the value snapshot from admission.
					roots[1].Inode++
				}
				return nil
			})
			if name == "unrelated" {
				require.NoError(t, err)
				require.NotZero(t, check)
				local := f.scope.Source.Intent.Destination
				// A source also protects the lease name even after inode replacement.
				require.ErrorIs(t, j.checkReservedRoots(t.Context(), local, map[fsidentity.Identity]struct{}{roots[0]: {}}, lease), ErrTransferBusy)
			} else {
				require.ErrorIs(t, err, ErrTransferBusy)
				require.Zero(t, check)
			}
			if name == "earlier" {
				require.Zero(t, calls)
			} else {
				require.Equal(t, 1, calls)
			}
		})
	}
}

type substituteReservation struct {
	*testSealStorage
	mode     string
	previous PrivateReservationCheck
}

func (p *substituteReservation) ReservePrivateSet(ctx context.Context, v PrivateInventory) (PrivateReservationCheck, error) {
	switch p.mode {
	case "empty-reserve":
		return PrivateReservationCheck{}, nil
	case "old-attempt":
		return p.previous, nil
	}
	result, err := p.testSealStorage.ReservePrivateSet(ctx, v)
	p.previous = result
	return result, err
}

func (p *substituteReservation) CheckPrivateSet(ctx context.Context, v PrivateInventory) (PrivateReservationCheck, error) {
	switch p.mode {
	case "empty-final":
		return PrivateReservationCheck{}, nil
	case "first-checkpoint":
		return p.previous, nil
	case "other-device":
		ids := privateRootsForTest(p.t, v)
		for i := range ids {
			ids[i].Device++
		}
		return p.f.sealSettlement(p.t).CheckPrivateReservations(ctx, v, ids, func() error { return nil })
	}
	return p.testSealStorage.CheckPrivateSet(ctx, v)
}

func TestPrivateSealMustMatchBothReservations(t *testing.T) {
	for _, name := range []string{"empty-reserve", "old-attempt", "empty-final", "first-checkpoint", "other-device"} {
		t.Run(name, func(t *testing.T) {
			f := recordedPair(t)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			cost := f.b.pool.destinations.total
			p := &substituteReservation{testSealStorage: &testSealStorage{f: f, t: t}, mode: name}
			if name == "old-attempt" {
				// Same journal bytes, different attempt.
				v := f.privateInventoryForTest(t)
				prior, err := f.sealSettlement(t).CheckPrivateReservations(ctx, v, privateRootsForTest(t, v), func() error { return nil })
				require.NoError(t, err)
				p.previous = prior
			}
			got, err := f.b.store.SealRecordedSet(ctx, f.lookupReader(t, 1), p)
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, got)
			if name == "empty-reserve" || name == "old-attempt" {
				require.Zero(t, p.compared)
			} else {
				require.Equal(t, 2, p.compared)
			}
			_, err = f.b.store.RetainedImportSeal(ctx, f.receipt)
			require.ErrorIs(t, err, ErrImportNotSealed)
			require.Equal(t, cost, f.b.pool.destinations.total)
			f.denyRefund(t)
		})
	}
}

func TestPrivateSealRevisionBudgetBeforeStorage(t *testing.T) {
	for _, spare := range []uint64{3, 5} {
		f := recordedPair(t)
		f.rewriteReaderForTest(t, func(r *destinationRecord) { r.Received.ReaderRevision = math.MaxUint64 - spare })
		f.reopen(t)
		p := &testSealStorage{f: f, t: t}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		got, err := f.b.store.SealRecordedSet(ctx, f.lookupReader(t, 1), p)
		cancel()
		if spare == 3 {
			require.ErrorIs(t, err, ErrTransferConflict)
			require.Zero(t, got)
			require.Zero(t, p.checked)
			require.Zero(t, p.compared)
		} else {
			require.NoError(t, err)
			require.NotZero(t, got)
			require.Equal(t, 2, p.checked)
			require.Equal(t, 2, p.compared)
		}
	}
}
