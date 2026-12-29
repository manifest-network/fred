package operation

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func pairAuthority(t *testing.T) SettlementAuthority {
	t.Helper()
	a, err := newTestRegistry().BindSettlementAuthority()
	require.NoError(t, err)
	return a
}

func acquirePair(t *testing.T, a SettlementAuthority, source, target string) LeasePair {
	t.Helper()
	pair, outcome := a.TryClaimLeasePairNow(source, target)
	require.Equal(t, LeasePairAcquired, outcome)
	return pair
}

func pairRequest(t *testing.T, target string) RestoreInitiation {
	t.Helper()
	spec := testTrackSpec(target)
	request, err := NewRestoreInitiation(spec.LeaseUUID, spec.Tenant, spec.Items)
	require.NoError(t, err)
	return request
}

func TestLeasePairRefusalIsAtomic(t *testing.T) {
	a := pairAuthority(t)
	for _, tc := range []struct {
		name           string
		authority      SettlementAuthority
		source, target string
	}{
		{"no authority", SettlementAuthority{}, "a", "b"},
		{"missing source", a, "", "b"},
		{"missing target", a, "a", ""},
		{"same lease", a, "a", "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pair, outcome := tc.authority.TryClaimLeasePairNow(tc.source, tc.target)
			require.Equal(t, LeasePairInvalid, outcome)
			require.Zero(t, pair)
			require.False(t, a.ReleaseLeasePair(pair))
		})
	}
	require.Zero(t, a.registry.pendingWorkCount())
	require.Equal(t, TrackInvalid, a.TryInitiateRestoreClaimed(LeasePair{}, pairRequest(t, "b")).Outcome())
	busy := a.TryClaimLeaseNow("b")
	require.True(t, busy.Acquired())
	boundary := a.CaptureReconciliationBoundary()
	for _, reverse := range []bool{false, true} {
		source, target, want := "a", "b", LeasePairTargetBusy
		if reverse {
			source, target, want = "b", "a", LeasePairSourceBusy
		}
		pair, outcome := a.TryClaimLeasePairNow(source, target)
		require.Equal(t, want, outcome)
		require.Zero(t, pair)
		require.Equal(t, 1, a.registry.pendingWorkCount())
	}
	// A failed attempt never borrowed the first lease, even transiently.
	free := a.TryClaimReconciliationLease("a", boundary)
	require.True(t, free.Acquired())
	_, outcome := a.TryClaimLeasePairNow("a", "b")
	require.Equal(t, LeasePairSourceBusy, outcome)
	_, outcome = a.TryClaimLeasePairNow("b", "a")
	require.Equal(t, LeasePairTargetBusy, outcome)
	require.True(t, a.ReleaseLease(free.Claim()))
	require.True(t, a.ReleaseLease(busy.Claim()))

	tracked := requireStarted(t, a.registry, testTrackSpec("b"))
	boundary = a.CaptureReconciliationBoundary()
	for _, freeID := range []string{"a", "c"} {
		pair, status := a.TryClaimLeasePairNow(freeID, "b")
		require.Zero(t, pair)
		require.Equal(t, LeasePairTargetBusy, status)
		pair, status = a.TryClaimLeasePairNow("b", freeID)
		require.Zero(t, pair)
		require.Equal(t, LeasePairSourceBusy, status)
		idle := a.TryClaimReconciliationLease(freeID, boundary)
		require.True(t, idle.Acquired())
		require.True(t, a.ReleaseLease(idle.Claim()))
	}
	requireSettled(t, a.registry, tracked)
}

func TestLeasePairFencesBothInventoriesAndStaleRelease(t *testing.T) {
	a := pairAuthority(t)
	foreign := pairAuthority(t)
	before := a.CaptureReconciliationBoundary()
	p := acquirePair(t, a, "b", "a")
	for _, id := range []string{"a", "b"} {
		require.Equal(t, LeaseClaimBusy, a.TryClaimLeaseNow(id).Outcome())
		require.Equal(t, LeaseClaimSnapshotStale, a.TryClaimReconciliationLease(id, before).Outcome())
	}
	// Replacing the boundary earlier would make every lease stale.
	free := a.TryClaimReconciliationLease("c", before)
	require.True(t, free.Acquired())
	require.True(t, a.ReleaseLease(free.Claim()))
	during := a.CaptureReconciliationBoundary()
	require.True(t, during.WasInFlight("a"))
	require.True(t, during.WasInFlight("b"))
	other := acquirePair(t, a, "c", "d")
	require.True(t, a.ReleaseLeasePair(other))
	require.False(t, foreign.ReleaseLeasePair(p))
	require.True(t, a.ReleaseLeasePair(p))
	for _, id := range []string{"a", "b"} {
		require.Equal(t, LeaseClaimSnapshotStale, a.TryClaimReconciliationLease(id, during).Outcome())
	}
	replacement := acquirePair(t, a, "b", "a")
	require.False(t, a.ReleaseLeasePair(p))
	require.False(t, a.ReleaseLeasePair(LeasePair{source: replacement.source, target: p.target}))
	require.False(t, a.ReleaseLeasePair(LeasePair{source: p.source, target: replacement.target}))
	for _, id := range []string{"a", "b"} {
		require.Equal(t, LeaseClaimBusy, a.TryClaimLeaseNow(id).Outcome())
	}
	require.True(t, a.ReleaseLeasePair(replacement))
	require.False(t, a.ReleaseLeasePair(replacement))
	require.Zero(t, a.registry.pendingWorkCount())
}

func TestLeasePairOpposingClaims(t *testing.T) {
	a := pairAuthority(t)
	type attempt struct {
		pair    LeasePair
		outcome LeasePairOutcome
	}
	start, results := make(chan struct{}), make(chan attempt, 2)
	try := func(source, target string) {
		<-start
		p, out := a.TryClaimLeasePairNow(source, target)
		results <- attempt{p, out}
	}
	go try("a", "b")
	go try("b", "a")
	close(start)
	first, second := <-results, <-results
	if first.outcome != LeasePairAcquired {
		first, second = second, first
	}
	require.Equal(t, LeasePairAcquired, first.outcome)
	require.Zero(t, second.pair)
	if first.pair.source.leaseUUID == "a" {
		require.Equal(t, LeasePairTargetBusy, second.outcome)
	} else {
		require.Equal(t, LeasePairSourceBusy, second.outcome)
	}
	require.Equal(t, 2, a.registry.pendingWorkCount())
	require.True(t, a.ReleaseLeasePair(first.pair))
}

func TestLeasePairOwnsEveryPreparationStep(t *testing.T) {
	for _, at := range []string{"initiate", "join", "bind", "begin", "return", "refused"} {
		t.Run(at, func(t *testing.T) {
			a, foreign := pairAuthority(t), pairAuthority(t)
			request := pairRequest(t, "a")
			pair := acquirePair(t, a, "b", "a")
			require.Equal(t, TrackInvalid, foreign.TryInitiateRestoreClaimed(pair, request).Outcome())
			require.Equal(t, TrackInvalid, a.TryInitiateRestoreClaimed(pair, pairRequest(t, "b")).Outcome())
			require.Equal(t, TrackInvalid, a.registry.tryInitiateClaimed(pair.target, request.spec).Outcome())
			if at == "initiate" {
				require.True(t, a.ReleaseLeasePair(pair))
				p := acquirePair(t, a, "b", "a")
				require.Equal(t, TrackInvalid, a.TryInitiateRestoreClaimed(pair, request).Outcome())
				require.True(t, a.ReleaseLeasePair(p))
				return
			}
			started := a.TryInitiateRestoreClaimed(pair, request)
			require.True(t, started.Started())
			i := started.Capability()
			_, bypass := a.JoinDispatch(i)
			require.False(t, bypass)
			admission, ok := a.TakeRestoreAdmission(i)
			require.True(t, ok)
			require.Equal(t, i.ID(), admission.ID())
			_, replay := a.TakeRestoreAdmission(i)
			require.False(t, replay)
			require.Equal(t, InitiationInvalid, a.AbortInitiation(i))
			require.True(t, a.HoldsRestorePair(admission, "b", "a"))
			require.False(t, a.HoldsRestorePair(admission, "a", "b"))
			require.False(t, a.HoldsRestorePair(admission, "c", "a"))
			require.False(t, foreign.HoldsRestorePair(admission, "b", "a"))
			require.True(t, admission.OwnsSourceReservation(pair.ID()))
			require.False(t, admission.OwnsSourceReservation(LeasePairID{}))
			require.False(t, RestoreAdmission{}.OwnsSourceReservation(pair.ID()))
			foreignPair := acquirePair(t, foreign, "b", "a")
			require.False(t, admission.OwnsSourceReservation(foreignPair.ID()))
			require.True(t, foreign.ReleaseLeasePair(foreignPair))
			never := func() error { t.Fatal("rollback by a non-owner"); return nil }
			refused, err := foreign.RefuseRestoreAdmission(admission, never)
			require.False(t, refused)
			require.NoError(t, err)
			refused, err = a.RefuseRestoreAdmission(RestoreAdmission{}, never)
			require.False(t, refused)
			require.NoError(t, err)
			refused, err = a.RefuseRestoreAdmission(admission, nil)
			require.False(t, refused)
			require.NoError(t, err)
			_, ok = foreign.JoinRestoreAdmission(admission, "b", "a")
			require.False(t, ok)
			_, ok = a.JoinRestoreAdmission(admission, "a", "b")
			require.False(t, ok)
			require.Equal(t, TrackBusy, a.TryInitiateRestoreClaimed(pair, request).Outcome())
			if at == "join" {
				require.True(t, a.ReleaseLeasePair(pair))
				_, ok := a.JoinRestoreAdmission(admission, "b", "a")
				require.False(t, ok)
				rollbackErr := errors.New("rollback failed")
				refused, err := a.RefuseRestoreAdmission(admission, func() error {
					require.True(t, a.Contains("a"))
					require.Equal(t, 1, a.registry.pendingWorkCount())
					_, joined := a.JoinRestoreAdmission(admission, "b", "a")
					require.False(t, joined)
					replay, err := a.RefuseRestoreAdmission(admission, never)
					require.NoError(t, err)
					require.False(t, replay)
					return rollbackErr
				})
				require.True(t, refused)
				require.ErrorIs(t, err, rollbackErr)
				require.Zero(t, a.registry.pendingWorkCount())
				refused, err = a.RefuseRestoreAdmission(admission, never)
				require.False(t, refused)
				require.NoError(t, err)
				return
			}
			d, ok := a.JoinRestoreAdmission(admission, "b", "a")
			require.True(t, ok)
			_, replay = a.JoinRestoreAdmission(admission, "b", "a")
			require.False(t, replay)
			refused, err = a.RefuseRestoreAdmission(admission, never)
			require.False(t, refused)
			require.NoError(t, err)
			if at != "bind" {
				require.True(t, a.BindDispatchBackend(d, "backend-a"))
			}
			if at == "return" || at == "refused" {
				require.True(t, a.BeginDispatchCall(d))
			}
			require.False(t, a.HoldsRestorePair(admission, "b", "a"))
			require.True(t, a.ReleaseLeasePair(pair))
			require.False(t, a.HoldsRestorePair(admission, "b", "a"))
			// The source can have a new owner while the target remains tracked.
			source := a.TryClaimLeaseNow("b")
			require.True(t, source.Acquired())
			require.Equal(t, LeaseClaimBusy, a.TryClaimLeaseNow("a").Outcome())
			require.False(t, a.BindDispatchBackend(d, "backend-a"))
			require.False(t, a.BeginDispatchCall(d))
			if at == "return" {
				require.Equal(t, InitiationActivated, a.ActivateDispatch(d))
			} else {
				require.Equal(t, InitiationAborted, a.AbortDispatch(d))
				require.False(t, a.registry.contains("a"))
			}
			require.True(t, a.ReleaseLease(source.Claim()))
		})
	}
}

func TestLeasePairDrain(t *testing.T) {
	a := pairAuthority(t)
	pair := acquirePair(t, a, "a", "b")
	a.registry.beginDrain()
	_, outcome := a.TryClaimLeasePairNow("c", "d")
	require.Equal(t, LeasePairInvalid, outcome)
	require.Equal(t, TrackInvalid, a.TryInitiateRestoreClaimed(pair, pairRequest(t, "b")).Outcome())
	require.Equal(t, 2, a.registry.waitForDrain(t.Context(), 0))
	require.True(t, a.ReleaseLeasePair(pair))
	require.Zero(t, a.registry.waitForDrain(t.Context(), time.Second))
	recovery := a.registry.tryClaimCallbackRecoveryLease("b")
	require.True(t, recovery.Acquired())
	require.True(t, a.ReleaseLease(recovery.Claim()))
}
