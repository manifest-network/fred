package placement

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func idleRetiredOwner(t *testing.T) (quarantineReaffirmationFixture, lifecycleCapability) {
	t.Helper()
	const lease = reconciliationSweepLease
	f := newReaffirmationFixture(t, true)
	result, err := f.store.retireLifecycle(lease, lifecycleIDFromOperation(t, f.initiation.ID()))
	require.NoError(t, err)
	require.True(t, result.RetiredNow())
	saved := f.store.lifecycleCache[lease]
	return f.reopen(t), saved
}

func projectIdleOwner(t *testing.T, f quarantineReaffirmationFixture, scenario string) {
	t.Helper()
	const lease = reconciliationSweepLease
	sweep := f.observe(t, scenario)
	defer sweep.End()
	require.False(t, sweep.WasInFlight(lease))
	_, err := sweep.Project(ReconciliationProjection{Placements: map[string]string{lease: "backend-a"}})
	require.NoError(t, err)
}

func requireRetiredSource(t *testing.T, s *Store, available bool) {
	t.Helper()
	res, err := s.reserveRestoreSource(reconciliationSweepLease)
	if res != nil {
		defer s.releaseRestoreSource(res)
	}
	if !available {
		require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
		require.Nil(t, res)
		return
	}
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, "backend-a", res.backendName)
}

func TestIdleRetiredQuarantineNeedsExactEvidence(t *testing.T) {
	for _, scenario := range []string{"unknown generation", "missing principal", "missing peer", "retention only"} {
		t.Run(scenario, func(t *testing.T) {
			f, saved := retiredConflict(t)
			f = f.reopen(t)
			before := requireRetiredConflict(t, f.store, saved)
			projectIdleOwner(t, f, scenario)
			requireRetiredSource(t, f.store, false)
			require.Equal(t, before, requireRetiredConflict(t, f.store, saved))
			f = f.reopen(t)
			requireRetiredConflict(t, f.store, saved)
			requireRetiredSource(t, f.store, false)
			projectIdleOwner(t, f, "exact")
			requireRetirementPreserved(t, f, before, saved)
			requireRetiredSource(t, f.store, true)
		})
	}
}

func TestIdleRetiredInventoryPreservesHistory(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"exact", "retention only", "unknown generation", "missing peer"} {
		t.Run(scenario, func(t *testing.T) {
			f, saved := idleRetiredOwner(t)
			before := f.store.Lookup(lease)
			requireRetiredSource(t, f.store, true)
			projectIdleOwner(t, f, scenario)
			require.Equal(t, before, f.store.Lookup(lease))
			requireRetirementPreserved(t, f, before, saved)
			f = f.reopen(t)
			requireRetirementPreserved(t, f, before, saved)
			requireRetiredSource(t, f.store, true)
		})
	}
}

func TestIdleRetiredContradictionBlocksRestore(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"wrong tenant", "wrong provider", "wrong generation", "legacy generation", "unusable generation"} {
		for _, prior := range []string{"healthy", "rejected"} {
			t.Run(scenario+"/"+prior, func(t *testing.T) {
				f, saved := idleRetiredOwner(t)
				if prior == "rejected" {
					projectIdleOwner(t, f, "missing principal")
				}
				projectIdleOwner(t, f, scenario)
				requireRetiredSource(t, f.store, false)
				before := f.store.Lookup(lease)
				require.True(t, before.Conflict)
				require.False(t, before.untrustedPositive)
				require.True(t, before.ConflictOwnersUnknown)
				f = f.reopen(t)
				requireRetiredSource(t, f.store, false)
				projectIdleOwner(t, f, "exact")
				requireRetiredSource(t, f.store, false)
				require.Equal(t, saved, f.store.lifecycleCache[lease])
				require.False(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
			})
		}
	}
}
