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
	_, err := sweep.Project()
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
	for _, scenario := range []string{"unknown generation", "missing principal", "missing peer"} {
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

func TestIdleRetiredRetentionClearsTransientHold(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, trigger := range []string{"untrusted endpoint", "partial principal"} {
		t.Run(trigger, func(t *testing.T) {
			var f quarantineReaffirmationFixture
			var saved lifecycleCapability
			if trigger == "untrusted endpoint" {
				f, saved = retiredConflict(t)
				f = f.reopen(t)
			} else {
				f, saved = idleRetiredOwner(t)
				projectIdleOwner(t, f, "missing principal")
				f = f.reopen(t)
			}
			before := requireRetiredConflict(t, f.store, saved)
			requireRetiredSource(t, f.store, false)

			// Partial sweep without peer coverage cannot lift the hold.
			partial := retiredSweep(t, f, "backend-a", nil, true, true)
			_, err := partial.Project()
			require.NoError(t, err)
			partial.End()
			requireRetiredSource(t, f.store, false)
			require.Equal(t, before, requireRetiredConflict(t, f.store, saved))

			// Complete sole retention clears the transient hold without reviving
			// callback or maintenance authority, restoring paid retained storage.
			projectIdleOwner(t, f, "retention only")
			requireRetirementPreserved(t, f, before, saved)
			requireRetiredSource(t, f.store, true)
			f = f.reopen(t)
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

func TestIdleRetiredPendingTenantRestrictionClearsHoldOnExactProvision(t *testing.T) {
	const lease = reconciliationSweepLease
	f, _ := idleRetiredOwner(t)
	requireDeleteRecord(t, f.store, lease)
	row := f.row
	row.Tenant, row.ProviderUUID = "", ""
	projectRetiredRow(t, f, "backend-a", row)
	current := f.store.lifecycleCache[lease]
	require.True(t, current.usable())
	require.False(t, current.principal.valid())
	retired, err := f.store.retireLifecycle(lease, current.id)
	require.NoError(t, err)
	require.True(t, retired.RetiredNow())
	saved := f.store.lifecycleCache[lease]

	// Put the retired owner into an untrusted-positive hold.
	f = f.reopen(t)
	quarantine, err := f.reconciliation.BeginSweep()
	require.NoError(t, err)
	require.NoError(t, quarantine.collection.RecordUntrusted("backend-a", []string{lease}))
	require.NoError(t, quarantine.SealInventory())
	_, err = quarantine.Project()
	require.NoError(t, err)
	quarantine.End()
	requireRetiredSource(t, f.store, false)

	// Hold an active operation while observing an unknown-generation provision
	// carrying the tenant, persisting a real durable RestrictTenant dispute.
	leaseClaim := f.coordinator.operations.TryClaimLeaseNow(lease)
	require.True(t, leaseClaim.Acquired())
	started := f.coordinator.operations.TryInitiateProvisionClaimed(
		leaseClaim.Claim(), testProvisionInitiation(t, lease, f.row.Tenant, "backend-a"),
	)
	require.True(t, started.Started())
	unknownGen := f.row
	unknownGen.LifecycleGeneration = nil
	projectRetiredRow(t, f, "backend-a", unknownGen)
	require.True(t, f.coordinator.operations.ReleaseLease(leaseClaim.Claim()))

	// Reopen idle: durable RestrictTenant is loaded alongside the untrusted hold.
	f = f.reopen(t)
	require.Contains(t, f.store.inventoryDisputes, lease)
	require.Equal(t, f.row.Tenant, f.store.inventoryDisputes[lease].RestrictTenant)
	requireRetiredSource(t, f.store, false)

	projectIdleOwner(t, f, "exact")
	f = f.reopen(t)
	requireRetiredSource(t, f.store, true)
	saved.localTenant = f.row.Tenant
	require.Equal(t, saved, f.store.lifecycleCache[lease])
	require.True(t, f.store.CurrentLifecycle(lease).Retired())
	require.Empty(t, f.store.inventoryDisputes)
}
