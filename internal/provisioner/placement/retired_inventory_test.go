package placement

import (
	"testing"
	"time"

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
				require.Equal(t, saved.withoutRestoreLineage(), f.store.lifecycleCache[lease])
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

func TestR39PolicyStorageIDPrincipalPartialAttemptAndPeerRetention(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t)
	op1 := requireOperationID(t, "9960")
	id1 := lifecycleIDFromOperation(t, op1)
	op2 := requireOperationID(t, "9961")
	id2 := lifecycleIDFromOperation(t, op2)
	p := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}

	// 1. adopt must not mint c.principal without a valid storageID (still narrows localTenant).
	ch := (inventoryInput{
		owner: inventoryOwner{lease: lease, providerUUID: req.ProviderUUID()}, observed: true, protection: inventoryWritable, complete: true, now: now,
		report: inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, principal: p},
	}).decide().(*inventoryChange)
	require.False(t, ch.lifecycle.principal.valid())
	require.Equal(t, req.Tenant(), ch.lifecycle.localTenant)

	// 2. Partial sweep on unconflicted retired/storage-only/attempt-only pending attempt defers instead of wedging in an unliftable hold.
	for _, tc := range []struct {
		name, backend string
		cap           lifecycleCapability
	}{
		{"retired", "backend-a", lifecycleCapability{backend: "backend-a", id: id1, retired: true, localTenant: req.Tenant(), attemptBackend: "backend-a", attemptID: id2}},
		{"storage-only", "backend-a", lifecycleCapability{quarantined: true, localStorage: pinA, localTenant: req.Tenant(), attemptBackend: "backend-a", attemptID: id2}},
		{"pinned", "backend-a", lifecycleCapability{backend: "backend-a", id: id1, quarantined: true, localStorage: pinA, localTenant: req.Tenant(), attemptBackend: "backend-a", attemptID: id2}},
		{"attempt-only", "", lifecycleCapability{attemptBackend: "backend-a", attemptID: id2}},
		{"attempt-only-observed", "backend-a", lifecycleCapability{attemptBackend: "backend-a", attemptID: id2}},
		{"sentinel-attempt", "backend-a", lifecycleCapability{quarantined: true, attemptBackend: "backend-a", attemptID: id2}},
		{"withdrawn-attempt", "backend-a", lifecycleCapability{backend: "backend-a", id: id1, quarantined: true, attemptBackend: "backend-a", attemptID: id2}},
	} {
		o := inventoryOwner{
			lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true,
			record: Placement{Backend: tc.backend, Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 8}, capability: tc.cap,
		}
		rep := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, storageID: pinA, principal: runtimePrincipal{tenant: req.Tenant()}}
		_, ok := (inventoryInput{owner: o, report: rep, observed: true, protection: inventoryWritable, complete: false, now: now}).decide().(inventoryUnresolved)
		require.True(t, ok, tc.name)
		rep.sole = true
		comp := (inventoryInput{owner: o, report: rep, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
		require.False(t, comp.placement.Conflict, tc.name)
	}

	// 3. Partial outage during claimed peer conflict on quarantined pinned/storage-local retention keeps RequireConflict false.
	for _, cap := range []lifecycleCapability{
		{quarantined: true, localStorage: pinA},
		{backend: "backend-a", id: id1, quarantined: true, localStorage: pinA},
	} {
		o := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: Placement{Backend: "backend-a", revision: 4}, capability: cap}
		unres := (inventoryInput{
			owner: o, observed: true, protection: inventoryClaimed, complete: false, now: now,
			report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a", "backend-b"}, storageID: pinA},
		}).decide().(inventoryUnresolved)
		require.False(t, unres.dispute.RequireConflict)
	}

	// 4. Partial-outage attempt retention with a tenant restriction commits localTenant while keeping positive barrier.
	for _, cap := range []lifecycleCapability{
		{backend: "backend-a", id: id1, retired: true, attemptBackend: "backend-a", attemptID: id2},
		{backend: "backend-a", id: id1, quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2},
		{quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2},
	} {
		o := inventoryOwner{
			lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true,
			record: Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 8}, capability: cap,
		}
		rep := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, storageID: pinA, principal: runtimePrincipal{tenant: "tenant-old"}}
		committed, ok := (inventoryInput{owner: o, report: rep, observed: true, protection: inventoryWritable, complete: false, now: now}).decide().(*inventoryChange)
		require.True(t, ok)
		require.False(t, committed.placement.Conflict)
		require.Equal(t, unaccountedPositive, committed.keepPositive)
		require.NotNil(t, committed.lifecycle)
		require.Equal(t, "tenant-old", committed.lifecycle.localTenant)
	}

	// 5. Unconflicted retired owner (unquarantined or quarantined) under inventoryOperationActive holds on ownerRejected so siblings progress.
	for _, quar := range []bool{false, true} {
		o := inventoryOwner{
			lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true,
			record: Placement{Backend: "backend-a", revision: 6}, capability: lifecycleCapability{backend: "backend-a", id: id1, retired: true, quarantined: quar, principal: p},
		}
		badRep := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, principal: runtimePrincipal{tenant: req.Tenant()}}
		held, ok := (inventoryInput{owner: o, report: badRep, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision}, protection: inventoryOperationActive, complete: true, now: now}).decide().(*inventoryChange)
		require.True(t, ok)
		require.True(t, held.placement.untrustedPositive)
		o.record = held.placement
		o.record.revision = 7
		require.Equal(t, inventoryFenced{}, (inventoryInput{owner: o, report: badRep, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision}, protection: inventoryOperationActive, complete: true, now: now}).decide())
	}
}
