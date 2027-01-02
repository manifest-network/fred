package placement

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
)

func TestInventoryAttemptBarrierDuringOperation(t *testing.T) {
	const lease, sibling = reconciliationSweepLease, fencedAvailabilitySibling
	for _, scenario := range []string{"exact", "after hold", "missing principal", "wrong tenant", "unknown generation", "missing peer"} {
		t.Run(scenario, func(t *testing.T) {
			f := newReaffirmationFixture(t, false)
			setProviderControlPlaneForTest(t, f.coordinator.execution, nil)
			row := scenario
			if scenario == "after hold" {
				f.quarantine(t)
				row = "exact"
			}
			for pass := range 2 {
				sweep := f.observeWithSibling(t, row, sibling)
				require.True(t, sweep.WasInFlight(lease))
				projected, err := sweep.Project()
				require.NoError(t, err)
				require.True(t, projected.fenced(lease))
				if row != "exact" {
					require.False(t, projected.AdmissionBaseline().Valid())
					sweep.End()
					return
				}
				require.True(t, projected.AdmissionBaseline().Valid())
				action, disposition, err := projected.ObserveLiveAction(t.Context(), sibling)
				require.NoError(t, err)
				require.Equal(t, ReconciliationObservationReady, disposition)
				require.True(t, f.reconciliation.ReleaseAction(action))
				sweep.End()
				require.Equal(t, StateAttempting, f.store.Lookup(lease).State())
				require.NoError(t, f.store.leaseSideEffectError(sibling))
				require.NotZero(t, f.store.pendingInventorySweepID)
				require.Len(t, f.store.unprojectedPositives[lease], 1, "pass %d", pass)
				blocked := f.store.leaseSideEffectError(lease)
				require.ErrorIs(t, blocked, ErrUnprojectedInventoryPositive)
				require.False(t, inventorySweepPending(blocked), "the sweep has already projected")
			}
			admission := f.coordinator.tryClaimCallback(lease, f.initiation.ID())
			require.True(t, admission.Claimed())
			require.ErrorIs(t, f.coordinator.finishRefusedCallback(admission.Claim()), ErrUnprojectedInventoryPositive)
		})
	}
}

func TestInventoryAttemptBarrierWithRetainedSibling(t *testing.T) {
	const lease, sibling = reconciliationSweepLease, fencedAvailabilitySibling
	for _, next := range []string{"covered", "missing reporter", "abandoned", "restart", "interrupted restart"} {
		t.Run(next, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			saved := requireTypedAttempt(t, s, sibling, "backend-b", requireOperationID(t, "9835"))
			ok, err := confirmAttemptForTest(s, saved)
			require.NoError(t, err)
			require.True(t, ok)
			id := requireOperationID(t, "9836")
			requireTypedAttempt(t, s, lease, "backend-a", id)
			claim, ok, err := s.claimAttempt(lease, id)
			require.NoError(t, err)
			require.True(t, ok)
			live := []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a", Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()},
			}}
			retained := []backend.RetainedLease{{LeaseUUID: sibling}}
			for range 3 {
				f.projectFull(t, live, nil, nil, retained)
				require.True(t, s.CurrentAdmissionBaseline().Valid())
				require.Len(t, s.unprojectedPositives[lease], 1)
				res, err := s.reserveRestoreSource(sibling)
				require.NoError(t, err)
				require.NotNil(t, res.retention)
				require.True(t, s.releaseRestoreSource(res))
			}
			require.True(t, s.releaseAttemptClaim(claim))
			if next == "covered" {
				f.projectFull(t, nil, nil, nil, retained)
				require.Zero(t, s.pendingInventorySweepID)
				require.NoError(t, s.leaseSideEffectError(lease))
				applied, err := refuseOperationForTest(s, lease, "backend-a", id)
				require.NoError(t, err)
				require.True(t, applied)
				return
			}
			if next == "abandoned" || next == "interrupted restart" {
				sweep, err := f.reconciler.BeginSweep()
				require.NoError(t, err)
				require.NoError(t, sweep.SealInventory())
				sweep.End()
				require.False(t, s.CurrentAdmissionBaseline().Valid())
			}
			if next == "missing reporter" {
				sweep, err := f.reconciler.BeginSweep()
				require.NoError(t, err)
				storage := testBackendStorageID("backend-b")
				require.NoError(t, sweep.RecordProvision("backend-b", storage, nil))
				require.NoError(t, sweep.RecordRetention("backend-b", storage, []string{sibling}))
				require.NoError(t, sweep.SealInventory())
				projected, err := sweep.Project()
				require.NoError(t, err)
				require.False(t, projected.Complete())
				require.False(t, projected.HasPruneAbsence(lease))
				sweep.End()
				require.NoError(t, s.leaseSideEffectError(sibling))
				res, err := s.reserveRestoreSource(sibling)
				require.ErrorIs(t, err, ErrRestoreSourceUnavailable, "an incomplete sweep cannot renew a retention proof")
				require.Nil(t, res)
			}
			require.NotZero(t, s.pendingInventorySweepID)
			require.ErrorIs(t, s.leaseSideEffectError(lease), ErrUnprojectedInventoryPositive)
			path := s.db.Path()
			require.NoError(t, s.Close())
			reopened, err := newStoreForTest(path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			require.False(t, reopened.CurrentAdmissionBaseline().Valid())
			require.ErrorIs(t, reopened.leaseSideEffectError(sibling), ErrUnprojectedInventoryPositive)
			applied, err := refuseOperationForTest(reopened, lease, "backend-a", id)
			require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
			require.False(t, applied)
			requireAdmissionBaseline(t, reopened, "backend-a", "backend-b")
			require.NoError(t, reopened.leaseSideEffectError(sibling))
			require.Zero(t, reopened.pendingInventorySweepID)
		})
	}
}

func TestRestartRecoversHealthySiblingsWhileQuarantinedAttemptStaysPending(t *testing.T) {
	const lease, sibling = reconciliationSweepLease, fencedAvailabilitySibling
	f := newR5SweepFixture(t)
	s := f.store

	// Confirm sibling on backend-b so it can use pinned retention after restart.
	saved := requireTypedAttempt(t, s, sibling, "backend-b", requireOperationID(t, "9837"))
	ok, err := confirmAttemptForTest(s, saved)
	require.NoError(t, err)
	require.True(t, ok)

	// Retention quarantines the older generation while preserving the pending attempt.
	id := requireOperationID(t, "9838")
	requireTypedAttempt(t, s, lease, "backend-a", id)
	f.projectFull(t, []backend.ProvisionInfo{{
		LeaseUUID: lease, BackendName: "backend-a", Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
		LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
	}}, nil, nil, nil)
	retained := []backend.RetainedLease{{LeaseUUID: sibling}}
	f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease}}, nil, retained)
	require.True(t, s.lifecycleCache[lease].quarantined)
	require.Equal(t, "backend-a", s.Lookup(lease).Attempt)

	liveAttempt := []backend.ProvisionInfo{{
		LeaseUUID: lease, BackendName: "backend-a", Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
		LifecycleGeneration: &backend.LifecycleGenerationObservation{
			Kind: backend.LifecycleGenerationTyped, ID: lifecycleIDFromOperation(t, id).String(),
		},
	}}
	// Before restart, observing the quarantined pending attempt keeps the lease fenced
	// and pendingInventorySweepID non-zero without stalling healthy siblings.
	f.projectFull(t, liveAttempt, nil, nil, retained)
	require.NotZero(t, s.pendingInventorySweepID)
	require.False(t, s.inventoryRecoveryRequired)
	require.True(t, s.CurrentAdmissionBaseline().Valid())

	// The durable sweep marker requires recovery on every restart.
	path := s.db.Path()
	require.NoError(t, s.Close())
	reopened, err := newStoreForTest(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.True(t, reopened.inventoryRecoveryRequired)
	require.False(t, reopened.CurrentAdmissionBaseline().Valid())
	require.ErrorIs(t, reopened.leaseSideEffectError(sibling), ErrUnprojectedInventoryPositive)

	rf := bindR5SweepFixture(t, reopened)

	// An incomplete sweep after restart must keep global recovery active.
	rf.backendB.retentions = retained
	partial, err := rf.reconciler.BeginSweep()
	require.NoError(t, err)
	pB, err := partial.CollectProvisionInventory(t.Context(), "backend-b")
	require.NoError(t, err)
	rB, err := partial.CollectRetentionInventory(t.Context(), "backend-b")
	require.NoError(t, err)
	_, err = partial.RecordBackendInventory(pB, rB)
	require.NoError(t, err)
	require.NoError(t, partial.SealInventory())
	_, err = partial.Project()
	require.NoError(t, err)
	partial.End()
	require.True(t, reopened.inventoryRecoveryRequired)
	require.False(t, reopened.CurrentAdmissionBaseline().Valid())

	// Once every backend answers, only the identified target needs to wait.
	before := reopened.lifecycleCache[lease]
	for range 2 {
		rf.projectFull(t, liveAttempt, nil, nil, retained)
		require.False(t, reopened.inventoryRecoveryRequired)
		require.NotZero(t, reopened.pendingInventorySweepID)
		require.True(t, reopened.CurrentAdmissionBaseline().Valid())
		require.NoError(t, reopened.leaseSideEffectError(sibling))
		res, err := reopened.reserveRestoreSource(sibling)
		require.NoError(t, err)
		require.NotNil(t, res.retention)
		require.True(t, reopened.releaseRestoreSource(res))
		require.ErrorIs(t, reopened.leaseSideEffectError(lease), ErrUnprojectedInventoryPositive)
		require.Equal(t, before, reopened.lifecycleCache[lease])
		require.Equal(t, id, reopened.Lookup(lease).AttemptOperationID())
	}
	refused, err := refuseOperationForTest(reopened, lease, "backend-a", id)
	require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
	require.False(t, refused)

	// A subsequent restart must still re-enter recovery mode from the durable marker.
	require.NoError(t, reopened.Close())
	reopened2, err := newStoreForTest(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened2.Close()) })
	require.True(t, reopened2.inventoryRecoveryRequired)
	require.False(t, reopened2.CurrentAdmissionBaseline().Valid())
}

func TestCorruptAndQuarantinedSentinelDoNotLiftHoldOrDiscover(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	for _, tc := range []struct {
		name string
		cap  lifecycleCapability
	}{
		{"raw-corrupt", lifecycleCapability{quarantined: true, rawCorrupt: true}},
		{"raw-corrupt-pinned", lifecycleCapability{quarantined: true, rawCorrupt: true, localStorage: pinA}},
		{"sentinel", quarantinedLifecycle()},
		{"withdrawn-storage-only", lifecycleCapability{quarantined: true, localStorage: pinA, restoreWithdrawn: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Attached reversible hold must not lift on omitted-principal provision or retention.
			held := inventoryOwner{
				lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true,
				record:     Placement{Backend: "backend-a", Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 5},
				capability: tc.cap,
			}
			for _, rep := range []inventoryReport{
				{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}},
				{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationLegacy}},
				{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA},
			} {
				dec := (inventoryInput{owner: held, report: rep, observed: true, protection: inventoryWritable, complete: true, now: now}).decide()
				require.Equal(t, inventoryPreserved{}, dec, "omitted principal must not lift hold")
			}
			// Detached unpinned sentinel/corrupt row must hold rather than confirm Backend.
			det := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, hasCapability: true, capability: tc.cap}
			for _, rep := range []inventoryReport{
				{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}},
				{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationLegacy}, principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID}},
				{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA},
			} {
				ch := (inventoryInput{owner: det, report: rep, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
				require.True(t, ch.placement.untrustedPositive)
				require.Empty(t, ch.placement.Backend)
			}
		})
	}
}

func TestR41PolicyDisputeWithdrawsRetiredAndAttemptLineage(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA, pinB := testBackendStorageID("backend-a"), testBackendStorageID("backend-b")
	req := testBackendRequestSnapshot(t)
	op1, op2 := requireOperationID(t, "9970"), requireOperationID(t, "9971")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	p := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}

	// 1. Committed contradiction withdraws retired (attached & detached) and active-attempt owners.
	for _, tc := range []struct {
		name string
		rec  Placement
		cap  lifecycleCapability
		rep  inventoryReport
	}{
		{"retired-attached", Placement{Backend: "backend-a", revision: 4}, lifecycleCapability{backend: "backend-a", id: id1, retired: true, principal: p},
			inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: runtimePrincipal{tenant: "other-tenant"}}},
		{"retired-detached", Placement{}, lifecycleCapability{backend: "backend-a", id: id1, retired: true, principal: p},
			inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: runtimePrincipal{tenant: "other-tenant"}}},
		{"attempt-live", Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 5},
			lifecycleCapability{backend: "backend-a", id: id1, principal: p, attemptBackend: "backend-a", attemptID: id2},
			inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationLegacy}, principal: runtimePrincipal{tenant: "other-tenant", providerUUID: req.ProviderUUID()}}},
		{"attempt-pinned-wrong-storage", Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 5},
			lifecycleCapability{backend: "backend-a", id: id1, quarantined: true, localStorage: pinA, localTenant: req.Tenant(), attemptBackend: "backend-a", attemptID: id2},
			inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinB, principal: runtimePrincipal{tenant: req.Tenant()}}},
	} {
		o := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: tc.rec.revision != 0, hasCapability: true, record: tc.rec, capability: tc.cap}
		ch := (inventoryInput{owner: o, report: tc.rep, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
		require.True(t, ch.placement.ConflictOwnersUnknown, tc.name)
		require.NotNil(t, ch.lifecycle, tc.name)
		require.True(t, ch.lifecycle.quarantined, tc.name)
		require.False(t, ch.lifecycle.localStorage.Valid(), tc.name)
		require.Equal(t, tc.cap.retired, ch.lifecycle.retired, tc.name)
	}
}

func TestR43PolicyHoldRecoveryAndMissingStorageIDRetention(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA, pinB := testBackendStorageID("backend-a"), testBackendStorageID("backend-b")
	req := testBackendRequestSnapshot(t)
	op1, op2 := requireOperationID(t, "9980"), requireOperationID(t, "9981")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	p := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}
	attRec := func(be string, held bool) Placement {
		r := Placement{Backend: be, Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 6}
		if held {
			r.Conflict, r.untrustedPositive, r.ConflictBackends, r.revision = true, true, []string{"backend-a"}, 7
		}
		return r
	}
	exact := func(sid backendidentity.ID) inventoryReport {
		return inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: sid, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2}, principal: p}
	}
	run := func(rec Placement, c lifecycleCapability, rep inventoryReport, prot inventoryProtection, comp bool) inventoryDecision {
		cls := inventoryPositiveProvision
		if rep.kind == retentionReport {
			cls = inventoryPositiveRetention
		}
		return (inventoryInput{owner: inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: rec, capability: c}, report: rep, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: cls}, protection: prot, complete: comp, now: now}).decide()
	}

	// 1. Detached incumbent withdraws + holds, then exact Typed(op2) lifts hold; bare sentinel stays blocked.
	for _, tc := range []struct {
		c    lifecycleCapability
		comp bool
	}{
		{lifecycleCapability{backend: "backend-a", id: id1, retired: true, attemptBackend: "backend-a", attemptID: id2}, true},
		{lifecycleCapability{backend: "backend-a", id: id1, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2}, false},
	} {
		held, ok := run(attRec("", false), tc.c, inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: tc.comp, storageID: pinA}, inventoryWritable, tc.comp).(*inventoryChange)
		require.True(t, ok && held.placement.untrustedPositive && held.placement.Backend == "" && held.lifecycle != nil && held.lifecycle.quarantined)
		held.placement.revision = 7
		lifted, ok := run(held.placement, *held.lifecycle, exact(pinA), inventoryWritable, true).(*inventoryChange)
		require.True(t, ok && !lifted.placement.Conflict && lifted.placement.Backend == "" && lifted.keepPositive == identifiedAttempt && lifted.lifecycle == nil)
	}
	_, ok := run(attRec("backend-a", true), lifecycleCapability{quarantined: true, attemptBackend: "backend-a", attemptID: id2}, exact(pinA), inventoryWritable, true).(inventoryUnresolved)
	require.True(t, ok)

	// 2. Storage-only incumbent keeps identity + localTenant across withoutRestoreLineage while denying restore and lifting hold on exact Typed(op2).
	for _, ten := range []string{"", "tenant-old"} {
		c := lifecycleCapability{quarantined: true, localStorage: pinA, localTenant: ten, attemptBackend: "backend-a", attemptID: id2}
		held, ok := run(attRec("backend-a", false), c, inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, storageID: pinA}, inventoryWritable, false).(*inventoryChange)
		require.True(t, ok && held.placement.untrustedPositive && held.lifecycle != nil && held.lifecycle.restoreWithdrawn && !held.lifecycle.hasRestorePin() && held.lifecycle.localStorage == pinA && held.lifecycle.localTenant == ten)
		enc, err := encodeLifecycleCapability(*held.lifecycle)
		require.NoError(t, err)
		dec, err := decodeLifecycleCapability(enc)
		require.NoError(t, err)
		require.Equal(t, *held.lifecycle, dec)
		held.placement.revision = 7
		lifted, ok := run(held.placement, dec, exact(pinA), inventoryWritable, true).(*inventoryChange)
		require.True(t, ok && !lifted.placement.Conflict && lifted.keepPositive == identifiedAttempt)
		_, ok = run(held.placement, dec, exact(backendidentity.ID{}), inventoryWritable, true).(inventoryUnresolved)
		require.True(t, ok)
		wrong, ok := run(held.placement, dec, exact(pinB), inventoryWritable, true).(*inventoryChange)
		require.True(t, ok && wrong.placement.ConflictOwnersUnknown)
		cleared := clearAttemptLifecycle(dec, "backend-a", op2)
		require.False(t, cleared.localRoute(Placement{Backend: "backend-a", revision: 8}, p.providerUUID, pinA))
		require.False(t, cleared.pinnedRetention(Placement{Backend: "backend-a", revision: 8}, p.providerUUID, pinA))
		require.Equal(t, inventoryPreserved{}, run(Placement{Backend: "backend-a", Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 8}, cleared, inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA}, inventoryWritable, true))
	}

	// 3. Storage-only incumbent + attempt rejects retention/unpairedRetention without valid storageID and clears incumbentTenant.
	attO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: attRec("backend-a", false), capability: lifecycleCapability{quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2}}
	for _, kind := range []inventoryReportKind{retentionReport, unpairedRetentionReport} {
		rep := inventoryReport{kind: kind, name: "backend-a", reporters: []string{"backend-a"}, sole: true, principal: runtimePrincipal{tenant: "tenant-old"}}
		assessed := attO.assess(rep, "")
		require.Equal(t, ownerRejected, assessed.identity)
		require.Empty(t, assessed.incumbentTenant)
		ch, ok := run(attO.record, attO.capability, rep, inventoryWritable, true).(*inventoryChange)
		require.True(t, ok && ch.placement.untrustedPositive && ch.lifecycle == nil)
	}

	// 4. Unconflicted retired+quarantined owner stays unresolved under protected sweeps.
	rq := lifecycleCapability{backend: "backend-a", id: id1, retired: true, quarantined: true, principal: p}
	for _, rep := range []inventoryReport{
		{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: p},
		{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, principal: p},
	} {
		_, ok := run(Placement{Backend: "backend-a", revision: 6}, rq, rep, inventorySuperseded, true).(inventoryUnresolved)
		require.True(t, ok)
	}
}

func TestR44PolicyDetachedStorageAttemptAndEarlierQuarantine(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t) // tenant-test
	op1, op2 := requireOperationID(t, "9985"), requireOperationID(t, "9986")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	p := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}
	attRec := Placement{Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 6}
	run := func(rec Placement, c lifecycleCapability, rep inventoryReport, comp bool) inventoryDecision {
		return (inventoryInput{owner: inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: rec, capability: c}, report: rep, observed: true, protection: inventoryWritable, complete: comp, now: now}).decide()
	}

	// 1. Detached storage-only bound incumbent + same-backend attempt preserves incumbent tenant, rejects cross-tenant retention, and holds on cross/omitted-tenant Unknown.
	boundC := lifecycleCapability{quarantined: true, localStorage: pinA, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2}
	keepRet, ok := run(attRec, boundC, inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: runtimePrincipal{tenant: "tenant-old"}}, true).(*inventoryChange)
	require.True(t, ok && !keepRet.placement.Conflict && keepRet.lifecycle != nil && keepRet.lifecycle.hasRestorePin() && keepRet.lifecycle.localTenant == "tenant-old")
	crossRet, ok := run(attRec, boundC, inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: runtimePrincipal{tenant: req.Tenant()}}, true).(*inventoryChange)
	require.True(t, ok && crossRet.placement.ConflictOwnersUnknown)
	keepUnk, ok := run(attRec, boundC, inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}, principal: runtimePrincipal{tenant: "tenant-old", providerUUID: p.providerUUID}}, true).(*inventoryChange)
	require.True(t, ok && !keepUnk.placement.Conflict && keepUnk.lifecycle != nil && keepUnk.lifecycle.hasRestorePin())
	for _, ten := range []string{"", req.Tenant()} {
		var obs runtimePrincipal
		if ten != "" {
			obs = runtimePrincipal{tenant: ten, providerUUID: p.providerUUID}
		}
		held, ok := run(attRec, boundC, inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}, principal: obs}, true).(*inventoryChange)
		require.True(t, ok && held.placement.untrustedPositive && held.placement.Backend == "")
	}

	// Detached storage-only unbound incumbent withdraws restore lineage on Unknown provision and partial anonymous retention.
	unboundC := lifecycleCapability{quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2}
	unkW, ok := run(attRec, unboundC, inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}, principal: p}, true).(*inventoryChange)
	require.True(t, ok && unkW.lifecycle != nil && unkW.lifecycle.restoreWithdrawn && !unkW.lifecycle.hasRestorePin())
	partW, ok := run(attRec, unboundC, inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, storageID: pinA}, false).(*inventoryChange)
	require.True(t, ok && partW.placement.untrustedPositive && partW.lifecycle != nil && partW.lifecycle.restoreWithdrawn && !partW.lifecycle.hasRestorePin())

	// 2. ownerEarlier with omitted principal quarantines c so unproven earlier generation cannot be pinned or routed for the attempt's tenant.
	attOnlyC := lifecycleCapability{attemptBackend: "backend-a", attemptID: id2}
	adopted, ok := run(attRec, attOnlyC, inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}}, true).(*inventoryChange)
	require.True(t, ok && !adopted.placement.Conflict && adopted.lifecycle != nil && adopted.lifecycle.quarantined && !adopted.lifecycle.usable() && adopted.lifecycle.localTenant == req.Tenant())
	adopted.placement.revision = 7
	retAfter, ok := run(adopted.placement, *adopted.lifecycle, inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA}, true).(*inventoryChange)
	require.True(t, ok && retAfter.lifecycle != nil && !retAfter.lifecycle.hasRestorePin() && !retAfter.retained)
	cleared := clearAttemptLifecycle(*adopted.lifecycle, "backend-a", op2)
	require.False(t, cleared.routesRestore(Placement{Backend: "backend-a", revision: 8}))
	require.False(t, cleared.localRoute(Placement{Backend: "backend-a", revision: 8}, p.providerUUID, pinA))
}

func TestR45PolicyPeerSweepPreservesOwnerEarlierAndUnbound(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t)
	op1, op2 := requireOperationID(t, "9988"), requireOperationID(t, "9989")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	p := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}
	rec := Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 6}
	run := func(c lifecycleCapability, hasCap bool, obs runtimePrincipal, prot inventoryProtection) inventoryDecision {
		o := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: hasCap, record: rec, capability: c}
		rep := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a", "backend-b"}, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, principal: obs}
		return (inventoryInput{owner: o, report: rep, observed: true, protection: prot, complete: true, now: now}).decide()
	}

	attC := lifecycleCapability{attemptBackend: "backend-a", attemptID: id2}
	// 1. Multi-reporter ownerEarlier with omitted principal escalates to ConflictOwnersUnknown and quarantines c.
	refuted, ok := run(attC, true, runtimePrincipal{}, inventoryWritable).(*inventoryChange)
	require.True(t, ok && refuted.placement.ConflictOwnersUnknown && refuted.lifecycle != nil && refuted.lifecycle.quarantined)
	unresRef, ok := run(attC, true, runtimePrincipal{}, inventoryClaimed).(inventoryUnresolved)
	require.True(t, ok && unresRef.dispute.RequireConflict)

	// 2. Multi-reporter ownerEarlier with matching principal holds survivor (and escalates under claim).
	held, ok := run(attC, true, p, inventoryWritable).(*inventoryChange)
	require.True(t, ok && held.placement.untrustedPositive && !held.placement.ConflictOwnersUnknown)
	unresHeld, ok := run(attC, true, p, inventoryClaimed).(inventoryUnresolved)
	require.True(t, ok && unresHeld.dispute.RequireConflict)

	// 3. Multi-reporter ownerUnbound holds survivor (and escalates under claim).
	heldUnb, ok := run(lifecycleCapability{}, false, p, inventoryWritable).(*inventoryChange)
	require.True(t, ok && heldUnb.placement.untrustedPositive && !heldUnb.placement.ConflictOwnersUnknown)
	unresUnb, ok := run(lifecycleCapability{}, false, p, inventoryClaimed).(inventoryUnresolved)
	require.True(t, ok && unresUnb.dispute.RequireConflict)
}

func TestR46PolicyCrossTenantAttemptRetentionAndLiveIncumbentHoldRecovery(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t) // tenant-test
	op1, op2 := requireOperationID(t, "9990"), requireOperationID(t, "9991")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	p := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}
	attRec := Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 6}

	// 1. Cross-tenant retention & overlap contradict live bound and withdrawn storage-only incumbents (idle & claimed).
	for _, c := range []lifecycleCapability{
		{backend: "backend-a", id: id1, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
		{quarantined: true, localStorage: pinA, restoreWithdrawn: true, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
	} {
		o := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: attRec, capability: c}
		for _, rep := range []inventoryReport{
			{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: p},
			{kind: overlapReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, retention: p},
		} {
			ch, ok := (inventoryInput{owner: o, report: rep, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
			require.True(t, ok && ch.placement.ConflictOwnersUnknown && ch.lifecycle != nil && ch.lifecycle.quarantined)
			unres, ok := (inventoryInput{owner: o, report: rep, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryUnresolved)
			require.True(t, ok && unres.dispute.active())
		}
	}

	// 2. Contradiction on withdrawn storage-only owner stays unresolved under claimed/active sweeps (unknownOwners).
	wO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: Placement{Backend: "backend-a", revision: 6}, capability: lifecycleCapability{quarantined: true, localStorage: pinA, restoreWithdrawn: true, localTenant: "tenant-old"}}
	badRet := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: p}
	unresW, ok := (inventoryInput{owner: wO, report: badRet, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && unresW.dispute.active())

	// 3. Held live confirmed incumbent with pending attempt lifts observation-only hold on its exact generation & principal.
	heldRec := attRec
	heldRec.Conflict, heldRec.untrustedPositive, heldRec.ConflictBackends = true, true, []string{"backend-a"}
	liveC := lifecycleCapability{backend: "backend-a", id: id1, principal: p, attemptBackend: "backend-a", attemptID: id2}
	liveO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: heldRec, capability: liveC}
	exactInc := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, principal: p}
	lifted, ok := (inventoryInput{owner: liveO, report: exactInc, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && !lifted.placement.Conflict && lifted.placement.Attempt == "backend-a" && lifted.lifecycle != nil && lifted.lifecycle.id == id1 && lifted.lifecycle.usable())
}

func TestR47PolicyDeferredAttemptWithdrawalAndHeldPeerRetention(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t) // tenant-test
	op1, op2 := requireOperationID(t, "9992"), requireOperationID(t, "9993")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	p := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}
	attRec := Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 6}

	// 1. Ambiguous attempt withdrawal commits immediately under inventoryOperationActive (keeping barrier and prior RestrictTenant,
	// without attaching a detached Backend), and persists WithdrawRestore under inventoryClaimed/inventoryMaintenancePending until
	// committed on silence (without quarantining promotion).
	unboundC := lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-a", attemptID: id2}
	ambigRet := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA}
	ambigUnk := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}}
	o := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: attRec, capability: unboundC}
	priorTen := inventoryDispute{Revision: 6, Backends: []string{"backend-a"}, RestrictTenant: "tenant-old"}
	actCh, ok := (inventoryInput{owner: o, report: ambigRet, prior: priorTen, observed: true, protection: inventoryOperationActive, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && actCh.keepPositive == unaccountedPositive && actCh.lifecycle != nil && actCh.lifecycle.quarantined && actCh.lifecycle.localTenant == "tenant-old")
	unkCh, ok := (inventoryInput{owner: o, report: ambigUnk, observed: true, protection: inventoryOperationActive, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && unkCh.keepPositive == unaccountedPositive && unkCh.lifecycle != nil && unkCh.lifecycle.quarantined)
	boundO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: attRec, capability: lifecycleCapability{backend: "backend-a", id: id1, principal: runtimePrincipal{tenant: "tenant-old", providerUUID: p.providerUUID}, attemptBackend: "backend-a", attemptID: id2}}
	boundAct, ok := (inventoryInput{owner: boundO, report: ambigRet, observed: true, protection: inventoryOperationActive, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && boundAct.keepPositive == unaccountedPositive && boundAct.lifecycle != nil && boundAct.lifecycle.quarantined)
	detAtt := attRec
	detAtt.Backend = ""
	detLiveO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: detAtt, capability: unboundC}
	detAct, ok := (inventoryInput{owner: detLiveO, report: ambigRet, observed: true, protection: inventoryOperationActive, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && detAct.placement.Backend == "" && detAct.keepPositive == unaccountedPositive && detAct.lifecycle != nil && detAct.lifecycle.quarantined)
	storO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: attRec, capability: lifecycleCapability{quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2}}
	storAct, ok := (inventoryInput{owner: storO, report: ambigRet, observed: true, protection: inventoryOperationActive, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && storAct.keepPositive == unaccountedPositive && storAct.lifecycle != nil && storAct.lifecycle.restoreWithdrawn && !storAct.lifecycle.hasRestorePin())
	for _, prot := range []inventoryProtection{inventoryClaimed, inventoryMaintenancePending} {
		unres, ok := (inventoryInput{owner: o, report: ambigRet, observed: true, protection: prot, complete: true, now: now}).decide().(inventoryUnresolved)
		require.True(t, ok && unres.dispute.WithdrawRestore && !unres.dispute.RequireConflict)
		silent, ok := (inventoryInput{owner: o, report: inventoryReport{kind: noReport}, prior: unres.dispute, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
		require.True(t, ok && !silent.placement.Conflict && silent.lifecycle != nil && silent.lifecycle.quarantined)
		exactOp2 := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2}, principal: p}
		promo, ok := (inventoryInput{owner: o, report: exactOp2, prior: unres.dispute, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
		require.True(t, ok && promo.placement.Attempt == "" && promo.lifecycle != nil && promo.lifecycle.usable() && promo.lifecycle.id == id2)
	}

	// 2. Held/quarantined multi-backend retention conflicts (live partial, detached, attempt-bearing) stay represented and do not synthesize RequireConflict.
	peerRet := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a", "backend-b"}, storageID: pinA}
	heldLive := Placement{Backend: "backend-a", Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 7}
	liveO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: heldLive, capability: lifecycleCapability{backend: "backend-a", id: id1, principal: p}}
	for _, prot := range []inventoryProtection{inventoryClaimed, inventoryMaintenancePending, inventorySuperseded} {
		fenced, ok := (inventoryInput{owner: liveO, report: peerRet, observed: true, protection: prot, complete: false, now: now}).decide().(inventoryFenced)
		require.True(t, ok && !fenced.dispute.RequireConflict)
	}
	heldDet := Placement{Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 7}
	detO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: heldDet, capability: lifecycleCapability{backend: "backend-a", id: id1, retired: true, principal: p}}
	fencedDet, ok := (inventoryInput{owner: detO, report: peerRet, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryFenced)
	require.True(t, ok && !fencedDet.dispute.RequireConflict)
	// Detached storage-only quarantined peer conflict (without untrustedPositive) also stays represented.
	unheldDet := Placement{Conflict: true, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 7}
	storDetO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: unheldDet, capability: lifecycleCapability{quarantined: true, localStorage: pinA}}
	fencedStorDet, ok := (inventoryInput{owner: storDetO, report: peerRet, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryFenced)
	require.True(t, ok && !fencedStorDet.dispute.RequireConflict)
	// First sweep preserveSurvivor on detached retired owner sets untrustedPositive hold.
	firstDet := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: false, hasCapability: true, capability: lifecycleCapability{backend: "backend-a", id: id1, retired: true, principal: p}}
	firstCh, ok := (inventoryInput{owner: firstDet, report: peerRet, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && firstCh.placement.untrustedPositive && !firstCh.placement.ConflictOwnersUnknown)
	// Attempt-bearing held or already-pinned multi-backend retention conflicts do not synthesize RequireConflict.
	heldAtt := attRec
	heldAtt.Conflict, heldAtt.untrustedPositive, heldAtt.ConflictBackends = true, true, []string{"backend-a", "backend-b"}
	attPeerO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: heldAtt, capability: lifecycleCapability{backend: "backend-a", id: id1, principal: p, attemptBackend: "backend-a", attemptID: id2}}
	pinnedAtt := attRec
	pinnedAtt.Conflict, pinnedAtt.ConflictBackends = true, []string{"backend-a", "backend-b"}
	pinnedAttO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: pinnedAtt, capability: lifecycleCapability{backend: "backend-a", id: id1, principal: p, quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2}}
	for _, tc := range []inventoryOwner{attPeerO, pinnedAttO} {
		for _, prot := range []inventoryProtection{inventoryClaimed, inventoryMaintenancePending} {
			unres, ok := (inventoryInput{owner: tc, report: peerRet, observed: true, protection: prot, complete: true, now: now}).decide().(inventoryUnresolved)
			require.True(t, ok && !unres.dispute.RequireConflict)
		}
	}
}

func TestR48PolicyRetiredWithdrawnPeerRetentionAndConflictPeerSilence(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t) // tenant-test
	op1, op2 := requireOperationID(t, "9994"), requireOperationID(t, "9995")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	p := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}
	peerRet := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a", "backend-b"}, storageID: pinA}

	// 1a. Retired confirmed owner on partial sweep (!complete) + peer does not synthesize RequireConflict or place a hold.
	retRec := Placement{Backend: "backend-a", revision: 4}
	retO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: retRec, capability: lifecycleCapability{backend: "backend-a", id: id1, retired: true, principal: p}}
	unresRet, ok := (inventoryInput{owner: retO, report: peerRet, observed: true, protection: inventoryClaimed, complete: false, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && !unresRet.dispute.RequireConflict)
	wrRet, ok := (inventoryInput{owner: retO, report: peerRet, observed: true, protection: inventoryWritable, complete: false, now: now}).decide().(*inventoryChange)
	require.True(t, ok && !wrRet.placement.untrustedPositive && !wrRet.placement.ConflictOwnersUnknown)

	// 1b. Attached retired incumbent + bound pending attempt does not synthesize RequireConflict on peer retention.
	attRec := Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 5}
	retAttO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: attRec, capability: lifecycleCapability{backend: "backend-a", id: id1, retired: true, principal: p, attemptBackend: "backend-a", attemptID: id2}}
	unresRetAtt, ok := (inventoryInput{owner: retAttO, report: peerRet, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && !unresRetAtt.dispute.RequireConflict)

	// 1c. Already-withdrawn confirmed owner (named or storage-only) + new peer under maintenance does not synthesize RequireConflict.
	for _, cap := range []lifecycleCapability{
		{backend: "backend-a", id: id1, quarantined: true, principal: p},
		{quarantined: true, localStorage: pinA, restoreWithdrawn: true},
	} {
		wO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: retRec, capability: cap}
		fencedW, ok := (inventoryInput{owner: wO, report: peerRet, observed: true, protection: inventoryMaintenancePending, complete: true, now: now}).decide().(inventoryFenced)
		require.True(t, ok && !fencedW.dispute.RequireConflict)
	}
	// Unconflicted detached storage-only & pinned-attempt owners encountering a new peer also avoid RequireConflict.
	detStorO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: Placement{revision: 4}, capability: lifecycleCapability{quarantined: true, localStorage: pinA}}
	fencedDS, ok := (inventoryInput{owner: detStorO, report: peerRet, observed: true, protection: inventoryMaintenancePending, complete: true, now: now}).decide().(inventoryFenced)
	require.True(t, ok && !fencedDS.dispute.RequireConflict)
	pinAttO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: attRec, capability: lifecycleCapability{backend: "backend-a", id: id1, principal: p, quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2}}
	unresPA, ok := (inventoryInput{owner: pinAttO, report: peerRet, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && !unresPA.dispute.RequireConflict)

	// 2. Deferred disputeTenant on an existing multi-backend conflict is preserved when incumbent is silent and already-recorded peer reports.
	confRec := Placement{Backend: "backend-a", Conflict: true, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 6}
	confO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: confRec, capability: lifecycleCapability{backend: "backend-a", id: id1}}
	priorTen := inventoryDispute{Revision: 6, Backends: []string{"backend-a"}, RestrictTenant: req.Tenant()}
	peerOnly := inventoryReport{kind: provisionReport, name: "backend-b", reporters: []string{"backend-b"}, sole: true, storageID: testBackendStorageID("backend-b"), generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2}, principal: p}
	fencedPeer, ok := (inventoryInput{owner: confO, report: peerOnly, prior: priorTen, observed: true, protection: inventoryMaintenancePending, complete: false, now: now}).decide().(inventoryFenced)
	require.True(t, ok && !fencedPeer.dispute.RequireConflict && fencedPeer.dispute.RestrictTenant == req.Tenant() && len(fencedPeer.dispute.Backends) == 1 && fencedPeer.dispute.Backends[0] == "backend-a")
	unresPeer, ok := (inventoryInput{owner: confO, report: peerOnly, prior: priorTen, observed: true, protection: inventoryClaimed, complete: false, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && !unresPeer.dispute.RequireConflict && unresPeer.dispute.RestrictTenant == req.Tenant())
	// A third uncovered backend still refutes and escalates to RequireConflict.
	thirdPeer := inventoryReport{kind: provisionReport, name: "backend-c", reporters: []string{"backend-c"}, sole: true, storageID: testBackendStorageID("backend-c"), generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2}, principal: p}
	fencedThird, ok := (inventoryInput{owner: confO, report: thirdPeer, prior: priorTen, observed: true, protection: inventoryMaintenancePending, complete: false, now: now}).decide().(inventoryFenced)
	require.True(t, ok && fencedThird.dispute.RequireConflict)
}

func TestR49PolicyStorageOnlyBindingAndHeldAttemptWritableBarriers(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t) // tenant-test
	op1, op2 := requireOperationID(t, "9996"), requireOperationID(t, "9997")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	p := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}

	// 1. Storage-only owners pass lifecycleBindingProblem (idle, cross-backend attempt, withdrawn) without qualifying for pinnedRetention.
	storIdle := lifecycleCapability{quarantined: true, localStorage: pinA, localTenant: "tenant-old"}
	require.Empty(t, lifecycleBindingProblem(Placement{Backend: "backend-a", revision: 3}, storIdle))
	require.False(t, storIdle.pinnedRetention(Placement{Backend: "backend-a", revision: 3}, p.providerUUID, pinA))
	storWithdrawn := lifecycleCapability{quarantined: true, localStorage: pinA, localTenant: "tenant-old", restoreWithdrawn: true}
	require.Empty(t, lifecycleBindingProblem(Placement{Backend: "backend-a", revision: 3}, storWithdrawn))
	storCross := lifecycleCapability{quarantined: true, localStorage: pinA, localTenant: "tenant-old", attemptBackend: "backend-b", attemptID: id2}
	crossRec := Placement{Backend: "backend-a", Attempt: "backend-b", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), Conflict: true, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 4}
	require.Empty(t, lifecycleBindingProblem(crossRec, storCross))
	crossO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: crossRec, capability: storCross}
	peerRet := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a", "backend-b"}, storageID: pinA}
	unresCross, ok := (inventoryInput{owner: crossO, report: peerRet, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && !unresCross.dispute.RequireConflict)

	// 2. inventoryWritable on a reversibly held unsettled attempt keeps barriers when !releasesHold (partial outage, omitted principal, retention).
	heldAtt := Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 5}
	attOnlyO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: heldAtt, capability: lifecycleCapability{attemptBackend: "backend-a", attemptID: id2}}
	partialTyped := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2}, principal: p}
	uPartial, ok := (inventoryInput{owner: attOnlyO, report: partialTyped, observed: true, protection: inventoryWritable, complete: false, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && uPartial.barrier == unaccountedPositive)
	omitPrin := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2}}
	uOmit, ok := (inventoryInput{owner: attOnlyO, report: omitPrin, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && uOmit.barrier == identifiedAttempt)
	soleRet := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA}
	uRet, ok := (inventoryInput{owner: attOnlyO, report: soleRet, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && uRet.barrier == identifiedAttempt)
	unboundO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: heldAtt, capability: lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-a", attemptID: id2}}
	wRet, ok := (inventoryInput{owner: unboundO, report: soleRet, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && wRet.keepPositive == unaccountedPositive && wRet.lifecycle != nil && wRet.lifecycle.quarantined)

	// 3. Attempt-only multi-peer retention under inventoryWritable sets untrustedPositive hold (matching independentSurvivor).
	peerAttRec := Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), Conflict: true, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 6}
	peerAttO := inventoryOwner{lease: lease, providerUUID: p.providerUUID, exists: true, hasCapability: true, record: peerAttRec, capability: lifecycleCapability{attemptBackend: "backend-a", attemptID: id2}}
	chPeerAtt, ok := (inventoryInput{owner: peerAttO, report: peerRet, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && chPeerAtt.placement.untrustedPositive && !chPeerAtt.placement.ConflictOwnersUnknown)

	// 4. First-discovery storage-only owner preserves localStorage, localTenant, and localRoute across Store reopen and follow-up sweep.
	f := newR5SweepFixture(t)
	f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-old", ProviderUUID: freshTestProviderUUID}}, nil, nil)
	dbPath := f.store.db.Path()
	require.NoError(t, f.store.Close())
	reopened, err := OpenStore(dbPath, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	cReopen := reopened.lifecycleCache[lease]
	require.True(t, cReopen.quarantined && cReopen.localStorage == pinA && cReopen.localTenant == "tenant-old" && !cReopen.needsPersistence)
	_, route := reopened.restoreRouteLocked(lease)
	require.Equal(t, routeLocal, route)
}

func TestR50PolicyContradictionPreservesRestrictTenantAndHeldAttemptHoldBarriers(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t) // tenant-test
	op1, op2 := requireOperationID(t, "9998"), requireOperationID(t, "9999")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	pNew := runtimePrincipal{tenant: "tenant-new", providerUUID: req.ProviderUUID()}

	// 1. Deferred RestrictTenant survives cross-tenant contradiction on writable, protected, and RequireConflict-escalated sweeps.
	rec := Placement{Backend: "backend-a", revision: 4}
	o := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: rec, capability: lifecycleCapability{backend: "backend-a", id: id1}}
	prior := inventoryDispute{Revision: 4, Backends: []string{"backend-a"}, RestrictTenant: "tenant-old"}
	badProv := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, principal: pNew}
	// Variant A: writable sweep commits quarantine while preserving tenant-old so Sweep 3 cannot stamp tenant-new.
	wrCh, ok := (inventoryInput{owner: o, report: badProv, prior: prior, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && wrCh.lifecycle != nil && wrCh.lifecycle.quarantined && wrCh.lifecycle.localTenant == "tenant-old")
	oAfter := o
	oAfter.capability = *wrCh.lifecycle
	sweep3, ok := (inventoryInput{owner: oAfter, report: badProv, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && sweep3.lifecycle != nil && sweep3.lifecycle.localTenant == "tenant-old")
	// Variant B: protected sweep preserves Refuted + RestrictTenant: tenant-old, then silence commits tenant-old.
	protU, ok := (inventoryInput{owner: o, report: badProv, prior: prior, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && protU.dispute.Refuted && protU.dispute.RestrictTenant == "tenant-old" && !protU.dispute.narrowsOnly())
	silCh, ok := (inventoryInput{owner: o, report: inventoryReport{kind: noReport}, prior: protU.dispute, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && silCh.lifecycle != nil && silCh.lifecycle.quarantined && silCh.lifecycle.localTenant == "tenant-old")
	// RequireConflict escalation in deferDispute (peer conflict) also preserves RestrictTenant: tenant-old.
	peerProv := badProv
	peerProv.reporters, peerProv.sole, peerProv.principal = []string{"backend-a", "backend-b"}, false, runtimePrincipal{tenant: "tenant-old", providerUUID: req.ProviderUUID()}
	escU, ok := (inventoryInput{owner: o, report: peerProv, prior: prior, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && escU.dispute.RequireConflict && escU.dispute.RestrictTenant == "tenant-old")
	escCh, ok := (inventoryInput{owner: o, report: inventoryReport{kind: noReport}, prior: escU.dispute, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && escCh.placement.ConflictOwnersUnknown && escCh.lifecycle != nil && escCh.lifecycle.localTenant == "tenant-old")

	// 2. Resolvable hold on an unsettled attempt keeps per-lease barrier on repeated hold() no-ops
	// (identifiedAttempt on complete sweeps so siblings progress; unaccountedPositive on partial sweeps).
	for _, be := range []string{"backend-a", ""} {
		heldAtt := Placement{Backend: be, Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 5}
		attO := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: heldAtt, capability: lifecycleCapability{attemptBackend: "backend-a", attemptID: id2}}
		for _, rep := range []inventoryReport{
			{kind: unpairedProvisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA},
			{kind: overlapReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA},
			{kind: unpairedRetentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA},
			{kind: rejectedReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA},
			{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, storageID: pinA},
		} {
			for _, prot := range []inventoryProtection{inventoryWritable, inventoryOperationActive} {
				if prot == inventoryOperationActive && rep.kind == rejectedReport {
					continue
				}
				complete := rep.kind != retentionReport
				in := inventoryInput{owner: attO, report: rep, observed: true, protection: prot, complete: complete, now: now}
				batch := inventoryBatch{result: projectionResult{Fenced: make(map[string]struct{}), unresolvedPositives: make(map[string]struct{})}}
				require.NoError(t, batch.stage(in))
				require.Contains(t, batch.result.unresolvedPositives, lease)
				require.Equal(t, !complete, batch.requiresRecovery)
			}
		}
	}
}

func TestR51PolicyDeferredWithdrawRestoreHoldAndRepresentation(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t) // tenant-test
	op1, op2 := requireOperationID(t, "19990"), requireOperationID(t, "19991")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	pOld := runtimePrincipal{tenant: "tenant-old", providerUUID: req.ProviderUUID()}
	pNew := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}
	heldRec := Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 7}
	priorW := inventoryDispute{Revision: 7, Backends: []string{"backend-a"}, WithdrawRestore: true}
	oldRet := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: pOld}
	oldProv := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, principal: pOld}
	newProv := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2}, principal: pNew}

	// Live and pinned incumbents with prior WithdrawRestore must keep the reversible hold and unaccountedPositive barrier
	// on bound retention (complete or partial) and incumbent provision, while exact Typed(op2) promotion still lifts cleanly.
	for _, cap := range []lifecycleCapability{
		{backend: "backend-a", id: id1, principal: pOld, attemptBackend: "backend-a", attemptID: id2},
		{backend: "backend-a", id: id1, principal: pOld, quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2},
	} {
		o := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: heldRec, capability: cap}
		for _, complete := range []bool{true, false} {
			ch, ok := (inventoryInput{owner: o, report: oldRet, prior: priorW, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: complete, now: now}).decide().(*inventoryChange)
			require.True(t, ok && ch.placement.Conflict && ch.keepPositive == unaccountedPositive && ch.lifecycle != nil && ch.lifecycle.quarantined && !ch.lifecycle.hasRestorePin())
		}
		if cap.usable() {
			ch, ok := (inventoryInput{owner: o, report: oldProv, prior: priorW, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision}, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
			require.True(t, ok && ch.placement.Conflict && ch.keepPositive == unaccountedPositive && ch.lifecycle != nil && ch.lifecycle.quarantined)
			// Under inventoryOperationActive, represented() must be false when prior.WithdrawRestore is set, preserving keepPositive.
			actCh, ok := (inventoryInput{owner: o, report: oldProv, prior: priorW, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision}, protection: inventoryOperationActive, complete: true, now: now}).decide().(*inventoryChange)
			require.True(t, ok && actCh.keepPositive == unaccountedPositive && actCh.lifecycle != nil && actCh.lifecycle.quarantined)
			// Exact Typed(op2) promotion still lifts hold and promotes usable id2.
			promo, ok := (inventoryInput{owner: o, report: newProv, prior: priorW, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision}, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
			require.True(t, ok && !promo.placement.Conflict && promo.placement.Attempt == "" && promo.lifecycle != nil && promo.lifecycle.usable() && promo.lifecycle.id == id2)
		}
	}
	// Cross-backend pending attempt on held unbound incumbent must not lift hold via boundAttemptRetention on anonymous retention.
	crossHeld := heldRec
	crossHeld.Attempt = "backend-b"
	crossO := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: crossHeld, capability: lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-b", attemptID: id2}}
	anonRet := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA}
	uCross, ok := (inventoryInput{owner: crossO, report: anonRet, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && uCross.barrier == identifiedAttempt)
}

func TestR55PolicyDetachedBoundIncumbentAttemptRetentionPinAndHold(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t)
	op1, op2 := requireOperationID(t, "19998"), requireOperationID(t, "19999")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	pOld := runtimePrincipal{tenant: "tenant-old", providerUUID: req.ProviderUUID()}
	retSole := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: pOld}
	retPart := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, storageID: pinA, principal: pOld}
	rec := Placement{Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 19}
	o := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: rec, capability: lifecycleCapability{backend: "backend-a", id: id1, principal: pOld, attemptBackend: "backend-a", attemptID: id2}}
	// Direct complete sole retention pins localStorage on detached live bound incumbent with same-backend attempt.
	pinCh, ok := (inventoryInput{owner: o, report: retSole, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && !pinCh.placement.Conflict && pinCh.placement.Backend == "backend-a" && pinCh.placement.Attempt == "backend-a" && pinCh.lifecycle.matchesRestorePin(pinA))
	// Partial sweep places hold; partial sole sweep keeps detached hold; complete sole sweep lifts hold and pins localStorage.
	hCh, ok := (inventoryInput{owner: o, report: retPart, observed: true, protection: inventoryWritable, now: now}).decide().(*inventoryChange)
	require.True(t, ok && hCh.placement.CanResolveUntrustedPositive("backend-a") && hCh.placement.Backend == "")
	heldO := o
	heldO.record = hCh.placement
	require.False(t, heldO.releasesHold(heldO.assess(retSole, ""), false, false))
	pStay, ok := (inventoryInput{owner: heldO, report: retSole, observed: true, protection: inventoryWritable, now: now}).decide().(*inventoryChange)
	require.True(t, ok && pStay.placement.Conflict && pStay.placement.Backend == "")
	liftCh, ok := (inventoryInput{owner: heldO, report: retSole, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && !liftCh.placement.Conflict && liftCh.placement.Backend == "backend-a" && liftCh.lifecycle.matchesRestorePin(pinA))
}
