package placement

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

type r5SweepFixture struct {
	store       *Store
	coordinator *OperationCoordinator
	reconciler  *ReconciliationCoordinator
	backendA    *unrecordedPositiveInventoryBackend
	backendB    *unrecordedPositiveInventoryBackend
}

func newR5SweepFixture(t *testing.T) *r5SweepFixture {
	t.Helper()
	store := newTestStore(t, WithCallbackRouteFactory(testCallbackRoutes(t)))
	requireAdmissionBaseline(t, store, "backend-a", "backend-b")
	return bindR5SweepFixture(t, store)
}

func bindR5SweepFixture(t *testing.T, store *Store) *r5SweepFixture {
	t.Helper()
	base, err := NewOperationCoordinator(store, operation.NewRegistryWithCountObserver(nil))
	require.NoError(t, err)
	clientA := &unrecordedPositiveInventoryBackend{
		executionTestBackend: &executionTestBackend{name: "backend-a"},
		storageID:            testBackendStorageID("backend-a"),
	}
	clientB := &unrecordedPositiveInventoryBackend{
		executionTestBackend: &executionTestBackend{name: "backend-b"},
		storageID:            testBackendStorageID("backend-b"),
	}
	execution := bindExecutionForTest(t, base, newExecutionTestRuntime(clientA, clientB))
	reconciler, err := reconciliationCoordinatorWithReaderForTest(
		t, execution, &reconciliationSweepReader{},
	)
	require.NoError(t, err)
	return &r5SweepFixture{
		store:       store,
		coordinator: base,
		reconciler:  reconciler,
		backendA:    clientA,
		backendB:    clientB,
	}
}

func (f *r5SweepFixture) projectFull(
	t *testing.T,
	provA []backend.ProvisionInfo, retA []backend.RetainedLease,
	provB []backend.ProvisionInfo, retB []backend.RetainedLease,
) {
	t.Helper()
	f.backendA.provisions, f.backendA.retentions = provA, retA
	f.backendB.provisions, f.backendB.retentions = provB, retB
	sweep, err := f.reconciler.BeginSweep()
	require.NoError(t, err)
	defer sweep.End()
	pA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
	require.NoError(t, err)
	rA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
	require.NoError(t, err)
	_, err = sweep.RecordBackendInventory(pA, rA)
	require.NoError(t, err)
	pB, err := sweep.CollectProvisionInventory(t.Context(), "backend-b")
	require.NoError(t, err)
	rB, err := sweep.CollectRetentionInventory(t.Context(), "backend-b")
	require.NoError(t, err)
	_, err = sweep.RecordBackendInventory(pB, rB)
	require.NoError(t, err)
	require.NoError(t, sweep.SealInventory())
	_, err = sweep.Project()
	require.NoError(t, err)
}

func TestDeferredRestrictTenantContradictedByPartialPrincipalOrOverlap(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440624"

	for _, scenario := range []string{"partial principal", "pinned overlap", "matching partial principal"} {
		t.Run(scenario, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			projectInventoryForTest(t, s, InventoryProjection{
				complete:   true,
				Placements: map[string]string{lease: "backend-a"},
				lifecycles: map[string]LifecycleObservation{
					lease: {Kind: LifecycleObservationLegacy},
				},
			})
			require.Equal(t, StateConfirmed, s.Lookup(lease).State())
			require.Empty(t, s.lifecycleCache[lease].localTenant)
			require.False(t, s.lifecycleCache[lease].principal.valid())

			// Hold a restore claim so Sweep 1 defers RestrictTenant="tenant-a".
			claim, err := s.reserveRestoreSource(lease)
			require.NoError(t, err)
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              "tenant-a",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
			}}, nil, nil, nil)

			require.Equal(t, "tenant-a", s.inventoryDisputes[lease].RestrictTenant)
			require.Empty(t, s.lifecycleCache[lease].localTenant)
			require.True(t, s.releaseRestoreSource(claim))

			// Sweep 2 reports contradictory partial principal, pinned overlap, or matching partial principal.
			switch scenario {
			case "partial principal":
				f.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID:           lease,
					BackendName:         "backend-a",
					Tenant:              "tenant-b",
					ProviderUUID:        "",
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
				}}, nil, nil, nil)
			case "pinned overlap":
				f.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID:           lease,
					BackendName:         "backend-a",
					Tenant:              "tenant-b",
					ProviderUUID:        freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
				}}, []backend.RetainedLease{{
					LeaseUUID:    lease,
					Tenant:       "tenant-b",
					ProviderUUID: freshTestProviderUUID,
				}}, nil, nil)
			case "matching partial principal":
				f.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID:           lease,
					BackendName:         "backend-a",
					Tenant:              "tenant-a",
					ProviderUUID:        "",
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
				}}, nil, nil, nil)
			}

			require.Empty(t, s.inventoryDisputes)
			switch scenario {
			case "partial principal":
				require.True(t, s.lifecycleCache[lease].quarantined)
				require.False(t, s.CurrentLifecycle(lease).Authorized())
				// A subsequent matching tenant-a report cannot revive lifecycle authority.
				f.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID:           lease,
					BackendName:         "backend-a",
					Tenant:              "tenant-a",
					ProviderUUID:        freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
				}}, nil, nil, nil)
				require.True(t, s.lifecycleCache[lease].quarantined)
				require.False(t, s.CurrentLifecycle(lease).Authorized())
			case "pinned overlap":
				got := s.Lookup(lease)
				require.Equal(t, StateUnusable, got.State())
				require.True(t, got.Conflict)
				require.True(t, got.ConflictOwnersUnknown)
				require.False(t, got.untrustedPositive)
				require.True(t, s.lifecycleCache[lease].quarantined)
			case "matching partial principal":
				got := s.Lookup(lease)
				require.Equal(t, StateUnusable, got.State())
				require.True(t, got.Conflict)
				require.True(t, got.untrustedPositive)
				require.False(t, s.lifecycleCache[lease].quarantined)
				require.Equal(t, "tenant-a", s.lifecycleCache[lease].localTenant)
			}
		})
	}
}

func TestRejectedReportFromForeignBackendPersistsDispute(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440625"
	idB := testBackendStorageID("backend-b")

	t.Run("claimed owner preserves cross-backend dispute after foreign silence", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		projectInventoryForTest(t, s, InventoryProjection{
			complete:   true,
			Placements: map[string]string{lease: "backend-a"},
			lifecycles: map[string]LifecycleObservation{
				lease: {Kind: LifecycleObservationLegacy},
			},
		})
		claim, err := s.reserveRestoreSource(lease)
		require.NoError(t, err)

		// backend-a unreachable; backend-b reports provision without retention (rejectedReport).
		sweep1, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep1.RecordProvision("backend-b", idB, []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-b",
			Tenant:              "tenant-a",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
		}}))
		require.NoError(t, sweep1.SealInventory())
		_, err = sweep1.Project()
		require.NoError(t, err)
		sweep1.End()

		require.Equal(t, []string{"backend-a", "backend-b"}, s.inventoryDisputes[lease].Backends)
		require.True(t, s.releaseRestoreSource(claim))

		// Later complete sweep where backend-b is silent must commit the ["backend-a", "backend-b"] conflict.
		f.projectFull(t, nil, nil, nil, nil)

		got := s.Lookup(lease)
		require.Equal(t, StateUnusable, got.State())
		require.True(t, got.Conflict)
		require.False(t, got.untrustedPositive)
		require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
	})

	t.Run("maintenance pending fences locally and disputes owner", func(t *testing.T) {
		s := newTestStore(t, WithCallbackRouteFactory(testCallbackRoutes(t)))
		requireAdmissionBaseline(t, s, "backend-a", "backend-b")
		attempt := requireTypedAttempt(t, s, maintenanceLease, "backend-a", requireOperationID(t, "6249"))
		applied, err := confirmAttemptForTest(s, attempt)
		require.NoError(t, err)
		require.True(t, applied)
		base, err := s.BindOperationCoordinator(nil)
		require.NoError(t, err)
		execution := bindExecutionForTest(t, base, newExecutionTestRuntime(
			&executionTestBackend{name: "backend-a"},
			&executionTestBackend{name: "backend-b"},
		))
		setProviderControlPlaneForTest(t, execution, maintenanceActiveLeaseReader())
		authority, err := execution.MaintenanceCoordinator(nil)
		require.NoError(t, err)
		claim, _ := admitMaintenanceForTest(t, authority)

		rec, err := execution.ReconciliationCoordinator(nil, nil)
		require.NoError(t, err)
		sweep, err := rec.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep.RecordProvision("backend-b", idB, []backend.ProvisionInfo{{
			LeaseUUID:    maintenanceLease,
			BackendName:  "backend-b",
			Tenant:       "tenant-test",
			ProviderUUID: freshTestProviderUUID,
		}}))
		require.NoError(t, sweep.SealInventory())
		projected, err := sweep.Project()
		require.NoError(t, err)
		sweep.End()

		require.True(t, projected.fenced(maintenanceLease))
		require.Equal(t, []string{"backend-a", "backend-b"}, s.inventoryDisputes[maintenanceLease].Backends)
		replay := authority.reauthorizeMaintenanceCommand(t.Context(), claim)
		require.ErrorIs(t, replay.Err(), errDisputedMaintenanceOwner)
	})

	t.Run("writable owner escalates immediately to hard conflict", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		projectInventoryForTest(t, s, InventoryProjection{
			complete:   true,
			Placements: map[string]string{lease: "backend-a"},
			lifecycles: map[string]LifecycleObservation{
				lease: {Kind: LifecycleObservationLegacy},
			},
		})
		sweep, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep.RecordProvision("backend-b", idB, []backend.ProvisionInfo{{
			LeaseUUID:    lease,
			BackendName:  "backend-b",
			Tenant:       "tenant-a",
			ProviderUUID: freshTestProviderUUID,
		}}))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()

		got := s.Lookup(lease)
		require.Equal(t, StateUnusable, got.State())
		require.True(t, got.Conflict)
		require.False(t, got.untrustedPositive)
		require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
	})
}

func TestUnusableOrUnknownLifecycleObservationCannotLiftHold(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440626"
	idA := testBackendStorageID("backend-a")

	f := newR5SweepFixture(t)
	s := f.store

	// Seed an anonymous storage-pinned owner via retention-only complete sweep.
	projectRetentionOnlyInventoryForTest(t, s, lease, "backend-a")
	require.Equal(t, StateConfirmed, s.Lookup(lease).State())
	require.Empty(t, s.lifecycleCache[lease].backend)
	require.Equal(t, idA, s.lifecycleCache[lease].localStorage)
	require.Empty(t, s.lifecycleCache[lease].localTenant)

	// Place under an untrustedPositive hold.
	projectInventoryForTest(t, s, InventoryProjection{
		UntrustedPositives: map[string][]string{lease: {"backend-a"}},
	})
	require.True(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))

	// Complete sweep with LifecycleGenerationUnusable must NOT lift the hold or set localTenant.
	f.projectFull(t, []backend.ProvisionInfo{{
		LeaseUUID:           lease,
		BackendName:         "backend-a",
		Tenant:              "tenant-a",
		ProviderUUID:        freshTestProviderUUID,
		LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationUnusable},
	}}, nil, nil, nil)

	got := s.Lookup(lease)
	require.Equal(t, StateUnusable, got.State())
	require.True(t, got.Conflict)
	require.True(t, got.untrustedPositive)
	require.Empty(t, s.lifecycleCache[lease].localTenant)
	_, err := s.reserveRestoreSource(lease)
	require.ErrorIs(t, err, ErrRestoreSourceUnavailable)

	// Unknown enum Kind must also reject in both compareProvision and compareAttemptOwner (!marked).
	owner := inventoryOwner{
		lease:        lease,
		providerUUID: freshTestProviderUUID,
		record:       Placement{Backend: "backend-a", Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}},
		capability:   lifecycleCapability{quarantined: true, localStorage: idA},
	}
	unknownGen := LifecycleObservation{Kind: LifecycleObservationKind(99)}
	report := inventoryReport{
		kind:       provisionReport,
		name:       "backend-a",
		reporters:  []string{"backend-a"},
		sole:       true,
		generation: unknownGen,
		principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
	}
	require.Equal(t, ownerRejected, owner.assess(report, "").identity)

	owner.record.Attempt = "backend-a"
	owner.record.attemptOperationID = requireOperationID(t, "6245")
	owner.record.attemptRequestSnapshot = testBackendRequestSnapshot(t)
	report.principal = runtimePrincipal{
		tenant:       owner.record.attemptRequestSnapshot.Tenant(),
		providerUUID: owner.record.attemptRequestSnapshot.ProviderUUID(),
	}
	require.Equal(t, ownerRejected, owner.assess(report, "").identity)
}

func TestDetachedOwnerContradictionDuringActiveOperationIsNotDropped(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440627"
	id1 := lifecycleIDFromOperation(t, requireOperationID(t, "6246"))
	id2 := lifecycleIDFromOperation(t, requireOperationID(t, "6247"))

	for _, scenario := range []string{"foreign backend", "same backend wrong generation"} {
		t.Run(scenario, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store

			// Seed confirmed owner then delete placement row to leave a detached usable capability.
			projectInventoryForTest(t, s, InventoryProjection{
				complete:   true,
				Placements: map[string]string{lease: "backend-a"},
				lifecycles: map[string]LifecycleObservation{
					lease: {Kind: LifecycleObservationTyped, ID: id1},
				},
			})
			deleted, err := s.deleteRecord(s.Lookup(lease).RecordRevision())
			require.NoError(t, err)
			require.True(t, deleted)
			require.Equal(t, StateAbsent, s.Lookup(lease).State())
			require.True(t, s.lifecycleCache[lease].usable())
			require.Equal(t, "backend-a", s.lifecycleCache[lease].backend)

			// Hold an in-flight lease claim during Sweep 1 while placement row is absent.
			leaseClaim := f.coordinator.operations.TryClaimLeaseNow(lease)
			require.True(t, leaseClaim.Acquired())

			sweep1, err := f.reconciler.BeginSweep()
			require.NoError(t, err)
			require.True(t, sweep1.WasInFlight(lease))
			switch scenario {
			case "foreign backend":
				f.backendA.provisions, f.backendA.retentions = nil, nil
				f.backendB.provisions = []backend.ProvisionInfo{{
					LeaseUUID:           lease,
					BackendName:         "backend-b",
					Tenant:              "tenant-a",
					ProviderUUID:        freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id2.String()},
				}}
				f.backendB.retentions = nil
			case "same backend wrong generation":
				f.backendA.provisions = []backend.ProvisionInfo{{
					LeaseUUID:           lease,
					BackendName:         "backend-a",
					Tenant:              "tenant-a",
					ProviderUUID:        freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id2.String()},
				}}
				f.backendA.retentions = nil
				f.backendB.provisions, f.backendB.retentions = nil, nil
			}
			pA, err := sweep1.CollectProvisionInventory(t.Context(), "backend-a")
			require.NoError(t, err)
			rA, err := sweep1.CollectRetentionInventory(t.Context(), "backend-a")
			require.NoError(t, err)
			_, err = sweep1.RecordBackendInventory(pA, rA)
			require.NoError(t, err)
			pB, err := sweep1.CollectProvisionInventory(t.Context(), "backend-b")
			require.NoError(t, err)
			rB, err := sweep1.CollectRetentionInventory(t.Context(), "backend-b")
			require.NoError(t, err)
			_, err = sweep1.RecordBackendInventory(pB, rB)
			require.NoError(t, err)
			require.NoError(t, sweep1.SealInventory())
			_, err = sweep1.Project()
			require.NoError(t, err)
			sweep1.End()

			require.True(t, f.coordinator.operations.ReleaseLease(leaseClaim.Claim()))

			// Follow-up silent sweep must NOT erase the contradiction.
			f.projectFull(t, nil, nil, nil, nil)

			got := s.Lookup(lease)
			require.Equal(t, StateUnusable, got.State())
			require.True(t, got.Conflict)
			require.False(t, got.untrustedPositive)
			if scenario == "foreign backend" {
				require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
			} else {
				require.True(t, got.ConflictOwnersUnknown)
				require.True(t, s.lifecycleCache[lease].quarantined)
			}
			require.False(t, s.CurrentLifecycle(lease).Authorized())
		})
	}
}

func TestReconcileDisputeBenignTenantNarrowingDoesNotIncludeAttemptBackend(t *testing.T) {
	owner := inventoryOwner{
		lease:        "550e8400-e29b-41d4-a716-446655440628",
		providerUUID: freshTestProviderUUID,
		record: Placement{
			Backend:  "backend-a",
			Attempt:  "backend-b",
			revision: 5,
		},
		capability: lifecycleCapability{backend: "backend-a"},
	}
	report := inventoryReport{
		kind:       provisionReport,
		name:       "backend-a",
		reporters:  []string{"backend-a"},
		generation: LifecycleObservation{Kind: LifecycleObservationLegacy},
		principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
	}
	got := owner.reconcileDispute(inventoryDispute{}, owner.assess(report, ""))
	require.Equal(t, uint64(5), got.Revision)
	require.Equal(t, []string{"backend-a"}, got.Backends)
	require.Equal(t, "tenant-a", got.RestrictTenant)
	require.False(t, got.RequireConflict)

	decision := (inventoryInput{
		owner:      owner,
		report:     report,
		protection: inventoryWritable,
		complete:   true,
		now:        time.Now(),
	}).decide()
	change, ok := decision.(*inventoryChange)
	require.True(t, ok)
	require.False(t, change.placement.Conflict)
	require.NotNil(t, change.lifecycle)
	require.Equal(t, "tenant-a", change.lifecycle.localTenant)
}

func TestR52PolicyCrossBackendPartialAttemptAndWithdrawnHoldRelease(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA, pinB := testBackendStorageID("backend-a"), testBackendStorageID("backend-b")
	req := testBackendRequestSnapshot(t)
	op1, op2 := requireOperationID(t, "19992"), requireOperationID(t, "19993")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	pOld := runtimePrincipal{tenant: "tenant-old", providerUUID: req.ProviderUUID()}
	pNew := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}

	// 1. Cross-backend pending attempt on B defers promotion on partial sweeps (!sole) while A owns detached/attached incumbent.
	provB := inventoryReport{kind: provisionReport, name: "backend-b", reporters: []string{"backend-b"}, storageID: pinB, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2}, principal: pNew}
	provBSole := provB
	provBSole.sole = true
	for _, tc := range []struct {
		be            string
		retired, held bool
	}{{"", false, false}, {"", true, false}, {"", false, true}, {"backend-a", false, false}} {
		rec := Placement{Backend: tc.be, Attempt: "backend-b", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 9}
		if tc.held {
			rec.Conflict, rec.untrustedPositive, rec.ConflictBackends = true, true, []string{"backend-b"}
		}
		o := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: rec, capability: lifecycleCapability{backend: "backend-a", id: id1, principal: pOld, retired: tc.retired, attemptBackend: "backend-b", attemptID: id2}}
		u, ok := (inventoryInput{owner: o, report: provB, observed: true, only: inventoryPositiveObservation{backendName: "backend-b", class: inventoryPositiveProvision}, protection: inventoryWritable, now: now}).decide().(inventoryUnresolved)
		require.True(t, ok && u.barrier == unaccountedPositive)
		pr, ok := (inventoryInput{owner: o, report: provBSole, observed: true, only: inventoryPositiveObservation{backendName: "backend-b", class: inventoryPositiveProvision}, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
		require.True(t, ok && pr.placement.Backend == "backend-b" && pr.placement.Attempt == "" && !pr.placement.Conflict && pr.lifecycle.id == id2 && !pr.lifecycle.retired)
	}
	// Attached cross-backend owner on A with attempt on B holds on Unknown generation from B.
	attCross := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: Placement{Backend: "backend-a", Attempt: "backend-b", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 9}, capability: lifecycleCapability{backend: "backend-a", id: id1, principal: pOld, attemptBackend: "backend-b", attemptID: id2}}
	hCh, ok := (inventoryInput{owner: attCross, report: inventoryReport{kind: provisionReport, name: "backend-b", reporters: []string{"backend-b"}, sole: true, storageID: pinB, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}}, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && hCh.placement.Conflict && hCh.placement.Backend == "backend-a")

	// 2. releasesHold keeps reversible hold on provisionReport for withdrawn/quarantined and pinned-retention named owners.
	heldA := Placement{Backend: "backend-a", Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 11}
	liveA := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: heldA, capability: lifecycleCapability{backend: "backend-a", id: id1, principal: pOld}}
	badP := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2}, principal: pOld}
	goodP := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, principal: pOld}
	dCh, ok := (inventoryInput{owner: liveA, report: badP, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && dCh.placement.CanResolveUntrustedPositive("backend-a") && dCh.lifecycle.quarantined)
	wA := liveA
	wA.record, wA.capability = dCh.placement, *dCh.lifecycle
	_, pres := (inventoryInput{owner: wA, report: goodP, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(inventoryPreserved)
	require.True(t, pres)
	pinO := liveA
	pinO.capability = lifecycleCapability{backend: "backend-a", id: id1, principal: pOld, quarantined: true, localStorage: pinA}
	_, pres = (inventoryInput{owner: pinO, report: goodP, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(inventoryPreserved)
	require.True(t, pres)
	retA := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, principal: pOld}
	_, pres = (inventoryInput{owner: pinO, report: retA, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(inventoryPreserved)
	require.True(t, pres)
	retA.storageID = pinA
	rCh, ok := (inventoryInput{owner: pinO, report: retA, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && !rCh.placement.Conflict && rCh.retained)

	// 3. Deferred WithdrawRestore on peer-only report sets untrustedPositive symmetrically with preserveSurvivor.
	attA := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 12}, capability: lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-a", attemptID: id2}}
	pCh, ok := (inventoryInput{owner: attA, report: inventoryReport{kind: provisionReport, name: "backend-b", reporters: []string{"backend-b"}, sole: true, storageID: pinB, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2}, principal: pOld}, prior: inventoryDispute{Revision: 12, Backends: []string{"backend-a"}, WithdrawRestore: true}, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && pCh.placement.Conflict && pCh.placement.untrustedPositive && pCh.lifecycle.quarantined)
}

func TestR53PolicyBoundAttemptRetentionStoragePin(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t) // tenant-test
	op1, op2 := requireOperationID(t, "19994"), requireOperationID(t, "19995")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	pSame := runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}

	// 1. Pinned-retention incumbent with same-backend pending attempt requires matching storageID in boundAttemptRetention.
	held := Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 13}
	pinCap := lifecycleCapability{backend: "backend-a", id: id1, principal: pSame, quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2}
	o := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: held, capability: pinCap}
	retNoID := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, principal: pSame}
	uComp, ok := (inventoryInput{owner: o, report: retNoID, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && uComp.barrier == identifiedAttempt)
	pHold, ok := (inventoryInput{owner: o, report: retNoID, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: false, now: now}).decide().(*inventoryChange)
	require.True(t, ok && pHold.placement.Conflict && pHold.keepPositive == unaccountedPositive)
	retWithID := retNoID
	retWithID.storageID = pinA
	ch, ok := (inventoryInput{owner: o, report: retWithID, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
	require.True(t, ok && !ch.placement.Conflict && ch.placement.Attempt == "backend-a")
	// Unheld pinned incumbent on partial sole retention without storageID places a hold rather than passing known.
	unheldO := o
	unheldO.record.Conflict, unheldO.record.untrustedPositive, unheldO.record.ConflictBackends = false, false, nil
	hCh, ok := (inventoryInput{owner: unheldO, report: retNoID, observed: true, protection: inventoryWritable, now: now}).decide().(*inventoryChange)
	require.True(t, ok && hCh.placement.Conflict)
	// Cross-backend attempt (Attempt: backend-b) does not pass boundAttemptRetention on backend-a retention.
	crossO := o
	crossO.record.Attempt, crossO.capability.attemptBackend = "backend-b", "backend-b"
	uCross, ok := (inventoryInput{owner: crossO, report: retWithID, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && uCross.barrier == identifiedAttempt)
	// Unbound same-backend attempt does not satisfy boundAttemptRetention and places hold on partial sole anonymous retention.
	unboundO := unheldO
	unboundO.capability = lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-a", attemptID: id2}
	anonRet := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA}
	require.False(t, unboundO.boundAttemptRetention(unboundO.assess(anonRet, "")))
	uHold, ok := (inventoryInput{owner: unboundO, report: anonRet, observed: true, protection: inventoryWritable, now: now}).decide().(*inventoryChange)
	require.True(t, ok && uHold.placement.Conflict && uHold.lifecycle != nil && uHold.lifecycle.quarantined)

	// 2. releasesHold Attempt=="" retention checks lifecycleBindingProblem (storage-only with confirmed opID stays held).
	badBind := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: Placement{Backend: "backend-a", attemptOperationID: op1, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op1), Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 14}, capability: lifecycleCapability{quarantined: true, localStorage: pinA}}
	_, pres := (inventoryInput{owner: badBind, report: retWithID, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(inventoryPreserved)
	require.True(t, pres)
}
