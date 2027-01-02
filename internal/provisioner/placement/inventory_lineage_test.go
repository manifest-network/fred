package placement

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

func holdIdleOwner(t *testing.T, f quarantineReaffirmationFixture) {
	t.Helper()
	const lease = reconciliationSweepLease
	sweep, err := f.reconciliation.BeginSweep()
	require.NoError(t, err)
	defer sweep.End()
	require.NoError(t, sweep.RecordUntrusted("backend-a", []string{lease}))
	require.NoError(t, sweep.SealInventory())
	_, err = sweep.Project()
	require.NoError(t, err)
	require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
}

func TestInventoryDisputePartialPeerCannotHideContradiction(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, prior := range []string{"live", "pinned"} {
		for _, field := range []string{"tenant", "provider", "generation"} {
			t.Run(prior+"/"+field, func(t *testing.T) {
				f := newReaffirmationFixture(t, true).reopen(t)
				if prior == "pinned" {
					projectIdleOwner(t, f, "retention only")
				}
				holdIdleOwner(t, f)
				row := f.row
				switch field {
				case "tenant":
					row.Tenant = "foreign"
				case "provider":
					row.ProviderUUID = "foreign"
				case "generation":
					row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
				}
				sweep := retiredSweep(t, f, "backend-a", &row, false, true)
				projected, err := sweep.Project()
				require.NoError(t, err)
				require.False(t, projected.Complete())
				sweep.End()
				for _, later := range []string{"exact", "retention only"} {
					f = f.reopen(t)
					projectIdleOwner(t, f, later)
					require.False(t, f.store.CurrentLifecycle(lease).Authorized())
					requireRetiredSource(t, f.store, false)
					require.False(t, f.store.lifecycleCache[lease].localStorage.Valid())
				}
			})
		}
	}
}

func TestInventoryDisputeHeldAttemptCannotForgetForeignGeneration(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, kind := range []operation.Kind{operation.KindProvision, operation.KindRestore} {
		for _, scenario := range []string{"wrong generation", "wrong tenant", "wrong provider", "legacy generation"} {
			for _, busy := range []bool{true, false} {
				lane := "in-flight"
				if !busy {
					lane = "idle"
				}
				t.Run(kind.String()+"/"+lane+"/"+scenario, func(t *testing.T) {
					f := newQuarantineReaffirmationFixture(t, false, kind)
					before := f.store.Lookup(lease)
					if busy {
						sweep := f.collect(t, scenario)
						_, err := sweep.Project()
						require.NoError(t, err)
						sweep.End()
						require.Equal(t, before, f.store.Lookup(lease))
						require.ErrorIs(t, f.store.leaseSideEffectError(lease), ErrUnprojectedInventoryPositive)
						exact := f.collect(t, "exact")
						_, err = exact.Project()
						require.NoError(t, err)
						exact.End()
						after := f.store.Lookup(lease)
						require.Equal(t, StateUnusable, after.State())
						require.False(t, after.CanResolveUntrustedPositive("backend-a"))
						require.Equal(t, before.attemptOperationID, after.attemptOperationID)
						require.True(t, f.store.CurrentAdmissionBaseline().Valid())
					} else {
						f = f.reopen(t)
						projectIdleOwner(t, f, scenario)
					}
					f = f.reopen(t)
					projectIdleOwner(t, f, "exact")
					f = f.reopen(t)
					current := f.store.Lookup(lease)
					require.Equal(t, StateUnusable, current.State())
					require.False(t, current.CanResolveUntrustedPositive("backend-a"))
					require.Equal(t, before.Attempt, current.Attempt)
					require.Equal(t, before.attemptOperationID, current.attemptOperationID)
					require.Equal(t, before.attemptRequestSnapshot, current.attemptRequestSnapshot)
					require.False(t, f.store.CurrentLifecycle(lease).Authorized())
					requireRetiredSource(t, f.store, false)
				})
			}
		}
	}
}

func TestInventoryDisputeRetentionOnlySource(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, cause := range []string{"foreign", "foreign paired", "other backend", "other retention"} {
		for _, busy := range []bool{false, true} {
			lane := "idle"
			if busy {
				lane = "reserved"
			}
			t.Run(lane+"/"+cause, func(t *testing.T) {
				f, _ := idleRetiredOwner(t)
				requireDeleteRecord(t, f.store, lease)
				projectIdleOwner(t, f, "retention only")
				f = f.reopen(t)
				requireRetiredSource(t, f.store, true)
				var held *restoreSourceReservation
				if busy {
					var err error
					held, err = f.store.reserveRestoreSource(lease)
					require.NoError(t, err)
				}
				name := "backend-a"
				row := f.row
				reported := &row
				retained := false
				switch cause {
				case "foreign", "foreign paired":
					row.ProviderUUID = "foreign"
					if cause == "foreign paired" {
						retained = true
					}
				default:
					name = "backend-b"
					if cause == "other retention" {
						reported = nil
						retained = true
					}
				}
				sweep := retiredSweep(t, f, name, reported, retained, false)
				_, err := sweep.Project()
				require.NoError(t, err)
				sweep.End()
				if busy {
					f.store.releaseRestoreSource(held)
				}
				f = f.reopen(t)
				projectIdleOwner(t, f, "retention only")
				f = f.reopen(t)
				requireRetiredSource(t, f.store, false)
				current := f.store.Lookup(lease)
				require.True(t, current.Conflict)
				require.False(t, current.CanResolveUntrustedPositive("backend-a"))
				if name == "backend-b" {
					require.Equal(t, []string{"backend-a", "backend-b"}, current.ConflictBackends)
				}
			})
		}
	}
}

func TestInventoryDisputeDetachedPartialPrincipal(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, field := range []string{"tenant", "provider", "wrong generation", "legacy"} {
		t.Run(field, func(t *testing.T) {
			f := newReaffirmationFixture(t, true).reopen(t)
			requireDeleteRecord(t, f.store, lease)
			require.True(t, f.store.lifecycleCache[lease].usable())
			row := f.row
			row.ProviderUUID, row.Tenant = "", "foreign"
			if field == "provider" {
				row.ProviderUUID, row.Tenant = "foreign", ""
			}
			switch field {
			case "wrong generation":
				row = f.row
				row.LifecycleGeneration = &backend.LifecycleGenerationObservation{
					Kind: backend.LifecycleGenerationTyped, ID: requireLifecycleID(t, "4227").String(),
				}
			case "legacy":
				row = f.row
				row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
			}
			projectRetiredRow(t, f, "backend-a", row)
			require.Equal(t, StateUnusable, f.store.Lookup(lease).State())
			require.True(t, f.store.Lookup(lease).ConflictOwnersUnknown)
			require.False(t, f.store.CurrentLifecycle(lease).Authorized())
			f = f.reopen(t)
			projectIdleOwner(t, f, "exact")
			require.False(t, f.store.CurrentLifecycle(lease).Authorized())
			requireRetiredSource(t, f.store, false)
		})
	}
}

func TestInventoryDisputePartialIdentityCannotLiftHold(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newQuarantineReaffirmationFixture(t, true).reopen(t)
	projectIdleOwner(t, f, "missing principal")
	require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
	requireRetiredSource(t, f.store, false)
	projectIdleOwner(t, f, "exact")
	require.True(t, f.store.CurrentLifecycle(lease).Authorized())
	requireRetiredSource(t, f.store, true)
}

// The registry cannot complete its callback while the generation is
// disputed. Waiting for that callback to drain the inventory marker would
// indefinitely deny new work to unrelated leases.
func TestInventoryDisputeActiveRegistryDoesNotStallSiblings(t *testing.T) {
	const lease, sibling = reconciliationSweepLease, fencedAvailabilitySibling
	for _, tc := range []struct{ prior, second, third string }{
		{"live", "exact", "wrong tenant"},
		{"live", "wrong provider", "wrong provider"},
		{"retired", "exact", "wrong tenant"},
		{"retired", "wrong provider", "wrong provider"},
		{"live", "wrong provider", "paired"},
	} {
		t.Run(tc.prior+"/"+tc.second+"/"+tc.third, func(t *testing.T) {
			f := newReaffirmationFixture(t, true)
			setProviderControlPlaneForTest(t, f.coordinator.execution, nil)
			if tc.prior == "retired" {
				retired, err := f.store.retireLifecycle(lease, f.store.CurrentLifecycle(lease).ID())
				require.NoError(t, err)
				require.True(t, retired.RetiredNow())
			}
			f.quarantine(t)
			before := f.store.Lookup(lease)
			// Replay reachBusyRecoveryTest and then repeat the disputed
			// identity. Once denied, it must not stall the sibling again.
			for pass, row := range []string{"wrong tenant", tc.second, tc.third} {
				var sweep *ReconciliationSweep
				if row == "paired" {
					conflict := f.row
					conflict.ProviderUUID = "foreign-provider"
					sweep = retiredSweep(t, f, "backend-a", &conflict, true, false)
				} else {
					sweep = f.observeWithSibling(t, row, sibling)
				}
				require.True(t, sweep.WasInFlight(lease))
				projected, err := sweep.Project()
				require.NoError(t, err)
				require.Equal(t, "backend-b", projected.Record(sibling).Backend)
				require.Equal(t, StateConfirmed, projected.Record(sibling).State())
				require.False(t, f.coordinator.tryClaimCallback(lease, f.initiation.ID()).Claimed())
				action, disposition, err := projected.ObserveLiveAction(t.Context(), sibling)
				require.NoError(t, err)
				if pass == 0 {
					require.Equal(t, before, f.store.Lookup(lease))
					require.False(t, projected.AdmissionBaseline().Valid())
					require.Equal(t, ReconciliationObservationStale, disposition)
					require.False(t, action.Valid())
				} else {
					require.Equal(t, ReconciliationObservationReady, disposition, "sweep %d", pass+1)
					require.True(t, projected.AdmissionBaseline().Valid())
					requireRetiredSource(t, f.store, false)
					if pass == 2 {
						result := f.reconciliation.Provision(t.Context(), action, nil, PayloadFingerprint{})
						require.NoError(t, result.Err())
						require.Equal(t, "backend-b", result.BackendName())
						require.True(t, result.Dispatch().Applied())
					}
					require.True(t, f.reconciliation.ReleaseAction(action))
				}
				sweep.End()
			}
			// A paired contradiction additionally disputes physical ownership.
			require.Equal(t, tc.prior == "retired" || tc.third == "paired", f.store.Lookup(lease).ConflictOwnersUnknown)
			require.Equal(t, before.attemptOperationID, f.store.Lookup(lease).attemptOperationID)
			f = f.reopen(t)
			projectIdleOwner(t, f, "exact")
			requireRetiredSource(t, f.store, false)
			require.False(t, f.store.CurrentLifecycle(lease).Authorized())
		})
	}
}

// Exercise the retirement model's ticket return, sibling projection and
// follow-up read against the actual collector and durable store. Expected
// effects depend only on event order, never on the Store's classifier.
func TestInventoryDisputeSettlementOrder(t *testing.T) {
	const lease, sibling = reconciliationSweepLease, fencedAvailabilitySibling
	for _, tc := range []struct {
		phase                            string
		exact, settles, routes, callback bool
	}{
		{"live", true, true, true, true},
		{"live", false, false, false, false},
		{"retire before sweep", true, false, true, false},
		{"retire before sweep", false, false, false, false},
		{"retire after seal", true, false, true, false},
		{"retire after seal", false, false, true, false},
	} {
		for _, row := range []string{"exact", "wrong generation", "wrong tenant", "wrong provider"} {
			if tc.exact != (row == "exact") {
				continue
			}
			for _, op := range []string{"confirm", "refuse"} {
				t.Run(tc.phase+"/"+row+"/"+op, func(t *testing.T) {
					f := newReaffirmationFixture(t, true).reopen(t)
					s := f.store
					before := s.Lookup(lease)
					id := s.CurrentLifecycle(lease).ID()
					ticket, ok, err := s.claimAttempt(lease, before.attemptOperationID)
					require.NoError(t, err)
					require.True(t, ok)
					retire := func() {
						result, err := s.retireLifecycle(lease, id)
						require.NoError(t, err)
						require.True(t, result.RetiredNow())
					}
					if tc.phase == "retire before sweep" {
						retire()
					}
					sweep := f.observeWithSibling(t, row, sibling)
					if tc.phase == "retire after seal" {
						retire()
					}
					projected, err := sweep.Project()
					require.NoError(t, err)
					require.True(t, projected.fenced(lease))
					require.Equal(t, before, s.Lookup(lease))
					require.Equal(t, StateConfirmed, s.Lookup(sibling).State())
					// Projection of the sibling always progresses. Admission for
					// new effects waits while any positive is still unprojected.
					if tc.exact {
						require.NoError(t, s.leaseSideEffectError(sibling))
					} else {
						require.ErrorIs(t, s.leaseSideEffectError(sibling), ErrUnprojectedInventoryPositive)
					}
					sweep.End()
					settle := s.confirmClaimedAttempt
					if op == "refuse" {
						settle = s.refuseClaimedAttempt
					}
					applied, err := settle(ticket)
					require.NoError(t, err)
					require.Equal(t, tc.settles, applied)
					replayed, err := settle(ticket)
					require.NoError(t, err)
					require.False(t, replayed)
					require.False(t, s.releaseAttemptClaim(ticket))
					require.NotContains(t, s.attemptClaims, lease)
					require.Equal(t, before, s.Lookup(lease))

					path := s.db.Path()
					require.NoError(t, s.Close())
					next, err := OpenStore(path, freshTestProviderUUID)
					require.NoError(t, err)
					f = f.bindReopened(t, next)
					if !tc.exact {
						require.ErrorIs(t, next.leaseSideEffectError(sibling), ErrUnprojectedInventoryPositive)
					}
					if !tc.routes {
						requireRetiredSource(t, next, false)
					}
					projectIdleOwner(t, f, "exact")
					requireRetiredSource(t, next, tc.routes)
					require.Equal(t, tc.callback, next.CurrentLifecycle(lease).Authorized())
					require.Empty(t, next.inventoryDisputes)
					require.True(t, next.CurrentAdmissionBaseline().Valid())
					require.NoError(t, next.leaseSideEffectError(sibling))
					require.Equal(t, "backend-b", next.Lookup(sibling).Backend)
				})
			}
		}
	}
}

func TestInventorySupersededDoesNotDropNewTenantRestriction(t *testing.T) {
	const lease = reconciliationSweepLease
	f, _ := idleRetiredOwner(t)
	requireDeleteRecord(t, f.store, lease)
	row := f.row
	row.Tenant, row.ProviderUUID = "", ""
	projectRetiredRow(t, f, "backend-a", row)
	current := f.store.lifecycleCache[lease]
	require.True(t, current.usable())
	require.Empty(t, current.localTenant)
	require.False(t, current.principal.valid())

	// Begin a sweep observing a new tenant restriction, then supersede the
	// sweep fence with a benign retirement before projection.
	sweep := retiredSweep(t, f, "backend-a", &f.row, false, false)
	defer sweep.End()
	retired, err := f.store.retireLifecycle(lease, current.id)
	require.NoError(t, err)
	require.True(t, retired.RetiredNow())

	projected, err := sweep.Project()
	require.NoError(t, err)
	require.True(t, projected.fenced(lease))
	require.ErrorIs(t, f.store.leaseSideEffectError(lease), ErrUnprojectedInventoryPositive,
		"superseded sweep must not drop a newly learned tenant restriction as represented")
}

func TestR54PolicyDetachedIncumbentRetentionMultiBackendConflict(t *testing.T) {
	const lease = reconciliationSweepLease
	now := time.Unix(1700000000, 0)
	pinA := testBackendStorageID("backend-a")
	req := testBackendRequestSnapshot(t)
	op1, op2 := requireOperationID(t, "19996"), requireOperationID(t, "19997")
	id1, id2 := lifecycleIDFromOperation(t, op1), lifecycleIDFromOperation(t, op2)
	pOld := runtimePrincipal{tenant: "tenant-old", providerUUID: req.ProviderUUID()}
	retA := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: pOld}

	// 1. Detached live, retired, and storage-pinned incumbents on a committed multi-backend conflict
	// must NOT escalate to RequireConflict/ConflictOwnersUnknown when repeating consistent retention
	// under inventoryClaimed or inventoryMaintenancePending.
	for _, tc := range []struct {
		cap      lifecycleCapability
		heldPeer bool
	}{
		{lifecycleCapability{backend: "backend-a", id: id1, principal: pOld, attemptBackend: "backend-b", attemptID: id2}, true},
		{lifecycleCapability{backend: "backend-a", id: id1, principal: pOld, retired: true, attemptBackend: "backend-b", attemptID: id2}, true},
		{lifecycleCapability{quarantined: true, localStorage: pinA, localTenant: "tenant-old", attemptBackend: "backend-b", attemptID: id2}, false},
	} {
		rec := Placement{Backend: "", Attempt: "backend-b", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), Conflict: true, untrustedPositive: tc.heldPeer, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 16}
		o := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: rec, capability: tc.cap}
		for _, prot := range []inventoryProtection{inventoryClaimed, inventoryMaintenancePending} {
			u, ok := (inventoryInput{owner: o, report: retA, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: prot, complete: true, now: now}).decide().(inventoryUnresolved)
			require.True(t, ok && !u.dispute.RequireConflict && !u.dispute.active())
		}
	}
	// Unbound detached incumbent learning tenant-old under inventoryMaintenancePending preserves RestrictTenant without RequireConflict escalation (and fences without stalling siblings when Attempt is cleared).
	unboundRec := Placement{Backend: "", Attempt: "backend-b", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 17}
	unboundO := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: unboundRec, capability: lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-b", attemptID: id2}}
	uMaint, ok := (inventoryInput{owner: unboundO, report: retA, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryMaintenancePending, complete: true, now: now}).decide().(inventoryUnresolved)
	require.True(t, ok && uMaint.dispute.RestrictTenant == "tenant-old" && !uMaint.dispute.RequireConflict)
	clearedO := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: Placement{Backend: "", Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 17}, capability: lifecycleCapability{backend: "backend-a", id: id1}}
	fenced, ok := (inventoryInput{owner: clearedO, report: retA, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryMaintenancePending, complete: true, now: now}).decide().(inventoryFenced)
	require.True(t, ok && fenced.dispute.RestrictTenant == "tenant-old" && !fenced.dispute.RequireConflict)

	// 2. Partial sole retention on a held pinned-retention owner does not set change.retained=true.
	heldPin := inventoryOwner{lease: lease, providerUUID: req.ProviderUUID(), exists: true, hasCapability: true, record: Placement{Backend: "backend-a", Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 18}, capability: lifecycleCapability{backend: "backend-a", id: id1, principal: pOld, quarantined: true, localStorage: pinA}}
	pCh, ok := (inventoryInput{owner: heldPin, report: retA, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: false, now: now}).decide().(*inventoryChange)
	require.True(t, ok && !pCh.placement.Conflict && !pCh.retained)
}
