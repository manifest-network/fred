package placement

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

func TestRefusalCannotRemoveObservedAttempt(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, when := range []string{"live", "restart", "settled"} {
		t.Run(when, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			op := requireOperationID(t, "8107")
			requireTypedAttempt(t, s, lease, "backend-a", op)
			claim, claimed, err := s.claimAttempt(lease, op)
			require.NoError(t, err)
			require.True(t, claimed)
			row := backend.ProvisionInfo{
				LeaseUUID: lease, BackendName: "backend-a",
				Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{
					Kind: backend.LifecycleGenerationTyped, ID: lifecycleIDFromOperation(t, op).String(),
				},
			}
			f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
			require.NotEmpty(t, s.unprojectedPositives[lease])
			if when == "restart" {
				path := s.db.Path()
				require.NoError(t, s.Close())
				s, err = newStoreForTest(path)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, s.Close()) })
				require.True(t, s.inventoryRecoveryRequired)
				claim, claimed, err = s.claimAttempt(lease, op)
				require.NoError(t, err)
				require.True(t, claimed)
			} else if when == "settled" {
				require.True(t, s.releaseAttemptClaim(claim))
				f.projectFull(t, nil, nil, nil, nil)
				require.Empty(t, s.unprojectedPositives[lease])
				claim, claimed, err = s.claimAttempt(lease, op)
				require.NoError(t, err)
				require.True(t, claimed)
			}
			applied, err := s.refuseClaimedAttempt(claim)
			require.False(t, s.releaseAttemptClaim(claim))
			if when == "settled" {
				require.NoError(t, err)
				require.True(t, applied)
				require.Equal(t, StateAbsent, s.Lookup(lease).State())
				return
			}
			require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
			require.False(t, applied)
			require.Equal(t, StateAttempting, s.Lookup(lease).State())
		})
	}
}

func TestUnknownProvisionFirstNamesIncumbentDuringAttempt(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, tenant := range []string{"older-tenant", "tenant-test", ""} {
		t.Run("tenant_"+tenant, func(t *testing.T) {
			rows := []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a",
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
			}}
			s, coordinator, initial := newCollectedInventorySweep(t, rows, nil)
			projectCollectedRows(t, initial)
			op := requireOperationID(t, "8108")
			requireTypedAttempt(t, s, lease, "backend-a", op)
			rows[0].LifecycleGeneration = nil
			if tenant != "" {
				rows[0].Tenant, rows[0].ProviderUUID = tenant, freshTestProviderUUID
			}
			sweep, err := coordinator.BeginSweep()
			require.NoError(t, err)
			projectCollectedRows(t, sweep)
			refused, err := refuseOperationForTest(s, lease, "backend-a", op)
			require.NoError(t, err)
			require.True(t, refused)
			path := s.db.Path()
			require.NoError(t, s.Close())
			reopened, err := newStoreForTest(path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")
			held, err := reopened.reserveRestoreSource(lease)
			if tenant != "older-tenant" {
				// Without a distinct incumbent tenant, Unknown live evidence
				// during a pending attempt withdraws the unbound owner's restore
				// lineage so refusal cannot expose ambiguous bytes to any tenant.
				require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
				require.True(t, reopened.lifecycleCache[lease].quarantined)
				require.False(t, reopened.lifecycleCache[lease].localStorage.Valid())
				require.Empty(t, reopened.lifecycleCache[lease].localTenant)
				return
			}
			require.NoError(t, err)
			defer reopened.releaseRestoreSource(held)
			request := testBackendRequestSnapshot(t)
			incumbent, err := newBackendRequestSnapshot("older-tenant", request.ProviderUUID(), request.Items())
			require.NoError(t, err)
			require.True(t, held.allows(reopened.Lookup(lease), incumbent, reopened.providerUUID))
			id := requireOperationID(t, "8109")
			claim, err := reopened.beginReservedRestore(reopened.CurrentAdmissionBaseline(), held, "target", id, request, testCallbackPair(id))
			require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
			require.False(t, claim.Valid())
			require.Equal(t, StateAbsent, reopened.Lookup("target").State())
		})
	}
}

func TestRefusalAfterReaffirmationCannotRemoveObservedAttempt(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, outcome := range []string{"confirm", "refuse"} {
		t.Run(outcome, func(t *testing.T) {
			f := newQuarantineReaffirmationFixture(t, false)
			sweep := f.collect(t, "exact")
			_, err := sweep.Project()
			require.NoError(t, err)
			sweep.End()
			admitted := f.coordinator.tryClaimCallback(lease, f.initiation.ID())
			require.True(t, admitted.Claimed(), "%v", admitted.Err())
			if outcome == "confirm" {
				require.NoError(t, f.coordinator.finishConfirmedCallback(admitted.Claim()))
			} else {
				require.ErrorIs(t, f.coordinator.finishRefusedCallback(admitted.Claim()), ErrUnprojectedInventoryPositive)
				require.Equal(t, StateAttempting, f.store.Lookup(lease).State())
			}
			projectIdleOwner(t, f, "exact")
			require.Equal(t, StateConfirmed, f.store.Lookup(lease).State())
			require.True(t, f.store.CurrentAdmissionBaseline().Valid())
		})
	}
}

func TestDetachedIncumbentLearnsTenantBeforeRecovery(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, source := range []string{"retention", "provision"} {
		t.Run(source, func(t *testing.T) {
			f := newR5SweepFixture(t)
			rows := []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a",
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
			}}
			f.projectFull(t, rows, nil, nil, nil)
			requireDeleteRecord(t, f.store, lease)
			require.Equal(t, StateAbsent, f.store.Lookup(lease).State())
			require.True(t, f.store.lifecycleCache[lease].usable())
			paired := rows[0]
			ret := backend.RetainedLease{LeaseUUID: lease}
			if source == "retention" {
				ret.Tenant = "older-tenant"
			} else {
				paired.Tenant, paired.ProviderUUID = "older-tenant", freshTestProviderUUID
			}
			f.projectFull(t, []backend.ProvisionInfo{paired}, []backend.RetainedLease{ret}, nil, nil)
			require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
			f.projectFull(t, rows, nil, nil, nil)
			held, err := f.store.reserveRestoreSource(lease)
			require.NoError(t, err)
			defer f.store.releaseRestoreSource(held)
			request := testBackendRequestSnapshot(t)
			require.False(t, held.allows(f.store.Lookup(lease), request, f.store.providerUUID))
			actual, err := newBackendRequestSnapshot("older-tenant", request.ProviderUUID(), request.Items())
			require.NoError(t, err)
			require.True(t, held.allows(f.store.Lookup(lease), actual, f.store.providerUUID))
		})
	}
}

func TestUnclaimedAttemptPreservesIncumbentTenantDuringRegistryActivity(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, next := range []string{"incumbent", "attempt", "silent"} {
		t.Run(next, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s, coordinator := f.store, f.coordinator
			rows := []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a",
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
			}}
			f.projectFull(t, rows, nil, nil, nil)
			lc := coordinator.operations.TryClaimLeaseNow(lease)
			require.True(t, lc.Acquired())
			start := coordinator.operations.TryInitiateProvisionClaimed(lc.Claim(), testProvisionInitiation(t, lease, "tenant-test", "backend-a"))
			require.True(t, start.Started())
			op := start.Capability().ID()
			attempt := requireTypedAttempt(t, s, lease, "backend-a", op)
			dispatch, err := coordinator.joinProvisionDispatch(start.Capability(), attempt)
			require.NoError(t, err)
			call := requireProvisionCall(t, coordinator, dispatch)
			// A callback protects the placement during the first sweep.
			current := coordinator.tryClaimCallback(lease, op)
			require.True(t, current.Claimed(), "%v", current.Err())
			rows[0].Tenant, rows[0].ProviderUUID = "older-tenant", freshTestProviderUUID
			f.projectFull(t, rows, nil, nil, nil)
			require.Equal(t, "older-tenant", s.inventoryDisputes[lease].RestrictTenant)
			require.True(t, coordinator.completeProvision(call, backend.ConservativeProvisionCallOutcome(nil)).Superseded())
			require.True(t, coordinator.releaseCallback(current.Claim()))
			require.True(t, coordinator.operations.ReleaseLease(lc.Claim()))
			// Registry activity alone must not perpetuate the dispute.
			switch next {
			case "silent":
				rows = nil
			case "attempt":
				rows[0].Tenant = "tenant-test"
				rows[0].LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: op.String()}
			}
			f.projectFull(t, rows, nil, nil, nil)
			require.NotContains(t, s.inventoryDisputes, lease)
			require.Equal(t, "older-tenant", s.lifecycleCache[lease].localTenant)
			claim := coordinator.tryClaimCallback(lease, op)
			require.True(t, claim.Claimed(), "%v", claim.Err())
			require.NoError(t, coordinator.finishConfirmedCallback(claim.Claim()))
			f.projectFull(t, nil, nil, nil, nil)
			require.True(t, s.CurrentAdmissionBaseline().Valid())
			require.Equal(t, "tenant-test", s.lifecycleCache[lease].principal.tenant)
			require.Empty(t, s.lifecycleCache[lease].localTenant)
		})
	}
}

func TestDetachedTenantCannotReattachDuringActiveOperation(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newR5SweepFixture(t)
	s := f.store
	row := backend.ProvisionInfo{
		LeaseUUID: lease, BackendName: "backend-a",
		LifecycleGeneration: &backend.LifecycleGenerationObservation{
			Kind: backend.LifecycleGenerationTyped, ID: requireLifecycleID(t, "8112").String(),
		},
	}
	f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
	requireDeleteRecord(t, s, lease)
	guard := f.coordinator.operations.TryClaimLeaseNow(lease)
	require.True(t, guard.Acquired())
	named := row
	named.Tenant, named.ProviderUUID = "older-tenant", freshTestProviderUUID
	f.projectFull(t, []backend.ProvisionInfo{named}, nil, nil, nil)
	require.NotEqual(t, StateConfirmed, s.Lookup(lease).State())
	require.False(t, s.CurrentLifecycle(lease).Authorized())
	require.False(t, s.lifecycleCache[lease].principal.valid())
	require.True(t, f.coordinator.operations.ReleaseLease(guard.Claim()))
	f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
	held, err := s.reserveRestoreSource(lease)
	require.NoError(t, err)
	defer s.releaseRestoreSource(held)
	require.False(t, held.allows(s.Lookup(lease), testBackendRequestSnapshot(t), s.providerUUID))
}

func TestRestoreSettlementReportsSurvivingDisputedTarget(t *testing.T) {
	const target = reconciliationSweepLease
	const source = fencedAvailabilitySibling
	for _, settlement := range []string{"refuse", "confirm"} {
		t.Run(settlement, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			projectRetentionOnlyInventoryForTest(t, s, source, "backend-a")
			op := requireOperationID(t, "8110")
			claim, err := beginTestRestore(t, s, s.CurrentAdmissionBaseline(), source, target, op)
			require.NoError(t, err)
			held, ok, err := s.claimAttempt(target, op)
			require.NoError(t, err)
			require.True(t, ok)
			row := backend.ProvisionInfo{
				LeaseUUID: target, BackendName: "backend-a",
				Tenant: "tenant-test", ProviderUUID: "foreign-provider",
				LifecycleGeneration: &backend.LifecycleGenerationObservation{
					Kind: backend.LifecycleGenerationTyped, ID: op.String(),
				},
			}
			f.projectFull(t, []backend.ProvisionInfo{row}, []backend.RetainedLease{{LeaseUUID: source}}, nil, nil)
			require.Contains(t, s.inventoryDisputes, target)
			require.True(t, s.releaseAttemptClaim(held))
			var consumed bool
			if settlement == "refuse" {
				consumed, err = s.refuseRestore(claim)
			} else {
				consumed, err = s.confirmRestore(claim)
			}
			require.True(t, consumed)
			require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
			require.Empty(t, s.restoreClaims)
			require.Equal(t, op, s.Lookup(target).AttemptMetadata().OperationID())
			require.Equal(t, StateAttempting, s.Lookup(target).State())
		})
	}
}

func TestIncumbentRestrictionPrecedesOverlapClassification(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, lane := range []string{"same tenant as pending", "weak retention peer"} {
		t.Run(lane, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			rows := []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a",
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
			}}
			f.projectFull(t, rows, nil, nil, nil)
			rows[0].Tenant, rows[0].ProviderUUID = "tenant-test", freshTestProviderUUID
			if lane == "same tenant as pending" {
				requireTypedAttempt(t, s, lease, "backend-a", requireOperationID(t, "8111"))
				f.projectFull(t, rows, []backend.RetainedLease{{LeaseUUID: lease}}, nil, nil)
			} else {
				f.backendA.provisions = rows
				f.backendA.retentions = []backend.RetainedLease{{LeaseUUID: lease, Tenant: " "}}
				sweep, e := f.reconciler.BeginSweep()
				require.NoError(t, e)
				p, e := sweep.CollectProvisionInventory(t.Context(), "backend-a")
				require.NoError(t, e)
				r, e := sweep.CollectRetentionInventory(t.Context(), "backend-a")
				require.NoError(t, e)
				require.NoError(t, sweep.RejectProvisionInventory(p))
				require.NoError(t, sweep.RejectRetentionInventory(r))
				require.NoError(t, sweep.SealInventory())
				_, e = sweep.Project()
				require.NoError(t, e)
				sweep.End()
			}
			require.True(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
			require.Equal(t, "tenant-test", s.lifecycleCache[lease].localTenant)
			require.False(t, s.CurrentLifecycle(lease).Authorized())
		})
	}
}

// The chain can end a lease while an older snapshot is being projected.
// Only the exact recovery claim spanning that projection can order the two.
func TestRecoveryRefusalOrdersExactPositiveOnce(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{
		"earlier", "later", "active", "billing only", "not projected", "partial sweep",
		"unnamed", "unknown generation", "replaced before project", "replaced after project",
		"later then replaced", "new sweep", "covered repeat", "duplicate", "overlap", "ordinary claim",
	} {
		t.Run(scenario, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s, c := f.store, f.coordinator
			op := requireOperationID(t, "8113")
			requireTypedAttempt(t, s, lease, "backend-a", op)
			claim := func() RecoveryCallbackClaim {
				t.Helper()
				admission := c.tryClaimRecoveryCallback(lease, op)
				require.True(t, admission.Claimed(), "%v", admission.Err())
				return admission.Claim()
			}
			sweep, err := f.reconciler.BeginSweep()
			require.NoError(t, err)
			defer sweep.End()
			var live RecoveryCallbackClaim
			if scenario == "later" || scenario == "later then replaced" {
				live = claim()
			}
			row := backend.ProvisionInfo{
				LeaseUUID: lease, BackendName: "backend-a", Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: op.String()},
			}
			switch scenario {
			case "unnamed":
				row.Tenant, row.ProviderUUID = "", ""
			case "unknown generation":
				row.LifecycleGeneration = nil
			case "overlap":
				f.backendA.retentions = []backend.RetainedLease{{LeaseUUID: lease}}
			}
			f.backendA.provisions = []backend.ProvisionInfo{row}
			if scenario == "duplicate" {
				f.backendA.provisions = append(f.backendA.provisions, row)
			}
			for _, name := range []string{"backend-a", "backend-b"} {
				if name == "backend-b" && scenario == "partial sweep" {
					continue
				}
				p, e := sweep.CollectProvisionInventory(t.Context(), name)
				require.NoError(t, e)
				r, e := sweep.CollectRetentionInventory(t.Context(), name)
				require.NoError(t, e)
				_, e = sweep.RecordBackendInventory(p, r)
				require.NoError(t, e)
			}
			require.NoError(t, sweep.SealInventory())
			if !live.Valid() {
				live = claim()
			}
			if scenario == "replaced before project" || scenario == "later then replaced" {
				require.True(t, c.releaseRecoveryCallback(live))
				live = claim()
			}
			if scenario != "not projected" {
				_, err = sweep.Project()
				require.NoError(t, err)
				sweep.End()
			}
			leaseClass := callbackLeaseTerminal
			switch scenario {
			case "replaced after project":
				require.True(t, c.releaseRecoveryCallback(live))
				live = claim()
			case "new sweep":
				next, e := f.reconciler.BeginSweep()
				require.NoError(t, e)
				defer next.End()
			case "covered repeat":
				require.True(t, c.releaseRecoveryCallback(live))
				next, e := f.reconciler.BeginSweep()
				require.NoError(t, e)
				defer next.End()
				for _, name := range []string{"backend-a", "backend-b"} {
					p, e := next.CollectProvisionInventory(t.Context(), name)
					require.NoError(t, e)
					r, e := next.CollectRetentionInventory(t.Context(), name)
					require.NoError(t, e)
					_, e = next.RecordBackendInventory(p, r)
					require.NoError(t, e)
				}
				require.NoError(t, next.SealInventory())
				live = claim()
				_, e = next.Project()
				require.NoError(t, e)
				next.End()
				require.Len(t, s.unprojectedPositives[lease], 1)
				require.Nil(t, s.earlierProvisionLocked(live.placement))
			case "active":
				leaseClass = callbackLeaseActive
			case "billing only":
				leaseClass = callbackLeasePending
			case "ordinary claim":
				accepted, e := s.refuseClaimedAttempt(live.placement)
				require.False(t, accepted)
				require.ErrorIs(t, e, ErrUnprojectedInventoryPositive)
				require.True(t, c.operations.ReleaseRecoveryLease(live.registry))
				require.Equal(t, StateAttempting, s.Lookup(lease).State())
				return
			}
			err = c.finishRefusedRecoveryCallback(live, leaseClass)
			require.False(t, s.releaseAttemptClaim(live.placement))
			require.False(t, c.operations.ReleaseRecoveryLease(live.registry))
			if scenario == "earlier" {
				require.NoError(t, err)
				require.Equal(t, StateAbsent, s.Lookup(lease).State())
				return
			}
			require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
			require.Equal(t, StateAttempting, s.Lookup(lease).State())
			require.NotEmpty(t, s.unprojectedPositives[lease])
		})
	}
}

func TestIncumbentRetentionRouteAfterRecovery(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"detached", "detached after hold", "same backend attempt", "attached"} {
		t.Run(scenario, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			rows := []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a",
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
			}}
			f.projectFull(t, rows, nil, nil, nil)
			retained := []backend.RetainedLease{{LeaseUUID: lease, Tenant: "older-tenant"}}
			op := requireOperationID(t, "8114")
			switch scenario {
			case "detached", "detached after hold":
				requireDeleteRecord(t, s, lease)
				if scenario == "detached after hold" {
					f.projectFull(t, rows, retained, nil, nil)
					require.True(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
					retained[0].Tenant = ""
				}
			case "same backend attempt":
				requireTypedAttempt(t, s, lease, "backend-a", op)
			}
			f.projectFull(t, nil, retained, nil, nil)
			if scenario == "same backend attempt" {
				_, err := s.reserveRestoreSource(lease)
				require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
				refused, err := refuseOperationForTest(s, lease, "backend-a", op)
				require.NoError(t, err)
				require.True(t, refused)
			}
			require.False(t, s.CurrentLifecycle(lease).Authorized())
			path := s.db.Path()
			require.NoError(t, s.Close())
			reopened, err := newStoreForTest(path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			_, err = reopened.reserveRestoreSource(lease)
			require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
			projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")
			require.False(t, reopened.CurrentLifecycle(lease).Authorized())
			held, err := reopened.reserveRestoreSource(lease)
			require.NoError(t, err)
			defer reopened.releaseRestoreSource(held)
			request := testBackendRequestSnapshot(t)
			actual, err := newBackendRequestSnapshot("older-tenant", request.ProviderUUID(), request.Items())
			require.NoError(t, err)
			require.True(t, held.allows(reopened.Lookup(lease), actual, reopened.providerUUID))
			require.False(t, held.allows(reopened.Lookup(lease), request, reopened.providerUUID))
		})
	}
}

func TestUnchangedStorageOnlyOwnerDuringNewAttempt(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, tenant := range []string{"older-tenant", "foreign-tenant"} {
		t.Run(tenant, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			rows := []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a", Tenant: "older-tenant", ProviderUUID: freshTestProviderUUID,
			}}
			f.projectFull(t, rows, nil, nil, nil)
			before := s.lifecycleCache[lease]
			require.True(t, before.localStorage.Valid())
			require.Equal(t, "older-tenant", before.localTenant)
			op := requireOperationID(t, "8115")
			requireTypedAttempt(t, s, lease, "backend-a", op)
			rows[0].Tenant = tenant
			f.projectFull(t, rows, nil, nil, nil)
			if tenant != "older-tenant" {
				require.Equal(t, StateUnusable, s.Lookup(lease).State())
				return
			}
			require.Equal(t, StateConfirmed, s.Lookup(lease).State())
			require.Equal(t, op, s.Lookup(lease).AttemptMetadata().OperationID())
			require.False(t, s.CurrentLifecycle(lease).Authorized())
			refused, err := refuseOperationForTest(s, lease, "backend-a", op)
			require.NoError(t, err)
			require.True(t, refused)
			require.Equal(t, before, s.lifecycleCache[lease])
		})
	}
}

func TestAnonymousRetentionCannotReplaceStoragePin(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newR5SweepFixture(t)
	s := f.store
	rows := []backend.RetainedLease{{LeaseUUID: lease}}
	f.projectFull(t, nil, rows, nil, nil)
	prior := s.lifecycleCache[lease]
	require.True(t, prior.localStorage.Valid())
	require.Empty(t, prior.backend)
	prior.localStorage = testBackendStorageID("replacement")
	s.mu.Lock()
	s.lifecycleCache[lease] = prior
	s.mu.Unlock()
	f.projectFull(t, nil, rows, nil, nil)
	require.True(t, s.Lookup(lease).ConflictOwnersUnknown)
	require.Equal(t, prior.withoutRestoreLineage(), s.lifecycleCache[lease])
	require.False(t, s.lifecycleCache[lease].hasRestorePin())
	require.True(t, s.lifecycleCache[lease].restoreWithdrawn)
	_, err := s.reserveRestoreSource(lease)
	require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
}
