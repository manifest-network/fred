package placement

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

// Retire the peer using the same stopped-store procedure as placement-repair.
// A silent survivor sweep cannot contradict or replace its earlier evidence.
func retireInventoryPeer(t *testing.T, s *Store) *Store {
	t.Helper()
	path := s.db.Path()
	require.NoError(t, s.Close())
	repair, err := OpenAttemptRepair(path, freshTestProviderUUID)
	require.NoError(t, err)
	t.Cleanup(func() { _ = repair.Close() })
	plan, err := repair.PlanBackendRetirement("backend-b", testBackendStorageID("backend-b"))
	require.NoError(t, err)
	publishRetirementBackup(t, repair)
	result, err := repair.RetireBackend(plan, LostBackendAttestationText)
	require.NoError(t, err)
	require.NoError(t, repair.Sync())
	require.NoError(t, repair.Close())
	inspector, err := OpenRepairInspector(path, freshTestProviderUUID)
	require.NoError(t, err)
	require.NoError(t, inspector.VerifyBackendRetirementPostcondition(result))
	require.NoError(t, inspector.Close())
	reopened, err := OpenStore(path, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	requireAdmissionBaseline(t, reopened, "backend-a")
	return reopened
}

// Retiring a competing backend must honor the owner's independent evidence,
// whether reported in the same sweep as the peer or after it.
func TestInventoryConflictRetiringPeerPreservesOwnerEvidence(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, when := range []string{"together", "later"} {
		for _, mode := range []string{
			"exact", "peer only", "peer wrong provider", "without principal",
			"tenant", "provider", "generation", "retention tenant", "narrow tenant", "narrow retention",
		} {
			t.Run(when+"/"+mode, func(t *testing.T) {
				f := newR5SweepFixture(t)
				row := retirementOwnerRow(t)
				initial := row
				if mode == "narrow tenant" || mode == "narrow retention" {
					initial.Tenant, initial.ProviderUUID = "", ""
				}
				f.projectFull(t, []backend.ProvisionInfo{initial}, nil, nil, nil)
				require.True(t, f.store.CurrentLifecycle(lease).Authorized())
				before := f.store.lifecycleCache[lease]
				peer := []backend.RetainedLease{{LeaseUUID: lease}}
				if when == "later" {
					f.projectFull(t, []backend.ProvisionInfo{initial}, nil, nil, peer)
					require.Equal(t, before, f.store.lifecycleCache[lease])
					require.True(t, f.store.Lookup(lease).Conflict)
					if mode != "peer only" && mode != "peer wrong provider" {
						peer = nil
					}
				}
				switch mode {
				case "tenant":
					row.Tenant = "other-tenant"
				case "provider":
					row.ProviderUUID = "other-provider"
				case "generation":
					row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
				case "without principal":
					row.Tenant, row.ProviderUUID = "", ""
				case "peer wrong provider":
					peer[0].ProviderUUID = "foreign-provider"
				}
				switch mode {
				case "retention tenant":
					f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "other-tenant"}}, nil, peer)
				case "narrow retention":
					f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-test"}}, nil, peer)
				case "peer only":
					f.projectFull(t, nil, nil, nil, peer)
				default:
					f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, peer)
				}
				require.Equal(t, []string{"backend-a", "backend-b"}, f.store.Lookup(lease).ConflictBackends)
				require.False(t, f.store.CurrentLifecycle(lease).Authorized())
				requireRetiredSource(t, f.store, false)
				require.Equal(t, before.principal, f.store.lifecycleCache[lease].principal)

				s := retireInventoryPeer(t, f.store)
				switch mode {
				case "exact", "peer only", "peer wrong provider", "without principal":
					require.True(t, s.CurrentLifecycle(lease).Authorized())
					require.Equal(t, before, s.lifecycleCache[lease])
					requireRetiredSource(t, s, true)
				case "narrow tenant", "narrow retention":
					if mode == "narrow retention" {
						requireRetiredSource(t, s, false)
						projectRetentionOnlyInventoryForTest(t, s, lease, "backend-a")
					}
					held, err := s.reserveRestoreSource(lease)
					require.NoError(t, err)
					defer s.releaseRestoreSource(held)
					right := testBackendRequestSnapshot(t)
					wrong, err := newBackendRequestSnapshot("other-tenant", right.ProviderUUID(), right.Items())
					require.NoError(t, err)
					require.True(t, held.allows(s.Lookup(lease), right, s.providerUUID))
					require.False(t, held.allows(s.Lookup(lease), wrong, s.providerUUID))
				default:
					require.False(t, s.CurrentLifecycle(lease).Authorized())
					requireRetiredSource(t, s, false)
				}
			})
		}
	}
}

func retirementOwnerRow(t *testing.T) backend.ProvisionInfo {
	t.Helper()
	return backend.ProvisionInfo{
		LeaseUUID: reconciliationSweepLease, BackendName: "backend-a",
		Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
		LifecycleGeneration: &backend.LifecycleGenerationObservation{
			Kind: backend.LifecycleGenerationTyped, ID: requireLifecycleID(t, "8193").String(),
		},
	}
}

func TestInventoryConflictAfterClaim(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, order := range []string{"contradiction first", "contradiction last", "contradiction together", "matching"} {
		t.Run(order, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			op := requireOperationID(t, "8193")
			token := requireTypedAttempt(t, s, lease, "backend-a", op)
			ok, err := confirmAttemptForTest(s, token)
			require.NoError(t, err)
			require.True(t, ok)
			claim, ok, err := s.claimAttempt(lease, op)
			require.NoError(t, err)
			require.True(t, ok)
			row := retirementOwnerRow(t)
			if order != "matching" {
				row.Tenant = "other-tenant"
			}
			owner := []backend.ProvisionInfo{row}
			peer := []backend.RetainedLease{{LeaseUUID: lease}}
			switch order {
			case "contradiction first":
				f.projectFull(t, owner, nil, nil, nil)
			case "contradiction last":
				f.projectFull(t, nil, nil, nil, peer)
			default:
				f.projectFull(t, owner, nil, nil, peer)
			}
			require.NotEmpty(t, s.inventoryDisputes)
			require.True(t, s.releaseAttemptClaim(claim))
			switch order {
			case "contradiction first":
				f.projectFull(t, nil, nil, nil, peer)
			case "contradiction last":
				f.projectFull(t, owner, nil, nil, nil)
			default:
				f.projectFull(t, nil, nil, nil, nil)
			}
			require.Empty(t, s.inventoryDisputes)
			require.True(t, s.Lookup(lease).Conflict)
			reopened := retireInventoryPeer(t, s)
			require.Equal(t, order == "matching", reopened.CurrentLifecycle(lease).Authorized())
			requireRetiredSource(t, reopened, order == "matching")
		})
	}
}

func TestFirstInventoryConflictPersistsSentinel(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newR5SweepFixture(t)
	f.projectFull(t, []backend.ProvisionInfo{retirementOwnerRow(t)}, nil, nil, []backend.RetainedLease{{LeaseUUID: lease}})
	stored := f.store.Lookup(lease)
	require.True(t, stored.Conflict)
	require.False(t, stored.SetAt.IsZero())
	require.Equal(t, quarantinedLifecycle(), f.store.lifecycleCache[lease])
	path := f.store.db.Path()
	require.NoError(t, f.store.Close())
	expectation, err := NewAuthorityExpectation(freshTestProviderUUID, []string{"backend-a", "backend-b"})
	require.NoError(t, err)
	inspection, err := InspectAuthorityFile(path, expectation)
	require.NoError(t, err)
	require.NotContains(t, authorityDiagnosticCodes(inspection), "placement_lifecycle_missing")
	s, err := newStoreForTest(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	reopened := s.Lookup(lease)
	require.Equal(t, stored.revision, reopened.revision)
	require.True(t, equalPlacementIgnoringRevision(stored, reopened))
	require.Equal(t, quarantinedLifecycle(), s.lifecycleCache[lease])
	requireRetiredSource(t, s, false)
}

func TestInventoryConflictSurvivorLifecycle(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, mode := range []string{
		"typed to retention", "earlier hold", "retired contradiction", "unknown contradiction",
		"unknown restriction", "overlap contradiction", "typed repeated positive", "legacy retention", "attempt contradiction",
	} {
		t.Run(mode, func(t *testing.T) {
			f := newR5SweepFixture(t)
			row := retirementOwnerRow(t)
			if mode == "unknown contradiction" || mode == "unknown restriction" {
				row.LifecycleGeneration = nil
			}
			if mode == "unknown restriction" {
				row.Tenant = ""
				row.ProviderUUID = ""
			}
			if mode == "legacy retention" {
				row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
			}
			f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
			if mode == "retired contradiction" {
				v, err := f.store.retireLifecycle(lease, requireLifecycleID(t, "8193"))
				require.NoError(t, err)
				require.True(t, v.RetiredNow())
			}
			if mode == "attempt contradiction" {
				requireTypedAttempt(t, f.store, lease, "backend-a", requireOperationID(t, "8194"))
			}
			if mode == "earlier hold" {
				sweep, err := f.reconciler.BeginSweep()
				require.NoError(t, err)
				require.NoError(t, sweep.RecordUntrusted("backend-a", []string{lease}))
				require.NoError(t, sweep.SealInventory())
				_, err = sweep.Project()
				require.NoError(t, err)
				sweep.End()
				require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
			}
			f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, []backend.RetainedLease{{LeaseUUID: lease}})
			require.True(t, f.store.Lookup(lease).Conflict)
			switch mode {
			case "typed to retention", "legacy retention", "unknown restriction":
				f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-test"}}, nil, nil)
			case "earlier hold":
			case "overlap contradiction":
				f.projectFull(t, []backend.ProvisionInfo{row}, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "other-tenant"}}, nil, nil)
			default:
				wrong := row
				wrong.Tenant = "other-tenant"
				f.projectFull(t, []backend.ProvisionInfo{wrong}, nil, nil, nil)
				if mode == "typed repeated positive" {
					f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
				}
			}
			s := retireInventoryPeer(t, f.store)
			if mode == "unknown restriction" {
				require.Equal(t, "tenant-test", s.lifecycleCache[lease].localTenant)
				return
			}
			if mode == "unknown contradiction" {
				projectRetentionOnlyInventoryForTest(t, s, lease, "backend-a")
			}
			if mode == "attempt contradiction" {
				require.True(t, s.Lookup(lease).Conflict)
				return
			}
			requireRetiredSource(t, s, false)
		})
	}
}

func TestDetachedRefusedOtherBackendCannotBindTenant(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newR5SweepFixture(t)
	row := backend.ProvisionInfo{LeaseUUID: lease, BackendName: "backend-b", LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}}
	f.projectFull(t, nil, nil, []backend.ProvisionInfo{row}, nil)
	requireDeleteRecord(t, f.store, lease)
	require.Equal(t, "backend-b", f.store.lifecycleCache[lease].backend)
	op := requireOperationID(t, "8194")
	requireTypedAttempt(t, f.store, lease, "backend-a", op)
	f.projectFull(t, []backend.ProvisionInfo{{LeaseUUID: lease, BackendName: "backend-a"}}, nil, nil, nil)
	require.Equal(t, "backend-a", f.store.Lookup(lease).Backend)
	ok, err := refuseOperationForTest(f.store, lease, "backend-a", op)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "backend-b", f.store.lifecycleCache[lease].backend)
	require.Empty(t, f.store.Lookup(lease).Attempt)
	f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "other-tenant"}}, nil, nil)
	require.Empty(t, f.store.lifecycleCache[lease].localTenant)
}
