package placement

import (
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

// Retire one backend using the same stopped-store procedure as placement-repair.
func retireBackendBeforeInventory(t *testing.T, s *Store, backendName string) *Store {
	t.Helper()
	reopened, _ := retireBackendWithFacts(t, s, backendName)
	return reopened
}

func retireBackendWithFacts(t *testing.T, s *Store, backendName string) (*Store, BackendRetirementFacts) {
	t.Helper()
	path := s.db.Path()
	require.NoError(t, s.Close())
	repair, err := OpenAttemptRepair(path, freshTestProviderUUID)
	require.NoError(t, err)
	t.Cleanup(func() { _ = repair.Close() })
	plan, err := repair.PlanBackendRetirement(backendName, testBackendStorageID(backendName))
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
	require.False(t, reopened.CurrentAdmissionBaseline().Valid())
	return reopened, plan.Facts()
}

func retirePeerBeforeInventory(t *testing.T, s *Store) *Store {
	t.Helper()
	return retireBackendBeforeInventory(t, s, "backend-b")
}

func retireInventoryPeer(t *testing.T, s *Store) *Store {
	t.Helper()
	reopened := retirePeerBeforeInventory(t, s)
	requireAdmissionBaseline(t, reopened, "backend-a")
	return reopened
}

// A reservation may delay projection until after the store stops. The
// operator and the reopened store must see the same ownership consequences
// as a sweep that committed the conflict before retirement.
func TestRetirementOfDisputedIncumbent(t *testing.T) {
	const lease, a, b, c = reconciliationSweepLease, "backend-a", "backend-b", "backend-c"
	for _, tc := range []struct {
		name, owner string
		contradict  bool
		retained    []string
		denial      disputeKind
		want        string
	}{
		{"owner overlap", "live", true, []string{a}, disputeOwnership, "unknown"},
		{"owner contradiction with peer", "live", true, []string{b}, disputeOwnership, "unknown"},
		{"attempt contradiction", "attempt", true, nil, disputeIncumbent, "unknown"},
		{"retired generation", "retired", true, nil, disputeIncumbent, "unknown"},
		{"storage only", "local", true, nil, disputeIncumbent, "unknown"},
		{"attempt with two peers", "attempt", false, []string{b, c}, disputePeers, "stripped"},
		{"owner with one peer", "live", false, []string{b}, disputePeers, "lost"},
		{"owner lifecycle withdrawal", "live", true, nil, disputeIncumbent, "lost"},
	} {
		for _, timing := range []string{"immediate", "deferred"} {
			t.Run(tc.name+"/"+timing, func(t *testing.T) {
				s := newTestStore(t)
				requireAdmissionBaseline(t, s, a, b, c)
				op := requireOperationID(t, "8193")
				if tc.owner == "local" {
					projectRetentionOnlyInventoryForTest(t, s, lease, a)
				} else {
					token := requireTypedAttempt(t, s, lease, a, op)
					if tc.owner != "attempt" {
						applied, err := confirmAttemptForTest(s, token)
						require.NoError(t, err)
						require.True(t, applied)
					}
					if tc.owner == "retired" {
						result, err := s.retireLifecycle(lease, lifecycleIDFromOperation(t, op))
						require.NoError(t, err)
						require.True(t, result.RetiredNow())
					}
				}

				before := s.Lookup(lease)
				var release func()
				if timing == "deferred" {
					if tc.owner == "attempt" {
						claim, claimed, err := s.claimAttempt(lease, op)
						require.NoError(t, err)
						require.True(t, claimed)
						release = func() { require.True(t, s.releaseAttemptClaim(claim)) }
					} else {
						reservation, err := s.reserveRestoreSource(lease)
						require.NoError(t, err)
						release = func() { require.True(t, s.releaseRestoreSource(reservation)) }
					}
				}

				coordinator, err := NewOperationCoordinator(s, operation.NewRegistryWithCountObserver(nil))
				require.NoError(t, err)
				exec := bindExecutionForTest(t, coordinator, executionRuntime(a, b, c))
				rec, err := reconciliationCoordinatorWithReaderForTest(t, exec, &reconciliationSweepReader{})
				require.NoError(t, err)
				sweep, err := rec.BeginSweep()
				require.NoError(t, err)
				for _, name := range []string{a, b, c} {
					pin := testBackendStorageID(name)
					var provisions []backend.ProvisionInfo
					if name == a && tc.contradict {
						row := retirementOwnerRow(t)
						row.ProviderUUID = "different-provider"
						provisions = []backend.ProvisionInfo{row}
					}
					var retained []string
					if slices.Contains(tc.retained, name) {
						retained = []string{lease}
					}
					require.NoError(t, sweep.RecordProvision(name, pin, provisions))
					require.NoError(t, sweep.RecordRetention(name, pin, retained))
				}
				require.NoError(t, sweep.SealInventory())
				_, err = sweep.Project()
				require.NoError(t, err)
				sweep.End()
				if release != nil {
					release()
					require.Equal(t, before, s.Lookup(lease))
					require.Equal(t, tc.denial, s.inventoryDisputes[lease].kind())
					require.Equal(t, before.Revision(), s.inventoryDisputes[lease].Revision)
				} else {
					require.Equal(t, tc.want == "unknown", s.Lookup(lease).ConflictOwnersUnknown)
				}

				reopened, facts := retireBackendWithFacts(t, s, a)
				after := reopened.Lookup(lease)
				lostBackend, lost := after.LostBackend()
				t.Logf("lost=%q unknown=%t candidates=%v plan lost=%v copies=%v stripped=%v unknown=%v",
					lostBackend, after.ConflictOwnersUnknown, after.ConflictBackends, facts.LostLeases,
					facts.LostWithSurvivorCopies, facts.StrippedLeases, facts.UnknownOwnerConflicts)
				require.NotContains(t, reopened.inventoryDisputes, lease)
				require.NotContains(t, reopened.attemptAbsenceWaits, lease)
				require.False(t, reopened.CurrentLifecycle(lease).Authorized())
				require.Equal(t, tc.want == "lost", lost)
				require.Equal(t, lost, slices.Contains(facts.LostLeases, lease))
				require.Equal(t, lost && slices.Contains(tc.retained, b), slices.Contains(facts.LostWithSurvivorCopies, lease))
				require.Equal(t, tc.want == "unknown", slices.Contains(facts.UnknownOwnerConflicts, lease))
				require.Equal(t, tc.want == "stripped", slices.Contains(facts.StrippedLeases, lease))
				switch tc.want {
				case "lost":
					require.Equal(t, a, lostBackend)
				case "unknown":
					require.True(t, after.Conflict)
					require.True(t, after.ConflictOwnersUnknown)
				case "stripped":
					require.True(t, after.Conflict)
					require.False(t, after.ConflictOwnersUnknown)
					require.Empty(t, after.Attempt)
					require.Equal(t, []string{b, c}, after.ConflictBackends)
				}
				requireAdmissionBaseline(t, reopened, b, c)
				require.Equal(t, after, reopened.Lookup(lease))
			})
		}
	}
}

// Callback delivery can precede the first inventory after stopped-store
// repair. Removing a peer says nothing about the surviving attempt.
func TestRetirementBeforeFirstInventoryCallback(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, order := range []string{"together", "peer first"} {
		for _, scenario := range []string{"success", "active", "pending", "terminal", "after absence"} {
			t.Run(order+"/"+scenario, func(t *testing.T) {
				f := newReaffirmationFixture(t, false)
				initiation := f.initiation
				f = f.reopen(t)
				project := func(owner, peer bool) {
					t.Helper()
					sweep, err := f.reconciliation.BeginSweep()
					require.NoError(t, err)
					defer sweep.End()
					for _, name := range []string{"backend-a", "backend-b"} {
						pin := testBackendStorageID(name)
						var rows []backend.ProvisionInfo
						var retained []string
						if name == "backend-a" && owner {
							rows = []backend.ProvisionInfo{f.row}
						}
						if name == "backend-b" && peer {
							retained = []string{lease}
						}
						require.NoError(t, sweep.RecordProvision(name, pin, rows))
						require.NoError(t, sweep.RecordRetention(name, pin, retained))
					}
					require.NoError(t, sweep.SealInventory())
					_, err = sweep.Project()
					require.NoError(t, err)
					require.True(t, f.store.Lookup(lease).Conflict)
				}
				if order == "peer first" {
					project(false, true)
				}
				project(true, order == "together")
				s := retirePeerBeforeInventory(t, f.store)
				before := s.Lookup(lease)
				require.Equal(t, initiation.ID(), before.AttemptOperationID())
				require.Equal(t, map[string]attemptAbsenceWait{
					lease: {Backend: "backend-a", OperationID: initiation.ID()},
				}, s.attemptAbsenceWaits)
				if scenario == "after absence" {
					requireAdmissionBaseline(t, s, "backend-a")
					require.Empty(t, s.attemptAbsenceWaits)
				}
				status := backend.CallbackStatusFailed
				state := billingtypes.LEASE_STATE_ACTIVE
				switch scenario {
				case "pending":
					state = billingtypes.LEASE_STATE_PENDING
				case "terminal":
					state = billingtypes.LEASE_STATE_REJECTED
				case "success":
					status = backend.CallbackStatusSuccess
				}
				control := &callbackMutationControlPlane{leases: []billingtypes.Lease{callbackLeaseForTest(lease, state)}}
				c, err := NewOperationCoordinator(s, operation.NewRegistryWithCountObserver(nil))
				require.NoError(t, err)
				result, err := applyOperationCallbackForTest(t, coordinatorFixture{
					store: s, coordinator: c, initiation: initiation,
				}, lease, control, status)
				require.NotContains(t, s.attemptClaims, lease)
				switch scenario {
				case "success":
					require.NoError(t, err)
					require.Equal(t, StateConfirmed, s.Lookup(lease).State())
					require.Empty(t, s.Lookup(lease).Attempt)
				case "after absence":
					require.NoError(t, err)
					require.Equal(t, StateAbsent, s.Lookup(lease).State())
				default:
					require.Zero(t, control.rejects)
					require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
					require.False(t, result.DeletePayload())
					require.Equal(t, before, s.Lookup(lease))
				}
			})
		}
	}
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

// A probe on an expanded topology can certify a drain before runtime
// reconciliation ever runs. Only the surviving attempt can still own a wait.
func TestRetirementAttemptWaitAfterOfflineRepair(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"live", "repaired"} {
		t.Run(scenario, func(t *testing.T) {
			f := newR5SweepFixture(t)
			op := requireOperationID(t, "8193")
			requireTypedAttempt(t, f.store, lease, "backend-a", op)
			f.projectFull(t, []backend.ProvisionInfo{retirementOwnerRow(t)}, nil, nil,
				[]backend.RetainedLease{{LeaseUUID: lease}})
			s := retirePeerBeforeInventory(t, f.store)
			require.Contains(t, s.attemptAbsenceWaits, lease)
			path := s.db.Path()
			reopen := func() *Store {
				t.Helper()
				store, err := OpenStore(path, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
				require.NoError(t, err)
				t.Cleanup(func() { _ = store.Close() })
				return store
			}
			if scenario == "repaired" {
				require.NoError(t, s.Close())
				repair, err := OpenAttemptRepair(path, freshTestProviderUUID)
				require.NoError(t, err)
				t.Cleanup(func() { _ = repair.Close() })
				candidate, err := repair.MatchAttempt(lease, "backend-a", op)
				require.NoError(t, err)
				ctx, evidence, drain, probe := requireAttemptRepairAuthorities(t, repair, candidate)
				_, err = repair.RefuseContext(ctx, candidate, evidence, drain, probe)
				require.NoError(t, err)
				require.NoError(t, repair.Sync())
				require.NoError(t, repair.Close())
				s = reopen()
				require.Equal(t, StateAbsent, s.Lookup(lease).State())
			}
			configureEmpty := func(names ...string) error {
				t.Helper()
				observations := make(map[string]CompleteBackendObservation)
				for _, name := range names {
					observations[name] = completeBackendObservationForTest(t,
						testBackendStorageID(name), []string{}, []string{})
				}
				return s.ConfigureBackendTopologyWithCompleteObservations(names, observations)
			}
			require.NoError(t, configureEmpty("backend-a", "backend-c"))
			require.NoError(t, s.Close())
			s = reopen()
			err := configureEmpty("backend-c")
			if scenario == "live" {
				require.ErrorIs(t, err, ErrBackendTopologyInUse)
				require.True(t, s.leaseAwaitsAttemptAbsenceLocked(lease))
				return
			}
			require.NoError(t, err)
			require.Empty(t, s.attemptAbsenceWaits)
			require.NoError(t, s.Close())
			require.Empty(t, reopen().attemptAbsenceWaits)
		})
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

// Post-retirement attempt waits guard only each affected lease/backend/operation
// without blocking unrelated attempts or requiring offline peers to answer.
func TestRetirementAttemptAbsenceWaitScopedToAffectedAttempt(t *testing.T) {
	const (
		affected   = reconciliationSweepLease
		unrelatedA = "018f47a2-8b1c-7def-8123-456789abc001"
		unrelatedC = "018f47a2-8b1c-7def-8123-456789abc002"
	)
	type postRetirementHarness struct {
		store     *Store
		coord     *OperationCoordinator
		execution *ExecutionCoordinator
		rec       *ReconciliationCoordinator
	}
	bindHarness := func(t *testing.T, s *Store, backends ...string) postRetirementHarness {
		t.Helper()
		c, err := NewOperationCoordinator(s, operation.NewRegistryWithCountObserver(nil))
		require.NoError(t, err)
		execution := bindExecutionForTest(t, c, executionRuntime(backends...))
		rec, err := reconciliationCoordinatorWithReaderForTest(t, execution, &reconciliationSweepReader{})
		require.NoError(t, err)
		return postRetirementHarness{store: s, coord: c, execution: execution, rec: rec}
	}
	setup := func(t *testing.T) (*Store, operation.Initiation, operation.Initiation, operation.Initiation, backend.ProvisionInfo) {
		t.Helper()
		s := newTestStore(t)
		requireAdmissionBaseline(t, s, "backend-a", "backend-b", "backend-c")
		h := bindHarness(t, s, "backend-a", "backend-b", "backend-c")
		c := h.coord
		begin := func(lease, backendName string) operation.Initiation {
			t.Helper()
			leaseClaim := c.operations.TryClaimLeaseNow(lease)
			require.True(t, leaseClaim.Acquired())
			started := c.operations.TryInitiateProvisionClaimed(
				leaseClaim.Claim(), testProvisionInitiation(t, lease, "tenant-test", backendName),
			)
			require.True(t, started.Started())
			init := started.Capability()
			attempt := requireTypedAttempt(t, s, lease, backendName, init.ID())
			dispatch, dispatchErr := c.joinProvisionDispatch(init, attempt)
			require.NoError(t, dispatchErr)
			call := requireProvisionCall(t, c, dispatch)
			contended := c.tryClaimCallback(lease, init.ID())
			require.True(t, contended.Claimed())
			require.True(t, c.completeProvision(call, backend.ConservativeProvisionCallOutcome(nil)).Superseded())
			require.True(t, c.releaseCallback(contended.Claim()))
			require.True(t, c.operations.ReleaseLease(leaseClaim.Claim()))
			return init
		}
		initAffected := begin(affected, "backend-a")
		initUnrelatedA := begin(unrelatedA, "backend-a")
		initUnrelatedC := begin(unrelatedC, "backend-c")
		row := backend.ProvisionInfo{
			LeaseUUID: affected, BackendName: "backend-a",
			Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
			Status: backend.ProvisionStatusReady,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{
				Kind: backend.LifecycleGenerationTyped, ID: initAffected.ID().String(),
			},
		}
		// Conflict only on affected (backend-a attempt + backend-b retention).
		sweep, err := h.rec.BeginSweep()
		require.NoError(t, err)
		defer sweep.End()
		for _, name := range []string{"backend-a", "backend-b", "backend-c"} {
			pin := testBackendStorageID(name)
			var rows []backend.ProvisionInfo
			var retained []string
			if name == "backend-a" {
				rows = []backend.ProvisionInfo{row}
			}
			if name == "backend-b" {
				retained = []string{affected}
			}
			require.NoError(t, sweep.RecordProvision(name, pin, rows))
			require.NoError(t, sweep.RecordRetention(name, pin, retained))
		}
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		require.True(t, s.Lookup(affected).Conflict)
		require.False(t, s.Lookup(unrelatedA).Conflict)
		require.False(t, s.Lookup(unrelatedC).Conflict)

		s = retireBackendBeforeInventory(t, s, "backend-b")
		require.Equal(t, map[string]attemptAbsenceWait{
			affected: {Backend: "backend-a", OperationID: initAffected.ID()},
		}, s.attemptAbsenceWaits)
		return s, initAffected, initUnrelatedA, initUnrelatedC, row
	}

	failCallback := func(t *testing.T, h postRetirementHarness, lease, backendName string, init operation.Initiation) (CallbackResult, *callbackMutationControlPlane, error) {
		t.Helper()
		control := &callbackMutationControlPlane{leases: []billingtypes.Lease{callbackLeaseForTest(lease, billingtypes.LEASE_STATE_PENDING)}}
		setProviderControlPlaneForTest(t, h.execution, control)
		verifier, consumer := hmacauth.NewCallbackProofBoundary()
		callbacks, err := h.execution.AuthenticatedCallbackCoordinator(consumer)
		require.NoError(t, err)
		storageID, ok := h.coord.ExpectedBackendStorageIdentity(backendName)
		require.True(t, ok)
		body := []byte(fmt.Sprintf(
			`{"lease_uuid":%q,"status":%q,"error":"backend failed","backend_storage_id":%q}`,
			lease, backend.CallbackStatusFailed, storageID.String(),
		))
		uri := "/callbacks/provision?operation_id=" + init.ID().String()
		now := time.Unix(1700000000, 0)
		secret := "callback-apply-test-secret-0123456789"
		proof, err := verifier.VerifyRoutedWithTime(
			secret, http.MethodPost, uri, body,
			hmacauth.SignWithTime(secret, http.MethodPost, uri, body, now),
			storageID.String(), "/callbacks/provision", 5*time.Minute, time.Minute, now,
		)
		require.NoError(t, err)
		res, err := callbacks.Apply(t.Context(), proof)
		return res, control, err
	}

	t.Run("unrelated attempts progress and offline peer does not block absence clear", func(t *testing.T) {
		s, initAffected, initUnrelatedA, initUnrelatedC, _ := setup(t)
		h := bindHarness(t, s, "backend-a", "backend-c")
		require.ErrorIs(t, s.leaseSideEffectError(affected), ErrUnprojectedInventoryPositive)
		require.NoError(t, s.leaseSideEffectError(unrelatedA))
		require.NoError(t, s.leaseSideEffectError(unrelatedC))

		// Unrelated attempts on both surviving backends can be refused before any inventory.
		_, controlA, err := failCallback(t, h, unrelatedA, "backend-a", initUnrelatedA)
		require.NoError(t, err)
		require.Equal(t, 1, controlA.rejects)
		require.Equal(t, StateAbsent, s.Lookup(unrelatedA).State())

		_, controlC, err := failCallback(t, h, unrelatedC, "backend-c", initUnrelatedC)
		require.NoError(t, err)
		require.Equal(t, 1, controlC.rejects)
		require.Equal(t, StateAbsent, s.Lookup(unrelatedC).State())

		// Affected attempt stays blocked across reopen until backend-a answers both endpoints.
		path := s.db.Path()
		require.NoError(t, s.Close())
		s, err = OpenStore(path, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
		require.NoError(t, err)
		t.Cleanup(func() { _ = s.Close() })
		require.Contains(t, s.attemptAbsenceWaits, affected)
		h = bindHarness(t, s, "backend-a", "backend-c")

		res, controlAff, err := failCallback(t, h, affected, "backend-a", initAffected)
		require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
		require.Zero(t, controlAff.rejects)
		require.False(t, res.DeletePayload())
		require.Equal(t, StateAttempting, s.Lookup(affected).State())

		// Single endpoint from backend-a is insufficient.
		partial, err := h.rec.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, partial.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, partial.SealInventory())
		_, err = partial.Project()
		require.NoError(t, err)
		partial.End()
		require.Contains(t, s.attemptAbsenceWaits, affected)

		// Paired pinned absence from backend-a alone clears the wait even while backend-c is offline.
		sweep, err := h.rec.BeginSweep()
		require.NoError(t, err)
		pinA := testBackendStorageID("backend-a")
		require.NoError(t, sweep.RecordProvision("backend-a", pinA, nil))
		require.NoError(t, sweep.RecordRetention("backend-a", pinA, nil))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()
		require.False(t, s.CurrentAdmissionBaseline().Valid())
		require.Empty(t, s.attemptAbsenceWaits)
		require.NoError(t, s.leaseSideEffectError(affected))

		_, controlAff, err = failCallback(t, h, affected, "backend-a", initAffected)
		require.NoError(t, err)
		require.Equal(t, 1, controlAff.rejects)
		require.Equal(t, StateAbsent, s.Lookup(affected).State())
	})

	t.Run("present attempt keeps wait while claimed and clears on promotion", func(t *testing.T) {
		s, initAffected, _, _, row := setup(t)
		claim, ok, err := s.claimAttempt(affected, initAffected.ID())
		require.NoError(t, err)
		require.True(t, ok)

		h := bindHarness(t, s, "backend-a", "backend-c")
		sweep, err := h.rec.BeginSweep()
		require.NoError(t, err)
		pinA := testBackendStorageID("backend-a")
		require.NoError(t, sweep.RecordProvision("backend-a", pinA, []backend.ProvisionInfo{row}))
		require.NoError(t, sweep.RecordRetention("backend-a", pinA, nil))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()
		require.Contains(t, s.attemptAbsenceWaits, affected)
		require.True(t, s.releaseAttemptClaim(claim))

		// Reopen confirms durability while still unsettled.
		path := s.db.Path()
		require.NoError(t, s.Close())
		s, err = OpenStore(path, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
		require.NoError(t, err)
		t.Cleanup(func() { _ = s.Close() })
		require.Contains(t, s.attemptAbsenceWaits, affected)

		// Unclaimed paired observation promotes affected and clears the wait atomically.
		h = bindHarness(t, s, "backend-a", "backend-c")
		sweep2, err := h.rec.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep2.RecordProvision("backend-a", pinA, []backend.ProvisionInfo{row}))
		require.NoError(t, sweep2.RecordRetention("backend-a", pinA, nil))
		require.NoError(t, sweep2.SealInventory())
		_, err = sweep2.Project()
		require.NoError(t, err)
		sweep2.End()
		require.Equal(t, StateConfirmed, s.Lookup(affected).State())
		require.Empty(t, s.Lookup(affected).Attempt)
		require.Empty(t, s.attemptAbsenceWaits)
	})

	t.Run("retiring waiting backend clears wait", func(t *testing.T) {
		s, _, _, _, _ := setup(t)
		s = retireBackendBeforeInventory(t, s, "backend-a")
		_, lost := s.Lookup(affected).LostBackend()
		require.True(t, lost)
		require.Empty(t, s.attemptAbsenceWaits)
	})

	t.Run("restore refusal blocked until absence", func(t *testing.T) {
		const source, target = "restore-wait-source", "restore-wait-target"
		f := newRestoreDispatchFixture(t, source, target)
		s := f.store
		targetOp := f.initiation.ID()

		// Inject the exact wait for target before synchronous refusal.
		s.mu.Lock()
		s.attemptAbsenceWaits = map[string]attemptAbsenceWait{
			target: {Backend: "backend-a", OperationID: targetOp},
		}
		s.mu.Unlock()

		outcome, err := s.settleRestore(f.dispatch.restore, restoreSettlementRefuse)
		require.Equal(t, restoreSourceConsumed, outcome)
		require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
		require.Equal(t, StateAttempting, s.Lookup(target).State())
		require.Equal(t, targetOp, s.Lookup(target).AttemptOperationID())
	})
}

// Offline retirement must also materialize active deferred disputes when the
// retiring backend appears only in ConflictBackends (unowned holds/conflicts),
// rather than converting surviving peers or unknown owners into lostPlacement.
func TestRetirementOfDisputedUnownedConflict(t *testing.T) {
	const lease, a, b, c = reconciliationSweepLease, "backend-a", "backend-b", "backend-c"
	for _, tc := range []struct {
		name      string
		unowned   []string
		hold      bool
		dispute   inventoryDispute
		wantState string
		wantPeers []string
	}{
		{
			name: "unowned hold with peer dispute", unowned: []string{a}, hold: true,
			dispute:   inventoryDispute{Backends: []string{b, c}},
			wantState: "stripped", wantPeers: []string{b, c},
		},
		{
			name: "unowned hold with unknown owner dispute", unowned: []string{a}, hold: true,
			dispute:   inventoryDispute{Backends: []string{b}},
			wantState: "unknown",
		},
		{
			name: "unowned peer conflict with third peer dispute", unowned: []string{a, b}, hold: false,
			dispute:   inventoryDispute{Backends: []string{b, c}},
			wantState: "stripped", wantPeers: []string{b, c},
		},
		{
			name: "unowned peer conflict with ownership dispute", unowned: []string{a, b}, hold: false,
			dispute:   inventoryDispute{Backends: []string{b}, RequireConflict: true},
			wantState: "unknown",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStore(t)
			requireAdmissionBaseline(t, s, a, b, c)
			now := time.Now().UTC()
			p := Placement{
				SetAt:             now,
				Conflict:          true,
				ConflictBackends:  tc.unowned,
				untrustedPositive: tc.hold,
				revision:          1,
			}
			s.mu.Lock()
			s.revision++
			p.revision = s.revision
			encoded, err := encodePlacement(p)
			require.NoError(t, err)
			d := tc.dispute
			d.Revision = p.revision
			nextMeta := s.topologyMetadataLocked()
			nextMeta.InventoryDisputes = map[string]inventoryDispute{lease: d}
			err = s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
				if putErr := tx.Bucket(bucketName).Put([]byte(lease), encoded); putErr != nil {
					return putErr
				}
				return putTopologyMetadata(tx, nextMeta)
			})
			require.NoError(t, err)
			s.cache[lease] = p
			s.inventoryDisputes = nextMeta.InventoryDisputes
			s.mu.Unlock()

			reopened, facts := retireBackendWithFacts(t, s, a)
			after := reopened.Lookup(lease)
			_, lost := after.LostBackend()
			require.False(t, lost, "disputed unowned conflict must not become lostPlacement")
			require.NotContains(t, facts.LostLeases, lease)
			require.NotContains(t, reopened.inventoryDisputes, lease)
			switch tc.wantState {
			case "stripped":
				require.True(t, after.Conflict)
				require.False(t, after.ConflictOwnersUnknown)
				require.Equal(t, tc.wantPeers, after.ConflictBackends)
				require.Contains(t, facts.StrippedLeases, lease)
			case "unknown":
				require.True(t, after.Conflict)
				require.True(t, after.ConflictOwnersUnknown)
				require.Contains(t, facts.UnknownOwnerConflicts, lease)
				path := reopened.db.Path()
				require.NoError(t, reopened.Close())
				expectation, err := NewAuthorityExpectation(freshTestProviderUUID, []string{b, c})
				require.NoError(t, err)
				inspection, err := InspectAuthorityFile(path, expectation)
				require.NoError(t, err)
				require.NotContains(t, authorityDiagnosticCodes(inspection), "placement_lifecycle_missing")
			}
		})
	}
}
