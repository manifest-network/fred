package placement

import (
	"testing"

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
	_, err = sweep.Project(ReconciliationProjection{UntrustedPositives: map[string][]string{lease: {"backend-a"}}})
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
				projected, err := sweep.Project(ReconciliationProjection{Placements: map[string]string{lease: "backend-a"}})
				require.NoError(t, err)
				require.False(t, projected.Complete())
				sweep.End()
				for _, later := range []string{"exact", "retention only"} {
					f = f.reopen(t)
					projectIdleOwner(t, f, later)
					require.False(t, f.store.CurrentLifecycle(lease).Authorized())
					requireRetiredSource(t, f.store, false)
					require.False(t, f.store.lifecycleCache[lease].retainedOn.Valid())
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
						_, err := sweep.Project(ReconciliationProjection{})
						require.NoError(t, err)
						sweep.End()
						require.Equal(t, before, f.store.Lookup(lease))
						require.ErrorIs(t, f.store.leaseSideEffectError(lease), ErrUnprojectedInventoryPositive)
						exact := f.collect(t, "exact")
						_, err = exact.Project(ReconciliationProjection{})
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
				policy := ReconciliationProjection{Placements: map[string]string{lease: name}}
				switch cause {
				case "foreign", "foreign paired":
					row.ProviderUUID = "foreign"
					if cause == "foreign paired" {
						retained = true
						policy = ReconciliationProjection{UntrustedPositives: map[string][]string{lease: {name}}}
					}
				default:
					name = "backend-b"
					policy = ReconciliationProjection{Conflicts: map[string][]string{lease: {"backend-a", name}}}
					if cause == "other retention" {
						reported = nil
						retained = true
					}
				}
				sweep := retiredSweep(t, f, name, reported, retained, false)
				_, err := sweep.Project(policy)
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
	for _, field := range []string{"tenant", "provider"} {
		t.Run(field, func(t *testing.T) {
			f := newReaffirmationFixture(t, true).reopen(t)
			requireDeleteRecord(t, f.store, lease)
			require.True(t, f.store.lifecycleCache[lease].usable())
			row := f.row
			row.ProviderUUID, row.Tenant = "", "foreign"
			if field == "provider" {
				row.ProviderUUID, row.Tenant = "foreign", ""
			}
			projectRetiredRow(t, f, "backend-a", row)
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
	for _, prior := range []string{"live", "retired"} {
		for _, next := range []string{"exact", "wrong provider"} {
			t.Run(prior+"/"+next, func(t *testing.T) {
				f := newReaffirmationFixture(t, true)
				if prior == "retired" {
					retired, err := f.store.retireLifecycle(lease, f.store.CurrentLifecycle(lease).ID())
					require.NoError(t, err)
					require.True(t, retired.RetiredNow())
				}
				f.quarantine(t)
				before := f.store.Lookup(lease)
				first := f.collect(t, "wrong tenant")
				_, err := first.Project(ReconciliationProjection{})
				require.NoError(t, err)
				first.End()
				require.Equal(t, before, f.store.Lookup(lease))
				require.False(t, f.store.CurrentAdmissionBaseline().Valid())
				require.False(t, f.coordinator.tryClaimCallback(lease, f.initiation.ID()).Claimed())

				second := f.observeWithSibling(t, next, sibling)
				require.True(t, second.WasInFlight(lease))
				projected, err := second.Project(ReconciliationProjection{Placements: map[string]string{sibling: "backend-b"}})
				require.NoError(t, err)
				require.True(t, projected.AdmissionBaseline().Valid())
				second.End()
				require.True(t, f.store.CurrentAdmissionBaseline().Valid())
				require.Equal(t, "backend-b", f.store.Lookup(sibling).Backend)
				require.NoError(t, f.store.leaseSideEffectError(sibling))
				require.False(t, f.coordinator.tryClaimCallback(lease, f.initiation.ID()).Claimed())
				require.Equal(t, before.attemptOperationID, f.store.Lookup(lease).attemptOperationID)
				requireRetiredSource(t, f.store, false)
				f = f.reopen(t)
				projectIdleOwner(t, f, "exact")
				requireRetiredSource(t, f.store, false)
				require.False(t, f.store.CurrentLifecycle(lease).Authorized())
			})
		}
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
					projected, err := sweep.Project(ReconciliationProjection{
						Placements: map[string]string{lease: "backend-a", sibling: "backend-b"},
					})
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
