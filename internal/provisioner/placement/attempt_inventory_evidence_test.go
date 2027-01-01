package placement

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

func TestAttemptInventoryRejectsTruncatedOwner(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, marker := range []string{"intact", "missing"} {
		for _, generation := range []string{"earlier", "legacy"} {
			for _, fields := range []string{"tenant only", "provider only", "blank tenant", "blank provider", "omitted", "complete"} {
				t.Run(marker+"/"+generation+"/"+fields, func(t *testing.T) {
					f := newReaffirmationFixture(t, false).reopen(t)
					pending := f.store.Lookup(lease).AttemptMetadata().OperationID()
					require.True(t, pending.Valid())
					if marker == "missing" {
						f = reopenWithLifecycleRow(t, f, nil)
					}
					row := f.row
					row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
					if generation == "earlier" {
						row.LifecycleGeneration = &backend.LifecycleGenerationObservation{
							Kind: backend.LifecycleGenerationTyped,
							ID:   requireLifecycleID(t, "8611").String(),
						}
					}
					switch fields {
					case "tenant only":
						row.ProviderUUID = ""
					case "provider only":
						row.Tenant = ""
					case "blank tenant":
						row.Tenant = " "
					case "blank provider":
						row.ProviderUUID = " "
					case "omitted":
						row.Tenant, row.ProviderUUID = "", ""
					}
					projectRetiredRow(t, f, "backend-a", row)
					f = f.reopen(t)
					p := f.store.Lookup(lease)
					require.Equal(t, "backend-a", p.Attempt)
					if fields == "complete" || fields == "omitted" {
						require.Equal(t, StateConfirmed, p.State())
						require.Equal(t, "backend-a", p.Backend)
						require.Equal(t, pending, p.AttemptMetadata().OperationID())
						return
					}
					require.Equal(t, StateUnusable, p.State())
					require.True(t, p.CanResolveUntrustedPositive("backend-a"))
					require.Empty(t, p.Backend)
					require.False(t, f.store.CurrentLifecycle(lease).Authorized())
					requireRetiredSource(t, f.store, false)
					if marker == "intact" {
						projectRetiredRow(t, f, "backend-a", f.row)
						require.Empty(t, f.store.Lookup(lease).Attempt)
						require.Equal(t, lifecycleIDFromOperation(t, pending), f.store.CurrentLifecycle(lease).ID())
					}
				})
			}
		}
	}
}

func TestAttemptInventoryDamagedMarker(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"unusable observation", "detached owner", "detached owner with partial principal"} {
		t.Run(scenario, func(t *testing.T) {
			f := newReaffirmationFixture(t, false)
			row := f.row
			if scenario == "unusable observation" {
				f = reopenWithLifecycleRow(t, f, nil)
				row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationUnusable}
			} else {
				data, err := encodeLifecycleCapability(lifecycleCapability{
					backend: "backend-b",
					id:      requireLifecycleID(t, "8612"),
				})
				require.NoError(t, err)
				f = reopenWithLifecycleRow(t, f, data)
				if scenario == "detached owner with partial principal" {
					row.Tenant = ""
				}
			}
			projectRetiredRow(t, f, "backend-a", row)
			f = f.reopen(t)
			p := f.store.Lookup(lease)
			require.Equal(t, StateUnusable, p.State())
			require.Empty(t, p.Backend)
			require.Equal(t, "backend-a", p.Attempt)
			if scenario == "unusable observation" {
				require.True(t, p.CanResolveUntrustedPositive("backend-a"))
			} else {
				require.Equal(t, []string{"backend-a", "backend-b"}, p.ConflictBackends)
				require.False(t, p.CanResolveUntrustedPositive("backend-a"))
			}
			requireRetiredSource(t, f.store, false)
		})
	}
}

// A refused attempt must not expose bytes belonging to an unverified incumbent.
func TestAttemptInventoryPartialOwnerCannotSurviveRefusal(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newReaffirmationFixture(t, false).reopen(t)
	id := f.store.Lookup(lease).AttemptMetadata().OperationID()
	row := f.row
	row.Tenant = ""
	row.LifecycleGeneration = &backend.LifecycleGenerationObservation{
		Kind: backend.LifecycleGenerationTyped,
		ID:   requireLifecycleID(t, "8613").String(),
	}
	projectRetiredRow(t, f, "backend-a", row)
	_, err := refuseOperationForTest(f.store, lease, "backend-a", id)
	require.NoError(t, err)
	f = f.reopen(t)
	requireRetiredSource(t, f.store, false)
	require.False(t, f.store.CurrentLifecycle(lease).Authorized())
}

// The older owner and exact pending request share a backend, but the
// owner's transition to retention only withdraws inventory authority.
func retainedIncumbentWithAttempt(t *testing.T, legacy bool) quarantineReaffirmationFixture {
	t.Helper()
	const lease = reconciliationSweepLease
	f := newReaffirmationFixture(t, false).reopen(t)
	earlier := "wrong generation"
	if legacy {
		earlier = "legacy generation"
	}
	projectIdleOwner(t, f, earlier)
	require.Equal(t, "backend-a", f.store.Lookup(lease).Backend)
	projectIdleOwner(t, f, "retention only")
	f = f.reopen(t)
	c := f.store.lifecycleCache[lease]
	require.True(t, c.quarantined)
	require.Equal(t, "backend-a", c.backend)
	require.Equal(t, !legacy, c.id.Valid())
	require.Equal(t, f.row.LifecycleGeneration.ID, c.attemptID.String())
	return f
}

func TestQuarantinedAttemptRetainsCallbackAuthority(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"typed", "legacy", "temporary hold", "receipt before claim", "claim before receipt", "restart", "later silence"} {
		t.Run(scenario, func(t *testing.T) {
			f := retainedIncumbentWithAttempt(t, scenario == "legacy")
			original := f.store.Lookup(lease).AttemptMetadata()
			saved := f.store.lifecycleCache[lease]
			if scenario == "temporary hold" {
				projectIdleOwner(t, f, "missing principal")
				require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
				unnamed := f.row
				unnamed.Tenant, unnamed.ProviderUUID = "", ""
				projectRetiredRow(t, f, "backend-a", unnamed)
				require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
				projectIdleOwner(t, f, "missing peer")
				require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
				f = f.reopen(t)
			}
			claim := func() RecoveryCallbackClaim {
				t.Helper()
				a := f.coordinator.tryClaimRecoveryCallback(lease, original.OperationID())
				require.True(t, a.Claimed(), "%v", a.Err())
				return a.Claim()
			}
			var live RecoveryCallbackClaim
			if scenario == "claim before receipt" {
				live = claim()
			}
			sweep := f.observe(t, "exact")
			if scenario == "receipt before claim" {
				live = claim()
			}
			_, err := sweep.Project()
			require.NoError(t, err)
			sweep.End()
			if scenario == "restart" {
				f = f.reopen(t)
			}
			require.NotContains(t, f.store.inventoryDisputes, lease)
			require.Equal(t, original, f.store.Lookup(lease).AttemptMetadata())
			require.Equal(t, saved, f.store.lifecycleCache[lease])
			require.False(t, f.store.CurrentLifecycle(lease).Authorized())
			requireRetiredSource(t, f.store, false)
			if !live.Valid() {
				live = claim()
			}
			require.ErrorIs(t, f.coordinator.finishRefusedRecoveryCallback(live, callbackLeaseTerminal), ErrUnprojectedInventoryPositive)
			require.Equal(t, original, f.store.Lookup(lease).AttemptMetadata())
			if scenario == "later silence" {
				silent := retiredSweep(t, f, "backend-a", nil, false, false)
				_, err = silent.Project()
				require.NoError(t, err)
				silent.End()
				require.NoError(t, f.coordinator.finishRefusedRecoveryCallback(claim(), callbackLeaseTerminal))
				require.Empty(t, f.store.Lookup(lease).Attempt)
				require.Equal(t, clearAttemptLifecycle(saved, "backend-a", original.OperationID()), f.store.lifecycleCache[lease])
				require.False(t, f.store.CurrentLifecycle(lease).Authorized())
				return
			}
			require.NoError(t, f.coordinator.finishConfirmedRecoveryCallback(claim()))
			require.Empty(t, f.store.Lookup(lease).Attempt)
			require.Equal(t, promoteAttemptLifecycle("backend-a", original.OperationID(), original.RequestSnapshot()), f.store.lifecycleCache[lease])
		})
	}
}

func TestQuarantinedAttemptStillRejectsContradictions(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"third generation", "tenant only", "provider only", "wrong marker", "missing marker", "foreign backend"} {
		t.Run(scenario, func(t *testing.T) {
			f := retainedIncumbentWithAttempt(t, true)
			row := f.row
			switch scenario {
			case "third generation":
				row.LifecycleGeneration = &backend.LifecycleGenerationObservation{
					Kind: backend.LifecycleGenerationTyped, ID: requireLifecycleID(t, "8615").String(),
				}
			case "tenant only":
				row.Tenant, row.ProviderUUID = "other-tenant", ""
			case "provider only":
				row.Tenant, row.ProviderUUID = "", "other-provider"
			default:
				c := f.store.lifecycleCache[lease]
				switch scenario {
				case "wrong marker":
					c.attemptID = requireLifecycleID(t, "8616")
				case "missing marker":
					c = clearAttemptLifecycle(c, "backend-a", f.store.Lookup(lease).AttemptOperationID())
				case "foreign backend":
					c.backend = "backend-b"
				}
				data, err := encodeLifecycleCapability(c)
				require.NoError(t, err)
				f = reopenWithLifecycleRow(t, f, data)
			}
			projectRetiredRow(t, f, "backend-a", row)
			p := f.store.Lookup(lease)
			require.Equal(t, StateUnusable, p.State())
			require.False(t, p.CanResolveUntrustedPositive("backend-a"))
			require.False(t, f.store.CurrentLifecycle(lease).Authorized())
		})
	}
}

func TestQuarantinedAttemptSeparatesIncumbentTenant(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newR5SweepFixture(t)
	row := backend.ProvisionInfo{
		LeaseUUID: lease, BackendName: "backend-a", Tenant: "older-tenant", ProviderUUID: freshTestProviderUUID,
		LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
	}
	f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
	f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: row.Tenant}}, nil, nil)
	op := requireOperationID(t, "8617")
	requireTypedAttempt(t, f.store, lease, "backend-a", op)
	saved := f.store.lifecycleCache[lease]
	require.True(t, saved.quarantined)
	require.True(t, saved.localStorage.Valid())
	row.Tenant, row.LifecycleGeneration = "tenant-test", nil
	f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
	// An Unknown live generation naming the cross-tenant attempt places a
	// reversible hold (blocking premature refusal or incumbent restore) without
	// destroying the attempt; exact Typed(op) lifts the hold cleanly.
	require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
	require.Equal(t, "backend-a", f.store.Lookup(lease).Attempt)
	row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: op.String()}
	f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
	require.Equal(t, op, f.store.Lookup(lease).AttemptOperationID())
	require.Equal(t, saved, f.store.lifecycleCache[lease])
	requireRetiredSource(t, f.store, false)
	a := f.coordinator.tryClaimRecoveryCallback(lease, op)
	require.True(t, a.Claimed())
	require.NoError(t, f.coordinator.finishConfirmedRecoveryCallback(a.Claim()))
	require.Equal(t, "tenant-test", f.store.lifecycleCache[lease].principal.tenant)
	require.False(t, f.store.lifecycleCache[lease].localStorage.Valid())
}

func TestQuarantinedAttemptNeedsIntactBindingToLiftHold(t *testing.T) {
	const lease = reconciliationSweepLease
	for name, row := range map[string][]byte{"missing": nil, "sentinel": []byte(evidenceFreeSentinelRow), "corrupt": []byte("{")} {
		t.Run(name, func(t *testing.T) {
			f := retainedIncumbentWithAttempt(t, false)
			op := f.store.Lookup(lease).AttemptOperationID()
			projectIdleOwner(t, f, "missing principal")
			f = reopenWithLifecycleRow(t, f, row)
			projectIdleOwner(t, f, "exact")
			require.True(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
			require.False(t, f.coordinator.tryClaimRecoveryCallback(lease, op).Claimed())
			require.False(t, f.store.CurrentLifecycle(lease).Authorized())
			require.Equal(t, name == "corrupt", f.store.lifecycleCache[lease].rawCorrupt)
		})
	}
}
