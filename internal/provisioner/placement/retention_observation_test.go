package placement

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/inventory"
)

func TestCollectedInventoryPreservesRetentionIdentity(t *testing.T) {
	const name = "backend-a"
	provision := backend.ProvisionInfo{
		LeaseUUID: fencedAvailabilityOwner, BackendName: name, Tenant: "live", ProviderUUID: freshTestProviderUUID,
	}
	retained := []backend.RetainedLease{
		{LeaseUUID: fencedAvailabilityOwner, Tenant: "retained", ProviderUUID: "different-provider"},
		{LeaseUUID: fencedAvailabilitySibling, Tenant: "sibling", ProviderUUID: freshTestProviderUUID},
	}
	store, _, sweep := newCollectedInventorySweep(t, []backend.ProvisionInfo{provision}, retained)
	defer sweep.End()
	provisionReceipt, err := sweep.CollectProvisionInventory(t.Context(), name)
	require.NoError(t, err)
	retentionReceipt, err := sweep.CollectRetentionInventory(t.Context(), name)
	require.NoError(t, err)
	// Neither a later change in the backend's slice nor a caller's detached
	// view can rewrite the pair consumed by the sweep.
	retained[0].ProviderUUID = freshTestProviderUUID
	retentionReceipt.Retentions()[1].Tenant = "changed"
	response, err := sweep.RecordBackendInventory(provisionReceipt, retentionReceipt)
	require.NoError(t, err)
	require.Equal(t, BackendInventoryPartial, response.Disposition())
	require.Equal(t, []string{fencedAvailabilityOwner}, response.UntrustedLeaseUUIDs())
	_, err = sweep.RecordBackendInventory(provisionReceipt, retentionReceipt)
	require.ErrorIs(t, err, inventory.ErrInvalidSession)
	require.NoError(t, sweep.SealInventory())

	owner := sweep.sealed.Lease(store.inventoryEvidence, fencedAvailabilityOwner)
	_, ok := owner.Provision(name)
	require.False(t, ok)
	_, ok = owner.Retention(name)
	require.False(t, ok)
	overlap, ok := owner.PairedOverlap(name, testBackendStorageID(name))
	require.True(t, ok)
	require.Equal(t, "live", overlap.Provision().Tenant())
	require.Equal(t, freshTestProviderUUID, overlap.Provision().ProviderUUID())
	require.Equal(t, "retained", overlap.Retention().Tenant())
	require.Equal(t, "different-provider", overlap.Retention().ProviderUUID())
	require.Equal(t, fencedAvailabilityOwner, overlap.Retention().LeaseUUID())
	require.Equal(t, name, overlap.Retention().BackendName())

	sibling, ok := sweep.sealed.Lease(store.inventoryEvidence, fencedAvailabilitySibling).Retention(name)
	require.True(t, ok)
	require.Equal(t, "sibling", sibling.Tenant())
	require.Equal(t, freshTestProviderUUID, sibling.ProviderUUID())
}

func projectCollectedRows(t *testing.T, sweep *ReconciliationSweep) {
	t.Helper()
	defer sweep.End()
	p, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
	require.NoError(t, err)
	r, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
	require.NoError(t, err)
	_, err = sweep.RecordBackendInventory(p, r)
	require.NoError(t, err)
	require.NoError(t, sweep.SealInventory())
	_, err = sweep.Project()
	require.NoError(t, err)
}

func TestRetentionIdentityRestrictsOnlyLocalRouting(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, tc := range []struct {
		name, tenant, provider string
		permitted              bool
	}{
		{"anonymous", "", "", true},
		{"provider only", "", freshTestProviderUUID, true},
		{"tenant only", "tenant-test", "", true},
		{"complete", "tenant-test", freshTestProviderUUID, true},
		{"foreign tenant", "another", freshTestProviderUUID, false},
		{"only foreign tenant", "another", "", false},
		{"only foreign provider", "", "other", false},
		{"foreign provider", "tenant-test", "other", false},
		{"blank tenant", " ", freshTestProviderUUID, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, sweep := newCollectedInventorySweep(t, nil, []backend.RetainedLease{{
				LeaseUUID: lease, Tenant: tc.tenant, ProviderUUID: tc.provider,
			}})
			projectCollectedRows(t, sweep)
			if tc.permitted || tc.tenant == "another" {
				requireRetiredSource(t, s, true)
				res, err := s.reserveRestoreSource(lease)
				require.NoError(t, err)
				require.Equal(t, tc.permitted, res.allows(s.Lookup(lease), testBackendRequestSnapshot(t), s.providerUUID))
				s.releaseRestoreSource(res)
			} else {
				requireRetiredSource(t, s, false)
			}
			path := s.db.Path()
			require.NoError(t, s.Close())
			reopened, err := newStoreForTest(path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			if tc.name != "blank tenant" {
				projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")
			}
			require.False(t, reopened.CurrentLifecycle(lease).Authorized())
			require.False(t, reopened.lifecycleCache[lease].principal.valid())
			target := requireOperationID(t, "4885")
			claim, err := beginTestRestore(t, reopened, reopened.CurrentAdmissionBaseline(), lease, "target", target)
			if tc.permitted {
				require.NoError(t, err)
				require.True(t, claim.Valid())
				applied, err := reopened.refuseRestore(claim)
				require.NoError(t, err)
				require.True(t, applied)
			} else {
				require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
				require.False(t, claim.Valid())
			}
			require.Equal(t, StateAbsent, reopened.Lookup("target").State())
			require.Empty(t, reopened.restoreClaims)
		})
	}
}

func TestInventoryFirstForeignProvisionCannotCreateAuthority(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, kind := range []backend.LifecycleGenerationKind{backend.LifecycleGenerationLegacy, backend.LifecycleGenerationTyped} {
		row := backend.ProvisionInfo{
			LeaseUUID: lease, BackendName: "backend-a", ProviderUUID: "different-provider", Tenant: "tenant-test",
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: kind},
		}
		if kind == backend.LifecycleGenerationTyped {
			row.LifecycleGeneration.ID = requireLifecycleID(t, "9118").String()
		}
		s, _, sweep := newCollectedInventorySweep(t, []backend.ProvisionInfo{row}, nil)
		projectCollectedRows(t, sweep)
		require.Equal(t, StateUnusable, s.Lookup(lease).State())
		require.False(t, s.CurrentLifecycle(lease).Authorized())
		requireRetiredSource(t, s, false)
		projectRetentionOnlyInventoryForTest(t, s, lease, "backend-a")
		requireRetiredSource(t, s, false)
	}
}

func TestRestoreSourceCannotUseAnEmptyQuarantine(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, data := range [][]byte{nil, []byte(evidenceFreeSentinelRow)} {
		f, _ := idleRetiredOwner(t)
		requireDeleteRecord(t, f.store, lease)
		projectIdleOwner(t, f, "retention only")
		f = reopenWithLifecycleRow(t, f, data)
		requireRetiredSource(t, f.store, false)
		f = f.reopen(t)
		requireRetiredSource(t, f.store, false)
		// An empty quarantine sentinel is neither a first discovery nor a usable
		// live owner, so a later retention sweep must not upgrade it to routeLocal.
		projectIdleOwner(t, f, "retention only")
		requireRetiredSource(t, f.store, false)
	}
}

func TestRouteRestrictionWhileReservedSurvivesSilence(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, tenant := range []string{"tenant-test", "different-tenant"} {
		t.Run(tenant, func(t *testing.T) {
			retained := []backend.RetainedLease{{LeaseUUID: lease}}
			store, authority, initial := newCollectedInventorySweep(t, nil, retained)
			projectCollectedRows(t, initial)
			source, err := store.reserveRestoreSource(lease)
			require.NoError(t, err)
			before := store.Lookup(lease)
			retained[0].Tenant = tenant
			sweep, err := authority.BeginSweep()
			require.NoError(t, err)
			projectCollectedRows(t, sweep)
			require.Equal(t, before, store.Lookup(lease))
			store.mu.RLock()
			_, stale := store.reservedSourceLocked(source)
			store.mu.RUnlock()
			store.releaseRestoreSource(source)
			require.ErrorIs(t, stale, ErrRestoreSourceUnavailable)

			path := store.db.Path()
			require.NoError(t, store.Close())
			reopened, err := newStoreForTest(path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			requireRetiredSource(t, reopened, false)
			baseline := requireAdmissionBaseline(t, reopened, "backend-a")
			require.True(t, baseline.Valid())
			require.False(t, reopened.CurrentLifecycle(lease).Authorized())
			require.False(t, reopened.lifecycleCache[lease].principal.valid())
			require.Empty(t, reopened.inventoryDisputes)
			res, err := reopened.reserveRestoreSource(lease)
			require.NoError(t, err)
			defer reopened.releaseRestoreSource(res)
			require.Equal(t, tenant == "tenant-test", res.allows(reopened.Lookup(lease),
				testBackendRequestSnapshot(t), reopened.providerUUID))
		})
	}
}

func TestInventoryDetachedOwnerIncludesAllPhysicalCandidates(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, kind := range []string{"retained", "live"} {
		t.Run(kind, func(t *testing.T) {
			f := newReaffirmationFixture(t, true).reopen(t)
			requireDeleteRecord(t, f.store, lease)
			var row *backend.ProvisionInfo
			if kind == "live" {
				row = &f.row
			}
			sweep := retiredSweep(t, f, "backend-b", row, kind == "retained", false)
			_, err := sweep.Project()
			require.NoError(t, err)
			sweep.End()
			f = f.reopen(t)
			require.Equal(t, []string{"backend-a", "backend-b"}, f.store.Lookup(lease).ConflictBackends)
			requireRetiredSource(t, f.store, false)
		})
	}
}

func TestRetentionContradictoryField(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, sample := range []struct {
		name, tenant, provider string
		denied                 bool
	}{
		{"blank-foreign", " ", "foreign-provider", true},
		{"empty-foreign", "", "foreign-provider", true},
		{"blank-local", " ", freshTestProviderUUID, false},
	} {
		for _, lane := range []string{"retention", "paired", "held-retention", "held-paired"} {
			t.Run(sample.name+"/"+lane, func(t *testing.T) {
				provisions := []backend.ProvisionInfo{{LeaseUUID: fencedAvailabilitySibling, BackendName: "backend-a"}}
				retained := []backend.RetainedLease{{LeaseUUID: lease}}
				store, authority, initial := newCollectedInventorySweep(t, provisions, retained)
				projectCollectedRows(t, initial)
				requireRetiredSource(t, store, true)
				var reservation *restoreSourceReservation
				if lane == "held-retention" || lane == "held-paired" {
					var err error
					reservation, err = store.reserveRestoreSource(lease)
					require.NoError(t, err)
				}
				if lane == "paired" || lane == "held-paired" {
					provisions[0].LeaseUUID = lease
				}
				retained[0].Tenant, retained[0].ProviderUUID = sample.tenant, sample.provider
				sweep, err := authority.BeginSweep()
				require.NoError(t, err)
				projectCollectedRows(t, sweep)
				if reservation != nil {
					store.releaseRestoreSource(reservation)
				}
				path := store.db.Path()
				require.NoError(t, store.Close())
				reopened, err := OpenStore(path, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, reopened.Close()) })
				projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")
				require.False(t, reopened.CurrentLifecycle(lease).Authorized())
				claim, err := beginTestRestore(t, reopened, reopened.CurrentAdmissionBaseline(), lease, "target", requireOperationID(t, "4865"))
				if sample.denied {
					require.False(t, claim.Valid(), "foreign provider was forgotten after reopen and anonymous retention")
					require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
					require.Equal(t, StateAbsent, reopened.Lookup("target").State())
				} else {
					require.NoError(t, err)
					require.True(t, claim.Valid())
					done, err := reopened.refuseRestore(claim)
					require.NoError(t, err)
					require.True(t, done)
				}
			})
		}
	}
}

func TestRetainedTenantSurvivesRefusedAttempt(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, mode := range []string{"no attempt", "refused provision"} {
		t.Run(mode, func(t *testing.T) {
			s, _, sweep := newCollectedInventorySweep(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-test"}})
			projectCollectedRows(t, sweep)
			require.Equal(t, "tenant-test", s.lifecycleCache[lease].localTenant)
			if mode == "refused provision" {
				token := requireTypedAttempt(t, s, lease, "backend-a", requireOperationID(t, "8101"))
				refused, err := refuseAttemptForTest(s, token)
				require.NoError(t, err)
				require.True(t, refused)
			}
			path := s.db.Path()
			require.NoError(t, s.Close())
			reopened, err := OpenStore(path, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")
			held, err := reopened.reserveRestoreSource(lease)
			require.NoError(t, err)
			defer reopened.releaseRestoreSource(held)
			original := testBackendRequestSnapshot(t)
			other, err := newBackendRequestSnapshot("other-tenant", original.ProviderUUID(), original.Items())
			require.NoError(t, err)
			id := requireOperationID(t, "8102")
			claim, err := reopened.beginReservedRestore(reopened.CurrentAdmissionBaseline(), held, "target", id, other, testCallbackPair(id))
			require.ErrorIs(t, err, ErrRestoreSourceUnavailable, "a refused attempt and an anonymous report must not broaden the prior route")
			require.False(t, claim.Valid())
			require.Equal(t, StateAbsent, reopened.Lookup("target").State())
		})
	}
}

func TestWithdrawnGenerationSurvivesRefusedAttempt(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, mode := range []string{"no attempt", "refused provision"} {
		t.Run(mode, func(t *testing.T) {
			f := newReaffirmationFixture(t, true).reopen(t)
			original := f.store.lifecycleCache[lease]
			projectIdleOwner(t, f, "wrong tenant")
			require.Equal(t, StateConfirmed, f.store.Lookup(lease).State())
			requireRetiredSource(t, f.store, false)
			if mode == "refused provision" {
				token := requireTypedAttempt(t, f.store, lease, "backend-a", requireOperationID(t, "8103"))
				refused, err := refuseAttemptForTest(f.store, token)
				require.NoError(t, err)
				require.True(t, refused)
			}
			f = f.reopen(t)
			projectIdleOwner(t, f, "retention only")
			requireRetiredSource(t, f.store, false)
			require.Equal(t, original.id, f.store.lifecycleCache[lease].id)
		})
	}
}

func TestPriorTenantDuringNewAttempt(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, mode := range []string{"matching tenant", "conflicting tenant"} {
		t.Run(mode, func(t *testing.T) {
			f, _ := idleRetiredOwner(t)
			requireDeleteRecord(t, f.store, lease)
			row := f.row
			row.Tenant, row.ProviderUUID = "", ""
			projectRetiredRow(t, f, "backend-a", row)
			sweep := retiredSweep(t, f, "backend-a", &f.row, false, true)
			_, err := sweep.Project()
			require.NoError(t, err)
			sweep.End()
			original := f.store.lifecycleCache[lease]
			require.Equal(t, f.row.Tenant, original.localTenant)
			require.False(t, original.principal.valid())
			requireTypedAttempt(t, f.store, lease, "backend-a", requireOperationID(t, "8104"))
			row = f.row
			if mode == "conflicting tenant" {
				row.Tenant = "other-tenant"
			}
			projectRetiredRow(t, f, "backend-a", row)
			f = f.reopen(t)
			if mode == "conflicting tenant" {
				require.Equal(t, StateUnusable, f.store.Lookup(lease).State())
			} else {
				require.Equal(t, StateConfirmed, f.store.Lookup(lease).State())
			}
		})
	}
}

func TestOlderTenantFirstReportedDuringAttempt(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, mode := range []string{"before attempt", "during attempt", "first generation during attempt"} {
		t.Run(mode, func(t *testing.T) {
			f, _ := idleRetiredOwner(t)
			requireDeleteRecord(t, f.store, lease)
			if mode != "first generation during attempt" {
				row := f.row
				if mode == "during attempt" {
					row.Tenant, row.ProviderUUID = "", ""
				}
				projectRetiredRow(t, f, "backend-a", row)
			}
			id := requireOperationID(t, "8105")
			requireTypedAttempt(t, f.store, lease, "backend-a", id)
			projectRetiredRow(t, f, "backend-a", f.row)
			refused, err := refuseOperationForTest(f.store, lease, "backend-a", id)
			require.NoError(t, err)
			require.True(t, refused)
			f = f.reopen(t)
			held, err := f.store.reserveRestoreSource(lease)
			require.NoError(t, err)
			defer f.store.releaseRestoreSource(held)
			original := testBackendRequestSnapshot(t)
			require.Equal(t, original.Tenant(), f.row.Tenant)
			other, err := newBackendRequestSnapshot("other-tenant", original.ProviderUUID(), original.Items())
			require.NoError(t, err)
			require.True(t, held.allows(f.store.Lookup(lease), original, f.store.providerUUID))
			require.False(t, held.allows(f.store.Lookup(lease), other, f.store.providerUUID))
		})
	}
}
