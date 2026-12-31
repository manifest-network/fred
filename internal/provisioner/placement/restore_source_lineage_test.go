package placement

import (
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

func reopenWithLifecycleRow(t *testing.T, f quarantineReaffirmationFixture, data []byte) quarantineReaffirmationFixture {
	t.Helper()
	key := []byte(reconciliationSweepLease)
	require.NoError(t, f.store.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(lifecycleCapabilityBucketName)
		if data == nil {
			return b.Delete(key)
		}
		return b.Put(key, data)
	}))
	// The historical test fixture runs a migration which prunes detached
	// tombstones. Use the production opener for every well-formed row.
	if _, err := decodeLifecycleCapability(data); err != nil && data != nil {
		return f.reopen(t) // Dedicated corrupt fixture. OpenStore rejects its bytes.
	}
	path := f.store.db.Path()
	require.NoError(t, f.store.Close())
	store, err := OpenStore(path, freshTestProviderUUID)
	require.NoError(t, err)
	return f.bindReopened(t, store)
}

func TestRestoreSourceFencedContradiction(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, cause := range []string{"generation", "tenant", "provider", "tenant alone", "provider alone", "paired"} {
		for _, owner := range []string{"retention", "retired request"} {
			t.Run(owner+"/"+cause, func(t *testing.T) {
				f := newReaffirmationFixture(t, true, operation.KindRestore).reopen(t)
				if owner == "retention" {
					projectIdleOwner(t, f, "retention only")
				} else {
					c := f.store.lifecycleCache[lease]
					c.principal, c.retired = runtimePrincipal{}, true
					data, err := encodeLifecycleCapability(c)
					require.NoError(t, err)
					f = reopenWithLifecycleRow(t, f, data)
				}
				held, err := f.store.reserveRestoreSource(lease)
				require.NoError(t, err)
				before := f.store.Lookup(lease)
				row := f.row
				switch cause {
				case "generation":
					row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
				case "tenant", "paired":
					row.Tenant = "foreign"
				case "provider":
					row.ProviderUUID = "foreign"
				case "tenant alone":
					row.Tenant, row.ProviderUUID = "foreign", ""
				case "provider alone":
					row.Tenant, row.ProviderUUID = "", "foreign"
				}
				sweep := retiredSweep(t, f, "backend-a", &row, cause == "paired", false)
				policy := ReconciliationProjection{Placements: map[string]string{lease: "backend-a"}}
				if cause == "paired" {
					policy = ReconciliationProjection{UntrustedPositives: map[string][]string{lease: {"backend-a"}}}
				}
				projected, err := sweep.Project(policy)
				require.NoError(t, err)
				require.True(t, projected.fenced(lease))
				sweep.End()
				require.Equal(t, before, f.store.Lookup(lease), "projection cannot mutate a reserved source")
				f.store.releaseRestoreSource(held)
				require.ErrorIs(t, f.store.leaseSideEffectError(lease), ErrUnprojectedInventoryPositive)
				requireRetiredSource(t, f.store, false)
				f = f.reopen(t)
				requireRetiredSource(t, f.store, false)
				require.False(t, f.store.CurrentAdmissionBaseline().Valid())
				// Even complete silence cannot erase the observed contradiction.
				requireAdmissionBaseline(t, f.store, "backend-a", "backend-b")
				for _, later := range []string{"retention only", "exact", "retention only"} {
					f = f.reopen(t)
					projectIdleOwner(t, f, later)
					requireRetiredSource(t, f.store, false)
					require.False(t, f.store.CurrentLifecycle(lease).Authorized())
				}
			})
		}
	}
}

func TestRestoreSourceFencedHoldCannotLaunderContradiction(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"wrong generation", "wrong tenant", "wrong provider"} {
		t.Run(scenario, func(t *testing.T) {
			f, saved := retiredConflict(t)
			before := requireRetiredConflict(t, f.store, saved)
			sweep := f.collect(t, scenario)
			_, err := sweep.Project(ReconciliationProjection{})
			require.NoError(t, err)
			sweep.End()
			require.Equal(t, before, requireRetiredConflict(t, f.store, saved))
			f = f.reopen(t)
			projectIdleOwner(t, f, "exact")
			requireRetiredSource(t, f.store, false)
			require.True(t, f.store.Lookup(lease).Conflict)
			require.False(t, f.store.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
		})
	}
}

func TestRestoreSourceFencedMalformedPrincipal(t *testing.T) {
	const lease = reconciliationSweepLease
	f, _ := idleRetiredOwner(t)
	held, err := f.store.reserveRestoreSource(lease)
	require.NoError(t, err)
	row := f.row
	row.Tenant, row.ProviderUUID = " ", " "
	projectRetiredRow(t, f, "backend-a", row)
	f.store.releaseRestoreSource(held)
	require.ErrorIs(t, f.store.leaseSideEffectError(lease), ErrUnprojectedInventoryPositive)
	f = f.reopen(t)
	projectIdleOwner(t, f, "exact")
	requireRetiredSource(t, f.store, true)
}

func TestRestoreSourceDamagedGenerationPreservesTeardownOwner(t *testing.T) {
	const lease = reconciliationSweepLease
	for name, data := range map[string][]byte{"missing": nil, "quarantined": []byte(evidenceFreeSentinelRow), "corrupt": []byte("{")} {
		t.Run(name, func(t *testing.T) {
			f := reopenWithLifecycleRow(t, newReaffirmationFixture(t, true), data)
			projectIdleOwner(t, f, "exact")
			f = f.reopen(t)
			require.Equal(t, StateConfirmed, f.store.Lookup(lease).State())
			require.Equal(t, "backend-a", f.store.Lookup(lease).Backend)
			requireRetiredSource(t, f.store, false)
			require.False(t, f.store.CurrentLifecycle(lease).Authorized())
			if name == "corrupt" {
				require.True(t, f.store.lifecycleCache[lease].rawCorrupt)
			} else {
				require.Equal(t, quarantinedLifecycle(), f.store.lifecycleCache[lease])
			}
			projectRetiredRow(t, f, "backend-b", f.row)
			require.Equal(t, []string{"backend-a", "backend-b"}, f.store.Lookup(lease).ConflictBackends)
			requireRetiredSource(t, f.store, false)
		})
	}
}

func TestRestoreSourceDetachedEvidenceCannotMintOwner(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, kind := range []string{"legacy tombstone", "corrupt"} {
		t.Run(kind, func(t *testing.T) {
			f, saved := idleRetiredOwner(t)
			data, err := encodeLifecycleCapability(saved)
			require.NoError(t, err)
			if kind == "corrupt" {
				data = []byte("{")
			}
			requireDeleteRecord(t, f.store, lease)
			f = reopenWithLifecycleRow(t, f, data)
			require.True(t, f.store.lifecycleCache[lease].retired || f.store.lifecycleCache[lease].rawCorrupt,
				"record after reopen: %+v", f.store.lifecycleCache[lease])
			for _, row := range []string{"exact", "retention only", "exact"} {
				projectIdleOwner(t, f, row)
				f = f.reopen(t)
				record := f.store.Lookup(lease)
				require.Equal(t, StateUnusable, record.State(), "after %s with %+v", row, f.store.lifecycleCache[lease])
				require.Empty(t, record.Backend)
				require.False(t, record.ConflictOwnersUnknown)
				requireRetiredSource(t, f.store, false)
			}
			sweep := retiredSweep(t, f, "backend-a", nil, false, false)
			defer sweep.End()
			projection, err := sweep.Project(ReconciliationProjection{})
			require.NoError(t, err)
			require.True(t, projection.HasPruneAbsence(lease), "all named owners now attest absence")
		})
	}
}

func TestRestoreSourceOlderOwnerEnteringRetention(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, kind := range []string{"typed request", "legacy", "legacy without principal", "typed inventory without principal"} {
		t.Run(kind, func(t *testing.T) {
			f := newReaffirmationFixture(t, true).reopen(t)
			if kind == "typed request" {
				c := f.store.lifecycleCache[lease]
				c.principal = runtimePrincipal{}
				data, err := encodeLifecycleCapability(c)
				require.NoError(t, err)
				f = reopenWithLifecycleRow(t, f, data)
			} else {
				requireDeleteRecord(t, f.store, lease)
				f = reopenWithLifecycleRow(t, f, nil)
				row := f.row
				if kind != "typed inventory without principal" {
					row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
				}
				if kind != "legacy" {
					row.Tenant, row.ProviderUUID = "", ""
				}
				projectRetiredRow(t, f, "backend-a", row)
			}
			before := f.store.lifecycleCache[lease]
			require.True(t, before.usable())
			projectIdleOwner(t, f, "retention only")
			f = f.reopen(t)
			requireRetiredSource(t, f.store, false)
			projectIdleOwner(t, f, "retention only")
			requireRetiredSource(t, f.store, true)
			c := f.store.lifecycleCache[lease]
			require.Equal(t, before.principal, c.principal)
			require.Equal(t, before.id, c.id)
			require.True(t, c.quarantined)
			require.False(t, f.store.CurrentLifecycle(lease).Authorized())
			require.False(t, maintenanceAuthorityAvailable(f.store.Lookup(lease), c, f.store.providerUUID))
		})
	}
}
