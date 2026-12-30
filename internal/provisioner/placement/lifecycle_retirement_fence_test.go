package placement

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/lifecycle"
)

func TestStoreDetachedRetirementFencesPriorInventory(t *testing.T) {
	for _, kind := range []string{"typed", "legacy"} {
		t.Run(kind, func(t *testing.T) {
			const lease = "detached"
			s := newTestStore(t)
			requireAdmissionBaseline(t, s, "backend-a")
			old := LifecycleObservation{Kind: LifecycleObservationLegacy}
			if kind == "typed" {
				old = LifecycleObservation{Kind: LifecycleObservationTyped, ID: requireLifecycleID(t, "8644")}
			}
			projectInventoryForTest(t, s, InventoryProjection{
				Placements: map[string]string{lease: "backend-a"},
				lifecycles: map[string]LifecycleObservation{lease: old},
			})
			requireDeleteRecord(t, s, lease)
			require.Equal(t, LifecycleVerdictTeardownOnly, s.CurrentLifecycle(lease).Verdict())

			// Inventory observes the old generation after placement deletion.
			// An authenticated teardown consumes the detached row before projection.
			fence := s.BeginInventorySession()
			observed := InventoryProjection{
				Placements: map[string]string{lease: "backend-a", "unrelated": "backend-a"},
				lifecycles: map[string]LifecycleObservation{lease: old, "unrelated": {Kind: LifecycleObservationTyped, ID: requireLifecycleID(t, "8691")}},
			}
			verdict, err := s.retireLifecycle(lease, old.ID)
			require.NoError(t, err)
			require.True(t, verdict.RetiredNow())
			require.Equal(t, LifecycleVerdictMissing, s.CurrentLifecycle(lease).Verdict())
			result, err := projectInventoryAtFenceForTest(t, s, fence, observed)
			require.NoError(t, err)
			assert.Contains(t, result.Fenced, lease)
			assert.Equal(t, StateAbsent, s.Lookup(lease).State())
			assert.Equal(t, LifecycleVerdictMissing, s.CurrentLifecycle(lease).Verdict())
			require.NotContains(t, result.Fenced, "unrelated")
			require.Equal(t, StateConfirmed, s.Lookup("unrelated").State())
			s.EndInventorySession(fence)
			require.NotContains(t, s.inventoryRevisions, lease)
			// A genuinely fresh observation of a new generation is admissible.
			fresh := requireLifecycleID(t, "8670")
			projectInventoryForTest(t, s, InventoryProjection{
				Placements: map[string]string{lease: "backend-a"},
				lifecycles: map[string]LifecycleObservation{lease: {Kind: LifecycleObservationTyped, ID: fresh}},
			})
			requireLifecycleVerdict(t, s, lease, fresh, LifecycleVerdictAuthorized)
			requireLifecycleVerdict(t, s, lease, old.ID, LifecycleVerdictStale)
		})
	}
}

func TestStoreDetachedRetirementAfterInventorySealed(t *testing.T) {
	requireRetirementAfterInventorySealed(t, true)
}

func TestStoreAttachedRetirementAfterInventorySealed(t *testing.T) {
	requireRetirementAfterInventorySealed(t, false)
}

func requireRetirementAfterInventorySealed(t *testing.T, detach bool) {
	t.Helper()
	const lease = reconciliationSweepLease
	s := newTestStore(t)
	requireAdmissionBaseline(t, s, "backend-a", "backend-b")
	op := requireOperationID(t, "8649")
	id := lifecycleIDFromOperation(t, op)
	tok := requireTypedAttempt(t, s, lease, "backend-a", op)
	ok, err := confirmAttemptForTest(s, tok)
	require.NoError(t, err)
	require.True(t, ok)
	reported := op
	want := LifecycleVerdictRetired
	if detach {
		requireDeleteRecord(t, s, lease)
		requireLifecycleVerdict(t, s, lease, id, LifecycleVerdictTeardownOnly)
		want = LifecycleVerdictMissing
	} else {
		// A conflicting row collected before retirement cannot supersede the
		// tombstone even when the retained placement itself has not changed.
		reported = requireOperationID(t, "8650")
		requireLifecycleVerdict(t, s, lease, id, LifecycleVerdictAuthorized)
	}
	before := s.Lookup(lease)
	c, err := s.BindOperationCoordinator(nil)
	require.NoError(t, err)
	e := bindExecutionForTest(t, c, executionRuntime("backend-a", "backend-b"))
	r, err := reconciliationCoordinatorWithReaderForTest(t, e, &reconciliationSweepReader{})
	require.NoError(t, err)
	sweep, err := r.BeginSweep()
	require.NoError(t, err)
	defer sweep.End()
	require.False(t, sweep.WasInFlight(lease))
	for _, name := range []string{"backend-a", "backend-b"} {
		var rows []backend.ProvisionInfo
		if name == "backend-a" {
			rows = []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: name, ProviderUUID: freshTestProviderUUID, Tenant: "tenant-test",
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: reported.String()},
				Status:              backend.ProvisionStatusReady,
			}}
		}
		require.NoError(t, sweep.RecordProvision(name, testBackendStorageID(name), rows))
		require.NoError(t, sweep.RecordRetention(name, testBackendStorageID(name), nil))
	}
	require.NoError(t, sweep.SealInventory())
	retired, err := c.retireLifecycle(lease, id)
	require.NoError(t, err)
	require.True(t, retired.RetiredNow())
	requireLifecycleVerdict(t, s, lease, id, want)
	require.Equal(t, before, s.Lookup(lease))
	projected, err := sweep.Project(ReconciliationProjection{Placements: map[string]string{lease: "backend-a"}})
	require.NoError(t, err)
	assert.Contains(t, projected.result.Fenced, lease)
	assert.Equal(t, before, projected.Record(lease))
	assert.Equal(t, before, s.Lookup(lease))
	assert.Equal(t, want, s.CurrentLifecycle(lease).Verdict())
	assert.False(t, s.CurrentLifecycle(lease).Authorized())
}

func TestStoreDetachedRetirementCommitsBeforeRevision(t *testing.T) {
	requireRetirementCommitsBeforeRevision(t, true)
}

func TestStoreAttachedRetirementCommitsBeforeRevision(t *testing.T) {
	requireRetirementCommitsBeforeRevision(t, false)
}

// A refused transaction must leave both the generation and the inventory
// cutoff untouched. A later retry must still consume it once.
func requireRetirementCommitsBeforeRevision(t *testing.T, detach bool) {
	t.Helper()
	for _, reason := range []string{"pending", "exhausted", "stale"} {
		t.Run(reason, func(t *testing.T) {
			const lease = "waiting"
			s := newTestStore(t)
			requireAdmissionBaseline(t, s, "backend-a")
			op := requireOperationID(t, "8701")
			id := lifecycleIDFromOperation(t, op)
			token := requireTypedAttempt(t, s, lease, "backend-a", op)
			applied, err := confirmAttemptForTest(s, token)
			require.NoError(t, err)
			require.True(t, applied)
			want := LifecycleVerdictRetired
			if detach {
				requireDeleteRecord(t, s, lease)
				want = LifecycleVerdictMissing
			}
			placement := s.Lookup(lease)
			fence := s.BeginInventorySession()
			defer s.EndInventorySession(fence)
			before := testRevision(s)
			saved := s.lifecycleCache[lease]
			setPending := func(put bool) {
				t.Helper()
				require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
					pending, _, err := maintenanceCommandBuckets(tx)
					if err != nil {
						return err
					}
					if put {
						return pending.Put([]byte(lease), []byte("busy"))
					}
					return pending.Delete([]byte(lease))
				}))
			}
			switch reason {
			case "pending":
				setPending(true)
				_, err := s.retireLifecycle(lease, id)
				require.ErrorIs(t, err, ErrMaintenanceCommandConflict)
				setPending(false)
			case "exhausted":
				s.revision = math.MaxUint64
				_, err := s.retireLifecycle(lease, id)
				require.ErrorContains(t, err, "placement revision exhausted")
				require.Equal(t, uint64(math.MaxUint64), testRevision(s))
				s.revision = before
			case "stale":
				verdict, err := s.retireLifecycle(lease, requireLifecycleID(t, "8702"))
				require.NoError(t, err)
				require.Equal(t, LifecycleVerdictStale, verdict.Verdict())
			}
			require.Equal(t, before, testRevision(s))
			require.NotContains(t, s.inventoryRevisions, lease)
			require.Equal(t, saved, s.lifecycleCache[lease])
			require.NoError(t, s.db.View(func(tx *bolt.Tx) error {
				capability, err := decodeLifecycleCapability(tx.Bucket(lifecycleCapabilityBucketName).Get([]byte(lease)))
				require.NoError(t, err)
				require.Equal(t, saved, capability)
				return nil
			}))
			retired, err := s.retireLifecycle(lease, id)
			require.NoError(t, err)
			require.True(t, retired.RetiredNow())
			require.Equal(t, before+1, testRevision(s))
			require.Equal(t, before+1, s.inventoryRevisions[lease])
			duplicate, err := s.retireLifecycle(lease, id)
			require.NoError(t, err)
			require.Equal(t, want, duplicate.Verdict())
			require.False(t, duplicate.RetiredNow())
			require.Equal(t, before+1, testRevision(s))
			require.Equal(t, placement, s.Lookup(lease))
			require.Equal(t, before+1, s.mutationRevisionLocked(lease))
		})
	}
}

func TestStoreAttachedRetirementFencesOnlyOlderSnapshots(t *testing.T) {
	const lease = "attached"
	s := newTestStore(t)
	requireAdmissionBaseline(t, s, "backend-a")
	projectInventoryForTest(t, s, InventoryProjection{
		Placements: map[string]string{lease: "backend-a"},
		lifecycles: map[string]LifecycleObservation{lease: {Kind: LifecycleObservationLegacy}},
	})
	before := s.Lookup(lease)
	first := s.BeginInventorySession()
	second := s.BeginInventorySession()
	retired, err := s.retireLifecycle(lease, lifecycle.ID{})
	require.NoError(t, err)
	require.True(t, retired.RetiredNow())
	require.Equal(t, before, s.Lookup(lease))
	s.EndInventorySession(first)
	require.Greater(t, s.mutationRevisionLocked(lease), second.revision)
	result, err := projectInventoryAtFenceForTest(t, s, second, InventoryProjection{
		Placements: map[string]string{lease: "backend-a", "other": "backend-a"},
		lifecycles: map[string]LifecycleObservation{lease: {Kind: LifecycleObservationLegacy}, "other": {Kind: LifecycleObservationLegacy}},
	})
	require.NoError(t, err)
	require.Contains(t, result.Fenced, lease)
	require.NotContains(t, result.Fenced, "other")
	require.Equal(t, StateConfirmed, s.Lookup("other").State())
	fresh := s.BeginInventorySession()
	defer s.EndInventorySession(fresh)
	s.EndInventorySession(second)
	require.NotContains(t, s.inventoryRevisions, lease)
	result, err = projectInventoryAtFenceForTest(t, s, fresh, InventoryProjection{
		Placements: map[string]string{lease: "backend-a"},
		lifecycles: map[string]LifecycleObservation{lease: {Kind: LifecycleObservationLegacy}},
	})
	require.NoError(t, err)
	require.NotContains(t, result.Fenced, lease)
	require.Equal(t, before, s.Lookup(lease))
	requireLifecycleVerdict(t, s, lease, lifecycle.ID{}, LifecycleVerdictRetired)
}
