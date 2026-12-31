package placement

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/provisioner/lifecycle"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

// A deprovision callback can consume a generation while the placement
// still routes retained data. Restart cannot turn an exact tombstone into
// an inconsistent record or make it authorize a second callback.
func TestStoreReopenRetiredConfirmedGeneration(t *testing.T) {
	const lease = "lease"
	for _, fault := range []string{"exact", "owner", "generation", "missing-generation", "tenant", "provider", "attempt", "quarantine"} {
		t.Run(fault, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "placements.db")
			s, err := newStoreForTest(path)
			require.NoError(t, err)
			requireAdmissionBaseline(t, s, "backend-a", "backend-b")
			op := requireOperationID(t, "8658")
			id, other := lifecycleIDFromOperation(t, op), requireLifecycleID(t, "8659")
			token := requireTypedAttempt(t, s, lease, "backend-a", op)
			confirmed, err := confirmAttemptForTest(s, token)
			require.NoError(t, err)
			require.True(t, confirmed)
			verdict, err := s.retireLifecycle(lease, id)
			require.NoError(t, err)
			require.True(t, verdict.RetiredNow())
			requireLifecycleVerdict(t, s, lease, id, LifecycleVerdictRetired)
			before := s.Lookup(lease)
			require.Equal(t, op, before.attemptOperationID)
			saved := s.lifecycleCache[lease]
			require.True(t, saved.principal.valid())
			switch fault {
			case "owner":
				saved.backend = "backend-b"
			case "generation":
				saved.id = other
			case "missing-generation":
				saved.id = lifecycle.ID{}
			case "tenant":
				saved.principal.tenant = "changed"
			case "provider":
				saved.principal.providerUUID = "7508b050-ad62-41a5-8484-79270ffa36e6"
				require.NotEqual(t, s.providerUUID, saved.principal.providerUUID)
			case "attempt":
				saved.attemptBackend = "backend-a"
				saved.attemptID = other
			case "quarantine":
				saved.quarantined = true
			}
			if fault != "exact" {
				encoded, err := encodeLifecycleCapability(saved)
				require.NoError(t, err)
				require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
					return tx.Bucket(lifecycleCapabilityBucketName).Put([]byte(lease), encoded)
				}))
			}
			require.NoError(t, s.Close())

			reopened, err := newStoreForTest(path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			after := reopened.Lookup(lease)
			require.Equal(t, StateConfirmed, after.State())
			require.Equal(t, before.Revision(), after.Revision())
			require.Equal(t, op, after.attemptOperationID)
			claim, claimed, err := reopened.claimAttempt(lease, op)
			require.NoError(t, err)
			require.False(t, claimed)
			require.Zero(t, claim)
			value := reopened.lifecycleCache[lease]
			require.False(t, maintenanceAuthorityAvailable(after, value, saved.principal.providerUUID))
			require.False(t, maintenanceAuthorityAvailable(after, value, reopened.providerUUID))
			if fault != "exact" {
				requireLifecycleVerdict(t, reopened, lease, id, LifecycleVerdictUnusable)
				require.False(t, value.usable())
				require.Error(t, adoptableQuarantine(after, value, "backend-a", reopened.providerUUID))
				requireLifecycleVerdict(t, reopened, lease, lifecycle.ID{}, LifecycleVerdictUnusable)
				require.Equal(t, "unusable", authorityLifecycleVerdict(value, true))
				return
			}
			requireLifecycleVerdict(t, reopened, lease, id, LifecycleVerdictRetired)
			requireLifecycleVerdict(t, reopened, lease, other, LifecycleVerdictStale)
			requireLifecycleVerdict(t, reopened, lease, lifecycle.ID{}, LifecycleVerdictStale)
			require.Equal(t, saved, value)
			current := reopened.CurrentLifecycle(lease)
			require.True(t, current.Retired())
			require.False(t, current.Authorized())
			require.False(t, current.RetiredNow())
			require.True(t, lifecycleBindingMatches(after, value))
			require.Equal(t, "retired", authorityLifecycleVerdict(value, true))
			duplicate, err := reopened.retireLifecycle(lease, id)
			require.NoError(t, err)
			require.True(t, duplicate.Retired())
			require.False(t, duplicate.RetiredNow())
			require.Equal(t, saved, reopened.lifecycleCache[lease])
			requireDeleteRecord(t, reopened, lease)
			requireLifecycleVerdict(t, reopened, lease, id, LifecycleVerdictMissing)
		})
	}
}

// Reset the process-local owners, leaving the recorded topology and the
// retained generation as they were at the last committed write.
func (f quarantineReaffirmationFixture) reopen(t *testing.T) quarantineReaffirmationFixture {
	t.Helper()
	path := f.store.db.Path()
	require.NoError(t, f.store.Close())
	store, err := newStoreForTest(path)
	require.NoError(t, err)
	return f.bindReopened(t, store)
}

func (f quarantineReaffirmationFixture) bindReopened(t *testing.T, store *Store) quarantineReaffirmationFixture {
	t.Helper()
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	coordinator, err := NewOperationCoordinator(store, operation.NewRegistryWithCountObserver(nil))
	require.NoError(t, err)
	execution := bindExecutionForTest(t, coordinator, executionRuntime("backend-a", "backend-b"))
	reconciliation, err := reconciliationCoordinatorWithReaderForTest(t, execution, &reconciliationSweepReader{})
	require.NoError(t, err)
	return quarantineReaffirmationFixture{
		coordinatorFixture: coordinatorFixture{store: store, coordinator: coordinator},
		reconciliation:     reconciliation, row: f.row,
	}
}

func retiredConflict(t *testing.T) (quarantineReaffirmationFixture, lifecycleCapability) {
	t.Helper()
	const lease = reconciliationSweepLease
	f := newReaffirmationFixture(t, true)
	op := f.initiation.ID()
	// Demonstrate the matching callback is claimable before retirement.
	live := f.coordinator.tryClaimCallback(lease, op)
	require.True(t, live.Claimed(), "%v", live.Err())
	require.Equal(t, OperationGenerationConfirmed, live.Claim().Generation())
	require.True(t, f.coordinator.releaseCallback(live.Claim()))
	retired, err := f.store.retireLifecycle(lease, lifecycleIDFromOperation(t, op))
	require.NoError(t, err)
	require.True(t, retired.RetiredNow())
	saved := f.store.lifecycleCache[lease]
	f.quarantine(t)
	return f, saved
}

func requireRetiredConflict(t *testing.T, s *Store, saved lifecycleCapability) Placement {
	t.Helper()
	const lease = reconciliationSweepLease
	p := s.Lookup(lease)
	require.Equal(t, StateUnusable, p.State())
	require.True(t, p.Conflict)
	require.True(t, p.untrustedPositive)
	require.Equal(t, []string{"backend-a"}, p.ConflictBackends)
	require.Equal(t, saved, s.lifecycleCache[lease])
	requireLifecycleVerdict(t, s, lease, saved.id, LifecycleVerdictUnusable)
	require.Equal(t, LifecycleVerdictUnusable, s.CurrentLifecycle(lease).Verdict())
	again, err := s.retireLifecycle(lease, saved.id)
	require.NoError(t, err)
	require.Equal(t, LifecycleVerdictUnusable, again.Verdict())
	return p
}

func requireRetirementPreserved(t *testing.T, f quarantineReaffirmationFixture, before Placement, saved lifecycleCapability) {
	t.Helper()
	const lease = reconciliationSweepLease
	after := f.store.Lookup(lease)
	require.Equal(t, StateConfirmed, after.State())
	require.Equal(t, "backend-a", after.Backend)
	require.Empty(t, after.Attempt)
	// The projection consumes only the observation conflict. Reopening
	// also issues new in-memory revisions for the same durable operation.
	before.Conflict, before.untrustedPositive = false, false
	before.ConflictBackends = nil
	before.revision, before.recordRevision = after.revision, after.recordRevision
	require.Equal(t, before, after)
	actual := f.store.lifecycleCache[lease]
	require.Equal(t, saved, actual)
	requireLifecycleVerdict(t, f.store, lease, saved.id, LifecycleVerdictRetired)
	require.False(t, maintenanceAuthorityAvailable(after, actual, f.store.providerUUID))
	require.True(t, f.store.CurrentLifecycle(lease).Retired())
	op := after.attemptOperationID
	if f.initiation.Valid() {
		require.True(t, f.coordinator.operations.Contains(lease))
		claim := f.coordinator.tryClaimCallback(lease, op)
		require.False(t, claim.Claimed())
		require.Equal(t, operation.SettlementInvalid, claim.Outcome())
		require.ErrorIs(t, claim.Err(), ErrOperationSettlementGenerationUnavailable)
		return
	}
	require.False(t, f.coordinator.operations.Contains(lease))
	recovery := f.coordinator.tryClaimRecoveryCallback(lease, op)
	require.False(t, recovery.Claimed())
	require.Equal(t, RecoveryCallbackNotFound, recovery.Outcome())
	require.NoError(t, recovery.Err())
	require.Zero(t, f.coordinator.RuntimeController().PendingWorkCount())
}

func TestRetiredReaffirmationDoesNotReviveGeneration(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, mode := range []string{"omitted", "submitted", "reopened"} {
		t.Run(mode, func(t *testing.T) {
			f, saved := retiredConflict(t)
			before := requireRetiredConflict(t, f.store, saved)
			if mode == "reopened" {
				f = f.reopen(t)
				reloaded := requireRetiredConflict(t, f.store, saved)
				before.revision, before.recordRevision = reloaded.revision, reloaded.recordRevision
				require.Equal(t, before, reloaded)
			}
			sweep := f.observe(t, "exact")
			require.Equal(t, mode != "reopened", sweep.WasInFlight(lease))
			projection := ReconciliationProjection{}
			if mode != "omitted" {
				projection.Placements = map[string]string{lease: "backend-a"}
			}
			result, err := sweep.Project(projection)
			require.NoError(t, err)
			require.Equal(t, StateConfirmed, result.Record(lease).State())
			sweep.End()
			requireRetirementPreserved(t, f, before, saved)
			requireRetirementPreserved(t, f.reopen(t), before, saved)
		})
	}
}

func TestRetiredReaffirmationRejectsInexactObservation(t *testing.T) {
	for _, scenario := range []string{"wrong generation", "unknown generation", "legacy generation", "wrong tenant", "wrong provider", "missing principal", "missing peer", "retention only"} {
		t.Run(scenario, func(t *testing.T) {
			for _, policy := range []string{"omitted", "submitted"} {
				if policy == "submitted" && (scenario == "retention only" || scenario == "missing peer") {
					continue
				}
				t.Run(policy, func(t *testing.T) {
					// Compare both callers from the same starting state.
					// A second sweep can commit a previous denial.
					f, saved := retiredConflict(t)
					before := requireRetiredConflict(t, f.store, saved)
					sweep := f.collect(t, scenario)
					projection := ReconciliationProjection{}
					if policy == "submitted" {
						projection.Placements = map[string]string{reconciliationSweepLease: "backend-a"}
					}
					_, err := sweep.Project(projection)
					require.NoError(t, err)
					require.Equal(t, before, requireRetiredConflict(t, f.store, saved))
					sweep.End()
					switch scenario {
					case "wrong generation", "legacy generation", "wrong tenant", "wrong provider":
						repeated := f.collect(t, scenario)
						_, err = repeated.Project(projection)
						require.NoError(t, err)
						repeated.End()
						after := f.store.Lookup(reconciliationSweepLease)
						require.True(t, after.ConflictOwnersUnknown)
						require.False(t, after.CanResolveUntrustedPositive("backend-a"))
						require.Equal(t, saved, f.store.lifecycleCache[reconciliationSweepLease])
						requireRetiredSource(t, f.store, false)
						require.True(t, f.store.CurrentAdmissionBaseline().Valid())
					}
				})
			}
		})
	}
}

func TestRetiredReaffirmationRecoveryControl(t *testing.T) {
	f := newQuarantineReaffirmationFixture(t, true)
	op := f.initiation.ID()
	f = f.reopen(t)
	const lease = reconciliationSweepLease
	sweep := f.observe(t, "exact")
	require.False(t, sweep.WasInFlight(lease))
	_, err := sweep.Project(ReconciliationProjection{Placements: map[string]string{lease: "backend-a"}})
	require.NoError(t, err)
	claim := f.coordinator.tryClaimRecoveryCallback(lease, op)
	require.True(t, claim.Claimed(), "%v", claim.Err())
	require.Equal(t, OperationGenerationConfirmed, claim.Claim().Generation())
	require.True(t, f.coordinator.releaseRecoveryCallback(claim.Claim()))
}
