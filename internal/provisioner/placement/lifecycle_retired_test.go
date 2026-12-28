package placement

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/provisioner/lifecycle"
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
			if fault != "exact" {
				requireLifecycleVerdict(t, reopened, lease, id, LifecycleVerdictUnusable)
				require.False(t, value.usable())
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
