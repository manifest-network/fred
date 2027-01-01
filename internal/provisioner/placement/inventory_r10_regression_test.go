package placement

import (
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
)

func TestQuarantineSentinelCannotUpgradeToLocalRouteViaRetention(t *testing.T) {
	const lease = reconciliationSweepLease

	t.Run("refused unknown attempt sentinel cannot pin localStorage", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		id := requireOperationID(t, "9910")
		requireTypedAttempt(t, s, lease, "backend-a", id)
		f.projectFull(t, []backend.ProvisionInfo{{
			LeaseUUID: lease, BackendName: "backend-a",
		}}, nil, nil, nil)
		refused, err := refuseOperationForTest(s, lease, "backend-a", id)
		require.NoError(t, err)
		require.True(t, refused)
		require.True(t, s.lifecycleCache[lease].quarantined)
		require.Empty(t, s.lifecycleCache[lease].backend)
		require.False(t, s.lifecycleCache[lease].localStorage.Valid())

		f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease}}, nil, nil)
		require.False(t, s.lifecycleCache[lease].localStorage.Valid())
		_, err = s.reserveRestoreSource(lease)
		require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
	})

	t.Run("missing lifecycle quarantined on open cannot pin localStorage", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		attempt := requireTypedAttempt(t, s, lease, "backend-a", requireOperationID(t, "9911"))
		ok, err := confirmAttemptForTest(s, attempt)
		require.NoError(t, err)
		require.True(t, ok)

		// Delete the lifecycle row and clear operation metadata so open quarantines the missing lifecycle.
		require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
			p := s.Lookup(lease)
			clearOperationMetadata(&p)
			encoded, encErr := encodePlacement(p)
			if encErr != nil {
				return encErr
			}
			if putErr := tx.Bucket(bucketName).Put([]byte(lease), encoded); putErr != nil {
				return putErr
			}
			return tx.Bucket(lifecycleCapabilityBucketName).Delete([]byte(lease))
		}))
		path := s.db.Path()
		require.NoError(t, s.Close())

		reopened, err := newStoreForTest(path)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, reopened.Close()) })
		require.True(t, reopened.lifecycleCache[lease].quarantined)
		require.Empty(t, reopened.lifecycleCache[lease].backend)

		projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")
		require.False(t, reopened.lifecycleCache[lease].localStorage.Valid())
		_, err = reopened.reserveRestoreSource(lease)
		require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
	})

	t.Run("detached quarantine sentinel cannot pin localStorage", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		encoded, err := encodeLifecycleCapability(quarantinedLifecycle())
		require.NoError(t, err)
		require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(lifecycleCapabilityBucketName).Put([]byte(lease), encoded)
		}))
		path := s.db.Path()
		require.NoError(t, s.Close())

		reopened, err := newStoreForTest(path)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, reopened.Close()) })
		require.Equal(t, StateAbsent, reopened.Lookup(lease).State())
		require.True(t, reopened.lifecycleCache[lease].quarantined)
		require.Empty(t, reopened.lifecycleCache[lease].backend)

		projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")
		require.False(t, reopened.lifecycleCache[lease].localStorage.Valid())
		_, err = reopened.reserveRestoreSource(lease)
		require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
	})
}

func TestSameBackendAttemptRetentionPreservesPinnedRestoreForBoundIncumbent(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"same tenant named", "omitted tenant", "cross-tenant attempt does not pin"} {
		t.Run(scenario, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			op1 := requireOperationID(t, "9920")
			req := testBackendRequestSnapshot(t) // tenant-test
			incumbentTenant := req.Tenant()
			if scenario == "cross-tenant attempt does not pin" {
				incumbentTenant = "older-tenant"
			}
			incumbentReq, err := newBackendRequestSnapshot(incumbentTenant, req.ProviderUUID(), req.Items())
			require.NoError(t, err)
			scope := requireAdmissionScope(t, s, s.CurrentAdmissionBaseline(), "backend-a")
			attempt1, applied, err := s.beginNewAttempt(
				scope, lease, "backend-a", op1, PayloadFingerprint{}, incumbentReq, testCallbackPair(op1),
			)
			require.NoError(t, err)
			require.True(t, applied)
			ok, err := confirmAttemptForTest(s, attempt1)
			require.NoError(t, err)
			require.True(t, ok)

			// Start a same-backend attempt for req ("tenant-test").
			op2 := requireOperationID(t, "9921")
			requireTypedAttempt(t, s, lease, "backend-a", op2)

			retRow := backend.RetainedLease{LeaseUUID: lease, Tenant: req.Tenant()}
			if scenario == "omitted tenant" {
				retRow.Tenant = ""
			}
			f.projectFull(t, nil, []backend.RetainedLease{retRow}, nil, nil)
			require.True(t, s.lifecycleCache[lease].quarantined)

			if scenario == "cross-tenant attempt does not pin" {
				require.False(t, s.lifecycleCache[lease].localStorage.Valid())
				return
			}
			require.True(t, s.lifecycleCache[lease].localStorage.Valid())

			// After refusing op2 and reopening, a fresh complete retention sweep must restore
			// access for the bound incumbent tenant only.
			refused, err := refuseOperationForTest(s, lease, "backend-a", op2)
			require.NoError(t, err)
			require.True(t, refused)

			path := s.db.Path()
			require.NoError(t, s.Close())
			reopened, err := newStoreForTest(path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")

			res, err := reopened.reserveRestoreSource(lease)
			require.NoError(t, err)
			defer reopened.releaseRestoreSource(res)
			require.True(t, res.allows(reopened.Lookup(lease), incumbentReq, reopened.providerUUID))
			foreignReq, err := newBackendRequestSnapshot("foreign-tenant", req.ProviderUUID(), req.Items())
			require.NoError(t, err)
			require.False(t, res.allows(reopened.Lookup(lease), foreignReq, reopened.providerUUID))
		})
	}
}
