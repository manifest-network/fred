package placement

import (
	"testing"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/maintenanceid"
	"github.com/manifest-network/fred/internal/provisioner/operation"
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

// Retiring the competing peer from a deferred peer-only dispute must drop that
// dispute rather than shrinking Backends to [owner] and misclassifying it as an
// incumbent self-contradiction. For a surviving unresolved attempt, retirement
// must also install an attemptAbsenceWait so premature refusal stays withheld.
func TestRetirementDropsDeferredPeerOnlyDisputes(t *testing.T) {
	const lease = reconciliationSweepLease

	for _, scenario := range []string{
		"claimed confirmed owner",
		"maintenance confirmed owner",
		"retired retained owner",
		"local route owner",
		"claimed unresolved attempt",
	} {
		t.Run(scenario, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			op := requireOperationID(t, "9930")
			var attemptOp operation.OperationID
			var release func()

			switch scenario {
			case "claimed confirmed owner":
				tok := requireTypedAttempt(t, s, lease, "backend-a", op)
				ok, err := confirmAttemptForTest(s, tok)
				require.NoError(t, err)
				require.True(t, ok)
				claim, claimed, err := s.claimAttempt(lease, op)
				require.NoError(t, err)
				require.True(t, claimed)
				release = func() { require.True(t, s.releaseAttemptClaim(claim)) }
			case "maintenance confirmed owner":
				tok := requireTypedAttempt(t, s, lease, "backend-a", op)
				ok, err := confirmAttemptForTest(s, tok)
				require.NoError(t, err)
				require.True(t, ok)
				mid, err := maintenanceid.Parse(maintenanceIDA)
				require.NoError(t, err)
				prep, err := s.prepareMaintenanceCommand(mid, lease, MaintenanceCommandRestart, nil)
				require.NoError(t, err)
				adm, err := s.beginMaintenanceCommand(prep)
				require.NoError(t, err)
				require.True(t, adm.Pending())
			case "retired retained owner":
				tok := requireTypedAttempt(t, s, lease, "backend-a", op)
				ok, err := confirmAttemptForTest(s, tok)
				require.NoError(t, err)
				require.True(t, ok)
				res, err := s.retireLifecycle(lease, lifecycleIDFromOperation(t, op))
				require.NoError(t, err)
				require.True(t, res.RetiredNow())
				held, err := s.reserveRestoreSource(lease)
				require.NoError(t, err)
				release = func() { s.releaseRestoreSource(held) }
			case "local route owner":
				f.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID: lease, BackendName: "backend-a",
				}}, nil, nil, nil)
				require.Empty(t, s.lifecycleCache[lease].backend)
				require.True(t, s.lifecycleCache[lease].localStorage.Valid())
				held, err := s.reserveRestoreSource(lease)
				require.NoError(t, err)
				release = func() { s.releaseRestoreSource(held) }
			case "claimed unresolved attempt":
				attemptOp = op
				requireTypedAttempt(t, s, lease, "backend-a", op)
				claim, claimed, err := s.claimAttempt(lease, op)
				require.NoError(t, err)
				require.True(t, claimed)
				release = func() { require.True(t, s.releaseAttemptClaim(claim)) }
			}

			// Peer backend-b reports lease while backend-a is silent (pure peer-only dispute).
			f.projectFull(t, nil, nil, nil, []backend.RetainedLease{{LeaseUUID: lease}})
			require.Contains(t, s.inventoryDisputes, lease)
			require.Equal(t, []string{"backend-a", "backend-b"}, s.inventoryDisputes[lease].Backends)
			require.False(t, s.inventoryDisputes[lease].RequireConflict)
			if release != nil {
				release()
			}
			if scenario == "maintenance confirmed owner" {
				// Maintenance deferral clears PendingInventorySweepID via inventoryFenced.
				require.Zero(t, s.pendingInventorySweepID)
			}

			reopened := retirePeerBeforeInventory(t, s)
			require.NotContains(t, reopened.inventoryDisputes, lease)

			if scenario == "claimed unresolved attempt" {
				require.Equal(t, map[string]attemptAbsenceWait{
					lease: {Backend: "backend-a", OperationID: attemptOp},
				}, reopened.attemptAbsenceWaits)
				require.ErrorIs(t, reopened.leaseSideEffectError(lease), ErrUnprojectedInventoryPositive)

				// Failed callback before absence is blocked, NOT wedged into ConflictOwnersUnknown.
				control := &callbackMutationControlPlane{
					leases: []billingtypes.Lease{callbackLeaseForTest(lease, billingtypes.LEASE_STATE_PENDING)},
				}
				c, err := NewOperationCoordinator(reopened, operation.NewRegistryWithCountObserver(nil))
				require.NoError(t, err)
				claim, claimed, err := reopened.claimAttempt(lease, attemptOp)
				require.NoError(t, err)
				require.True(t, claimed)
				applied, err := reopened.refuseClaimedAttempt(claim)
				require.False(t, applied)
				require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
				_ = control
				_ = c

				// Complete sweep proving absence clears the wait cleanly without creating ConflictOwnersUnknown.
				requireAdmissionBaseline(t, reopened, "backend-a")
				require.False(t, reopened.Lookup(lease).Conflict)
				require.Empty(t, reopened.attemptAbsenceWaits)
				require.NoError(t, reopened.leaseSideEffectError(lease))
				return
			}

			require.Empty(t, reopened.attemptAbsenceWaits)
			requireAdmissionBaseline(t, reopened, "backend-a")
			after := reopened.Lookup(lease)
			require.Equal(t, StateConfirmed, after.State())
			require.False(t, after.Conflict)
			require.False(t, after.ConflictOwnersUnknown)
			switch scenario {
			case "claimed confirmed owner", "maintenance confirmed owner":
				require.True(t, reopened.CurrentLifecycle(lease).Authorized())
			case "retired retained owner", "local route owner":
				res, err := reopened.reserveRestoreSource(lease)
				require.NoError(t, err)
				reopened.releaseRestoreSource(res)
			}
		})
	}

	t.Run("three-backend peer dispute preserves remaining competitor", func(t *testing.T) {
		s := newTestStore(t)
		requireAdmissionBaseline(t, s, "backend-a", "backend-b", "backend-c")
		op := requireOperationID(t, "9931")
		tok := requireTypedAttempt(t, s, lease, "backend-a", op)
		ok, err := confirmAttemptForTest(s, tok)
		require.NoError(t, err)
		require.True(t, ok)

		claim, claimed, err := s.claimAttempt(lease, op)
		require.NoError(t, err)
		require.True(t, claimed)
		c, err := NewOperationCoordinator(s, operation.NewRegistryWithCountObserver(nil))
		require.NoError(t, err)
		exec := bindExecutionForTest(t, c, executionRuntime("backend-a", "backend-b", "backend-c"))
		rec, err := reconciliationCoordinatorWithReaderForTest(t, exec, &reconciliationSweepReader{})
		require.NoError(t, err)
		sweep, err := rec.BeginSweep()
		require.NoError(t, err)
		for _, name := range []string{"backend-a", "backend-b", "backend-c"} {
			pin := testBackendStorageID(name)
			var retained []string
			if name != "backend-a" {
				retained = []string{lease}
			}
			require.NoError(t, sweep.RecordProvision(name, pin, nil))
			require.NoError(t, sweep.RecordRetention(name, pin, retained))
		}
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()
		require.True(t, s.releaseAttemptClaim(claim))
		require.Equal(t, []string{"backend-a", "backend-b", "backend-c"}, s.inventoryDisputes[lease].Backends)
		require.False(t, s.inventoryDisputes[lease].RequireConflict)

		reopened := retireBackendBeforeInventory(t, s, "backend-b")
		require.Contains(t, reopened.inventoryDisputes, lease)
		require.Equal(t, []string{"backend-a", "backend-c"}, reopened.inventoryDisputes[lease].Backends)
		require.False(t, reopened.inventoryDisputes[lease].RequireConflict)
	})
}

// Multi-reporter overlap with an omitted principal (ownerNeutral) holds the
// incumbent so peer retirement cannot silently drop the hold without reaffirmation.
func TestMultiReporterOverlapHoldSurvivesPeerRetirement(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newR5SweepFixture(t)
	row := retirementOwnerRow(t)
	f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
	require.True(t, f.store.CurrentLifecycle(lease).Authorized())

	// backend-a reports overlap with omitted principal (ownerNeutral -> hold when single-reporter),
	// while backend-b competes in the same sweep.
	omitted := row
	omitted.Tenant, omitted.ProviderUUID = "", ""
	f.projectFull(
		t,
		[]backend.ProvisionInfo{omitted},
		[]backend.RetainedLease{{LeaseUUID: lease}},
		nil,
		[]backend.RetainedLease{{LeaseUUID: lease}},
	)
	require.True(t, f.store.Lookup(lease).Conflict)
	require.True(t, f.store.Lookup(lease).untrustedPositive)

	reopened := retirePeerBeforeInventory(t, f.store)
	require.True(t, reopened.Lookup(lease).Conflict)
	require.True(t, reopened.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
}
