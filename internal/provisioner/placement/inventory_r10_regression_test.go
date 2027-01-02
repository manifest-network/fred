package placement

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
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

	for _, tc := range []struct{ scenario, report string }{
		{"claimed confirmed owner", "peer retention"},
		{"claimed confirmed owner", "peer overlap"},
		{"maintenance confirmed owner", "peer retention"},
		{"maintenance confirmed owner", "peer overlap"},
		{"retired retained owner", "peer retention"},
		{"retired retained owner", "peer overlap"},
		{"retired retained owner", "both retained"},
		{"local route owner", "peer retention"},
		{"local route owner", "peer overlap"},
		{"local route owner", "both retained"},
		{"pinned retained owner", "peer retention"},
		{"pinned retained owner", "peer overlap"},
		{"pinned retained owner", "both retained"},
		{"claimed unresolved attempt", "peer retention"},
		{"claimed unresolved attempt", "peer overlap"},
	} {
		scenario, report := tc.scenario, tc.report
		t.Run(scenario+"/"+report, func(t *testing.T) {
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
			case "pinned retained owner":
				f.projectFull(t, []backend.ProvisionInfo{retirementOwnerRow(t)}, nil, nil, nil)
				f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease}}, nil, nil)
				require.True(t, s.lifecycleCache[lease].quarantined)
				require.Equal(t, "backend-a", s.lifecycleCache[lease].backend)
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

			retained := []backend.RetainedLease{{LeaseUUID: lease}}
			switch report {
			case "peer retention":
				f.projectFull(t, nil, nil, nil, retained)
			case "peer overlap":
				row := retirementOwnerRow(t)
				row.BackendName = "backend-b"
				f.projectFull(t, nil, nil, []backend.ProvisionInfo{row}, retained)
			case "both retained":
				f.projectFull(t, nil, retained, nil, retained)
			}
			require.Contains(t, s.inventoryDisputes, lease)
			require.Equal(t, []string{"backend-a", "backend-b"}, s.inventoryDisputes[lease].Backends)
			assert.False(t, s.inventoryDisputes[lease].RequireConflict)
			if release != nil {
				release()
			}
			if scenario == "maintenance confirmed owner" {
				// Maintenance deferral clears PendingInventorySweepID via inventoryFenced.
				require.Zero(t, s.pendingInventorySweepID)
			}

			reopened := retirePeerBeforeInventory(t, s)
			assert.NotContains(t, reopened.inventoryDisputes, lease)

			if scenario == "claimed unresolved attempt" {
				require.Equal(t, map[string]attemptAbsenceWait{
					lease: {Backend: "backend-a", OperationID: attemptOp},
				}, reopened.attemptAbsenceWaits)
				require.ErrorIs(t, reopened.leaseSideEffectError(lease), ErrUnprojectedInventoryPositive)

				// Refusal must wait for fresh evidence from the survivor.
				claim, claimed, err := reopened.claimAttempt(lease, attemptOp)
				require.NoError(t, err)
				require.True(t, claimed)
				applied, err := reopened.refuseClaimedAttempt(claim)
				require.False(t, applied)
				require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)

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
			case "pinned retained owner":
				requireRetiredSource(t, reopened, false)
				projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")
				require.False(t, reopened.CurrentLifecycle(lease).Authorized())
				res, err := reopened.reserveRestoreSource(lease)
				require.NoError(t, err)
				defer reopened.releaseRestoreSource(res)
				right := testBackendRequestSnapshot(t)
				wrong, err := newBackendRequestSnapshot("other-tenant", right.ProviderUUID(), right.Items())
				require.NoError(t, err)
				require.True(t, res.allows(reopened.Lookup(lease), right, reopened.providerUUID))
				require.False(t, res.allows(reopened.Lookup(lease), wrong, reopened.providerUUID))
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

// Dropping the competing reporter must never erase an independent denial
// from the incumbent while the original evidence cannot be committed.
func TestDeferredPeerRetirementKeepsIndependentDenials(t *testing.T) {
	const lease, name = reconciliationSweepLease, "backend-a"
	f := newR5SweepFixture(t)
	f.projectFull(t, []backend.ProvisionInfo{{LeaseUUID: lease, BackendName: name}}, nil, nil, nil)
	owner := inventoryOwner{
		lease: lease, providerUUID: freshTestProviderUUID,
		record: f.store.cache[lease], capability: f.store.lifecycleCache[lease],
		exists: true, hasCapability: true,
	}
	pin := testBackendStorageID(name)
	require.Equal(t, pin, owner.capability.localStorage)
	for _, scenario := range []string{
		"live generation", "partial sweep", "different pin", "different retained pin", "corrupt lifecycle",
		"new tenant", "deferred limit", "prior contradiction", "foreign provider",
	} {
		t.Run(scenario, func(t *testing.T) {
			in := inventoryInput{
				protection: inventoryClaimed, complete: true, owner: owner,
				report: inventoryReport{kind: retentionReport, reporters: []string{name, "backend-b"}, name: name, storageID: pin},
			}
			switch scenario {
			case "live generation":
				in.owner.capability = lifecycleCapability{backend: name, id: requireLifecycleID(t, "9941")}
			case "partial sweep":
				in.owner.capability = lifecycleCapability{backend: name, id: requireLifecycleID(t, "9941")}
				in.complete = false
			case "different pin":
				in.report.storageID = testBackendStorageID("backend-b")
			case "different retained pin":
				in.owner.capability.backend = name
				in.report.storageID = testBackendStorageID("backend-b")
			case "corrupt lifecycle":
				in.owner.capability.rawCorrupt = true
			case "new tenant":
				in.report.principal.tenant = "tenant-new"
			case "deferred limit":
				in.prior = inventoryDispute{Revision: owner.record.revision, Backends: []string{name}, RestrictTenant: "tenant-old"}
			case "prior contradiction":
				in.prior = inventoryDispute{Revision: owner.record.revision, Backends: []string{name}}
			case "foreign provider":
				in.report.principal.providerUUID = "other-provider"
			}
			decision, ok := in.decide().(inventoryUnresolved)
			require.True(t, ok)
			require.True(t, decision.dispute.RequireConflict)
			plan := BackendRetirementPlan{backendName: "backend-b"}
			plan.current.InventoryDisputes = map[string]inventoryDispute{lease: decision.dispute}
			disputes, waits := plan.inventoryAfterRetirement(f.store.cache, nil)
			require.Empty(t, waits)
			require.True(t, disputes[lease].RequireConflict)
			require.Equal(t, []string{name}, disputes[lease].Backends)
			require.Equal(t, []string{name, "backend-b"}, decision.dispute.Backends)
		})
	}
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

func TestMultiReporterOverlapKeepsIncumbentEvidence(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"exact", "retention tenant", "retention provider", "provision tenant", "generation"} {
		t.Run(scenario, func(t *testing.T) {
			f := newR5SweepFixture(t)
			row := retirementOwnerRow(t)
			f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
			before := f.store.lifecycleCache[lease]
			retained := backend.RetainedLease{LeaseUUID: lease, Tenant: row.Tenant}
			switch scenario {
			case "retention tenant":
				retained.Tenant = "other-tenant"
			case "retention provider":
				retained.ProviderUUID = "other-provider"
			case "provision tenant":
				row.Tenant = "other-tenant"
			case "generation":
				row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
			}
			f.projectFull(t, []backend.ProvisionInfo{row}, []backend.RetainedLease{retained},
				nil, []backend.RetainedLease{{LeaseUUID: lease}})
			require.True(t, f.store.Lookup(lease).Conflict)
			require.False(t, f.store.CurrentLifecycle(lease).Authorized())
			requireRetiredSource(t, f.store, false)

			s := retireInventoryPeer(t, f.store)
			if scenario == "exact" {
				require.Equal(t, before, s.lifecycleCache[lease])
				require.True(t, s.CurrentLifecycle(lease).Authorized())
				requireRetiredSource(t, s, true)
				return
			}
			assert.False(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
			projectRetentionOnlyInventoryForTest(t, s, lease, "backend-a")
			require.False(t, s.CurrentLifecycle(lease).Authorized())
			requireRetiredSource(t, s, false)
		})
	}
}

// A failed callback must not reject a pending chain lease when inventory
// evidence would prevent the Store from clearing the attempt. Only an earlier
// exact provision committed during the same recovery claim may proceed.
func TestFailedCallbackPreflightsAttemptRefusalBeforeChainRejection(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{
		"in-flight positive during chain read",
		"recovery positive during chain read",
		"recovery peer positive during chain read",
		"recovery unprojected peer positive during chain read",
		"recovery unprojected positive before claim",
		"recovery earlier projected positive control",
	} {
		t.Run(scenario, func(t *testing.T) {
			f := newReaffirmationFixture(t, false)
			initiation := f.initiation
			if scenario != "in-flight positive during chain read" {
				f = f.reopen(t)
			}
			sealSweep := func(owner, peer bool) *ReconciliationSweep {
				t.Helper()
				sweep, err := f.reconciliation.BeginSweep()
				require.NoError(t, err)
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
				return sweep
			}

			var priorSweep *ReconciliationSweep
			if scenario == "recovery unprojected positive before claim" ||
				scenario == "recovery earlier projected positive control" {
				priorSweep = sealSweep(true, false)
				defer priorSweep.End()
			}

			control := &callbackMutationControlPlane{
				leases: []billingtypes.Lease{callbackLeaseForTest(lease, billingtypes.LEASE_STATE_PENDING)},
			}
			var unprojectedPeerSweep *ReconciliationSweep
			defer func() {
				if unprojectedPeerSweep != nil {
					unprojectedPeerSweep.End()
				}
			}()
			switch scenario {
			case "in-flight positive during chain read", "recovery positive during chain read":
				control.onGetLease = func() {
					sweep := sealSweep(true, false)
					defer sweep.End()
					_, err := sweep.Project()
					require.NoError(t, err)
				}
			case "recovery peer positive during chain read":
				control.onGetLease = func() {
					sweep := sealSweep(false, true)
					defer sweep.End()
					_, err := sweep.Project()
					require.NoError(t, err)
				}
			case "recovery unprojected peer positive during chain read":
				control.onGetLease = func() {
					unprojectedPeerSweep = sealSweep(false, true)
				}
			case "recovery earlier projected positive control":
				control.onGetLease = func() {
					_, err := priorSweep.Project()
					require.NoError(t, err)
					priorSweep.End()
				}
			}

			before := f.store.Lookup(lease)
			exec := f.coordinator.execution
			setProviderControlPlaneForTest(t, exec, control)
			verifier, consumer := hmacauth.NewCallbackProofBoundary()
			callbacks, err := exec.AuthenticatedCallbackCoordinator(consumer)
			require.NoError(t, err)
			storageID, ok := f.coordinator.ExpectedBackendStorageIdentity("backend-a")
			require.True(t, ok)
			body := []byte(fmt.Sprintf(
				`{"lease_uuid":%q,"status":"failed","error":"backend failed","backend_storage_id":%q}`,
				lease, storageID.String(),
			))
			uri := "/callbacks/provision?operation_id=" + initiation.ID().String()
			now := time.Unix(1700000000, 0)
			secret := "callback-apply-test-secret-0123456789"
			proof, err := verifier.VerifyRoutedWithTime(
				secret, http.MethodPost, uri, body,
				hmacauth.SignWithTime(secret, http.MethodPost, uri, body, now),
				storageID.String(), "/callbacks/provision", 5*time.Minute, time.Minute, now,
			)
			require.NoError(t, err)
			result, err := callbacks.Apply(t.Context(), proof)

			if scenario == "recovery earlier projected positive control" {
				require.NoError(t, err)
				require.Equal(t, 1, control.rejects)
				require.True(t, result.DeletePayload())
				require.Equal(t, StateAbsent, f.store.Lookup(lease).State())
				return
			}
			wantErr := ErrUnprojectedInventoryPositive
			if scenario == "recovery peer positive during chain read" {
				wantErr = ErrOperationSettlementGenerationUnavailable
			}
			require.ErrorIs(t, err, wantErr)
			require.Zero(t, control.rejects, "pending chain lease must not be rejected before refusal is allowed")
			require.False(t, result.DeletePayload())
			require.Equal(t, before, f.store.Lookup(lease))
		})
	}
}

// Protected sweeps must not drop unapplied survivor restrictions on an existing
// peer conflict, unprojected attempt barriers on a conflicted attempt, or a
// complete-sweep retention withdrawal of a live unquarantined owner.
func TestRepresentedDoesNotDropSurvivorRestrictionOrLiveRetention(t *testing.T) {
	const lease = reconciliationSweepLease

	t.Run("peer conflict protected retention keeps withdrawal", func(t *testing.T) {
		f := newReaffirmationFixture(t, true)
		// Sweep 1: create non-hold peer conflict [backend-a, backend-b].
		sweep1, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep1.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{f.row}))
		require.NoError(t, sweep1.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep1.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep1.RecordRetention("backend-b", testBackendStorageID("backend-b"), []string{lease}))
		require.NoError(t, sweep1.SealInventory())
		_, err = sweep1.Project()
		require.NoError(t, err)
		sweep1.End()
		before := f.store.Lookup(lease)
		require.True(t, before.Conflict)
		require.False(t, before.untrustedPositive)
		require.Equal(t, []string{"backend-a", "backend-b"}, before.ConflictBackends)

		// Sweep 2 (under inventorySuperseded): backend-a reports retention only.
		// Protected sweep cannot write yet, so survivor retention must not be dropped.
		sweep2, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		f.store.mu.Lock()
		f.store.inventoryRevisions[lease] = f.store.revision + 1
		f.store.mu.Unlock()
		require.NoError(t, sweep2.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep2.RecordRetention("backend-a", testBackendStorageID("backend-a"), []string{lease}))
		require.NoError(t, sweep2.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep2.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep2.SealInventory())
		_, err = sweep2.Project()
		require.NoError(t, err)
		sweep2.End()
		require.True(t, f.store.inventoryRecoveryRequired, "complete-sweep survivor retention on peer conflict must not be dropped while superseded")
		require.NotEmpty(t, f.store.unprojectedPositives[lease])

		// Sweep 3 (still inventoryOperationActive, no longer superseded):
		// preserveSurvivor immediately commits retention quarantine without stalling siblings,
		// so retiring backend-b cannot resurrect live authority even before reopen.
		sweep3, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep3.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep3.RecordRetention("backend-a", testBackendStorageID("backend-a"), []string{lease}))
		require.NoError(t, sweep3.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep3.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep3.SealInventory())
		projected3, err := sweep3.Project()
		require.NoError(t, err)
		require.True(t, projected3.AdmissionBaseline().Valid(), "peer-conflict retention under inventoryOperationActive must not stall siblings")
		sweep3.End()
		require.False(t, f.store.inventoryRecoveryRequired)
		reopened := retireInventoryPeer(t, f.store)
		require.False(t, reopened.CurrentLifecycle(lease).Authorized())
	})

	t.Run("peer conflict protected unpaired provision keeps survivor hold", func(t *testing.T) {
		f := newReaffirmationFixture(t, true)
		sweep1, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep1.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{f.row}))
		require.NoError(t, sweep1.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep1.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep1.RecordRetention("backend-b", testBackendStorageID("backend-b"), []string{lease}))
		require.NoError(t, sweep1.SealInventory())
		_, err = sweep1.Project()
		require.NoError(t, err)
		sweep1.End()

		// Sweep 2 under inventorySuperseded: backend-a reports unpaired provision (no retention recorded).
		sweep2, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		f.store.mu.Lock()
		f.store.inventoryRevisions[lease] = f.store.revision + 1
		f.store.mu.Unlock()
		require.NoError(t, sweep2.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{f.row}))
		require.NoError(t, sweep2.SealInventory())
		_, err = sweep2.Project()
		require.NoError(t, err)
		sweep2.End()
		require.True(t, f.store.inventoryRecoveryRequired, "unpaired provision survivor hold on peer conflict must not be dropped while superseded")
		require.NotEmpty(t, f.store.unprojectedPositives[lease])
		require.False(t, f.store.Lookup(lease).untrustedPositive)

		// Next unsuperseded sweep commits the survivor hold so peer retirement preserves the hold.
		sweep3, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep3.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{f.row}))
		require.NoError(t, sweep3.SealInventory())
		_, err = sweep3.Project()
		require.NoError(t, err)
		sweep3.End()
		require.True(t, f.store.Lookup(lease).untrustedPositive)
		reopened := retirePeerBeforeInventory(t, f.store)
		require.True(t, reopened.Lookup(lease).Conflict)
		require.True(t, reopened.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
	})

	t.Run("peer conflict with attempt does not drop positive barrier", func(t *testing.T) {
		f := newReaffirmationFixture(t, false)
		sweep1, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep1.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep1.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep1.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep1.RecordRetention("backend-b", testBackendStorageID("backend-b"), []string{lease}))
		require.NoError(t, sweep1.SealInventory())
		_, err = sweep1.Project()
		require.NoError(t, err)
		sweep1.End()
		require.True(t, f.store.Lookup(lease).Conflict)
		require.Equal(t, "backend-a", f.store.Lookup(lease).Attempt)

		// Sweep 2 while still active: backend-a reports the attempt provision.
		sweep2, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep2.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{f.row}))
		require.NoError(t, sweep2.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep2.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep2.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep2.SealInventory())
		_, err = sweep2.Project()
		require.NoError(t, err)
		sweep2.End()
		require.NotEmpty(t, f.store.unprojectedPositives[lease], "attempt positive barrier must not be dropped on conflicted row")
	})

	t.Run("live unquarantined owner claimed complete retention keeps withdrawal", func(t *testing.T) {
		f := newReaffirmationFixture(t, true)
		f = f.reopen(t)
		reservation, err := f.store.reserveRestoreSource(lease)
		require.NoError(t, err)

		sweep, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep.RecordRetention("backend-a", testBackendStorageID("backend-a"), []string{lease}))
		require.NoError(t, sweep.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()
		require.False(t, f.store.inventoryRecoveryRequired, "claimed live owner retention barrier stays scoped to the lease")
		require.NotZero(t, f.store.pendingInventorySweepID, "durable restart marker must stay armed until withdrawal commits")
		require.NotEmpty(t, f.store.unprojectedPositives[lease], "complete-sweep retention on live claimed owner must not be dropped")
		require.ErrorIs(t, f.store.leaseSideEffectError(lease), ErrUnprojectedInventoryPositive)
		require.True(t, f.store.releaseRestoreSource(reservation))

		// A fresh reservation after release cannot inherit the previous reservation's retention allowance.
		second, err := f.store.reserveRestoreSource(lease)
		require.NoError(t, err)
		f.store.mu.Lock()
		allowed := f.store.reservedSourceRetentionOnlyLocked(second, second.restoreSourceIdentity)
		f.store.mu.Unlock()
		require.False(t, allowed, "a replacement reservation must not reuse an earlier reservation's retention allowance")
		require.True(t, f.store.releaseRestoreSource(second))

		// Reopening before the next sweep inherits the durable restart marker.
		f = f.reopen(t)
		require.True(t, f.store.inventoryRecoveryRequired)

		// Next writable sweep commits the retention withdrawal and storage pin.
		sweep2, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep2.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep2.RecordRetention("backend-a", testBackendStorageID("backend-a"), []string{lease}))
		require.NoError(t, sweep2.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep2.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep2.SealInventory())
		_, err = sweep2.Project()
		require.NoError(t, err)
		sweep2.End()
		require.False(t, f.store.inventoryRecoveryRequired)
		require.Zero(t, f.store.pendingInventorySweepID)
		require.False(t, f.store.CurrentLifecycle(lease).Authorized())
		require.Equal(t, testBackendStorageID("backend-a"), f.store.lifecycleCache[lease].localStorage)
	})

	t.Run("live held owner active op complete retention keeps withdrawal", func(t *testing.T) {
		f := newReaffirmationFixture(t, true)
		f.quarantine(t)
		sweep, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep.RecordRetention("backend-a", testBackendStorageID("backend-a"), []string{lease}))
		require.NoError(t, sweep.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.SealInventory())
		projected, err := sweep.Project()
		require.NoError(t, err)
		require.True(t, projected.AdmissionBaseline().Valid(), "lease-scoped retention barrier on live held owner must not stall siblings")
		sweep.End()
		require.False(t, f.store.inventoryRecoveryRequired)
		require.NotZero(t, f.store.pendingInventorySweepID, "complete-sweep retention on live held owner must keep restart journal")
		require.NotEmpty(t, f.store.unprojectedPositives[lease], "complete-sweep retention on live held owner must not be dropped")
	})
}

func TestCallbackOwnedRestoreDoesNotFalselyAcceptOrLeakSourceClaim(t *testing.T) {
	t.Run("failed callback finished before refused http", func(t *testing.T) {
		f := newRestoreDispatchFixture(t, "restore-src-fail-ref", "restore-dst-fail-ref")
		call := requireRestoreCall(t, f.coordinator, f.bound)
		cb := f.coordinator.tryClaimCallback("restore-dst-fail-ref", f.initiation.ID())
		require.True(t, cb.Claimed())
		require.NoError(t, f.coordinator.finishRefusedCallback(cb.Claim()))

		result := f.coordinator.completeRestore(call, refusedRestoreOutcomeForTest(t))
		require.NoError(t, result.Err())
		require.Equal(t, DispatchPreserved, result.Disposition())
		require.False(t, result.Superseded())
		require.False(t, result.Applied())
		require.Empty(t, f.store.restoreClaims)
		require.Equal(t, StateAbsent, f.store.Lookup("restore-dst-fail-ref").State())
		require.False(t, f.coordinator.RuntimeController().Contains("restore-dst-fail-ref"))
	})

	t.Run("failed callback finished before ambiguous http", func(t *testing.T) {
		f := newRestoreDispatchFixture(t, "restore-src-fail-amb", "restore-dst-fail-amb")
		call := requireRestoreCall(t, f.coordinator, f.bound)
		cb := f.coordinator.tryClaimCallback("restore-dst-fail-amb", f.initiation.ID())
		require.True(t, cb.Claimed())
		require.NoError(t, f.coordinator.finishRefusedCallback(cb.Claim()))

		result := f.coordinator.completeRestore(call, backend.ConservativeRestoreCallOutcome(backend.ErrMalformedErrorBody))
		require.NoError(t, result.Err())
		require.Equal(t, DispatchPreserved, result.Disposition())
		require.False(t, result.Superseded())
		require.Empty(t, f.store.restoreClaims)
		require.Equal(t, StateAbsent, f.store.Lookup("restore-dst-fail-amb").State())
		require.False(t, f.coordinator.RuntimeController().Contains("restore-dst-fail-amb"))
	})

	t.Run("in-flight callback claimed before refused http", func(t *testing.T) {
		f := newRestoreDispatchFixture(t, "restore-src-claim-ref", "restore-dst-claim-ref")
		call := requireRestoreCall(t, f.coordinator, f.bound)
		cb := f.coordinator.tryClaimCallback("restore-dst-claim-ref", f.initiation.ID())
		require.True(t, cb.Claimed())

		result := f.coordinator.completeRestore(call, refusedRestoreOutcomeForTest(t))
		require.NoError(t, result.Err())
		require.Equal(t, DispatchPreserved, result.Disposition())
		require.False(t, result.Superseded())
		require.Empty(t, f.store.restoreClaims)
		require.True(t, f.coordinator.RuntimeController().Contains("restore-dst-claim-ref"))
		require.Equal(t, StateAttempting, f.store.Lookup("restore-dst-claim-ref").State())

		require.NoError(t, f.coordinator.finishRefusedCallback(cb.Claim()))
		require.Equal(t, StateAbsent, f.store.Lookup("restore-dst-claim-ref").State())
		require.False(t, f.coordinator.RuntimeController().Contains("restore-dst-claim-ref"))
	})

	t.Run("in-flight callback claimed before ambiguous http", func(t *testing.T) {
		f := newRestoreDispatchFixture(t, "restore-src-claim-amb", "restore-dst-claim-amb")
		call := requireRestoreCall(t, f.coordinator, f.bound)
		cb := f.coordinator.tryClaimCallback("restore-dst-claim-amb", f.initiation.ID())
		require.True(t, cb.Claimed())

		result := f.coordinator.completeRestore(call, backend.ConservativeRestoreCallOutcome(backend.ErrMalformedErrorBody))
		require.NoError(t, result.Err())
		require.Equal(t, DispatchPreserved, result.Disposition())
		require.False(t, result.Superseded())
		require.Empty(t, f.store.restoreClaims)
		require.True(t, f.coordinator.RuntimeController().Contains("restore-dst-claim-amb"))

		require.NoError(t, f.coordinator.finishConfirmedCallback(cb.Claim()))
		require.Equal(t, StateConfirmed, f.store.Lookup("restore-dst-claim-amb").State())
		require.False(t, f.coordinator.RuntimeController().Contains("restore-dst-claim-amb"))
	})

	t.Run("confirmed callback finished then disputed before refused http", func(t *testing.T) {
		f := newRestoreDispatchFixture(t, "restore-src-disp", "restore-dst-disp")
		call := requireRestoreCall(t, f.coordinator, f.bound)
		cb := f.coordinator.tryClaimCallback("restore-dst-disp", f.initiation.ID())
		require.True(t, cb.Claimed())
		require.NoError(t, f.coordinator.finishConfirmedCallback(cb.Claim()))

		f.store.mu.Lock()
		if f.store.inventoryDisputes == nil {
			f.store.inventoryDisputes = make(map[string]inventoryDispute)
		}
		f.store.inventoryDisputes["restore-dst-disp"] = inventoryDispute{
			Revision: f.store.cache["restore-dst-disp"].revision,
			Backends: []string{"backend-a"},
		}
		f.store.mu.Unlock()

		result := f.coordinator.completeRestore(call, refusedRestoreOutcomeForTest(t))
		require.ErrorIs(t, result.Err(), ErrOperationSettlementGenerationUnavailable)
		require.Equal(t, DispatchPreserved, result.Disposition())
		require.False(t, result.Superseded())
		require.Empty(t, f.store.restoreClaims)
	})

	t.Run("invalid registry completion still releases restore source claim", func(t *testing.T) {
		f := newRestoreDispatchFixture(t, "restore-src-inv", "restore-dst-inv")
		// Abort the Registry initiation while leaving the Store source claim live,
		// then pass a mismatched DispatchOperation (wrong phase / already completed).
		other := newRestoreDispatchFixture(t, "restore-src-other", "restore-dst-other")
		bad := f.dispatch
		bad.operation = other.dispatch.operation

		f.coordinator.dispatchMu.Lock()
		result := f.coordinator.completeCallbackOwnedRestore(bad, false)
		f.coordinator.dispatchMu.Unlock()
		require.Equal(t, DispatchInvalid, result.Disposition())
		require.Error(t, result.Err())
		require.Empty(t, f.store.restoreClaims, "source reservation must never leak on invalid Registry completion")
	})
}

func TestSoleIncumbentContradictionOnPeerConflictPreservesUnknownOwners(t *testing.T) {
	const lease = reconciliationSweepLease

	enterPeerConflict := func(t *testing.T, withHold bool) quarantineReaffirmationFixture {
		t.Helper()
		f := newReaffirmationFixture(t, true)
		f = f.reopen(t)
		sweep, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		var rowsA []backend.ProvisionInfo
		if withHold {
			rowA := f.row
			rowA.ProviderUUID = ""
			rowsA = []backend.ProvisionInfo{rowA}
		}
		require.NoError(t, sweep.RecordProvision("backend-a", testBackendStorageID("backend-a"), rowsA))
		require.NoError(t, sweep.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep.RecordProvision("backend-b", testBackendStorageID("backend-b"), []backend.ProvisionInfo{
			{LeaseUUID: lease, BackendName: "backend-b", Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID},
		}))
		require.NoError(t, sweep.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()
		got := f.store.Lookup(lease)
		require.True(t, got.Conflict)
		require.False(t, got.ConflictOwnersUnknown)
		require.Equal(t, withHold, got.untrustedPositive)
		require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
		return f
	}

	contradictingRow := func(f quarantineReaffirmationFixture, reason string) backend.ProvisionInfo {
		row := f.row
		switch reason {
		case "wrong generation":
			row.LifecycleGeneration = &backend.LifecycleGenerationObservation{
				Kind: backend.LifecycleGenerationTyped, ID: requireOperationID(t, "9999").String(),
			}
		case "wrong provider":
			row.ProviderUUID = "other-provider-uuid"
		case "wrong tenant":
			row.Tenant = "other-tenant"
		default:
			t.Fatalf("unexpected reason %q", reason)
		}
		return row
	}

	for _, withHold := range []bool{false, true} {
		mode := "ordinary"
		if withHold {
			mode = "hold"
		}
		for _, reason := range []string{"wrong generation", "wrong provider", "wrong tenant"} {
			t.Run(mode+"/"+reason, func(t *testing.T) {
				f := enterPeerConflict(t, withHold)
				// Peer backend-b goes offline/silent; only backend-a reports contradiction.
				bad := contradictingRow(f, reason)
				sweep, err := f.reconciliation.BeginSweep()
				require.NoError(t, err)
				require.NoError(t, sweep.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{bad}))
				require.NoError(t, sweep.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
				require.NoError(t, sweep.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
				require.NoError(t, sweep.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
				require.NoError(t, sweep.SealInventory())
				_, err = sweep.Project()
				require.NoError(t, err)
				sweep.End()

				after := f.store.Lookup(lease)
				require.True(t, after.Conflict)
				require.True(t, after.ConflictOwnersUnknown, "sole incumbent contradiction on peer conflict must mark ConflictOwnersUnknown")
				require.False(t, after.untrustedPositive)
				require.Equal(t, []string{"backend-a", "backend-b"}, after.ConflictBackends)

				// Repeating the same sweep must not rewrite or bump revision.
				revBefore := after.revision
				sweep2, err := f.reconciliation.BeginSweep()
				require.NoError(t, err)
				require.NoError(t, sweep2.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{bad}))
				require.NoError(t, sweep2.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
				require.NoError(t, sweep2.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
				require.NoError(t, sweep2.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
				require.NoError(t, sweep2.SealInventory())
				_, err = sweep2.Project()
				require.NoError(t, err)
				sweep2.End()
				require.Equal(t, revBefore, f.store.Lookup(lease).revision, "repeated contradiction must not cause a write loop")

				// Retiring silent peer backend-b must preserve ConflictOwnersUnknown.
				reopened := retirePeerBeforeInventory(t, f.store)
				retired := reopened.Lookup(lease)
				require.True(t, retired.Conflict)
				require.True(t, retired.ConflictOwnersUnknown)
				require.False(t, retired.CanResolveUntrustedPositive("backend-a"))
			})
		}
	}

	t.Run("deferred sole contradiction on quarantined peer conflict is not dropped", func(t *testing.T) {
		f := enterPeerConflict(t, false)
		f.store.mu.Lock()
		cap := f.store.lifecycleCache[lease]
		cap.quarantined = true
		cap.localStorage = backendidentity.ID{}
		f.store.lifecycleCache[lease] = cap
		f.store.mu.Unlock()
		// Re-install a live Registry operation so the lease is protected by inventoryOperationActive.
		lc := f.coordinator.operations.TryClaimLeaseNow(lease)
		require.True(t, lc.Acquired())
		init := f.coordinator.operations.TryInitiateProvisionClaimed(
			lc.Claim(), testProvisionInitiation(t, lease, "tenant-test", "backend-a"),
		)
		require.True(t, init.Started())
		defer func() {
			f.coordinator.operations.AbortInitiation(init.Capability())
			f.coordinator.operations.ReleaseLease(lc.Claim())
		}()

		bad := contradictingRow(f, "wrong generation")
		sweep, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.True(t, sweep.WasInFlight(lease))
		require.NoError(t, sweep.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{bad}))
		require.NoError(t, sweep.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()

		f.store.mu.RLock()
		d, hasDispute := f.store.inventoryDisputes[lease]
		f.store.mu.RUnlock()
		require.True(t, hasDispute, "refutation on quarantined peer conflict must not be dropped by represented()")
		require.True(t, d.RequireConflict)
		require.Equal(t, []string{"backend-a", "backend-b"}, d.Backends)

		reopened := retirePeerBeforeInventory(t, f.store)
		require.True(t, reopened.Lookup(lease).Conflict)
		require.True(t, reopened.Lookup(lease).ConflictOwnersUnknown)
	})

	t.Run("persisted 1-backend incumbent dispute on peer conflict escalates on peer retirement", func(t *testing.T) {
		f := enterPeerConflict(t, false)
		f.store.mu.Lock()
		p := f.store.cache[lease]
		nextMeta := f.store.topologyMetadataLocked()
		nextMeta.InventoryDisputes = map[string]inventoryDispute{
			lease: {Revision: p.revision, Backends: []string{"backend-a"}},
		}
		require.NoError(t, f.store.updateRuntimeAuthority(func(tx *bolt.Tx) error {
			return putTopologyMetadata(tx, nextMeta)
		}))
		f.store.inventoryDisputes = nextMeta.InventoryDisputes
		f.store.mu.Unlock()

		reopened := retirePeerBeforeInventory(t, f.store)
		require.True(t, reopened.Lookup(lease).Conflict)
		require.True(t, reopened.Lookup(lease).ConflictOwnersUnknown)
	})

	t.Run("unowned hold and unowned peer conflict with foreign provider become unknown owners", func(t *testing.T) {
		for _, mode := range []string{"unowned hold", "unowned peer conflict"} {
			t.Run(mode, func(t *testing.T) {
				s := newTestStore(t)
				requireAdmissionBaseline(t, s, "backend-a", "backend-b")
				c, err := s.BindOperationCoordinator(nil)
				require.NoError(t, err)
				e := bindExecutionForTest(t, c, executionRuntime("backend-a", "backend-b"))
				rec, err := reconciliationCoordinatorWithReaderForTest(t, e, &reconciliationSweepReader{})
				require.NoError(t, err)

				// Step 1: establish unowned hold on backend-a (or unowned peer conflict on a+b).
				sweep1, err := rec.BeginSweep()
				require.NoError(t, err)
				require.NoError(t, sweep1.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{
					{LeaseUUID: lease, BackendName: "backend-a", LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationUnusable}},
				}))
				require.NoError(t, sweep1.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
				if mode == "unowned peer conflict" {
					require.NoError(t, sweep1.RecordProvision("backend-b", testBackendStorageID("backend-b"), []backend.ProvisionInfo{
						{LeaseUUID: lease, BackendName: "backend-b"},
					}))
					require.NoError(t, sweep1.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
				} else {
					require.NoError(t, sweep1.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
					require.NoError(t, sweep1.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
				}
				require.NoError(t, sweep1.SealInventory())
				_, err = sweep1.Project()
				require.NoError(t, err)
				sweep1.End()
				setup := s.Lookup(lease)
				require.Empty(t, setup.Backend)
				require.True(t, setup.Conflict)
				require.False(t, setup.ConflictOwnersUnknown)

				// Step 2: foreign provider reported on a held/conflicted backend while the other is silent.
				reporter := "backend-a"
				sweep2, err := rec.BeginSweep()
				require.NoError(t, err)
				for _, name := range []string{"backend-a", "backend-b"} {
					var rows []backend.ProvisionInfo
					if name == reporter {
						rows = []backend.ProvisionInfo{{
							LeaseUUID: lease, BackendName: name, Tenant: "tenant-test", ProviderUUID: "other-provider-uuid",
						}}
					}
					require.NoError(t, sweep2.RecordProvision(name, testBackendStorageID(name), rows))
					require.NoError(t, sweep2.RecordRetention(name, testBackendStorageID(name), nil))
				}
				require.NoError(t, sweep2.SealInventory())
				_, err = sweep2.Project()
				require.NoError(t, err)
				sweep2.End()
				after := s.Lookup(lease)
				require.True(t, after.Conflict)
				require.True(t, after.ConflictOwnersUnknown, "foreign provider on %s must set ConflictOwnersUnknown", mode)
				if mode == "unowned peer conflict" {
					require.Equal(t, []string{"backend-a", "backend-b"}, after.ConflictBackends)
				} else {
					require.Equal(t, []string{"backend-a"}, after.ConflictBackends)
				}
			})
		}
	})
}

func TestPinnedRetentionSurvivesConcurrentCompleteSweep(t *testing.T) {
	const source, target = reconciliationSweepLease, "81638ef8-1401-4f14-a355-1ae02afeb35b"

	setupPinnedRetention := func(t *testing.T) quarantineReaffirmationFixture {
		t.Helper()
		f := newReaffirmationFixture(t, true)
		f = f.reopen(t)
		// Complete sole retention transitions the live confirmed owner to pinnedRetention.
		sweep, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep.RecordRetention("backend-a", testBackendStorageID("backend-a"), []string{source}))
		require.NoError(t, sweep.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()
		require.True(t, f.store.lifecycleCache[source].pinnedRetention(
			f.store.Lookup(source), f.store.providerUUID, testBackendStorageID("backend-a"),
		))
		return f
	}

	projectCompleteRetention := func(t *testing.T, f quarantineReaffirmationFixture, includeSource bool) {
		t.Helper()
		var retA []string
		if includeSource {
			retA = []string{source}
		}
		sweep, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		require.NoError(t, sweep.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep.RecordRetention("backend-a", testBackendStorageID("backend-a"), retA))
		require.NoError(t, sweep.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()
	}

	t.Run("claimed reservation and preparing restore dispatch survive complete matching retention sweep", func(t *testing.T) {
		f := setupPinnedRetention(t)
		res, err := f.store.reserveRestoreSource(source)
		require.NoError(t, err)
		require.NotNil(t, res.retention)
		firstMarker := res.retention

		// Concurrent complete sweep confirms the same clean retention while source is claimed.
		projectCompleteRetention(t, f, true)
		require.NotSame(t, firstMarker, f.store.currentInventoryProjection)

		f.store.mu.RLock()
		_, err = f.store.reservedSourceLocked(res)
		f.store.mu.RUnlock()
		require.NoError(t, err, "reserved pinnedRetention source must survive a clean complete retention sweep")

		// Admit target restore, then run another complete retention sweep before dispatch check.
		opID := requireOperationID(t, "9851")
		claim, err := f.store.beginReservedRestore(
			f.store.CurrentAdmissionBaseline(), res, target, opID,
			testBackendRequestSnapshot(t), testCallbackPair(opID),
		)
		require.NoError(t, err)
		projectCompleteRetention(t, f, true)

		f.store.mu.RLock()
		err = f.store.checkRestoreDispatchLocked(claim)
		f.store.mu.RUnlock()
		require.NoError(t, err, "preparing RestoreDispatch for pinnedRetention source must survive a clean complete retention sweep")

		// Control: if a subsequent complete sweep omits source retention, check fails closed.
		projectCompleteRetention(t, f, false)
		f.store.mu.RLock()
		err = f.store.checkRestoreDispatchLocked(claim)
		f.store.mu.RUnlock()
		require.ErrorIs(t, err, ErrRestoreSourceUnavailable)

		consumed, err := f.store.abandonRestore(claim)
		require.NoError(t, err)
		require.True(t, consumed)
	})

	t.Run("operation active preserves pinned retention proof across complete sweep", func(t *testing.T) {
		f := setupPinnedRetention(t)
		lc := f.coordinator.operations.TryClaimLeaseNow(source)
		require.True(t, lc.Acquired())
		init := f.coordinator.operations.TryInitiateProvisionClaimed(
			lc.Claim(), testProvisionInitiation(t, source, "tenant-test", "backend-a"),
		)
		require.True(t, init.Started())
		defer func() {
			f.coordinator.operations.AbortInitiation(init.Capability())
			f.coordinator.operations.ReleaseLease(lc.Claim())
		}()

		projectCompleteRetention(t, f, true)
		res, err := f.store.reserveRestoreSource(source)
		require.NoError(t, err, "pinnedRetention proof must not be evicted when protected by an active operation")
		require.NotNil(t, res.retention)
		require.True(t, f.store.releaseRestoreSource(res))
	})

	t.Run("superseded sweep does not grant pinned retention proof", func(t *testing.T) {
		f := setupPinnedRetention(t)
		sweep, err := f.reconciliation.BeginSweep()
		require.NoError(t, err)
		// Bump mutation revision for source so this sweep hits inventorySuperseded.
		f.store.mu.Lock()
		f.store.recordInventoryRevisionLocked(source, f.store.cache[source].revision+1)
		f.store.mu.Unlock()

		require.NoError(t, sweep.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep.RecordRetention("backend-a", testBackendStorageID("backend-a"), []string{source}))
		require.NoError(t, sweep.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()

		_, err = f.store.reserveRestoreSource(source)
		require.ErrorIs(t, err, ErrRestoreSourceUnavailable, "superseded sweep must not grant pinnedRetention proof")
	})
}

func TestUnownedHoldEscalatedToPeerConflictPersistsSentinel(t *testing.T) {
	const lease = reconciliationSweepLease
	s := newTestStore(t)
	requireAdmissionBaseline(t, s, "backend-a", "backend-b")
	c, err := s.BindOperationCoordinator(nil)
	require.NoError(t, err)
	e := bindExecutionForTest(t, c, executionRuntime("backend-a", "backend-b"))
	rec, err := reconciliationCoordinatorWithReaderForTest(t, e, &reconciliationSweepReader{})
	require.NoError(t, err)

	// Sweep 1: unowned hold on backend-a (legitimately has no lifecycle row on disk).
	sweep1, err := rec.BeginSweep()
	require.NoError(t, err)
	require.NoError(t, sweep1.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{
		{LeaseUUID: lease, BackendName: "backend-a", LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationUnusable}},
	}))
	require.NoError(t, sweep1.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
	require.NoError(t, sweep1.RecordProvision("backend-b", testBackendStorageID("backend-b"), nil))
	require.NoError(t, sweep1.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
	require.NoError(t, sweep1.SealInventory())
	_, err = sweep1.Project()
	require.NoError(t, err)
	sweep1.End()
	require.Equal(t, "backend-a", s.Lookup(lease).unownedHoldReporter())
	_, hasCap := s.lifecycleCache[lease]
	require.False(t, hasCap)

	// Sweep 2: backend-b also reports the lease, escalating to a 2-peer conflict
	// that clears untrustedPositive and persists a quarantinedLifecycle sentinel.
	sweep2, err := rec.BeginSweep()
	require.NoError(t, err)
	require.NoError(t, sweep2.RecordProvision("backend-a", testBackendStorageID("backend-a"), nil))
	require.NoError(t, sweep2.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
	require.NoError(t, sweep2.RecordProvision("backend-b", testBackendStorageID("backend-b"), []backend.ProvisionInfo{
		{LeaseUUID: lease, BackendName: "backend-b", Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID},
	}))
	require.NoError(t, sweep2.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
	require.NoError(t, sweep2.SealInventory())
	_, err = sweep2.Project()
	require.NoError(t, err)
	sweep2.End()

	got := s.Lookup(lease)
	require.True(t, got.Conflict)
	require.False(t, got.untrustedPositive)
	require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
	require.Empty(t, got.unownedHoldReporter())
	cap, hasCap := s.lifecycleCache[lease]
	require.True(t, hasCap, "escalated unowned peer conflict must persist quarantined lifecycle sentinel")
	require.True(t, cap.quarantined)
	// Owned hold without a lifecycle row also persists a sentinel (isUnownedHold is false).
	var b inventoryBatch
	require.NoError(t, b.stageChange(inventoryOwner{lease: lease, exists: true, record: Placement{Backend: "backend-a", revision: 1}}, &inventoryChange{placement: Placement{Backend: "backend-a", SetAt: got.SetAt, Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}}}))
	require.True(t, len(b.writes) == 1 && b.writes[0].lifecycle != nil)

	path := s.db.Path()
	require.NoError(t, s.Close())
	expectation, err := NewAuthorityExpectation(freshTestProviderUUID, []string{"backend-a", "backend-b"})
	require.NoError(t, err)
	inspection, err := InspectAuthorityFile(path, expectation)
	require.NoError(t, err)
	require.NotContains(t, authorityDiagnosticCodes(inspection), "placement_lifecycle_missing")
}

func TestCallbackReleaseAndFinishSerializeWithCompleteRestore(t *testing.T) {
	t.Run("releaseCallback waits for dispatchMu", func(t *testing.T) {
		f := newRestoreDispatchFixture(t, "restore-src-ser-rel", "restore-dst-ser-rel")
		call := requireRestoreCall(t, f.coordinator, f.bound)
		cb := f.coordinator.tryClaimCallback("restore-dst-ser-rel", f.initiation.ID())
		require.True(t, cb.Claimed())

		// Hold dispatchMu (modeling completeRestore between callbackOwnsDispatch and AbortDispatch).
		f.coordinator.dispatchMu.Lock()
		done := make(chan bool, 1)
		go func() {
			done <- f.coordinator.releaseCallback(cb.Claim())
		}()
		select {
		case <-done:
			f.coordinator.dispatchMu.Unlock()
			require.Fail(t, "releaseCallback must serialize under dispatchMu so Registry cannot transition mid-completeRestore")
		case <-time.After(30 * time.Millisecond):
		}
		require.True(t, f.coordinator.callbackOwnsDispatch(call.dispatch.operation))
		res := f.coordinator.completeCallbackOwnedRestore(call.dispatch, false)
		f.coordinator.dispatchMu.Unlock()

		require.NoError(t, res.Err())
		require.Equal(t, DispatchPreserved, res.Disposition())
		require.Empty(t, f.store.restoreClaims)
		require.True(t, <-done)
		require.True(t, f.coordinator.RuntimeController().Contains("restore-dst-ser-rel"))
	})

	t.Run("concurrent callback release and completeRestore never produce DispatchInvalid", func(t *testing.T) {
		for _, mode := range []string{"release-refused", "release-accepted", "confirm-refused", "refuse-refused"} {
			t.Run(mode, func(t *testing.T) {
				for i := range 25 {
					src := fmt.Sprintf("restore-src-race-%s-%d", mode, i)
					dst := fmt.Sprintf("restore-dst-race-%s-%d", mode, i)
					f := newRestoreDispatchFixture(t, src, dst)
					call := requireRestoreCall(t, f.coordinator, f.bound)
					cb := f.coordinator.tryClaimCallback(dst, f.initiation.ID())
					require.True(t, cb.Claimed())

					start := make(chan struct{})
					cbDone := make(chan error, 1)
					go func() {
						<-start
						switch mode {
						case "release-refused", "release-accepted":
							f.coordinator.releaseCallback(cb.Claim())
							cbDone <- nil
						case "confirm-refused":
							cbDone <- f.coordinator.finishConfirmedCallback(cb.Claim())
						case "refuse-refused":
							cbDone <- f.coordinator.finishRefusedCallback(cb.Claim())
						}
					}()
					close(start)
					outcome := refusedRestoreOutcomeForTest(t)
					if mode == "release-accepted" {
						outcome = backend.ConservativeRestoreCallOutcome(nil)
					}
					res := f.coordinator.completeRestore(call, outcome)
					require.NoError(t, <-cbDone)
					require.NotEqual(t, DispatchInvalid, res.Disposition(), "err=%v", res.Err())
					require.NoError(t, res.Err())
					require.Empty(t, f.store.restoreClaims)
				}
			})
		}
	})
}

func TestPeerConflictDuringSameBackendAttemptPreservesRetainedRestorability(t *testing.T) {
	const lease = reconciliationSweepLease
	f := newR5SweepFixture(t)
	s := f.store
	dbPath := s.db.Path()

	op := requireOperationID(t, "9810")
	requireTypedAttempt(t, s, lease, "backend-a", op)
	// Discover an earlier live generation on backend-a alongside the unsettled attempt.
	oldID := requireLifecycleID(t, "9811")
	f.projectFull(t, []backend.ProvisionInfo{{
		LeaseUUID: lease, BackendName: "backend-a",
		Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
		LifecycleGeneration: &backend.LifecycleGenerationObservation{
			Kind: backend.LifecycleGenerationTyped, ID: oldID.String(),
		},
	}}, nil, nil, nil)
	require.Equal(t, "backend-a", s.Lookup(lease).Backend)
	require.Equal(t, "backend-a", s.Lookup(lease).Attempt)
	require.False(t, s.lifecycleCache[lease].quarantined)
	require.False(t, s.lifecycleCache[lease].localStorage.Valid())

	// Sweep 1 (complete): backend-a reports paired retention AND peer backend-b competes.
	// Because report.sole is false while backend-b reports, canPinRetention cannot pin
	// localStorage; preserveSurvivor must NOT prematurely quarantine c without a pin,
	// and must keep untrustedPositive=true so peer retirement leaves a hold.
	f.projectFull(
		t,
		nil,
		[]backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-test"}},
		[]backend.ProvisionInfo{{LeaseUUID: lease, BackendName: "backend-b"}},
		nil,
	)
	got := s.Lookup(lease)
	require.True(t, got.Conflict)
	require.True(t, got.untrustedPositive, "peer conflict on unpinned retained survivor with active attempt must preserve hold")
	require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
	require.False(t, s.lifecycleCache[lease].quarantined, "must not quarantine unpinned live capability when peer prevents pinning")
	require.False(t, s.lifecycleCache[lease].localStorage.Valid())

	// Retire competing backend-b offline.
	require.NoError(t, s.Close())
	repair, err := OpenAttemptRepair(dbPath, freshTestProviderUUID)
	require.NoError(t, err)
	t.Cleanup(func() { _ = repair.Close() })
	plan, err := repair.PlanBackendRetirement("backend-b", testBackendStorageID("backend-b"))
	require.NoError(t, err)
	publishRetirementBackup(t, repair)
	_, err = repair.RetireBackend(plan, LostBackendAttestationText)
	require.NoError(t, err)
	require.NoError(t, repair.Sync())
	require.NoError(t, repair.Close())

	// Reopen on surviving topology [backend-a]: hold remains until sole complete retention pins localStorage.
	reopened, err := OpenStore(dbPath, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	require.NoError(t, configureBackendTopologyForTest(reopened, []string{"backend-a"}))
	require.True(t, reopened.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
	require.False(t, reopened.lifecycleCache[lease].quarantined)

	// Sole complete retention from backend-a releases the hold, pins localStorage, and quarantines atomically.
	projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")
	require.Equal(t, StateConfirmed, reopened.Lookup(lease).State())
	require.Equal(t, "backend-a", reopened.Lookup(lease).Attempt)
	require.True(t, reopened.lifecycleCache[lease].quarantined)
	require.True(t, reopened.lifecycleCache[lease].localStorage.Valid())

	// Refuse the unsettled attempt and renew retention proof: original storage stays restorable.
	refused, err := refuseOperationForTest(reopened, lease, "backend-a", op)
	require.NoError(t, err)
	require.True(t, refused)
	projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")

	held, err := reopened.reserveRestoreSource(lease)
	require.NoError(t, err, "retained storage on backend-a must remain restorable after peer retirement and attempt refusal")
	defer reopened.releaseRestoreSource(held)
	require.True(t, held.allows(reopened.Lookup(lease), testBackendRequestSnapshot(t), reopened.providerUUID))
}

func TestFirstSightingUnownedHoldPreservesTenantAcrossSweeps(t *testing.T) {
	const lease = reconciliationSweepLease
	shapes := []string{
		"partial-retention",
		"unpaired-retention",
		"unpaired-provision",
		"overlap",
		"two-step-unowned-hold",
	}
	followUps := []string{
		"silent-then-omitted-retention",
		"silent-then-omitted-provision",
		"contradictory-retention",
		"contradictory-provision",
		"matching-provision",
	}
	for _, shape := range shapes {
		for _, followUp := range followUps {
			t.Run(shape+"/"+followUp, func(t *testing.T) {
				f := newR5SweepFixture(t)
				s := f.store
				dbPath := s.db.Path()

				runShape := func() {
					switch shape {
					case "partial-retention":
						f.backendA.provisions = nil
						f.backendA.retentions = []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-a"}}
						sweep, err := f.reconciler.BeginSweep()
						require.NoError(t, err)
						pA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
						require.NoError(t, err)
						rA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
						require.NoError(t, err)
						_, err = sweep.RecordBackendInventory(pA, rA)
						require.NoError(t, err)
						require.NoError(t, sweep.SealInventory())
						_, err = sweep.Project()
						require.NoError(t, err)
						sweep.End()
					case "unpaired-retention":
						f.backendA.provisions = nil
						f.backendA.retentions = []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-a"}}
						f.backendB.provisions, f.backendB.retentions = nil, nil
						sweep, err := f.reconciler.BeginSweep()
						require.NoError(t, err)
						rA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
						require.NoError(t, err)
						require.NoError(t, sweep.RejectRetentionInventory(rA))
						pB, err := sweep.CollectProvisionInventory(t.Context(), "backend-b")
						require.NoError(t, err)
						rB, err := sweep.CollectRetentionInventory(t.Context(), "backend-b")
						require.NoError(t, err)
						_, err = sweep.RecordBackendInventory(pB, rB)
						require.NoError(t, err)
						require.NoError(t, sweep.SealInventory())
						_, err = sweep.Project()
						require.NoError(t, err)
						sweep.End()
					case "unpaired-provision":
						f.backendA.provisions = []backend.ProvisionInfo{{
							LeaseUUID: lease, BackendName: "backend-a",
							Tenant: "tenant-a", ProviderUUID: freshTestProviderUUID,
							LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
						}}
						f.backendA.retentions = nil
						f.backendB.provisions, f.backendB.retentions = nil, nil
						sweep, err := f.reconciler.BeginSweep()
						require.NoError(t, err)
						pA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
						require.NoError(t, err)
						require.NoError(t, sweep.RejectProvisionInventory(pA))
						pB, err := sweep.CollectProvisionInventory(t.Context(), "backend-b")
						require.NoError(t, err)
						rB, err := sweep.CollectRetentionInventory(t.Context(), "backend-b")
						require.NoError(t, err)
						_, err = sweep.RecordBackendInventory(pB, rB)
						require.NoError(t, err)
						require.NoError(t, sweep.SealInventory())
						_, err = sweep.Project()
						require.NoError(t, err)
						sweep.End()
					case "overlap":
						f.projectFull(
							t,
							[]backend.ProvisionInfo{{
								LeaseUUID: lease, BackendName: "backend-a",
								LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
							}},
							[]backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-a"}},
							nil, nil,
						)
					case "two-step-unowned-hold":
						sweep1, err := f.reconciler.BeginSweep()
						require.NoError(t, err)
						require.NoError(t, sweep1.RecordUntrusted("backend-a", []string{lease}))
						require.NoError(t, sweep1.SealInventory())
						_, err = sweep1.Project()
						require.NoError(t, err)
						sweep1.End()
						require.Equal(t, "backend-a", s.Lookup(lease).unownedHoldReporter())
						require.NotContains(t, s.inventoryDisputes, lease)
						// Second sweep is partial retention naming tenant-a on existing unowned hold.
						f.backendA.provisions = nil
						f.backendA.retentions = []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-a"}}
						sweep2, err := f.reconciler.BeginSweep()
						require.NoError(t, err)
						pA, err := sweep2.CollectProvisionInventory(t.Context(), "backend-a")
						require.NoError(t, err)
						rA, err := sweep2.CollectRetentionInventory(t.Context(), "backend-a")
						require.NoError(t, err)
						_, err = sweep2.RecordBackendInventory(pA, rA)
						require.NoError(t, err)
						require.NoError(t, sweep2.SealInventory())
						_, err = sweep2.Project()
						require.NoError(t, err)
						sweep2.End()
					}
				}
				runShape()

				// Unowned hold keeps no lifecycle row, persists RestrictTenant="tenant-a", and clears sweep marker.
				require.Equal(t, "backend-a", s.Lookup(lease).unownedHoldReporter())
				require.NotContains(t, s.lifecycleCache, lease)
				require.Equal(t, "tenant-a", s.inventoryDisputes[lease].RestrictTenant)
				require.Zero(t, s.pendingInventorySweepID)
				require.True(t, s.CurrentAdmissionBaseline().Valid(), "unowned hold must not stall sibling leases")

				// Verify offline inspection and reopen persistence.
				require.NoError(t, s.Close())
				expectation, err := NewAuthorityExpectation(freshTestProviderUUID, []string{"backend-a", "backend-b"})
				require.NoError(t, err)
				inspection, err := InspectAuthorityFile(dbPath, expectation)
				require.NoError(t, err)
				require.NotContains(t, authorityDiagnosticCodes(inspection), "placement_lifecycle_missing")

				reopened, err := OpenStore(dbPath, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
				require.NoError(t, err)
				t.Cleanup(func() { _ = reopened.Close() })
				require.NoError(t, configureBackendTopologyForTest(reopened, []string{"backend-a", "backend-b"}))
				require.Equal(t, "backend-a", reopened.Lookup(lease).unownedHoldReporter())
				require.Equal(t, "tenant-a", reopened.inventoryDisputes[lease].RestrictTenant)

				reopenedFix := bindR5SweepFixture(t, reopened)

				// A silent sweep must preserve the unowned hold and its RestrictTenant without stalling siblings.
				reopenedFix.projectFull(t, nil, nil, nil, nil)
				require.Equal(t, "backend-a", reopened.Lookup(lease).unownedHoldReporter())
				require.Equal(t, "tenant-a", reopened.inventoryDisputes[lease].RestrictTenant)
				require.True(t, reopened.CurrentAdmissionBaseline().Valid())

				reqBase := testBackendRequestSnapshot(t)
				reqA, err := newBackendRequestSnapshot("tenant-a", reqBase.ProviderUUID(), reqBase.Items())
				require.NoError(t, err)
				reqB, err := newBackendRequestSnapshot("tenant-b", reqBase.ProviderUUID(), reqBase.Items())
				require.NoError(t, err)

				switch followUp {
				case "silent-then-omitted-retention":
					reopenedFix.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease}}, nil, nil)
					require.Equal(t, StateConfirmed, reopened.Lookup(lease).State())
					require.NotContains(t, reopened.inventoryDisputes, lease)
					require.Equal(t, "tenant-a", reopened.lifecycleCache[lease].localTenant)
					held, rErr := reopened.reserveRestoreSource(lease)
					require.NoError(t, rErr)
					defer reopened.releaseRestoreSource(held)
					require.True(t, held.allows(reopened.Lookup(lease), reqA, reopened.providerUUID))
					require.False(t, held.allows(reopened.Lookup(lease), reqB, reopened.providerUUID))
				case "silent-then-omitted-provision":
					reopenedFix.projectFull(t, []backend.ProvisionInfo{{
						LeaseUUID: lease, BackendName: "backend-a",
						LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
					}}, nil, nil, nil)
					require.Equal(t, StateConfirmed, reopened.Lookup(lease).State())
					require.NotContains(t, reopened.inventoryDisputes, lease)
					require.Equal(t, "tenant-a", reopened.lifecycleCache[lease].localTenant)
					held, rErr := reopened.reserveRestoreSource(lease)
					require.NoError(t, rErr)
					defer reopened.releaseRestoreSource(held)
					require.True(t, held.allows(reopened.Lookup(lease), reqA, reopened.providerUUID))
					require.False(t, held.allows(reopened.Lookup(lease), reqB, reopened.providerUUID))
				case "contradictory-retention":
					reopenedFix.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-b"}}, nil, nil)
					got := reopened.Lookup(lease)
					require.Equal(t, StateUnusable, got.State())
					require.True(t, got.ConflictOwnersUnknown)
					require.False(t, got.untrustedPositive)
					require.True(t, reopened.lifecycleCache[lease].quarantined)
					require.NotContains(t, reopened.inventoryDisputes, lease)
				case "contradictory-provision":
					reopenedFix.projectFull(t, []backend.ProvisionInfo{{
						LeaseUUID: lease, BackendName: "backend-a",
						Tenant: "tenant-b", ProviderUUID: freshTestProviderUUID,
						LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
					}}, nil, nil, nil)
					got := reopened.Lookup(lease)
					require.Equal(t, StateUnusable, got.State())
					require.True(t, got.ConflictOwnersUnknown)
					require.False(t, got.untrustedPositive)
					require.True(t, reopened.lifecycleCache[lease].quarantined)
					require.NotContains(t, reopened.inventoryDisputes, lease)
				case "matching-provision":
					reopenedFix.projectFull(t, []backend.ProvisionInfo{{
						LeaseUUID: lease, BackendName: "backend-a",
						Tenant: "tenant-a", ProviderUUID: freshTestProviderUUID,
						LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
					}}, nil, nil, nil)
					require.Equal(t, StateConfirmed, reopened.Lookup(lease).State())
					require.NotContains(t, reopened.inventoryDisputes, lease)
					require.Equal(t, "tenant-a", reopened.lifecycleCache[lease].principal.tenant)
				}
			})
		}
	}
}

func TestOwnerEarlierOmittedPrincipalRejectsCrossTenantFollowUp(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, followUp := range []string{"provision-t2", "retention-t2", "unpaired-retention-t2"} {
		t.Run(followUp, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			op := requireOperationID(t, "9820")
			oldID := requireLifecycleID(t, "9821")
			requireTypedAttempt(t, s, lease, "backend-a", op)

			// Sweep 1: backend-a reports an earlier generation with omitted legacy principal {}.
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a",
				LifecycleGeneration: &backend.LifecycleGenerationObservation{
					Kind: backend.LifecycleGenerationTyped, ID: oldID.String(),
				},
			}}, nil, nil, nil)
			require.Equal(t, StateConfirmed, s.Lookup(lease).State())
			require.Equal(t, "backend-a", s.Lookup(lease).Backend)
			require.Equal(t, "backend-a", s.Lookup(lease).Attempt)
			require.Equal(t, "tenant-test", s.lifecycleCache[lease].localTenant)

			// Sweep 2: backend-a names a different tenant ("other-tenant") for that generation.
			// Must trigger ownerContradiction -> ConflictOwnersUnknown=true (matching direct Sweep 1).
			switch followUp {
			case "provision-t2":
				f.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID: lease, BackendName: "backend-a",
					Tenant: "other-tenant", ProviderUUID: freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{
						Kind: backend.LifecycleGenerationTyped, ID: oldID.String(),
					},
				}}, nil, nil, nil)
			case "retention-t2":
				f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "other-tenant"}}, nil, nil)
			case "unpaired-retention-t2":
				f.backendA.provisions = nil
				f.backendA.retentions = []backend.RetainedLease{{LeaseUUID: lease, Tenant: "other-tenant"}}
				f.backendB.provisions, f.backendB.retentions = nil, nil
				sweep, err := f.reconciler.BeginSweep()
				require.NoError(t, err)
				rA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
				require.NoError(t, err)
				require.NoError(t, sweep.RejectRetentionInventory(rA))
				pB, err := sweep.CollectProvisionInventory(t.Context(), "backend-b")
				require.NoError(t, err)
				rB, err := sweep.CollectRetentionInventory(t.Context(), "backend-b")
				require.NoError(t, err)
				_, err = sweep.RecordBackendInventory(pB, rB)
				require.NoError(t, err)
				require.NoError(t, sweep.SealInventory())
				_, err = sweep.Project()
				require.NoError(t, err)
				sweep.End()
			}
			got := s.Lookup(lease)
			require.Equal(t, StateUnusable, got.State())
			require.True(t, got.ConflictOwnersUnknown, "cross-tenant follow-up after omitted-principal ownerEarlier must quarantine")
			require.False(t, got.untrustedPositive)

			// Sweep 3: reporting the attempt generation with tenant-test must NOT overwrite/promote over the contradiction.
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a",
				Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{
					Kind: backend.LifecycleGenerationTyped, ID: op.String(),
				},
			}}, nil, nil, nil)
			after := s.Lookup(lease)
			require.Equal(t, StateUnusable, after.State())
			require.True(t, after.ConflictOwnersUnknown)
			require.Equal(t, "backend-a", after.Attempt)
		})
	}
}

func TestUnusableGenerationOnUnownedAttemptPlacesReversibleHold(t *testing.T) {
	const lease = reconciliationSweepLease
	op := requireOperationID(t, "9831")
	f := newR5SweepFixture(t)
	s := f.store
	requireTypedAttempt(t, s, lease, "backend-a", op)

	f.projectFull(t, []backend.ProvisionInfo{{
		LeaseUUID: lease, BackendName: "backend-a",
		Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
		LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationUnusable},
	}}, nil, nil, nil)
	got := s.Lookup(lease)
	require.True(t, got.CanResolveUntrustedPositive("backend-a"), "unusable generation on unowned attempt must place reversible hold, not ConflictOwnersUnknown")
	require.False(t, got.ConflictOwnersUnknown)

	// Subsequent exact attempt observation recovers cleanly.
	f.projectFull(t, []backend.ProvisionInfo{{
		LeaseUUID: lease, BackendName: "backend-a",
		Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
		LifecycleGeneration: &backend.LifecycleGenerationObservation{
			Kind: backend.LifecycleGenerationTyped, ID: op.String(),
		},
	}}, nil, nil, nil)
	require.Equal(t, StateConfirmed, s.Lookup(lease).State())
	require.Empty(t, s.Lookup(lease).Attempt)
	require.Equal(t, lifecycleIDFromOperation(t, op), s.CurrentLifecycle(lease).ID())
}

func TestAbsentRowDisputesAndRestrictionsSurviveProtectedSweeps(t *testing.T) {
	const lease = reconciliationSweepLease

	for _, followUp := range []string{"silent-then-omitted", "contradictory-tenant", "competing-peer"} {
		t.Run("operation-active-absent/"+followUp, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			dbPath := s.db.Path()

			lc := f.coordinator.operations.TryClaimLeaseNow(lease)
			require.True(t, lc.Acquired())
			init := f.coordinator.operations.TryInitiateProvisionClaimed(
				lc.Claim(), testProvisionInitiation(t, lease, "tenant-a", "backend-a"),
			)
			require.True(t, init.Started())

			// Sweep 1 while operation is active and placement row is absent (revision 0).
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID: lease, BackendName: "backend-a",
				Tenant: "tenant-a", ProviderUUID: freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
			}}, nil, nil, nil)
			require.Equal(t, StateAbsent, s.Lookup(lease).State())
			d, ok := s.inventoryDisputes[lease]
			require.True(t, ok, "absent-row RestrictTenant must be persisted instead of dropped at Revision==0")
			require.True(t, d.Absent)
			require.Zero(t, d.Revision)
			require.Equal(t, "tenant-a", d.RestrictTenant)

			require.Equal(t, operation.InitiationAborted, f.coordinator.operations.AbortInitiation(init.Capability()))
			require.True(t, f.coordinator.operations.ReleaseLease(lc.Claim()))

			// Reopen to prove absent-row dispute round-trips cleanly through topology metadata.
			require.NoError(t, s.Close())
			reopened, err := OpenStore(dbPath, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
			require.NoError(t, err)
			t.Cleanup(func() { _ = reopened.Close() })
			require.NoError(t, configureBackendTopologyForTest(reopened, []string{"backend-a", "backend-b"}))
			require.True(t, reopened.inventoryDisputes[lease].Absent)
			require.Equal(t, "tenant-a", reopened.inventoryDisputes[lease].RestrictTenant)
			rf := bindR5SweepFixture(t, reopened)

			// Silent sweep keeps absent-row RestrictTenant without stalling sibling leases.
			rf.projectFull(t, nil, nil, nil, nil)
			require.Equal(t, StateAbsent, reopened.Lookup(lease).State())
			require.True(t, reopened.inventoryDisputes[lease].Absent)
			require.Equal(t, "tenant-a", reopened.inventoryDisputes[lease].RestrictTenant)
			require.True(t, reopened.CurrentAdmissionBaseline().Valid())

			switch followUp {
			case "silent-then-omitted":
				rf.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID: lease, BackendName: "backend-a",
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
				}}, nil, nil, nil)
				require.Equal(t, StateConfirmed, reopened.Lookup(lease).State())
				require.NotContains(t, reopened.inventoryDisputes, lease)
				require.Equal(t, "tenant-a", reopened.lifecycleCache[lease].localTenant)
			case "contradictory-tenant":
				rf.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID: lease, BackendName: "backend-a",
					Tenant: "tenant-b", ProviderUUID: freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
				}}, nil, nil, nil)
				got := reopened.Lookup(lease)
				require.Equal(t, StateUnusable, got.State())
				require.True(t, got.ConflictOwnersUnknown)
				require.True(t, reopened.lifecycleCache[lease].quarantined)
				require.NotContains(t, reopened.inventoryDisputes, lease)
			case "competing-peer":
				rf.projectFull(t, nil, nil, []backend.ProvisionInfo{{
					LeaseUUID: lease, BackendName: "backend-b",
					Tenant: "tenant-a", ProviderUUID: freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
				}}, nil)
				got := reopened.Lookup(lease)
				require.Equal(t, StateUnusable, got.State())
				require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
				require.True(t, reopened.lifecycleCache[lease].quarantined)
				require.NotContains(t, reopened.inventoryDisputes, lease)
			}
		})
	}

	t.Run("maintenance-pending-absent-detached-contradiction-and-tenant", func(t *testing.T) {
		oldID := requireLifecycleID(t, "9835")
		wrongID := requireLifecycleID(t, "9836")
		owner := inventoryOwner{
			lease:         lease,
			providerUUID:  freshTestProviderUUID,
			exists:        false,
			hasCapability: true,
			capability:    lifecycleCapability{backend: "backend-a", id: oldID},
		}

		// Contradiction on absent detached owner under pending maintenance fences only this lease with Absent=true.
		badInput := inventoryInput{
			owner: owner,
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: wrongID},
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryMaintenancePending,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}
		batch := inventoryBatch{result: projectionResult{Fenced: make(map[string]struct{}), unresolvedPositives: make(map[string]struct{})}}
		require.NoError(t, batch.stage(badInput))
		require.Empty(t, batch.result.unresolvedPositives, "absent maintenance dispute must not stall sibling leases")
		d, ok := batch.disputes[lease]
		require.True(t, ok, "absent maintenance contradiction must be persisted in batch.disputes")
		require.True(t, d.Absent)
		require.Zero(t, d.Revision)
		require.Equal(t, []string{"backend-a"}, d.Backends)

		// Subsequent silent writable sweep materializes ConflictOwnersUnknown and quarantines c.
		silent := inventoryInput{
			owner:      owner,
			prior:      d,
			protection: inventoryWritable,
			complete:   true,
			now:        time.Unix(1700000010, 0),
		}
		change, ok := silent.decide().(*inventoryChange)
		require.True(t, ok)
		require.True(t, change.placement.ConflictOwnersUnknown)
		require.NotNil(t, change.lifecycle)
		require.True(t, change.lifecycle.quarantined)

		// Tenant restriction on absent detached owner under pending maintenance keeps
		// the positive barrier for a live sighting while recording Absent=true, RestrictTenant.
		tenantInput := badInput
		tenantInput.report.generation = LifecycleObservation{Kind: LifecycleObservationTyped, ID: oldID}
		tenantInput.report.principal = runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID}
		tenantBatch := inventoryBatch{result: projectionResult{Fenced: make(map[string]struct{}), unresolvedPositives: make(map[string]struct{})}}
		require.NoError(t, tenantBatch.stage(tenantInput))
		require.Contains(t, tenantBatch.result.unresolvedPositives, lease)
		td, ok := tenantBatch.disputes[lease]
		require.True(t, ok)
		require.True(t, td.Absent)
		require.Equal(t, "tenant-a", td.RestrictTenant)

		// A silent sweep under pending maintenance keeps td fenced without stalling siblings.
		maintSilent := inventoryBatch{result: projectionResult{Fenced: make(map[string]struct{}), unresolvedPositives: make(map[string]struct{})}}
		require.NoError(t, maintSilent.stage(inventoryInput{owner: owner, prior: td, protection: inventoryMaintenancePending, complete: true, now: time.Unix(1700000005, 0)}))
		require.Empty(t, maintSilent.result.unresolvedPositives)
		require.Equal(t, td, maintSilent.disputes[lease])

		// Silent writable sweep persists localTenant directly on the detached
		// capability without writing a zero placement row and clears the Absent dispute.
		silentTenant := silent
		silentTenant.prior = td
		lcChange, ok := silentTenant.decide().(*inventoryChange)
		require.True(t, ok, "silent writable sweep on absent detached RestrictTenant must persist lifecycleOnly localTenant, got %T", silentTenant.decide())
		require.True(t, lcChange.lifecycleOnly)
		require.NotNil(t, lcChange.lifecycle)
		require.Equal(t, "tenant-a", lcChange.lifecycle.localTenant)

		// Silent active-operation sweep on absent detached RestrictTenant must also stay fenced
		// rather than fabricating an empty-ConflictBackends hold.
		silentActive := silentTenant
		silentActive.protection = inventoryOperationActive
		fencedActive, ok := silentActive.decide().(inventoryFenced)
		require.True(t, ok, "silent active-op sweep on absent detached RestrictTenant must keep fenced dispute, got %T", silentActive.decide())
		require.Equal(t, td, fencedActive.dispute)

		// Omitted-principal reattachment applies localTenant="tenant-a".
		reattach := silentTenant
		reattach.report = inventoryReport{
			kind:       provisionReport,
			name:       "backend-a",
			reporters:  []string{"backend-a"},
			sole:       true,
			generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: oldID},
		}
		reattached, ok := reattach.decide().(*inventoryChange)
		require.True(t, ok)
		require.Equal(t, "backend-a", reattached.placement.Backend)
		require.NotNil(t, reattached.lifecycle)
		require.Equal(t, "tenant-a", reattached.lifecycle.localTenant)
	})
}

func TestR29PolicyPeerConflictRetentionAndUnboundUnknownAttempt(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-4466554406a7"
	req := testBackendRequestSnapshot(t) // tenant-test
	op2 := requireOperationID(t, "10017")
	id1, id2 := requireLifecycleID(t, "10018"), lifecycleIDFromOperation(t, op2)
	pinA := testBackendStorageID("backend-a")
	now := time.Unix(1700000000, 0)

	t.Run("peer-conflict-unchanged-retention-represented-and-recoverable", func(t *testing.T) {
		rec := Placement{Backend: "backend-a", Conflict: true, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 9}
		for _, tc := range []struct {
			name string
			cap  lifecycleCapability
		}{
			{"retired", lifecycleCapability{backend: "backend-a", id: id1, retired: true, principal: runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID}}},
			{"pinned", lifecycleCapability{backend: "backend-a", id: id1, quarantined: true, localStorage: pinA, principal: runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID}}},
			{"storage-only", lifecycleCapability{quarantined: true, localStorage: pinA}},
			{"withdrawn", lifecycleCapability{backend: "backend-a", id: id1, quarantined: true, principal: runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				owner := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, record: rec, capability: tc.cap, exists: true, hasCapability: true}
				covRep := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a", "backend-b"}, storageID: pinA}
				fenced, ok := (inventoryInput{owner: owner, report: covRep, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryFenced)
				require.True(t, ok, "expected inventoryFenced for %s", tc.name)
				require.False(t, fenced.dispute.active())
				require.False(t, fenced.retained)

				peerRep := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a", "backend-c"}, storageID: pinA}
				unres, ok := (inventoryInput{owner: owner, report: peerRep, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryUnresolved)
				require.True(t, ok)
				require.False(t, unres.dispute.RequireConflict, "unchanged %s retention must not escalate peer dispute to RequireConflict", tc.name)
				require.Equal(t, []string{"backend-a", "backend-b", "backend-c"}, unres.dispute.Backends)
			})
		}
		liveOwner := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, record: rec, capability: lifecycleCapability{backend: "backend-a", id: id1}, exists: true, hasCapability: true}
		peerRep := inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a", "backend-c"}, storageID: pinA}
		unres, ok := (inventoryInput{owner: liveOwner, report: peerRep, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryUnresolved)
		require.True(t, ok)
		require.True(t, unres.dispute.RequireConflict)
	})

	t.Run("unbound-incumbent-unknown-attempt-withdraws-lineage", func(t *testing.T) {
		rec := Placement{
			Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2,
			attemptOperationKind: 1, attemptRequestSnapshot: req,
			attemptCallbackPair: testCallbackPair(op2), revision: 9,
		}
		for _, tc := range []struct {
			name      string
			cap       lifecycleCapability
			tenant    string
			reporters []string
			wantQuar  bool
			wantHold  bool
			wantTen   string
		}{
			{"storage-only-attempt-tenant", lifecycleCapability{quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2}, req.Tenant(), nil, true, false, ""},
			{"storage-only-omitted-tenant", lifecycleCapability{quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2}, "", nil, true, false, ""},
			{"unbound-legacy-attempt-tenant", lifecycleCapability{backend: "backend-a", attemptBackend: "backend-a", attemptID: id2}, req.Tenant(), nil, true, false, ""},
			{"unbound-legacy-other-tenant-narrows", lifecycleCapability{backend: "backend-a", attemptBackend: "backend-a", attemptID: id2}, "tenant-old", nil, false, false, "tenant-old"},
			{"unbound-peer-conflict-holds-and-withdraws", lifecycleCapability{backend: "backend-a", attemptBackend: "backend-a", attemptID: id2}, req.Tenant(), []string{"backend-a", "backend-b"}, true, true, ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var p runtimePrincipal
				if tc.tenant != "" {
					p = runtimePrincipal{tenant: tc.tenant, providerUUID: freshTestProviderUUID}
				}
				reps := tc.reporters
				if len(reps) == 0 {
					reps = []string{"backend-a"}
				}
				in := inventoryInput{
					owner:      inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, record: rec, capability: tc.cap, exists: true, hasCapability: true},
					report:     inventoryReport{kind: provisionReport, name: "backend-a", reporters: reps, sole: len(reps) == 1, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}, principal: p},
					observed:   true,
					only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
					protection: inventoryWritable, complete: true, now: now,
				}
				ch, ok := in.decide().(*inventoryChange)
				require.True(t, ok, "got %T", in.decide())
				require.Equal(t, tc.wantHold, ch.placement.untrustedPositive)
				require.NotNil(t, ch.lifecycle)
				require.NoError(t, validateLifecycleCapability(*ch.lifecycle))
				require.Equal(t, tc.wantQuar, ch.lifecycle.quarantined)
				require.False(t, ch.lifecycle.hasRestorePin())
				require.Equal(t, tc.wantTen, ch.lifecycle.localTenant)
			})
		}
		heldRec := rec
		heldRec.Conflict, heldRec.untrustedPositive, heldRec.ConflictBackends = true, true, []string{"backend-a"}
		heldIn := inventoryInput{
			owner:      inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, record: heldRec, capability: lifecycleCapability{backend: "backend-a", attemptBackend: "backend-a", attemptID: id2}, exists: true, hasCapability: true},
			report:     inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryWritable, complete: true, now: now,
		}
		heldCh, ok := heldIn.decide().(*inventoryChange)
		require.True(t, ok)
		require.NotNil(t, heldCh.lifecycle)
		require.True(t, heldCh.lifecycle.quarantined)
		heldIn.owner.record.ConflictBackends = []string{"backend-a", "backend-b"}
		heldIn.report.reporters = []string{"backend-a", "backend-b"}
		heldIn.report.sole = false
		require.True(t, heldIn.independentSurvivor(heldIn.owner.assess(heldIn.report, "")))
	})
}

func TestR32DesignDetachedStoragePinnedOwnerAndSilentDeferredTenant(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-4466554406a7"
	req := testBackendRequestSnapshot(t) // tenant-test
	op2 := requireOperationID(t, "10017")
	id1, id2 := requireLifecycleID(t, "10018"), lifecycleIDFromOperation(t, op2)
	pinA, pinB := testBackendStorageID("backend-a"), testBackendStorageID("backend-b")
	now := time.Unix(1700000000, 0)
	run := func(o inventoryOwner, r inventoryReport) *inventoryChange {
		ch, ok := (inventoryInput{owner: o, report: r, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
		require.True(t, ok)
		return ch
	}

	t.Run("detached-storage-pinned-guards", func(t *testing.T) {
		det := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, hasCapability: true, capability: lifecycleCapability{quarantined: true, localStorage: pinA, localTenant: "tenant-a"}}
		for _, k := range []inventoryReportKind{provisionReport, retentionReport} {
			ch := run(det, inventoryReport{kind: k, name: "backend-b", reporters: []string{"backend-b"}, sole: true, storageID: pinB, generation: LifecycleObservation{Kind: LifecycleObservationLegacy}})
			require.True(t, ch.placement.ConflictOwnersUnknown)
			require.False(t, ch.lifecycle.hasRestorePin())
		}
		held := run(det, inventoryReport{kind: provisionReport, name: "backend-b", reporters: []string{"backend-b"}, sole: true, generation: LifecycleObservation{Kind: LifecycleObservationLegacy}})
		require.True(t, held.placement.untrustedPositive)
		require.Empty(t, held.placement.Backend)

		same := run(det, inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationLegacy}})
		require.Equal(t, "backend-a", same.placement.Backend)
		require.Equal(t, pinA, same.lifecycle.localStorage)

		att := inventoryOwner{
			lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true,
			record:     Placement{Attempt: "backend-b", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 4},
			capability: lifecycleCapability{quarantined: true, localStorage: pinA, attemptBackend: "backend-b", attemptID: id2},
		}
		for _, r := range []inventoryReport{
			{kind: provisionReport, name: "backend-b", reporters: []string{"backend-b"}, sole: true, storageID: pinB, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}},
			{kind: retentionReport, name: "backend-b", reporters: []string{"backend-b"}, sole: true, storageID: pinB, principal: runtimePrincipal{tenant: req.Tenant()}},
		} {
			ch := run(att, r)
			require.True(t, ch.placement.untrustedPositive)
			require.Empty(t, ch.placement.Backend)
		}
	})

	t.Run("multi-reporter-detached-storage-pinned", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		s.mu.Lock()
		c := lifecycleCapability{quarantined: true, localStorage: pinA, localTenant: "tenant-a"}
		require.NoError(t, s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
			enc, err := encodeLifecycleCapability(c)
			require.NoError(t, err)
			return tx.Bucket(lifecycleCapabilityBucketName).Put([]byte(lease), enc)
		}))
		s.cacheWrittenLifecycleLocked(lease, c)
		s.mu.Unlock()
		f.projectFull(t,
			[]backend.ProvisionInfo{{LeaseUUID: lease, BackendName: "backend-a", Tenant: "tenant-other", ProviderUUID: freshTestProviderUUID}}, nil,
			[]backend.ProvisionInfo{{LeaseUUID: lease, BackendName: "backend-b", Tenant: "tenant-b", ProviderUUID: freshTestProviderUUID}}, nil,
		)
		require.True(t, s.Lookup(lease).ConflictOwnersUnknown)
		require.False(t, s.lifecycleCache[lease].hasRestorePin())
	})

	t.Run("attempt-report-kind-and-binding-guards", func(t *testing.T) {
		require.Nil(t, (inventoryInput{
			owner:      inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID},
			report:     inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, attemptReport: &inventoryReport{kind: noReport}},
			protection: inventoryWritable, complete: true, now: now,
		}).decide())

		badBind := Placement{Backend: "backend-a", Attempt: "backend-a", Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 7}
		unres, ok := (inventoryInput{
			owner:    inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true, record: badBind, capability: lifecycleCapability{backend: "backend-a", id: id1, localTenant: req.Tenant(), attemptBackend: "backend-a", attemptID: id1}},
			report:   inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA},
			observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: true, now: now,
		}).decide().(inventoryUnresolved)
		require.True(t, ok && unres.barrier == identifiedAttempt)

		// Nested attemptReport is rejected as invalid input.
		require.Nil(t, (inventoryInput{
			owner: inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID},
			report: inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"},
				attemptReport: &inventoryReport{kind: provisionReport, attemptReport: &inventoryReport{kind: provisionReport}}},
			protection: inventoryWritable, complete: true, now: now,
		}).decide())
	})

	t.Run("attached-wrong-storage-and-unanchored-restrict-tenant", func(t *testing.T) {
		// Attached routeLocal and pinnedRetention contradict changed storageID S2 != S1 even on partial/held/claimed sweeps.
		for _, cap := range []lifecycleCapability{
			{quarantined: true, localStorage: pinA, localTenant: "tenant-a"},
			{backend: "backend-a", id: id1, quarantined: true, localStorage: pinA},
		} {
			for _, complete := range []bool{false, true} {
				for _, kind := range []inventoryReportKind{provisionReport, retentionReport} {
					o := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true, record: Placement{Backend: "backend-a", revision: 5}, capability: cap}
					ch, ok := (inventoryInput{
						owner: o, observed: true, protection: inventoryWritable, complete: complete, now: now,
						report: inventoryReport{kind: kind, name: "backend-a", reporters: []string{"backend-a"}, sole: complete, storageID: pinB, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}, principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID}},
					}).decide().(*inventoryChange)
					require.True(t, ok)
					require.True(t, ch.placement.ConflictOwnersUnknown)
					require.NotNil(t, ch.lifecycle)
					require.False(t, ch.lifecycle.hasRestorePin())
				}
			}
			// Under inventoryClaimed, wrongStorage is not represented and records RequireConflict dispute.
			o := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true, record: Placement{Backend: "backend-a", revision: 5}, capability: cap}
			unres, ok := (inventoryInput{
				owner: o, observed: true, protection: inventoryClaimed, complete: true, now: now,
				report: inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinB, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}},
			}).decide().(inventoryUnresolved)
			require.True(t, ok)
			require.True(t, unres.dispute.RequireConflict)
		}
		// Omitted storageID on attached routeLocal downgrades to ownerRejected and cannot lift a reversible hold.
		heldLocal := inventoryOwner{
			lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true,
			record:     Placement{Backend: "backend-a", Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 5},
			capability: lifecycleCapability{quarantined: true, localStorage: pinA},
		}
		heldCh, ok := (inventoryInput{
			owner: heldLocal, observed: true, protection: inventoryWritable, complete: true, now: now,
			report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true},
		}).decide().(*inventoryChange)
		require.True(t, ok)
		require.True(t, heldCh.placement.untrustedPositive)

		// Withdrawn owner (!localStorage.Valid()) must not renew retention proof on complete claimed retention.
		withdrawn := inventoryOwner{
			lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true,
			record:     Placement{Backend: "backend-a", revision: 5},
			capability: lifecycleCapability{backend: "backend-a", id: id1, quarantined: true},
		}
		fenced, ok := (inventoryInput{
			owner: withdrawn, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			protection: inventoryClaimed, complete: true, now: now,
			report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA},
		}).decide().(inventoryFenced)
		require.True(t, ok)
		require.False(t, fenced.retained)

		// First sighting or unowned-hold resolution with !storageID.Valid() and RestrictTenant anchors quarantine + localTenant.
		for _, tc := range []struct {
			owner inventoryOwner
			prior inventoryDispute
			rep   inventoryReport
		}{
			{
				owner: inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID},
				rep:   inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}, principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID}},
			},
			{
				owner: inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID},
				rep:   inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, principal: runtimePrincipal{tenant: "tenant-a"}},
			},
			{
				owner: inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, exists: true, record: Placement{SetAt: now, Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 3}},
				prior: inventoryDispute{Revision: 3, Backends: []string{"backend-a"}, RestrictTenant: "tenant-a"},
				rep:   inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true},
			},
		} {
			ch, ok := (inventoryInput{owner: tc.owner, report: tc.rep, prior: tc.prior, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
			require.True(t, ok)
			require.Equal(t, "backend-a", ch.placement.Backend)
			require.NotNil(t, ch.lifecycle)
			require.NoError(t, validateLifecycleCapability(*ch.lifecycle))
			require.Equal(t, "backend-a", ch.lifecycle.backend)
			require.True(t, ch.lifecycle.quarantined)
			require.False(t, ch.lifecycle.localStorage.Valid())
			require.Equal(t, "tenant-a", ch.lifecycle.localTenant)
			// Follow-up live provision cannot un-quarantine; contradictory tenant contradicts.
			follow := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true, record: Placement{Backend: "backend-a", revision: 4}, capability: *ch.lifecycle}
			sameCh := (inventoryInput{owner: follow, observed: true, protection: inventoryWritable, complete: true, now: now, report: inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationLegacy}}}).decide().(*inventoryChange)
			require.True(t, sameCh.lifecycle.quarantined)
			require.Equal(t, "tenant-a", sameCh.lifecycle.localTenant)
			otherAssessed := follow.assess(inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationLegacy}, principal: runtimePrincipal{tenant: "tenant-b", providerUUID: freshTestProviderUUID}}, "")
			require.Equal(t, ownerContradiction, otherAssessed.identity)
		}

		// Omitted storageID on Unknown attempt read over storage-pinned incumbent places a reversible hold unless tenant contradicts both.
		attPin := inventoryOwner{
			lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true,
			record:     Placement{Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 6},
			capability: lifecycleCapability{quarantined: true, localStorage: pinA, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
		}
		for _, ten := range []string{"", "tenant-old", req.Tenant()} {
			ch := (inventoryInput{
				owner: attPin, observed: true, protection: inventoryWritable, complete: true, now: now,
				report: inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}, principal: runtimePrincipal{tenant: ten, providerUUID: freshTestProviderUUID}},
			}).decide().(*inventoryChange)
			require.True(t, ch.placement.untrustedPositive, "tenant=%q must place reversible hold", ten)
			require.False(t, ch.placement.ConflictOwnersUnknown, "tenant=%q must not permanently brick attempt", ten)
		}
		contra := (inventoryInput{
			owner: attPin, observed: true, protection: inventoryWritable, complete: true, now: now,
			report: inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}, principal: runtimePrincipal{tenant: "tenant-third", providerUUID: freshTestProviderUUID}},
		}).decide().(*inventoryChange)
		require.True(t, contra.placement.ConflictOwnersUnknown)

		// Withdrawn lease contradiction preserves dispute in deferObservation and stays unresolved in inventorySuperseded;
		// held withdrawn lease does not lift hold on retentionReport.
		for _, held := range []bool{false, true} {
			rec := Placement{Backend: "backend-a", revision: 9}
			if held {
				rec.Conflict, rec.untrustedPositive, rec.ConflictBackends = true, true, []string{"backend-a"}
			}
			wo := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true, record: rec, capability: lifecycleCapability{backend: "backend-a", id: id1, quarantined: true, localTenant: "tenant-a"}}
			badRep := inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, principal: runtimePrincipal{tenant: "tenant-b", providerUUID: freshTestProviderUUID}}
			fenced, ok := (inventoryInput{owner: wo, report: badRep, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision}, protection: inventoryOperationActive, complete: true, now: now}).decide().(inventoryFenced)
			require.True(t, ok)
			require.True(t, fenced.dispute.active())
			require.Equal(t, []string{"backend-a"}, fenced.dispute.Backends)
			_, ok = (inventoryInput{owner: wo, report: badRep, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision}, protection: inventorySuperseded, complete: true, now: now}).decide().(inventoryUnresolved)
			require.True(t, ok)
			if held {
				_, ok = (inventoryInput{owner: wo, observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention}, protection: inventoryWritable, complete: true, now: now, report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA}}).decide().(inventoryPreserved)
				require.True(t, ok)
			}
		}

		// Anonymous quarantined first discovery without storageID anchors backend so Sweep 2 learns tenant and Sweep 3 contradicts.
		for _, rep := range []inventoryReport{
			{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}},
			{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true},
		} {
			s1 := (inventoryInput{owner: inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID}, report: rep, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
			require.Equal(t, "backend-a", s1.lifecycle.backend)
			require.True(t, s1.lifecycle.quarantined)
			o2 := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true, record: Placement{Backend: "backend-a", revision: 2}, capability: *s1.lifecycle}
			s2 := (inventoryInput{owner: o2, observed: true, protection: inventoryWritable, complete: true, now: now, report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, principal: runtimePrincipal{tenant: "tenant-a"}}}).decide().(*inventoryChange)
			require.Equal(t, "tenant-a", s2.lifecycle.localTenant)
			o3 := o2
			o3.capability = *s2.lifecycle
			require.Equal(t, ownerContradiction, o3.assess(inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, principal: runtimePrincipal{tenant: "tenant-b"}}, "").identity)
		}
	})
}
