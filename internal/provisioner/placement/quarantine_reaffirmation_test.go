package placement

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

type quarantineReaffirmationFixture struct {
	coordinatorFixture
	reconciliation *ReconciliationCoordinator
	row            backend.ProvisionInfo
}

func newQuarantineReaffirmationFixture(t *testing.T, confirmed bool, kinds ...operation.Kind) quarantineReaffirmationFixture {
	t.Helper()
	f := newReaffirmationFixture(t, confirmed, kinds...)
	f.quarantine(t)
	return f
}

func newReaffirmationFixture(t *testing.T, confirmed bool, kinds ...operation.Kind) quarantineReaffirmationFixture {
	t.Helper()
	store := newTestStore(t)
	requireAdmissionBaseline(t, store, "backend-a", "backend-b")
	coordinator, err := NewOperationCoordinator(store, operation.NewRegistryWithCountObserver(nil))
	require.NoError(t, err)
	kind := operation.KindProvision
	if len(kinds) != 0 {
		kind = kinds[0]
	}
	var initiation operation.Initiation
	switch kind {
	case operation.KindProvision:
		leaseClaim := coordinator.operations.TryClaimLeaseNow(reconciliationSweepLease)
		require.True(t, leaseClaim.Acquired())
		requested := testProvisionInitiation(t, reconciliationSweepLease, "tenant-test", "backend-a")
		started := coordinator.operations.TryInitiateProvisionClaimed(leaseClaim.Claim(), requested)
		require.True(t, started.Started())
		initiation = started.Capability()
		attempt := requireTypedAttempt(t, store, reconciliationSweepLease, "backend-a", initiation.ID())
		dispatch, dispatchErr := coordinator.joinProvisionDispatch(initiation, attempt)
		require.NoError(t, dispatchErr)
		call := requireProvisionCall(t, coordinator, dispatch)
		contended := coordinator.tryClaimCallback(reconciliationSweepLease, initiation.ID())
		require.True(t, contended.Claimed())
		require.True(t, coordinator.completeProvision(call, backend.ConservativeProvisionCallOutcome(nil)).Superseded())
		require.True(t, coordinator.releaseCallback(contended.Claim()))
		require.True(t, coordinator.operations.ReleaseLease(leaseClaim.Claim()))
	case operation.KindRestore:
		const source = "018f47a2-8b1c-7def-8123-456789abcdee"
		sourceAttempt := requireTypedAttempt(t, store, source, "backend-a", requireOperationID(t, "4301"))
		applied, sourceErr := confirmAttemptForTest(store, sourceAttempt)
		require.NoError(t, sourceErr)
		require.True(t, applied)
		pair, result := coordinator.operations.TryClaimLeasePairNow(source, reconciliationSweepLease)
		require.Equal(t, operation.LeasePairAcquired, result)
		started := coordinator.operations.TryInitiateRestoreClaimed(pair,
			testRestoreInitiation(t, reconciliationSweepLease, "tenant-test"))
		require.True(t, started.Started())
		initiation = started.Capability()
		claim, claimErr := store.beginAuthorizedRestore(store.CurrentAdmissionBaseline(),
			store.Lookup(source).RecordRevision(), reconciliationSweepLease, initiation.ID(),
			testBackendRequestSnapshot(t), testCallbackPair(initiation.ID()))
		require.NoError(t, claimErr)
		dispatch, dispatchErr := coordinator.joinRestoreDispatch(takeRestoreAdmission(t, coordinator, initiation), claim)
		require.NoError(t, dispatchErr)
		bound, boundOK := coordinator.bindRestoreBackend(dispatch)
		require.True(t, boundOK)
		call := requireRestoreCall(t, coordinator, bound)
		contended := coordinator.tryClaimCallback(reconciliationSweepLease, initiation.ID())
		require.True(t, contended.Claimed())
		require.True(t, coordinator.completeRestore(call, backend.ConservativeRestoreCallOutcome(nil)).Superseded())
		require.True(t, coordinator.releaseCallback(contended.Claim()))
		require.True(t, coordinator.operations.ReleaseLeasePair(pair))
	default:
		t.Fatalf("unsupported fixture operation %v", kind)
	}
	if confirmed {
		claim, claimed, claimErr := store.claimAttempt(reconciliationSweepLease, initiation.ID())
		require.NoError(t, claimErr)
		require.True(t, claimed)
		applied, confirmErr := store.confirmClaimedAttempt(claim)
		require.NoError(t, confirmErr)
		require.True(t, applied)
	}
	execution := bindExecutionForTest(t, coordinator, executionRuntime("backend-a", "backend-b"))
	reconciliation, err := reconciliationCoordinatorWithReaderForTest(t, execution, &reconciliationSweepReader{})
	require.NoError(t, err)
	return quarantineReaffirmationFixture{
		coordinatorFixture: coordinatorFixture{store: store, coordinator: coordinator, initiation: initiation},
		reconciliation:     reconciliation,
		row: backend.ProvisionInfo{
			LeaseUUID: reconciliationSweepLease, BackendName: "backend-a", Tenant: "tenant-test",
			ProviderUUID: freshTestProviderUUID, Status: backend.ProvisionStatusReady,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{
				Kind: backend.LifecycleGenerationTyped, ID: initiation.ID().String(),
			},
		},
	}
}

func (fixture quarantineReaffirmationFixture) quarantine(t *testing.T) {
	t.Helper()
	store, coordinator, initiation := fixture.store, fixture.coordinator, fixture.initiation
	quarantine, err := fixture.reconciliation.BeginSweep()
	require.NoError(t, err)
	defer quarantine.End()
	// A failed retention endpoint leaves the successfully read provision as
	// conservative rejected membership, exactly as the collector adapter does.
	require.NoError(t, quarantine.collection.RecordUntrusted("backend-a", []string{reconciliationSweepLease}))
	require.NoError(t, quarantine.SealInventory())
	_, err = quarantine.Project()
	require.NoError(t, err)

	require.Equal(t, StateUnusable, store.Lookup(reconciliationSweepLease).State())
	blocked := coordinator.tryClaimCallback(reconciliationSweepLease, initiation.ID())
	require.False(t, blocked.Claimed())
	require.ErrorIs(t, blocked.Err(), ErrOperationSettlementGenerationUnavailable)
}

func (fixture quarantineReaffirmationFixture) collect(t *testing.T, scenario string) *ReconciliationSweep {
	t.Helper()
	sweep := fixture.observe(t, scenario)
	require.True(t, sweep.WasInFlight(reconciliationSweepLease))
	return sweep
}

func (fixture quarantineReaffirmationFixture) observe(t *testing.T, scenario string) *ReconciliationSweep {
	t.Helper()
	return fixture.observeWithSibling(t, scenario, "")
}

func (fixture quarantineReaffirmationFixture) observeWithSibling(t *testing.T, scenario, sibling string) *ReconciliationSweep {
	t.Helper()
	sweep, err := fixture.reconciliation.BeginSweep()
	require.NoError(t, err)
	t.Cleanup(sweep.End)
	row := fixture.row
	switch scenario {
	case "wrong generation":
		row.LifecycleGeneration = &backend.LifecycleGenerationObservation{
			Kind: backend.LifecycleGenerationTyped, ID: "123e4567-e89b-42d3-a456-426614174000",
		}
	case "unknown generation":
		row.LifecycleGeneration = nil
	case "legacy generation":
		row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
	case "wrong tenant":
		row.Tenant = "foreign-tenant"
	case "wrong provider":
		row.ProviderUUID = "foreign-provider"
	case "missing principal":
		row.Tenant = ""
	case "unusable generation":
		row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationUnusable}
	}
	for _, name := range []string{"backend-a", "backend-b"} {
		if name == "backend-b" && scenario == "missing peer" {
			continue
		}
		var rows []backend.ProvisionInfo
		var retentions []string
		if name == "backend-a" {
			if scenario == "retention only" {
				retentions = []string{reconciliationSweepLease}
			} else {
				rows = []backend.ProvisionInfo{row}
			}
		} else if sibling != "" {
			rows = []backend.ProvisionInfo{{LeaseUUID: sibling, BackendName: name}}
		}
		id := testBackendStorageID(name)
		if name == "backend-b" && scenario == "changed peer identity" {
			id = testBackendStorageID("replacement")
		}
		require.NoError(t, sweep.RecordProvision(name, id, rows))
		require.NoError(t, sweep.RecordRetention(name, id, retentions))
	}
	require.NoError(t, sweep.SealInventory())
	return sweep
}

// The original hold already excludes the affected owner. A second sealed
// read of the same endpoint may leave that hold in place indefinitely.
// Other leases must still be able to complete work on every such sweep.
func TestInventoryDisputeBusyHoldDoesNotStallSibling(t *testing.T) {
	const lease, sibling = reconciliationSweepLease, fencedAvailabilitySibling
	for _, tc := range []struct {
		state     string
		scenarios []string
	}{
		{"live", []string{"missing principal", "unknown generation"}},
		{"retired", []string{"retention only", "missing principal", "unknown generation"}},
	} {
		state := tc.state
		for _, scenario := range tc.scenarios {
			t.Run(state+"/"+scenario, func(t *testing.T) {
				f := newReaffirmationFixture(t, true)
				setProviderControlPlaneForTest(t, f.coordinator.execution, nil)
				if state == "retired" {
					result, err := f.store.retireLifecycle(lease, f.store.CurrentLifecycle(lease).ID())
					require.NoError(t, err)
					require.True(t, result.RetiredNow())
				}
				f.quarantine(t)
				held := f.store.Lookup(lease)
				saved := f.store.lifecycleCache[lease]
				for pass := range 2 {
					sweep := f.observeWithSibling(t, scenario, sibling)
					require.True(t, sweep.WasInFlight(lease))
					projected, err := sweep.Project()
					require.NoError(t, err)
					require.Equal(t, held, f.store.Lookup(lease))
					require.Equal(t, saved, f.store.lifecycleCache[lease])
					require.False(t, f.coordinator.tryClaimCallback(lease, f.initiation.ID()).Claimed())
					requireRetiredSource(t, f.store, false)
					require.Equal(t, StateConfirmed, projected.Record(sibling).State())
					action, disposition, err := projected.ObserveLiveAction(t.Context(), sibling)
					require.NoError(t, err)
					require.Equal(t, ReconciliationObservationReady, disposition, "pass %d", pass+1)
					require.True(t, projected.AdmissionBaseline().Valid())
					if pass == 1 {
						result := f.reconciliation.Provision(t.Context(), action, nil, PayloadFingerprint{})
						require.NoError(t, result.Err())
						require.Equal(t, "backend-b", result.BackendName())
						require.True(t, result.Dispatch().Applied())
					}
					require.True(t, f.reconciliation.ReleaseAction(action))
					sweep.End()
				}
			})
		}
	}
}

func TestQuarantineReaffirmationPreservesExactInFlightGeneration(t *testing.T) {
	for _, kind := range []operation.Kind{operation.KindProvision, operation.KindRestore} {
		for _, confirmed := range []bool{false, true} {
			t.Run(kind.String()+"/"+map[bool]string{false: "attempt", true: "confirmed"}[confirmed], func(t *testing.T) {
				fixture := newQuarantineReaffirmationFixture(t, confirmed, kind)
				before := fixture.store.Lookup(reconciliationSweepLease)
				lifecycleBefore := fixture.store.lifecycleCache[reconciliationSweepLease]
				sweep := fixture.collect(t, "exact")
				_, err := sweep.Project()
				require.NoError(t, err)
				after := fixture.store.Lookup(reconciliationSweepLease)
				require.False(t, after.Conflict, "a complete exact read must release the callback/quarantine cycle")
				require.Equal(t, lifecycleBefore, fixture.store.lifecycleCache[reconciliationSweepLease])
				before.Conflict, before.untrustedPositive = false, false
				before.ConflictBackends = nil
				before.revision, before.recordRevision = after.revision, after.recordRevision
				require.Equal(t, before, after, "reaffirmation must preserve every original operation field")
				claim := fixture.coordinator.tryClaimCallback(reconciliationSweepLease, fixture.initiation.ID())
				require.True(t, claim.Claimed(), "%v", claim.Err())
				want := OperationGenerationAttempt
				if confirmed {
					want = OperationGenerationConfirmed
				}
				require.Equal(t, want, claim.Claim().Generation())
				require.True(t, fixture.coordinator.releaseCallback(claim.Claim()))
			})
		}
	}
}

func TestQuarantineReaffirmationRequiresExactCompleteLineage(t *testing.T) {
	for _, confirmed := range []bool{false, true} {
		for _, scenario := range []string{
			"wrong generation", "unknown generation", "legacy generation", "wrong tenant", "wrong provider",
			"missing principal", "missing peer", "changed peer identity", "unbound peer identity", "retention only",
			"unknown historical owners", "multiple historical owners", "unusable lifecycle", "missing attempt marker",
		} {
			if confirmed && scenario == "missing attempt marker" {
				continue
			}
			t.Run(map[bool]string{false: "attempt", true: "confirmed"}[confirmed]+"/"+scenario, func(t *testing.T) {
				fixture := newQuarantineReaffirmationFixture(t, confirmed)
				switch scenario {
				case "unknown historical owners", "multiple historical owners":
					record := fixture.store.cache[reconciliationSweepLease]
					if scenario == "unknown historical owners" {
						record.ConflictOwnersUnknown = true
					} else {
						record.ConflictBackends = append(record.ConflictBackends, "backend-b")
					}
					fixture.store.cache[reconciliationSweepLease] = record
				case "unusable lifecycle", "missing attempt marker":
					capability := fixture.store.lifecycleCache[reconciliationSweepLease]
					if scenario == "unusable lifecycle" {
						capability.quarantined = true
					} else {
						capability.attemptBackend = ""
					}
					fixture.store.lifecycleCache[reconciliationSweepLease] = capability
				case "unbound peer identity":
					delete(fixture.store.backendStorageIDs, "backend-b")
					_, err := fixture.reconciliation.BeginSweep()
					require.ErrorIs(t, err, ErrBackendStorageIdentityUnbound)
					require.Equal(t, StateUnusable, fixture.store.Lookup(reconciliationSweepLease).State())
					return
				}
				before := fixture.store.Lookup(reconciliationSweepLease)
				lifecycleBefore := fixture.store.lifecycleCache[reconciliationSweepLease]
				sweep := fixture.collect(t, scenario)
				_, err := sweep.Project()
				if scenario == "changed peer identity" {
					require.ErrorIs(t, err, ErrBackendStorageIdentityMismatch)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, before, fixture.store.Lookup(reconciliationSweepLease))
				require.Equal(t, lifecycleBefore, fixture.store.lifecycleCache[reconciliationSweepLease])
				require.False(t, fixture.coordinator.tryClaimCallback(reconciliationSweepLease, fixture.initiation.ID()).Claimed())
			})
		}
	}
}

func TestQuarantineReaffirmationRejectsZeroForeignAndSupersededInventory(t *testing.T) {
	_, err := new(ReconciliationSweep).Project()
	require.ErrorIs(t, err, ErrInvalidInventoryFence)

	f := newQuarantineReaffirmationFixture(t, false)
	before := f.store.Lookup(reconciliationSweepLease)
	stale := f.collect(t, "exact")
	foreign := newQuarantineReaffirmationFixture(t, false)
	other := foreign.collect(t, "exact")
	_, err = f.store.projectInventory(stale.fence, other.sealed, stale.operations)
	require.ErrorIs(t, err, ErrInvalidInventoryEvidence)
	require.Equal(t, before, f.store.Lookup(reconciliationSweepLease))
	sweep := f.collect(t, "exact")
	_, err = stale.Project()
	require.ErrorIs(t, err, ErrInvalidInventoryFence)
	require.Equal(t, before, f.store.Lookup(reconciliationSweepLease))
	_, err = sweep.Project()
	require.NoError(t, err)
	require.False(t, f.store.Lookup(reconciliationSweepLease).Conflict)
	_, err = sweep.Project()
	require.ErrorIs(t, err, ErrInvalidInventoryFence)
}

func TestQuarantinedOperationRecoversAfterStoreReopen(t *testing.T) {
	for _, kind := range []operation.Kind{operation.KindProvision, operation.KindRestore} {
		t.Run(kind.String(), func(t *testing.T) {
			fixture := newQuarantineReaffirmationFixture(t, false, kind)
			before := fixture.store.Lookup(reconciliationSweepLease)
			path := fixture.store.db.Path()
			require.NoError(t, fixture.store.Close())
			store, err := newStoreForTest(path)
			require.NoError(t, err)
			defer func() { require.NoError(t, store.Close()) }()
			require.Equal(t, StateUnusable, store.Lookup(reconciliationSweepLease).State())
			coordinator, err := NewOperationCoordinator(store, operation.NewRegistryWithCountObserver(nil))
			require.NoError(t, err)
			execution := bindExecutionForTest(t, coordinator, executionRuntime("backend-a", "backend-b"))
			reconciliation, err := reconciliationCoordinatorWithReaderForTest(t, execution, &reconciliationSweepReader{})
			require.NoError(t, err)
			sweep, err := reconciliation.BeginSweep()
			require.NoError(t, err)
			defer sweep.End()
			require.False(t, sweep.WasInFlight(reconciliationSweepLease))
			for _, name := range []string{"backend-a", "backend-b"} {
				var rows []backend.ProvisionInfo
				if name == "backend-a" {
					rows = []backend.ProvisionInfo{fixture.row}
				}
				require.NoError(t, sweep.RecordProvision(name, testBackendStorageID(name), rows))
				require.NoError(t, sweep.RecordRetention(name, testBackendStorageID(name), nil))
			}
			require.NoError(t, sweep.SealInventory())
			_, err = sweep.Project()
			require.NoError(t, err)
			after := store.Lookup(reconciliationSweepLease)
			require.Equal(t, StateConfirmed, after.State())
			require.Empty(t, after.Attempt, "with no live Registry transition, ordinary exact inventory can confirm the attempt")
			require.Equal(t, before.attemptOperationID, after.attemptOperationID)
			require.Equal(t, before.attemptOperationKind, after.attemptOperationKind)
			require.Equal(t, before.attemptRestoreSourceLeaseUUID, after.attemptRestoreSourceLeaseUUID)
			require.Equal(t, before.attemptPayloadFingerprint, after.attemptPayloadFingerprint)
			require.Equal(t, before.attemptRequestSnapshot, after.attemptRequestSnapshot)
			require.Equal(t, before.attemptCallbackPair, after.attemptCallbackPair)
			claim := coordinator.tryClaimRecoveryCallback(reconciliationSweepLease, fixture.initiation.ID())
			require.True(t, claim.Claimed(), "%v", claim.Err())
			require.Equal(t, OperationGenerationConfirmed, claim.Claim().Generation())
			require.True(t, coordinator.releaseRecoveryCallback(claim.Claim()))
		})
	}
}
