package placement

import (
	"context"
	"errors"
	"net/http"
	"testing"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
)

// Runtime resolution can block. Run the interleaving after the target is
// durable, before the coordinator has granted the first physical call.
type restoreLookupRuntime struct {
	*executionTestRuntime
	lookup func()
}

func (r *restoreLookupRuntime) GetBackendByName(name string) backend.Backend {
	if r.lookup != nil {
		r.lookup()
	}
	return r.executionTestRuntime.GetBackendByName(name)
}

// A physical owner is insufficient. Only the exact promoted operation can
// supersede a refusal, both before and after a physical call; transient holds
// or retirement cannot turn promotion into a refusal, and a still-live attempt
// or disputed/quarantined target must stay preserved rather than aborted.
func TestRestoreRefusalUsesSettledTarget(t *testing.T) {
	const source, target = "restore-source", "restore-target"
	for _, phase := range []string{"abort", "refusal"} {
		for _, state := range []string{
			"exact", "retired", "transient hold", "hold and peer", "disputed", "quarantined", "only physical", "rediscovered", "replaced",
		} {
			t.Run(phase+"/"+state, func(t *testing.T) {
				f := newRestoreDispatchFixture(t, source, target)
				c, s := f.coordinator, f.store
				var call restoreCall
				if phase == "refusal" {
					call = requireRestoreCall(t, c, f.bound)
				}
				id := lifecycleIDFromOperation(t, f.initiation.ID())
				if state == "only physical" {
					projectInventoryForTest(t, s, InventoryProjection{
						Placements: map[string]string{target: "backend-a"},
						lifecycles: map[string]LifecycleObservation{target: {Kind: LifecycleObservationUnknown}},
					})
					require.NotEmpty(t, s.Lookup(target).Attempt)
				} else {
					ok, err := confirmAttemptForTest(s, f.dispatch.restore.target)
					require.NoError(t, err)
					require.True(t, ok)
					switch state {
					case "retired":
						result, err := s.retireLifecycle(target, id)
						require.NoError(t, err)
						require.True(t, result.RetiredNow())
					case "transient hold", "hold and peer":
						if state == "hold and peer" {
							requireAdmissionBaseline(t, s, "backend-a", "backend-b")
						}
						projectInventoryForTest(t, s, InventoryProjection{
							UntrustedPositives: map[string][]string{target: {"backend-a"}},
						})
						require.True(t, s.Lookup(target).CanResolveUntrustedPositive("backend-a"))
						if state == "hold and peer" {
							projectInventoryForTest(t, s, InventoryProjection{
								Placements: map[string]string{target: "backend-b"},
							})
							require.Len(t, s.Lookup(target).ConflictBackends, 2)
							require.True(t, s.Lookup(target).untrustedPositive)
							require.False(t, s.Lookup(target).CanResolveUntrustedPositive("backend-a"))
						}
					case "disputed":
						s.mu.Lock()
						if s.inventoryDisputes == nil {
							s.inventoryDisputes = make(map[string]inventoryDispute)
						}
						s.inventoryDisputes[target] = inventoryDispute{
							Revision: s.cache[target].revision,
							Backends: []string{"backend-a"},
						}
						s.mu.Unlock()
					case "quarantined":
						s.mu.Lock()
						cap := s.lifecycleCache[target]
						cap.quarantined = true
						s.lifecycleCache[target] = cap
						s.mu.Unlock()
					case "replaced":
						// The real lease pair excludes a replacement. Exercise the
						// Store boundary independently of that Registry protection.
						requireTypedAttempt(t, s, target, "backend-a", requireOperationID(t, "9777"))
					case "rediscovered":
						requireDeleteRecord(t, s, target)
						projectInventoryForTest(t, s, InventoryProjection{
							Placements: map[string]string{target: "backend-a"},
							lifecycles: map[string]LifecycleObservation{target: {Kind: LifecycleObservationTyped, ID: id}},
						})
						require.True(t, s.CurrentLifecycle(target).Authorized())
						require.False(t, s.Lookup(target).attemptOperationID.Valid())
					}
				}
				before := s.Lookup(target)
				var result DispatchResult
				if phase == "refusal" {
					result = c.completeRestore(call, refusedRestoreOutcomeForTest(t))
				} else {
					result = c.abortRestoreDispatch(f.dispatch)
				}
				switch state {
				case "exact", "retired", "transient hold":
					require.NoError(t, result.Err())
					require.True(t, result.Superseded())
					require.False(t, result.Applied())
					_, stillActive := c.operations.Lookup(target)
					require.False(t, stillActive, "superseded restore must retire Registry initiation rather than leave stale PhaseActive")
				case "hold and peer", "disputed", "quarantined", "only physical", "rediscovered", "replaced":
					require.ErrorIs(t, result.Err(), ErrOperationSettlementGenerationUnavailable)
					require.Equal(t, DispatchPreserved, result.Disposition())
					_, stillActive := c.operations.Lookup(target)
					require.Equal(t, phase == "refusal", stillActive, "only a dispatched restore stays active for callbacks")
				}
				require.Equal(t, before, s.Lookup(target))
				require.NotContains(t, s.restoreClaims, source)
			})
		}
	}
}

func TestRestoreFirstSendAdmission(t *testing.T) {
	const source = reconciliationSweepLease
	const target = "81638ef8-1401-4f14-a355-1ae02afeb35b"
	for _, when := range []string{
		"cancel source", "cancel target", "cancel prepared", "cancel and rollback fails",
		"source dispute", "target dispute", "unprojected source", "unprojected target", "retirement", "retention proof expired",
		"unrelated sweep", "unrelated attempt", "accepted after admission", "lost response after admission",
		"unsent", "unsent rollback blocked", "callback finished", "callback claimed", "callback failed", "callback claimed failed",
	} {
		t.Run(when, func(t *testing.T) {
			s := newTestStore(t, WithCallbackRouteFactory(testCallbackRoutes(t)))
			requireAdmissionBaseline(t, s, "backend-a")
			id := requireOperationID(t, "9711")
			token := requireTypedAttempt(t, s, source, "backend-a", id)
			confirmed, err := confirmAttemptForTest(s, token)
			require.NoError(t, err)
			require.True(t, confirmed)
			if when == "retention proof expired" {
				projectRetentionOnlyInventoryForTest(t, s, source, "backend-a")
			}
			c, err := s.BindOperationCoordinator(nil)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var reads, starts, calls int
			rt := &restoreLookupRuntime{executionTestRuntime: newExecutionTestRuntime(&executionTestBackend{
				name: "backend-a",
				restore: func(context.Context, backend.RestoreRequest) error {
					calls++
					if when == "lost response after admission" {
						return context.Canceled
					}
					return nil
				},
			})}
			switch when {
			case "unsent", "unsent rollback blocked":
				policy, err := backend.NewConnectionPolicy(backend.ConnectionConfig{
					Name: "backend-a", BaseURL: "https://backend.invalid", Secret: causalOutcomeTestSecret,
				})
				require.NoError(t, err)
				rt.backends["backend-a"], err = backend.NewIdentityBoundHTTPClient(
					policy, backend.HTTPClientOptions{}, causalOutcomeTestIdentity{},
				)
				require.NoError(t, err)
			case "callback finished", "callback claimed", "callback failed", "callback claimed failed":
				// An exact callback can finish before a coded refusal arrives
				// or still own its claim when the initiator returns.
				rt.backends["backend-a"] = causalOutcomeHTTPClient(t, http.StatusBadRequest, `{"error":"invalid request"}`)
			}
			e := bindExecutionForTest(t, c, rt)
			reader := executionLeaseReaderFunc(func(_ context.Context, lease string) (*billingtypes.Lease, error) {
				reads++
				state := billingtypes.LEASE_STATE_PENDING
				if lease == source {
					state = billingtypes.LEASE_STATE_CLOSED
				}
				if (when == "cancel source" && lease == source) || (when == "cancel target" && lease == target) {
					cancel() // The reader still returns a positive answer.
				}
				return &billingtypes.Lease{Uuid: lease, Tenant: "tenant-test", ProviderUuid: freshTestProviderUUID,
					State: state, Items: []billingtypes.LeaseItem{{SkuUuid: "sku-test", Quantity: 1}}}, nil
			})
			reconciliation, err := reconciliationCoordinatorWithReaderForTest(t, e, reader)
			require.NoError(t, err)
			dispute := func(lease string) {
				row := backend.ProvisionInfo{LeaseUUID: lease, BackendName: "backend-a", Tenant: "other", ProviderUUID: freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: s.Lookup(lease).attemptOperationID.String()}}
				sweep, err := reconciliation.BeginSweep()
				require.NoError(t, err)
				t.Cleanup(sweep.End)
				require.True(t, sweep.WasInFlight(lease))
				storage := testBackendStorageID("backend-a")
				require.NoError(t, sweep.RecordProvision("backend-a", storage, []backend.ProvisionInfo{row}))
				require.NoError(t, sweep.RecordRetention("backend-a", storage, nil))
				require.NoError(t, sweep.SealInventory())
				if when == "unprojected source" || when == "unprojected target" {
					return
				}
				defer sweep.End()
				_, err = sweep.Project()
				require.NoError(t, err)
				require.Contains(t, s.inventoryDisputes, lease)
			}
			rt.lookup = func() {
				if s.Lookup(target).Attempt == "" {
					return
				}
				rt.lookup = nil
				switch when {
				case "cancel prepared", "cancel and rollback fails":
					cancel()
					if when == "cancel and rollback fails" {
						require.NoError(t, s.db.Close())
					}
				case "source dispute", "unprojected source":
					dispute(source)
				case "target dispute", "unprojected target":
					dispute(target)
				case "retirement":
					retired, err := s.retireLifecycle(source, lifecycleIDFromOperation(t, id))
					require.NoError(t, err)
					require.True(t, retired.RetiredNow())
				case "retention proof expired", "unrelated sweep":
					requireAdmissionBaseline(t, s, "backend-a")
				case "unrelated attempt":
					projectOtherClaimedAttempt(t, reconciliation, s)
				}
			}
			var callback CallbackSettlementClaim
			authority, err := restoreAuthorityForTest(e, func(string, string) {
				starts++
				switch when {
				case "unsent rollback blocked":
					dispute(target)
				case "callback finished", "callback claimed", "callback failed", "callback claimed failed":
					admission := c.tryClaimCallback(target, s.Lookup(target).AttemptOperationID())
					require.True(t, admission.Claimed())
					callback = admission.Claim()
					switch when {
					case "callback finished":
						require.NoError(t, c.finishConfirmedCallback(callback))
					case "callback failed":
						require.NoError(t, c.finishRefusedCallback(callback))
					}
				case "accepted after admission", "lost response after admission":
					dispute(source)
					cancel()
				}
			})
			require.NoError(t, err)
			request, err := NewRestoreApplicationRequest(target, "tenant-test", source)
			require.NoError(t, err)
			result := authority.ExecuteApplication(ctx, request)
			require.Empty(t, s.restoreClaims)
			switch when {
			case "unsent", "unsent rollback blocked":
				require.True(t, result.NotDispatched())
				require.ErrorIs(t, result.CallErr(), backend.ErrBackendStorageIdentityUnbound)
				require.False(t, result.DefinitivelyRefused())
				if when == "unsent" {
					require.NoError(t, result.Err())
					require.Equal(t, StateAbsent, s.Lookup(target).State())
					require.False(t, c.RuntimeController().Contains(target))
				} else {
					require.ErrorIs(t, result.Err(), ErrUnprojectedInventoryPositive)
					require.NotEmpty(t, s.Lookup(target).Attempt)
					require.True(t, c.RuntimeController().Contains(target))
					require.Equal(t, RestoreApplicationServiceUnavailable, result.Disposition())
				}
			case "callback finished":
				require.Equal(t, RestoreApplicationAccepted, result.Disposition(), result.Err())
				require.NoError(t, result.Err())
				require.False(t, result.DefinitivelyRefused())
				require.False(t, c.RuntimeController().Contains(target))
				require.Equal(t, StateConfirmed, s.Lookup(target).State())
			case "callback claimed", "callback claimed failed":
				require.Equal(t, RestoreApplicationServiceUnavailable, result.Disposition(), result.Err())
				require.NoError(t, result.Err())
				require.False(t, result.DefinitivelyRefused())
				require.True(t, c.RuntimeController().Contains(target))
				if when == "callback claimed" {
					require.NoError(t, c.finishConfirmedCallback(callback))
					require.Equal(t, StateConfirmed, s.Lookup(target).State())
				} else {
					require.NoError(t, c.finishRefusedCallback(callback))
					require.Equal(t, StateAbsent, s.Lookup(target).State())
				}
				require.False(t, c.RuntimeController().Contains(target))
			case "callback failed":
				require.Equal(t, RestoreApplicationServiceUnavailable, result.Disposition(), result.Err())
				require.NoError(t, result.Err())
				require.False(t, result.DefinitivelyRefused())
				require.False(t, c.RuntimeController().Contains(target))
				require.Equal(t, StateAbsent, s.Lookup(target).State())
			case "accepted after admission", "unrelated sweep", "unrelated attempt":
				require.Equal(t, RestoreApplicationAccepted, result.Disposition(), result.Err())
				require.Equal(t, 1, calls)
				require.Equal(t, 1, starts)
				require.Equal(t, StateConfirmed, s.Lookup(target).State())
			case "lost response after admission":
				require.ErrorIs(t, result.CallErr(), context.Canceled)
				require.Equal(t, 1, calls)
				require.Equal(t, 1, starts)
				require.Equal(t, source, s.Lookup(target).AttemptMetadata().RestoreSourceLeaseUUID())
			default:
				require.Error(t, result.Err())
				require.Zero(t, calls)
				require.Zero(t, starts)
				require.Zero(t, c.RuntimeController().PendingWorkCount())
				switch when {
				case "cancel source", "cancel target":
					require.ErrorIs(t, result.Err(), context.Canceled)
					require.Zero(t, s.restoreNonce, "no target was ever journaled")
					if when == "cancel source" {
						require.Equal(t, 1, reads)
					}
				case "cancel prepared":
					require.ErrorIs(t, result.Err(), context.Canceled)
				case "cancel and rollback fails":
					require.ErrorIs(t, result.Err(), context.Canceled)
					require.ErrorIs(t, result.Err(), bolt.ErrDatabaseNotOpen)
					require.NotEmpty(t, s.cache[target].Attempt)
					return
				case "target dispute", "unprojected target":
					require.NoError(t, result.CallErr(), "pre-call abort has no transport error")
					require.NotEqual(t, RestoreApplicationBackendRejected, result.Disposition())
					require.NotEmpty(t, s.Lookup(target).Attempt, "never erase disputed evidence")
					return
				}
				require.Equal(t, StateAbsent, s.Lookup(target).State())
			}
		})
	}
}

// A complete inventory can describe a different attempt exactly while
// its confirmation is blocked by a claim. That attempt must survive a
// local refusal without invalidating unrelated dispatches and retries.
func projectOtherClaimedAttempt(t *testing.T, rec *ReconciliationCoordinator, s *Store) {
	t.Helper()
	const other = "81638ef8-1401-4f14-a355-1ae02afeb35c"
	id := requireOperationID(t, "9713")
	requireTypedAttempt(t, s, other, "backend-a", id)
	held, ok, err := s.claimAttempt(other, id)
	require.NoError(t, err)
	require.True(t, ok)
	sweep, err := rec.BeginSweep()
	require.NoError(t, err)
	defer sweep.End()
	for _, name := range s.backendTopology {
		var rows []backend.ProvisionInfo
		if name == "backend-a" {
			rows = []backend.ProvisionInfo{{
				LeaseUUID: other, BackendName: name, Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()},
			}}
		}
		storage := testBackendStorageID(name)
		require.NoError(t, sweep.RecordProvision(name, storage, rows))
		require.NoError(t, sweep.RecordRetention(name, storage, nil))
	}
	require.NoError(t, sweep.SealInventory())
	projected, err := sweep.Project()
	require.NoError(t, err)
	require.True(t, projected.Complete())
	require.True(t, projected.fenced(other))
	sweep.End()
	refused, err := s.refuseClaimedAttempt(held)
	require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
	require.False(t, refused)
	require.Equal(t, StateAttempting, s.Lookup(other).State())
}

func TestRestoreRetryOneSendPerClaim(t *testing.T) {
	s := newRestoreTestStore(t)
	id := requireOperationID(t, "9712")
	initial, err := beginTestRestore(t, s, s.CurrentAdmissionBaseline(), "source", "target", id)
	require.NoError(t, err)
	consumed, err := s.abandonRestore(initial)
	require.NoError(t, err)
	require.True(t, consumed)
	requireDeleteRecord(t, s, "source")
	before := s.Lookup("target")
	c, err := s.BindOperationCoordinator(nil)
	require.NoError(t, err)
	var requests []backend.RestoreRequest
	rt := newExecutionTestRuntime(&executionTestBackend{name: "backend-a", restore: func(_ context.Context, req backend.RestoreRequest) error {
		requests = append(requests, req)
		if len(requests) == 1 {
			return errors.New("response lost")
		}
		return nil
	}}, &executionTestBackend{name: "backend-b"})
	e := bindExecutionForTest(t, c, rt)
	setProviderControlPlaneForTest(t, e, executionLeaseReaderFunc(func(ctx context.Context, lease string) (*billingtypes.Lease, error) {
		if lease == "source" {
			return terminalRecoveryReader()(ctx, lease)
		}
		return liveRecoveryReader()(ctx, lease)
	}))
	_, recovery, err := c.bindReconciliation(nil, inventoryProjectorForTest(t, s))
	require.NoError(t, err)
	source, target := c.operations.TryClaimLeaseNow("source").Claim(), c.operations.TryClaimLeaseNow("target").Claim()
	defer c.operations.ReleaseLease(source)
	defer c.operations.ReleaseLease(target)
	attempt, claimed, err := c.claimExactRecoveryAttempt(before.RecordRevision())
	require.NoError(t, err)
	require.True(t, claimed)
	retry := restoreRetry{attempt: attempt, target: target, source: source}
	copied := retry
	_, first, err := sendRestore(t.Context(), recovery.sender, retry)
	require.NoError(t, err)
	require.Error(t, first.Err())
	_, _, err = sendRestore(t.Context(), recovery.sender, copied)
	require.ErrorIs(t, err, ErrInvalidAttemptToken)
	require.Len(t, requests, 1)
	require.Equal(t, before, s.Lookup("target"))
	require.True(t, s.releaseAttemptClaim(attempt))
	rec, err := e.ReconciliationCoordinator(nil, nil)
	require.NoError(t, err)
	projectOtherClaimedAttempt(t, rec, s)
	result := recovery.Recover(t.Context(), before.RecordRevision(), target, source)
	require.True(t, result.Accepted(), result.Err())
	require.Len(t, requests, 2)
	require.Equal(t, requests[0], requests[1])
	require.Equal(t, before.AttemptMetadata().CallbackPair().OperationURL(), requests[1].CallbackURL)
	require.Equal(t, before.AttemptMetadata().CallbackPair().LifecycleURL(), requests[1].LifecycleCallbackURL)
	require.Empty(t, s.attemptClaims)
}
