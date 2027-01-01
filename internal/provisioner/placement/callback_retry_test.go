package placement

import (
	"testing"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

func TestFailedCallbackRetryWhileAttemptUnsettled(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, scenario := range []string{"inline duplicate", "disputed recovery"} {
		t.Run(scenario, func(t *testing.T) {
			f := newProvisionDispatchFixture(t, lease)
			c := f.coordinator
			call := requireProvisionCall(t, c, f.dispatch)
			control := &callbackMutationControlPlane{
				leases: []billingtypes.Lease{callbackLeaseForTest(lease, billingtypes.LEASE_STATE_REJECTED)},
			}
			callbacks, proof := prepareOperationCallbackForTest(t, coordinatorFixture{
				store: f.store, coordinator: c, initiation: f.initiation,
			}, lease, control, backend.CallbackStatusFailed)
			reconciler, err := c.execution.ReconciliationCoordinator(nil, nil)
			require.NoError(t, err)
			project := func(provider string) {
				t.Helper()
				sweep, e := reconciler.BeginSweep()
				require.NoError(t, e)
				defer sweep.End()
				id := testBackendStorageID("backend-a")
				require.NoError(t, sweep.RecordProvision("backend-a", id, []backend.ProvisionInfo{{
					LeaseUUID: lease, BackendName: "backend-a", Tenant: "tenant-test", ProviderUUID: provider,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{
						Kind: backend.LifecycleGenerationTyped, ID: f.initiation.ID().String(),
					},
				}}))
				require.NoError(t, sweep.RecordRetention("backend-a", id, nil))
				require.NoError(t, sweep.SealInventory())
				_, e = sweep.Project()
				require.NoError(t, e)
			}
			if scenario == "disputed recovery" {
				result := c.completeProvision(call, backend.ConservativeProvisionCallOutcome(backend.ErrMalformedErrorBody))
				require.Equal(t, DispatchPreserved, result.Disposition())
				require.True(t, c.operations.ReleaseLease(f.leaseClaim))
				live := c.tryClaimRecoveryCallback(lease, f.initiation.ID())
				require.True(t, live.Claimed(), "%v", live.Err())
				project("foreign-provider")
				require.True(t, c.releaseRecoveryCallback(live.Claim()))
				require.Contains(t, f.store.inventoryDisputes, lease)
			} else {
				// Keep the synchronous call on the stack across both deliveries.
				project(freshTestProviderUUID)
				first, e := callbacks.Apply(t.Context(), proof)
				require.ErrorIs(t, e, ErrUnprojectedInventoryPositive)
				require.False(t, first.DeletePayload())
				metadata, ok := c.Lookup(lease)
				require.True(t, ok)
				require.Equal(t, operation.PhaseCalling, metadata.Phase())
				require.Equal(t, operation.SettlementTerminal, metadata.Settlement())
			}
			reads := control.reads
			retry, err := callbacks.Apply(t.Context(), proof)
			require.Error(t, err, "a successful response would remove the failed callback from the outbox")
			require.False(t, retry.DeletePayload())
			require.Equal(t, reads, control.reads)
			require.Equal(t, f.initiation.ID(), f.store.Lookup(lease).AttemptMetadata().OperationID())
			if scenario == "inline duplicate" {
				result := c.completeProvision(call, refusedProvisionOutcomeForTest(t))
				require.True(t, result.Superseded(), "%v", result.Err())
				require.True(t, c.operations.ReleaseLease(f.leaseClaim))
				project(freshTestProviderUUID)
				final, e := callbacks.Apply(t.Context(), proof)
				require.NoError(t, e)
				require.True(t, final.DeletePayload())
				require.Equal(t, reads+1, control.reads)
				require.Equal(t, StateConfirmed, f.store.Lookup(lease).State())
			}
		})
	}
}
