package placement

import (
	"context"
	"sync/atomic"
	"testing"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

// A confirmed placement keeps the operation that produced it. That is what
// lets the provider recognise a repeat of a restore it already completed.
func TestStore_CompletedRestoreNamesTheRestoreThatConfirmedThePlacement(t *testing.T) {
	s := newRestoreTestStore(t)
	operationID := requireOperationID(t, "8601")

	_, completed := s.completedRestore("target", "source")
	require.False(t, completed, "nothing was restored yet")

	claim, err := s.beginRestore(
		s.CurrentAdmissionBaseline(), "source", "target", operationID,
		testBackendRequestSnapshot(t), testCallbackPair(operationID),
	)
	require.NoError(t, err)
	_, completed = s.completedRestore("target", "source")
	require.False(t, completed, "an admitted restore is not a completed one")

	confirmed, err := s.confirmRestore(claim)
	require.NoError(t, err)
	require.True(t, confirmed)

	backendName, completed := s.completedRestore("target", "source")
	require.True(t, completed)
	assert.Equal(t, "backend-a", backendName)

	_, completed = s.completedRestore("target", "another-source")
	assert.False(t, completed, "a restore from another source is another restore")
	_, completed = s.completedRestore("target", "")
	assert.False(t, completed)
	_, completed = s.completedRestore("source", "source")
	assert.False(t, completed, "a placement no restore produced")

	refusedOperation := requireOperationID(t, "8602")
	refusedClaim, err := s.beginRestore(
		s.CurrentAdmissionBaseline(), "source", "refused-target", refusedOperation,
		testBackendRequestSnapshot(t), testCallbackPair(refusedOperation),
	)
	require.NoError(t, err)
	refused, err := s.refuseRestore(refusedClaim)
	require.NoError(t, err)
	require.True(t, refused)
	_, completed = s.completedRestore("refused-target", "source")
	assert.False(t, completed, "a refused restore completed nothing")
}

// A tenant repeats a restore when it got no answer, or an error, for one that
// went through. The repeat must get the answer of the restore it repeats, not
// a refusal that says the restore cannot happen, and must not reach a backend.
func TestRestoreApplicationRepeatedAfterItCompletedIsAnsweredAsAccepted(t *testing.T) {
	const sourceLease = "71638ef8-1401-4f14-a355-1ae02afeb36b"
	const targetLease = "81638ef8-1401-4f14-a355-1ae02afeb36b"
	const otherSource = "91638ef8-1401-4f14-a355-1ae02afeb36b"

	for _, tc := range []struct {
		name        string
		targetState billingtypes.LeaseState
		source      string
		// sourceUnreservable makes the source's reservation fail, as it does
		// once a completed restore has consumed the source. The repeat is then
		// recognised before the target lease is read for admission.
		sourceUnreservable bool
		want               RestoreApplicationDisposition
	}{
		{
			name: "target active and the source cannot be reserved", targetState: billingtypes.LEASE_STATE_ACTIVE,
			source: sourceLease, sourceUnreservable: true, want: RestoreApplicationAlreadyRestored,
		},
		{
			name: "target closed since and the source cannot be reserved", targetState: billingtypes.LEASE_STATE_CLOSED,
			source: sourceLease, sourceUnreservable: true, want: RestoreApplicationSourceBusy,
		},
		{
			// Without the completed restore this is the plain refusal.
			name: "another source that is gone", targetState: billingtypes.LEASE_STATE_ACTIVE,
			source: "a1638ef8-1401-4f14-a355-1ae02afeb36b", want: RestoreApplicationSourceNotFound,
		},
		{
			// The usual repeat: the restore made the lease active.
			name: "target active", targetState: billingtypes.LEASE_STATE_ACTIVE,
			source: sourceLease, want: RestoreApplicationAlreadyRestored,
		},
		{
			// The workload runs before the acknowledgement is on chain.
			name: "target still pending", targetState: billingtypes.LEASE_STATE_PENDING,
			source: sourceLease, want: RestoreApplicationAlreadyRestored,
		},
		{
			name: "target closed since", targetState: billingtypes.LEASE_STATE_CLOSED,
			source: sourceLease, want: RestoreApplicationTargetNotPending,
		},
		{
			// Not a repeat: the target was restored from somewhere else.
			name: "another source", targetState: billingtypes.LEASE_STATE_ACTIVE,
			source: otherSource, want: RestoreApplicationTargetNotPending,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newTestStore(t, WithCallbackRouteFactory(testCallbackRoutes(t)))
			requireAdmissionBaseline(t, store, "backend-a")
			projectInventoryForTest(t, store, InventoryProjection{
				Placements: map[string]string{sourceLease: "backend-a", otherSource: "backend-a"},
			})
			operationID := requireOperationID(t, "8603")
			claim, err := store.beginRestore(
				store.CurrentAdmissionBaseline(), sourceLease, targetLease, operationID,
				testBackendRequestSnapshot(t), testCallbackPair(operationID),
			)
			require.NoError(t, err)
			confirmed, err := store.confirmRestore(claim)
			require.NoError(t, err)
			require.True(t, confirmed)

			if tc.sourceUnreservable {
				held, err := store.reserveRestoreSource(sourceLease)
				require.NoError(t, err)
				defer store.releaseRestoreSource(held)
			}

			base, err := newOperationCoordinator(store, operation.NewRegistryWithCountObserver(nil))
			require.NoError(t, err)
			var calls atomic.Int32
			client := &executionTestBackend{name: "backend-a", restore: func(
				context.Context, backend.RestoreRequest,
			) error {
				calls.Add(1)
				return nil
			}}
			execution := bindExecutionForTest(t, base, newExecutionTestRuntime(client))
			reader := executionLeaseReaderFunc(func(_ context.Context, leaseUUID string) (*billingtypes.Lease, error) {
				state := billingtypes.LEASE_STATE_CLOSED
				if leaseUUID == targetLease {
					state = tc.targetState
				}
				return &billingtypes.Lease{
					Uuid: leaseUUID, Tenant: "tenant-test", ProviderUuid: freshTestProviderUUID,
					State: state,
					Items: []billingtypes.LeaseItem{{SkuUuid: "sku-test", Quantity: 1}},
				}, nil
			})
			setProviderControlPlaneForTest(t, execution, reader)
			authority, err := restoreAuthorityForTest(execution, nil)
			require.NoError(t, err)
			request, err := NewRestoreApplicationRequest(targetLease, "tenant-test", tc.source)
			require.NoError(t, err)

			result := authority.ExecuteApplication(t.Context(), request)

			assert.Equal(t, tc.want, result.Disposition(), result.Err())
			assert.Zero(t, calls.Load(), "a repeat must not reach the backend")
			if tc.want == RestoreApplicationAlreadyRestored {
				assert.Equal(t, "backend-a", result.BackendName())
				assert.NoError(t, result.Err())
			}
		})
	}
}
