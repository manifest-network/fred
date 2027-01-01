package placement

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

func TestLegacyProvisionErrorCannotClearDurableAttempt(t *testing.T) {
	fixture := newProvisionDispatchFixture(t, "lease-legacy-error-ambiguous")
	client := &executionTestBackend{name: "backend-a", provision: func(
		context.Context,
		backend.ProvisionRequest,
	) error {
		return errors.Join(backend.ErrValidation, context.DeadlineExceeded)
	}}
	execution := bindExecutionForTest(
		t, fixture.coordinator, newExecutionTestRuntime(client),
	)

	result := executeProvision(
		t.Context(), fixture.coordinator, execution.backends, nil, fixture.dispatch, nil,
	)

	assert.Equal(t, DispatchPreserved, result.Disposition())
	assert.True(t, result.CallAmbiguous())
	assert.ErrorIs(t, result.CallErr(), backend.ErrValidation)
	remaining := fixture.store.Lookup("lease-legacy-error-ambiguous")
	assert.Equal(t, StateAttempting, remaining.State())
	assert.Equal(t, fixture.initiation.ID(), remaining.AttemptOperationID())
}

func TestLegacyValidationErrorCannotAuthorizeProvisionEventRejection(t *testing.T) {
	const leaseUUID = "61638ef8-1401-4f14-a355-1ae02afeb35b"
	store := newTestStore(t, WithCallbackRouteFactory(testCallbackRoutes(t)))
	requireAdmissionBaseline(t, store, "backend-a")
	coordinator, err := store.BindOperationCoordinator(nil)
	require.NoError(t, err)
	client := &executionTestBackend{name: "backend-a", provision: func(
		context.Context,
		backend.ProvisionRequest,
	) error {
		return errors.Join(backend.ErrValidation, context.DeadlineExceeded)
	}}
	execution := bindExecutionForTest(
		t, coordinator, newExecutionTestRuntime(client),
	)
	authority, err := execution.ProvisionCoordinatorWithPayloads(nil, nil)
	require.NoError(t, err)
	request, err := NewProvisionEventRequest(leaseUUID, "tenant-test")
	require.NoError(t, err)

	result := authority.ExecuteCurrentLease(t.Context(), request)

	assert.Equal(t, ProvisionEventUncertain, result.Disposition())
	assert.ErrorIs(t, result.Err(), backend.ErrValidation)
	assert.Equal(t, StateAttempting, store.Lookup(leaseUUID).State())
}

func TestProvisionValidationCannotRejectAfterCompetingInventory(t *testing.T) {
	const lease = "61638ef8-1401-4f14-a355-1ae02afeb35b"
	store := newTestStore(t, WithCallbackRouteFactory(testCallbackRoutes(t)))
	requireAdmissionBaseline(t, store, "backend-a", "backend-b")
	requireConfirmedPlacement(t, store, lease, "backend-a")
	coordinator, err := store.BindOperationCoordinator(nil)
	require.NoError(t, err)
	client := causalOutcomeHTTPClient(t, http.StatusBadRequest, `{"error":"invalid request"}`)
	execution := bindExecutionForTest(t, coordinator, newExecutionTestRuntime(
		client, &executionTestBackend{name: "backend-b"},
	))
	rejected := 0
	setProviderControlPlaneForTest(t, execution, timeoutRejecterFunc(func(
		_ context.Context, leases []string, _ string,
	) (uint64, []string, error) {
		rejected++
		return 1, leases, nil
	}))
	authority, err := execution.ProvisionCoordinatorWithPayloads(func(uuid, name string) {
		require.Equal(t, lease, uuid)
		require.Equal(t, "backend-a", name)
		projectInventoryForTest(t, store, InventoryProjection{Placements: map[string]string{lease: "backend-b"}})
	}, nil)
	require.NoError(t, err)
	request, err := NewProvisionEventRequest(lease, "tenant-test")
	require.NoError(t, err)
	result := authority.ExecuteCurrentLease(t.Context(), request)
	t.Logf("result=%v error=%v rejects=%d state=%v attempt=%q", result.Disposition(), result.Err(), rejected, store.Lookup(lease).State(), store.Lookup(lease).Attempt)
	require.Equal(t, StateUnusable, store.Lookup(lease).State())
	require.Equal(t, "backend-a", store.Lookup(lease).Attempt)
	require.True(t, coordinator.RuntimeController().Contains(lease))
	require.NoError(t, store.leaseSideEffectError(lease))
	require.Zero(t, rejected)
	require.Equal(t, ProvisionEventUncertain, result.Disposition())
	require.Error(t, result.Err())
}

func TestDispatchResultProvisionRefusalRequiresAppliedRollback(t *testing.T) {
	preserved := DispatchResult{
		disposition:      DispatchPreserved,
		callOutcome:      dispatchCallRefused,
		provisionRefusal: backend.ProvisionRefusalValidation,
		err:              ErrUnusablePlacement,
	}
	assert.Equal(t, backend.ProvisionRefusalNone, preserved.ProvisionRefusal())
	assert.Equal(t, backend.ProvisionRefusalValidation, preserved.CallProvisionRefusal())

	preservedCap := DispatchResult{
		disposition:      DispatchPreserved,
		callOutcome:      dispatchCallRefused,
		provisionRefusal: backend.ProvisionRefusalCapacity,
		err:              ErrUnusablePlacement,
	}
	assert.Equal(t, backend.ProvisionRefusalNone, preservedCap.ProvisionRefusal())
	assert.Equal(t, backend.ProvisionRefusalCapacity, preservedCap.CallProvisionRefusal())

	applied := DispatchResult{
		disposition:      DispatchApplied,
		callOutcome:      dispatchCallRefused,
		provisionRefusal: backend.ProvisionRefusalValidation,
	}
	assert.Equal(t, backend.ProvisionRefusalValidation, applied.ProvisionRefusal())
	assert.Equal(t, backend.ProvisionRefusalValidation, applied.CallProvisionRefusal())
}

func TestFreshNoDispatchClearsAttemptWithoutBecomingARefusal(t *testing.T) {
	fixture := newProvisionDispatchFixture(t, "lease-known-unsent")
	policy, err := backend.NewConnectionPolicy(backend.ConnectionConfig{
		Name: "backend-a", BaseURL: "https://backend.invalid",
		Secret: causalOutcomeTestSecret,
	})
	require.NoError(t, err)
	client, err := backend.NewIdentityBoundHTTPClient(policy, backend.HTTPClientOptions{}, causalOutcomeTestIdentity{})
	require.NoError(t, err)
	execution := bindExecutionForTest(
		t, fixture.coordinator, newExecutionTestRuntime(client),
	)

	result := executeProvision(
		t.Context(), fixture.coordinator, execution.backends, nil, fixture.dispatch, nil,
	)

	assert.True(t, result.Applied(), result.Err())
	assert.True(t, result.CallNotDispatched())
	assert.False(t, result.CallDefinitivelyRefused())
	assert.Equal(t, backend.ProvisionRefusalNone, result.ProvisionRefusal())
	assert.ErrorIs(t, result.CallErr(), backend.ErrBackendStorageIdentityUnbound)
	assert.Equal(t, StateAbsent, fixture.store.Lookup("lease-known-unsent").State())
}

func recoverProvisionAttemptForTest(
	t *testing.T,
	leaseUUID string,
	client backend.Backend,
) (*Store, AttemptRecoveryResult) {
	t.Helper()
	fixture := newCoordinatorFixture(t, leaseUUID)
	record := fixture.store.Lookup(leaseUUID)
	callback := fixture.coordinator.operations.TryClaimCallback(
		leaseUUID, fixture.initiation.ID(),
	)
	require.True(t, callback.Claimed())
	require.True(t, fixture.coordinator.operations.FinishCallback(callback.Claim()))
	lease := fixture.coordinator.operations.TryClaimLeaseNow(leaseUUID)
	require.True(t, lease.Acquired())
	t.Cleanup(func() { fixture.coordinator.operations.ReleaseLease(lease.Claim()) })

	runtime := newExecutionTestRuntime(client)
	execution := bindExecutionForTest(t, fixture.coordinator, runtime)
	setProviderControlPlaneForTest(t, execution, liveRecoveryReader())
	_, recovery, err := fixture.coordinator.bindReconciliation(nil,
		inventoryProjectorForTest(t, fixture.store),
	)
	require.NoError(t, err)
	result := recovery.Recover(
		t.Context(), record.RecordRevision(), lease.Claim(), operation.LeaseClaim{},
	)
	return fixture.store, result
}

func TestAttemptRecoveryRequiresTransportMintedRefusal(t *testing.T) {
	t.Run("legacy error tree is preserved", func(t *testing.T) {
		client := &executionTestBackend{name: "backend-a", provision: func(
			context.Context,
			backend.ProvisionRequest,
		) error {
			return errors.Join(backend.ErrValidation, context.DeadlineExceeded)
		}}
		store, result := recoverProvisionAttemptForTest(
			t, "lease-recovery-legacy-error", client,
		)
		assert.True(t, result.Preserved())
		assert.ErrorIs(t, result.CallErr(), backend.ErrValidation)
		assert.Equal(t, StateAttempting,
			store.Lookup("lease-recovery-legacy-error").State())
	})

	t.Run("verified HTTP refusal clears exact attempt", func(t *testing.T) {
		client := causalOutcomeHTTPClient(
			t, http.StatusBadRequest, `{"error":"invalid request"}`,
		)
		store, result := recoverProvisionAttemptForTest(
			t, "lease-recovery-http-refusal", client,
		)
		assert.True(t, result.Refused(), result.Err())
		assert.ErrorIs(t, result.CallErr(), backend.ErrValidation)
		assert.Equal(t, StateAbsent,
			store.Lookup("lease-recovery-http-refusal").State())
	})

	t.Run("known no-dispatch preserves redelivery evidence", func(t *testing.T) {
		policy, err := backend.NewConnectionPolicy(backend.ConnectionConfig{
			Name: "backend-a", BaseURL: "https://backend.invalid",
			Secret: causalOutcomeTestSecret,
		})
		require.NoError(t, err)
		client, err := backend.NewIdentityBoundHTTPClient(policy, backend.HTTPClientOptions{}, causalOutcomeTestIdentity{})
		require.NoError(t, err)
		store, result := recoverProvisionAttemptForTest(
			t, "lease-recovery-not-dispatched", client,
		)
		assert.True(t, result.Preserved())
		assert.ErrorIs(t, result.CallErr(), backend.ErrBackendStorageIdentityUnbound)
		assert.Equal(t, StateAttempting,
			store.Lookup("lease-recovery-not-dispatched").State())
	})
}
