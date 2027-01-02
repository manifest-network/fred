package placement

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

func TestCopiedRestoreDispatchCannotAbortInFlightCall(t *testing.T) {
	c, initiation, source := pendingRestoreAdmission(t)
	dispatch, _, err := c.admitRestoreDispatch(initiation, c.store.CurrentAdmissionBaseline(),
		source, "target", testBackendRequestSnapshot(t), testCallbackPair(initiation.ID()))
	require.NoError(t, err)
	before := c.store.Lookup("target")
	copied := dispatch
	var authority *RestoreCoordinator
	var calls int
	client := &executionTestBackend{name: "backend-a", restore: func(ctx context.Context, _ backend.RestoreRequest) error {
		calls++
		if calls == 1 {
			// Keep the first physical call on the stack until the copy's
			// failed send has gone through abortInvalidRestore.
			duplicate := authority.execute(ctx, copied)
			require.Error(t, duplicate.Err())
			require.Equal(t, DispatchInvalid, duplicate.Disposition())
			current, ok := c.Lookup("target")
			require.True(t, ok)
			require.Equal(t, initiation.ID(), current.ID())
			require.Equal(t, operation.PhaseCalling, current.Phase())
			require.Equal(t, before, c.store.Lookup("target"))
			require.Equal(t, dispatch.restore, c.store.restoreClaims["source"])
		}
		return nil
	}}
	execution := bindExecutionForTest(t, c, newExecutionTestRuntime(client, &executionTestBackend{name: "backend-b"}))
	provision, err := execution.ProvisionCoordinatorWithPayloads(nil, nil)
	require.NoError(t, err)
	authority, err = provision.RestoreCoordinator(nil)
	require.NoError(t, err)
	result := authority.execute(t.Context(), dispatch)
	require.NoError(t, result.Err())
	require.True(t, result.Applied())
	require.Equal(t, 1, calls)
	require.Equal(t, StateConfirmed, c.store.Lookup("target").State())
	require.NotContains(t, c.store.restoreClaims, "source")
}
