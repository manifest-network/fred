package shared

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

// These tests pin what a maintenance target's terminal transition writes to
// the release history: the only production path that changes a release's
// status after it was appended.

func appendedMaintenanceTargetForTest(
	t *testing.T,
	name string,
) (*ReleaseStore, *CallbackStore, MaintenanceReleaseClaim) {
	t.Helper()
	releases, callbacks, intent, appendClaim := beginMaintenanceFixture(t, name)
	target, err := appendClaim.settlement.AppendMaintenance(appendClaim)
	require.NoError(t, err)
	target, err = callbacks.BindMaintenanceIntentTarget(intent, target)
	require.NoError(t, err)
	return releases, callbacks, target
}

func TestMaintenanceFailurePersistsReasonAndMessage(t *testing.T) {
	releases, _, target := appendedMaintenanceTargetForTest(t, "failed-with-detail")

	failMaintenanceOutcomeForTest(
		t, target.settlement, target, backend.ReasonUpdateFailed, "update failed",
	)

	history, err := releases.List(target.LeaseUUID())
	require.NoError(t, err)
	require.Len(t, history, 2)
	assert.Equal(t, "active", history[0].Status, "a failed target leaves its source active")
	assert.Equal(t, "failed", history[1].Status)
	assert.Equal(t, backend.ReasonUpdateFailed, history[1].Reason)
	assert.Equal(t, "update failed", history[1].Message)
}

// Reason and message are observational. When they no longer fit, the failed
// status is still recorded: losing the terminal state after the substrate
// operation has failed would be worse than projecting ReasonUnknown.
func TestMaintenanceFailureDropsReasonAndMessageUnderCapacityPressure(t *testing.T) {
	releases, _, target := appendedMaintenanceTargetForTest(t, "failed-at-capacity")
	leaseUUID := target.LeaseUUID()
	// Both rows are protected (the active source and the index-latest target),
	// so compaction can free nothing. "failed" is shorter than "deploying", so
	// the bare terminal state fits in the current size; the detail does not.
	limit := len(rawReleaseHistory(t, releases, leaseUUID))

	require.NoError(t, releases.transitionMaintenanceWithinLimit(
		target, "failed", backend.ReasonUpdateFailed, "optional detail that cannot fit", limit,
	))

	history, err := releases.List(leaseUUID)
	require.NoError(t, err)
	require.Len(t, history, 2)
	assert.Equal(t, "active", history[0].Status)
	assert.Equal(t, "failed", history[1].Status)
	assert.Empty(t, history[1].Reason)
	assert.Empty(t, history[1].Message)
	assert.LessOrEqual(t, len(rawReleaseHistory(t, releases, leaseUUID)), limit)
}

// Activating a target supersedes the one prior active row and nothing else: an
// earlier failed generation keeps its status and its curated reason.
func TestMaintenanceActivationSupersedesOnlyThePriorActive(t *testing.T) {
	releases, callbacks, first := appendedMaintenanceTargetForTest(t, "activate-after-failure")
	settlement := first.settlement
	leaseUUID := first.LeaseUUID()
	failed := failMaintenanceOutcomeForTest(
		t, settlement, first, backend.ReasonUpdateFailed, "first generation failed",
	)
	completion, err := resolveMaintenanceFailureForTest(settlement, failed, "first generation failed")
	require.NoError(t, err)
	// A pending completion blocks the next admission until delivery consumes it.
	require.NoError(t, callbacks.removeEntry(completion))

	active, source, err := releases.claimLatestActive(leaseUUID)
	require.NoError(t, err)
	template := cloneRelease(active)
	template.Version = 0
	template.MaintenanceID = MaintenanceID{}
	template.Status = "deploying"
	template.CreatedAt = time.Now().Add(time.Second)
	admission, err := callbacks.BeginMaintenanceIntent(newMaintenanceIntentSpec(
		t, callbacks, newTestMaintenanceID(t), MaintenanceIntentUpdate, source, template,
		"docker-a", callbackStorageID(t, "550e8400-e29b-41d4-a716-446655440000"),
	))
	require.NoError(t, err)
	appendClaim, err := callbacks.StartMaintenanceAppend(createdMaintenanceDispatch(t, admission))
	require.NoError(t, err)
	second, err := appendClaim.settlement.AppendMaintenance(appendClaim)
	require.NoError(t, err)
	second, err = callbacks.BindMaintenanceIntentTarget(appendClaim.Intent(), second)
	require.NoError(t, err)

	activateMaintenanceOutcomeForTest(t, second.settlement, second)

	history, err := releases.List(leaseUUID)
	require.NoError(t, err)
	require.Len(t, history, 3)
	assert.Equal(t, []string{"superseded", "failed", "active"},
		[]string{history[0].Status, history[1].Status, history[2].Status})
	assert.Equal(t, backend.ReasonUpdateFailed, history[1].Reason)
	assert.Equal(t, "first generation failed", history[1].Message)
	assert.Equal(t, second.MaintenanceID(), history[2].MaintenanceID)
	assert.Empty(t, history[2].Reason)
	assert.Empty(t, history[2].Message)
	assert.Empty(t, history[2].Error)
}
