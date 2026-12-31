package placement

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

func TestInventoryDisputeMetadata(t *testing.T) {
	s := newTestStore(t)
	requireAdmissionBaseline(t, s, "backend-a", "backend-b")
	fence := s.BeginInventorySession()
	defer s.EndInventorySession(fence)
	m := s.topologyMetadataLocked()
	valid := inventoryDispute{Revision: 7, Backends: []string{"backend-a"}}
	m.InventoryDisputes = map[string]inventoryDispute{"lease": valid}
	data, err := encodeTopologyMetadata(m)
	require.NoError(t, err)
	actual, err := decodeTopologyMetadata(data)
	require.NoError(t, err)
	require.Equal(t, m.InventoryDisputes, actual.InventoryDisputes)
	for _, raw := range []string{
		`null`, `{"a":null}`,
		`{"a":{"revision":1,"backends":["backend-a"]},"a":{"revision":2,"backends":["backend-a"]}}`,
		`{"a":{"revision":1,"revision":2,"backends":["backend-a"]}}`,
		`{"a":{"Revision":1,"backends":["backend-a"]}}`,
		`{"a":{"revision":1,"backends":["backend-a"],"owner":true}}`,
	} {
		var fields map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(data, &fields))
		fields["inventory_disputes"] = json.RawMessage(raw)
		invalid, err := json.Marshal(fields)
		require.NoError(t, err)
		_, err = decodeTopologyMetadata(invalid)
		require.Error(t, err, raw)
	}
	for name, invalid := range map[string]map[string]inventoryDispute{
		"empty":        {},
		"blank":        {" ": valid},
		"unversioned":  {"lease": {Backends: valid.Backends}},
		"no reporters": {"lease": {Revision: 1}},
		"unknown":      {"lease": {Revision: 1, Backends: []string{"missing"}}},
		"repeat":       {"lease": {Revision: 1, Backends: []string{"backend-a", "backend-a"}}},
		"unordered":    {"lease": {Revision: 1, Backends: []string{"backend-b", "backend-a"}}},
		"oversized":    {strings.Repeat("x", maxAuthorityMetadataValueBytes): valid},
	} {
		copy := m
		copy.InventoryDisputes = invalid
		_, err = encodeTopologyMetadata(copy)
		require.Error(t, err, name)
	}
	m.PendingInventorySweepID = 0
	_, err = encodeTopologyMetadata(m)
	require.Error(t, err)
}

func disputeMaintenanceOwner(t *testing.T, authority *MaintenanceCoordinator) {
	t.Helper()
	rec, err := authority.coordinator.execution.ReconciliationCoordinator(nil, nil)
	require.NoError(t, err)
	sweep, err := rec.BeginSweep()
	require.NoError(t, err)
	defer sweep.End()
	id := testBackendStorageID("backend-a")
	require.NoError(t, sweep.RecordProvision("backend-a", id, []backend.ProvisionInfo{{
		LeaseUUID: maintenanceLease, BackendName: "backend-a", ProviderUUID: freshTestProviderUUID, Tenant: "different",
		LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: authority.coordinator.store.CurrentLifecycle(maintenanceLease).ID().String()},
	}}))
	require.NoError(t, sweep.RecordRetention("backend-a", id, nil))
	require.NoError(t, sweep.SealInventory())
	result, err := sweep.Project(ReconciliationProjection{Placements: map[string]string{maintenanceLease: "backend-a"}})
	require.NoError(t, err)
	require.True(t, result.fenced(maintenanceLease))
	require.False(t, authority.coordinator.store.CurrentLifecycle(maintenanceLease).Authorized())
}

func TestMaintenanceFencedCommandCannotReachDisputedOwner(t *testing.T) {
	var calls int
	authority, s := newMaintenanceCoordinatorForTest(t, maintenanceActiveLeaseReader(), &executionTestBackend{name: "backend-a", restart: func(context.Context, backend.RestartRequest) error {
		calls++
		return nil
	}})
	claim, ready := admitMaintenanceForTest(t, authority)
	disputeMaintenanceOwner(t, authority)
	completed := authority.executeMaintenance(t.Context(), ready)
	require.Zero(t, calls)
	require.Error(t, completed.Err())
	replay := authority.reauthorizeMaintenanceCommand(t.Context(), claim)
	require.NoError(t, replay.Err())
	require.True(t, replay.Settled())
	require.Equal(t, MaintenanceOutcomeAuthorityRevoked, replay.Outcome())
	requireAdmissionBaseline(t, s, "backend-a")
	require.False(t, s.CurrentLifecycle(maintenanceLease).Authorized())
	require.Equal(t, StateConfirmed, s.Lookup(maintenanceLease).State())
	require.Empty(t, s.inventoryDisputes)
}

func TestMaintenanceFencedAcceptedUpdateKeepsExactReceipt(t *testing.T) {
	authority, s := newMaintenanceCoordinatorForTest(t, maintenanceActiveLeaseReader(), &executionTestBackend{name: "backend-a"})
	payloads := &maintenanceProgressPayloads{}
	coordinator, err := authority.coordinator.execution.MaintenanceCoordinator(payloads)
	require.NoError(t, err)
	id := mustMaintenanceID(t, maintenanceIDA)
	prepared := coordinator.prepareMaintenanceCommand(t.Context(), id, maintenanceLease, "tenant-test", MaintenanceCommandUpdate, []byte("exact accepted update"))
	require.True(t, prepared.Authorized(), prepared.Err())
	admission, err := coordinator.beginMaintenanceCommand(prepared)
	require.NoError(t, err)
	claim := admission.Claim()
	work, err := s.maintenanceWork(claim)
	require.NoError(t, err)
	_, err = s.acceptMaintenanceUpdate(work.(maintenanceDelivery))
	require.NoError(t, err)
	disputeMaintenanceOwner(t, coordinator)
	require.NoError(t, applyMaintenanceCompletionForTest(t, coordinator, mustMaintenanceID(t, maintenanceIDB), backend.CallbackStatusSuccess))
	require.True(t, coordinator.reauthorizeMaintenanceCommand(t.Context(), claim).waiting.valid())
	require.NoError(t, applyMaintenanceCompletionForTest(t, coordinator, id, backend.CallbackStatusSuccess))
	replay := coordinator.reauthorizeMaintenanceCommand(t.Context(), claim)
	require.False(t, replay.Authorized())
	require.True(t, replay.payload.valid())
	require.True(t, coordinator.completeConfirmedUpdate(replay.payload).Settled())
	require.Equal(t, 1, payloads.writes)
	requireAdmissionBaseline(t, s, "backend-a")
	require.False(t, s.CurrentLifecycle(maintenanceLease).Authorized())
}
