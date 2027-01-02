package placement

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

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
		"blank tenant":       {"lease": {Revision: 1, Backends: valid.Backends, RestrictTenant: " "}},
		"multiple owners":    {"lease": {Revision: 1, Backends: []string{"backend-a", "backend-b"}, RestrictTenant: "tenant"}},
		"refuted conflict":   {"lease": {Revision: 1, Backends: valid.Backends, Refuted: true, RequireConflict: true}},
		"refuted withdraw":   {"lease": {Revision: 1, Backends: valid.Backends, Refuted: true, WithdrawRestore: true}},
		"multi refuted":      {"lease": {Revision: 1, Backends: []string{"backend-a", "backend-b"}, Refuted: true}},
		"ambiguous withdraw": {"lease": {Revision: 1, Backends: valid.Backends, WithdrawRestore: true, RequireConflict: true}},
		"multi withdraw":     {"lease": {Revision: 1, Backends: []string{"backend-a", "backend-b"}, WithdrawRestore: true}},
		"empty":              {},
		"blank":              {" ": valid},
		"unversioned":        {"lease": {Backends: valid.Backends}},
		"absent versioned":   {"lease": {Revision: 1, Absent: true, Backends: valid.Backends}},
		"legacy versioned":   {"lease": {Revision: 1, Legacy: true, Backends: valid.Backends}},
		"absent legacy":      {"lease": {Absent: true, Legacy: true, Backends: valid.Backends}},
		"no reporters":       {"lease": {Revision: 1}},
		"unknown":            {"lease": {Revision: 1, Backends: []string{"missing"}}},
		"repeat":             {"lease": {Revision: 1, Backends: []string{"backend-a", "backend-a"}}},
		"unordered":          {"lease": {Revision: 1, Backends: []string{"backend-b", "backend-a"}}},
		"oversized":          {strings.Repeat("x", maxAuthorityMetadataValueBytes): valid},
	} {
		copy := m
		copy.InventoryDisputes = invalid
		_, err = encodeTopologyMetadata(copy)
		require.Error(t, err, name)
	}
	m.clearPendingInventorySweep()
	_, err = encodeTopologyMetadata(m)
	require.NoError(t, err, "a journaled maintenance dispute can outlive its sweep")
	valid.RestrictTenant = "tenant"
	m.InventoryDisputes["lease"] = valid
	_, err = encodeTopologyMetadata(m)
	require.NoError(t, err, "an unowned hold tenant restriction can outlive its sweep")
	for _, rt := range []inventoryDispute{
		{Absent: true, Backends: []string{"backend-a"}, RestrictTenant: "tenant", WithdrawRestore: true},
		{Legacy: true, Backends: []string{"backend-a"}},
		{Revision: 1, Backends: []string{"backend-a"}, RestrictTenant: "tenant", Refuted: true},
		{Revision: 1, Backends: []string{"backend-a", "backend-b"}, RestrictTenant: "tenant", RequireConflict: true},
	} {
		m.InventoryDisputes["lease"] = rt
		data, err = encodeTopologyMetadata(m)
		require.NoError(t, err)
		actual, err = decodeTopologyMetadata(data)
		require.NoError(t, err)
		require.Equal(t, m.InventoryDisputes, actual.InventoryDisputes)
	}
}

func TestAttemptAbsenceWaitMetadata(t *testing.T) {
	s := newTestStore(t)
	requireAdmissionBaseline(t, s, "backend-a", "backend-b")
	op := requireOperationID(t, "10")
	m := s.topologyMetadataLocked()
	valid := attemptAbsenceWait{Backend: "backend-a", OperationID: op}
	m.AttemptAbsenceWaits = map[string]attemptAbsenceWait{"lease": valid}
	data, err := encodeTopologyMetadata(m)
	require.NoError(t, err)
	actual, err := decodeTopologyMetadata(data)
	require.NoError(t, err)
	require.Equal(t, m.AttemptAbsenceWaits, actual.AttemptAbsenceWaits)
	for _, raw := range []string{
		`null`, `{"a":null}`,
		`{"a":{"backend":"backend-a","operation_id":"not-a-uuid"}}`,
		`{"a":{"backend":"backend-a","operation_id":"` + strings.ToUpper(op.String()) + `"}}`,
		`{"a":{"backend":"backend-a","operation_id":"` + op.String() + `"},"a":{"backend":"backend-b","operation_id":"` + op.String() + `"}}`,
		`{"a":{"backend":"backend-a","backend":"backend-b","operation_id":"` + op.String() + `"}}`,
		`{"a":{"Backend":"backend-a","operation_id":"` + op.String() + `"}}`,
		`{"a":{"backend":"backend-a","Operation_ID":"` + op.String() + `"}}`,
		`{"a":{"backend":"backend-a","operation_id":"` + op.String() + `","extra":true}}`,
	} {
		var fields map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(data, &fields))
		fields["attempt_absence_waits"] = json.RawMessage(raw)
		invalid, err := json.Marshal(fields)
		require.NoError(t, err)
		_, err = decodeTopologyMetadata(invalid)
		require.Error(t, err, raw)
	}
	for name, invalid := range map[string]map[string]attemptAbsenceWait{
		"empty":            {},
		"blank lease":      {" ": valid},
		"invalid utf8":     {"\xff": valid},
		"blank backend":    {"lease": {Backend: " ", OperationID: op}},
		"inactive backend": {"lease": {Backend: "missing", OperationID: op}},
		"missing op":       {"lease": {Backend: "backend-a"}},
		"oversized":        {strings.Repeat("x", maxAuthorityMetadataValueBytes): valid},
	} {
		copy := m
		copy.AttemptAbsenceWaits = invalid
		_, err = encodeTopologyMetadata(copy)
		require.Error(t, err, name)
	}
	unconfigured := emptyTopologyMetadata()
	unconfigured.AttemptAbsenceWaits = map[string]attemptAbsenceWait{"lease": valid}
	_, err = encodeTopologyMetadata(unconfigured)
	require.Error(t, err)
	unconfigured.AttemptAbsenceWaits = nil
	unconfigured.InventoryDisputes = map[string]inventoryDispute{"lease": {Absent: true, Backends: []string{"backend-a"}}}
	_, err = encodeTopologyMetadata(unconfigured)
	require.Error(t, err)

	// Ordinary backend drain/removal cannot drop the waiting attempt.
	requireTypedAttempt(t, s, "lease", "backend-a", op)
	s.attemptAbsenceWaits = map[string]attemptAbsenceWait{"lease": valid}
	require.ErrorIs(t, configureBackendTopologyForTest(s, []string{"backend-b"}), ErrBackendTopologyInUse)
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
	result, err := sweep.Project()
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
	require.ErrorIs(t, replay.Err(), errDisputedMaintenanceOwner)
	require.False(t, replay.Settled())
	setProviderControlPlaneForTest(t, authority.coordinator.execution, terminalRecoveryReader())
	replay = authority.reauthorizeMaintenanceCommand(t.Context(), claim)
	require.NoError(t, replay.Err())
	require.True(t, replay.Settled())
	require.Equal(t, MaintenanceOutcomeLeaseEnded, replay.Outcome())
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

func TestInventoryDisputeAcrossTopologyChange(t *testing.T) {
	for _, target := range []string{"normal removal", "retire reporter", "retire reporter with contradiction", "retire owner"} {
		t.Run(target, func(t *testing.T) {
			f := newRetirementFixture(t)
			open := func() *Store {
				t.Helper()
				s, err := OpenStore(f.dbPath, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
				require.NoError(t, err)
				t.Cleanup(func() { _ = s.Close() })
				return s
			}
			s := open()
			const owner, other = "backend-c", "backend-d"
			prior := []string{"backend-a", "backend-b", owner}
			all := []string{"backend-a", "backend-b", owner, other}
			requireAdmissionBaseline(t, s, all...)
			if target == "retire reporter with contradiction" {
				// Contradict the incumbent (legacy generation against typed seed) while peer competes.
				projectInventoryForTest(t, s, InventoryProjection{
					complete:   true,
					Conflicts:  map[string][]string{f.owned: {owner, other}},
					lifecycles: map[string]LifecycleObservation{f.owned: {Kind: LifecycleObservationLegacy}},
				})
			} else {
				projectInventoryForTest(t, s, InventoryProjection{complete: true, Conflicts: map[string][]string{f.owned: {owner, other}}})
			}
			requireAdmissionBaseline(t, s, all...)
			require.NoError(t, s.Close())
			s = open()
			require.True(t, s.CurrentAdmissionBaseline().Valid())
			require.ErrorIs(t, s.leaseSideEffectError(f.owned), ErrUnprojectedInventoryPositive)
			require.NoError(t, s.leaseSideEffectError(f.unrelated))
			if target == "normal removal" {
				require.ErrorIs(t, configureBackendTopologyForTest(s, prior), ErrBackendTopologyInUse)
				return
			}
			require.NoError(t, s.Close())
			name := other
			if target == "retire owner" {
				name = owner
			}
			repair, err := OpenAttemptRepair(f.dbPath, freshTestProviderUUID)
			require.NoError(t, err)
			t.Cleanup(func() { _ = repair.Close() })
			plan, err := repair.PlanBackendRetirement(name, testBackendStorageID(name))
			require.NoError(t, err)
			if name == owner {
				require.Contains(t, plan.Facts().LostWithSurvivorCopies, f.owned)
			}
			publishRetirementBackup(t, repair)
			_, err = repair.RetireBackend(plan, LostBackendAttestationText)
			require.NoError(t, err)
			require.NoError(t, repair.Sync())
			require.NoError(t, repair.Close())
			s = open()
			switch target {
			case "retire owner":
				_, lost := s.Lookup(f.owned).LostBackend()
				require.True(t, lost)
				require.NotContains(t, s.inventoryDisputes, f.owned)
			case "retire reporter":
				// Peer-only competition resolved by retiring the competing peer must not
				// turn into a single-backend self-contradiction on the healthy owner.
				require.NotContains(t, s.inventoryDisputes, f.owned)
				requireAdmissionBaseline(t, s, prior...)
				require.NoError(t, s.leaseSideEffectError(f.owned))
				require.True(t, s.CurrentLifecycle(f.owned).Authorized())
				require.NoError(t, s.leaseSideEffectError(f.unrelated))
			case "retire reporter with contradiction":
				requireAdmissionBaseline(t, s, prior...)
				require.Equal(t, []string{owner}, s.inventoryDisputes[f.owned].Backends)
				require.True(t, s.inventoryDisputes[f.owned].RequireConflict)
				require.ErrorIs(t, s.leaseSideEffectError(f.owned), ErrUnprojectedInventoryPositive)
				require.NoError(t, s.leaseSideEffectError(f.unrelated))
			}
		})
	}
}

func TestInventoryDecisionRejectsUnknownInputs(t *testing.T) {
	for _, input := range []inventoryInput{
		{},
		{protection: 255},
		{protection: inventoryWritable, report: inventoryReport{kind: 255}},
	} {
		var batch inventoryBatch
		require.ErrorIs(t, batch.stage(input), ErrInvalidInventoryEvidence)
		require.Equal(t, inventoryBatch{}, batch)
	}
}

func TestMaintenanceFencedMalformedHeadCannotRetireOwner(t *testing.T) {
	s := newTestStore(t)
	owner := prepareMaintenanceLease(t, s)
	require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
		pending, _, err := maintenanceCommandBuckets(tx)
		if err != nil {
			return err
		}
		_, err = pending.CreateBucket([]byte(maintenanceLease))
		return err
	}))
	retired, err := s.retireLifecycle(maintenanceLease, owner.lifecycleID)
	require.ErrorIs(t, err, ErrMaintenanceJournalCorrupt)
	require.False(t, retired.Retired())
	require.Equal(t, owner.revision, s.Lookup(maintenanceLease).RecordRevision())
	require.True(t, s.CurrentLifecycle(maintenanceLease).Authorized())
}
