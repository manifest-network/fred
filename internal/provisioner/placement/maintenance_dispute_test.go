package placement

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

func TestMaintenanceLostHTTPDisputed(t *testing.T) {
	for _, lineage := range []string{"typed", "legacy"} {
		for _, order := range []string{"completion_first", "recovery_first", "reopen_recovery_first", "recovery_reopen_first"} {
			for _, completion := range []backend.CallbackStatus{backend.CallbackStatusSuccess, backend.CallbackStatusFailed} {
				t.Run(lineage+"/"+order+"/"+string(completion), func(t *testing.T) {
					path := filepath.Join(t.TempDir(), "placements.db")
					if lineage == "legacy" {
						writeRawRecords(t, path, map[string][]byte{maintenanceLease: []byte("backend-a")})
					}
					s, err := newStore(path, lineage == "legacy", WithCallbackRouteFactory(testCallbackRoutes(t)))
					require.NoError(t, err)
					defer func() {
						if s != nil {
							_ = s.Close()
						}
					}()
					var generation backend.LifecycleGenerationObservation
					if lineage == "typed" {
						prepareMaintenanceLease(t, s)
						generation = backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: s.CurrentLifecycle(maintenanceLease).ID().String()}
					} else {
						require.NoError(t, configureBackendTopologyForTest(s, []string{"backend-a"}))
						generation = backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
					}
					var delivered int
					var invoked backend.UpdateRequest
					client := &executionTestBackend{name: "backend-a", update: func(_ context.Context, request backend.UpdateRequest) error {
						delivered++
						invoked = request
						return errors.New("backend applied update, HTTP reply was lost")
					}}
					payloads := &maintenanceProgressPayloads{bytes: []byte("old")}
					var coordinator *MaintenanceCoordinator
					var application *MaintenanceApplication
					bind := func() {
						t.Helper()
						base, err := s.BindOperationCoordinator(nil)
						require.NoError(t, err)
						execution := bindExecutionForTest(t, base, newExecutionTestRuntime(client))
						setProviderControlPlaneForTest(t, execution, maintenanceActiveLeaseReader())
						coordinator, err = execution.MaintenanceCoordinator(payloads)
						require.NoError(t, err)
						application, err = coordinator.Application(nil, 0)
						require.NoError(t, err)
					}
					bind()
					reopen := func() {
						t.Helper()
						require.NoError(t, s.Close())
						s, err = OpenStore(path, freshTestProviderUUID, WithCallbackRouteFactory(testCallbackRoutes(t)))
						require.NoError(t, err)
						bind()
					}
					observe := func(tenant string) {
						t.Helper()
						rec, err := coordinator.coordinator.execution.ReconciliationCoordinator(nil, nil)
						require.NoError(t, err)
						sweep, err := rec.BeginSweep()
						require.NoError(t, err)
						defer sweep.End()
						id := testBackendStorageID("backend-a")
						require.NoError(t, sweep.RecordProvision("backend-a", id, []backend.ProvisionInfo{{
							LeaseUUID: maintenanceLease, BackendName: "backend-a", ProviderUUID: freshTestProviderUUID,
							Tenant: tenant, LifecycleGeneration: &generation,
						}}))
						require.NoError(t, sweep.RecordRetention("backend-a", id, nil))
						require.NoError(t, sweep.SealInventory())
						_, err = sweep.Project()
						require.NoError(t, err)
					}
					if lineage == "legacy" {
						observe("tenant-test")
					}
					id := mustMaintenanceID(t, maintenanceIDA)
					request, err := NewMaintenanceApplicationRequest(id, maintenanceLease, "tenant-test", MaintenanceCommandUpdate, []byte("new"))
					require.NoError(t, err)
					result := application.Execute(t.Context(), request)
					require.Equal(t, 1, delivered, "expected exact update invocation, err=%v", result.Err())
					require.False(t, invoked.AdmittedAt.IsZero())
					outcome := func() MaintenanceCommandOutcome {
						t.Helper()
						r, found, err := s.LookupMaintenanceCommand(maintenanceLease, id)
						require.NoError(t, err)
						require.True(t, found)
						return r.Outcome()
					}
					require.Equal(t, MaintenanceOutcomePending, outcome())
					observe("different")
					checkFence := func() {
						t.Helper()
						require.True(t, s.CurrentAdmissionBaseline().Valid())
						require.NoError(t, s.leaseSideEffectError("other"))
						require.ErrorIs(t, s.leaseSideEffectError(maintenanceLease), ErrUnprojectedInventoryPositive)
					}
					checkFence()
					rec, err := coordinator.coordinator.execution.ReconciliationCoordinator(nil, nil)
					require.NoError(t, err)
					empty, err := rec.BeginSweep()
					require.NoError(t, err)
					idA := testBackendStorageID("backend-a")
					require.NoError(t, empty.RecordProvision("backend-a", idA, nil))
					require.NoError(t, empty.RecordRetention("backend-a", idA, nil))
					require.NoError(t, empty.SealInventory())
					empty.End()
					checkFence()
					requireAdmissionBaseline(t, s, "backend-a")
					checkFence()
					require.Equal(t, LifecycleVerdictUnusable, s.CurrentLifecycle(maintenanceLease).Verdict())
					if order == "reopen_recovery_first" {
						reopen()
					}
					if order != "completion_first" {
						require.ErrorIs(t, application.RecoverPending(t.Context()), errDisputedMaintenanceOwner)
					}
					if order == "recovery_reopen_first" {
						reopen()
					}
					checkFence()
					prior := outcome()
					require.NoError(t, applyStampedMaintenanceCompletionForTest(t, coordinator, id, completion, invoked.AdmittedAt.Format(time.RFC3339Nano)))
					require.NoError(t, application.RecoverPending(t.Context()))
					checkFence()
					requireAdmissionBaseline(t, s, "backend-a")
					require.Empty(t, s.inventoryDisputes)
					assert.Equal(t, MaintenanceOutcomePending, prior, "local contradiction cannot prove non-delivery")
					assert.Equal(t, 1, delivered, "a disputed owner must never be redelivered to")
					assert.Equal(t, LifecycleVerdictUnusable, s.CurrentLifecycle(maintenanceLease).Verdict())
					if completion == backend.CallbackStatusSuccess {
						assert.Equal(t, MaintenanceOutcomeAccepted, outcome())
						assert.Equal(t, 1, payloads.writes)
						assert.Equal(t, "new", string(payloads.bytes))
					} else {
						assert.Equal(t, MaintenanceOutcomeExecutionFailed, outcome())
						assert.Zero(t, payloads.writes)
						assert.Equal(t, "old", string(payloads.bytes))
					}
				})
			}
		}
	}
}
