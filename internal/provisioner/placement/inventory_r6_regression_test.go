package placement

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

func TestRejectedRetentionHalfContradictionsSurviveSubsequentAnonymousSweep(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440629"
	id1 := lifecycleIDFromOperation(t, requireOperationID(t, "6261"))

	for _, scenario := range []string{"wrong provider", "wrong tenant", "blank provider", "invalid utf8 tenant"} {
		t.Run(scenario, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			attempt := requireTypedAttempt(t, s, lease, "backend-a", requireOperationID(t, "6261"))
			applied, err := confirmAttemptForTest(s, attempt)
			require.NoError(t, err)
			require.True(t, applied)
			require.True(t, s.CurrentLifecycle(lease).Authorized())

			row := backend.RetainedLease{LeaseUUID: lease, Tenant: "tenant-test", ProviderUUID: freshTestProviderUUID}
			switch scenario {
			case "wrong provider":
				row.ProviderUUID = "foreign-provider"
			case "wrong tenant":
				row.Tenant = "other-tenant"
			case "blank provider":
				row.ProviderUUID = "   "
			case "invalid utf8 tenant":
				row.Tenant = "\xff"
			}

			// Simulate /provisions failing while /retentions succeeds via RejectRetentionInventory.
			f.backendA.retentions = []backend.RetainedLease{row}
			f.backendB.provisions, f.backendB.retentions = nil, nil
			sweep, err := f.reconciler.BeginSweep()
			require.NoError(t, err)
			retA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
			require.NoError(t, err)
			require.NoError(t, sweep.RejectRetentionInventory(retA))
			pB, err := sweep.CollectProvisionInventory(t.Context(), "backend-b")
			require.NoError(t, err)
			rB, err := sweep.CollectRetentionInventory(t.Context(), "backend-b")
			require.NoError(t, err)
			_, err = sweep.RecordBackendInventory(pB, rB)
			require.NoError(t, err)
			require.NoError(t, sweep.SealInventory())
			_, err = sweep.Project()
			require.NoError(t, err)
			sweep.End()

			if scenario == "invalid utf8 tenant" {
				// Invalid UTF-8 tenant is ownerRejected -> reversible hold, never preserved.
				got := s.Lookup(lease)
				require.Equal(t, StateUnusable, got.State())
				require.True(t, got.Conflict)
				require.True(t, got.untrustedPositive)
				return
			}

			// Contradictory provider/tenant/blank-provider must withdraw lifecycle authority permanently.
			require.True(t, s.lifecycleCache[lease].quarantined)
			require.False(t, s.CurrentLifecycle(lease).Authorized())

			// A later complete exact sweep cannot revive the withdrawn generation.
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              "tenant-test",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
			}}, nil, nil, nil)
			require.True(t, s.lifecycleCache[lease].quarantined)
			require.False(t, s.CurrentLifecycle(lease).Authorized())
		})
	}
}

func TestRejectedProvisionHalfContradictionsAndHoldPreservation(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440630"
	id1 := lifecycleIDFromOperation(t, requireOperationID(t, "6262"))
	id2 := lifecycleIDFromOperation(t, requireOperationID(t, "6263"))

	t.Run("contradictory generation on rejected provision withdraws authority", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		attempt := requireTypedAttempt(t, s, lease, "backend-a", requireOperationID(t, "6262"))
		applied, err := confirmAttemptForTest(s, attempt)
		require.NoError(t, err)
		require.True(t, applied)

		f.backendA.provisions = []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "tenant-test",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id2.String()},
		}}
		sweep, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		provA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		require.NoError(t, sweep.RejectProvisionInventory(provA))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()

		require.True(t, s.lifecycleCache[lease].quarantined)
		require.False(t, s.CurrentLifecycle(lease).Authorized())

		// Subsequent exact complete sweep cannot revive lifecycle authority.
		f.projectFull(t, []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "tenant-test",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
		}}, nil, nil, nil)
		require.True(t, s.lifecycleCache[lease].quarantined)
	})

	t.Run("matching rejected provision half cannot clear an existing hold", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		attempt := requireTypedAttempt(t, s, lease, "backend-a", requireOperationID(t, "6262"))
		applied, err := confirmAttemptForTest(s, attempt)
		require.NoError(t, err)
		require.True(t, applied)
		projectInventoryForTest(t, s, InventoryProjection{
			UntrustedPositives: map[string][]string{lease: {"backend-a"}},
		})
		require.True(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))

		f.backendA.provisions = []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "tenant-test",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
		}}
		sweep, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		provA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		require.NoError(t, sweep.RejectProvisionInventory(provA))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()

		got := s.Lookup(lease)
		require.Equal(t, StateUnusable, got.State())
		require.True(t, got.Conflict)
		require.True(t, got.untrustedPositive)
	})

	t.Run("failed refresh rejected provision supplies membership only", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		attempt := requireTypedAttempt(t, s, lease, "backend-a", requireOperationID(t, "6262"))
		applied, err := confirmAttemptForTest(s, attempt)
		require.NoError(t, err)
		require.True(t, applied)

		f.backendA.provisions = []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "other-tenant",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id2.String()},
		}}
		sweep, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		provA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		pending := sweep.pendingProvisions[provA.receipt]
		pending.refreshErr = errors.New("stale refresh")
		sweep.pendingProvisions[provA.receipt] = pending
		require.NoError(t, sweep.RejectProvisionInventory(provA))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()

		got := s.Lookup(lease)
		require.Equal(t, StateUnusable, got.State())
		require.True(t, got.untrustedPositive)
		require.False(t, s.lifecycleCache[lease].quarantined)
	})

	t.Run("mismatched storage pin rejected retention supplies membership only", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		attempt := requireTypedAttempt(t, s, lease, "backend-a", requireOperationID(t, "6262"))
		applied, err := confirmAttemptForTest(s, attempt)
		require.NoError(t, err)
		require.True(t, applied)

		f.backendA.storageID = testBackendStorageID("backend-b")
		f.backendA.retentions = []backend.RetainedLease{{
			LeaseUUID: lease, Tenant: "other-tenant", ProviderUUID: "foreign-provider",
		}}
		sweep, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		retA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		require.NoError(t, sweep.RejectRetentionInventory(retA))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()

		got := s.Lookup(lease)
		require.Equal(t, StateUnusable, got.State())
		require.True(t, got.untrustedPositive)
		require.False(t, s.lifecycleCache[lease].quarantined)
	})
}

func TestPendingAttemptRetentionDoesNotStampOrRefuteOlderOwnerTenant(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440631"
	req := testBackendRequestSnapshot(t) // tenant-test
	owner := inventoryOwner{
		lease:        lease,
		providerUUID: freshTestProviderUUID,
		record: Placement{
			Backend:                "backend-a",
			Attempt:                "backend-a",
			revision:               7,
			attemptOperationID:     requireOperationID(t, "6264"),
			attemptRequestSnapshot: req,
		},
		capability: lifecycleCapability{
			backend:        "backend-a",
			attemptBackend: "backend-a",
			attemptID:      lifecycleIDFromOperation(t, requireOperationID(t, "6264")),
		},
		exists:        true,
		hasCapability: true,
	}
	report := inventoryReport{
		kind:      retentionReport,
		name:      "backend-a",
		reporters: []string{"backend-a"},
		principal: runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()},
	}
	prior := inventoryDispute{
		Revision:       7,
		Backends:       []string{"backend-a"},
		RestrictTenant: "older-tenant",
	}

	decision := (inventoryInput{
		owner:      owner,
		report:     report,
		prior:      prior,
		protection: inventoryWritable,
		complete:   true,
		now:        time.Now(),
	}).decide()

	change, ok := decision.(*inventoryChange)
	require.True(t, ok)
	require.True(t, change.placement.ConflictOwnersUnknown, "cross-tenant retention naming attempt tenant must refute bound live incumbent")
	require.NotNil(t, change.lifecycle)
	require.True(t, change.lifecycle.quarantined)

	// Retention naming the older incumbent preserves localTenant without conflict.
	olderRep := report
	olderRep.principal = runtimePrincipal{tenant: "older-tenant", providerUUID: req.ProviderUUID()}
	olderChange, ok := (inventoryInput{
		owner:      owner,
		report:     olderRep,
		prior:      prior,
		protection: inventoryWritable,
		complete:   true,
		now:        time.Now(),
	}).decide().(*inventoryChange)
	require.True(t, ok)
	require.False(t, olderChange.placement.Conflict)
	require.NotNil(t, olderChange.lifecycle)
	require.Equal(t, "older-tenant", olderChange.lifecycle.localTenant)

	// Without a prior restriction, retention matching the pending attempt must not stamp localTenant:
	// an attempt-only marker stays usable, while a quarantined storage-pinned incumbent withdraws its pin.
	owner.capability.backend = ""
	report.storageID = testBackendStorageID("backend-a")
	decisionNoPrior := (inventoryInput{
		owner:      owner,
		report:     report,
		protection: inventoryWritable,
		complete:   true,
		now:        time.Now(),
	}).decide()
	changeNoPrior, ok := decisionNoPrior.(*inventoryChange)
	require.True(t, ok)
	require.False(t, changeNoPrior.placement.Conflict)
	require.NotNil(t, changeNoPrior.lifecycle)
	require.False(t, changeNoPrior.lifecycle.quarantined)
	require.Empty(t, changeNoPrior.lifecycle.localTenant)

	owner.capability.quarantined = true
	owner.capability.localStorage = testBackendStorageID("backend-a")
	decisionPinned := (inventoryInput{
		owner:      owner,
		report:     report,
		protection: inventoryWritable,
		complete:   true,
		now:        time.Now(),
	}).decide()
	changePinned, ok := decisionPinned.(*inventoryChange)
	require.True(t, ok)
	require.False(t, changePinned.placement.Conflict)
	require.NotNil(t, changePinned.lifecycle)
	require.True(t, changePinned.lifecycle.quarantined && changePinned.lifecycle.restoreWithdrawn)
	require.Empty(t, changePinned.lifecycle.localTenant)
}
