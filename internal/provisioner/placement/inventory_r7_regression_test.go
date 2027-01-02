package placement

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
)

func TestProtectedAttemptKeepsUnprojectedPositiveAndBlocksRefusal(t *testing.T) {
	t.Run("restore target attempt stays in unresolvedPositives and blocks refusal delete", func(t *testing.T) {
		const (
			source = "550e8400-e29b-41d4-a716-446655440632"
			target = "550e8400-e29b-41d4-a716-446655440633"
		)
		f := newR5SweepFixture(t)
		s := f.store
		projectRetentionOnlyInventoryForTest(t, s, source, "backend-a")
		opID := requireOperationID(t, "6270")
		claim, err := beginTestRestore(t, s, s.CurrentAdmissionBaseline(), source, target, opID)
		require.NoError(t, err)
		require.True(t, claim.Valid())
		id := lifecycleIDFromOperation(t, opID)

		// While the target attempt is protected (inventoryClaimed), a sweep
		// observes target running on backend-a.
		f.backendA.provisions = []backend.ProvisionInfo{{
			LeaseUUID:           target,
			BackendName:         "backend-a",
			Tenant:              "tenant-test",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()},
		}}
		f.backendA.retentions = []backend.RetainedLease{{LeaseUUID: source}}
		f.backendB.provisions, f.backendB.retentions = nil, nil

		sweep, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		attemptClaim, ok, err := s.claimAttempt(target, opID)
		require.NoError(t, err)
		require.True(t, ok)
		defer s.releaseAttemptClaim(attemptClaim)

		pA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		rA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		_, err = sweep.RecordBackendInventory(pA, rA)
		require.NoError(t, err)
		pB, err := sweep.CollectProvisionInventory(t.Context(), "backend-b")
		require.NoError(t, err)
		rB, err := sweep.CollectRetentionInventory(t.Context(), "backend-b")
		require.NoError(t, err)
		_, err = sweep.RecordBackendInventory(pB, rB)
		require.NoError(t, err)
		require.NoError(t, sweep.SealInventory())
		projected, err := sweep.Project()
		require.NoError(t, err)
		sweep.End()

		require.Contains(t, projected.result.unresolvedPositives, target)
		require.NotEmpty(t, s.unprojectedPositives[target])

		// Release the attempt claim so only unprojectedPositives guards the target.
		require.True(t, s.releaseAttemptClaim(attemptClaim))

		// Refusing the restore claim must be rejected and must not delete the live target placement.
		consumed, err := s.refuseRestore(claim)
		require.ErrorIs(t, err, ErrUnprojectedInventoryPositive)
		require.True(t, consumed)
		require.Equal(t, StateAttempting, s.Lookup(target).State())
		require.Equal(t, "backend-a", s.Lookup(target).Attempt)
	})

	t.Run("represented keeps unsettled attempt observations unresolved while allowing confirmed incumbent", func(t *testing.T) {
		const lease = "550e8400-e29b-41d4-a716-446655440634"
		oldID := lifecycleIDFromOperation(t, requireOperationID(t, "6270"))
		opID := requireOperationID(t, "6271")
		attemptID := lifecycleIDFromOperation(t, opID)
		req := testBackendRequestSnapshot(t)
		for _, tc := range []struct {
			name        string
			sameBackend bool
			generation  LifecycleObservation
			wantFenced  bool
		}{
			{name: "fresh target typed attempt", sameBackend: false, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: attemptID}},
			{name: "fresh target unknown generation", sameBackend: false, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}},
			{name: "same backend typed attempt", sameBackend: true, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: attemptID}},
			{name: "same backend unknown generation", sameBackend: true, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}},
			{name: "same backend confirmed incumbent", sameBackend: true, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: oldID}, wantFenced: true},
		} {
			for _, protection := range []inventoryProtection{
				inventoryOperationActive, inventoryClaimed, inventorySuperseded, inventoryMaintenancePending,
			} {
				record := Placement{
					Attempt:                "backend-a",
					revision:               9,
					attemptOperationID:     opID,
					attemptRequestSnapshot: req,
				}
				cap := lifecycleCapability{
					attemptBackend: "backend-a",
					attemptID:      attemptID,
				}
				if tc.sameBackend {
					record.Backend = "backend-a"
					cap.backend = "backend-a"
					cap.id = oldID
					cap.principal = runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}
				}
				input := inventoryInput{
					owner: inventoryOwner{
						lease:         lease,
						providerUUID:  freshTestProviderUUID,
						record:        record,
						capability:    cap,
						exists:        true,
						hasCapability: true,
					},
					report: inventoryReport{
						kind:       provisionReport,
						name:       "backend-a",
						reporters:  []string{"backend-a"},
						sole:       true,
						generation: tc.generation,
						principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()},
					},
					observed:   true,
					only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
					protection: protection,
					complete:   true,
					now:        time.Now(),
				}
				decision := input.decide()
				if tc.wantFenced {
					_, fenced := decision.(inventoryFenced)
					require.True(t, fenced, "%s protection=%d should stay fenced (got %T)", tc.name, protection, decision)
				} else {
					_, unresolved := decision.(inventoryUnresolved)
					require.True(t, unresolved, "%s protection=%d must stay unresolved (got %T)", tc.name, protection, decision)
				}
			}
		}
	})
}

func TestActiveOperationWithPendingRestrictTenantDefersRejectedProvisionAndSilence(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440635"
	owner := inventoryOwner{
		lease:        lease,
		providerUUID: freshTestProviderUUID,
		record: Placement{
			Backend:  "backend-a",
			revision: 11,
		},
		capability:    lifecycleCapability{backend: "backend-a"},
		exists:        true,
		hasCapability: true,
	}
	prior := inventoryDispute{
		Revision:       11,
		Backends:       []string{"backend-a"},
		RestrictTenant: "tenant-a",
	}

	cases := []struct {
		name       string
		capability lifecycleCapability
		report     inventoryReport
	}{
		{
			name:       "partial principal provision",
			capability: lifecycleCapability{backend: "backend-a"},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationLegacy},
				principal:  runtimePrincipal{tenant: "tenant-a"},
			},
		},
		{
			name:       "unusable lifecycle provision on retention-bound owner",
			capability: lifecycleCapability{localStorage: testBackendStorageID("backend-a")},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationUnusable},
				principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
			},
		},
		{
			name:       "silent noReport",
			capability: lifecycleCapability{backend: "backend-a"},
			report: inventoryReport{
				kind: noReport,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			caseOwner := owner
			caseOwner.capability = tc.capability
			decision := (inventoryInput{
				owner:      caseOwner,
				report:     tc.report,
				prior:      prior,
				observed:   tc.report.kind != noReport,
				only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
				protection: inventoryOperationActive,
				complete:   true,
				now:        time.Now(),
			}).decide()

			unresolved, ok := decision.(inventoryUnresolved)
			require.True(t, ok, "expected inventoryUnresolved, got %T", decision)
			require.Equal(t, prior, unresolved.dispute)
		})
	}
}

func TestCleanPinnedHalfContradictsDespiteUntrustedPeerEndpoint(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440636"
	id1 := lifecycleIDFromOperation(t, requireOperationID(t, "6272"))

	t.Run("clean provision contradicts despite mismatched retention storage ID in RecordBackendInventory", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		attempt := requireTypedAttempt(t, s, lease, "backend-a", requireOperationID(t, "6272"))
		applied, err := confirmAttemptForTest(s, attempt)
		require.NoError(t, err)
		require.True(t, applied)

		f.backendA.provisions = []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "other-tenant",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
		}}
		f.backendA.retentions = []backend.RetainedLease{{LeaseUUID: lease}}
		sweep, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		pA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		// Mutate backend-a's reported storage ID before retention collection so retention fails pin check.
		f.backendA.storageID = testBackendStorageID("backend-b")
		rA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		res, err := sweep.RecordBackendInventory(pA, rA)
		require.NoError(t, err)
		require.Equal(t, BackendInventoryUntrusted, res.Disposition())
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()

		require.True(t, s.lifecycleCache[lease].quarantined)
		require.False(t, s.CurrentLifecycle(lease).Authorized())

		// Restore backend-a storage ID and confirm subsequent clean sweep cannot revive authority.
		f.backendA.storageID = testBackendStorageID("backend-a")
		f.projectFull(t, []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "tenant-test",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
		}}, nil, nil, nil)
		require.True(t, s.lifecycleCache[lease].quarantined)
	})

	t.Run("clean retention contradicts despite stale-refresh provision in RecordBackendInventory or Reject order", func(t *testing.T) {
		for _, mode := range []string{"record-backend", "reject-ret-then-prov"} {
			t.Run(mode, func(t *testing.T) {
				f := newR5SweepFixture(t)
				s := f.store
				attempt := requireTypedAttempt(t, s, lease, "backend-a", requireOperationID(t, "6272"))
				applied, err := confirmAttemptForTest(s, attempt)
				require.NoError(t, err)
				require.True(t, applied)

				f.backendA.provisions = []backend.ProvisionInfo{{
					LeaseUUID:           lease,
					BackendName:         "backend-a",
					Tenant:              "tenant-test",
					ProviderUUID:        freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
				}}
				f.backendA.retentions = []backend.RetainedLease{{
					LeaseUUID:    lease,
					Tenant:       "other-tenant",
					ProviderUUID: freshTestProviderUUID,
				}}
				sweep, err := f.reconciler.BeginSweep()
				require.NoError(t, err)
				pA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
				require.NoError(t, err)
				pending := sweep.pendingProvisions[pA.receipt]
				pending.refreshErr = errors.New("stale refresh")
				sweep.pendingProvisions[pA.receipt] = pending
				rA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
				require.NoError(t, err)

				if mode == "record-backend" {
					res, err := sweep.RecordBackendInventory(pA, rA)
					require.NoError(t, err)
					require.Equal(t, BackendInventoryUntrusted, res.Disposition())
				} else {
					require.NoError(t, sweep.RejectRetentionInventory(rA))
					require.NoError(t, sweep.RejectProvisionInventory(pA))
				}
				require.NoError(t, sweep.SealInventory())
				_, err = sweep.Project()
				require.NoError(t, err)
				sweep.End()

				require.True(t, s.lifecycleCache[lease].quarantined)
				require.False(t, s.CurrentLifecycle(lease).Authorized())
			})
		}
	})
}

func TestUnpairedAndLegacyOverlapPreserveTenantAndRequireConflict(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440637"

	t.Run("partial sweep unpaired overlap preserves retention tenant across anonymous recovery", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		projectRetentionOnlyInventoryForTest(t, s, lease, "backend-a")
		require.Empty(t, s.lifecycleCache[lease].localTenant)

		// Partial sweep (backend-b omitted) with legacy provision + named retention on backend-a.
		f.backendA.provisions = []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
		}}
		f.backendA.retentions = []backend.RetainedLease{{
			LeaseUUID: lease,
			Tenant:    "older-tenant",
		}}
		sweep, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		pA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		rA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		require.NoError(t, sweep.RejectProvisionInventory(pA))
		require.NoError(t, sweep.RejectRetentionInventory(rA))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()

		require.Equal(t, "older-tenant", s.lifecycleCache[lease].localTenant)

		// Subsequent clean anonymous retention releases the hold while keeping localTenant="older-tenant".
		f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease}}, nil, nil)
		require.Equal(t, StateConfirmed, s.Lookup(lease).State())
		require.Equal(t, "older-tenant", s.lifecycleCache[lease].localTenant)
	})

	t.Run("complete sweep legacy overlap preserves tenant across anonymous recovery", func(t *testing.T) {
		for _, source := range []string{"provision", "retention"} {
			t.Run(source, func(t *testing.T) {
				f := newR5SweepFixture(t)
				s := f.store
				projectRetentionOnlyInventoryForTest(t, s, lease, "backend-a")
				require.Empty(t, s.lifecycleCache[lease].localTenant)

				prov := backend.ProvisionInfo{
					LeaseUUID:           lease,
					BackendName:         "backend-a",
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
				}
				ret := backend.RetainedLease{LeaseUUID: lease}
				if source == "provision" {
					prov.Tenant = "older-tenant"
					prov.ProviderUUID = freshTestProviderUUID
				} else {
					ret.Tenant = "older-tenant"
				}
				f.projectFull(t, []backend.ProvisionInfo{prov}, []backend.RetainedLease{ret}, nil, nil)
				require.Equal(t, StateUnusable, s.Lookup(lease).State())
				require.True(t, s.Lookup(lease).untrustedPositive)
				require.Equal(t, "older-tenant", s.lifecycleCache[lease].localTenant)

				f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease}}, nil, nil)
				require.Equal(t, StateConfirmed, s.Lookup(lease).State())
				require.Equal(t, "older-tenant", s.lifecycleCache[lease].localTenant)
			})
		}
	})

	t.Run("unpaired contradictory overlap escalates to hard conflict", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		projectInventoryForTest(t, s, InventoryProjection{
			complete:   true,
			Placements: map[string]string{lease: "backend-a"},
			lifecycles: map[string]LifecycleObservation{
				lease: {Kind: LifecycleObservationLegacy},
			},
		})

		f.backendA.provisions = []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "tenant-a",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
		}}
		f.backendA.retentions = []backend.RetainedLease{{
			LeaseUUID: lease,
			Tenant:    "tenant-b",
		}}
		sweep, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		pA, err := sweep.CollectProvisionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		rA, err := sweep.CollectRetentionInventory(t.Context(), "backend-a")
		require.NoError(t, err)
		require.NoError(t, sweep.RejectProvisionInventory(pA))
		require.NoError(t, sweep.RejectRetentionInventory(rA))
		require.NoError(t, sweep.SealInventory())
		_, err = sweep.Project()
		require.NoError(t, err)
		sweep.End()

		got := s.Lookup(lease)
		require.Equal(t, StateUnusable, got.State())
		require.True(t, got.Conflict)
		require.True(t, got.ConflictOwnersUnknown)
		require.False(t, got.untrustedPositive)
		require.True(t, s.lifecycleCache[lease].quarantined)
	})
}

func TestRetentionFirstNamesIncumbentDuringAttempt(t *testing.T) {
	const lease = reconciliationSweepLease
	for _, tenant := range []string{"older-tenant", "tenant-test", ""} {
		t.Run("tenant_"+tenant, func(t *testing.T) {
			retained := []backend.RetainedLease{{LeaseUUID: lease}}
			s, coordinator, initial := newCollectedInventorySweep(t, nil, retained)
			projectCollectedRows(t, initial)
			require.True(t, s.lifecycleCache[lease].localStorage.Valid())
			id := requireOperationID(t, "8106")
			requireTypedAttempt(t, s, lease, "backend-a", id)

			retained[0].Tenant = tenant
			sweep, err := coordinator.BeginSweep()
			require.NoError(t, err)
			projectCollectedRows(t, sweep)
			refused, err := refuseOperationForTest(s, lease, "backend-a", id)
			require.NoError(t, err)
			require.True(t, refused)

			path := s.db.Path()
			require.NoError(t, s.Close())
			reopened, err := newStoreForTest(path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			projectRetentionOnlyInventoryForTest(t, reopened, lease, "backend-a")
			require.False(t, reopened.CurrentLifecycle(lease).Authorized())
			held, err := reopened.reserveRestoreSource(lease)
			if tenant != "older-tenant" {
				// Without a distinct incumbent tenant, retention during a pending
				// attempt over an unattributed storage-only owner must withdraw
				// localStorage rather than letting any tenant restore from
				// potentially replaced bytes after refusal.
				require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
				require.False(t, reopened.lifecycleCache[lease].hasRestorePin())
				require.True(t, reopened.lifecycleCache[lease].restoreWithdrawn)
				require.Empty(t, reopened.lifecycleCache[lease].localTenant)
				return
			}
			require.NoError(t, err)
			defer reopened.releaseRestoreSource(held)
			request := testBackendRequestSnapshot(t)
			incumbent, err := newBackendRequestSnapshot("older-tenant", request.ProviderUUID(), request.Items())
			require.NoError(t, err)
			require.True(t, held.allows(reopened.Lookup(lease), incumbent, reopened.providerUUID))
			claim, err := reopened.beginReservedRestore(reopened.CurrentAdmissionBaseline(), held, "target", id, request, testCallbackPair(id))
			require.ErrorIs(t, err, ErrRestoreSourceUnavailable, "the named tenant belongs only to the incumbent")
			require.False(t, claim.Valid())
			require.Equal(t, StateAbsent, reopened.Lookup("target").State())
		})
	}
}
