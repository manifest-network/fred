package placement

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
)

func TestDetachedAbsentDisputeBlocksLifecycleAuthorization(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440680"
	f := newR5SweepFixture(t)
	s := f.store

	id := requireLifecycleID(t, "9901")
	f.projectFull(t, []backend.ProvisionInfo{{
		LeaseUUID:           lease,
		BackendName:         "backend-a",
		Tenant:              "tenant-a",
		ProviderUUID:        freshTestProviderUUID,
		LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()},
	}}, nil, nil, nil)
	require.True(t, s.CurrentLifecycle(lease).Authorized())

	// Delete placement so only the detached lifecycle capability survives.
	requireDeleteRecord(t, s, lease)
	undisputed, err := s.authorizeLifecycle(lease, id)
	require.NoError(t, err)
	require.Equal(t, LifecycleVerdictTeardownOnly, undisputed.Verdict())

	// Persist an Absent=true dispute on the detached capability via topology
	// metadata (e.g., from a maintenance-protected sweep or reopen) and verify
	// OpenStore accepts it and blocks detached teardown authority.
	s.mu.Lock()
	nextMeta := s.topologyMetadataLocked()
	nextMeta.InventoryDisputes = map[string]inventoryDispute{
		lease: {Revision: 0, Absent: true, Backends: []string{"backend-a"}},
	}
	require.NoError(t, s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
		return putTopologyMetadata(tx, nextMeta)
	}))
	s.inventoryDisputes = nextMeta.InventoryDisputes
	s.mu.Unlock()
	dispute, hasDispute := s.inventoryDisputes[lease]
	require.True(t, hasDispute)
	require.True(t, dispute.Absent)
	require.Zero(t, dispute.Revision)

	// Absent dispute must withdraw detached teardown authority across
	// authorizeLifecycle, CurrentLifecycle, and retireLifecycle, including after reopen.
	checkBlocked := func(store *Store) {
		t.Helper()
		auth, authErr := store.authorizeLifecycle(lease, id)
		require.NoError(t, authErr)
		require.Equal(t, LifecycleVerdictUnusable, auth.Verdict())
		require.Equal(t, LifecycleVerdictUnusable, store.CurrentLifecycle(lease).Verdict())
		retired, retireErr := store.retireLifecycle(lease, id)
		require.NoError(t, retireErr)
		require.Equal(t, LifecycleVerdictUnusable, retired.Verdict())
	}
	checkBlocked(s)

	path := s.db.Path()
	require.NoError(t, s.Close())
	reopened, err := newStoreForTest(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.NoError(t, configureBackendTopologyForTest(reopened, []string{"backend-a", "backend-b"}))
	require.True(t, reopened.inventoryDisputes[lease].Absent)
	checkBlocked(reopened)
}

func TestRetiredOwnerWithPendingAttemptSurvivesMatchingRetentionAndRefusal(t *testing.T) {
	for _, tc := range []struct {
		name           string
		retentionOwner string
		confirmAttempt bool
	}{
		{name: "matching-tenant-then-refuse", retentionOwner: "tenant-test"},
		{name: "anonymous-then-refuse", retentionOwner: ""},
		{name: "matching-tenant-then-confirm", retentionOwner: "tenant-test", confirmAttempt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const lease = "550e8400-e29b-41d4-a716-446655440681"
			f := newR5SweepFixture(t)
			s := f.store

			op1 := requireOperationID(t, "9910")
			id1 := lifecycleIDFromOperation(t, op1)
			attempt1 := requireTypedAttempt(t, s, lease, "backend-a", op1)
			applied, err := confirmAttemptForTest(s, attempt1)
			require.NoError(t, err)
			require.True(t, applied)

			retired, err := s.retireLifecycle(lease, id1)
			require.NoError(t, err)
			require.True(t, retired.RetiredNow())
			require.True(t, s.lifecycleCache[lease].retired)
			require.False(t, s.lifecycleCache[lease].quarantined)

			// Start a new attempt on the same backend over the retired owner.
			op2 := requireOperationID(t, "9911")
			id2 := lifecycleIDFromOperation(t, op2)
			requireTypedAttempt(t, s, lease, "backend-a", op2)
			require.True(t, s.lifecycleCache[lease].retired)
			require.False(t, s.lifecycleCache[lease].quarantined)

			// Complete sweep observing normal retention for the retired owner
			// must NOT quarantine the retired owner or downgrade attemptMarker.
			f.projectFull(t, nil, []backend.RetainedLease{{
				LeaseUUID: lease,
				Tenant:    tc.retentionOwner,
			}}, nil, nil)
			c := s.lifecycleCache[lease]
			require.True(t, c.retired)
			require.False(t, c.quarantined, "matching retention during pending attempt must not quarantine healthy retired owner")
			require.Equal(t, StateConfirmed, s.Lookup(lease).State())
			require.Equal(t, "backend-a", s.Lookup(lease).Attempt)

			if tc.confirmAttempt {
				// Because attemptMarker stayed markerUsable, exact inventory for op2 still promotes cleanly.
				f.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID:           lease,
					BackendName:         "backend-a",
					Tenant:              "tenant-test",
					ProviderUUID:        freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id2.String()},
				}}, nil, nil, nil)
				require.Empty(t, s.Lookup(lease).Attempt)
				require.Equal(t, id2, s.CurrentLifecycle(lease).ID())
				return
			}

			// Refusing op2 must leave the retired owner intact and restorable across subsequent sweeps.
			refused, err := refuseOperationForTest(s, lease, "backend-a", op2)
			require.NoError(t, err)
			require.True(t, refused)
			require.True(t, s.lifecycleCache[lease].retired)
			require.False(t, s.lifecycleCache[lease].quarantined)
			res, err := s.reserveRestoreSource(lease)
			require.NoError(t, err)
			s.releaseRestoreSource(res)

			// Follow-up retention sweep must NOT escalate to StateUnusable / ConflictOwnersUnknown.
			f.projectFull(t, nil, []backend.RetainedLease{{
				LeaseUUID: lease,
				Tenant:    tc.retentionOwner,
			}}, nil, nil)
			require.Equal(t, StateConfirmed, s.Lookup(lease).State())
			require.False(t, s.Lookup(lease).ConflictOwnersUnknown)
			res2, err := s.reserveRestoreSource(lease)
			require.NoError(t, err)
			s.releaseRestoreSource(res2)
		})
	}
}

func TestCompareAttemptOwnerRejectsForeignAndLegacyGenerationsOnHeldAndStorageLocalOwners(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440682"
	req := testBackendRequestSnapshot(t) // tenant-test
	op2 := requireOperationID(t, "9920")
	id2 := lifecycleIDFromOperation(t, op2)
	gen0 := requireLifecycleID(t, "9921")

	for _, tc := range []struct {
		name string
		cap  lifecycleCapability
		gen  LifecycleObservation
	}{
		{
			name: "held-quarantined-typed-foreign",
			cap:  lifecycleCapability{quarantined: true, attemptBackend: "backend-a", attemptID: id2},
			gen:  LifecycleObservation{Kind: LifecycleObservationTyped, ID: gen0},
		},
		{
			name: "held-quarantined-legacy",
			cap:  lifecycleCapability{quarantined: true, attemptBackend: "backend-a", attemptID: id2},
			gen:  LifecycleObservation{Kind: LifecycleObservationLegacy},
		},
		{
			name: "held-invalid-marker-legacy",
			cap:  lifecycleCapability{quarantined: true},
			gen:  LifecycleObservation{Kind: LifecycleObservationLegacy},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := inventoryInput{
				owner: inventoryOwner{
					lease:        lease,
					providerUUID: freshTestProviderUUID,
					record: Placement{
						Attempt:                "backend-a",
						attemptOperationID:     op2,
						attemptRequestSnapshot: req,
						Conflict:               true,
						untrustedPositive:      true,
						ConflictBackends:       []string{"backend-a"},
						revision:               5,
					},
					capability:    tc.cap,
					exists:        true,
					hasCapability: true,
				},
				report: inventoryReport{
					kind:       provisionReport,
					name:       "backend-a",
					reporters:  []string{"backend-a"},
					sole:       true,
					generation: tc.gen,
					principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID},
				},
				observed:   true,
				only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
				protection: inventoryWritable,
				complete:   true,
				now:        time.Unix(1700000000, 0),
			}
			change, ok := in.decide().(*inventoryChange)
			require.True(t, ok, "expected *inventoryChange, got %T", in.decide())
			require.True(t, change.placement.ConflictOwnersUnknown, "foreign/legacy generation on held attempt must set ConflictOwnersUnknown")
			require.False(t, change.placement.CanResolveUntrustedPositive("backend-a"))
		})
	}

	// Unheld storage-local retained owner (c.backend == "", c.localStorage valid, c.localTenant == "tenant-a")
	// with cross-tenant attempt op2 ("tenant-test") observing live non-attempt generation gen0 or Legacy.
	for _, genKind := range []string{"typed-foreign", "legacy"} {
		t.Run("storage-local-unheld/"+genKind, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-a"}}, nil, nil)
			before := s.lifecycleCache[lease]
			require.Empty(t, before.backend)
			require.True(t, before.localStorage.Valid())
			require.Equal(t, "tenant-a", before.localTenant)

			requireTypedAttempt(t, s, lease, "backend-a", op2)
			gen := &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
			if genKind == "typed-foreign" {
				gen = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: gen0.String()}
			}
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              req.Tenant(),
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: gen,
			}}, nil, nil, nil)

			got := s.Lookup(lease)
			require.Equal(t, StateUnusable, got.State())
			require.True(t, got.ConflictOwnersUnknown, "non-attempt live generation over storage-local retained owner must contradict")
			_, err := s.reserveRestoreSource(lease)
			require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
		})
	}

	// Unheld legacy/unmarked attempt (markerInvalid) over a storage-local retained owner:
	// observing a live generation must still contradict via c.localStorage rather than falling
	// through to ownerUnbound.
	t.Run("storage-local-invalid-marker-typed", func(t *testing.T) {
		storageID, err := backendidentity.Parse("550e8400-e29b-41d4-a716-446655440001")
		require.NoError(t, err)
		in := inventoryInput{
			owner: inventoryOwner{
				lease:        lease,
				providerUUID: freshTestProviderUUID,
				record: Placement{
					Backend:  "backend-a",
					Attempt:  "backend-a",
					revision: 5,
				},
				capability: lifecycleCapability{
					quarantined:  true,
					localStorage: storageID,
				},
				exists:        true,
				hasCapability: true,
			},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: gen0},
				principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID},
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryWritable,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}
		change, ok := in.decide().(*inventoryChange)
		require.True(t, ok, "expected *inventoryChange, got %T", in.decide())
		require.True(t, change.placement.ConflictOwnersUnknown, "live generation over storage-local owner with invalid attempt marker must set ConflictOwnersUnknown")
		require.False(t, change.placement.CanResolveUntrustedPositive("backend-a"))
	})
}

func TestCrossTenantRetentionDuringAttemptRefutesPinnedAndRetiredIncumbent(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440683"
	op2 := requireOperationID(t, "9930")

	for _, mode := range []string{"pinned-storage-only", "pinned-with-backend", "retired-owner"} {
		t.Run(mode, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			switch mode {
			case "pinned-storage-only":
				f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-a"}}, nil, nil)
			case "pinned-with-backend":
				id1 := requireLifecycleID(t, "9931")
				f.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID:           lease,
					BackendName:         "backend-a",
					Tenant:              "tenant-a",
					ProviderUUID:        freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
				}}, nil, nil, nil)
				f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-a"}}, nil, nil)
				require.True(t, s.lifecycleCache[lease].localStorage.Valid())
			case "retired-owner":
				id1 := requireLifecycleID(t, "9932")
				f.projectFull(t, []backend.ProvisionInfo{{
					LeaseUUID:           lease,
					BackendName:         "backend-a",
					Tenant:              "tenant-a",
					ProviderUUID:        freshTestProviderUUID,
					LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
				}}, nil, nil, nil)
				retired, err := s.retireLifecycle(lease, id1)
				require.NoError(t, err)
				require.True(t, retired.RetiredNow())
			}

			// Start cross-tenant attempt op2 ("tenant-test" != "tenant-a") on backend-a.
			requireTypedAttempt(t, s, lease, "backend-a", op2)

			// Observe retentionReport carrying op2's tenant ("tenant-test") — contradicts tenant-a's retained/retired owner.
			f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-test"}}, nil, nil)
			got := s.Lookup(lease)
			require.Equal(t, StateUnusable, got.State())
			require.True(t, got.ConflictOwnersUnknown, "cross-tenant retention during attempt must refute %s", mode)
			require.False(t, got.CanResolveUntrustedPositive("backend-a"))
			_, err := s.reserveRestoreSource(lease)
			require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
		})
	}
}

func TestUnownedHoldRestrictTenantEscalatesToUnknownOwnersOnPeerConflict(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440684"
	owner := inventoryOwner{
		lease:        lease,
		providerUUID: freshTestProviderUUID,
		record: Placement{
			SetAt:             time.Unix(1700000000, 0),
			Conflict:          true,
			untrustedPositive: true,
			ConflictBackends:  []string{"backend-a"},
			revision:          3,
		},
		exists:        true,
		hasCapability: false,
	}
	prior := inventoryDispute{
		Revision:       3,
		Backends:       []string{"backend-a"},
		RestrictTenant: "tenant-a",
	}
	in := inventoryInput{
		owner: owner,
		report: inventoryReport{
			kind:       provisionReport,
			name:       "backend-b",
			reporters:  []string{"backend-b"},
			sole:       true,
			generation: LifecycleObservation{Kind: LifecycleObservationLegacy},
		},
		prior:      prior,
		observed:   true,
		only:       inventoryPositiveObservation{backendName: "backend-b", class: inventoryPositiveProvision},
		protection: inventoryWritable,
		complete:   true,
		now:        time.Unix(1700000010, 0),
	}
	change, ok := in.decide().(*inventoryChange)
	require.True(t, ok, "expected *inventoryChange, got %T", in.decide())
	require.True(t, change.placement.ConflictOwnersUnknown, "peer conflict over unowned hold with RestrictTenant must escalate to ConflictOwnersUnknown")
	require.Equal(t, []string{"backend-a", "backend-b"}, change.placement.ConflictBackends)
}

func TestMaintenancePendingNewTenantPreservesHoldAndRetentionBarrier(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440685"
	owner := inventoryOwner{
		lease:         lease,
		providerUUID:  freshTestProviderUUID,
		record:        Placement{Backend: "backend-a", revision: 9},
		capability:    lifecycleCapability{backend: "backend-a"},
		exists:        true,
		hasCapability: true,
	}
	pin := testBackendStorageID("backend-a")

	for _, tc := range []struct {
		name         string
		report       inventoryReport
		only         inventoryPositiveObservation
		wantFenced   bool
		wantRecovery bool
	}{
		{
			name: "complete-retention-with-new-tenant",
			report: inventoryReport{
				kind:      retentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				sole:      true,
				principal: runtimePrincipal{tenant: "tenant-a"},
				storageID: pin,
			},
			only:         inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			wantRecovery: true,
		},
		{
			name: "overlap-with-new-tenant",
			report: inventoryReport{
				kind:       overlapReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				generation: LifecycleObservation{Kind: LifecycleObservationLegacy},
				principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
				retention:  runtimePrincipal{tenant: "tenant-a"},
				storageID:  pin,
			},
			only:         inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			wantRecovery: true,
		},
		{
			name: "unpaired-provision-with-new-tenant",
			report: inventoryReport{
				kind:       unpairedProvisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				generation: LifecycleObservation{Kind: LifecycleObservationLegacy},
				principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
				storageID:  pin,
			},
			only:         inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			wantRecovery: true,
		},
		{
			name: "untrusted-unpaired-retention-with-new-tenant",
			report: inventoryReport{
				kind:      unpairedRetentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				untrusted: true,
				principal: runtimePrincipal{tenant: "tenant-a"},
				storageID: pin,
			},
			only:         inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			wantRecovery: true,
		},
		{
			name: "clean-live-provision-with-new-tenant-stays-fenced",
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationLegacy},
				principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
				storageID:  pin,
			},
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			wantFenced: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := inventoryInput{
				owner:      owner,
				report:     tc.report,
				observed:   true,
				only:       tc.only,
				protection: inventoryMaintenancePending,
				complete:   true,
				now:        time.Unix(1700000000, 0),
			}
			batch := inventoryBatch{
				result: projectionResult{
					Fenced:              make(map[string]struct{}),
					unresolvedPositives: make(map[string]struct{}),
				},
			}
			require.NoError(t, batch.stage(in))
			d, hasDispute := batch.disputes[lease]
			require.True(t, hasDispute)
			require.Equal(t, "tenant-a", d.RestrictTenant)
			if tc.wantFenced {
				require.False(t, batch.requiresRecovery)
				require.Empty(t, batch.result.unresolvedPositives)
				return
			}
			require.True(t, batch.requiresRecovery, "hold/retention with new tenant under pending maintenance must keep unaccountedPositive")
			require.Contains(t, batch.result.unresolvedPositives, lease)
		})
	}
}

func TestMultiBackendOwnershipDisputeWithdrawsLifecycleAndStoragePin(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440686"
	for _, mode := range []string{"live", "pinned"} {
		t.Run(mode, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			id := requireLifecycleID(t, "9940")
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              "tenant-a",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()},
			}}, nil, nil, nil)
			if mode == "pinned" {
				f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: "tenant-a"}}, nil, nil)
				require.True(t, s.lifecycleCache[lease].localStorage.Valid())
			} else {
				require.True(t, s.CurrentLifecycle(lease).Authorized())
			}

			// Simultaneous contradiction from backend-a (wrong tenant) and competing report from backend-b.
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              "tenant-b",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()},
			}}, nil, []backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-b",
				Tenant:              "tenant-a",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy},
			}}, nil)

			got := s.Lookup(lease)
			require.Equal(t, StateUnusable, got.State())
			require.True(t, got.ConflictOwnersUnknown)
			require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
			c := s.lifecycleCache[lease]
			require.True(t, c.quarantined, "2-backend disputeOwnership must quarantine lifecycle capability")
			require.False(t, c.localStorage.Valid(), "2-backend disputeOwnership must strip localStorage pin")

			// Reopen and verify the withdrawn capability and stripped storage pin persist,
			// and a subsequent clean sweep on backend-a cannot resurrect authority or restore access.
			path := s.db.Path()
			require.NoError(t, s.Close())
			reopened, err := newStoreForTest(path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			require.NoError(t, configureBackendTopologyForTest(reopened, []string{"backend-a", "backend-b"}))
			require.True(t, reopened.lifecycleCache[lease].quarantined)
			require.False(t, reopened.lifecycleCache[lease].localStorage.Valid())

			rf := bindR5SweepFixture(t, reopened)
			rf.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              "tenant-a",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()},
			}}, nil, nil, nil)
			require.False(t, reopened.CurrentLifecycle(lease).Authorized(), "quarantined capability must stay unusable after 2-backend disputeOwnership")
			require.True(t, reopened.lifecycleCache[lease].quarantined)
			require.False(t, reopened.lifecycleCache[lease].localStorage.Valid())
			_, err = reopened.reserveRestoreSource(lease)
			require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
		})
	}
}

func TestAnonymousRetentionCannotLiftHoldOnPendingAttempt(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440687"
	req := testBackendRequestSnapshot(t)
	op1 := requireOperationID(t, "9950")
	id1 := lifecycleIDFromOperation(t, op1)
	op2 := requireOperationID(t, "9951")
	id2 := lifecycleIDFromOperation(t, op2)
	pin := testBackendStorageID("backend-a")

	for _, mode := range []string{"attempt-only", "retired-incumbent", "live-incumbent"} {
		for _, complete := range []bool{true, false} {
			sweepKind := "partial-sole"
			if complete {
				sweepKind = "complete"
			}
			t.Run(mode+"/"+sweepKind, func(t *testing.T) {
				c := lifecycleCapability{
					attemptBackend: "backend-a",
					attemptID:      id2,
				}
				switch mode {
				case "live-incumbent":
					c.backend = "backend-a"
					c.id = id1
					c.principal = runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}
				case "retired-incumbent":
					c.backend = "backend-a"
					c.id = id1
					c.retired = true
					c.principal = runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()}
				}
				owner := inventoryOwner{
					lease:        lease,
					providerUUID: freshTestProviderUUID,
					record: Placement{
						Backend:                "backend-a",
						Attempt:                "backend-a",
						attemptOperationID:     op2,
						attemptRequestSnapshot: req,
						Conflict:               true,
						untrustedPositive:      true,
						ConflictBackends:       []string{"backend-a"},
						revision:               12,
					},
					capability:    c,
					exists:        true,
					hasCapability: true,
				}
				in := inventoryInput{
					owner: owner,
					report: inventoryReport{
						kind:      retentionReport,
						name:      "backend-a",
						reporters: []string{"backend-a"},
						sole:      true,
						storageID: pin,
					},
					observed:   true,
					only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
					protection: inventoryWritable,
					complete:   complete,
					now:        time.Unix(1700000000, 0),
				}
				decision := in.decide()
				if mode == "live-incumbent" {
					// A known live incumbent transitioning to retention releases
					// the hold only by quarantining c so inventory cannot promote Attempt.
					change, ok := decision.(*inventoryChange)
					require.True(t, ok, "live incumbent retention should quarantine incumbent, got %T", decision)
					require.False(t, change.placement.Conflict)
					require.Equal(t, "backend-a", change.placement.Attempt)
					require.NotNil(t, change.lifecycle)
					require.True(t, change.lifecycle.quarantined)
					return
				}
				switch d := decision.(type) {
				case inventoryUnresolved:
					require.Equal(t, identifiedAttempt, d.barrier)
				case *inventoryChange:
					require.True(t, d.placement.Conflict, "anonymous retention must not lift hold on pending attempt (%s/%s)", mode, sweepKind)
					require.True(t, d.placement.CanResolveUntrustedPositive("backend-a"))
				default:
					require.Failf(t, "unexpected decision", "got %T", decision)
				}

				// Exact provision for op2 still settles and clears the hold cleanly.
				exact := in
				exact.complete = true
				exact.report = inventoryReport{
					kind:       provisionReport,
					name:       "backend-a",
					reporters:  []string{"backend-a"},
					sole:       true,
					generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2},
					principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()},
					storageID:  pin,
				}
				exact.only = inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision}
				promoted, ok := exact.decide().(*inventoryChange)
				require.True(t, ok, "exact attempt provision must lift hold, got %T", exact.decide())
				require.False(t, promoted.placement.Conflict)
				require.Empty(t, promoted.placement.Attempt)
				require.Equal(t, "backend-a", promoted.placement.Backend)
				require.NotNil(t, promoted.lifecycle)
				require.Equal(t, id2, promoted.lifecycle.id)
			})
		}
	}
}

func TestTruncatedProvisionCannotLiftHoldOnDetachedOwner(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440688"
	for _, scenario := range []string{"omitted-principal", "unknown-generation", "omitted-owner-unknown-generation"} {
		t.Run(scenario, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			id := requireLifecycleID(t, "9960")
			seed := backend.ProvisionInfo{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()},
			}
			if scenario != "omitted-owner-unknown-generation" {
				seed.Tenant = "tenant-a"
				seed.ProviderUUID = freshTestProviderUUID
			}
			f.projectFull(t, []backend.ProvisionInfo{seed}, nil, nil, nil)
			require.True(t, s.CurrentLifecycle(lease).Authorized())

			// Delete placement leaving a detached usable capability, then place a reversible hold.
			requireDeleteRecord(t, s, lease)
			sweep, err := f.reconciler.BeginSweep()
			require.NoError(t, err)
			require.NoError(t, sweep.RecordUntrusted("backend-a", []string{lease}))
			require.NoError(t, sweep.SealInventory())
			_, err = sweep.Project()
			require.NoError(t, err)
			sweep.End()
			require.True(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))
			require.Empty(t, s.Lookup(lease).Backend)

			// Truncated/unidentified provision must NOT lift the hold or restore callback/restore authority.
			row := backend.ProvisionInfo{
				LeaseUUID:   lease,
				BackendName: "backend-a",
			}
			switch scenario {
			case "omitted-principal":
				row.LifecycleGeneration = &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()}
			case "unknown-generation":
				row.Tenant = "tenant-a"
				row.ProviderUUID = freshTestProviderUUID
			}
			f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
			got := s.Lookup(lease)
			require.Equal(t, StateUnusable, got.State(), "truncated provision (%s) must not lift hold on detached owner", scenario)
			require.True(t, got.CanResolveUntrustedPositive("backend-a"))
			require.False(t, s.CurrentLifecycle(lease).Authorized())
			_, err = s.reserveRestoreSource(lease)
			require.ErrorIs(t, err, ErrRestoreSourceUnavailable)

			// Exact full reaffirmation DOES lift the hold and restore authority.
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              "tenant-a",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()},
			}}, nil, nil, nil)
			require.Equal(t, StateConfirmed, s.Lookup(lease).State())
			require.Equal(t, "backend-a", s.Lookup(lease).Backend)
			require.True(t, s.CurrentLifecycle(lease).Authorized())
		})
	}
}

func TestDetachedSpentOrCorruptOwnerWithAttemptCannotReattachBackend(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440689"
	req := testBackendRequestSnapshot(t)
	id1 := requireLifecycleID(t, "9970")
	op2 := requireOperationID(t, "9971")
	id2 := lifecycleIDFromOperation(t, op2)
	pin := testBackendStorageID("backend-a")

	for _, tc := range []struct {
		name        string
		cap         lifecycleCapability
		report      inventoryReport
		wantPromote bool
	}{
		{
			name: "detached-retired/spent-generation",
			cap: lifecycleCapability{
				backend:        "backend-a",
				id:             id1,
				retired:        true,
				principal:      runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()},
				attemptBackend: "backend-a",
				attemptID:      id2,
			},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1},
				principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()},
				storageID:  pin,
			},
		},
		{
			name: "detached-retired/retention",
			cap: lifecycleCapability{
				backend:        "backend-a",
				id:             id1,
				retired:        true,
				principal:      runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()},
				attemptBackend: "backend-a",
				attemptID:      id2,
			},
			report: inventoryReport{
				kind:      retentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				sole:      true,
				principal: runtimePrincipal{tenant: req.Tenant()},
				storageID: pin,
			},
		},
		{
			name: "detached-corrupt/retention",
			cap:  lifecycleCapability{rawCorrupt: true},
			report: inventoryReport{
				kind:      retentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				sole:      true,
				storageID: pin,
			},
		},
		{
			name: "detached-retired/exact-new-attempt-promotes",
			cap: lifecycleCapability{
				backend:        "backend-a",
				id:             id1,
				retired:        true,
				principal:      runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()},
				attemptBackend: "backend-a",
				attemptID:      id2,
			},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2},
				principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()},
				storageID:  pin,
			},
			wantPromote: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := inventoryInput{
				owner: inventoryOwner{
					lease:        lease,
					providerUUID: freshTestProviderUUID,
					record: Placement{
						Attempt:                "backend-a",
						attemptOperationID:     op2,
						attemptRequestSnapshot: req,
						revision:               4,
					},
					capability:    tc.cap,
					exists:        true,
					hasCapability: true,
				},
				report:     tc.report,
				observed:   true,
				only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
				protection: inventoryWritable,
				complete:   true,
				now:        time.Unix(1700000000, 0),
			}
			if tc.report.kind == retentionReport {
				in.only.class = inventoryPositiveRetention
			}
			change, ok := in.decide().(*inventoryChange)
			require.True(t, ok, "expected *inventoryChange, got %T", in.decide())
			if tc.wantPromote {
				require.False(t, change.placement.Conflict)
				require.Equal(t, "backend-a", change.placement.Backend)
				require.Empty(t, change.placement.Attempt)
				require.NotNil(t, change.lifecycle)
				require.False(t, change.lifecycle.retired)
				require.Equal(t, id2, change.lifecycle.id)
				return
			}
			require.True(t, change.placement.Conflict, "detached spent/corrupt owner must stay held instead of reattaching Backend")
			require.True(t, change.placement.CanResolveUntrustedPositive("backend-a"))
			require.Empty(t, change.placement.Backend, "must not attach Backend on detached spent/corrupt owner")
		})
	}
}

func TestDetachedLiveOwnerWithCrossBackendAttemptDoesNotCorruptBinding(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440691"
	id1 := requireLifecycleID(t, "9981")
	op2 := requireOperationID(t, "9982")
	id2 := lifecycleIDFromOperation(t, op2)
	req := testBackendRequestSnapshot(t)

	for _, mode := range []string{"unknown-provision", "complete-retention"} {
		t.Run(mode, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              "tenant-a",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
			}}, nil, nil, nil)
			requireDeleteRecord(t, s, lease)
			require.True(t, s.lifecycleCache[lease].usable())
			require.Equal(t, "backend-a", s.lifecycleCache[lease].backend)

			// Start new attempt op2 on backend-b over the absent placement with detached backend-a capability.
			requireTypedAttempt(t, s, lease, "backend-b", op2)
			require.Empty(t, lifecycleBindingProblem(s.Lookup(lease), s.lifecycleCache[lease]))

			// Observe backend-b reporting Unknown-generation provision or complete retention.
			if mode == "unknown-provision" {
				f.projectFull(t, nil, nil, []backend.ProvisionInfo{{
					LeaseUUID:    lease,
					BackendName:  "backend-b",
					Tenant:       req.Tenant(),
					ProviderUUID: freshTestProviderUUID,
				}}, nil)
			} else {
				f.projectFull(t, nil, nil, nil, []backend.RetainedLease{{
					LeaseUUID: lease,
					Tenant:    req.Tenant(),
				}})
			}

			// Durable binding must stay intact (Backend == "", held, no lifecycleBindingProblem).
			got := s.Lookup(lease)
			require.Empty(t, got.Backend, "must not bind Backend=backend-b alongside detached c.backend=backend-a")
			require.True(t, got.CanResolveUntrustedPositive("backend-b"))
			require.Empty(t, lifecycleBindingProblem(got, s.lifecycleCache[lease]))

			// Reopen and observe exact Typed(id2) on backend-b -> must still promote cleanly!
			path := s.db.Path()
			require.NoError(t, s.Close())
			reopened, err := newStoreForTest(path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			require.NoError(t, configureBackendTopologyForTest(reopened, []string{"backend-a", "backend-b"}))
			require.Empty(t, lifecycleBindingProblem(reopened.Lookup(lease), reopened.lifecycleCache[lease]))

			rf := bindR5SweepFixture(t, reopened)
			rf.projectFull(t, nil, nil, []backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-b",
				Tenant:              req.Tenant(),
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id2.String()},
			}}, nil)
			require.Equal(t, StateConfirmed, reopened.Lookup(lease).State())
			require.Equal(t, "backend-b", reopened.Lookup(lease).Backend)
			require.Empty(t, reopened.Lookup(lease).Attempt)
			require.Equal(t, id2, reopened.CurrentLifecycle(lease).ID())
		})
	}
}

func TestDetachedOwnerComparedAndNotShadowedDuringCrossBackendAttempt(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440692"
	id1 := requireLifecycleID(t, "9983")
	wrongID := requireLifecycleID(t, "9984")
	op2 := requireOperationID(t, "9985")
	id2 := lifecycleIDFromOperation(t, op2)

	setupDetachedWithCrossAttempt := func(t *testing.T, withPrincipal bool) (*r5SweepFixture, *Store) {
		t.Helper()
		f := newR5SweepFixture(t)
		s := f.store
		row := backend.ProvisionInfo{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
		}
		if withPrincipal {
			row.Tenant = "tenant-a"
			row.ProviderUUID = freshTestProviderUUID
		}
		f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
		requireDeleteRecord(t, s, lease)
		requireTypedAttempt(t, s, lease, "backend-b", op2)
		return f, s
	}

	t.Run("solo-detached-contradiction-sets-unknown-owners", func(t *testing.T) {
		f, s := setupDetachedWithCrossAttempt(t, true)
		f.projectFull(t, []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "tenant-other",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: wrongID.String()},
		}}, nil, nil, nil)
		got := s.Lookup(lease)
		require.True(t, got.Conflict)
		require.True(t, got.ConflictOwnersUnknown, "contradiction from detached c.backend during cross-backend attempt must set ConflictOwnersUnknown")
		require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
	})

	t.Run("both-reporters-c-backend-not-shadowed-by-attempt", func(t *testing.T) {
		f, s := setupDetachedWithCrossAttempt(t, true)
		f.projectFull(t,
			[]backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              "tenant-other",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: wrongID.String()},
			}},
			nil,
			[]backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-b",
				Tenant:              "tenant-test",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id2.String()},
			}},
			nil,
		)
		got := s.Lookup(lease)
		require.True(t, got.Conflict)
		require.True(t, got.ConflictOwnersUnknown, "contradiction from detached c.backend alongside p.Attempt must not be shadowed")
		require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
	})

	t.Run("solo-detached-learns-tenant-and-retention-sets-hold", func(t *testing.T) {
		f, s := setupDetachedWithCrossAttempt(t, false)
		f.projectFull(t, nil, []backend.RetainedLease{{
			LeaseUUID: lease,
			Tenant:    "tenant-older",
		}}, nil, nil)
		got := s.Lookup(lease)
		require.True(t, got.Conflict)
		require.False(t, got.ConflictOwnersUnknown)
		require.True(t, got.untrustedPositive, "detached live owner retention alongside cross-backend attempt must preserve hold")
		require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
		require.Equal(t, "tenant-older", s.lifecycleCache[lease].localTenant, "detached tenantless owner must learn tenant during cross-backend attempt")
	})

	t.Run("second-sweep-detached-contradiction-on-existing-peer-conflict", func(t *testing.T) {
		f, s := setupDetachedWithCrossAttempt(t, true)
		// Sweep 1: clean matching report from backend-a establishes ordinary peer conflict [backend-a, backend-b].
		f.projectFull(t, []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "tenant-a",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
		}}, nil, nil, nil)
		require.True(t, s.Lookup(lease).Conflict)
		require.False(t, s.Lookup(lease).ConflictOwnersUnknown)

		// Sweep 2: backend-a now contradicts c -> must escalate ConflictOwnersUnknown.
		f.projectFull(t, []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "tenant-other",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
		}}, nil, nil, nil)
		require.True(t, s.Lookup(lease).ConflictOwnersUnknown, "subsequent contradiction from detached c.backend on existing peer conflict must escalate ConflictOwnersUnknown")
	})
}

func TestPrincipalLessConfirmedLegacyOwnerRecoversFromTransientHold(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440693"
	for _, kind := range []string{"legacy", "typed-omitted"} {
		t.Run(kind, func(t *testing.T) {
			f := newR5SweepFixture(t)
			s := f.store
			gen := &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationLegacy}
			if kind == "typed-omitted" {
				gen = &backend.LifecycleGenerationObservation{
					Kind: backend.LifecycleGenerationTyped,
					ID:   requireLifecycleID(t, "9986").String(),
				}
			}
			row := backend.ProvisionInfo{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				LifecycleGeneration: gen,
			}
			f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
			require.Equal(t, StateConfirmed, s.Lookup(lease).State())
			require.False(t, s.lifecycleCache[lease].principal.valid())
			require.False(t, s.Lookup(lease).attemptOperationID.Valid())

			// Transient untrusted observation places a reversible hold.
			sweep, err := f.reconciler.BeginSweep()
			require.NoError(t, err)
			require.NoError(t, sweep.RecordUntrusted("backend-a", []string{lease}))
			require.NoError(t, sweep.SealInventory())
			_, err = sweep.Project()
			require.NoError(t, err)
			sweep.End()
			require.True(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))

			// Unknown generation must NOT lift the hold.
			f.projectFull(t, []backend.ProvisionInfo{{
				LeaseUUID:   lease,
				BackendName: "backend-a",
			}}, nil, nil, nil)
			require.Equal(t, StateUnusable, s.Lookup(lease).State())
			require.True(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))

			// Clean explicit-generation omitted-principal provision DOES recover the hold.
			f.projectFull(t, []backend.ProvisionInfo{row}, nil, nil, nil)
			require.Equal(t, StateConfirmed, s.Lookup(lease).State())
			require.Equal(t, "backend-a", s.Lookup(lease).Backend)
			res, err := s.reserveRestoreSource(lease)
			require.NoError(t, err)
			s.releaseRestoreSource(res)
		})
	}
}

func TestPartialSweepSoleRetentionPinsHeldLiveIncumbentWithAttempt(t *testing.T) {
	const (
		lease    = "550e8400-e29b-41d4-a716-446655440694"
		rotating = "550e8400-e29b-41d4-a716-446655440695"
	)
	f := newR5SweepFixture(t)
	s := f.store
	pinA := testBackendStorageID("backend-a")
	pinB := testBackendStorageID("backend-b")

	// Seed confirmed live tenant-bound owner on backend-a, then start same-backend attempt op2.
	op1 := requireOperationID(t, "9990")
	attempt1 := requireTypedAttempt(t, s, lease, "backend-a", op1)
	applied, err := confirmAttemptForTest(s, attempt1)
	require.NoError(t, err)
	require.True(t, applied)

	op2 := requireOperationID(t, "9991")
	requireTypedAttempt(t, s, lease, "backend-a", op2)

	// Place a reversible observation hold on lease.
	holdSweep, err := f.reconciler.BeginSweep()
	require.NoError(t, err)
	require.NoError(t, holdSweep.RecordUntrusted("backend-a", []string{lease}))
	require.NoError(t, holdSweep.SealInventory())
	_, err = holdSweep.Project()
	require.NoError(t, err)
	holdSweep.End()
	require.True(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))

	// Partial sweep (!complete due to unrelated overlapping lease `rotating`),
	// yet sole trusted retention report for `lease` on backend-a.
	sweep, err := f.reconciler.BeginSweep()
	require.NoError(t, err)
	require.NoError(t, sweep.RecordProvision("backend-a", pinA, []backend.ProvisionInfo{{LeaseUUID: rotating, BackendName: "backend-a"}}))
	require.NoError(t, sweep.RecordRetention("backend-a", pinA, []string{rotating, lease}))
	require.NoError(t, sweep.RecordProvision("backend-b", pinB, nil))
	require.NoError(t, sweep.RecordRetention("backend-b", pinB, nil))
	require.NoError(t, sweep.SealInventory())
	projected, err := sweep.Project()
	require.NoError(t, err)
	require.False(t, projected.Complete())
	sweep.End()

	// Hold clears, incumbent quarantines, AND localStorage pin is preserved atomically.
	require.Equal(t, StateConfirmed, s.Lookup(lease).State())
	require.Equal(t, "backend-a", s.Lookup(lease).Attempt)
	require.True(t, s.lifecycleCache[lease].quarantined)
	require.Equal(t, pinA, s.lifecycleCache[lease].localStorage, "partial-sweep sole retention must pin localStorage when quarantining held incumbent")

	// Refusing op2 and running a complete retention sweep keeps original storage restorable.
	refused, err := refuseOperationForTest(s, lease, "backend-a", op2)
	require.NoError(t, err)
	require.True(t, refused)
	f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease}}, nil, nil)
	res, err := s.reserveRestoreSource(lease)
	require.NoError(t, err, "original storage must remain restorable after partial-sweep sole retention + attempt refusal")
	s.releaseRestoreSource(res)
}

func TestUnheldQuarantinedAttemptRejectsMismatchedAndLegacyGenerations(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440696"
	req := testBackendRequestSnapshot(t)
	op := requireOperationID(t, "9992")
	attemptID := lifecycleIDFromOperation(t, op)
	otherID := requireLifecycleID(t, "9993")
	pin := testBackendStorageID("backend-a")

	for _, genKind := range []string{"typed-mismatch", "legacy"} {
		for _, mode := range []string{"idle", "in-flight"} {
			t.Run(genKind+"/"+mode, func(t *testing.T) {
				gen := LifecycleObservation{Kind: LifecycleObservationLegacy}
				if genKind == "typed-mismatch" {
					gen = LifecycleObservation{Kind: LifecycleObservationTyped, ID: otherID}
				}
				prot := inventoryWritable
				if mode == "in-flight" {
					prot = inventoryOperationActive
				}
				in := inventoryInput{
					owner: inventoryOwner{
						lease:        lease,
						providerUUID: freshTestProviderUUID,
						record: Placement{
							Attempt:                "backend-a",
							attemptOperationID:     op,
							attemptRequestSnapshot: req,
							revision:               5,
						},
						capability: lifecycleCapability{
							quarantined:    true,
							attemptBackend: "backend-a",
							attemptID:      attemptID,
						},
						exists:        true,
						hasCapability: true,
					},
					report: inventoryReport{
						kind:       provisionReport,
						name:       "backend-a",
						reporters:  []string{"backend-a"},
						sole:       true,
						generation: gen,
						principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: req.ProviderUUID()},
						storageID:  pin,
					},
					observed:   true,
					only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
					protection: prot,
					complete:   true,
					now:        time.Unix(1700000000, 0),
				}
				if mode == "in-flight" {
					unresolved, ok := in.decide().(inventoryUnresolved)
					require.True(t, ok, "in-flight unheld markerQuarantined mismatch must defer dispute, got %T", in.decide())
					require.True(t, unresolved.dispute.active(), "must record durable inventoryDispute to block confirmClaimedAttempt")
					require.Equal(t, []string{"backend-a"}, unresolved.dispute.Backends)
					return
				}
				change, ok := in.decide().(*inventoryChange)
				require.True(t, ok, "idle unheld markerQuarantined mismatch must contradict, got %T", in.decide())
				require.True(t, change.placement.ConflictOwnersUnknown)
				require.Empty(t, change.placement.Backend)
			})
		}
	}
}

func TestWithdrawnHeldLiveOwnerDoesNotStallSiblingsOnRetentionOrTruncatedProvision(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440697"
	id := requireLifecycleID(t, "9994")
	pin := testBackendStorageID("backend-a")
	owner := inventoryOwner{
		lease:        lease,
		providerUUID: freshTestProviderUUID,
		record: Placement{
			Backend:           "backend-a",
			Conflict:          true,
			untrustedPositive: true,
			ConflictBackends:  []string{"backend-a"},
			revision:          14,
		},
		capability: lifecycleCapability{
			backend:     "backend-a",
			id:          id,
			quarantined: true,
			principal:   runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
		},
		exists:        true,
		hasCapability: true,
	}

	for _, tc := range []struct {
		name     string
		report   inventoryReport
		only     inventoryPositiveObservation
		complete bool
	}{
		{
			name: "complete-retention",
			report: inventoryReport{
				kind:      retentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				sole:      true,
				principal: runtimePrincipal{tenant: "tenant-a"},
				storageID: pin,
			},
			only:     inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			complete: true,
		},
		{
			name: "partial-retention",
			report: inventoryReport{
				kind:      retentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				sole:      true,
				principal: runtimePrincipal{tenant: "tenant-a"},
				storageID: pin,
			},
			only:     inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			complete: false,
		},
		{
			name: "truncated-principal-provision",
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id},
				principal:  runtimePrincipal{tenant: "tenant-a"},
				storageID:  pin,
			},
			only:     inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			complete: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := inventoryInput{
				owner:      owner,
				report:     tc.report,
				observed:   true,
				only:       tc.only,
				protection: inventoryOperationActive,
				complete:   tc.complete,
				now:        time.Unix(1700000000, 0),
			}
			fenced, ok := in.decide().(inventoryFenced)
			require.True(t, ok, "already-withdrawn held live owner on %s must stay inventoryFenced so siblings progress, got %T", tc.name, in.decide())
			require.False(t, fenced.dispute.active())
			require.False(t, fenced.retained)
		})
	}
}

func TestConflictedAttemptDoesNotStallSiblingAdmission(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-446655440698"
	const sibling = "550e8400-e29b-41d4-a716-446655440699"
	req := testBackendRequestSnapshot(t)
	op2 := requireOperationID(t, "9995")
	id2 := lifecycleIDFromOperation(t, op2)
	pinA := testBackendStorageID("backend-a")

	t.Run("idle-ownerPending-peer-conflict-returns-identifiedAttempt", func(t *testing.T) {
		in := inventoryInput{
			owner: inventoryOwner{
				lease:        lease,
				providerUUID: freshTestProviderUUID,
				record: Placement{
					Backend:                "backend-a",
					Attempt:                "backend-a",
					Conflict:               true,
					ConflictBackends:       []string{"backend-a", "backend-b"},
					attemptOperationID:     op2,
					attemptOperationKind:   1,
					attemptRequestSnapshot: req,
					attemptCallbackPair:    testCallbackPair(op2),
					revision:               9,
				},
				capability: lifecycleCapability{
					backend:        "backend-a",
					quarantined:    true,
					localStorage:   pinA,
					attemptBackend: "backend-a",
					attemptID:      id2,
				},
				exists:        true,
				hasCapability: true,
			},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2},
				principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID},
				storageID:  pinA,
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryWritable,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}
		unresolved, ok := in.decide().(inventoryUnresolved)
		require.True(t, ok, "expected inventoryUnresolved, got %T", in.decide())
		require.Equal(t, identifiedAttempt, unresolved.barrier, "idle conflicted ownerPending must stay lease-scoped instead of stalling siblings")
	})

	t.Run("active-registry-unknown-owners-returns-identifiedAttempt", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			report inventoryReport
			only   inventoryPositiveObservation
		}{
			{
				name: "exact-provision",
				report: inventoryReport{
					kind:       provisionReport,
					name:       "backend-a",
					reporters:  []string{"backend-a"},
					sole:       true,
					generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2},
					principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID},
					storageID:  pinA,
				},
				only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			},
			{
				name: "wrong-tenant-provision",
				report: inventoryReport{
					kind:       provisionReport,
					name:       "backend-a",
					reporters:  []string{"backend-a"},
					sole:       true,
					generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2},
					principal:  runtimePrincipal{tenant: "tenant-other", providerUUID: freshTestProviderUUID},
					storageID:  pinA,
				},
				only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			},
			{
				name: "retention",
				report: inventoryReport{
					kind:      retentionReport,
					name:      "backend-a",
					reporters: []string{"backend-a"},
					sole:      true,
					principal: runtimePrincipal{tenant: req.Tenant()},
					storageID: pinA,
				},
				only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				in := inventoryInput{
					owner: inventoryOwner{
						lease:        lease,
						providerUUID: freshTestProviderUUID,
						record: Placement{
							Attempt:                "backend-a",
							Conflict:               true,
							ConflictOwnersUnknown:  true,
							ConflictBackends:       []string{"backend-a"},
							attemptOperationID:     op2,
							attemptOperationKind:   1,
							attemptRequestSnapshot: req,
							attemptCallbackPair:    testCallbackPair(op2),
							revision:               9,
						},
						capability: lifecycleCapability{
							attemptBackend: "backend-a",
							attemptID:      id2,
						},
						exists:        true,
						hasCapability: true,
					},
					report:     tc.report,
					observed:   true,
					only:       tc.only,
					protection: inventoryOperationActive,
					complete:   true,
					now:        time.Unix(1700000000, 0),
				}
				decision := in.decide()
				if tc.name == "retention" {
					change, ok := decision.(*inventoryChange)
					require.True(t, ok, "expected *inventoryChange for retention on conflicted attempt, got %T", decision)
					require.Equal(t, identifiedAttempt, change.keepPositive, "active Registry unknown-owner conflict retention must keep lease-scoped barrier without stalling siblings")
					return
				}
				unresolved, ok := decision.(inventoryUnresolved)
				require.True(t, ok, "expected inventoryUnresolved, got %T", decision)
				require.Equal(t, identifiedAttempt, unresolved.barrier, "active Registry unknown-owner conflict must not stall siblings")
			})
		}
	})

	t.Run("end-to-end-sibling-admission-progresses", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		f.projectFull(t, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: req.Tenant()}}, nil, nil)
		requireTypedAttempt(t, s, lease, "backend-a", op2)
		// Enter permanent 2-peer conflict on the quarantined attempt.
		f.projectFull(t, nil, nil, nil, []backend.RetainedLease{{LeaseUUID: lease, Tenant: req.Tenant()}})
		require.True(t, s.Lookup(lease).Conflict)
		require.False(t, s.Lookup(lease).CanResolveUntrustedPositive("backend-a"))

		// Idle sweep with backend-a reporting exact Typed(op2) and healthy sibling on backend-b.
		sweep, err := f.reconciler.BeginSweep()
		require.NoError(t, err)
		defer sweep.End()
		require.NoError(t, sweep.RecordProvision("backend-a", testBackendStorageID("backend-a"), []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              req.Tenant(),
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id2.String()},
		}}))
		require.NoError(t, sweep.RecordRetention("backend-a", testBackendStorageID("backend-a"), nil))
		require.NoError(t, sweep.RecordProvision("backend-b", testBackendStorageID("backend-b"), []backend.ProvisionInfo{{
			LeaseUUID:    sibling,
			BackendName:  "backend-b",
			Tenant:       "tenant-sib",
			ProviderUUID: freshTestProviderUUID,
		}}))
		require.NoError(t, sweep.RecordRetention("backend-b", testBackendStorageID("backend-b"), nil))
		require.NoError(t, sweep.SealInventory())
		projected, err := sweep.Project()
		require.NoError(t, err)

		require.True(t, projected.AdmissionBaseline().Valid(), "conflicted quarantined attempt must not stall sibling admission baseline")
		require.False(t, s.inventoryRecoveryRequired)
		require.NotEmpty(t, s.unprojectedPositives[lease], "lease-scoped positive barrier must stay installed")
	})
}

func TestCorruptPlacementNotRepairedByQuarantinedOrRetentionOrUnknown(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-44665544069a"
	id := requireLifecycleID(t, "9996")
	pinA := testBackendStorageID("backend-a")

	for _, tc := range []struct {
		name   string
		cap    lifecycleCapability
		report inventoryReport
	}{
		{
			name: "pinned-retention-on-retention-report",
			cap: lifecycleCapability{
				backend:      "backend-a",
				id:           id,
				quarantined:  true,
				localStorage: pinA,
				principal:    runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
			},
			report: inventoryReport{
				kind:      retentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				sole:      true,
				storageID: pinA,
			},
		},
		{
			name: "pinned-retention-on-provision-report",
			cap: lifecycleCapability{
				backend:      "backend-a",
				id:           id,
				quarantined:  true,
				localStorage: pinA,
				principal:    runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
			},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id},
				principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
				storageID:  pinA,
			},
		},
		{
			name: "withdrawn-persisted-on-provision-report",
			cap: lifecycleCapability{
				backend:     "backend-a",
				id:          id,
				quarantined: true,
			},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id},
				storageID:  pinA,
			},
		},
		{
			name: "usable-live-on-retention-report",
			cap: lifecycleCapability{
				backend:   "backend-a",
				id:        id,
				principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
			},
			report: inventoryReport{
				kind:      retentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				sole:      true,
				principal: runtimePrincipal{tenant: "tenant-a"},
				storageID: pinA,
			},
		},
		{
			name: "usable-live-on-unknown-provision",
			cap: lifecycleCapability{
				backend:   "backend-a",
				id:        id,
				principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
			},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationUnknown},
				principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
				storageID:  pinA,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := inventoryInput{
				owner: inventoryOwner{
					lease:         lease,
					providerUUID:  freshTestProviderUUID,
					record:        Placement{unusable: true, revision: 4},
					capability:    tc.cap,
					exists:        true,
					hasCapability: true,
				},
				report:     tc.report,
				observed:   true,
				protection: inventoryWritable,
				complete:   true,
				now:        time.Unix(1700000000, 0),
			}
			change, ok := in.decide().(*inventoryChange)
			require.True(t, ok, "expected *inventoryChange, got %T", in.decide())
			require.Equal(t, StateUnusable, change.placement.State())
			require.True(t, change.placement.Conflict)
			require.False(t, change.retained)
		})
	}

	t.Run("retain-defensively-refuses-unusable-record", func(t *testing.T) {
		owner := inventoryOwner{
			lease:        lease,
			providerUUID: freshTestProviderUUID,
			record:       Placement{unusable: true, revision: 4},
			capability: lifecycleCapability{
				backend:      "backend-a",
				id:           id,
				quarantined:  true,
				localStorage: pinA,
			},
			exists:        true,
			hasCapability: true,
		}
		assessed := owner.assess(inventoryReport{
			kind:      retentionReport,
			name:      "backend-a",
			reporters: []string{"backend-a"},
			sole:      true,
			storageID: pinA,
		}, "")
		change := owner.retain(assessed, true, Placement{Backend: "backend-a"})
		require.False(t, change.retained)
	})
}

func TestMultiReporterInspectsAttemptAndUnownedHoldContradictions(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-44665544069b"
	id1 := requireLifecycleID(t, "9997")
	wrongID := requireLifecycleID(t, "9998")
	op2 := requireOperationID(t, "9999")

	setupDetachedWithCrossAttempt := func(t *testing.T) (*r5SweepFixture, *Store) {
		t.Helper()
		f := newR5SweepFixture(t)
		s := f.store
		f.projectFull(t, []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			Tenant:              "tenant-a",
			ProviderUUID:        freshTestProviderUUID,
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
		}}, nil, nil, nil)
		requireDeleteRecord(t, s, lease)
		requireTypedAttempt(t, s, lease, "backend-b", op2)
		return f, s
	}

	t.Run("attempt-contradiction-sets-unknown-owners-across-peer-retirement", func(t *testing.T) {
		f, s := setupDetachedWithCrossAttempt(t)
		f.projectFull(t,
			[]backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              "tenant-a",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
			}},
			nil,
			[]backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-b",
				Tenant:              "tenant-test",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: wrongID.String()},
			}},
			nil,
		)
		got := s.Lookup(lease)
		require.True(t, got.Conflict)
		require.True(t, got.ConflictOwnersUnknown, "attempt contradiction alongside clean detached c.backend must set ConflictOwnersUnknown")
		require.False(t, got.untrustedPositive)
	})

	t.Run("attempt-hold-preserved-alongside-clean-detached-owner", func(t *testing.T) {
		f, s := setupDetachedWithCrossAttempt(t)
		// backend-a reports clean id1; backend-b reports truncated principal (ownerRejected -> survivorHeld).
		f.projectFull(t,
			[]backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-a",
				Tenant:              "tenant-a",
				ProviderUUID:        freshTestProviderUUID,
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
			}},
			nil,
			[]backend.ProvisionInfo{{
				LeaseUUID:           lease,
				BackendName:         "backend-b",
				Tenant:              "tenant-test",
				LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: lifecycleIDFromOperation(t, op2).String()},
			}},
			nil,
		)
		got := s.Lookup(lease)
		require.True(t, got.Conflict)
		require.False(t, got.ConflictOwnersUnknown)
		require.True(t, got.untrustedPositive, "attempt observation hold alongside clean detached c.backend must set untrustedPositive")
	})

	t.Run("unowned-hold-foreign-provider-in-multi-reporter-sets-unknown-owners", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		// Sweep 1: unowned hold on backend-a.
		f.projectFull(t, []backend.ProvisionInfo{{
			LeaseUUID:           lease,
			BackendName:         "backend-a",
			LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationUnusable},
		}}, nil, nil, nil)
		require.Equal(t, "backend-a", s.Lookup(lease).unownedHoldReporter())

		// Sweep 2: multi-reporter [backend-a, backend-b] where backend-a reports foreign ProviderUUID.
		f.projectFull(t,
			[]backend.ProvisionInfo{{
				LeaseUUID:    lease,
				BackendName:  "backend-a",
				Tenant:       "tenant-a",
				ProviderUUID: "foreign-provider-uuid",
			}},
			nil,
			[]backend.ProvisionInfo{{
				LeaseUUID:    lease,
				BackendName:  "backend-b",
				Tenant:       "tenant-b",
				ProviderUUID: freshTestProviderUUID,
			}},
			nil,
		)
		got := s.Lookup(lease)
		require.True(t, got.Conflict)
		require.True(t, got.ConflictOwnersUnknown, "unowned hold reporter with foreign provider in multi-reporter sweep must set ConflictOwnersUnknown")
		require.False(t, got.untrustedPositive)
	})
}

func TestAnonymousPinnedIncumbentAttemptLiftsTransientHold(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-44665544069c"
	req := testBackendRequestSnapshot(t)
	op2 := requireOperationID(t, "10001")
	id2 := lifecycleIDFromOperation(t, op2)
	pinA := testBackendStorageID("backend-a")
	wrongPin := testBackendStorageID("backend-b")

	makeInput := func(storageID backendidentity.ID) inventoryInput {
		return inventoryInput{
			owner: inventoryOwner{
				lease:        lease,
				providerUUID: freshTestProviderUUID,
				record: Placement{
					Backend:                "backend-a",
					Attempt:                "backend-a",
					Conflict:               true,
					untrustedPositive:      true,
					ConflictBackends:       []string{"backend-a"},
					attemptOperationID:     op2,
					attemptOperationKind:   1,
					attemptRequestSnapshot: req,
					attemptCallbackPair:    testCallbackPair(op2),
					revision:               7,
				},
				capability: lifecycleCapability{
					quarantined:    true,
					localStorage:   pinA,
					attemptBackend: "backend-a",
					attemptID:      id2,
				},
				exists:        true,
				hasCapability: true,
			},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2},
				principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID},
				storageID:  storageID,
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryWritable,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}
	}

	change, ok := makeInput(pinA).decide().(*inventoryChange)
	require.True(t, ok, "matching storage pin + exact Typed(op2) must lift transient hold on anonymous pinned incumbent attempt")
	require.False(t, change.placement.Conflict)
	require.Equal(t, "backend-a", change.placement.Attempt)
	require.Equal(t, identifiedAttempt, change.keepPositive)

	unresolved, ok := makeInput(backendidentity.ID{}).decide().(inventoryUnresolved)
	require.True(t, ok, "unverified storage pin must not lift transient hold")
	require.Equal(t, identifiedAttempt, unresolved.barrier)

	wrongChange, ok := makeInput(wrongPin).decide().(*inventoryChange)
	require.True(t, ok, "mismatched storage pin must escalate to ConflictOwnersUnknown")
	require.True(t, wrongChange.placement.ConflictOwnersUnknown)
}

func TestDetachedOwnerSurvivesCompetingPeerOverlap(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-44665544069d"
	id1 := requireLifecycleID(t, "10002")
	f := newR5SweepFixture(t)
	s := f.store

	f.projectFull(t, []backend.ProvisionInfo{{
		LeaseUUID:           lease,
		BackendName:         "backend-a",
		Tenant:              "tenant-a",
		ProviderUUID:        freshTestProviderUUID,
		LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id1.String()},
	}}, nil, nil, nil)
	requireDeleteRecord(t, s, lease)
	require.True(t, s.lifecycleCache[lease].usable())

	// Competing peer backend-b reports an overlap (both provision and retention) while backend-a is absent.
	f.projectFull(t, nil, nil,
		[]backend.ProvisionInfo{{
			LeaseUUID:    lease,
			BackendName:  "backend-b",
			Tenant:       "tenant-b",
			ProviderUUID: freshTestProviderUUID,
		}},
		[]backend.RetainedLease{{
			LeaseUUID: lease,
			Tenant:    "tenant-b",
		}},
	)
	got := s.Lookup(lease)
	require.True(t, got.Conflict)
	require.False(t, got.ConflictOwnersUnknown, "competing peer overlap must not destroy intact detached owner")
	require.Equal(t, []string{"backend-a", "backend-b"}, got.ConflictBackends)
	require.True(t, s.lifecycleCache[lease].usable(), "detached owner lifecycle authority must remain intact")
}

func TestAlreadyCoveredMultiReporterDoesNotRefuteCommittedConflict(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-44665544069e"
	baseOwner := inventoryOwner{
		lease:        lease,
		providerUUID: freshTestProviderUUID,
		record: Placement{
			Backend:               "backend-a",
			Conflict:              true,
			ConflictOwnersUnknown: true,
			ConflictBackends:      []string{"backend-a", "backend-b"},
			revision:              11,
		},
		capability:    lifecycleCapability{backend: "backend-a", quarantined: true},
		exists:        true,
		hasCapability: true,
	}

	covered := inventoryInput{
		owner:      baseOwner,
		report:     inventoryReport{kind: multipleReporters, reporters: []string{"backend-a", "backend-b"}},
		observed:   true,
		protection: inventorySuperseded,
		complete:   true,
		now:        time.Unix(1700000000, 0),
	}
	fenced, ok := covered.decide().(inventoryFenced)
	require.True(t, ok, "already-covered multi-reporter on committed ConflictOwnersUnknown must return inventoryFenced, got %T", covered.decide())
	require.False(t, fenced.dispute.active())

	newPeer := inventoryInput{
		owner:      baseOwner,
		report:     inventoryReport{kind: multipleReporters, reporters: []string{"backend-a", "backend-b", "backend-c"}},
		observed:   true,
		protection: inventorySuperseded,
		complete:   true,
		now:        time.Unix(1700000000, 0),
	}
	unresolved, ok := newPeer.decide().(inventoryUnresolved)
	require.True(t, ok, "multi-reporter adding a new third peer must still refute, got %T", newPeer.decide())
	require.Equal(t, unaccountedPositive, unresolved.barrier)
}

func TestActiveOpPeerConflictRetentionAndRejectedPreserveSurvivorWithoutStall(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-44665544069f"
	req := testBackendRequestSnapshot(t)
	id1 := requireLifecycleID(t, "10003")
	op2 := requireOperationID(t, "10004")
	id2 := lifecycleIDFromOperation(t, op2)
	pinA := testBackendStorageID("backend-a")

	t.Run("confirmed-peer-conflict-retention-and-rejected-preserve-survivor", func(t *testing.T) {
		owner := inventoryOwner{
			lease:        lease,
			providerUUID: freshTestProviderUUID,
			record: Placement{
				Backend:          "backend-a",
				Conflict:         true,
				ConflictBackends: []string{"backend-a", "backend-b"},
				revision:         12,
			},
			capability: lifecycleCapability{
				backend:   "backend-a",
				id:        id1,
				principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
			},
			exists:        true,
			hasCapability: true,
		}
		retChange, ok := (inventoryInput{
			owner: owner,
			report: inventoryReport{
				kind:      retentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				sole:      true,
				principal: runtimePrincipal{tenant: "tenant-a"},
				storageID: pinA,
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			protection: inventoryOperationActive,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}).decide().(*inventoryChange)
		require.True(t, ok, "2-backend conflict retention under inventoryOperationActive must commit preserveSurvivor")
		require.True(t, retChange.placement.Conflict)
		require.NotNil(t, retChange.lifecycle)
		require.True(t, retChange.lifecycle.quarantined)
		require.Equal(t, pinA, retChange.lifecycle.localStorage)

		rejChange, ok := (inventoryInput{
			owner: owner,
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1},
				principal:  runtimePrincipal{tenant: "tenant-a"},
				storageID:  pinA,
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryOperationActive,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}).decide().(*inventoryChange)
		require.True(t, ok, "2-backend conflict partial principal under inventoryOperationActive must persist survivor hold")
		require.True(t, rejChange.placement.Conflict)
		require.True(t, rejChange.placement.untrustedPositive)
	})

	t.Run("attempt-peer-conflict-neutral-retention-and-rejected-stay-lease-scoped", func(t *testing.T) {
		owner := inventoryOwner{
			lease:        lease,
			providerUUID: freshTestProviderUUID,
			record: Placement{
				Backend:                "backend-a",
				Attempt:                "backend-a",
				Conflict:               true,
				ConflictBackends:       []string{"backend-a", "backend-b"},
				attemptOperationID:     op2,
				attemptOperationKind:   1,
				attemptRequestSnapshot: req,
				attemptCallbackPair:    testCallbackPair(op2),
				revision:               12,
			},
			capability: lifecycleCapability{
				backend:        "backend-a",
				id:             id1,
				principal:      runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID},
				attemptBackend: "backend-a",
				attemptID:      id2,
			},
			exists:        true,
			hasCapability: true,
		}
		// Neutral old-incumbent provision stays lease-scoped via identifiedAttempt.
		neutralRes, ok := (inventoryInput{
			owner: owner,
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1},
				principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID},
				storageID:  pinA,
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryOperationActive,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}).decide().(inventoryUnresolved)
		require.True(t, ok)
		require.Equal(t, identifiedAttempt, neutralRes.barrier)

		// Retention and rejected provision commit preserveSurvivor with keepPositive=identifiedAttempt.
		retChange, ok := (inventoryInput{
			owner: owner,
			report: inventoryReport{
				kind:      retentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				sole:      true,
				principal: runtimePrincipal{tenant: req.Tenant()},
				storageID: pinA,
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			protection: inventoryOperationActive,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}).decide().(*inventoryChange)
		require.True(t, ok)
		require.Equal(t, identifiedAttempt, retChange.keepPositive)
		require.NotNil(t, retChange.lifecycle)
		require.True(t, retChange.lifecycle.quarantined)
		require.Equal(t, pinA, retChange.lifecycle.localStorage)

		rejChange, ok := (inventoryInput{
			owner: owner,
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2},
				principal:  runtimePrincipal{tenant: req.Tenant()},
				storageID:  pinA,
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryOperationActive,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}).decide().(*inventoryChange)
		require.True(t, ok)
		require.Equal(t, identifiedAttempt, rejChange.keepPositive)
		require.True(t, rejChange.placement.untrustedPositive)
	})
}

func TestActiveOpHeldAndQuarantinedOwnersDoNotStallSiblings(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-4466554406a0"
	id := requireLifecycleID(t, "10005")
	pinA := testBackendStorageID("backend-a")

	t.Run("held-live-and-unconflicted-live-complete-retention-stay-lease-scoped", func(t *testing.T) {
		for _, held := range []bool{false, true} {
			rec := Placement{Backend: "backend-a", revision: 10}
			if held {
				rec.Conflict, rec.untrustedPositive, rec.ConflictBackends = true, true, []string{"backend-a"}
			}
			in := inventoryInput{
				owner: inventoryOwner{
					lease:        lease,
					providerUUID: freshTestProviderUUID,
					record:       rec,
					capability: lifecycleCapability{
						backend:   "backend-a",
						id:        id,
						principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
					},
					exists:        true,
					hasCapability: true,
				},
				report: inventoryReport{
					kind:      retentionReport,
					name:      "backend-a",
					reporters: []string{"backend-a"},
					sole:      true,
					principal: runtimePrincipal{tenant: "tenant-a"},
					storageID: pinA,
				},
				observed:   true,
				only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
				protection: inventoryOperationActive,
				complete:   true,
				now:        time.Unix(1700000000, 0),
			}
			unresolved, ok := in.decide().(inventoryUnresolved)
			require.True(t, ok)
			require.Equal(t, identifiedAttempt, unresolved.barrier, "complete retention on held=%v live owner under inventoryOperationActive must not stall siblings", held)
		}
	})

	t.Run("held-pinned-and-anonymous-storage-local-retention-are-represented", func(t *testing.T) {
		for _, cap := range []lifecycleCapability{
			{backend: "backend-a", id: id, quarantined: true, localStorage: pinA, principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID}},
			{quarantined: true, localStorage: pinA, localTenant: "tenant-a"},
		} {
			in := inventoryInput{
				owner: inventoryOwner{
					lease:        lease,
					providerUUID: freshTestProviderUUID,
					record: Placement{
						Backend:           "backend-a",
						Conflict:          true,
						untrustedPositive: true,
						ConflictBackends:  []string{"backend-a"},
						revision:          10,
					},
					capability:    cap,
					exists:        true,
					hasCapability: true,
				},
				report: inventoryReport{
					kind:      retentionReport,
					name:      "backend-a",
					reporters: []string{"backend-a"},
					sole:      true,
					principal: runtimePrincipal{tenant: "tenant-a"},
					storageID: pinA,
				},
				observed:   true,
				only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
				protection: inventoryOperationActive,
				complete:   true,
				now:        time.Unix(1700000000, 0),
			}
			fenced, ok := in.decide().(inventoryFenced)
			require.True(t, ok, "held pinned/storage-local owner on complete retention must return inventoryFenced, got %T", in.decide())
			require.False(t, fenced.retained)
		}
	})

	t.Run("unconflicted-withdrawn-owner-partial-principal-commits-hold", func(t *testing.T) {
		in := inventoryInput{
			owner: inventoryOwner{
				lease:        lease,
				providerUUID: freshTestProviderUUID,
				record:       Placement{Backend: "backend-a", revision: 10},
				capability: lifecycleCapability{
					backend:     "backend-a",
					id:          id,
					quarantined: true,
					principal:   runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
				},
				exists:        true,
				hasCapability: true,
			},
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a"},
				sole:       true,
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id},
				principal:  runtimePrincipal{tenant: "tenant-a"},
				storageID:  pinA,
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryOperationActive,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}
		change, ok := in.decide().(*inventoryChange)
		require.True(t, ok, "unconflicted withdrawn owner on truncated principal must commit reversible hold, got %T", in.decide())
		require.True(t, change.placement.CanResolveUntrustedPositive("backend-a"))
	})

	t.Run("invalid-utf8-tenant-in-comparePrincipal-is-ownerRejected", func(t *testing.T) {
		owner := inventoryOwner{
			lease:        lease,
			providerUUID: freshTestProviderUUID,
			record:       Placement{Backend: "backend-a", revision: 10},
			capability: lifecycleCapability{
				backend:   "backend-a",
				id:        id,
				principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
			},
			exists:        true,
			hasCapability: true,
		}
		assessed := owner.assess(inventoryReport{
			kind:       provisionReport,
			name:       "backend-a",
			reporters:  []string{"backend-a"},
			sole:       true,
			generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id},
			principal:  runtimePrincipal{tenant: string([]byte{0xff}), providerUUID: freshTestProviderUUID},
		}, "")
		require.Equal(t, ownerRejected, assessed.identity)
	})
}

func TestMultiBackendUntrustedPositiveConflictHandledAsPermanent(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-4466554406a1"
	id1 := requireLifecycleID(t, "10006")
	op2 := requireOperationID(t, "10007")
	id2 := lifecycleIDFromOperation(t, op2)
	req := testBackendRequestSnapshot(t)
	pinA := testBackendStorageID("backend-a")

	heldPeerOwner := inventoryOwner{
		lease:        lease,
		providerUUID: freshTestProviderUUID,
		record: Placement{
			Backend:           "backend-a",
			Conflict:          true,
			untrustedPositive: true,
			ConflictBackends:  []string{"backend-a", "backend-b"},
			revision:          12,
		},
		capability: lifecycleCapability{
			backend:   "backend-a",
			id:        id1,
			principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
		},
		exists:        true,
		hasCapability: true,
	}

	// Trigger A: repeating multi-reporter survivorHeld under inventoryClaimed/MaintenancePending
	// must NOT escalate to RequireConflict/ConflictOwnersUnknown.
	for _, prot := range []inventoryProtection{inventoryClaimed, inventoryMaintenancePending} {
		in := inventoryInput{
			owner: heldPeerOwner,
			report: inventoryReport{
				kind:       provisionReport,
				name:       "backend-a",
				reporters:  []string{"backend-a", "backend-b"},
				generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1},
				principal:  runtimePrincipal{tenant: "tenant-a"},
				storageID:  pinA,
			},
			observed:   true,
			protection: prot,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}
		fenced, ok := in.decide().(inventoryFenced)
		require.True(t, ok, "repeated held 2-backend conflict under prot=%v must stay inventoryFenced, got %T", prot, in.decide())
		require.False(t, fenced.dispute.active())
	}

	// Trigger B: clean multi-reporter or competing peer under inventorySuperseded must not stall siblings.
	for _, rep := range []inventoryReport{
		{
			kind:       provisionReport,
			name:       "backend-a",
			reporters:  []string{"backend-a", "backend-b"},
			generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1},
			principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
			storageID:  pinA,
		},
		{
			kind:      provisionReport,
			name:      "backend-b",
			reporters: []string{"backend-b"},
			sole:      true,
			principal: runtimePrincipal{tenant: "tenant-b", providerUUID: freshTestProviderUUID},
		},
	} {
		fenced, ok := (inventoryInput{
			owner:      heldPeerOwner,
			report:     rep,
			observed:   true,
			protection: inventorySuperseded,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}).decide().(inventoryFenced)
		require.True(t, ok, "covered multi-backend untrustedPositive conflict must stay inventoryFenced")
		require.False(t, fenced.dispute.active())
	}

	// Trigger C: multi-backend untrustedPositive conflict with Attempt keeps identifiedAttempt on retention.
	attemptOwner := heldPeerOwner
	attemptOwner.record.Attempt = "backend-a"
	attemptOwner.record.attemptOperationID = op2
	attemptOwner.record.attemptOperationKind = 1
	attemptOwner.record.attemptRequestSnapshot = req
	attemptOwner.record.attemptCallbackPair = testCallbackPair(op2)
	attemptOwner.capability.principal = runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID}
	attemptOwner.capability.attemptBackend = "backend-a"
	attemptOwner.capability.attemptID = id2
	change, ok := (inventoryInput{
		owner: attemptOwner,
		report: inventoryReport{
			kind:      retentionReport,
			name:      "backend-a",
			reporters: []string{"backend-a"},
			sole:      true,
			principal: runtimePrincipal{tenant: req.Tenant()},
			storageID: pinA,
		},
		observed:   true,
		only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
		protection: inventoryWritable,
		complete:   true,
		now:        time.Unix(1700000000, 0),
	}).decide().(*inventoryChange)
	require.True(t, ok)
	require.Equal(t, identifiedAttempt, change.keepPositive)
}

func TestAnonymousRetentionDuringCrossTenantAttemptDoesNotPinOlderTenant(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-4466554406a2"
	id1 := requireLifecycleID(t, "10008")
	op2 := requireOperationID(t, "10009")
	id2 := lifecycleIDFromOperation(t, op2)
	req := testBackendRequestSnapshot(t) // tenant-test
	pinA := testBackendStorageID("backend-a")

	runCase := func(oldTenant string) *inventoryChange {
		in := inventoryInput{
			owner: inventoryOwner{
				lease:        lease,
				providerUUID: freshTestProviderUUID,
				record: Placement{
					Backend:                "backend-a",
					Attempt:                "backend-a",
					attemptOperationID:     op2,
					attemptOperationKind:   1,
					attemptRequestSnapshot: req,
					attemptCallbackPair:    testCallbackPair(op2),
					revision:               8,
				},
				capability: lifecycleCapability{
					backend:        "backend-a",
					id:             id1,
					localTenant:    oldTenant,
					attemptBackend: "backend-a",
					attemptID:      id2,
				},
				exists:        true,
				hasCapability: true,
			},
			report: inventoryReport{
				kind:      retentionReport,
				name:      "backend-a",
				reporters: []string{"backend-a"},
				sole:      true,
				storageID: pinA,
			},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			protection: inventoryWritable,
			complete:   true,
			now:        time.Unix(1700000000, 0),
		}
		change, ok := in.decide().(*inventoryChange)
		require.True(t, ok)
		require.NotNil(t, change.lifecycle)
		return change
	}

	cross := runCase("tenant-old")
	require.True(t, cross.lifecycle.quarantined)
	require.False(t, cross.lifecycle.localStorage.Valid(), "anonymous retention during cross-tenant attempt must not pin storage onto older tenant")

	same := runCase(req.Tenant())
	require.True(t, same.lifecycle.quarantined)
	require.Equal(t, pinA, same.lifecycle.localStorage, "same-tenant attempt may still pin storage on sole anonymous retention")
}

func TestDamagedPlacementRepairRequiresSoleReporterAndPrincipalReaffirmation(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-4466554406a3"
	id := requireLifecycleID(t, "10010")
	pinA := testBackendStorageID("backend-a")
	owner := inventoryOwner{
		lease:        lease,
		providerUUID: freshTestProviderUUID,
		record:       Placement{unusable: true, revision: 6},
		capability: lifecycleCapability{
			backend:   "backend-a",
			id:        id,
			principal: runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
		},
		exists:        true,
		hasCapability: true,
	}

	// Partial sweep (!sole) must preserve unusable without repairing.
	_, ok := (inventoryInput{
		owner: owner,
		report: inventoryReport{
			kind:       provisionReport,
			name:       "backend-a",
			reporters:  []string{"backend-a"},
			sole:       false,
			generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id},
			principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
			storageID:  pinA,
		},
		observed:   true,
		protection: inventoryWritable,
		complete:   false,
		now:        time.Unix(1700000000, 0),
	}).decide().(inventoryPreserved)
	require.True(t, ok, "non-sole sweep must not repair damaged placement")

	// Sole sweep with omitted principal must preserve unusable when c.principal is valid.
	_, ok = (inventoryInput{
		owner: owner,
		report: inventoryReport{
			kind:       provisionReport,
			name:       "backend-a",
			reporters:  []string{"backend-a"},
			sole:       true,
			generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id},
			storageID:  pinA,
		},
		observed:   true,
		protection: inventoryWritable,
		complete:   true,
		now:        time.Unix(1700000000, 0),
	}).decide().(inventoryPreserved)
	require.True(t, ok, "omitted principal must not repair principal-bound damaged placement")

	// Sole sweep with exact generation + matching principal repairs cleanly.
	change, ok := (inventoryInput{
		owner: owner,
		report: inventoryReport{
			kind:       provisionReport,
			name:       "backend-a",
			reporters:  []string{"backend-a"},
			sole:       true,
			generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id},
			principal:  runtimePrincipal{tenant: "tenant-a", providerUUID: freshTestProviderUUID},
			storageID:  pinA,
		},
		observed:   true,
		protection: inventoryWritable,
		complete:   true,
		now:        time.Unix(1700000000, 0),
	}).decide().(*inventoryChange)
	require.True(t, ok)
	require.Equal(t, StateConfirmed, change.placement.State())
	require.Equal(t, "backend-a", change.placement.Backend)
}

func TestAbsentDetachedRestrictTenantPersistsLifecycleOnlyOnSilence(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-4466554406a4"
	id := requireLifecycleID(t, "10011")
	f := newR5SweepFixture(t)
	s := f.store

	// Establish detached anonymous typed owner on backend-a.
	f.projectFull(t, []backend.ProvisionInfo{{
		LeaseUUID:           lease,
		BackendName:         "backend-a",
		LifecycleGeneration: &backend.LifecycleGenerationObservation{Kind: backend.LifecycleGenerationTyped, ID: id.String()},
	}}, nil, nil, nil)
	requireDeleteRecord(t, s, lease)
	require.Equal(t, StateAbsent, s.Lookup(lease).State())
	require.Empty(t, s.lifecycleCache[lease].localTenant)

	// Install durable Absent RestrictTenant dispute (as persisted under inventoryMaintenancePending).
	s.mu.Lock()
	meta := s.topologyMetadataLocked()
	meta.InventoryDisputes = map[string]inventoryDispute{
		lease: {Absent: true, Backends: []string{"backend-a"}, RestrictTenant: "tenant-a"},
	}
	require.NoError(t, s.updateRuntimeAuthority(func(tx *bolt.Tx) error {
		return putTopologyMetadata(tx, meta)
	}))
	s.inventoryDisputes = meta.InventoryDisputes
	s.mu.Unlock()
	requireLifecycleVerdict(t, s, lease, id, LifecycleVerdictUnusable)

	// Idle silent sweep must persist localTenant on lifecycle without creating a Placement row and clear Absent dispute.
	f.projectFull(t, nil, nil, nil, nil)
	require.Equal(t, StateAbsent, s.Lookup(lease).State())
	require.NotContains(t, s.inventoryDisputes, lease)
	require.Equal(t, "tenant-a", s.lifecycleCache[lease].localTenant)
	requireLifecycleVerdict(t, s, lease, id, LifecycleVerdictTeardownOnly)

	// Reopen confirms durability of lifecycleOnly write and cleared dispute.
	path := s.db.Path()
	require.NoError(t, s.Close())
	reopened, err := newStoreForTest(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	require.Equal(t, StateAbsent, reopened.Lookup(lease).State())
	require.NotContains(t, reopened.inventoryDisputes, lease)
	require.Equal(t, "tenant-a", reopened.lifecycleCache[lease].localTenant)
	requireLifecycleVerdict(t, reopened, lease, id, LifecycleVerdictTeardownOnly)
}

func TestAmbiguousRetentionDuringAttemptWithdrawsRetiredAndStoragePinnedRoutes(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-4466554406a5"
	req := testBackendRequestSnapshot(t) // tenant-test
	op2 := requireOperationID(t, "10012")
	id1, id2 := requireLifecycleID(t, "10013"), lifecycleIDFromOperation(t, op2)
	pinA := testBackendStorageID("backend-a")
	baseRec := Placement{
		Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2,
		attemptOperationKind: 1, attemptRequestSnapshot: req,
		attemptCallbackPair: testCallbackPair(op2), revision: 9,
	}

	for _, tc := range []struct {
		name      string
		rec       Placement
		cap       lifecycleCapability
		tenant    string
		reporters []string
		complete  bool
		wantQuar  bool
		wantPin   bool
		wantHold  bool
		wantUnk   bool
		wantTen   string
	}{
		{
			name: "retired-cross-tenant-anon", rec: baseRec,
			cap:      lifecycleCapability{backend: "backend-a", id: id1, retired: true, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
			complete: true, wantQuar: true, wantTen: "tenant-old",
		},
		{
			name: "retired-unattributed-attempt-tenant", rec: baseRec,
			cap:    lifecycleCapability{backend: "backend-a", id: id1, retired: true, attemptBackend: "backend-a", attemptID: id2},
			tenant: req.Tenant(), complete: true, wantQuar: true,
		},
		{
			name: "retired-unattributed-other-tenant-narrows", rec: baseRec,
			cap:    lifecycleCapability{backend: "backend-a", id: id1, retired: true, attemptBackend: "backend-a", attemptID: id2},
			tenant: "tenant-old", complete: true, wantQuar: false, wantTen: "tenant-old",
		},
		{
			name: "pinned-cross-tenant-anon-clears-pin", rec: baseRec,
			cap:      lifecycleCapability{backend: "backend-a", id: id1, quarantined: true, localStorage: pinA, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
			complete: true, wantQuar: true, wantPin: false, wantTen: "tenant-old",
		},
		{
			name: "storage-only-unattributed-clears-pin", rec: baseRec,
			cap:    lifecycleCapability{quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2},
			tenant: req.Tenant(), complete: true, wantQuar: true, wantPin: false,
		},
		{
			name: "peer-complete-retired-quarantines", rec: baseRec,
			cap:       lifecycleCapability{backend: "backend-a", id: id1, retired: true, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
			reporters: []string{"backend-a", "backend-b"}, complete: true, wantHold: true, wantQuar: true, wantTen: "tenant-old",
		},
		{
			name: "peer-complete-live-quarantines", rec: baseRec,
			cap:       lifecycleCapability{backend: "backend-a", id: id1, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
			reporters: []string{"backend-a", "backend-b"}, complete: true, wantHold: true, wantQuar: true, wantTen: "tenant-old",
		},
		{
			name: "peer-complete-storage-only-clears-pin", rec: baseRec,
			cap:    lifecycleCapability{quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2},
			tenant: req.Tenant(), reporters: []string{"backend-a", "backend-b"}, complete: true, wantHold: true, wantQuar: true, wantPin: false,
		},
		{
			name: "peer-partial-retired-holds-and-quarantines", rec: baseRec,
			cap:       lifecycleCapability{backend: "backend-a", id: id1, retired: true, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
			reporters: []string{"backend-a", "backend-b"}, complete: false, wantHold: true, wantQuar: true, wantTen: "tenant-old",
		},
		{
			name: "partial-single-live-quarantines", rec: baseRec,
			cap:      lifecycleCapability{backend: "backend-a", id: id1, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
			complete: false, wantHold: true, wantQuar: true, wantTen: "tenant-old",
		},
		{
			name: "transient-hold-retired-quarantines",
			rec: Placement{
				Backend: "backend-a", Attempt: "backend-a", Conflict: true, untrustedPositive: true,
				ConflictBackends: []string{"backend-a"}, attemptOperationID: op2, attemptOperationKind: 1,
				attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 9,
			},
			cap:      lifecycleCapability{backend: "backend-a", id: id1, retired: true, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
			complete: true, wantHold: true, wantQuar: true, wantTen: "tenant-old",
		},
		{
			name: "transient-hold-unbound-live-keeps-hold-and-quarantines",
			rec: Placement{
				Backend: "backend-a", Attempt: "backend-a", Conflict: true, untrustedPositive: true,
				ConflictBackends: []string{"backend-a"}, attemptOperationID: op2, attemptOperationKind: 1,
				attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 9,
			},
			cap:      lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-a", attemptID: id2},
			complete: true, wantHold: true, wantQuar: true,
		},
		{
			name: "transient-hold-cross-tenant-live-keeps-hold-and-quarantines",
			rec: Placement{
				Backend: "backend-a", Attempt: "backend-a", Conflict: true, untrustedPositive: true,
				ConflictBackends: []string{"backend-a"}, attemptOperationID: op2, attemptOperationKind: 1,
				attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 9,
			},
			cap:      lifecycleCapability{backend: "backend-a", id: id1, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
			complete: true, wantHold: true, wantQuar: true, wantTen: "tenant-old",
		},
		{
			name: "detached-retired-cross-tenant-contradicts",
			rec: Placement{
				Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1,
				attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 9,
			},
			cap:    lifecycleCapability{backend: "backend-a", id: id1, retired: true, localTenant: "tenant-old", attemptBackend: "backend-a", attemptID: id2},
			tenant: req.Tenant(), complete: true, wantUnk: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reps := tc.reporters
			if len(reps) == 0 {
				reps = []string{"backend-a"}
			}
			in := inventoryInput{
				owner: inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, record: tc.rec, capability: tc.cap, exists: true, hasCapability: true},
				report: inventoryReport{
					kind: retentionReport, name: "backend-a", reporters: reps,
					sole: len(reps) == 1 && tc.complete, storageID: pinA,
					principal: runtimePrincipal{tenant: tc.tenant},
				},
				observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
				protection: inventoryWritable, complete: tc.complete, now: time.Unix(1700000000, 0),
			}
			change, ok := in.decide().(*inventoryChange)
			require.True(t, ok, "expected *inventoryChange, got %T", in.decide())
			require.Equal(t, tc.wantHold, change.placement.untrustedPositive)
			require.Equal(t, tc.wantUnk, change.placement.ConflictOwnersUnknown)
			if tc.wantUnk {
				return
			}
			require.NotNil(t, change.lifecycle)
			require.NoError(t, validateLifecycleCapability(*change.lifecycle))
			require.Equal(t, tc.wantQuar, change.lifecycle.quarantined)
			require.Equal(t, tc.wantPin, change.lifecycle.hasRestorePin())
			require.Equal(t, tc.wantTen, change.lifecycle.localTenant)
		})
	}

	t.Run("deleteDurable-preserves-legacy-request-tenant", func(t *testing.T) {
		f := newR5SweepFixture(t)
		s := f.store
		op := requireOperationID(t, "10014")
		id := lifecycleIDFromOperation(t, op)
		attempt := requireTypedAttempt(t, s, lease, "backend-a", op)
		applied, err := confirmAttemptForTest(s, attempt)
		require.NoError(t, err)
		require.True(t, applied)
		// Simulate upgraded row lacking persisted runtime principal.
		s.mu.Lock()
		c := s.lifecycleCache[lease]
		c.principal = runtimePrincipal{}
		require.NoError(t, s.putPlacementWithLifecycleLocked(lease, s.cache[lease], c, "legacy row"))
		require.NoError(t, s.deleteLocked(lease, "delete legacy row"))
		s.mu.Unlock()
		require.Equal(t, StateAbsent, s.Lookup(lease).State())
		require.Equal(t, id, s.lifecycleCache[lease].id)
		require.Equal(t, req.Tenant(), s.lifecycleCache[lease].localTenant)
	})

	t.Run("held-withdrawn-attempt-and-unowned-hold-foreign-peer", func(t *testing.T) {
		now := time.Unix(1700000000, 0)
		// Already-withdrawn held attempt must stay held on omitted-tenant retention.
		heldRec := baseRec
		heldRec.Conflict, heldRec.untrustedPositive, heldRec.ConflictBackends = true, true, []string{"backend-a"}
		unres, ok := (inventoryInput{
			owner: inventoryOwner{
				lease: lease, providerUUID: freshTestProviderUUID, record: heldRec,
				capability: lifecycleCapability{backend: "backend-a", id: id1, quarantined: true, localTenant: req.Tenant(), attemptBackend: "backend-a", attemptID: id2},
				exists:     true, hasCapability: true,
			},
			report:     inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA},
			observed:   true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
			protection: inventoryWritable, complete: true, now: now,
		}).decide().(inventoryUnresolved)
		require.True(t, ok && unres.barrier == identifiedAttempt, "already-withdrawn held attempt must keep hold and barrier on retention")

		// Single competing peer on an unowned hold must be classified foreignBackend.
		unowned := inventoryOwner{
			lease: lease, providerUUID: freshTestProviderUUID,
			record: Placement{SetAt: now, Conflict: true, untrustedPositive: true, ConflictBackends: []string{"backend-a"}, revision: 5},
			exists: true,
		}
		peerRep := inventoryReport{
			kind: provisionReport, name: "backend-b", reporters: []string{"backend-b"}, sole: true,
			storageID: testBackendStorageID("backend-b"), generation: LifecycleObservation{Kind: LifecycleObservationLegacy},
		}
		actCh, ok := (inventoryInput{owner: unowned, report: peerRep, observed: true, protection: inventoryOperationActive, complete: true, now: now}).decide().(*inventoryChange)
		require.True(t, ok)
		require.Equal(t, []string{"backend-a", "backend-b"}, actCh.placement.ConflictBackends)
		maint, ok := (inventoryInput{owner: unowned, report: peerRep, observed: true, protection: inventoryMaintenancePending, complete: true, now: now}).decide().(inventoryFenced)
		require.True(t, ok)
		require.Equal(t, []string{"backend-a", "backend-b"}, maint.dispute.Backends)
		peerRep.principal = runtimePrincipal{tenant: "tenant-test", providerUUID: "other-provider"}
		idleCh, ok := (inventoryInput{owner: unowned, report: peerRep, observed: true, protection: inventoryWritable, complete: true, now: now}).decide().(*inventoryChange)
		require.True(t, ok)
		require.False(t, idleCh.placement.ConflictOwnersUnknown)
		require.Equal(t, []string{"backend-a", "backend-b"}, idleCh.placement.ConflictBackends)
	})
}

func TestR28PolicyDeferredTenantUnknownAttemptUncoveredRefuteAndConflictBarrier(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-4466554406a6"
	req := testBackendRequestSnapshot(t) // tenant-test
	op2 := requireOperationID(t, "10015")
	id1, id2 := requireLifecycleID(t, "10016"), lifecycleIDFromOperation(t, op2)
	pinA := testBackendStorageID("backend-a")
	now := time.Unix(1700000000, 0)
	baseRec := Placement{
		Backend: "backend-a", Attempt: "backend-a", attemptOperationID: op2,
		attemptOperationKind: 1, attemptRequestSnapshot: req,
		attemptCallbackPair: testCallbackPair(op2), revision: 9,
	}

	t.Run("deferred-prior-tenant-binds-retention", func(t *testing.T) {
		prior := inventoryDispute{Revision: 9, Backends: []string{"backend-a"}, RestrictTenant: req.Tenant()}
		for _, tc := range []struct {
			name     string
			cap      lifecycleCapability
			wantQuar bool
			wantPin  bool
		}{
			{
				name:     "pinned",
				cap:      lifecycleCapability{backend: "backend-a", id: id1, quarantined: true, localStorage: pinA, attemptBackend: "backend-a", attemptID: id2},
				wantQuar: true, wantPin: true,
			},
			{
				name:     "retired",
				cap:      lifecycleCapability{backend: "backend-a", id: id1, retired: true, attemptBackend: "backend-a", attemptID: id2},
				wantQuar: false, wantPin: false,
			},
			{
				name:     "live",
				cap:      lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-a", attemptID: id2},
				wantQuar: true, wantPin: true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				in := inventoryInput{
					owner:      inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, record: baseRec, capability: tc.cap, exists: true, hasCapability: true},
					report:     inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: runtimePrincipal{tenant: req.Tenant()}},
					prior:      prior,
					observed:   true,
					only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
					protection: inventoryWritable,
					complete:   true,
					now:        now,
				}
				change, ok := in.decide().(*inventoryChange)
				require.True(t, ok, "got %T", in.decide())
				require.NotNil(t, change.lifecycle)
				require.Equal(t, tc.wantQuar, change.lifecycle.quarantined)
				require.Equal(t, tc.wantPin, change.lifecycle.localStorage.Valid())
				require.Equal(t, req.Tenant(), change.lifecycle.localTenant)
			})
		}
	})

	t.Run("unknown-gen-attempt-contradicts-or-holds", func(t *testing.T) {
		run := func(incTen string, obs runtimePrincipal) *inventoryChange {
			in := inventoryInput{
				owner: inventoryOwner{
					lease: lease, providerUUID: freshTestProviderUUID, record: baseRec,
					capability: lifecycleCapability{backend: "backend-a", id: id1, localTenant: incTen, attemptBackend: "backend-a", attemptID: id2},
					exists:     true, hasCapability: true,
				},
				report: inventoryReport{
					kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"},
					sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown},
					principal: obs,
				},
				observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
				protection: inventoryWritable, complete: true, now: now,
			}
			ch, ok := in.decide().(*inventoryChange)
			require.True(t, ok, "got %T", in.decide())
			return ch
		}
		contra := run("tenant-old", runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID})
		require.True(t, contra.placement.untrustedPositive)
		require.True(t, contra.placement.Conflict)
		held := run("tenant-old", runtimePrincipal{})
		require.True(t, held.placement.untrustedPositive)
		same := run(req.Tenant(), runtimePrincipal{})
		require.Equal(t, StateConfirmed, same.placement.State())
	})

	t.Run("single-uncovered-backend-refutes-permanent-conflict", func(t *testing.T) {
		rec := Placement{Backend: "backend-a", Conflict: true, ConflictOwnersUnknown: true, ConflictBackends: []string{"backend-a"}, revision: 9}
		owner := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, record: rec, capability: quarantinedLifecycle(), exists: true, hasCapability: true}
		rep := inventoryReport{kind: provisionReport, name: "backend-c", reporters: []string{"backend-c"}, sole: true, storageID: testBackendStorageID("backend-b"), generation: LifecycleObservation{Kind: LifecycleObservationLegacy}}
		fenced, ok := (inventoryInput{owner: owner, report: rep, observed: true, protection: inventoryMaintenancePending, complete: true, now: now}).decide().(inventoryFenced)
		require.True(t, ok)
		require.Equal(t, []string{"backend-a", "backend-c"}, fenced.dispute.Backends)
		unres, ok := (inventoryInput{owner: owner, report: rep, observed: true, protection: inventoryClaimed, complete: true, now: now}).decide().(inventoryUnresolved)
		require.True(t, ok)
		require.Equal(t, []string{"backend-a", "backend-c"}, unres.dispute.Backends)
	})

	t.Run("permanent-conflict-attempt-keeps-positive-barrier", func(t *testing.T) {
		rec := baseRec
		rec.Conflict, rec.ConflictBackends = true, []string{"backend-a", "backend-b"}
		owner := inventoryOwner{
			lease: lease, providerUUID: freshTestProviderUUID, record: rec,
			capability: lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-a", attemptID: id2},
			exists:     true, hasCapability: true,
		}
		rep := inventoryReport{
			kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA,
			generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id2},
			principal:  runtimePrincipal{tenant: req.Tenant(), providerUUID: freshTestProviderUUID},
		}
		withPrior, ok := (inventoryInput{
			owner: owner, report: rep, prior: inventoryDispute{Revision: 9, Backends: []string{"backend-a"}, RestrictTenant: req.Tenant()},
			observed: true, only: inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryWritable, complete: true, now: now,
		}).decide().(*inventoryChange)
		require.True(t, ok)
		require.Equal(t, unaccountedPositive, withPrior.keepPositive)

		partial, ok := (inventoryInput{
			owner: owner, report: rep, observed: true,
			only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			protection: inventoryWritable, complete: false, now: now,
		}).decide().(*inventoryChange)
		require.True(t, ok)
		require.Equal(t, unaccountedPositive, partial.keepPositive)
	})
}

func TestR34DesignCommittedPeerConflictDeferralAndMaintenanceUnattachedTenant(t *testing.T) {
	const lease = "550e8400-e29b-41d4-a716-4466554406a8"
	req := testBackendRequestSnapshot(t) // tenant-test
	op2 := requireOperationID(t, "10019")
	id1, id2 := requireLifecycleID(t, "10020"), lifecycleIDFromOperation(t, op2)
	pinA := testBackendStorageID("backend-a")
	now := time.Unix(1700000000, 0)

	peerRec := Placement{Backend: "backend-a", Conflict: true, ConflictBackends: []string{"backend-a", "backend-b"}, revision: 9}
	peerOwner := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true, record: peerRec, capability: lifecycleCapability{backend: "backend-a", id: id1}}

	t.Run("committed-peer-conflict-deferred-independent-survivor-survives-retirement", func(t *testing.T) {
		for _, rep := range []inventoryReport{
			{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA},
			{kind: rejectedReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true},
		} {
			unres, ok := (inventoryInput{
				owner: peerOwner, report: rep, observed: true,
				only:       inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
				protection: inventoryMaintenancePending, complete: true, now: now,
			}).decide().(inventoryUnresolved)
			require.True(t, ok)
			require.True(t, unres.dispute.RequireConflict)
			retired, disp, materialized := retirePlacementWithDispute(peerRec, peerOwner.capability, unres.dispute, "backend-b")
			require.True(t, materialized)
			require.Equal(t, retirementUnknown, disp)
			require.True(t, retired.ConflictOwnersUnknown)
		}
		attRec := peerRec
		attRec.Attempt, attRec.attemptOperationID, attRec.attemptOperationKind = "backend-a", op2, 1
		attRec.attemptRequestSnapshot, attRec.attemptCallbackPair = req, testCallbackPair(op2)
		attOwner := inventoryOwner{lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true, record: attRec, capability: lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-a", attemptID: id2}}
		unres, ok := (inventoryInput{
			owner: attOwner, observed: true, protection: inventoryOperationActive, complete: true, now: now,
			only:   inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			report: inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationUnknown}},
		}).decide().(inventoryUnresolved)
		require.True(t, ok)
		require.True(t, unres.dispute.RequireConflict)

		for _, tc := range []struct {
			name  string
			owner inventoryOwner
			ten   string
		}{
			{"confirmed", peerOwner, "tenant-a"},
			{"with-attempt", attOwner, "tenant-old"},
		} {
			ch, ok := (inventoryInput{
				owner: tc.owner, observed: true, protection: inventoryOperationActive, complete: true, now: now,
				only:   inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveRetention},
				report: inventoryReport{kind: retentionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, principal: runtimePrincipal{tenant: tc.ten}},
			}).decide().(*inventoryChange)
			require.True(t, ok, tc.name)
			require.NotNil(t, ch.lifecycle)
			require.True(t, ch.lifecycle.quarantined)
			require.Equal(t, tc.ten, ch.lifecycle.localTenant)
		}
	})

	t.Run("maintenance-pending-unattached-attempt-live-tenant-keeps-barrier", func(t *testing.T) {
		attOnly := inventoryOwner{
			lease: lease, providerUUID: freshTestProviderUUID, exists: true, hasCapability: true,
			record:     Placement{Attempt: "backend-a", attemptOperationID: op2, attemptOperationKind: 1, attemptRequestSnapshot: req, attemptCallbackPair: testCallbackPair(op2), revision: 4},
			capability: lifecycleCapability{backend: "backend-a", id: id1, attemptBackend: "backend-a", attemptID: id2},
		}
		unres, ok := (inventoryInput{
			owner: attOnly, observed: true, protection: inventoryMaintenancePending, complete: true, now: now,
			only:   inventoryPositiveObservation{backendName: "backend-a", class: inventoryPositiveProvision},
			report: inventoryReport{kind: provisionReport, name: "backend-a", reporters: []string{"backend-a"}, sole: true, storageID: pinA, generation: LifecycleObservation{Kind: LifecycleObservationTyped, ID: id1}, principal: runtimePrincipal{tenant: "tenant-old", providerUUID: freshTestProviderUUID}},
		}).decide().(inventoryUnresolved)
		require.True(t, ok)
		require.Equal(t, "tenant-old", unres.dispute.RestrictTenant)
	})
}
