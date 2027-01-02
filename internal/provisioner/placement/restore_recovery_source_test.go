package placement

import (
	"context"
	"testing"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/provisioner/operation"
)

func TestRestoreRecoverySourcePlacement(t *testing.T) {
	t.Parallel()
	exactSource := func(t *testing.T, s *Store) {
		t.Helper()
		token := requireTypedAttempt(t, s, "source", "backend-a", requireOperationID(t, "7603"))
		applied, err := confirmAttemptForTest(s, token)
		require.NoError(t, err)
		require.True(t, applied)
	}
	consumed := func(t *testing.T, s *Store) {
		t.Helper()
		exactSource(t, s)
		projectRetentionOnlyInventoryForTest(t, s, "source", "backend-a")
		require.True(t, s.lifecycleCache["source"].localStorage.Valid())
		// The original target still owns its attempted operation. The
		// source no longer appears in retention, but has not been pruned.
		requireAdmissionBaseline(t, s, "backend-a", "backend-b")
		require.Equal(t, StateConfirmed, s.Lookup("source").State())
		held, err := s.reserveRestoreSource("source")
		require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
		require.Nil(t, held)
	}
	for _, test := range []struct {
		name       string
		prepare    func(*testing.T, *Store)
		reopen     bool
		cancelRead string
		duringRead func(*testing.T, *Store, operation.SettlementAuthority, operation.LeaseClaim, operation.LeaseClaim)
		wantErr    string
	}{
		{name: "absent source permits same-ID retry"},
		{name: "unchanged generation permits same-ID retry", prepare: exactSource},
		{name: "retained source consumed before pruning", prepare: consumed},
		{name: "consumed source after restart", prepare: consumed, reopen: true},
		{
			name: "pinned retention with silent peer",
			prepare: func(t *testing.T, s *Store) {
				exactSource(t, s)
				projectRetentionOnlyInventoryForTest(t, s, "source", "backend-a")
				projector := inventoryProjectorForTest(t, s)
				session := projector.BeginCollection()
				id := testBackendStorageID("backend-a")
				require.NoError(t, session.RecordProvision("backend-a", id, nil))
				require.NoError(t, session.RecordRetention("backend-a", id, []string{"source"}))
				snapshot, err := session.Seal()
				require.NoError(t, err)
				fence := s.BeginInventorySession()
				defer s.EndInventorySession(fence)
				_, err = projector.Project(fence, InventoryProjection{
					AbsenceEvidence: snapshot,
				})
				require.NoError(t, err)
				_, err = s.reserveRestoreSource("source")
				require.ErrorIs(t, err, ErrRestoreSourceUnavailable)
			},
		},
		{
			name: "source pin changed after consumption",
			prepare: func(t *testing.T, s *Store) {
				consumed(t, s)
				s.backendStorageIDs["backend-a"] = testBackendStorageID("different")
			},
			wantErr: "restore source placement no longer matches attempted backend",
		},
		{
			name: "retention provenance revoked during retry", prepare: consumed,
			duringRead: func(t *testing.T, s *Store, _ operation.SettlementAuthority, _, _ operation.LeaseClaim) {
				c := s.lifecycleCache["source"]
				c.localStorage = testBackendStorageID("different")
				s.lifecycleCache["source"] = c
			},
			wantErr: "restore source placement no longer matches attempted backend",
		},
		{name: "canceled during target read", cancelRead: "target", wantErr: context.Canceled.Error()},
		{name: "canceled during source read", cancelRead: "source", wantErr: context.Canceled.Error()},
		{
			name: "retirement during source read", prepare: exactSource,
			duringRead: func(t *testing.T, s *Store, _ operation.SettlementAuthority, _, _ operation.LeaseClaim) {
				result, err := s.retireLifecycle("source", lifecycleIDFromOperation(t, requireOperationID(t, "7603")))
				require.NoError(t, err)
				require.True(t, result.RetiredNow())
			},
			wantErr: ErrRestoreSourceUnavailable.Error(),
		},
		{
			name: "source appears during source read",
			duringRead: func(t *testing.T, s *Store, _ operation.SettlementAuthority, _, _ operation.LeaseClaim) {
				exactSource(t, s)
			},
			wantErr: ErrRestoreSourceUnavailable.Error(),
		},
		{
			name: "source claim replaced during source read", prepare: exactSource,
			duringRead: func(t *testing.T, _ *Store, authority operation.SettlementAuthority, source, _ operation.LeaseClaim) {
				require.True(t, authority.ReleaseLease(source))
				replacement := authority.TryClaimLeaseNow("source")
				require.True(t, replacement.Acquired())
				t.Cleanup(func() { authority.ReleaseLease(replacement.Claim()) })
			},
			wantErr: ErrInvalidAttemptToken.Error(),
		},
		{
			name: "target claim lost while source absent",
			duringRead: func(t *testing.T, _ *Store, authority operation.SettlementAuthority, _, target operation.LeaseClaim) {
				require.True(t, authority.ReleaseLease(target))
			},
			wantErr: ErrInvalidAttemptToken.Error(),
		},
		{
			name: "confirmed on attempted backend",
			prepare: func(t *testing.T, store *Store) {
				requireConfirmedPlacement(t, store, "source", "backend-a")
			},
		},
		{
			name: "confirmed on another backend",
			prepare: func(t *testing.T, store *Store) {
				requireConfirmedPlacement(t, store, "source", "backend-b")
			},
			wantErr: "restore source placement no longer matches attempted backend",
		},
		{
			name: "confirmed source with pending operation",
			prepare: func(t *testing.T, store *Store) {
				requireConfirmedPlacement(t, store, "source", "backend-a")
				requireTypedAttempt(t, store, "source", "backend-a", requireOperationID(t, "7602"))
			},
			wantErr: "restore source placement no longer matches attempted backend",
		},
		{
			name: "ambiguous source placement",
			prepare: func(t *testing.T, store *Store) {
				requireConflictPlacement(t, store, "source", "backend-a", "backend-b")
			},
			wantErr: "restore source placement is ambiguous",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			store := newRestoreTestStore(t)
			claim, err := beginTestRestore(t, store, store.CurrentAdmissionBaseline(),
				"source", "target", requireOperationID(t, "7601"))
			require.NoError(t, err)
			consumed, err := store.abandonRestore(claim)
			require.NoError(t, err)
			require.True(t, consumed)
			metadata := store.Lookup("target").AttemptMetadata()
			require.True(t, metadata.Valid())

			// Retain the exact target attempt while varying only the source's
			// current placement. Absence can follow consumption by this attempt.
			deleted, err := store.deleteRecord(store.Lookup("source").RecordRevision())
			require.NoError(t, err)
			require.True(t, deleted)
			require.Equal(t, StateAbsent, store.Lookup("source").State())
			if test.prepare != nil {
				test.prepare(t, store)
			}
			if test.reopen {
				path := store.db.Path()
				require.NoError(t, store.Close())
				store, err = OpenStore(path, freshTestProviderUUID)
				require.NoError(t, err)
				t.Cleanup(func() { _ = store.Close() })
			}
			coordinator, err := NewOperationCoordinator(store, operation.NewRegistryWithCountObserver(nil))
			require.NoError(t, err)
			auth := coordinator.operations
			source := auth.TryClaimLeaseNow("source")
			require.True(t, source.Acquired())
			defer auth.ReleaseLease(source.Claim())
			target := auth.TryClaimLeaseNow("target")
			require.True(t, target.Acquired())
			defer auth.ReleaseLease(target.Claim())
			var calls int
			runtime := newExecutionTestRuntime(&executionTestBackend{name: "backend-a", restore: func(_ context.Context, request backend.RestoreRequest) error {
				calls++
				require.Equal(t, "source", request.FromLeaseUUID)
				require.Equal(t, "target", request.LeaseUUID)
				require.Equal(t, metadata.CallbackPair().OperationURL(), request.CallbackURL)
				return nil
			}}, &executionTestBackend{name: "backend-b"})
			execution := bindExecutionForTest(t, coordinator, runtime)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			setProviderControlPlaneForTest(t, execution, pruneLeaseReaderFunc(func(
				_ context.Context, leaseUUID string,
			) (*billingtypes.Lease, error) {
				if test.cancelRead == leaseUUID {
					// A transport can still return a valid observation after
					// the caller has withdrawn its request.
					cancel()
				}
				if leaseUUID == "target" {
					return liveRecoveryReader()(t.Context(), leaseUUID)
				}
				require.Equal(t, "source", leaseUUID)
				if test.duringRead != nil {
					test.duringRead(t, store, auth, source.Claim(), target.Claim())
				}
				return &billingtypes.Lease{
					Uuid: leaseUUID, Tenant: "tenant-test", ProviderUuid: freshTestProviderUUID,
					State: billingtypes.LEASE_STATE_REJECTED,
				}, nil
			}))
			_, recovery, err := coordinator.bindReconciliation(nil, inventoryProjectorForTest(t, store))
			require.NoError(t, err)
			result := recovery.Recover(ctx, store.Lookup("target").RecordRevision(), target.Claim(), source.Claim())
			if test.wantErr != "" {
				require.Zero(t, calls, "a refused authorization cannot reach the backend")
				require.True(t, result.Preserved())
				require.EqualError(t, result.Err(), test.wantErr)
				require.Equal(t, metadata, store.Lookup("target").AttemptMetadata())
			} else {
				require.True(t, result.Accepted(), result.Err())
				require.Equal(t, 1, calls)
			}
		})
	}
}

func TestRestoreRecoveryAbsentSourceRespectsDetachedLifecycle(t *testing.T) {
	t.Parallel()
	const mismatchErr = "restore source placement no longer matches attempted backend"
	writeDetachedRow := func(t *testing.T, s *Store, data []byte) {
		t.Helper()
		require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket(lifecycleCapabilityBucketName)
			if data == nil {
				return b.Delete([]byte("source"))
			}
			return b.Put([]byte("source"), data)
		}))
	}
	encodeRow := func(t *testing.T, c lifecycleCapability) []byte {
		t.Helper()
		data, err := encodeLifecycleCapability(c)
		require.NoError(t, err)
		return data
	}

	for _, test := range []struct {
		name       string
		prepare    func(*testing.T, *Store)
		reopen     bool
		duringRead func(*testing.T, *Store)
		wantErr    string
	}{
		{
			name: "pre-lifecycle absent source permits same-ID retry",
			prepare: func(t *testing.T, s *Store) {
				writeDetachedRow(t, s, nil)
			},
			reopen: true,
		},
		{
			name: "cleanly retired detached source on attempted backend permits same-ID retry",
			prepare: func(t *testing.T, s *Store) {
				writeDetachedRow(t, s, encodeRow(t, lifecycleCapability{
					backend:   "backend-a",
					id:        requireLifecycleID(t, "7610"),
					principal: runtimePrincipal{tenant: "tenant-test", providerUUID: freshTestProviderUUID},
					retired:   true,
				}))
			},
			reopen: true,
		},
		{
			name: "contradiction-withdrawn detached lineage blocks retry",
			prepare: func(t *testing.T, s *Store) {
				c := lifecycleCapability{
					backend:   "backend-a",
					id:        requireLifecycleID(t, "7611"),
					principal: runtimePrincipal{tenant: "tenant-test", providerUUID: freshTestProviderUUID},
				}.withoutRestoreLineage()
				writeDetachedRow(t, s, encodeRow(t, c))
			},
			reopen:  true,
			wantErr: mismatchErr,
		},
		{
			name: "corrupt detached lifecycle row blocks retry",
			prepare: func(t *testing.T, s *Store) {
				writeDetachedRow(t, s, []byte("{"))
			},
			reopen:  true,
			wantErr: mismatchErr,
		},
		{
			name: "cross-backend detached owner blocks retry",
			prepare: func(t *testing.T, s *Store) {
				writeDetachedRow(t, s, encodeRow(t, lifecycleCapability{
					backend:   "backend-b",
					id:        requireLifecycleID(t, "7612"),
					principal: runtimePrincipal{tenant: "tenant-test", providerUUID: freshTestProviderUUID},
				}))
			},
			reopen:  true,
			wantErr: mismatchErr,
		},
		{
			name: "mismatched detached principal tenant blocks retry",
			prepare: func(t *testing.T, s *Store) {
				writeDetachedRow(t, s, encodeRow(t, lifecycleCapability{
					backend:   "backend-a",
					id:        requireLifecycleID(t, "7613"),
					principal: runtimePrincipal{tenant: "foreign-tenant", providerUUID: freshTestProviderUUID},
				}))
			},
			reopen:  true,
			wantErr: mismatchErr,
		},
		{
			name: "mismatched detached localTenant blocks retry",
			prepare: func(t *testing.T, s *Store) {
				writeDetachedRow(t, s, encodeRow(t, lifecycleCapability{
					quarantined:  true,
					localStorage: testBackendStorageID("backend-a"),
					localTenant:  "foreign-tenant",
				}))
			},
			reopen:  true,
			wantErr: mismatchErr,
		},
		{
			name: "detached attempt-only marker blocks retry",
			prepare: func(t *testing.T, s *Store) {
				writeDetachedRow(t, s, encodeRow(t, lifecycleCapability{
					attemptBackend: "backend-a",
					attemptID:      requireLifecycleID(t, "7614"),
				}))
			},
			reopen:  true,
			wantErr: mismatchErr,
		},
		{
			name: "rotated backend storage identity blocks detached localStorage retry",
			prepare: func(t *testing.T, s *Store) {
				s.mu.Lock()
				s.lifecycleCache["source"] = lifecycleCapability{
					backend:      "backend-a",
					id:           requireLifecycleID(t, "7617"),
					principal:    runtimePrincipal{tenant: "tenant-test", providerUUID: freshTestProviderUUID},
					quarantined:  true,
					localStorage: testBackendStorageID("backend-a"),
				}
				s.backendStorageIDs["backend-a"] = testBackendStorageID("different")
				s.mu.Unlock()
			},
			wantErr: mismatchErr,
		},
		{
			name: "detached lifecycle quarantined during source read blocks retry",
			prepare: func(t *testing.T, s *Store) {
				writeDetachedRow(t, s, encodeRow(t, lifecycleCapability{
					backend:   "backend-a",
					id:        requireLifecycleID(t, "7615"),
					principal: runtimePrincipal{tenant: "tenant-test", providerUUID: freshTestProviderUUID},
				}))
			},
			reopen: true,
			duringRead: func(_ *testing.T, s *Store) {
				s.mu.Lock()
				s.lifecycleCache["source"] = s.lifecycleCache["source"].withoutRestoreLineage()
				s.mu.Unlock()
			},
			wantErr: mismatchErr,
		},
		{
			name: "detached lifecycle retired during source read triggers recheck mismatch",
			prepare: func(t *testing.T, s *Store) {
				writeDetachedRow(t, s, encodeRow(t, lifecycleCapability{
					backend:   "backend-a",
					id:        requireLifecycleID(t, "7616"),
					principal: runtimePrincipal{tenant: "tenant-test", providerUUID: freshTestProviderUUID},
				}))
			},
			reopen: true,
			duringRead: func(_ *testing.T, s *Store) {
				s.mu.Lock()
				c := s.lifecycleCache["source"]
				c.retired = true
				s.lifecycleCache["source"] = c
				s.mu.Unlock()
			},
			wantErr: ErrRestoreSourceUnavailable.Error(),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			store := newRestoreTestStore(t)
			claim, err := beginTestRestore(t, store, store.CurrentAdmissionBaseline(),
				"source", "target", requireOperationID(t, "7620"))
			require.NoError(t, err)
			consumed, err := store.abandonRestore(claim)
			require.NoError(t, err)
			require.True(t, consumed)
			metadata := store.Lookup("target").AttemptMetadata()
			require.True(t, metadata.Valid())

			deleted, err := store.deleteRecord(store.Lookup("source").RecordRevision())
			require.NoError(t, err)
			require.True(t, deleted)
			require.Equal(t, StateAbsent, store.Lookup("source").State())

			if test.prepare != nil {
				test.prepare(t, store)
			}
			if test.reopen {
				path := store.db.Path()
				require.NoError(t, store.Close())
				if test.name == "corrupt detached lifecycle row blocks retry" {
					store, err = newStoreForTest(path)
				} else {
					store, err = OpenStore(path, freshTestProviderUUID)
				}
				require.NoError(t, err)
				t.Cleanup(func() { _ = store.Close() })
			}
			coordinator, err := NewOperationCoordinator(store, operation.NewRegistryWithCountObserver(nil))
			require.NoError(t, err)
			auth := coordinator.operations
			source := auth.TryClaimLeaseNow("source")
			require.True(t, source.Acquired())
			defer auth.ReleaseLease(source.Claim())
			target := auth.TryClaimLeaseNow("target")
			require.True(t, target.Acquired())
			defer auth.ReleaseLease(target.Claim())

			var calls int
			runtime := newExecutionTestRuntime(&executionTestBackend{name: "backend-a", restore: func(_ context.Context, request backend.RestoreRequest) error {
				calls++
				require.Equal(t, "source", request.FromLeaseUUID)
				require.Equal(t, "target", request.LeaseUUID)
				return nil
			}}, &executionTestBackend{name: "backend-b"})
			execution := bindExecutionForTest(t, coordinator, runtime)
			setProviderControlPlaneForTest(t, execution, pruneLeaseReaderFunc(func(
				_ context.Context, leaseUUID string,
			) (*billingtypes.Lease, error) {
				if leaseUUID == "target" {
					return liveRecoveryReader()(t.Context(), leaseUUID)
				}
				require.Equal(t, "source", leaseUUID)
				if test.duringRead != nil {
					test.duringRead(t, store)
				}
				return &billingtypes.Lease{
					Uuid: leaseUUID, Tenant: "tenant-test", ProviderUuid: freshTestProviderUUID,
					State: billingtypes.LEASE_STATE_REJECTED,
				}, nil
			}))
			_, recovery, err := coordinator.bindReconciliation(nil, inventoryProjectorForTest(t, store))
			require.NoError(t, err)
			result := recovery.Recover(t.Context(), store.Lookup("target").RecordRevision(), target.Claim(), source.Claim())
			if test.wantErr != "" {
				require.Zero(t, calls, "detached source evidence must gate absent-source retries")
				require.True(t, result.Preserved())
				require.EqualError(t, result.Err(), test.wantErr)
				require.Equal(t, metadata, store.Lookup("target").AttemptMetadata())
			} else {
				require.True(t, result.Accepted(), result.Err())
				require.Equal(t, 1, calls)
			}
		})
	}
}
