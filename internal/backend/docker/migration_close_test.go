package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/substratemutation"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

func protectedCloseBackend(t *testing.T, volumes *mockVolumeManager, quantity int) *Backend {
	t.Helper()
	const secret = "migration-close-fixture-secret-key"
	keys, err := hmacauth.NewVerifyKeys(secret, "")
	require.NoError(t, err)
	verify, authority, err := migration.NewBoundary(keys)
	require.NoError(t, err)
	b := newBackendForProvisionTest(t, &mockDockerClient{ListManagedContainersFn: func(context.Context) ([]ContainerInfo, error) { return nil, nil }}, nil)
	b.volumes = volumes
	b.compose = &mockComposeExecutor{DownFn: func(context.Context, string, time.Duration) error { return nil }}
	b.cfg.RetainOnClose = false
	b.cfg.MaxRetainedLeasesPerTenant = 1
	b.cfg.MaxRetainedDiskMB = 1
	b.cfg.MaxRetainedDiskMBPerTenant = 1
	limit := shared.RecoveryLimit{Count: 1, DiskMB: int64(quantity) * 1024}
	store, err := newBoundRetentionStoreForTest(t, shared.RetentionStoreConfig{
		DBPath: filepath.Join(t.TempDir(), "retention.db"), MigrationAuthority: authority,
		RunningSource: shared.RunningSourceConfig{Host: limit, Tenant: limit, Partition: limit},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	bindBackendToRetentionFixtureStore(t, b, store)
	operations, ok := b.operationSettlement.(*shared.OperationSettlement)
	require.True(t, ok)
	seedCloseLeaseFixture(t, b, closeRecoveryStores{callbacks: b.callbackStore, releases: b.releaseStore, operations: operations}, closeDeprovisionLeaseUUID, "", quantity)
	id, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	source, err := b.closeSettlement.ObserveRunningSource(migration.Intent{
		Version: migration.Version, MigrationID: id, Tenant: "tenant-a", ProviderUUID: closeDeprovisionProviderUUID,
		SourceLease: closeDeprovisionLeaseUUID, PlacementRevision: 1, IntentSHA256: strings.Repeat("a", 64),
		Source:      migration.Peer{Backend: b.storageAuthority.BackendName(), StorageID: b.storageIdentity.String()},
		Destination: migration.Peer{Backend: "other", StorageID: uuid.NewString()},
	})
	require.NoError(t, err)
	body, err := json.Marshal(source)
	require.NoError(t, err)
	path, err := backendidentity.BoundPath(b.storageIdentity, migration.PinRunningPath)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	req.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(secret, req, body))
	cmd, err := verify.VerifyPinRunning(req, body)
	require.NoError(t, err)
	_, err = b.closeSettlement.PinRunningSource(cmd)
	require.NoError(t, err)
	return b
}

func TestProtectedMigrationRetainsDespitePolicyAndFullHistory(t *testing.T) {
	lease := closeDeprovisionLeaseUUID
	data := canonicalVolumeName(lease, "app", 0)
	scratch := canonicalVolumeName(lease, "app", 1)
	volumes := newVolumeSet(data, scratch)
	manager := volumes.manager()
	manager.defaultDir = t.TempDir()
	for _, v := range []string{data, scratch} {
		require.NoError(t, os.MkdirAll(filepath.Join(manager.HostPath(v), writablePathSubdir), 0700))
	}
	require.NoError(t, os.MkdirAll(filepath.Join(manager.HostPath(data), "db"), 0700))
	b := protectedCloseBackend(t, manager, 2)
	old := putActiveRetentionViaSettlement(t, b.retentionStore, retentionEntryFixture(uuid.NewString(), "tenant-a", time.Now().Add(-time.Hour)))
	require.NoError(t, b.doDeprovisionForTest(t, t.Context(), lease))
	ordinary, err := b.retentionStore.Get(old.OriginalLeaseUUID)
	require.NoError(t, err)
	require.NotNil(t, ordinary)
	require.Equal(t, shared.RetentionStatusActive, ordinary.Status)
	protected, err := b.retentionStore.Get(lease)
	require.NoError(t, err)
	require.NotNil(t, protected)
	require.Equal(t, shared.RetentionStatusMigrating, protected.Status)
	require.Equal(t, []string{retainedName(data)}, protected.RetainedVolumeNames)
	require.Equal(t, []string{scratch}, volumes.names())
	actual, err := volumes.list()
	require.NoError(t, err)
	require.Equal(t, protected.RetainedVolumeNames, actual)
	require.GreaterOrEqual(t, b.pool.Stats().RetainedDiskMB, int64(2048))
	_, found, err := b.callbackStore.GetCloseIntent(lease)
	require.NoError(t, err)
	require.False(t, found)
}

func TestProtectedMigrationRetriesExactInventoryAfterPartialRename(t *testing.T) {
	lease := closeDeprovisionLeaseUUID
	first := canonicalVolumeName(lease, "app", 0)
	second := canonicalVolumeName(lease, "app", 1)
	volumes := newVolumeSet(first, second)
	manager := volumes.manager()
	b := protectedCloseBackend(t, manager, 2)
	injected := errors.New("lost rename")
	manager.RenameVolumeFn = func(from, to string) error {
		if from == second {
			return injected
		}
		return volumes.rename(from, to)
	}
	require.Error(t, b.doDeprovisionForTest(t, t.Context(), lease))
	pending, err := b.retentionStore.Get(lease)
	require.NoError(t, err)
	require.NotNil(t, pending)
	require.Equal(t, shared.RetentionStatusMigrating, pending.Status)
	require.ElementsMatch(t, []string{retainedName(first), retainedName(second)}, pending.RetainedVolumeNames)
	actual, err := volumes.list()
	require.NoError(t, err)
	require.ElementsMatch(t, []string{retainedName(first), second}, actual)
	manager.RenameVolumeFn = volumes.rename
	require.NoError(t, b.doDeprovisionForTest(t, t.Context(), lease))
	current, err := b.retentionStore.Get(lease)
	require.NoError(t, err)
	require.Equal(t, pending, current)
	require.Empty(t, volumes.names())
	actual, err = volumes.list()
	require.NoError(t, err)
	require.ElementsMatch(t, pending.RetainedVolumeNames, actual)
}

func TestProtectedMigrationRejectsUnprovedInventoryBeforeMutation(t *testing.T) {
	for _, kind := range []string{"partial", "unowned", "unexpected retained", "missing", "deletion"} {
		t.Run(kind, func(t *testing.T) {
			lease := closeDeprovisionLeaseUUID
			data := canonicalVolumeName(lease, "app", 0)
			volumes := newVolumeSet(data)
			manager := volumes.manager()
			switch kind {
			case "partial":
				manager.ListForProofFn = func(context.Context) ([]string, error) { return []string{data}, errors.New("partial inventory") }
			case "unowned":
				volumes.present[canonicalVolumeName(lease, "other", 0)] = true
			case "unexpected retained":
				volumes.present[retainedName(data)] = true
			case "missing":
				delete(volumes.present, data)
			case "deletion":
				manager.PrecheckDestroyFn = func(managedVolumeName) (destroyPrecheckVerdict, error) { return destroyPrecheckUncounted, nil }
			}
			b := protectedCloseBackend(t, manager, 1)
			before, err := volumes.list()
			require.NoError(t, err)
			require.Error(t, b.doDeprovisionForTest(t, t.Context(), lease))
			current, err := volumes.list()
			require.NoError(t, err)
			require.Equal(t, before, current)
			require.Empty(t, volumes.names())
			row, err := b.retentionStore.Get(lease)
			require.NoError(t, err)
			require.Nil(t, row)
			releases, err := b.releaseStore.List(lease)
			require.NoError(t, err)
			require.NotEmpty(t, releases)
		})
	}
}

// withProtectedExecution runs the assertions inside an actual Started generation.
// The fixture stops before settlement so that a refused operation cannot be
// mistaken for a completed close.
func withProtectedExecution(t *testing.T, b *Backend, check func(context.Context, *storageMutations, shared.ClosePhysicalSubject)) {
	t.Helper()
	s, err := shared.NewCloseSettlement(b.callbackStore, b.releaseStore, b.retentionStore)
	require.NoError(t, err)
	b.closeSettlement = s
	ops, err := storageMutationOperationsForTest(b)
	require.NoError(t, err)
	checked := false
	require.NoError(t, shared.BindCloseSubstrateExecutor(
		s, &backendProvisionStore{backend: b}, b.authorizeStorageMutation, b.completeStorageMutation,
		func(runner substratemutation.Runner, subject shared.ClosePhysicalSubject) *storageMutations {
			return newCloseStorageMutations(runner, subject, ops)
		},
		func(ctx context.Context, m *storageMutations, subject shared.ClosePhysicalSubject) error {
			require.True(t, subject.ProtectedRetention())
			check(ctx, m, subject)
			checked = true
			return errors.New("stop after guard checks")
		}, b.classifyClosePhysical,
	))
	req, err := s.NewCloseRequest(closeDeprovisionLeaseUUID, false)
	require.NoError(t, err)
	admitted, err := s.BeginClose(req)
	require.NoError(t, err)
	execution, err := s.StartCloseExecution(admitted.Claim())
	require.NoError(t, err)
	_ = s.ExecuteClose(t.Context(), execution)
	require.True(t, checked)
}

func TestProtectedMigrationRejectsDestructionAndRetargeting(t *testing.T) {
	lease := closeDeprovisionLeaseUUID
	data, scratch := canonicalVolumeName(lease, "app", 0), canonicalVolumeName(lease, "app", 1)
	volumes := newVolumeSet(data, scratch)
	manager := volumes.manager()
	manager.defaultDir = t.TempDir()
	b := protectedCloseBackend(t, manager, 2)
	withProtectedExecution(t, b, func(ctx context.Context, m *storageMutations, subject shared.ClosePhysicalSubject) {
		accepted, err := b.closeSettlement.RecordRetention(subject.Intent(), "", []string{retainedName(data)})
		require.NoError(t, err)
		require.True(t, accepted)
		// Even a subsequent writable-path-only observation cannot remove a
		// member of the frozen cohort.
		for _, name := range []string{data, scratch} {
			require.NoError(t, os.MkdirAll(filepath.Join(manager.HostPath(name), writablePathSubdir), 0700))
			require.True(t, b.isWritablePathOnly(name))
		}
		require.NoError(t, m.requireProtectedDestroy(scratch))
		require.NoError(t, m.requireProtectedRename(data, retainedName(data)))
		require.ErrorIs(t, m.destroyVolume(ctx, data), shared.ErrRunningSourceConflict)
		require.ErrorIs(t, m.destroyVolume(ctx, retainedName(data)), shared.ErrRunningSourceConflict)
		require.ErrorIs(t, m.renameVolume(ctx, data, retainedName(scratch)), shared.ErrRunningSourceConflict)
		require.ErrorIs(t, m.renameVolume(ctx, scratch, retainedName(scratch)), shared.ErrRunningSourceConflict)

		// Scratch can acquire durable data between the initial check and
		// the guarded step. Both that step and a later attempt must refuse.
		prechecks := 0
		manager.PrecheckDestroyFn = func(managedVolumeName) (destroyPrecheckVerdict, error) {
			prechecks++
			return destroyPrecheckNeedsLock, os.MkdirAll(filepath.Join(manager.HostPath(scratch), "db"), 0700)
		}
		require.ErrorIs(t, m.destroyVolume(ctx, scratch), shared.ErrRunningSourceConflict)
		require.Equal(t, 1, prechecks)
		require.False(t, b.isWritablePathOnly(scratch))
		require.ErrorIs(t, m.requireProtectedDestroy(scratch), shared.ErrRunningSourceConflict)
		require.ErrorIs(t, m.destroyVolume(ctx, scratch), shared.ErrRunningSourceConflict)
		require.Equal(t, 1, prechecks)
	})
	require.Empty(t, volumes.names())
	actual, err := volumes.list()
	require.NoError(t, err)
	require.ElementsMatch(t, []string{data, scratch}, actual)
}

func TestProtectedMigrationRejectsAdoptedNameBeforeRetention(t *testing.T) {
	lease := closeDeprovisionLeaseUUID
	data, adopted := canonicalVolumeName(lease, "app", 0), canonicalVolumeName(lease, "web", 0)
	volumes := newVolumeSet(data, adopted)
	b := protectedCloseBackend(t, volumes.manager(), 1)
	// Normal admission already forbids a competing restore. Supply an
	// independently constructed restore journal at the physical inventory
	// boundary to prove the worker also rejects a skewed ownership view.
	_, claims := newBackendWithRetention(t)
	restoringInto(t, claims, volumeClaimSourceLease, lease)
	withProtectedExecution(t, b, func(ctx context.Context, m *storageMutations, subject shared.ClosePhysicalSubject) {
		original := b.retentionStore
		b.retentionStore = claims
		defer func() { b.retentionStore = original }()
		own, foreign, err := b.volumeOp(lease, b.logger).partition([]string{data, adopted})
		require.NoError(t, err)
		require.Equal(t, []string{data}, own)
		require.Equal(t, []string{adopted}, foreign)
		require.ErrorIs(t, b.doClosePhysical(m, ctx, subject), shared.ErrRunningSourceConflict)
	})
	row, err := b.retentionStore.Get(lease)
	require.NoError(t, err)
	require.Nil(t, row)
	require.Empty(t, volumes.names())
	actual, err := volumes.list()
	require.NoError(t, err)
	require.ElementsMatch(t, []string{data, adopted}, actual)
}
