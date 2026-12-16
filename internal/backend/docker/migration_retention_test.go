package docker

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/hmacauth"
	"github.com/manifest-network/fred/internal/migration"
)

func TestMigrationPinKeepsPhysicalAndRetentionBudgetCharges(t *testing.T) {
	const secret = "docker-migration-accounting-fixture-secret"
	keys, err := hmacauth.NewVerifyKeys(secret, "")
	require.NoError(t, err)
	verifier, authority, err := migration.NewBoundary(keys)
	require.NoError(t, err)
	b, _ := newBackendWithRetention(t)
	store, err := newBoundRetentionStoreForTest(t, shared.RetentionStoreConfig{
		DBPath: filepath.Join(t.TempDir(), "retention.db"), MigrationAuthority: authority,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	bindBackendToRetentionFixtureStore(t, b, store)
	withMicroSKU(b, 1024)
	fixture := retentionEntryFixture(uuid.NewString(), "tenant-a", time.Now())
	fixture.Partition = "customer"
	fixture.RetainedVolumeNames = append(fixture.RetainedVolumeNames, retainedName(canonicalVolumeName(fixture.OriginalLeaseUUID, "web", 1)))
	entry := putActiveRetentionViaSettlement(t, store, fixture)
	b.refreshRetentionAccounting()
	before := b.pool.Stats()
	require.Equal(t, int64(2048), before.RetainedDiskMB)
	id, err := migration.ParseID(uuid.NewString())
	require.NoError(t, err)
	source, err := store.ObserveRetainedSource(migration.Intent{
		MigrationID: id, Version: migration.Version, ProviderUUID: entry.ProviderUUID, Tenant: entry.Tenant,
		SourceLease: entry.OriginalLeaseUUID, PlacementRevision: 2,
		Source:      migration.Peer{Backend: b.storageAuthority.BackendName(), StorageID: b.storageIdentity.String()},
		Destination: migration.Peer{Backend: "other", StorageID: uuid.NewString()}, IntentSHA256: strings.Repeat("a", 64),
	})
	require.NoError(t, err)
	body, err := json.Marshal(source)
	require.NoError(t, err)
	request := func(action string) *http.Request {
		path, err := backendidentity.BoundPath(b.storageIdentity, action)
		require.NoError(t, err)
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		req.Header.Set(hmacauth.SignatureHeader, hmacauth.SignRequest(secret, req, body))
		return req
	}
	cmd, err := verifier.VerifyPin(request(migration.PinPath), body)
	require.NoError(t, err)
	_, err = b.closeSettlement.PinRetainedSource(cmd)
	require.NoError(t, err)
	checkCharges := func() {
		t.Helper()
		claims, err := b.snapshotVolumeClaims()
		require.NoError(t, err)
		for _, name := range entry.RetainedVolumeNames {
			for _, owner := range []string{"", uuid.NewString()} {
				claim, permitted := claims.mayDestroy(canonicalFromRetained(name), owner)
				require.False(t, permitted)
				require.Equal(t, volumeClaim{kind: claimRetained, owner: entry.OriginalLeaseUUID}, claim)
			}
		}
		b.refreshRetentionAccounting()
		require.Equal(t, before, b.pool.Stats())
		mb, count, partitions, err := b.computeRetainedDiskMB()
		require.NoError(t, err)
		require.Equal(t, int64(2048), mb)
		require.Equal(t, 1, count)
		require.Equal(t, 1, partitions)
		for _, budget := range []retentionBudget{{DiskCapMB: 3000}, {PerPartDiskMB: 3000}} {
			_, breached := b.breachRetentionCapsWithResourceProfiles(entry.Tenant, entry.Partition, entry.Items, entry.ResourceProfiles, budget)
			require.True(t, breached)
		}
	}
	checkCharges()
	cancel, err := verifier.VerifyAbortSource(request(migration.AbortSourcePath), body)
	require.NoError(t, err)
	require.NoError(t, b.closeSettlement.AbortRetainedSource(cancel))
	checkCharges()
}

func TestMigrationPinPermitsLayoutPlanning(t *testing.T) {
	input := migrationFitCase(t)
	input.source.Status = shared.RetentionStatusMigrating
	input.source.MigrationKey = strings.Repeat("a", 64)
	require.NotZero(t, input.plan(t).layoutDigest)
}
