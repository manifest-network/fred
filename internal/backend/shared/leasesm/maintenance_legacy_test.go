package leasesm

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/maintenanceid"
)

func TestMaintenanceTargetOfALegacySourceCarriesRuntimeAuthority(t *testing.T) {
	const (
		leaseUUID    = "550e8400-e29b-41d4-a716-446655440000"
		providerUUID = "22222222-2222-4222-8222-222222222222"
		oldURL       = "https://old.example/callbacks/provision"
		newURL       = "https://new.example/callbacks/provision"
	)
	dir := t.TempDir()
	callbacks, releases, storage, gate := newBoundLeaseSMMaintenanceStores(t, dir, "docker-a")

	oldAuthority, err := shared.NewLegacyRuntimeAuthority(
		"tenant-a", providerUUID, oldURL, oldURL,
	)
	require.NoError(t, err)
	items := []backend.LeaseItem{{SKU: "sku-a", ServiceName: "app", Quantity: 1}}
	profiles := []shared.SKUResourceSnapshot{{
		SKU: "sku-a", CPUCores: 1, MemoryMB: 512, DiskMB: 1024,
	}}
	legacySource := shared.Release{
		Version:  1,
		Manifest: []byte(`{"services":{"app":{"image":"nginx:1.27"}}}`),
		Image:    "stack", Status: "active", CreatedAt: time.Now().Add(-time.Minute),
	}
	// Seed the release as the first 0.14 start left it for a lease adopted
	// from v0.13: items, resource profiles and tokenless authority recorded.
	legacySource.Items = items
	legacySource.ResourceProfiles = profiles
	legacySource.LegacyRuntimeAuthority = &oldAuthority
	require.NoError(t, releases.Close())
	db, err := bolt.Open(filepath.Join(dir, "releases.db"), 0o600, nil)
	require.NoError(t, err)
	encoded, err := json.Marshal(struct {
		SchemaVersion uint8            `json:"schema_version"`
		Releases      []shared.Release `json:"releases"`
	}{SchemaVersion: 1, Releases: []shared.Release{legacySource}})
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("releases")).Put([]byte(leaseUUID), encoded)
	}))
	require.NoError(t, db.Close())
	releases, err = shared.OpenIdentityBoundReleaseStore(
		shared.ReleaseStoreConfig{DBPath: filepath.Join(dir, "releases.db")}, storage, gate,
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, callbacks.Close())
		require.NoError(t, releases.Close())
	})
	settlement, err := shared.NewMaintenanceSettlement(callbacks, releases)
	require.NoError(t, err)
	active, sourceClaim, err := settlement.ClaimLatestActive(leaseUUID)
	require.NoError(t, err)
	newAuthority, err := shared.NewLegacyRuntimeAuthority(
		"tenant-a", providerUUID, newURL, newURL,
	)
	require.NoError(t, err)
	target := active
	target.Version = 0
	target.Status = "deploying"
	target.CreatedAt = time.Now()
	target.LegacyRuntimeAuthority = &newAuthority
	maintenanceID, err := maintenanceid.New()
	require.NoError(t, err)
	request, err := settlement.NewMaintenanceRequestAuthority(
		maintenanceID, shared.MaintenanceIntentRestart, leaseUUID, newURL, nil,
	)
	require.NoError(t, err)
	candidate, err := settlement.NewMaintenanceIntentCandidate(request, sourceClaim, target)
	require.NoError(t, err)
	admission, err := settlement.BeginMaintenanceIntent(candidate)
	require.NoError(t, err)
	appendClaim, err := settlement.StartMaintenanceAppend(
		createdMaintenanceDispatch(t, admission),
	)
	require.NoError(t, err)
	targetClaim, err := settlement.AppendMaintenance(appendClaim)
	require.NoError(t, err)
	targetClaim, err = settlement.BindMaintenanceIntentTarget(targetClaim)
	require.NoError(t, err)
	bindLeaseSMMaintenanceExecutor(t, settlement)
	execution, err := settlement.StartMaintenanceExecution(targetClaim)
	require.NoError(t, err)
	physical := settlement.ExecuteMaintenance(testMaintenanceLifetime(t, t.Context()), execution)
	success, ok := physical.(shared.MaintenanceExecutionSuccess)
	require.True(t, ok)
	committed, err := settlement.ActivateMaintenance(success)
	require.NoError(t, err)

	// The committed target of a maintenance on a legacy source carries full
	// runtime authority, on the new callback route.
	target, ok = committed.TargetRelease()
	require.True(t, ok)
	authority, ok := target.RuntimeIdentity()
	require.True(t, ok)
	assert.Equal(t, newURL, authority.CallbackURL())
	assert.Equal(t, newURL, authority.LifecycleCallbackURL())

	containers := []string{"container-a"}
	services := map[string][]string{"app": {"container-a"}}
	stack, err := validateCompleteReleaseProjection(target, containers, services)
	require.NoError(t, err)
	result := newReplaceSuccessProjection(ReplaceSuccessProjection{
		ContainerIDs: containers, ServiceContainers: services,
	})
	result.release = &target
	result.stackManifest = stack
	state := &ProvisionState{}
	applyReplaceReleaseAuthority(state, result)
	assert.Equal(t, "tenant-a", state.Tenant)
	assert.Equal(t, providerUUID, state.ProviderUUID)
	assert.Equal(t, items, state.Items)
	assert.Equal(t, profiles, state.ResourceProfiles)
	require.NotNil(t, state.StackManifest)
}
