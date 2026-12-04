package shared

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bolt "go.etcd.io/bbolt"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
)

func newTestRetentionStore(t *testing.T) *RetentionStore {
	t.Helper()
	dir := t.TempDir()
	s, err := newUnboundRetentionStoreForTest(RetentionStoreConfig{DBPath: dir + "/retention.db"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func testRestoreCallbackAuthority() (OperationID, string, string) {
	id := mustSharedOperationID("11111111-1111-4111-8111-111111111111")
	return id,
		"https://fred.example/callbacks/provision?operation_id=" + id.String(),
		"https://fred.example/callbacks/provision?lifecycle_id=" + id.String()
}

// getRaw returns the raw stored bytes for a key (test-only, white-box) so a test
// can assert a record is byte-identical/untouched after a refused write.
func (s *RetentionStore) getRaw(orig string) ([]byte, error) {
	var out []byte
	err := s.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(retentionBucketName).Get([]byte(orig))
		out = append([]byte(nil), raw...)
		return nil
	})
	return out, err
}

func sampleEntry(orig string) RetentionEntry {
	return RetentionEntry{
		OriginalLeaseUUID:   orig,
		Tenant:              "tenant-a",
		ProviderUUID:        "provider-1",
		Items:               []backend.LeaseItem{{SKU: "sku-1", Quantity: 2}},
		StackManifest:       &manifest.StackManifest{},
		CallbackURL:         "https://example.com/cb",
		RetainedVolumeNames: []string{"vol-a", "vol-b"},
		Status:              RetentionStatusActive,
		Generation:          0,
		CreatedAt:           time.Now(),
	}
}

// sizedEntry is sampleEntry with the resource snapshot every close records.
func sizedEntry(orig string) RetentionEntry {
	entry := sampleEntry(orig)
	entry.ResourceProfiles = sampleResourceProfiles()
	return entry
}

func sampleResourceProfiles() []SKUResourceSnapshot {
	return []SKUResourceSnapshot{{SKU: "sku-1", CPUCores: 1, MemoryMB: 512, DiskMB: 1024}}
}

func testResourceProfilesForItems(items []backend.LeaseItem) []SKUResourceSnapshot {
	skus := make(map[string]struct{}, len(items))
	for _, item := range items {
		skus[item.SKU] = struct{}{}
	}
	ordered := make([]string, 0, len(skus))
	for sku := range skus {
		ordered = append(ordered, sku)
	}
	sort.Strings(ordered)
	profiles := make([]SKUResourceSnapshot, 0, len(ordered))
	for _, sku := range ordered {
		profiles = append(profiles, SKUResourceSnapshot{
			SKU: sku, CPUCores: 1, MemoryMB: 512, DiskMB: 1024,
		})
	}
	return profiles
}

func claimForRestoreForTest(
	store *RetentionStore,
	originalLease, destinationLease string,
	maxAge time.Duration,
) (*RetentionEntry, error) {
	source, err := store.Get(originalLease)
	if err != nil {
		return nil, err
	}
	items := sampleEntry(originalLease).Items
	if source != nil {
		items = source.Items
	}
	operationID, callbackURL, lifecycleCallbackURL := testRestoreCallbackAuthority()
	return store.claimForRestoreWithAuthorityForTest(
		originalLease,
		destinationLease,
		maxAge,
		items,
		testResourceProfilesForItems(items),
		operationID,
		callbackURL,
		lifecycleCallbackURL,
	)
}

// TestRetentionStore_CRUD covers Put/Get/Delete + idempotent Delete + Get-absent returns nil,nil.
func TestRetentionStore_CRUD(t *testing.T) {
	s := newTestRetentionStore(t)

	// Get absent → nil, nil
	got, err := s.Get("nonexistent")
	require.NoError(t, err)
	assert.Nil(t, got)

	e := sampleEntry("lease-1")
	require.NoError(t, s.putForTest(e))

	// Get existing
	got, err = s.Get("lease-1")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "lease-1", got.OriginalLeaseUUID)
	assert.Equal(t, "tenant-a", got.Tenant)
	assert.Equal(t, RetentionStatusActive, got.Status)
	assert.Equal(t, []string{"vol-a", "vol-b"}, got.RetainedVolumeNames)

	// Delete
	require.NoError(t, s.deleteForTest("lease-1"))
	got, err = s.Get("lease-1")
	require.NoError(t, err)
	assert.Nil(t, got)

	// Idempotent delete (no error if absent)
	require.NoError(t, s.deleteForTest("lease-1"))
}

// TestRetentionStore_ClaimForRestoreWithAuthority covers the atomic
// active→restoring transition with complete destination authority.
func TestRetentionStore_ClaimForRestoreWithAuthority(t *testing.T) {
	s := newTestRetentionStore(t)

	// Absent → ErrNoRetention
	_, err := claimForRestoreForTest(s, "nope", "new-lease-1", 0)
	assert.ErrorIs(t, err, ErrNoRetention)

	// Successful claim: active → restoring
	e := sampleEntry("lease-1")
	e.Generation = 0
	require.NoError(t, s.putForTest(e))

	claimed, err := claimForRestoreForTest(s, "lease-1", "new-lease-42", 0)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	assert.Equal(t, RetentionStatusRestoring, claimed.Status)
	assert.Equal(t, "new-lease-42", claimed.NewLeaseUUID)
	assert.Equal(t, 1, claimed.Generation)
	assert.False(t, claimed.RestoringSince.IsZero())

	// Persisted correctly
	got, err := s.Get("lease-1")
	require.NoError(t, err)
	assert.Equal(t, RetentionStatusRestoring, got.Status)
	assert.Equal(t, 1, got.Generation)

	// Second claim → ErrNotRestorable (already restoring)
	_, err = claimForRestoreForTest(s, "lease-1", "new-lease-99", 0)
	assert.ErrorIs(t, err, ErrNotRestorable)

	// Active but older than maxAge → ErrNoRetention (about to be reaped)
	old := sampleEntry("lease-old")
	old.CreatedAt = time.Now().Add(-100 * 24 * time.Hour) // 100 days ago
	require.NoError(t, s.putForTest(old))
	_, err = claimForRestoreForTest(s, "lease-old", "new-lease-x", 90*24*time.Hour)
	assert.ErrorIs(t, err, ErrNoRetention)
}

func TestRetentionStore_ClaimForRestoreWithAuthority_PersistsAtomically(t *testing.T) {
	dbPath := t.TempDir() + "/retention.db"
	store, err := newUnboundRetentionStoreForTest(RetentionStoreConfig{DBPath: dbPath})
	require.NoError(t, err)

	source := sampleEntry("source")
	source.Items[0].ServiceName = "app"
	source.ResourceProfiles = sampleResourceProfiles()
	require.NoError(t, store.putForTest(source))
	destinationItems := []backend.LeaseItem{{
		SKU: "destination-sku", Quantity: 2, ServiceName: "app",
	}}
	destinationProfiles := []SKUResourceSnapshot{{
		SKU: "destination-sku", CPUCores: 2, MemoryMB: 2048, DiskMB: 4096,
	}}
	operationID, callbackURL, lifecycleCallbackURL := testRestoreCallbackAuthority()

	claimed, err := store.claimForRestoreWithAuthorityForTest(
		"source", "destination", 0, destinationItems, destinationProfiles,
		operationID, callbackURL, lifecycleCallbackURL,
	)
	require.NoError(t, err)
	require.Equal(t, destinationItems, claimed.DestinationItems)
	require.Equal(t, destinationProfiles, claimed.DestinationResourceProfiles)
	// Caller mutation cannot rewrite the opaque durable claim.
	destinationItems[0].SKU = "mutated"
	destinationProfiles[0].DiskMB = 1
	require.NoError(t, store.Close())

	store, err = newUnboundRetentionStoreForTest(RetentionStoreConfig{DBPath: dbPath})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	reopened, err := store.Get("source")
	require.NoError(t, err)
	require.NotNil(t, reopened)
	assert.Equal(t, "destination-sku", reopened.DestinationItems[0].SKU)
	assert.Equal(t, int64(4096), reopened.DestinationResourceProfiles[0].DiskMB)
	assert.Equal(t, operationID, reopened.DestinationOperationID)
	assert.Equal(t, callbackURL, reopened.DestinationCallbackURL)
	assert.Equal(t, lifecycleCallbackURL, reopened.DestinationLifecycleCallbackURL)
}

func TestRetentionStore_ClaimForRestoreWithAuthority_RejectsMismatchedShapeWithoutMutation(t *testing.T) {
	store := newTestRetentionStore(t)
	source := sampleEntry("source")
	source.Items[0].ServiceName = "app"
	require.NoError(t, store.putForTest(source))
	operationID, callbackURL, lifecycleCallbackURL := testRestoreCallbackAuthority()

	_, err := store.claimForRestoreWithAuthorityForTest(
		"source",
		"destination",
		0,
		[]backend.LeaseItem{{SKU: "destination-sku", Quantity: 2, ServiceName: "other"}},
		[]SKUResourceSnapshot{{SKU: "destination-sku", CPUCores: 1, MemoryMB: 512, DiskMB: 1024}},
		operationID, callbackURL, lifecycleCallbackURL,
	)
	require.ErrorContains(t, err, "destination shape")
	stored, getErr := store.Get("source")
	require.NoError(t, getErr)
	require.NotNil(t, stored)
	assert.Equal(t, RetentionStatusActive, stored.Status)
	assert.Zero(t, stored.Generation)
	assert.Empty(t, stored.DestinationItems)
}

func TestRetentionStore_ClaimForRestoreWithAuthority_RejectsOperationIDCallbackMismatch(t *testing.T) {
	store := newTestRetentionStore(t)
	source := sampleEntry("source")
	source.Items[0].ServiceName = "app"
	source.ResourceProfiles = sampleResourceProfiles()
	require.NoError(t, store.putForTest(source))
	operationID, _, _ := testRestoreCallbackAuthority()
	callbackID := mustSharedOperationID("22222222-2222-4222-8222-222222222222")

	_, err := store.claimForRestoreWithAuthorityForTest(
		"source", "destination", 0,
		[]backend.LeaseItem{{SKU: "destination-sku", Quantity: 2, ServiceName: "app"}},
		[]SKUResourceSnapshot{{SKU: "destination-sku", CPUCores: 1, MemoryMB: 512, DiskMB: 1024}},
		operationID,
		"https://fred.example/callbacks/provision?operation_id="+callbackID.String(),
		"https://fred.example/callbacks/provision?lifecycle_id="+callbackID.String(),
	)
	require.ErrorContains(t, err, "differs from callback authority")
	stored, getErr := store.Get("source")
	require.NoError(t, getErr)
	require.NotNil(t, stored)
	assert.Equal(t, RetentionStatusActive, stored.Status)
	assert.Zero(t, stored.Generation)
}

func TestRetentionStore_RestoringRowsRequireCompleteAuthority(t *testing.T) {
	differentID := mustSharedOperationID("22222222-2222-4222-8222-222222222222")
	tests := map[string]struct {
		mutate  func(*RetentionEntry)
		wantErr string
	}{
		"empty source": {
			mutate:  func(entry *RetentionEntry) { entry.OriginalLeaseUUID = "" },
			wantErr: "source and destination lease UUIDs",
		},
		"empty destination": {
			mutate:  func(entry *RetentionEntry) { entry.NewLeaseUUID = "" },
			wantErr: "source and destination lease UUIDs",
		},
		"same source and destination": {
			mutate:  func(entry *RetentionEntry) { entry.NewLeaseUUID = entry.OriginalLeaseUUID },
			wantErr: "must differ",
		},
		"non-positive generation": {
			mutate:  func(entry *RetentionEntry) { entry.Generation = 0 },
			wantErr: "generation must be positive",
		},
		"missing destination items": {
			mutate:  func(entry *RetentionEntry) { entry.DestinationItems = nil },
			wantErr: "exact destination items and resource profiles",
		},
		"missing destination profiles": {
			mutate:  func(entry *RetentionEntry) { entry.DestinationResourceProfiles = nil },
			wantErr: "exact destination items and resource profiles",
		},
		"empty operation ID": {
			mutate:  func(entry *RetentionEntry) { entry.DestinationOperationID = OperationID{} },
			wantErr: "canonical UUIDv4",
		},
		"missing operation callback": {
			mutate:  func(entry *RetentionEntry) { entry.DestinationCallbackURL = "" },
			wantErr: "exact operation/lifecycle callback pair",
		},
		"missing lifecycle callback": {
			mutate:  func(entry *RetentionEntry) { entry.DestinationLifecycleCallbackURL = "" },
			wantErr: "exact operation/lifecycle callback pair",
		},
		"callback pair has different identities": {
			mutate: func(entry *RetentionEntry) {
				entry.DestinationLifecycleCallbackURL =
					"https://fred.example/callbacks/provision?lifecycle_id=" + differentID.String()
			},
			wantErr: "callback pair",
		},
		"operation ID differs from callback": {
			mutate:  func(entry *RetentionEntry) { entry.DestinationOperationID = differentID },
			wantErr: "differs from callback authority",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			store := newTestRetentionStore(t)
			source := sampleEntry("source")
			source.ResourceProfiles = sampleResourceProfiles()
			require.NoError(t, store.putForTest(source))
			claimed, err := claimForRestoreForTest(store, "source", "destination", 0)
			require.NoError(t, err)
			test.mutate(claimed)

			err = store.putForTest(*claimed)
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestRetentionStore_ReadsRejectIncompleteRestoringAuthority(t *testing.T) {
	store := newTestRetentionStore(t)
	source := sampleEntry("source")
	source.ResourceProfiles = sampleResourceProfiles()
	require.NoError(t, store.putForTest(source))
	claimed, err := claimForRestoreForTest(store, "source", "destination", 0)
	require.NoError(t, err)
	claimed.DestinationLifecycleCallbackURL = ""
	corrupt, err := marshalRetentionEntry(*claimed)
	require.NoError(t, err)
	putRawRecord(t, store, "source", corrupt)

	_, err = store.Get("source")
	require.ErrorContains(t, err, "exact operation/lifecycle callback pair")
	_, err = store.List()
	require.ErrorContains(t, err, "exact operation/lifecycle callback pair")
}

func TestRetentionStore_ReadsRejectNonCanonicalDurableOperationID(t *testing.T) {
	store := newTestRetentionStore(t)
	source := sampleEntry("source")
	source.ResourceProfiles = sampleResourceProfiles()
	require.NoError(t, store.putForTest(source))
	claimed, err := claimForRestoreForTest(store, "source", "destination", 0)
	require.NoError(t, err)
	encoded, err := marshalRetentionEntry(*claimed)
	require.NoError(t, err)
	encoded = []byte(strings.Replace(
		string(encoded),
		`"destination_operation_id":"`+claimed.DestinationOperationID.String()+`"`,
		`"destination_operation_id":"NOT-A-UUID"`,
		1,
	))
	putRawRecord(t, store, "source", encoded)

	_, err = store.Get("source")
	require.ErrorContains(t, err, "canonical UUIDv4")
	_, err = store.List()
	require.ErrorContains(t, err, "canonical UUIDv4")
}

// TestRetentionStore_ListByTenant verifies tenant filtering.
func TestRetentionStore_ListByTenant(t *testing.T) {
	s := newTestRetentionStore(t)

	e1 := sampleEntry("lease-t1-a")
	e1.Tenant = "tenant-1"
	require.NoError(t, s.putForTest(e1))

	e2 := sampleEntry("lease-t1-b")
	e2.Tenant = "tenant-1"
	require.NoError(t, s.putForTest(e2))

	e3 := sampleEntry("lease-t2-a")
	e3.Tenant = "tenant-2"
	require.NoError(t, s.putForTest(e3))

	t1, err := s.ListByTenant("tenant-1")
	require.NoError(t, err)
	assert.Len(t, t1, 2)

	t2, err := s.ListByTenant("tenant-2")
	require.NoError(t, err)
	assert.Len(t, t2, 1)

	t3, err := s.ListByTenant("tenant-none")
	require.NoError(t, err)
	assert.Empty(t, t3)
}

// TestRetentionStore_Persistence verifies data survives close + reopen.
func TestRetentionStore_Persistence(t *testing.T) {
	dir := t.TempDir()
	dbPath := dir + "/retention.db"

	// Open, write, close
	s1, err := newUnboundRetentionStoreForTest(RetentionStoreConfig{DBPath: dbPath})
	require.NoError(t, err)
	require.NoError(t, s1.putForTest(sampleEntry("lease-persist")))
	require.NoError(t, s1.Close())

	// Reopen and read
	s2, err := newUnboundRetentionStoreForTest(RetentionStoreConfig{DBPath: dbPath})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s2.Close() })

	got, err := s2.Get("lease-persist")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "lease-persist", got.OriginalLeaseUUID)
	assert.Equal(t, "tenant-a", got.Tenant)
}

// TestRetentionStore_EmptyPath verifies that an empty DBPath returns an error.
func TestRetentionStore_EmptyPath(t *testing.T) {
	_, err := newUnboundRetentionStoreForTest(RetentionStoreConfig{DBPath: ""})
	require.Error(t, err)
}

// TestRetentionStore_ListRestoring verifies that only restoring records are returned.
func TestRetentionStore_ListRestoring(t *testing.T) {
	s := newTestRetentionStore(t)

	require.NoError(t, s.putForTest(sampleEntry("lease-r1")))
	_, err := claimForRestoreForTest(s, "lease-r1", "destination-r1", 0)
	require.NoError(t, err)

	require.NoError(t, s.putForTest(sampleEntry("lease-r2")))
	_, err = claimForRestoreForTest(s, "lease-r2", "destination-r2", 0)
	require.NoError(t, err)

	e3 := sampleEntry("lease-a1")
	e3.Status = RetentionStatusActive
	require.NoError(t, s.putForTest(e3))

	restoring, err := s.ListRestoring()
	require.NoError(t, err)
	assert.Len(t, restoring, 2)
	for _, r := range restoring {
		assert.Equal(t, RetentionStatusRestoring, r.Status)
	}

	all, err := s.List()
	require.NoError(t, err)
	assert.Len(t, all, 3)
}

// TestListReaping returns only reaping records.
func TestListReaping(t *testing.T) {
	s := newTestRetentionStore(t)
	require.NoError(t, s.putForTest(sampleEntry("active-1"))) // active
	reaping := sampleEntry("reaping-1")
	reaping.Status = RetentionStatusReaping
	require.NoError(t, s.putForTest(reaping))
	require.NoError(t, s.putForTest(sampleEntry("restoring-1")))
	_, err := claimForRestoreForTest(s, "restoring-1", "restoring-destination", 0)
	require.NoError(t, err)

	got, err := s.ListReaping()
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "reaping-1", got[0].OriginalLeaseUUID)
}

// TestPutActiveMerged_AbsentWritesFresh verifies that PutActiveMerged on an
// absent key writes the base entry verbatim and returns ok=true.
func TestPutActiveMerged_AbsentWritesFresh(t *testing.T) {
	s := newTestRetentionStore(t)

	createdAt := time.Now().Round(time.Millisecond)
	base := RetentionEntry{
		OriginalLeaseUUID:   "lease-1",
		Tenant:              "tenant-a",
		ProviderUUID:        "prov-1",
		Items:               []backend.LeaseItem{{SKU: "sku-1", Quantity: 1}},
		ResourceProfiles:    sampleResourceProfiles(),
		StackManifest:       &manifest.StackManifest{},
		CallbackURL:         "https://example.com/cb",
		RetainedVolumeNames: []string{"fred-retained-lease-1-app-0"},
		Status:              RetentionStatusActive,
		Generation:          0,
		CreatedAt:           createdAt,
	}

	ok, err := s.putActiveMergedForTest(base)
	require.NoError(t, err)
	assert.True(t, ok, "absent key must be written fresh (ok=true)")

	got, err := s.Get("lease-1")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, RetentionStatusActive, got.Status)
	assert.Equal(t, 0, got.Generation)
	assert.True(t, got.CreatedAt.Equal(createdAt))
	assert.Equal(t, []string{"fred-retained-lease-1-app-0"}, got.RetainedVolumeNames)
	assert.Equal(t, "tenant-a", got.Tenant)
}

// TestPutActiveMerged_ActiveMergesAndPreservesCreatedAtGen verifies that against
// an existing ACTIVE record PutActiveMerged preserves the stored CreatedAt and
// Generation and writes the dedup-union of the stored and base RetainedVolumeNames.
func TestPutActiveMerged_ActiveMergesAndPreservesCreatedAtGen(t *testing.T) {
	s := newTestRetentionStore(t)

	past := time.Now().Add(-30 * 24 * time.Hour).Round(time.Millisecond)
	require.NoError(t, s.putForTest(RetentionEntry{
		OriginalLeaseUUID:   "lease-1",
		Tenant:              "tenant-a",
		Items:               []backend.LeaseItem{{SKU: "sku-1", Quantity: 1}},
		ResourceProfiles:    sampleResourceProfiles(),
		Status:              RetentionStatusActive,
		RetainedVolumeNames: []string{"a"},
		Generation:          3,
		CreatedAt:           past,
	}))

	// Base carries fresh CreatedAt/Gen=0 and an overlapping+new name set; the
	// stored CreatedAt/Generation must win and the names must be unioned.
	base := RetentionEntry{
		OriginalLeaseUUID:   "lease-1",
		Tenant:              "tenant-a",
		Items:               []backend.LeaseItem{{SKU: "sku-1", Quantity: 1}},
		ResourceProfiles:    sampleResourceProfiles(),
		Status:              RetentionStatusActive,
		RetainedVolumeNames: []string{"a", "b"},
		Generation:          0,
		CreatedAt:           time.Now(),
	}
	ok, err := s.putActiveMergedForTest(base)
	require.NoError(t, err)
	assert.True(t, ok)

	got, err := s.Get("lease-1")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.True(t, got.CreatedAt.Equal(past), "stored CreatedAt must be preserved; got %v want %v", got.CreatedAt, past)
	assert.Equal(t, 3, got.Generation, "stored Generation must be preserved")
	assert.ElementsMatch(t, []string{"a", "b"}, got.RetainedVolumeNames, "names must be the dedup union")
}

func TestPutActiveMerged_ResourceProfilesPersistUpgradeAndPreserve(t *testing.T) {
	t.Run("fresh exact row", func(t *testing.T) {
		s := newTestRetentionStore(t)
		base := sampleEntry("lease-fresh-exact")
		base.ResourceProfiles = sampleResourceProfiles()
		ok, err := s.putActiveMergedForTest(base)
		require.NoError(t, err)
		require.True(t, ok)

		// The persisted row owns a copy, not the caller's mutable slice.
		base.ResourceProfiles[0].DiskMB = 1
		got, err := s.Get(base.OriginalLeaseUUID)
		require.NoError(t, err)
		require.Equal(t, sampleResourceProfiles(), got.ResourceProfiles)
	})

	t.Run("a retry carrying the stored snapshot keeps it", func(t *testing.T) {
		s := newTestRetentionStore(t)
		stored := sizedEntry("lease-retry")
		require.NoError(t, s.putForTest(stored))

		ok, err := s.putActiveMergedForTest(sizedEntry(stored.OriginalLeaseUUID))
		require.NoError(t, err)
		require.True(t, ok)
		got, err := s.Get(stored.OriginalLeaseUUID)
		require.NoError(t, err)
		require.Equal(t, sampleResourceProfiles(), got.ResourceProfiles)
	})
}

// Every close records the snapshot it froze. A write without one, or onto a
// stored row without one (which startup refuses), is refused and changes
// nothing: retained bytes are never sized from a retry or a default.
func TestPutActiveMerged_RequiresTheResourceSnapshot(t *testing.T) {
	t.Run("a write without a snapshot is not persisted", func(t *testing.T) {
		s := newTestRetentionStore(t)
		base := sampleEntry("lease-unsized-write")
		require.Empty(t, base.ResourceProfiles)
		ok, err := s.putActiveMergedForTest(base)
		require.ErrorContains(t, err, "incoming snapshot is required")
		assert.False(t, ok)
		got, readErr := s.Get(base.OriginalLeaseUUID)
		require.NoError(t, readErr)
		assert.Nil(t, got)
	})

	t.Run("a retry without a snapshot does not overwrite a sized row", func(t *testing.T) {
		s := newTestRetentionStore(t)
		stored := sizedEntry("lease-unsized-retry")
		require.NoError(t, s.putForTest(stored))
		before, err := s.getRaw(stored.OriginalLeaseUUID)
		require.NoError(t, err)

		ok, err := s.putActiveMergedForTest(sampleEntry(stored.OriginalLeaseUUID))
		require.ErrorContains(t, err, "incoming snapshot is required")
		assert.False(t, ok)
		after, readErr := s.getRaw(stored.OriginalLeaseUUID)
		require.NoError(t, readErr)
		assert.Equal(t, before, after)
	})

	t.Run("a stored row without a snapshot is not sized by a retry", func(t *testing.T) {
		s := newTestRetentionStore(t)
		stored := sampleEntry("lease-unsized-row")
		require.NoError(t, s.putForTest(stored))
		before, err := s.getRaw(stored.OriginalLeaseUUID)
		require.NoError(t, err)

		ok, err := s.putActiveMergedForTest(sizedEntry(stored.OriginalLeaseUUID))
		require.ErrorContains(t, err, "differs from stored immutable snapshot")
		assert.False(t, ok)
		after, readErr := s.getRaw(stored.OriginalLeaseUUID)
		require.NoError(t, readErr)
		assert.Equal(t, before, after)
	})
}

func TestPutActiveMerged_RejectsResourceProfileDivergenceAndMalformedSnapshots(t *testing.T) {
	t.Run("different exact snapshot cannot reprice stored footprint", func(t *testing.T) {
		s := newTestRetentionStore(t)
		stored := sampleEntry("lease-divergent")
		stored.ResourceProfiles = sampleResourceProfiles()
		require.NoError(t, s.putForTest(stored))
		before, err := s.getRaw(stored.OriginalLeaseUUID)
		require.NoError(t, err)

		retry := sampleEntry(stored.OriginalLeaseUUID)
		retry.ResourceProfiles = sampleResourceProfiles()
		retry.ResourceProfiles[0].DiskMB++
		ok, err := s.putActiveMergedForTest(retry)
		require.ErrorContains(t, err, "differs from stored immutable snapshot")
		assert.False(t, ok)
		after, readErr := s.getRaw(stored.OriginalLeaseUUID)
		require.NoError(t, readErr)
		assert.Equal(t, before, after)
	})

	t.Run("malformed incoming snapshot is not persisted", func(t *testing.T) {
		s := newTestRetentionStore(t)
		base := sampleEntry("lease-malformed-incoming")
		base.ResourceProfiles = []SKUResourceSnapshot{{
			SKU: "different", CPUCores: 1, MemoryMB: 512, DiskMB: 1024,
		}}
		ok, err := s.putActiveMergedForTest(base)
		require.ErrorContains(t, err, "unreferenced SKU")
		assert.False(t, ok)
		got, readErr := s.Get(base.OriginalLeaseUUID)
		require.NoError(t, readErr)
		assert.Nil(t, got)
	})

	t.Run("malformed stored snapshot is not overwritten", func(t *testing.T) {
		s := newTestRetentionStore(t)
		stored := sampleEntry("lease-malformed-stored")
		stored.ResourceProfiles = []SKUResourceSnapshot{{
			SKU: "sku-1", CPUCores: 1, MemoryMB: 0, DiskMB: 1024,
		}}
		raw, err := marshalRetentionEntry(stored)
		require.NoError(t, err)
		require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(retentionBucketName).Put([]byte(stored.OriginalLeaseUUID), raw)
		}))
		before, err := s.getRaw(stored.OriginalLeaseUUID)
		require.NoError(t, err)

		retry := sampleEntry(stored.OriginalLeaseUUID)
		retry.ResourceProfiles = sampleResourceProfiles()
		ok, err := s.putActiveMergedForTest(retry)
		require.ErrorContains(t, err, "differs from stored immutable snapshot")
		assert.False(t, ok)
		after, readErr := s.getRaw(stored.OriginalLeaseUUID)
		require.NoError(t, readErr)
		assert.Equal(t, before, after)
	})
}

func TestRetentionEntry_WithoutResourceProfilesOmitsTheField(t *testing.T) {
	entry := RetentionEntry{
		OriginalLeaseUUID: "legacy",
		Items:             []backend.LeaseItem{{SKU: "sku-1", Quantity: 1}},
	}

	encoded, err := marshalRetentionEntry(entry)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), "resource_profiles")
}

func TestRetentionStorePutAndReadsValidateNonemptyResourceProfiles(t *testing.T) {
	s := newTestRetentionStore(t)
	invalidQuantity := sampleEntry("invalid-profile-quantity")
	invalidQuantity.Items[0].Quantity = 0
	invalidQuantity.ResourceProfiles = sampleResourceProfiles()
	require.ErrorContains(t, s.putForTest(invalidQuantity), "quantity 0 out of range")

	invalid := sampleEntry("invalid-profile")
	invalid.ResourceProfiles = []SKUResourceSnapshot{{
		SKU: "sku-1", CPUCores: 1, MemoryMB: 0, DiskMB: 1024,
	}}
	require.ErrorContains(t, s.putForTest(invalid), "memory_mb must be positive")

	raw, err := marshalRetentionEntry(invalid)
	require.NoError(t, err)
	require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(retentionBucketName).Put([]byte(invalid.OriginalLeaseUUID), raw)
	}))
	_, err = s.Get(invalid.OriginalLeaseUUID)
	require.ErrorContains(t, err, "memory_mb must be positive")
	_, err = s.List()
	require.ErrorContains(t, err, "memory_mb must be positive")
}

// TestPutActiveMerged_ActivePreservesStoredManifestWhenBaseNil guards the
// soft-delete retry path: a first close attempt may persist a non-nil
// StackManifest (from the provision or hydrated from the release store), then a
// later retry can recompute base.StackManifest == nil (e.g. a transient release-
// store read/parse failure, or the release reaped between attempts). The merge
// must NOT let that nil clobber the stored manifest — Restore rejects nil
// manifests, so a clobber would make an otherwise-restorable lease permanently
// un-restorable. CreatedAt/Generation are still preserved and names still union.
func TestPutActiveMerged_ActivePreservesStoredManifestWhenBaseNil(t *testing.T) {
	s := newTestRetentionStore(t)

	past := time.Now().Add(-10 * 24 * time.Hour).Round(time.Millisecond)
	require.NoError(t, s.putForTest(RetentionEntry{
		OriginalLeaseUUID: "lease-1",
		Tenant:            "tenant-a",
		Items:             []backend.LeaseItem{{SKU: "sku-1", Quantity: 1}},
		ResourceProfiles:  sampleResourceProfiles(),
		Status:            RetentionStatusActive,
		StackManifest: &manifest.StackManifest{
			Services: map[string]*manifest.Manifest{
				manifest.DefaultServiceName: {Image: "nginx:latest"},
			},
		},
		RetainedVolumeNames: []string{"vol-a"},
		Generation:          2,
		CreatedAt:           past,
	}))

	// Retry whose hydration regressed to nil; everything else as before.
	base := RetentionEntry{
		OriginalLeaseUUID:   "lease-1",
		Tenant:              "tenant-a",
		Items:               []backend.LeaseItem{{SKU: "sku-1", Quantity: 1}},
		ResourceProfiles:    sampleResourceProfiles(),
		Status:              RetentionStatusActive,
		StackManifest:       nil,
		RetainedVolumeNames: []string{"vol-a", "vol-b"},
		Generation:          0,
		CreatedAt:           time.Now(),
	}
	ok, err := s.putActiveMergedForTest(base)
	require.NoError(t, err)
	assert.True(t, ok)

	got, err := s.Get("lease-1")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.NotNil(t, got.StackManifest, "stored manifest must NOT be clobbered by a nil base manifest")
	require.NotNil(t, got.StackManifest.Services[manifest.DefaultServiceName], "the specific stored service must survive")
	assert.Equal(t, "nginx:latest", got.StackManifest.Services[manifest.DefaultServiceName].Image)
	assert.True(t, got.CreatedAt.Equal(past), "stored CreatedAt must still be preserved")
	assert.Equal(t, 2, got.Generation, "stored Generation must still be preserved")
	assert.ElementsMatch(t, []string{"vol-a", "vol-b"}, got.RetainedVolumeNames, "names must still union")
}

// TestPutActiveMerged_RestoringRefuses verifies that against an existing
// NON-active (restoring) record PutActiveMerged writes NOTHING, returns
// ok=false + nil err, and leaves the stored record byte-identical.
func TestPutActiveMerged_RestoringRefuses(t *testing.T) {
	s := newTestRetentionStore(t)

	stored := sampleEntry("lease-1")
	stored.RetainedVolumeNames = []string{"a"}
	stored.Generation = 4
	stored.CreatedAt = time.Now().Add(-time.Hour).Round(time.Millisecond)
	require.NoError(t, s.putForTest(stored))
	_, err := claimForRestoreForTest(s, "lease-1", "new-lease", 0)
	require.NoError(t, err)

	before, err := s.getRaw("lease-1")
	require.NoError(t, err)

	base := RetentionEntry{
		OriginalLeaseUUID:   "lease-1",
		Tenant:              "tenant-a",
		Status:              RetentionStatusActive,
		RetainedVolumeNames: []string{"b"},
		Generation:          0,
		CreatedAt:           time.Now(),
	}
	ok, err := s.putActiveMergedForTest(base)
	require.NoError(t, err, "refusing a restoring record is not an error")
	assert.False(t, ok, "a restoring record must not be overwritten (ok=false)")

	after, err := s.getRaw("lease-1")
	require.NoError(t, err)
	assert.Equal(t, before, after, "the restoring record's bytes must be untouched")

	got, err := s.Get("lease-1")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, RetentionStatusRestoring, got.Status)
	assert.Equal(t, 5, got.Generation)
	assert.Equal(t, "new-lease", got.NewLeaseUUID)
}

// TestStatusAudit_ClaimForRestoreWithAuthority_RejectsReaping ensures a reaping
// record cannot be restored.
func TestStatusAudit_ClaimForRestoreWithAuthority_RejectsReaping(t *testing.T) {
	s := newTestRetentionStore(t)
	r := sampleEntry("lease-r")
	r.Status = RetentionStatusReaping
	require.NoError(t, s.putForTest(r))
	_, err := claimForRestoreForTest(s, "lease-r", "new", time.Hour)
	require.Error(t, err, "ClaimForRestoreWithAuthority must reject a reaping record")
}

// indexSnapshot returns a deep, per-partition SORTED copy of the in-memory index
// for white-box assertions (sorted so equality checks are order-deterministic).
func (s *RetentionStore) indexSnapshot() (map[string][]string, map[string][]string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cp := func(m map[string]map[string]struct{}) map[string][]string {
		out := map[string][]string{}
		for k, set := range m {
			for u := range set {
				out[k] = append(out[k], u)
			}
			sort.Strings(out[k])
		}
		return out
	}
	return cp(s.byTenant), cp(s.byStatus)
}

func TestRetentionIndex_RebuildOnOpen(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/retention.db"
	s1, err := newUnboundRetentionStoreForTest(RetentionStoreConfig{DBPath: path})
	require.NoError(t, err)
	a := sampleEntry("lease-a") // tenant-a, active
	b := sampleEntry("lease-b")
	b.Tenant = "tenant-b"
	b.Status = RetentionStatusReaping
	require.NoError(t, s1.putForTest(a))
	require.NoError(t, s1.putForTest(b))
	require.NoError(t, s1.Close())

	s2, err := newUnboundRetentionStoreForTest(RetentionStoreConfig{DBPath: path})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s2.Close() })

	byTenant, byStatus := s2.indexSnapshot()
	assert.ElementsMatch(t, []string{"lease-a"}, byTenant["tenant-a"])
	assert.ElementsMatch(t, []string{"lease-b"}, byTenant["tenant-b"])
	assert.ElementsMatch(t, []string{"lease-a"}, byStatus[RetentionStatusActive])
	assert.ElementsMatch(t, []string{"lease-b"}, byStatus[RetentionStatusReaping])
}

// A malformed record must fail the open (fail-closed) — a corrupt retention record is a
// data-integrity event, and silently skipping it would drop the only restore handle from
// the index while the bytes persist on disk.
func TestRetentionIndex_RebuildFailsClosedOnMalformedRecord(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/retention.db"
	s1, err := newUnboundRetentionStoreForTest(RetentionStoreConfig{DBPath: path})
	require.NoError(t, err)
	require.NoError(t, s1.putForTest(sampleEntry("good")))
	// Write garbage bytes directly under a key (white-box).
	require.NoError(t, s1.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(retentionBucketName).Put([]byte("bad"), []byte("{not json"))
	}))
	require.NoError(t, s1.Close())

	_, err = newUnboundRetentionStoreForTest(RetentionStoreConfig{DBPath: path})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "retention index")
	// The malformed-record error must name the offending bucket key so an operator can find
	// and remediate it (uniform across all unmarshal sites — see the per-method %q errors).
	assert.Contains(t, err.Error(), `"bad"`)
}

func TestRetentionIndex_Apply(t *testing.T) {
	s := newTestRetentionStore(t)
	s.mu.Lock()
	a := sampleEntry("u1") // tenant-a / active
	s.indexApply("u1", nil, &a)
	moved := a
	moved.Status = RetentionStatusReaping
	s.indexApply("u1", &a, &moved)  // active -> reaping
	s.indexApply("u1", &moved, nil) // delete
	s.mu.Unlock()
	byTenant, byStatus := s.indexSnapshot()
	assert.Empty(t, byTenant)
	assert.Empty(t, byStatus)
}

// assertIndexConsistent asserts the live index equals a freshly-derived rebuild (per-key, order-insensitive).
func assertIndexConsistent(t *testing.T, s *RetentionStore) {
	t.Helper()
	liveT, liveS := s.indexSnapshot()
	byTenant, byStatus, _, err := s.scanIndex()
	require.NoError(t, err)
	want := func(m map[string]map[string]struct{}) map[string][]string {
		out := map[string][]string{}
		for k, set := range m {
			for u := range set {
				out[k] = append(out[k], u)
			}
		}
		return out
	}
	wantT, wantS := want(byTenant), want(byStatus)
	require.Equal(t, len(wantT), len(liveT))
	for k := range wantT {
		assert.ElementsMatch(t, wantT[k], liveT[k], "byTenant[%q]", k)
	}
	require.Equal(t, len(wantS), len(liveS))
	for k := range wantS {
		assert.ElementsMatch(t, wantS[k], liveS[k], "byStatus[%q]", k)
	}
}

func TestRetentionIndex_ReIndexRebuildsAndFiresHook(t *testing.T) {
	dir := t.TempDir()
	var gotTrigger RetentionReindexTrigger
	var gotCount int
	s, err := newUnboundRetentionStoreForTest(RetentionStoreConfig{
		DBPath: dir + "/retention.db",
		OnReindex: func(count int, _ time.Duration, trigger RetentionReindexTrigger) {
			gotCount, gotTrigger = count, trigger
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	require.NoError(t, s.putForTest(sampleEntry("u1")))
	require.NoError(t, s.ReIndex())
	assert.Equal(t, RetentionReindexManual, gotTrigger)
	assert.Equal(t, 1, gotCount)
	byTenant, _ := s.indexSnapshot()
	assert.ElementsMatch(t, []string{"u1"}, byTenant["tenant-a"])
}

func TestRetentionIndex_PutOverwriteAndDeleteStayConsistent(t *testing.T) {
	s := newTestRetentionStore(t)
	e := sampleEntry("u1")
	require.NoError(t, s.putForTest(e))
	assertIndexConsistent(t, s)

	e2 := e
	e2.Status = RetentionStatusReaping
	require.NoError(t, s.putForTest(e2)) // overwrite same UUID, different status
	_, byStatus := s.indexSnapshot()
	assert.NotContains(t, byStatus[RetentionStatusActive], "u1")
	assert.ElementsMatch(t, []string{"u1"}, byStatus[RetentionStatusReaping])
	assertIndexConsistent(t, s)

	require.NoError(t, s.deleteForTest("u1"))
	assertIndexConsistent(t, s)
	byTenant, byStatus := s.indexSnapshot()
	assert.Empty(t, byTenant)
	assert.Empty(t, byStatus)

	require.NoError(t, s.deleteForTest("nope")) // absent → no-op
	assertIndexConsistent(t, s)
}

func TestRetentionIndex_ListByIndexEquivalence(t *testing.T) {
	s := newTestRetentionStore(t)
	for i, st := range []string{RetentionStatusActive, RetentionStatusRestoring, RetentionStatusReaping, RetentionStatusActive} {
		e := sampleEntry(fmt.Sprintf("u%d", i))
		if i == 3 {
			e.Tenant = "tenant-b"
		}
		if st == RetentionStatusRestoring {
			require.NoError(t, s.putForTest(e))
			_, err := claimForRestoreForTest(s, e.OriginalLeaseUUID, "destination-"+e.OriginalLeaseUUID, 0)
			require.NoError(t, err)
			continue
		}
		e.Status = st
		require.NoError(t, s.putForTest(e))
	}
	byT, err := s.ListByTenant("tenant-a")
	require.NoError(t, err)
	assert.Len(t, byT, 3)
	for _, e := range byT {
		assert.Equal(t, "tenant-a", e.Tenant)
	}
	restoring, err := s.ListRestoring()
	require.NoError(t, err)
	assert.Len(t, restoring, 1)
	assert.Equal(t, RetentionStatusRestoring, restoring[0].Status)
}

func TestRetentionIndex_ReadDropsStaleIndexEntry(t *testing.T) {
	s := newTestRetentionStore(t)
	require.NoError(t, s.putForTest(sampleEntry("u1"))) // active

	// Force a stale index entry: claim → revert leaves on-disk status=active, but seed
	// byStatus[restoring] with u1 to simulate an index snapshot lagging a revert.
	s.mu.Lock()
	idxAdd(s.byStatus, RetentionStatusRestoring, "u1")
	s.mu.Unlock()

	got, err := s.ListRestoring()
	require.NoError(t, err)
	assert.Empty(t, got, "stale restoring index entry must be dropped: on-disk status is active")
}

func TestRetentionStore_Keys(t *testing.T) {
	s := newTestRetentionStore(t)
	require.NoError(t, s.putForTest(sampleEntry("u1")))
	require.NoError(t, s.putForTest(sampleEntry("u2")))
	keys, err := s.Keys()
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"u1", "u2"}, keys)
}

func retentionPageKeysForTest(s *RetentionStore, after string, limit int) ([]string, string, error) {
	entries, next, err := s.ListPage(after, limit)
	keys := make([]string, 0, len(entries))
	for _, entry := range entries {
		keys = append(keys, entry.OriginalLeaseUUID)
	}
	return keys, next, err
}

func TestRetentionStore_ListPage(t *testing.T) {
	s := newTestRetentionStore(t)
	for _, k := range []string{"c", "a", "e", "b", "d"} { // inserted out of order
		require.NoError(t, s.putForTest(sampleEntry(k)))
	}

	t.Run("passthrough when limit<=0 returns all in key order", func(t *testing.T) {
		keys, next, err := retentionPageKeysForTest(s, "", 0)
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b", "c", "d", "e"}, keys)
		assert.Empty(t, next)
	})
	t.Run("passthrough (limit<=0) ignores a non-empty cursor and returns all", func(t *testing.T) {
		// Matches PaginateRetentions/keysetPage: limit<=0 is "give me everything",
		// so the cursor is ignored rather than seeked from.
		keys, next, err := retentionPageKeysForTest(s, "c", 0)
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b", "c", "d", "e"}, keys)
		assert.Empty(t, next)
	})
	t.Run("first page yields continue = last key", func(t *testing.T) {
		keys, next, err := retentionPageKeysForTest(s, "", 2)
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "b"}, keys)
		assert.Equal(t, "b", next)
	})
	t.Run("resume strictly after continue", func(t *testing.T) {
		keys, next, err := retentionPageKeysForTest(s, "b", 2)
		require.NoError(t, err)
		assert.Equal(t, []string{"c", "d"}, keys)
		assert.Equal(t, "d", next)
	})
	t.Run("partial last page exhausts", func(t *testing.T) {
		keys, next, err := retentionPageKeysForTest(s, "d", 2)
		require.NoError(t, err)
		assert.Equal(t, []string{"e"}, keys)
		assert.Empty(t, next)
	})
	t.Run("full page that consumes the remainder exhausts", func(t *testing.T) {
		keys, next, err := retentionPageKeysForTest(s, "c", 2)
		require.NoError(t, err)
		assert.Equal(t, []string{"d", "e"}, keys)
		assert.Empty(t, next)
	})
	t.Run("stale cursor seeks to next greater", func(t *testing.T) {
		keys, next, err := retentionPageKeysForTest(s, "bb", 10)
		require.NoError(t, err)
		assert.Equal(t, []string{"c", "d", "e"}, keys)
		assert.Empty(t, next)
	})
	t.Run("cursor past end yields non-nil empty, exhausted", func(t *testing.T) {
		keys, next, err := retentionPageKeysForTest(s, "z", 10)
		require.NoError(t, err)
		assert.NotNil(t, keys)
		assert.Empty(t, keys)
		assert.Empty(t, next)
	})
}

// TestRetentionIndex_RebuildKeysOnBucketKey pins that scanIndex keys the index on the bucket
// KEY (the authoritative UUID getAll resolves via Get), not on the record's value
// OriginalLeaseUUID. A record whose stored value UUID is empty/mismatched (partial corruption,
// older format, manual edit) must still be found via ListByTenant. (Copilot comment 2 regression.)
func TestRetentionIndex_RebuildKeysOnBucketKey(t *testing.T) {
	s := newTestRetentionStore(t)

	// White-box: write a record under key "K1" whose VALUE has an empty (mismatched) UUID.
	val, err := marshalRetentionEntry(RetentionEntry{
		Tenant: "t-mismatch", Status: RetentionStatusActive,
		RetainedVolumeNames: []string{"v"},
	})
	require.NoError(t, err)
	require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(retentionBucketName).Put([]byte("K1"), val)
	}))
	require.NoError(t, s.ReIndex())

	// The index must key on "K1" so getAll's Get("K1") finds the record; keying on the empty
	// value UUID would make ListByTenant silently miss it.
	got, err := s.ListByTenant("t-mismatch")
	require.NoError(t, err)
	require.Len(t, got, 1, "record must be found via the bucket key, not the empty value UUID")
}

// TestRetentionIndex_ReIndexConcurrentWithWriter pins that ReIndex serializes with mutators by
// holding s.mu across the full scan+swap. A writer continuously Puts unique, KEPT records while a
// second goroutine ReIndexes. If ReIndex scanned outside the lock, a Put committed during the
// (long) scan would be lost when the pre-scan snapshot is swapped in — and since the record is
// never deleted, that loss persists as a missing index entry the final assertIndexConsistent
// catches. With the lock held across scan+swap the writer is serialized, so no Put is lost.
// (Copilot comment 1 regression; verified to FAIL against the scan-outside-lock implementation.)
func TestRetentionIndex_ReIndexConcurrentWithWriter(t *testing.T) {
	s := newTestRetentionStore(t)
	// A wide base set makes each ReIndex scan slow enough that a concurrent Put reliably commits
	// inside the scan→swap window on the buggy (scan-outside-lock) path.
	for i := 0; i < 1000; i++ {
		require.NoError(t, s.putForTest(sampleEntry(fmt.Sprintf("base%d", i))))
	}

	errCh := make(chan error, 16)
	fail := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}
	stop := make(chan struct{})

	// Writer (outlasts the reindexer): continuously ADD unique, KEPT records. A ReIndex that
	// loses one during its scan can't be healed (the writer never re-adds it, and the bounded
	// reindexer runs no further), so the loss persists as missing-entry drift.
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := s.putForTest(sampleEntry(fmt.Sprintf("w%d", i))); err != nil {
				fail(err)
				return
			}
		}
	}()

	// Bounded reindexer. With the fix (lock held across scan) the writer is serialized around each
	// scan, so it adds only a handful of records and the store stays small/fast; the blow-up only
	// happens on the buggy path during local verification.
	var reidxWG sync.WaitGroup
	reidxWG.Add(1)
	go func() {
		defer reidxWG.Done()
		for i := 0; i < 30; i++ {
			if err := s.ReIndex(); err != nil {
				fail(err)
				return
			}
		}
	}()

	reidxWG.Wait() // bounded reindexer finishes its loop
	close(stop)    // then stop the writer
	writerWG.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	// The live index must match a fresh rebuild — no record dropped by a ReIndex that raced a
	// concurrent Put.
	assertIndexConsistent(t, s)
}

// putRawRecord writes raw bytes directly under a bucket key, bypassing the typed
// mutators — the white-box idiom (see TestRetentionIndex_RebuildKeysOnBucketKey)
// used to simulate a legacy/old-binary record on disk. The record's tenant/status
// are left intact so the derived index stays truthful without a ReIndex.
func putRawRecord(t *testing.T, s *RetentionStore, key string, raw []byte) {
	t.Helper()
	require.NoError(t, s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket(retentionBucketName).Put([]byte(key), raw)
	}))
}

// TestPartition_EmptyOmittedFromStoredBytes pins the compat keystone: a record
// written with Partition=="" marshals with NO "partition" key — stored bytes
// are indistinguishable from a pre-partition binary's records.
func TestPartition_EmptyOmittedFromStoredBytes(t *testing.T) {
	s := newTestRetentionStore(t)
	require.NoError(t, s.putForTest(sampleEntry("orig-1")))
	raw, err := s.getRaw("orig-1")
	require.NoError(t, err)
	require.NotContains(t, string(raw), `"partition"`)

	// Same pin for the close path's actual write primitive.
	merged := sizedEntry("orig-2")
	ok, err := s.putActiveMergedForTest(merged)
	require.NoError(t, err)
	require.True(t, ok)
	raw, err = s.getRaw("orig-2")
	require.NoError(t, err)
	require.NotContains(t, string(raw), `"partition"`)
}

// TestPartition_LegacyRecordDecodesToDefaultBucket: a record without the key
// decodes Partition=="" — the default whole-tenant bucket.
func TestPartition_LegacyRecordDecodesToDefaultBucket(t *testing.T) {
	s := newTestRetentionStore(t)
	require.NoError(t, s.putForTest(sampleEntry("orig-legacy")))
	got, err := s.Get("orig-legacy")
	require.NoError(t, err)
	require.Equal(t, "", got.Partition)
}

// TestPartition_OldBinaryRewriteDropsLabel simulates the rollback contract: an
// old binary's full-struct rewrite drops the "partition" key; the record then
// decodes into the "" default bucket.
func TestPartition_OldBinaryRewriteDropsLabel(t *testing.T) {
	s := newTestRetentionStore(t)
	e := sampleEntry("orig-drop")
	e.Partition = "cust-a"
	require.NoError(t, s.putForTest(e))

	raw, err := s.getRaw("orig-drop")
	require.NoError(t, err)
	var envelope map[string]any
	require.NoError(t, json.Unmarshal(raw, &envelope))
	entry := envelope["entry"].(map[string]any)
	require.Contains(t, entry, "partition")
	delete(entry, "partition")
	omitted, err := json.Marshal(envelope)
	require.NoError(t, err)
	putRawRecord(t, s, "orig-drop", omitted)

	got, err := s.Get("orig-drop")
	require.NoError(t, err)
	require.Equal(t, "", got.Partition, "dropped key degrades to the default bucket, never errors")
}

// TestPutActiveMerged_PreservesPartitionOnNilManifestRetry: a close retry whose
// release-store hydration failed (base.StackManifest == nil) must preserve the
// stored Partition alongside the stored StackManifest — "" from a starved
// extractor is degradation, never tenant intent.
func TestPutActiveMerged_PreservesPartitionOnNilManifestRetry(t *testing.T) {
	s := newTestRetentionStore(t)
	first := sizedEntry("orig-guard")
	first.Partition = "cust-a"
	ok, err := s.putActiveMergedForTest(first)
	require.NoError(t, err)
	require.True(t, ok)

	retry := sizedEntry("orig-guard")
	retry.StackManifest = nil // hydration failed on the retry
	retry.Partition = ""      // extractor had no input → collapsed
	ok, err = s.putActiveMergedForTest(retry)
	require.NoError(t, err)
	require.True(t, ok)

	got, err := s.Get("orig-guard")
	require.NoError(t, err)
	require.NotNil(t, got.StackManifest, "existing guard: stored manifest preserved")
	require.Equal(t, "cust-a", got.Partition, "stored partition preserved with it")
}

// TestPutActiveMerged_RestampsPartitionWhenManifestPresent: a retry whose
// extraction genuinely ran (manifest non-nil) wins — INCLUDING a legitimate ""
// (operator disabled the source / tenant removed the label via update).
func TestPutActiveMerged_RestampsPartitionWhenManifestPresent(t *testing.T) {
	s := newTestRetentionStore(t)
	first := sizedEntry("orig-restamp")
	first.Partition = "cust-a"
	ok, err := s.putActiveMergedForTest(first)
	require.NoError(t, err)
	require.True(t, ok)

	retry := sizedEntry("orig-restamp") // sampleEntry sets a non-nil StackManifest
	retry.Partition = ""                // successful re-extraction yielded default
	ok, err = s.putActiveMergedForTest(retry)
	require.NoError(t, err)
	require.True(t, ok)

	got, err := s.Get("orig-restamp")
	require.NoError(t, err)
	require.Equal(t, "", got.Partition, "config/tenant intent wins over history")
}
