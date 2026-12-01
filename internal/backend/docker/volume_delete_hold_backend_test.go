package docker

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
	"github.com/manifest-network/fred/internal/backend/shared/leasesm"
	"github.com/manifest-network/fred/internal/backend/shared/manifest"
	"github.com/manifest-network/fred/internal/backendidentity"
)

// heldDeleteErr is what the manager's retry answers for a tombstone that is
// still held.
func heldDeleteErr(name string) error {
	return fmt.Errorf("%w (reason=undeletable): the tombstone of xfs volume %q is held", ErrVolumeDeleteHeld, name)
}

// uncountedTombstones is a snapshot of one held tombstone per volume name,
// each with the given bound, which no admission publication has counted yet.
// The first name's tombstone retires project 1, and sequences follow the
// names in sorted order.
func uncountedTombstones(boundMB int64, names ...string) volumeDeleteHoldSnapshot {
	snapshot := volumeDeleteHoldSnapshot{holds: make(map[string]volumeDeleteHoldView, len(names))}
	sequence := make(map[string]uint64, len(names))
	for i, name := range slices.Sorted(slices.Values(names)) {
		sequence[name] = uint64(i + 1)
	}
	for i, name := range names {
		parsed, err := parseManagedVolumeName(name)
		if err != nil {
			panic(err)
		}
		view := volumeDeleteHoldView{
			volume: parsed, tombstone: fmt.Sprintf("%s%d-%dm-%s", xfsTombstonePrefix, i+1, boundMB, name),
			projectID: uint32(i + 1), footprintMB: boundMB, reason: holdReasonUsageNonzero, residualSeq: sequence[name],
		}
		snapshot.holds[view.id()] = view
	}
	return snapshot
}

// countedTombstones is uncountedTombstones after a publication counted them.
func countedTombstones(boundMB int64, names ...string) volumeDeleteHoldSnapshot {
	snapshot := uncountedTombstones(boundMB, names...)
	for id, hold := range snapshot.holds {
		hold.callerSettled = true
		snapshot.holds[id] = hold
	}
	return snapshot
}

// A held deletion is an ordinary failed destroy: the storage-mutation bracket
// passes it through and never latches the backend.
func TestStorageMutationGuard_VolumeDeleteHeldDoesNotLatch(t *testing.T) {
	t.Parallel()

	stopCtx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	storeAuthorityGate, err := backendidentity.NewStorageAuthorityGate(func(error) { stop() })
	require.NoError(t, err)
	const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	b := &Backend{
		volumes: &mockVolumeManager{DestroyFn: func(context.Context, string) error {
			return heldDeleteErr(name)
		}},
		stopCtx: stopCtx, stopCancel: stop,
		storeAuthorityGate: storeAuthorityGate,
	}
	installMutationTestVerifier(t, b, func(context.Context) error { return nil })
	installTestStorageMutationAdapters(b)

	sink := b.volumes.(volumeDestroyer)
	err = b.mutationAdapter().destroyVolume(context.Background(), sink, name)
	require.ErrorIs(t, err, ErrVolumeDeleteHeld)
	require.NotErrorIs(t, err, ErrVolumeMutationRecoveryPending)
	require.NoError(t, b.terminalStorageAuthorityError(), "a held deletion must never latch")
	require.NoError(t, b.stopCtx.Err(), "a held deletion must never stop the backend")
}

// Once storage authority latched, the lock-free destroy answer refuses like
// the locked path does: a positively absent, unmapped name must not settle a
// caller on a memory-and-Lstat "gone" after the latch.
func TestPrecheckDestroyRefusesAfterTheStorageAuthorityLatch(t *testing.T) {
	t.Parallel()

	stopCtx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	gate, err := backendidentity.NewStorageAuthorityGate(func(error) { stop() })
	require.NoError(t, err)
	const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	var prechecks atomic.Int32
	b := &Backend{
		volumes: &mockVolumeManager{PrecheckDestroyFn: func(managedVolumeName) (destroyPrecheckVerdict, error) {
			prechecks.Add(1)
			return destroyPrecheckGone, nil
		}},
		stopCtx: stopCtx, stopCancel: stop, storeAuthorityGate: gate,
	}
	answered, err := b.precheckDestroy(name)
	require.True(t, answered)
	require.NoError(t, err, "before the latch, a positively absent name settles")

	cause := fmt.Errorf("%w: injected", backendidentity.ErrIdentityDrift)
	require.Error(t, b.latchTerminalStorageAuthority(cause))
	answered, err = b.precheckDestroy(name)
	require.True(t, answered, "the refusal is answered without the lock")
	require.ErrorIs(t, err, backendidentity.ErrIdentityDrift)
	assert.Equal(t, int32(1), prechecks.Load(), "the manager is not consulted after the latch")
}

// A destroy answers its caller only after the publication that counts its
// tombstone. When that publication fails, the destroy fails: the reaper keeps
// its REAPING record, which still accounts for the bytes, nothing latches, and
// the next pass tries again.
func TestReaperKeepsItsRecordWhenThePublicationAfterItsDestroyFails(t *testing.T) {
	const leaseUUID = "550e8400-e29b-41d4-a716-446655440321"
	name := retainedName(canonicalVolumeName(leaseUUID, "app", 0))
	b := newBackendForTest(&mockDockerClient{}, nil)
	rs := attachRetentionStore(t, b)
	require.NoError(t, putRetentionForTest(t, rs, shared.RetentionEntry{
		OriginalLeaseUUID: leaseUUID,
		Tenant:            "tenant-a",
		Status:            shared.RetentionStatusReaping,
		Items: []backend.LeaseItem{{
			SKU: "docker-small", ServiceName: "app", Quantity: 1,
		}},
		RetainedVolumeNames: []string{name},
		CreatedAt:           time.Now(),
	}))
	var renamed atomic.Bool
	var destroyedThisPass atomic.Bool
	var destroyCalls, acknowledged atomic.Int32
	b.volumes = &mockVolumeManager{
		// Within a pass, no listing after the destroy names the volume, so
		// only the destroy's own answer can keep the record.
		ListFn: func() ([]string, error) {
			if destroyedThisPass.Load() {
				return nil, nil
			}
			return []string{name}, nil
		},
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot {
			if !renamed.Load() {
				return volumeDeleteHoldSnapshot{}
			}
			// A bound the pool cannot add to the record's own footprint.
			return uncountedTombstones(math.MaxInt64, name)
		},
		DestroyFn: func(context.Context, string) error {
			destroyCalls.Add(1)
			renamed.Store(true)
			destroyedThisPass.Store(true)
			return nil
		},
		AcknowledgeResidualAccountingFn: func(tokens []residualAccountingToken) []managedVolumeName {
			acknowledged.Add(int32(len(tokens)))
			return nil
		},
	}
	installTestStorageMutationAdapters(b)
	require.NoError(t, b.refreshRetentionAccountingChecked())
	base := b.pool.Stats().RetainedDiskMB
	require.Positive(t, base, "the record's own footprint is counted")

	for pass := range 2 {
		destroyedThisPass.Store(false)
		// The sweep's other stages may report unrelated fixture gaps; only the
		// reaping finalizer, which runs the production destroy entry point, matters.
		_ = b.runRetentionSweep(t.Context())
		require.NoError(t, b.terminalStorageAuthorityError(), "pass %d: a failed publication must never latch", pass)
		record, err := rs.Get(leaseUUID)
		require.NoError(t, err)
		require.NotNil(t, record, "pass %d: the record still accounts for the bytes", pass)
		assert.Equal(t, shared.RetentionStatusReaping, record.Status)
		assert.Equal(t, base, b.pool.Stats().RetainedDiskMB, "pass %d: the failed total is not published", pass)
	}
	assert.Equal(t, int32(2), destroyCalls.Load(), "every pass retries the destroy")
	assert.Zero(t, acknowledged.Load(), "a tombstone no publication counted is never acknowledged")
}

// Once a volume's tombstone is counted the volume is gone for the reaper,
// which drops its record, and the tombstone's bound is counted in admission
// instead.
func TestVolumeDeleteResidualSettlesReapingRecordAndCountsInAdmission(t *testing.T) {
	const leaseUUID = "550e8400-e29b-41d4-a716-446655440322"
	name := retainedName(canonicalVolumeName(leaseUUID, "app", 0))
	b := newBackendForTest(&mockDockerClient{}, nil)
	rs := attachRetentionStore(t, b)
	require.NoError(t, putRetentionForTest(t, rs, shared.RetentionEntry{
		OriginalLeaseUUID: leaseUUID,
		Tenant:            "tenant-a",
		Status:            shared.RetentionStatusReaping,
		Items: []backend.LeaseItem{{
			SKU: "docker-small", ServiceName: "app", Quantity: 1,
		}},
		RetainedVolumeNames: []string{name},
		CreatedAt:           time.Now(),
	}))
	const footprintMB = 777
	b.volumes = &mockVolumeManager{
		ListFn:              func() ([]string, error) { return nil, nil },
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot { return countedTombstones(footprintMB, name) },
	}
	require.NoError(t, b.refreshRetentionAccountingChecked())
	withRecord := b.pool.Stats().RetainedDiskMB

	proof := reapingProofForTest(t, b.retentionStore, leaseUUID)
	assert.True(t, b.destroyReapingVolumes(t.Context(), b.newManagedVolumeIndex(), proof))
	record, err := rs.Get(leaseUUID)
	require.NoError(t, err)
	assert.Nil(t, record, "a counted tombstone settles the reaping record")
	require.NoError(t, b.refreshRetentionAccountingChecked())
	withoutRecord := b.pool.Stats().RetainedDiskMB
	assert.GreaterOrEqual(t, withoutRecord, int64(footprintMB),
		"the held project's footprint stays counted after its record is gone")
	assert.Less(t, withoutRecord, withRecord, "only the record's own footprint left the pool")
	b.sampleVolumeDeleteHoldMetrics()
	assert.InDelta(t, footprintMB<<20, testutil.ToFloat64(volumeTombstoneBytes), 0)
}

// The admission pool counts every held tombstone's bound, and the publication
// after a destroy re-publishes the term without re-reading the retention
// store: a new tombstone enters the pool, and one that is gone leaves it.
func TestHeldTombstoneBoundCountsInAdmission(t *testing.T) {
	b := newBackendForTest(&mockDockerClient{}, nil)
	attachRetentionStore(t, b)
	const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	var snapshot atomic.Value
	snapshot.Store(volumeDeleteHoldSnapshot{})
	b.volumes = &mockVolumeManager{
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot { return snapshot.Load().(volumeDeleteHoldSnapshot) },
	}
	require.NoError(t, b.refreshRetentionAccountingChecked())
	base := b.pool.Stats().RetainedDiskMB

	snapshot.Store(uncountedTombstones(300, name))
	require.NoError(t, b.afterVolumeDestroy(nil))
	assert.Equal(t, base+300, b.pool.Stats().RetainedDiskMB, "a tombstone is counted before its caller settles")

	snapshot.Store(countedTombstones(40, name))
	require.NoError(t, b.afterVolumeDestroy(nil))
	assert.Equal(t, base+40, b.pool.Stats().RetainedDiskMB, "the term is the sum of the bounds held now")

	snapshot.Store(volumeDeleteHoldSnapshot{})
	failed := heldDeleteErr(name)
	require.ErrorIs(t, b.afterVolumeDestroy(failed), ErrVolumeDeleteHeld, "the destroy's own answer passes through")
	assert.Equal(t, base, b.pool.Stats().RetainedDiskMB, "a tombstone that is gone leaves the pool")
}

// A deletion that finishes between the listing and the per-name check leaves a
// positively absent name, which is skipped: neither retained nor an error.
func TestDeprovisionRetainArmSkipsAVolumeWhoseDeletionFinishedAfterTheListing(t *testing.T) {
	server, callbackDone := retainCloseServer(t)
	rs, err := newBoundRetentionStoreForTest(t, shared.RetentionStoreConfig{
		DBPath: filepath.Join(t.TempDir(), "retention.db"),
	})
	require.NoError(t, err)
	defer rs.Close()

	items := []backend.LeaseItem{{SKU: "docker-micro", Quantity: 1, ServiceName: "web"}}
	canonical0 := canonicalVolumeName(durableCallbackTestLeaseUUID, "web", 0)
	mock := &mockDockerClient{RemoveContainerFn: func(_ context.Context, _ string) error { return nil }}
	b := newBackendForProvisionTest(t, mock, map[string]*provision{
		durableCallbackTestLeaseUUID: {ProvisionState: leasesm.ProvisionState{
			LeaseUUID: durableCallbackTestLeaseUUID, Tenant: "tenant-a", ProviderUUID: nominalDockerProviderUUID,
			Status:        backend.ProvisionStatusReady,
			ContainerIDs:  []string{"c1"},
			CallbackURL:   testOperationCallbackURL(server.URL + "/callbacks/provision"),
			Items:         items,
			StackManifest: &manifest.StackManifest{Services: map[string]*manifest.Manifest{"web": {Image: "redis:7"}}},
		}},
	})
	withMicroSKU(b, 512)
	bindBackendToRetentionFixtureStore(t, b, rs)
	installReadyRuntimeProofForTest(t, b, durableCallbackTestLeaseUUID)
	b.cfg.RetainOnClose = true
	b.cfg.CallbackSecret = "test-secret-that-is-long-enough-32chars"
	rebuildCallbackSender(b, server.Client())
	startRetainCloseReplay(t, b)
	require.NoError(t, b.pool.TryAllocate(durableCallbackTestLeaseUUID+"-web-0", "docker-micro", "tenant-a"))

	// The first listing still names the volume; by the per-name check its
	// deletion has finished, and every later listing agrees.
	var lists atomic.Int32
	var destroyed, renamed []string
	b.volumes = &mockVolumeManager{
		ListFn: func() ([]string, error) {
			if lists.Add(1) == 1 {
				return []string{canonical0}, nil
			}
			return nil, nil
		},
		PrecheckDestroyFn: func(name managedVolumeName) (destroyPrecheckVerdict, error) {
			if name.value() == canonical0 {
				return destroyPrecheckGone, nil
			}
			return destroyPrecheckNeedsLock, nil
		},
		DestroyFn: func(_ context.Context, id string) error {
			destroyed = append(destroyed, id)
			return nil
		},
		RenameVolumeFn: func(old, _ string) error {
			renamed = append(renamed, old)
			return nil
		},
	}

	require.NoError(t, b.Deprovision(context.Background(), durableCallbackTestLeaseUUID))
	select {
	case <-callbackDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for deprovisioned callback")
	}
	assert.Empty(t, renamed, "an absent name must never be retained")
	assert.Empty(t, destroyed, "an absent name needs no destroy")
	rec, err := rs.Get(durableCallbackTestLeaseUUID)
	require.NoError(t, err)
	assert.Nil(t, rec, "no retention record may name a volume that is gone")
}

// A volume that was renamed to a tombstone stays in the proof listing until
// admission has counted the tombstone. A retaining close must not read that
// listed name as a volume: it retains nothing under it and records nothing
// for it. It destroys the name under the lock, which finds it gone and
// publishes, and then completes.
func TestDeprovisionRetainArmNeverRetainsAVolumeRenamedToAnUncountedTombstone(t *testing.T) {
	server, callbackDone := retainCloseServer(t)
	rs, err := newBoundRetentionStoreForTest(t, shared.RetentionStoreConfig{
		DBPath: filepath.Join(t.TempDir(), "retention.db"),
	})
	require.NoError(t, err)
	defer rs.Close()

	items := []backend.LeaseItem{{SKU: "docker-micro", Quantity: 1, ServiceName: "web"}}
	canonical0 := canonicalVolumeName(durableCallbackTestLeaseUUID, "web", 0)
	mock := &mockDockerClient{RemoveContainerFn: func(_ context.Context, _ string) error { return nil }}
	b := newBackendForProvisionTest(t, mock, map[string]*provision{
		durableCallbackTestLeaseUUID: {ProvisionState: leasesm.ProvisionState{
			LeaseUUID: durableCallbackTestLeaseUUID, Tenant: "tenant-a", ProviderUUID: nominalDockerProviderUUID,
			Status:        backend.ProvisionStatusReady,
			ContainerIDs:  []string{"c1"},
			CallbackURL:   testOperationCallbackURL(server.URL + "/callbacks/provision"),
			Items:         items,
			StackManifest: &manifest.StackManifest{Services: map[string]*manifest.Manifest{"web": {Image: "redis:7"}}},
		}},
	})
	withMicroSKU(b, 512)
	bindBackendToRetentionFixtureStore(t, b, rs)
	installReadyRuntimeProofForTest(t, b, durableCallbackTestLeaseUUID)
	b.cfg.RetainOnClose = true
	b.cfg.CallbackSecret = "test-secret-that-is-long-enough-32chars"
	rebuildCallbackSender(b, server.Client())
	startRetainCloseReplay(t, b)
	require.NoError(t, b.pool.TryAllocate(durableCallbackTestLeaseUUID+"-web-0", "docker-micro", "tenant-a"))

	// The name is listed and has no directory: an earlier destroy renamed
	// the volume, and the publication that follows a destroy did not count
	// its tombstone. The destroy of the name settles it.
	var settled atomic.Bool
	var destroyed, renamed []string
	b.volumes = &mockVolumeManager{
		ListFn: func() ([]string, error) {
			if settled.Load() {
				return nil, nil
			}
			return []string{canonical0}, nil
		},
		PrecheckDestroyFn: func(name managedVolumeName) (destroyPrecheckVerdict, error) {
			switch {
			case name.value() != canonical0:
				return destroyPrecheckNeedsLock, nil
			case settled.Load():
				return destroyPrecheckGone, nil
			default:
				return destroyPrecheckUncounted, nil
			}
		},
		DestroyFn: func(_ context.Context, id string) error {
			destroyed = append(destroyed, id)
			settled.Store(true)
			return nil
		},
		RenameVolumeFn: func(old, _ string) error {
			renamed = append(renamed, old)
			return nil
		},
	}

	require.NoError(t, b.Deprovision(context.Background(), durableCallbackTestLeaseUUID))
	select {
	case <-callbackDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for deprovisioned callback")
	}
	assert.Empty(t, renamed, "a name without a volume must never be retained")
	assert.Equal(t, []string{canonical0}, destroyed, "the name is destroyed under the lock, which settles it")
	rec, err := rs.Get(durableCallbackTestLeaseUUID)
	require.NoError(t, err)
	assert.Nil(t, rec, "no retention record may name a volume that is gone")
}

// The production destroy entry point publishes the tombstone's bound before
// its answer reaches the caller: by the reaper's confirmation read, which
// follows the destroy and precedes dropping the record, the bound is counted.
func TestAfterVolumeDestroyPublishesBeforeTheCallerSettles(t *testing.T) {
	const leaseUUID = "550e8400-e29b-41d4-a716-446655440323"
	name := retainedName(canonicalVolumeName(leaseUUID, "app", 0))
	b := newBackendForTest(&mockDockerClient{}, nil)
	rs := attachRetentionStore(t, b)
	require.NoError(t, putRetentionForTest(t, rs, shared.RetentionEntry{
		OriginalLeaseUUID: leaseUUID,
		Tenant:            "tenant-a",
		Status:            shared.RetentionStatusReaping,
		Items: []backend.LeaseItem{{
			SKU: "docker-small", ServiceName: "app", Quantity: 1,
		}},
		RetainedVolumeNames: []string{name},
		CreatedAt:           time.Now(),
	}))
	var residual atomic.Bool
	var lists atomic.Int32
	var atConfirm atomic.Int64
	b.volumes = &mockVolumeManager{
		ListFn: func() ([]string, error) {
			if lists.Add(1) == 1 {
				return []string{name}, nil
			}
			atConfirm.Store(b.pool.Stats().RetainedDiskMB)
			return nil, nil
		},
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot {
			if residual.Load() {
				return countedTombstones(64, name)
			}
			return volumeDeleteHoldSnapshot{}
		},
		DestroyFn: func(context.Context, string) error {
			residual.Store(true) // the manager just renamed the volume and holds its tombstone
			return nil
		},
	}
	installTestStorageMutationAdapters(b)
	require.NoError(t, b.refreshRetentionAccountingChecked())
	base := b.pool.Stats().RetainedDiskMB

	// The sweep's other stages may report unrelated fixture gaps; only the
	// reaping finalizer, which runs the production destroy entry point, matters.
	_ = b.runRetentionSweep(t.Context())
	record, err := rs.Get(leaseUUID)
	require.NoError(t, err)
	assert.Nil(t, record, "the committed deletion settled the reaping record")
	assert.Equal(t, base+64, atConfirm.Load(),
		"by the time the destroy answered nil, the tombstone's bound was counted")
	require.NoError(t, b.terminalStorageAuthorityError())
}

// The reaper's production destroy entry point answers a retained volume that
// is already gone from the pre-lock check: it never waits behind the
// executor's slice on the lease's namespace, calls no Destroy, and the
// REAPING record is dropped.
func TestReaperAnswersAGoneVolumeWithoutTheLock(t *testing.T) {
	const leaseUUID = "550e8400-e29b-41d4-a716-446655440324"
	name := retainedName(canonicalVolumeName(leaseUUID, "app", 0))
	b := newBackendForTest(&mockDockerClient{}, nil)
	rs := attachRetentionStore(t, b)
	require.NoError(t, putRetentionForTest(t, rs, shared.RetentionEntry{
		OriginalLeaseUUID: leaseUUID,
		Tenant:            "tenant-a",
		Status:            shared.RetentionStatusReaping,
		Items: []backend.LeaseItem{{
			SKU: "docker-small", ServiceName: "app", Quantity: 1,
		}},
		RetainedVolumeNames: []string{name},
		CreatedAt:           time.Now(),
	}))
	var lists, destroys atomic.Int32
	b.volumes = &mockVolumeManager{
		// The first listing still names the volume; its tombstone is counted
		// by the time the reaper asks about the name.
		ListFn: func() ([]string, error) {
			if lists.Add(1) == 1 {
				return []string{name}, nil
			}
			return nil, nil
		},
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot { return countedTombstones(8, name) },
		PrecheckDestroyFn: func(managedVolumeName) (destroyPrecheckVerdict, error) {
			return destroyPrecheckGone, nil
		},
		DestroyFn: func(context.Context, string) error {
			destroys.Add(1)
			return nil
		},
	}
	installTestStorageMutationAdapters(b)

	parsed, err := parseManagedVolumeName(name)
	require.NoError(t, err)
	holding := make(chan struct{})
	release := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = b.volumeAccess.mutateNamespace(context.Background(), []managedVolumeName{parsed},
			func(context.Context) error {
				close(holding)
				<-release
				return nil
			})
	})
	<-holding
	defer func() { close(release); wg.Wait() }()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	started := time.Now()
	// The sweep's other stages may report unrelated fixture gaps; only the
	// reaping finalizer, which runs the production destroy entry point, matters.
	_ = b.runRetentionSweep(ctx)
	assert.Less(t, time.Since(started), 5*time.Second, "the reaper must not wait behind the executor's slice")
	assert.Zero(t, destroys.Load(), "a name that is gone is answered without Destroy")
	record, err := rs.Get(leaseUUID)
	require.NoError(t, err)
	assert.Nil(t, record, "the record of a volume that is gone is dropped")
	require.NoError(t, b.terminalStorageAuthorityError())
}
