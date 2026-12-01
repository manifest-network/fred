package docker

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backend/shared"
)

// dueHold is a held tombstone of the volume name, due at once.
func dueHold(t *testing.T, name string, lastAttempt time.Time) volumeDeleteHoldView {
	t.Helper()
	tombstone := mustXFSTombstone(t, 1, name)
	return volumeDeleteHoldView{
		volume: tombstone.volumeID, tombstone: tombstone.value(), projectID: tombstone.projID,
		reason: holdReasonDeadline, lastAttempt: lastAttempt,
	}
}

// heldSnapshot is a snapshot of the given holds, each under its own name.
func heldSnapshot(views ...volumeDeleteHoldView) volumeDeleteHoldSnapshot {
	snapshot := volumeDeleteHoldSnapshot{holds: make(map[string]volumeDeleteHoldView, len(views))}
	for _, view := range views {
		snapshot.holds[view.id()] = view
	}
	return snapshot
}

// One pass retries the due holds, least recently attempted first, one bounded
// slice each, and stops when its budget can no longer fit a slice.
func TestVolumeDeleteHoldPassRetriesDueHoldsInOrderWithinBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		names := make([]string, 6)
		holds := volumeDeleteHoldSnapshot{holds: map[string]volumeDeleteHoldView{}}
		for i := range names {
			names[i] = canonicalVolumeName("550e8400-e29b-41d4-a716-446655440000", "app", i)
			// Older holds were attempted longer ago; index 0 is the stalest.
			view := dueHold(t, names[i], now.Add(-time.Duration(len(names)-i)*time.Minute))
			holds.holds[view.id()] = view
		}
		b := newBackendForTest(&mockDockerClient{}, nil)
		b.volumes = &mockVolumeManager{VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot { return holds }}

		var order []string
		var sliceBudgets []time.Duration
		retry := backgroundHeldVolumeDeleteRetry(func(ctx context.Context, held volumeDeleteHoldView) error {
			name := held.volume.value()
			deadline, ok := ctx.Deadline()
			require.True(t, ok, "every attempt runs under a slice deadline")
			sliceBudgets = append(sliceBudgets, time.Until(deadline))
			order = append(order, name)
			time.Sleep(20 * time.Second) // each attempt uses (at most) its whole slice
			return nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), volumeDeleteHoldPassBudget)
		defer cancel()
		report := b.runVolumeDeleteHoldPass(ctx, now, retry)

		assert.Equal(t, names[:report.attempted], order, "least recently attempted first")
		assert.Equal(t, 3, report.attempted, "a 60 s pass fits three 20 s attempts and stops")
		for _, budget := range sliceBudgets {
			assert.LessOrEqual(t, budget, volumeDeleteHoldSlice, "no attempt gets more than one slice")
		}
	})
}

// One pass runs attempts of different leases in parallel, up to its worker
// bound, so one very large deletion cannot serialize every other lease's; two
// holds of the same lease never run at once.
func TestVolumeDeleteHoldPassRunsDifferentLeasesInParallel(t *testing.T) {
	const leaseA = "550e8400-e29b-41d4-a716-446655440011"
	const leaseB = "550e8400-e29b-41d4-a716-446655440012"
	a0, a1 := canonicalVolumeName(leaseA, "app", 0), canonicalVolumeName(leaseA, "app", 1)
	b0 := canonicalVolumeName(leaseB, "app", 0)
	base := time.Now().Add(-time.Hour)
	holds := heldSnapshot(dueHold(t, a0, base), dueHold(t, a1, base.Add(time.Minute)), dueHold(t, b0, base.Add(2*time.Minute)))
	b := newBackendForTest(&mockDockerClient{}, nil)
	b.volumes = &mockVolumeManager{VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot { return holds }}

	var mu sync.Mutex
	active := map[string]int{}
	running, peak := 0, 0
	sameLeaseOverlap := false
	proceed := make(chan struct{})
	retry := backgroundHeldVolumeDeleteRetry(func(ctx context.Context, held volumeDeleteHoldView) error {
		lease := managedVolumeLeaseUUID(held.volume)
		mu.Lock()
		active[lease]++
		sameLeaseOverlap = sameLeaseOverlap || active[lease] > 1
		running++
		peak = max(peak, running)
		mu.Unlock()
		select {
		case <-proceed:
		case <-ctx.Done():
		}
		mu.Lock()
		active[lease]--
		running--
		mu.Unlock()
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), volumeDeleteHoldPassBudget)
	defer cancel()
	reports := make(chan volumeDeleteHoldPassReport, 1)
	go func() { reports <- b.runVolumeDeleteHoldPass(ctx, time.Now(), retry) }()
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return peak >= 2
	}, 10*time.Second, 5*time.Millisecond, "two leases' attempts run at once")
	close(proceed)
	report := <-reports
	assert.Equal(t, 3, report.attempted)
	assert.False(t, sameLeaseOverlap, "two holds of one lease never run at once")
	assert.Equal(t, 2, peak, "no more attempts run at once than the worker bound")
}

// A pass that moved a hold forward is followed at once by the next; a pass
// that did not waits for the executor's interval.
func TestVolumeDeleteHoldLoopStartsTheNextPassAtOnceAfterProgress(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBackendForTest(&mockDockerClient{}, nil)
		var passes atomic.Int32
		b.backgroundMaintenance = &backgroundMaintenanceCoordinator{
			retryHeldVolumeDeletesFn: func(context.Context) volumeDeleteHoldPassReport {
				return volumeDeleteHoldPassReport{progressed: passes.Add(1) <= 3}
			},
		}
		b.wg.Go(b.volumeDeleteHoldLoop)
		synctest.Wait()
		require.Equal(t, int32(4), passes.Load(), "three progressing passes are followed at once, the fourth waits")
		time.Sleep(volumeDeleteHoldInterval)
		synctest.Wait()
		require.Equal(t, int32(5), passes.Load())
		b.stopCancel()
		b.wg.Wait()
	})
}

// A hold whose attempts never reach the manager keeps its stale lastAttempt,
// yet still rotates behind the others: the executor orders by its own
// dispatch record too, so the holds a pass could not fit go first next time.
func TestVolumeDeleteHoldPassRotatesHoldsThatNeverReachTheManager(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		holds := volumeDeleteHoldSnapshot{holds: map[string]volumeDeleteHoldView{}}
		names := make([]string, 10)
		for i := range names {
			names[i] = canonicalVolumeName(fmt.Sprintf("550e8400-e29b-41d4-a716-4466554%05d", 41000+i), "app", 0)
			view := dueHold(t, names[i], time.Time{})
			holds.holds[view.id()] = view
		}
		b := newBackendForTest(&mockDockerClient{}, nil)
		b.volumes = &mockVolumeManager{VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot { return holds }}
		var mu sync.Mutex
		var order []string
		retry := backgroundHeldVolumeDeleteRetry(func(ctx context.Context, held volumeDeleteHoldView) error {
			name := held.volume.value()
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			<-ctx.Done() // every attempt uses its whole slice and records nothing
			return ctx.Err()
		})
		pass := func() volumeDeleteHoldPassReport {
			ctx, cancel := context.WithTimeout(t.Context(), volumeDeleteHoldPassBudget)
			defer cancel()
			return b.runVolumeDeleteHoldPass(ctx, time.Now(), retry)
		}
		first := pass()
		require.Equal(t, 8, first.attempted, "a 60 s pass fits four rounds of two 15 s attempts")
		assert.False(t, first.progressed, "attempts that never reached the manager are no progress")
		assert.ElementsMatch(t, names[:8], order)
		order = nil
		second := pass()
		require.GreaterOrEqual(t, second.attempted, 2)
		assert.ElementsMatch(t, names[8:], order[:2], "the holds the first pass could not fit go first")
	})
}

// The executor classifies an attempt from the hold before and after it.
func TestClassifyHeldDeleteAttempt(t *testing.T) {
	t.Parallel()

	now := time.Now()
	parsed, err := parseManagedVolumeName(xfsStageTestVolume)
	require.NoError(t, err)
	before := volumeDeleteHoldView{volume: parsed, tombstone: "stage", reason: holdReasonRecovered, attempts: 1}
	with := func(edit func(*volumeDeleteHoldView)) volumeDeleteHoldView {
		view := before
		view.attempts = 2
		edit(&view)
		return view
	}
	for _, tc := range []struct {
		name      string
		after     volumeDeleteHoldView
		stillHeld bool
		want      heldDeleteAttempt
	}{
		{"completed", volumeDeleteHoldView{}, false, heldDeleteAttempt{progressed: true}},
		{"never reached the manager", before, true, heldDeleteAttempt{}},
		{"slice ran out after removing content", with(func(v *volumeDeleteHoldView) {
			v.reason, v.nextAttempt, v.contentRemoved = holdReasonDeadline, now, true
		}), true, heldDeleteAttempt{progressed: true}},
		// A slice spent in a hung quota command (the zero-usage proof) ends in
		// the same reason but removed nothing: no immediate next pass.
		{"slice ran out without removing content", with(func(v *volumeDeleteHoldView) {
			v.reason, v.nextAttempt = holdReasonDeadline, now
		}), true, heldDeleteAttempt{}},
		{"stopped without removing content", with(func(v *volumeDeleteHoldView) {
			v.reason, v.nextAttempt = holdReasonStopped, now
		}), true, heldDeleteAttempt{}},
		{"refused and backing off", with(func(v *volumeDeleteHoldView) {
			v.reason, v.nextAttempt = holdReasonUndeletable, now.Add(time.Minute)
		}), true, heldDeleteAttempt{}},
		// A refusal is no progress even when it is due at once, so a broken
		// quota report cannot spin the executor.
		{"refused and due at once", with(func(v *volumeDeleteHoldView) {
			v.reason, v.nextAttempt = holdReasonUsageUnprovable, now
		}), true, heldDeleteAttempt{}},
		{"a different tombstone", with(func(v *volumeDeleteHoldView) { v.tombstone = "other" }), true, heldDeleteAttempt{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, classifyHeldDeleteAttempt(before, tc.after, tc.stillHeld, now))
		})
	}
}

// The executor's retry takes only its own lease's namespace, exclusively, and
// never the global recovery gate: another lease mutates freely while a slice
// runs, and the same lease waits.
func TestVolumeDeleteHoldPassTakesOnlyTheLeaseNamespace(t *testing.T) {
	const leaseA = "550e8400-e29b-41d4-a716-446655440001"
	const leaseB = "550e8400-e29b-41d4-a716-446655440002"
	held := canonicalVolumeName(leaseA, "app", 0)
	other := canonicalVolumeName(leaseB, "app", 0)
	b := newBackendForTest(&mockDockerClient{}, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	b.volumes = &mockVolumeManager{
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot {
			return heldSnapshot(dueHold(t, held, time.Time{}))
		},
		RetryHeldVolumeDeleteFn: func(ctx context.Context, name string) error {
			assert.Equal(t, dueHold(t, held, time.Time{}).id(), name, "the manager is given the tombstone's own name")
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		},
	}
	installTestStorageMutationAdapters(b)

	var wg sync.WaitGroup
	wg.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), volumeDeleteHoldPassBudget)
		defer cancel()
		b.backgroundMaintenance.retryHeldVolumeDeletes(ctx)
	})
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the pass never reached the held deletion")
	}

	parse := func(name string) managedVolumeName {
		parsed, err := parseManagedVolumeName(name)
		require.NoError(t, err)
		return parsed
	}
	otherCtx, cancelOther := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelOther()
	require.NoError(t, b.volumeAccess.mutateNamespace(otherCtx, []managedVolumeName{parse(other)},
		func(context.Context) error { return nil }),
		"another lease must not wait on the executor's slice")

	sameCtx, cancelSame := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelSame()
	err := b.volumeAccess.mutateNamespace(sameCtx, []managedVolumeName{parse(held)},
		func(context.Context) error { return nil })
	require.ErrorIs(t, err, context.DeadlineExceeded, "the retry holds its own lease's namespace exclusively")

	close(release)
	wg.Wait()
}

// The executor's first pass runs as soon as it starts; it stops with the
// Backend's lifetime.
func TestVolumeDeleteHoldLoopRunsAtOnceAndStopsWithTheBackend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBackendForTest(&mockDockerClient{}, nil)
		var passes atomic.Int32
		b.backgroundMaintenance = &backgroundMaintenanceCoordinator{
			retryHeldVolumeDeletesFn: func(ctx context.Context) volumeDeleteHoldPassReport {
				passes.Add(1)
				_, hasDeadline := ctx.Deadline()
				assert.True(t, hasDeadline, "each pass runs under its budget")
				return volumeDeleteHoldPassReport{}
			},
		}
		b.wg.Go(b.volumeDeleteHoldLoop)
		synctest.Wait()
		require.Equal(t, int32(1), passes.Load(), "the first pass must not wait for the first tick")
		time.Sleep(volumeDeleteHoldInterval)
		synctest.Wait()
		require.Equal(t, int32(2), passes.Load())
		b.stopCancel()
		b.wg.Wait()
		time.Sleep(10 * volumeDeleteHoldInterval)
		require.Equal(t, int32(2), passes.Load(), "the loop ends with the Backend")
	})
}

// A panic in a pass is contained and counted, and the next pass still runs.
func TestVolumeDeleteHoldIterationCountsPanics(t *testing.T) {
	b := newBackendForTest(&mockDockerClient{}, nil)
	var calls atomic.Int32
	b.backgroundMaintenance = &backgroundMaintenanceCoordinator{
		retryHeldVolumeDeletesFn: func(context.Context) volumeDeleteHoldPassReport {
			if calls.Add(1) == 1 {
				panic("injected hold executor failure")
			}
			return volumeDeleteHoldPassReport{}
		},
	}
	panics := volumeDeleteHoldCleanupPanics
	before := testutil.ToFloat64(panics)
	b.runVolumeDeleteHoldIteration()
	assert.Equal(t, before+1, testutil.ToFloat64(panics))
	b.runVolumeDeleteHoldIteration()
	assert.Equal(t, int32(2), calls.Load(), "a panic cannot kill the executor")
	assert.Equal(t, before+1, testutil.ToFloat64(panics))
}

// The executor's retry goes through the same publication as a destroy. A
// tombstone that a retry leaves held is counted and acknowledged by that
// retry's publication, and one that a retry finishes leaves the pool at once,
// without waiting for a periodic refresh.
func TestExecutorRetryPublishesWhatItChanged(t *testing.T) {
	const boundMB = 64
	name := canonicalVolumeName("550e8400-e29b-41d4-a716-446655440351", "app", 0)
	b := newBackendForTest(&mockDockerClient{}, nil)
	attachRetentionStore(t, b)
	const (
		none = iota
		held
		finished
	)
	var state atomic.Int32
	var retainedAtAcknowledgment atomic.Int64
	var acknowledged atomic.Int32
	b.volumes = &mockVolumeManager{
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot {
			if state.Load() != held {
				return volumeDeleteHoldSnapshot{}
			}
			return uncountedTombstones(boundMB, name)
		},
		RetryHeldVolumeDeleteFn: func(context.Context, string) error {
			if state.Load() == finished {
				return nil
			}
			return heldDeleteErr(name)
		},
		AcknowledgeResidualAccountingFn: func(tokens []residualAccountingToken) []managedVolumeName {
			if len(tokens) != 0 {
				acknowledged.Add(int32(len(tokens)))
				retainedAtAcknowledgment.Store(b.pool.Stats().RetainedDiskMB)
			}
			return nil
		},
	}
	installTestStorageMutationAdapters(b)
	require.NoError(t, b.refreshRetentionAccountingChecked())
	base := b.pool.Stats().RetainedDiskMB

	pass := func() {
		ctx, cancel := context.WithTimeout(t.Context(), volumeDeleteHoldPassBudget)
		defer cancel()
		b.backgroundMaintenance.retryHeldVolumeDeletes(ctx)
	}
	state.Store(held)
	pass()
	assert.Equal(t, base+boundMB, b.pool.Stats().RetainedDiskMB, "a tombstone a retry leaves held is counted")
	assert.Equal(t, int32(1), acknowledged.Load(), "and acknowledged")
	assert.Equal(t, base+boundMB, retainedAtAcknowledgment.Load(),
		"only once the published total counted its bound")

	// The next retry finishes the tombstone: the manager no longer holds it.
	retry := b.volumes.(*mockVolumeManager).RetryHeldVolumeDeleteFn
	b.volumes.(*mockVolumeManager).RetryHeldVolumeDeleteFn = func(ctx context.Context, id string) error {
		state.Store(finished)
		return retry(ctx, id)
	}
	pass()
	assert.Equal(t, base, b.pool.Stats().RetainedDiskMB, "a tombstone a retry finishes leaves the pool at once")
	require.NoError(t, b.terminalStorageAuthorityError())
}

// A close of a lease whose volumes are already gone answers within budget
// while the hold executor's slice holds the lease's namespace, as it does
// while it cleans a tombstone of that lease: neither name needs the lock, no
// Destroy runs, and the close completes.
func TestCloseOfGoneVolumesCompletesWhileTheExecutorHoldsTheLeasesNamespace(t *testing.T) {
	dir := t.TempDir()
	b, stores := openCloseRecoveryBackend(t, dir, &mockDockerClient{}, &mockVolumeManager{})
	seedCloseLeaseFixture(t, b, stores, closeDeprovisionLeaseUUID, "", 2)
	first := canonicalVolumeName(closeDeprovisionLeaseUUID, "app", 0)
	second := canonicalVolumeName(closeDeprovisionLeaseUUID, "app", 1)
	var destroys atomic.Int32
	b.volumes = &mockVolumeManager{
		ListFn: func() ([]string, error) { return nil, nil },
		// Both volumes were renamed to tombstones that admission counts.
		VolumeDeleteHoldsFn: func() volumeDeleteHoldSnapshot { return countedTombstones(8, first, second) },
		PrecheckDestroyFn: func(name managedVolumeName) (destroyPrecheckVerdict, error) {
			switch name.value() {
			case first, second:
				return destroyPrecheckGone, nil
			}
			return destroyPrecheckNeedsLock, nil
		},
		DestroyFn: func(context.Context, string) error {
			destroys.Add(1)
			return nil
		},
	}
	installTestStorageMutationAdapters(b)

	// The executor's slice holds the lease's namespace for the whole test.
	parsed, err := parseManagedVolumeName(first)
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
	require.NoError(t, b.doDeprovisionForTest(t, ctx, closeDeprovisionLeaseUUID))
	assert.Less(t, time.Since(started), 5*time.Second, "the close must not wait behind the executor's slice")
	assert.Zero(t, destroys.Load(), "neither name needed the locked Destroy")
	_, found, err := stores.callbacks.GetCloseIntent(closeDeprovisionLeaseUUID)
	require.NoError(t, err)
	assert.False(t, found, "the close completed")
	require.NoError(t, b.terminalStorageAuthorityError())
	closeCloseRecoveryBackend(t, b, stores)
}

// validatingXFSManager is a real XFS manager whose Validate runs only the
// startup scan: the CAP_SYS_ADMIN probe Validate also makes is unavailable
// to an unprivileged test process.
type validatingXFSManager struct{ *xfsVolumeManager }

func (m validatingXFSManager) Validate() error { return m.loadProjectIDs() }

// Acceptance (ENG-1117): Start serves with a recovered tombstone whose
// cleanup always fails. Start returns nil without any storage-authority
// latch, the hold executor holds the tombstone, and Stop is clean.
func TestStartServesWithAHeldTombstone(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root bypasses directory permissions, so the removal would not fail")
	}
	// Another lease provisions through the nominal mocked path.
	dockerClient := &mockDockerClient{
		PingFn:      func(context.Context) error { return nil },
		CloseFn:     func() error { return nil },
		PullImageFn: func(context.Context, string, time.Duration) error { return nil },
		InspectContainerFn: func(_ context.Context, containerID string) (*ContainerInfo, error) {
			return &ContainerInfo{ContainerID: containerID, Status: "running"}, nil
		},
	}
	b := newBackendForProvisionTest(t, dockerClient, nil)
	bindTestStorageIdentity(t, b, dockerClient)
	t.Cleanup(b.stopCancel)
	operations, ok := concreteOperationSettlementForTest(b.operationSettlement)
	require.True(t, ok)
	b.operationSettlement = operations
	b.cfg.StartupVerifyDuration = 10 * time.Millisecond
	dataPath := t.TempDir()
	tombstone := mustXFSTombstone(t, xfsDeleteTestProjectID, xfsStageTestVolume)
	locked := filepath.Join(tombstone.hostPath(dataPath), writablePathSubdir, "locked")
	require.NoError(t, os.MkdirAll(locked, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(locked, "pinned"), []byte("x"), 0o600))
	require.NoError(t, os.Chmod(locked, 0o500))
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })
	// A second recovered tombstone that is already empty: the executor
	// finishes it.
	gone := mustXFSTombstone(t, xfsDeleteTestProjectID+1, "fred-550e8400-e29b-41d4-a716-446655440001-app-0")
	require.NoError(t, os.Mkdir(gone.hostPath(dataPath), 0o700))
	installXFSQuotaFixture(t, "")
	mgr := newXfsManagerForTest(dataPath)
	b.volumes = validatingXFSManager{mgr}
	installTestStorageMutationAdapters(b)
	bindRetentionOrphanPrunerForTest(t, b)
	// New's identity probe scans before Start's Validate does: the second scan
	// must accept the same tombstones.
	require.NoError(t, mgr.loadProjectIDs())
	_, err := attestManagedVolumeInventory(t.Context(), mgr)
	require.NoError(t, err, "the probe's inventory proof accepts both deletions")

	stop := sync.OnceValue(b.Stop)
	t.Cleanup(func() { _ = stop() })
	require.NoError(t, b.Start(context.Background()))
	require.NoError(t, b.terminalStorageAuthorityError(), "a held deletion never latches")
	require.NoError(t, b.Health(t.Context()), "the Backend reports healthy")
	assert.False(t, mgr.deletesDeferred(), "Start ends its deferral once the executor runs")
	require.Eventually(t, func() bool {
		hold, held := mgr.VolumeDeleteHolds().holds[tombstone.value()]
		return held && hold.attempts >= 1
	}, 10*time.Second, 20*time.Millisecond, "the executor's first pass retries the recovered tombstone at once")
	hold := mgr.VolumeDeleteHolds().holds[tombstone.value()]
	assert.Equal(t, holdReasonUndeletable, hold.reason)
	assert.DirExists(t, tombstone.hostPath(dataPath), "the tombstone stays")
	mgr.mu.Lock()
	owner := mgr.activeIDs[tombstone.projID]
	mgr.mu.Unlock()
	assert.Equal(t, tombstone.value(), owner, "the project ID stays reserved")
	require.Eventually(t, func() bool {
		_, held := mgr.VolumeDeleteHolds().holds[gone.value()]
		_, statErr := os.Lstat(gone.hostPath(dataPath))
		return !held && errors.Is(statErr, fs.ErrNotExist)
	}, 10*time.Second, 20*time.Millisecond, "the executor finishes the empty tombstone")
	b.sampleVolumeDeleteHoldMetrics()
	assert.InDelta(t, 1, testutil.ToFloat64(volumeTombstones), 0, "the gauge reports the one held tombstone")

	const otherLease = "550e8400-e29b-41d4-a716-446655449999"
	// The bound-identity fixture makes every profile stateless, so this
	// provision never reaches the held manager's namespace.
	request := newProvisionRequest(otherLease, "tenant-b", "docker-small", 1, validManifestJSON("nginx:latest"))
	require.NoError(t, b.Provision(t.Context(), request))
	require.Eventually(t, func() bool {
		b.provisionsMu.RLock()
		defer b.provisionsMu.RUnlock()
		other := b.provisions[otherLease]
		return other != nil && other.Status == backend.ProvisionStatusReady
	}, provisionFlowTimeout, 20*time.Millisecond, "another lease provisions while the deletion is held")
	require.NoError(t, b.terminalStorageAuthorityError())
	require.NoError(t, stop(), "Stop is clean with a hold outstanding")
}

// Start never waits on a tenant tree: a deletion first requested during
// Start, under the deferral Start holds, commits its rename and is handed to
// the executor without an attempt, so several closes whose volumes need long
// removals do not stretch Start.
func TestStartDefersFirstTimeDeletesToTheExecutor(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	t.Cleanup(mgr.DeferDeletesUntilExecutorRuns().End)
	installLoggingXFSQuota(t)
	started := time.Now()
	for i := range 3 {
		name := canonicalVolumeName("550e8400-e29b-41d4-a716-446655440000", "app", i)
		volumePath := filepath.Join(dataPath, name)
		require.NoError(t, os.Mkdir(volumePath, 0o700))
		require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID+uint32(i)))
		buildDirectoryChain(t, volumePath, writablePathSubdir, 64)
		require.NoError(t, mgr.Destroy(t.Context(), name))
		_, tombstone := tombstoneForTest(t, mgr, name)
		assert.DirExists(t, filepath.Join(tombstone, writablePathSubdir), "nothing is removed during Start")
	}
	assert.Less(t, time.Since(started), liveXFSDeleteBudget, "three deferrals take no removal time")
	assert.Equal(t, 3, mgr.VolumeDeleteHolds().tombstones().count, "each tombstone is held and counted without an attempt")
}

// Start's deferral lasts only while Start runs: it is open from Start's entry,
// and a Start that fails before its hold executor runs ends it as well, so the
// manager deletes inline again instead of handing deletions to an executor
// that never started.
func TestStartEndsItsDeleteDeferralWhenItFails(t *testing.T) {
	dataPath := t.TempDir()
	mgr := newXfsManagerForTest(dataPath)
	installXFSQuotaFixture(t, "")
	unavailable := errors.New("docker daemon unavailable")
	var deferredDuringStart atomic.Bool
	dockerClient := &mockDockerClient{
		PingFn: func(context.Context) error {
			deferredDuringStart.Store(mgr.deletesDeferred())
			return unavailable
		},
		CloseFn: func() error { return nil },
	}
	b := newBackendForProvisionTest(t, dockerClient, nil)
	bindTestStorageIdentity(t, b, dockerClient)
	t.Cleanup(b.stopCancel)
	b.volumes = validatingXFSManager{mgr}

	require.ErrorIs(t, b.Start(context.Background()), unavailable)
	assert.True(t, deferredDuringStart.Load(), "Start defers first-time deletions from its entry")
	assert.False(t, mgr.deletesDeferred(), "a failed Start ends its deferral")

	const name = "fred-550e8400-e29b-41d4-a716-446655440000-app-0"
	volumePath := filepath.Join(dataPath, name)
	require.NoError(t, os.Mkdir(volumePath, 0o700))
	require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID))
	require.NoError(t, mgr.Destroy(t.Context(), name), "the manager deletes inline again")
	assert.NoDirExists(t, volumePath)
	assert.Empty(t, mgr.VolumeDeleteHolds().holds)
}

// unpublishableTombstones is a snapshot whose bound no publication can add to
// a store-derived total above zero: every publication fails while it is held.
func unpublishableTombstones() volumeDeleteHoldSnapshot {
	return uncountedTombstones(math.MaxInt64, canonicalVolumeName("550e8400-e29b-41d4-a716-446655440399", "app", 0))
}

// failPublications makes every publication after a destroy fail until the
// returned function is called.
func failPublications(t *testing.T, b *Backend, volumes *mockVolumeManager) (recovered func()) {
	t.Helper()
	var failing atomic.Bool
	failing.Store(true)
	volumes.VolumeDeleteHoldsFn = func() volumeDeleteHoldSnapshot {
		if failing.Load() {
			return unpublishableTombstones()
		}
		return volumeDeleteHoldSnapshot{}
	}
	b.retentionAccountingMu.Lock()
	b.retentionStoreDiskMB, b.retentionStoreDiskKnown = 1, true
	b.retentionAccountingMu.Unlock()
	require.Error(t, b.refreshHeldResidualAccounting(), "the fixture's publication fails")
	return func() { failing.Store(false) }
}

// A failed restore's rollback routes its destroy of a restore-created volume
// through the same pre-lock check and the same publication as every destroy.
// A created volume that is already gone answers at once, with no destroy and
// no lock wait, even while the executor holds the lease's namespace; when the
// publication after that answer fails, the rollback stays pending. While it
// is pending the rollback keeps every authority it holds: the operation
// intent (the destination's recovery fence), the source record in Restoring
// under this destination and generation, which the restoring finalizer cannot
// overtake, and the destination's reservations; no terminal callback is
// published.
func TestRestoreRollbackStaysPendingWhileThePublicationForAGoneCreatedVolumeFails(t *testing.T) {
	f := newInterruptedRestoreRecoveryFixture(
		t, 2, []string{"exited"}, backend.ProvisionStatusFailed, true,
	)
	// Every pass after the first finds the operation's containers gone. Expire
	// the window in which an empty generation may still become visible, as the
	// sibling restore-recovery tests do, so that each pass reaches the rollback
	// instead of deferring it for as long as the host happens to be fast.
	f.b.cfg.ProvisionTimeout = time.Nanosecond
	requirePending := func() {
		t.Helper()
		intents, err := f.b.operationSettlement.ListOperationIntents()
		require.NoError(t, err)
		require.Len(t, intents, 1, "the operation intent stays")
		require.NoError(t, f.b.reconcileRestoringWithAuthority(t.Context(), *f.source))
		record, err := f.retentions.Get(f.spec.SourceLeaseUUID)
		require.NoError(t, err)
		require.NotNil(t, record)
		assert.Equal(t, shared.RetentionStatusRestoring, record.Status, "the finalizer cannot overtake the rollback")
		assert.Equal(t, f.spec.LeaseUUID, record.NewLeaseUUID)
		assert.Equal(t, f.source.Generation, record.Generation)
		for _, allocationID := range f.allocation {
			assert.NotNil(t, f.b.pool.GetAllocation(allocationID), "the destination keeps its reservation")
		}
		callbacks, err := f.callbacks.ListPending()
		require.NoError(t, err)
		for _, callback := range callbacks {
			assert.NotEqual(t, f.spec.LeaseUUID, callback.LeaseUUID, "no terminal callback while the rollback is pending")
		}
	}
	volumes, ok := f.b.volumes.(*mockVolumeManager)
	require.True(t, ok)
	created := canonicalVolumeName(f.spec.LeaseUUID, f.spec.Items[0].ServiceName, 1)
	// A pass's listing still names the created volume; by the time the
	// rollback asks about the name it is gone, and no later listing of that
	// pass names it. Only the rollback's own failed answer then keeps the
	// rollback pending.
	var listedStill, answeredThisPass atomic.Bool
	listedStill.Store(true)
	listed := volumes.ListForProofFn
	volumes.ListForProofFn = func(ctx context.Context) ([]string, error) {
		names, err := listed(ctx)
		if listedStill.Load() && !answeredThisPass.Load() {
			names = append(names, created)
		}
		return names, err
	}
	volumes.PrecheckDestroyFn = func(name managedVolumeName) (destroyPrecheckVerdict, error) {
		if name.value() != created {
			return destroyPrecheckNeedsLock, nil
		}
		answeredThisPass.Store(true)
		return destroyPrecheckGone, nil
	}
	volumes.DestroyFn = func(_ context.Context, name string) error {
		f.record("destroy:" + name)
		return nil
	}
	publicationsRecover := failPublications(t, f.b, volumes)

	// First pass: the adopted source volume is re-quarantined, and the failed
	// publication for the restore-created volume keeps the rollback pending.
	retries := operationIntentRecoveryCleanupRetriesTotal.WithLabelValues("restore")
	before := testutil.ToFloat64(retries)
	require.NoError(t, f.b.recoverOperationIntents(t.Context()))
	assert.Equal(t, before+1, testutil.ToFloat64(retries), "the rollback remains pending for the next pass")
	assert.Equal(t, []string{"remove:restore-container-0", "re-quarantine"}, f.snapshotEvents())
	require.NoError(t, f.b.terminalStorageAuthorityError(), "a failed publication never latches")
	requirePending()
	answeredThisPass.Store(false)

	// Second pass while the executor holds the lease's namespace: the name
	// answers without waiting for the lock.
	parsed, err := parseManagedVolumeName(created)
	require.NoError(t, err)
	holding := make(chan struct{})
	release := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = f.b.volumeAccess.mutateNamespace(context.Background(), []managedVolumeName{parsed},
			func(context.Context) error {
				close(holding)
				<-release
				return nil
			})
	})
	<-holding
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	started := time.Now()
	err = f.b.recoverOperationIntents(ctx)
	cancel()
	assert.Less(t, time.Since(started), 5*time.Second, "the rollback must not wait behind the executor's slice")
	require.NoError(t, err)
	assert.Equal(t, before+2, testutil.ToFloat64(retries), "the second pass reaches the same answer")
	close(release)
	wg.Wait()
	requirePending()

	// The publication succeeds: the rollback completes without destroying anything.
	publicationsRecover()
	listedStill.Store(false)
	require.NoError(t, f.b.recoverOperationIntents(t.Context()))
	require.NoError(t, f.b.reconcileRestoringWithAuthority(t.Context(), *f.source))
	assertInterruptedRestoreSettled(t, f)
	for _, event := range f.snapshotEvents() {
		assert.NotContains(t, event, "destroy:", "the rollback never destroyed the name that was gone")
	}
}

// A restore-created volume whose pre-lock answer fails does not stall the
// rollback's locked step: that step still runs (it also returns an
// interrupted source's volumes to retention) and destroys the other created
// volume, and only then does the failed answer keep the rollback pending.
func TestRestoreRollbackFailedPreLockAnswerDoesNotStallTheLockedStep(t *testing.T) {
	f := newInterruptedRestoreRecoveryFixture(
		t, 3, []string{"exited"}, backend.ProvisionStatusFailed, true,
	)
	volumes, ok := f.b.volumes.(*mockVolumeManager)
	require.True(t, ok)
	dockerMock, ok := f.b.docker.(*mockDockerClient)
	require.True(t, ok)
	dockerMock.ListVolumeWritersFn = func(context.Context) ([]ContainerInfo, error) { return nil, nil }
	gone := canonicalVolumeName(f.spec.LeaseUUID, f.spec.Items[0].ServiceName, 1)
	present := canonicalVolumeName(f.spec.LeaseUUID, f.spec.Items[0].ServiceName, 2)
	var presentGone atomic.Bool
	listed := volumes.ListForProofFn
	volumes.ListForProofFn = func(ctx context.Context) ([]string, error) {
		names, err := listed(ctx)
		names = append(names, gone)
		if !presentGone.Load() {
			names = append(names, present)
		}
		return names, err
	}
	volumes.PrecheckDestroyFn = func(name managedVolumeName) (destroyPrecheckVerdict, error) {
		if name.value() == gone {
			return destroyPrecheckGone, nil
		}
		return destroyPrecheckNeedsLock, nil
	}
	volumes.DestroyFn = func(_ context.Context, name string) error {
		f.record("destroy:" + name)
		if name == present {
			presentGone.Store(true)
		}
		return nil
	}
	failPublications(t, f.b, volumes)

	retries := operationIntentRecoveryCleanupRetriesTotal.WithLabelValues("restore")
	before := testutil.ToFloat64(retries)
	require.NoError(t, f.b.recoverOperationIntents(t.Context()))
	assert.Contains(t, f.snapshotEvents(), "destroy:"+present,
		"the locked step ran despite the failed pre-lock answer")
	assert.NotContains(t, f.snapshotEvents(), "destroy:"+gone, "the name that is gone is answered, never destroyed")
	assert.Equal(t, before+1, testutil.ToFloat64(retries), "the failed answer keeps the rollback pending")
	intents, err := f.b.operationSettlement.ListOperationIntents()
	require.NoError(t, err)
	require.Len(t, intents, 1)
	require.NoError(t, f.b.terminalStorageAuthorityError())
}

// Start with three pending closes never waits on their volumes' trees: each
// close's deletion is handed to the executor without an attempt during Start,
// and once the executor runs it removes them and resumes the closes.
func TestStartWithPendingClosesDefersTheirDeletesToTheExecutor(t *testing.T) {
	dir := t.TempDir()
	mock := &mockDockerClient{
		PingFn:  func(context.Context) error { return nil },
		CloseFn: func() error { return nil },
	}
	b, stores := openCloseRecoveryBackend(t, dir, mock, &mockVolumeManager{})
	leases := []string{
		"550e8400-e29b-41d4-a716-446655440601",
		"550e8400-e29b-41d4-a716-446655440602",
		"550e8400-e29b-41d4-a716-446655440603",
	}
	names := make([]string, len(leases))
	for i, lease := range leases {
		names[i] = canonicalVolumeName(lease, "app", 0)
		seedCloseLeaseFixture(t, b, stores, lease, "", 1)
	}
	// Each close was interrupted before its volume deletion finished.
	b.volumes = &mockVolumeManager{
		ListFn:    func() ([]string, error) { return names, nil },
		DestroyFn: func(_ context.Context, name string) error { return heldDeleteErr(name) },
	}
	for _, lease := range leases {
		require.Error(t, b.doDeprovisionForTest(t, t.Context(), lease))
	}

	dataPath := t.TempDir()
	for i, name := range names {
		volumePath := filepath.Join(dataPath, name)
		require.NoError(t, os.Mkdir(volumePath, 0o700))
		require.NoError(t, writeProjectIDFile(volumePath, xfsDeleteTestProjectID+uint32(i)))
		buildDirectoryChain(t, volumePath, writablePathSubdir, 64)
	}
	installLoggingXFSQuota(t)
	mgr := newXfsManagerForTest(dataPath)
	b.volumes = validatingXFSManager{mgr}
	bindRetentionOrphanPrunerForTest(t, b)
	// Hold the executor's first pass until the test has observed Start's work.
	pass := b.backgroundMaintenance.retryHeldVolumeDeletesFn
	gate := make(chan struct{})
	b.backgroundMaintenance.retryHeldVolumeDeletesFn = func(ctx context.Context) volumeDeleteHoldPassReport {
		select {
		case <-gate:
		case <-ctx.Done():
			return volumeDeleteHoldPassReport{}
		}
		return pass(ctx)
	}

	stop := sync.OnceValue(b.Stop)
	t.Cleanup(func() { _ = stop() })
	started := time.Now()
	require.NoError(t, b.Start(context.Background()))
	assert.Less(t, time.Since(started), liveXFSDeleteBudget, "Start does not wait on any tenant tree")
	// The closes complete while the executor's first pass is still held: a
	// close needs its volume renamed and its tombstone counted, not removed.
	require.Eventually(t, func() bool {
		for _, lease := range leases {
			if _, found, err := stores.callbacks.GetCloseIntent(lease); err != nil || found {
				return false
			}
		}
		return true
	}, 30*time.Second, 50*time.Millisecond, "each close completes on its committed, counted deletion")
	for _, name := range names {
		hold, tombstone := tombstoneForTest(t, mgr, name)
		assert.Equal(t, holdReasonDeadline, hold.reason)
		assert.Zero(t, hold.attempts, "%s: no removal is attempted during Start", name)
		assert.True(t, hold.callerSettled, "%s: its tombstone is counted", name)
		assert.NoDirExists(t, filepath.Join(dataPath, name), "%s: the volume's name is free", name)
		assert.DirExists(t, filepath.Join(tombstone, writablePathSubdir), "%s: nothing is removed during Start", name)
	}

	close(gate)
	require.Eventually(t, func() bool { return len(mgr.VolumeDeleteHolds().holds) == 0 },
		30*time.Second, 50*time.Millisecond, "the executor removes the tombstones")
	left, err := os.ReadDir(dataPath)
	require.NoError(t, err)
	assert.Empty(t, left)
	require.NoError(t, b.terminalStorageAuthorityError())
	require.NoError(t, stop())
}
