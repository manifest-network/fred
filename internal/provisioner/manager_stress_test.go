package provisioner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/manifest-network/fred/internal/backend"
	"github.com/manifest-network/fred/internal/backendidentity"
	"github.com/manifest-network/fred/internal/chain"
	"github.com/manifest-network/fred/internal/chain/chaintest"
	"github.com/manifest-network/fred/internal/provisioner/placement"
	"github.com/manifest-network/fred/internal/testsupport/placementstore"
)

// suppressLogs replaces the default logger with a no-op logger for the duration of the test.
// Returns a cleanup function that restores the original logger.
func suppressLogs(t testing.TB) {
	t.Helper()
	original := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() {
		slog.SetDefault(original)
	})
}

// stressPendingLease returns the pending lease the chain mock answers with. It
// carries one item: the manager rejects a lease without items before it
// reaches the backend, and the backend's provision count is what these tests
// and the end-to-end benchmark measure.
func stressPendingLease(uuid string) *billingtypes.Lease {
	return &billingtypes.Lease{
		Uuid:         uuid,
		State:        billingtypes.LEASE_STATE_PENDING,
		Tenant:       "manifest1test",
		ProviderUuid: "provider-uuid",
		Items:        []billingtypes.LeaseItem{{SkuUuid: "sku-1", Quantity: 1}},
	}
}

// reportLoadProgress logs the sent and processed counts at every interval until
// the returned function is called. That function waits for the reporter to
// end: a t.Logf after its test has returned panics.
func reportLoadProgress(t *testing.T, interval time.Duration, sent, processed *atomic.Int64) (stop func()) {
	t.Helper()

	done := make(chan struct{})
	var reporter sync.WaitGroup
	reporter.Go(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		lastCount := int64(0)
		lastTime := time.Now()

		for {
			select {
			case <-done:
				return
			case <-ticker.C:
			}
			current := processed.Load()
			rate := float64(current-lastCount) / time.Since(lastTime).Seconds()
			total := sent.Load()
			t.Logf("  Sent: %d, Processed: %d, Rate: %.0f/sec, Backlog: %d", total, current, rate, total-current)
			lastCount = current
			lastTime = time.Now()
		}
	})
	return func() {
		close(done)
		reporter.Wait()
	}
}

// loadStallTimeout is how long a load test of the default suite waits for the
// next provision before it gives up. Those tests have no other deadline. How
// long a lease takes depends on the filesystem under the placement database,
// which syncs every write, so only a manager that stopped making progress is
// a failure.
const loadStallTimeout = 30 * time.Second

// optedIn reports whether the run sets the variable to 1. Any other value,
// 0 included, leaves the tests it guards skipped.
func optedIn(variable string) bool {
	return os.Getenv(variable) == "1"
}

// throughputEnv opts a run into the tests that require an absolute rate.
const throughputEnv = "STRESS_TEST_THROUGHPUT"

// requireThroughputRun skips a test that requires an absolute rate unless the
// run asks for those with STRESS_TEST_THROUGHPUT=1. Their workloads and
// deadlines were sized with the placement database on memory-backed storage.
// On a disk every lease waits for the database's syncs, and the same code
// falls short of them by a factor that depends on the disk and says nothing
// about the manager. Whoever sets the variable chooses the storage: the
// database is in the test's temporary directory, which testing puts under
// GOTMPDIR when that is set and under TMPDIR otherwise. The test opens its
// store with throughputPlacementStore, which logs the path next to the
// result.
//
// The load tests without this call run in the default suite. They send a
// fixed 1,000 leases and require the backend to provision each of them, by
// lease UUID, however long the storage takes.
func requireThroughputRun(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping throughput test in short mode")
	}
	if !optedIn(throughputEnv) {
		t.Skipf("skipping throughput test; set %s=1, with the temporary directory on memory-backed storage, to run", throughputEnv)
	}
}

// requireLargeThroughputRun also requires STRESS_TEST_LARGE=1, for the tests
// whose backlog needs several gigabytes of memory.
func requireLargeThroughputRun(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping throughput test in short mode")
	}
	if !optedIn("STRESS_TEST_LARGE") {
		t.Skip("skipping large throughput test; set STRESS_TEST_LARGE=1, with the temporary directory on memory-backed storage, to run")
	}
}

// throughputPlacementStore opens the placement store of a throughput test and
// logs the path of its database, which is what decides the test's result.
func throughputPlacementStore(t *testing.T) *placement.Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "placements.db")
	t.Logf("Placement database: %s", path)
	return newTestPlacementAuthorityAt(t, path)
}

// TestManager_StressTest_10K pushes 10,000 events through the system.
func TestManager_StressTest_10K(t *testing.T) {
	requireThroughputRun(t)
	runManagerStressTest(t, 10_000, 50)
}

// TestManager_StressTest_50K pushes 50,000 events through the system.
func TestManager_StressTest_50K(t *testing.T) {
	requireThroughputRun(t)
	runManagerStressTest(t, 50_000, 100)
}

// TestManager_StressTest_100K pushes 100,000 events through the system.
func TestManager_StressTest_100K(t *testing.T) {
	requireThroughputRun(t)
	runManagerStressTest(t, 100_000, 200)
}

// TestManager_StressTest_500K pushes 500,000 events through the system.
// Run with: STRESS_TEST_LARGE=1 go test -run TestManager_StressTest_500K
func TestManager_StressTest_500K(t *testing.T) {
	requireLargeThroughputRun(t)
	runManagerStressTest(t, 500_000, 500)
}

// TestManager_StressTest_1M pushes 1,000,000 events through the system.
// Run with: STRESS_TEST_LARGE=1 go test -run TestManager_StressTest_1M
func TestManager_StressTest_1M(t *testing.T) {
	requireLargeThroughputRun(t)
	runManagerStressTest(t, 1_000_000, 1000)
}

func runManagerStressTest(t *testing.T, numEvents, numGoroutines int) {
	suppressLogs(t)

	var provisionCount atomic.Int64
	var getLeaseCount atomic.Int64

	mockBackend := &mockBenchBackend{name: "test", count: &provisionCount}

	router, _ := backend.NewRouter(backend.RouterConfig{
		Backends: []backend.BackendEntry{{Backend: mockBackend, IsDefault: true}},
	})

	mockChain := &chaintest.MockClient{
		GetLeaseFunc: func(ctx context.Context, uuid string) (*billingtypes.Lease, error) {
			getLeaseCount.Add(1)
			return stressPendingLease(uuid), nil
		},
	}

	mgr, err := newTestManager(t, ManagerConfig{
		BillingPolicy:  placementstore.NoBillingOnlySKUs(),
		ProviderUUID:   "provider-uuid",
		PlacementStore: throughputPlacementStore(t),
	}, router, mockChain)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())

	// Start manager in goroutine
	go func() {
		mgr.Start(ctx)
	}()

	// Wait for router to be ready
	select {
	case <-mgr.Running():
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for manager to start")
	}

	// Collect memory stats before
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	var wg sync.WaitGroup
	start := time.Now()
	eventsPerGoroutine := numEvents / numGoroutines

	// Publish events from multiple goroutines
	for g := range numGoroutines {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := range eventsPerGoroutine {
				event := chain.LeaseEvent{
					Type:         chain.LeaseCreated,
					LeaseUUID:    fmt.Sprintf("lease-%d-%d", gid, i),
					ProviderUUID: "provider-uuid",
					Tenant:       "manifest1test",
				}
				mgr.PublishLeaseEvent(event)
			}
		}(g)
	}

	wg.Wait()
	publishDone := time.Since(start)

	t.Logf("Published %d events in %v (%.0f events/sec)",
		numEvents, publishDone, float64(numEvents)/publishDone.Seconds())

	// Wait for processing with progress updates
	deadline := time.Now().Add(60 * time.Second)
	lastLog := time.Now()
	lastCount := int64(0)

	for time.Now().Before(deadline) && provisionCount.Load() < int64(numEvents) {
		time.Sleep(100 * time.Millisecond)

		// Log progress every 2 seconds
		if time.Since(lastLog) > 2*time.Second {
			current := provisionCount.Load()
			rate := float64(current-lastCount) / time.Since(lastLog).Seconds()
			t.Logf("  Progress: %d/%d (%.0f%%) - %.0f events/sec",
				current, numEvents, float64(current)/float64(numEvents)*100, rate)
			lastLog = time.Now()
			lastCount = current
		}
	}

	elapsed := time.Since(start)
	processed := provisionCount.Load()

	// Collect memory stats after
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	// Clean shutdown
	cancel()
	mgr.Close()

	// Results
	t.Logf("")
	t.Logf("=== STRESS TEST RESULTS ===")
	t.Logf("Events: %d", numEvents)
	t.Logf("Goroutines: %d", numGoroutines)
	t.Logf("")
	t.Logf("Publishing:")
	t.Logf("  Duration: %v", publishDone)
	t.Logf("  Rate: %.0f events/sec", float64(numEvents)/publishDone.Seconds())
	t.Logf("")
	t.Logf("Processing:")
	t.Logf("  Processed: %d/%d (%.1f%%)", processed, numEvents, float64(processed)/float64(numEvents)*100)
	t.Logf("  GetLease calls: %d", getLeaseCount.Load())
	t.Logf("  Total time: %v", elapsed)
	t.Logf("  Throughput: %.0f events/sec", float64(processed)/elapsed.Seconds())
	t.Logf("")
	t.Logf("Memory:")
	t.Logf("  Alloc before: %d MB", memBefore.Alloc/1024/1024)
	t.Logf("  Alloc after: %d MB", memAfter.Alloc/1024/1024)
	t.Logf("  Total alloc: %d MB", memAfter.TotalAlloc/1024/1024)
	t.Logf("  Num GC: %d", memAfter.NumGC-memBefore.NumGC)

	// Verify we processed most events
	successRate := float64(processed) / float64(numEvents) * 100
	assert.GreaterOrEqual(t, successRate, float64(95), "Expected at least 95%% success rate, got %.1f%%", successRate)
}

// TestManager_SustainedLoad requires the manager to keep up with 1,000 events
// per second for ten seconds.
func TestManager_SustainedLoad(t *testing.T) {
	requireThroughputRun(t)
	suppressLogs(t)

	var provisionCount atomic.Int64
	mockBackend := &mockBenchBackend{name: "test", count: &provisionCount}

	router, _ := backend.NewRouter(backend.RouterConfig{
		Backends: []backend.BackendEntry{{Backend: mockBackend, IsDefault: true}},
	})

	mockChain := &chaintest.MockClient{
		GetLeaseFunc: func(ctx context.Context, uuid string) (*billingtypes.Lease, error) {
			return stressPendingLease(uuid), nil
		},
	}

	mgr, err := newTestManager(t, ManagerConfig{
		BillingPolicy:  placementstore.NoBillingOnlySKUs(),
		ProviderUUID:   "provider-uuid",
		PlacementStore: throughputPlacementStore(t),
	}, router, mockChain)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		mgr.Start(ctx)
	}()

	select {
	case <-mgr.Running():
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for manager to start")
	}

	// Sustained load: 1000 events/sec for 10 seconds
	const (
		targetRPS  = 1000
		duration   = 10 * time.Second
		numWorkers = 10
	)

	eventsPerWorkerPerSec := targetRPS / numWorkers
	intervalPerEvent := time.Second / time.Duration(eventsPerWorkerPerSec)

	var wg sync.WaitGroup
	var totalSent atomic.Int64
	start := time.Now()

	// Start workers
	for w := range numWorkers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			ticker := time.NewTicker(intervalPerEvent)
			defer ticker.Stop()

			eventID := 0
			for {
				select {
				case <-ticker.C:
					if time.Since(start) >= duration {
						return
					}
					event := chain.LeaseEvent{
						Type:         chain.LeaseCreated,
						LeaseUUID:    fmt.Sprintf("sustained-%d-%d", workerID, eventID),
						ProviderUUID: "provider-uuid",
						Tenant:       "manifest1test",
					}
					mgr.PublishLeaseEvent(event)
					totalSent.Add(1)
					eventID++
				}
			}
		}(w)
	}

	// Monitor progress
	defer reportLoadProgress(t, 2*time.Second, &totalSent, &provisionCount)()

	wg.Wait()
	sendDone := time.Since(start)
	sent := totalSent.Load()

	// Wait for processing to catch up
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && provisionCount.Load() < sent {
		time.Sleep(100 * time.Millisecond)
	}

	elapsed := time.Since(start)
	processed := provisionCount.Load()

	cancel()
	mgr.Close()

	actualRPS := float64(sent) / sendDone.Seconds()
	processedRPS := float64(processed) / elapsed.Seconds()

	t.Logf("")
	t.Logf("=== SUSTAINED LOAD RESULTS ===")
	t.Logf("Target: %d events/sec for %v", targetRPS, duration)
	t.Logf("Actual send rate: %.0f events/sec", actualRPS)
	t.Logf("Total sent: %d", sent)
	t.Logf("Total processed: %d (%.1f%%)", processed, float64(processed)/float64(sent)*100)
	t.Logf("Processing rate: %.0f events/sec", processedRPS)

	assert.GreaterOrEqual(t, processed, int64(float64(sent)*0.95), "Expected at least 95%% processed, got %.1f%%", float64(processed)/float64(sent)*100)
}

// TestManager_WithBackendLatency requires every one of 1,000 leases to reach a
// backend that takes its time over each provision call.
func TestManager_WithBackendLatency(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping latency test in short mode")
	}

	latencies := []time.Duration{1 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond}

	for _, latency := range latencies {
		t.Run(fmt.Sprintf("latency=%v", latency), func(t *testing.T) {
			const numEvents = 1000

			ledger := newLeaseLedger(numEvents)
			mockBackend := &mockLatencyBackend{
				name:    "test",
				ledger:  ledger,
				latency: latency,
			}

			router, _ := backend.NewRouter(backend.RouterConfig{
				Backends: []backend.BackendEntry{{Backend: mockBackend, IsDefault: true}},
			})

			mockChain := &chaintest.MockClient{
				GetLeaseFunc: func(ctx context.Context, uuid string) (*billingtypes.Lease, error) {
					return stressPendingLease(uuid), nil
				},
			}

			mgr, err := newTestManager(t, ManagerConfig{
				BillingPolicy: placementstore.NoBillingOnlySKUs(),
				ProviderUUID:  "provider-uuid",
			}, router, mockChain)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(context.Background())

			go func() {
				mgr.Start(ctx)
			}()

			select {
			case <-mgr.Running():
			case <-time.After(5 * time.Second):
				require.Fail(t, "timeout waiting for manager to start")
			}

			start := time.Now()

			for i := range numEvents {
				publishExpectedLease(t, mgr, ledger, fmt.Sprintf("latency-lease-%d", i))
			}

			publishDone := time.Since(start)

			var elapsed time.Duration
			var processed int
			err = finishLoadRun(ledger, loadStallTimeout, func() {
				elapsed = time.Since(start)
				processed = numEvents - ledger.missing()
			}, managerStopper(mgr, cancel))

			t.Logf("Backend latency: %v", latency)
			t.Logf("  Published: %d in %v", numEvents, publishDone)
			t.Logf("  Processed: %d/%d in %v (%.0f events/sec)",
				processed, numEvents, elapsed, float64(processed)/elapsed.Seconds())

			assert.NoError(t, err)
		})
	}
}

// mockLatencyBackend adds artificial latency to simulate real backends.
type mockLatencyBackend struct {
	name    string
	ledger  *leaseLedger
	latency time.Duration
}

func (m *mockLatencyBackend) Name() string { return m.name }
func (m *mockLatencyBackend) Provision(ctx context.Context, req backend.ProvisionRequest) error {
	time.Sleep(m.latency)
	m.ledger.provisioned(req.LeaseUUID)
	return nil
}
func (m *mockLatencyBackend) GetInfo(ctx context.Context, leaseUUID string) (*backend.LeaseInfo, error) {
	time.Sleep(m.latency)
	info := backend.LeaseInfo{Host: "10.0.0.1"}
	return &info, nil
}
func (m *mockLatencyBackend) Deprovision(ctx context.Context, leaseUUID string) error {
	time.Sleep(m.latency)
	return nil
}
func (m *mockLatencyBackend) ListProvisions(ctx context.Context) ([]backend.ProvisionInfo, error) {
	return nil, nil
}
func (m *mockLatencyBackend) ListProvisionsWithIdentity(
	ctx context.Context,
) ([]backend.ProvisionInfo, backendidentity.ID, error) {
	rows, err := m.ListProvisions(ctx)
	return rows, testBackendStorageID(m.name), err
}
func (m *mockLatencyBackend) LookupProvisions(ctx context.Context, uuids []string) ([]backend.ProvisionInfo, error) {
	return nil, nil
}
func (m *mockLatencyBackend) Health(ctx context.Context) error       { return nil }
func (m *mockLatencyBackend) RefreshState(ctx context.Context) error { return nil }
func (m *mockLatencyBackend) GetProvision(ctx context.Context, leaseUUID string) (*backend.ProvisionInfo, error) {
	return nil, backend.ErrNotProvisioned
}
func (m *mockLatencyBackend) GetLogs(ctx context.Context, leaseUUID string, tail int) (map[string]string, error) {
	return nil, backend.ErrNotProvisioned
}
func (m *mockLatencyBackend) Restart(ctx context.Context, req backend.RestartRequest) error {
	return nil
}
func (m *mockLatencyBackend) Update(ctx context.Context, req backend.UpdateRequest) error {
	return nil
}
func (m *mockLatencyBackend) Restore(ctx context.Context, req backend.RestoreRequest) error {
	return backend.ErrNotRetained
}
func (m *mockLatencyBackend) ReconcileCustomDomain(ctx context.Context, leaseUUID string, items []backend.LeaseItem) error {
	return nil
}
func (m *mockLatencyBackend) GetReleases(ctx context.Context, leaseUUID string) ([]backend.ReleaseInfo, error) {
	return nil, backend.ErrNotProvisioned
}

func (m *mockLatencyBackend) GetLoadStats(_ context.Context) (*backend.LoadStats, error) {
	return nil, nil
}

func (m *mockLatencyBackend) ListRetentions(_ context.Context) ([]backend.RetainedLease, error) {
	return nil, nil
}
func (m *mockLatencyBackend) ListRetentionsWithIdentity(
	ctx context.Context,
) ([]backend.RetainedLease, backendidentity.ID, error) {
	rows, err := m.ListRetentions(ctx)
	return rows, testBackendStorageID(m.name), err
}

// TestManager_HighConcurrencySustained requires the manager to work off 5,000
// events per second for thirty seconds within a minute of the last one.
func TestManager_HighConcurrencySustained(t *testing.T) {
	requireThroughputRun(t)
	suppressLogs(t)

	var provisionCount atomic.Int64
	mockBackend := &mockBenchBackend{name: "test", count: &provisionCount}

	router, _ := backend.NewRouter(backend.RouterConfig{
		Backends: []backend.BackendEntry{{Backend: mockBackend, IsDefault: true}},
	})

	mockChain := &chaintest.MockClient{
		GetLeaseFunc: func(ctx context.Context, uuid string) (*billingtypes.Lease, error) {
			return stressPendingLease(uuid), nil
		},
	}

	mgr, err := newTestManager(t, ManagerConfig{
		BillingPolicy:  placementstore.NoBillingOnlySKUs(),
		ProviderUUID:   "provider-uuid",
		PlacementStore: throughputPlacementStore(t),
	}, router, mockChain)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		mgr.Start(ctx)
	}()

	select {
	case <-mgr.Running():
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for manager to start")
	}

	// Sustained high concurrency: 5000 events/sec for 30 seconds
	const (
		targetRPS  = 5000
		duration   = 30 * time.Second
		numWorkers = 50
	)

	eventsPerWorkerPerSec := targetRPS / numWorkers
	intervalPerEvent := time.Second / time.Duration(eventsPerWorkerPerSec)

	var wg sync.WaitGroup
	var totalSent atomic.Int64
	start := time.Now()

	// Collect memory stats before
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	for w := range numWorkers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			ticker := time.NewTicker(intervalPerEvent)
			defer ticker.Stop()

			eventID := 0
			for {
				select {
				case <-ticker.C:
					if time.Since(start) >= duration {
						return
					}
					event := chain.LeaseEvent{
						Type:         chain.LeaseCreated,
						LeaseUUID:    fmt.Sprintf("highconc-%d-%d", workerID, eventID),
						ProviderUUID: "provider-uuid",
						Tenant:       "manifest1test",
					}
					mgr.PublishLeaseEvent(event)
					totalSent.Add(1)
					eventID++
				}
			}
		}(w)
	}

	// Monitor progress
	defer reportLoadProgress(t, 5*time.Second, &totalSent, &provisionCount)()

	wg.Wait()
	sendDone := time.Since(start)
	sent := totalSent.Load()

	// Wait for processing to catch up
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) && provisionCount.Load() < sent {
		time.Sleep(100 * time.Millisecond)
	}

	elapsed := time.Since(start)
	processed := provisionCount.Load()

	// Collect memory stats after
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)

	cancel()
	mgr.Close()

	actualRPS := float64(sent) / sendDone.Seconds()
	processedRPS := float64(processed) / elapsed.Seconds()

	t.Logf("")
	t.Logf("=== HIGH CONCURRENCY SUSTAINED RESULTS ===")
	t.Logf("Target: %d events/sec for %v", targetRPS, duration)
	t.Logf("Actual send rate: %.0f events/sec", actualRPS)
	t.Logf("Total sent: %d", sent)
	t.Logf("Total processed: %d (%.1f%%)", processed, float64(processed)/float64(sent)*100)
	t.Logf("Processing rate: %.0f events/sec", processedRPS)
	t.Logf("")
	t.Logf("Memory:")
	t.Logf("  Alloc before: %d MB", memBefore.Alloc/1024/1024)
	t.Logf("  Alloc after: %d MB", memAfter.Alloc/1024/1024)
	t.Logf("  Total alloc: %d MB", memAfter.TotalAlloc/1024/1024)
	t.Logf("  Num GC: %d", memAfter.NumGC-memBefore.NumGC)

	assert.GreaterOrEqual(t, processed, int64(float64(sent)*0.95), "Expected at least 95%% processed, got %.1f%%", float64(processed)/float64(sent)*100)
}

// benchInFlight is how many leases BenchmarkManager_EndToEnd keeps between
// their event and the backend's provision call. It bounds the backlog, so the
// benchmark measures the rate the manager sustains and not how long it takes
// to work off a burst.
const benchInFlight = 256

// leaseLedger records which of the published leases the backend was asked to
// provision. A count of provision calls cannot do that: a manager that sent
// every provision under another lease's UUID would reach the same count.
//
// It also bounds how many leases are in flight. expect takes a slot, and only
// the first provision of an expected lease frees one. A second provision of a
// lease, or one of a lease nobody published, frees nothing and is counted as
// an extra, so it cannot stand in for a lease that never arrived.
//
// A run ends with finishLoadRun, which waits with await, stops the manager and
// only then asks verify. The last expected provision says nothing of the
// handlers still running: one of them may call the backend again until the
// manager has joined them.
type leaseLedger struct {
	slots chan struct{}

	mu         sync.Mutex
	expected   map[string]struct{}
	extras     int
	firstExtra string
}

// newLeaseLedger returns a ledger that lets inFlight leases be under way.
func newLeaseLedger(inFlight int) *leaseLedger {
	return &leaseLedger{
		slots:    make(chan struct{}, inFlight),
		expected: make(map[string]struct{}),
	}
}

// expect takes a slot for the lease, waiting for one while the bound is
// reached. It reports false when none is freed before the timeout.
func (l *leaseLedger) expect(leaseUUID string, timeout time.Duration) bool {
	select {
	case l.slots <- struct{}{}:
	default:
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case l.slots <- struct{}{}:
		case <-timer.C:
			return false
		}
	}
	l.mu.Lock()
	l.expected[leaseUUID] = struct{}{}
	l.mu.Unlock()
	return true
}

// provisioned records a provision call of the backend.
func (l *leaseLedger) provisioned(leaseUUID string) {
	l.mu.Lock()
	_, expected := l.expected[leaseUUID]
	delete(l.expected, leaseUUID)
	if !expected {
		if l.extras == 0 {
			l.firstExtra = leaseUUID
		}
		l.extras++
	}
	l.mu.Unlock()
	if expected {
		<-l.slots
	}
}

// await waits for the leases in flight, for as long as the backend keeps
// provisioning them. It returns an error when stall passes without one: the
// wait is then over, and a lease that arrives later does not undo that. It
// takes every slot, so nothing can be expected after it.
func (l *leaseLedger) await(stall time.Duration) error {
	timer := time.NewTimer(stall)
	defer timer.Stop()
	for range cap(l.slots) {
		select {
		case l.slots <- struct{}{}:
			timer.Reset(stall)
		case <-timer.C:
			return fmt.Errorf("gave up waiting: the backend provisioned no lease for %v, with %d still expected",
				stall, l.missing())
		}
	}
	return nil
}

// verify returns an error unless every expected lease was provisioned, once,
// and nothing else was. Call it after the manager is closed: until then a
// handler can still add a provision.
func (l *leaseLedger) verify() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	var problems []string
	if missing := len(l.expected); missing > 0 {
		problems = append(problems, fmt.Sprintf("%d published leases were not provisioned", missing))
	}
	if l.extras > 0 {
		problems = append(problems, fmt.Sprintf(
			"the backend received %d provisions of a lease that was not published or was already provisioned, the first for %q",
			l.extras, l.firstExtra))
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

// missing returns how many expected leases were not provisioned.
func (l *leaseLedger) missing() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.expected)
}

// managerStopper returns the function that stops a started manager, once, and
// reports whether its handlers were joined.
//
// It closes the manager before it cancels the context Start runs under. With
// the context canceled first the router's subscriptions end and the router
// closes itself: that close waits for the running handlers and receives the
// timeout if they outlast it, and the manager's Close then finds the router
// closed and returns no error. A handler could still be running, and calling
// the backend, behind a clean Close.
func managerStopper(mgr *Manager, cancel context.CancelFunc) func() error {
	return sync.OnceValue(func() error {
		defer cancel()
		return mgr.Close()
	})
}

// finishLoadRun ends a run of a completion test or of the benchmark and
// returns its verdict. The run passed only if all three hold:
//
//   - every expected lease arrived while the backend kept provisioning;
//   - the manager stopped with its handlers joined;
//   - after that, the ledger holds each expected lease once and nothing else.
//
// waited is called when the wait ends, before the manager stops: the caller
// takes its time and its count there, so that neither includes the shutdown.
// A lease that arrives during the shutdown leaves the run failed.
func finishLoadRun(ledger *leaseLedger, stall time.Duration, waited func(), stop func() error) error {
	awaitErr := ledger.await(stall)
	waited()

	var stopErr error
	if err := stop(); err != nil {
		stopErr = fmt.Errorf("stop the manager: %w", err)
	}
	return errors.Join(awaitErr, stopErr, ledger.verify())
}

// publishExpectedLease enters the lease in the ledger and publishes its
// created event. It may be called from several goroutines.
func publishExpectedLease(t testing.TB, mgr *Manager, ledger *leaseLedger, leaseUUID string) {
	t.Helper()
	if !ledger.expect(leaseUUID, loadStallTimeout) {
		t.Errorf("no lease provisioned in %v with %d in flight", loadStallTimeout, cap(ledger.slots))
		return
	}
	err := mgr.PublishLeaseEvent(chain.LeaseEvent{
		Type:         chain.LeaseCreated,
		LeaseUUID:    leaseUUID,
		ProviderUUID: "provider-uuid",
		Tenant:       "manifest1test",
	})
	if err != nil {
		t.Errorf("publish %s: %v", leaseUUID, err)
	}
}

// completionBackend is a backend that enters its provision calls in a ledger.
type completionBackend struct {
	mockBenchBackend

	ledger *leaseLedger
}

func newCompletionBackend(name string, inFlight int) *completionBackend {
	return &completionBackend{
		mockBenchBackend: mockBenchBackend{name: name},
		ledger:           newLeaseLedger(inFlight),
	}
}

func (c *completionBackend) Provision(_ context.Context, req backend.ProvisionRequest) error {
	c.ledger.provisioned(req.LeaseUUID)
	return nil
}

// BenchmarkManager_EndToEnd measures a lease from its event to the backend's
// provision call, with benchInFlight leases under way.
//
// It counts with b.N and not with b.Loop, and waits for the leases in flight
// inside the timer. Go sizes each run from how long the previous, smaller one
// took. Up to benchInFlight publishes take a free slot without waiting for the
// backend, so a run that stopped the clock at the last publish would promise a
// rate no provision had confirmed: b.Loop, which sizes from the loop alone,
// went from 100 iterations to 10,000 that way and then took minutes on a disk.
// Here every run, the first of one lease included, ends when the backend has
// provisioned all of its leases.
func BenchmarkManager_EndToEnd(b *testing.B) {
	suppressLogs(b)

	const stallTimeout = 30 * time.Second

	completions := newCompletionBackend("test", benchInFlight)

	router, _ := backend.NewRouter(backend.RouterConfig{
		Backends: []backend.BackendEntry{{Backend: completions, IsDefault: true}},
	})

	mockChain := &chaintest.MockClient{
		GetLeaseFunc: func(ctx context.Context, uuid string) (*billingtypes.Lease, error) {
			return stressPendingLease(uuid), nil
		},
	}

	mgr, err := newTestManager(b, ManagerConfig{
		BillingPolicy: placementstore.NoBillingOnlySKUs(),
		ProviderUUID:  "provider-uuid",
	}, router, mockChain)
	if err != nil {
		b.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	stop := managerStopper(mgr, cancel)
	// A failed benchmark must release the manager's workers too.
	b.Cleanup(func() { _ = stop() })

	go func() {
		mgr.Start(ctx)
	}()

	select {
	case <-mgr.Running():
	case <-time.After(5 * time.Second):
		b.Fatal("timeout waiting for manager to start")
	}

	b.ResetTimer()
	for i := range b.N {
		leaseUUID := fmt.Sprintf("bench-lease-%d", i)
		if !completions.ledger.expect(leaseUUID, stallTimeout) {
			b.Fatalf("no lease provisioned in %v with %d in flight", stallTimeout, benchInFlight)
		}
		err := mgr.PublishLeaseEvent(chain.LeaseEvent{
			Type:         chain.LeaseCreated,
			LeaseUUID:    leaseUUID,
			ProviderUUID: "provider-uuid",
			Tenant:       "manifest1test",
		})
		if err != nil {
			b.Fatalf("publish %s: %v", leaseUUID, err)
		}
	}

	// The timer stops when the wait ends. The rate is reported only for a run
	// that passed.
	if err := finishLoadRun(completions.ledger, stallTimeout, b.StopTimer, stop); err != nil {
		b.Fatalf("of %d published leases: %v", b.N, err)
	}

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "leases/sec")
}

// The ledger is what the completion tests and the benchmark trust, so its own
// verdicts are pinned here.
func TestLeaseLedger(t *testing.T) {
	const stall = 20 * time.Millisecond

	t.Run("every lease provisioned once", func(t *testing.T) {
		ledger := newLeaseLedger(2)
		require.True(t, ledger.expect("a", stall))
		require.True(t, ledger.expect("b", stall))
		ledger.provisioned("b")
		ledger.provisioned("a")

		assert.NoError(t, ledger.await(stall))
		assert.NoError(t, ledger.verify())
	})

	t.Run("a lease that never arrives", func(t *testing.T) {
		ledger := newLeaseLedger(2)
		require.True(t, ledger.expect("a", stall))
		require.True(t, ledger.expect("b", stall))
		ledger.provisioned("a")

		assert.ErrorContains(t, ledger.await(stall), "with 1 still expected")
		assert.Equal(t, 1, ledger.missing())
		assert.ErrorContains(t, ledger.verify(), "1 published leases were not provisioned")
	})

	t.Run("a provision under another lease's UUID", func(t *testing.T) {
		ledger := newLeaseLedger(1)
		require.True(t, ledger.expect("a", stall))
		ledger.provisioned("wrong-lease")

		assert.Error(t, ledger.await(stall))
		err := ledger.verify()
		assert.ErrorContains(t, err, "1 published leases were not provisioned")
		assert.ErrorContains(t, err, `the first for "wrong-lease"`)
	})

	// The last expected provision ends await. A handler that is still running
	// can provision again before the manager has joined it, which is why the
	// verdict is asked for after the close.
	t.Run("a second provision after the wait ended", func(t *testing.T) {
		ledger := newLeaseLedger(1)
		require.True(t, ledger.expect("a", stall))
		ledger.provisioned("a")

		require.NoError(t, ledger.await(stall))
		ledger.provisioned("a")

		assert.ErrorContains(t, ledger.verify(), `1 provisions of a lease that was not published or was already provisioned, the first for "a"`)
	})

	t.Run("the bound on leases in flight", func(t *testing.T) {
		ledger := newLeaseLedger(1)
		require.True(t, ledger.expect("a", stall))
		assert.False(t, ledger.expect("b", stall), "no slot is free until a is provisioned")

		ledger.provisioned("a")
		assert.True(t, ledger.expect("b", stall))
	})
}

// finishLoadRun is the one place where a run of a completion test or of the
// benchmark is judged.
func TestFinishLoadRun(t *testing.T) {
	const stall = 20 * time.Millisecond
	noWait := func() {}
	cleanStop := func() error { return nil }

	t.Run("a complete run with a clean stop passes", func(t *testing.T) {
		ledger := newLeaseLedger(1)
		require.True(t, ledger.expect("a", stall))
		ledger.provisioned("a")

		assert.NoError(t, finishLoadRun(ledger, stall, noWait, cleanStop))
	})

	// The ledger is complete in the end, but not within the wait: the run
	// measured a stall, and the late lease must not turn it into a result.
	t.Run("a lease that arrives during the stop leaves the run failed", func(t *testing.T) {
		ledger := newLeaseLedger(1)
		require.True(t, ledger.expect("a", stall))

		missingWhenWaited := -1
		err := finishLoadRun(ledger, stall,
			func() { missingWhenWaited = ledger.missing() },
			func() error {
				ledger.provisioned("a")
				return nil
			})

		assert.ErrorContains(t, err, "gave up waiting")
		assert.Equal(t, 1, missingWhenWaited, "the count is taken when the wait ends")
		assert.NoError(t, ledger.verify(), "the ledger alone would have passed")
	})

	t.Run("a second provision during the stop fails the run", func(t *testing.T) {
		ledger := newLeaseLedger(1)
		require.True(t, ledger.expect("a", stall))
		ledger.provisioned("a")

		err := finishLoadRun(ledger, stall, noWait, func() error {
			ledger.provisioned("a")
			return nil
		})

		assert.ErrorContains(t, err, "already provisioned")
	})

	// A manager that could not join its handlers may still be calling the
	// backend, so a ledger that looks complete proves nothing.
	t.Run("a stop that fails leaves the run failed", func(t *testing.T) {
		ledger := newLeaseLedger(1)
		require.True(t, ledger.expect("a", stall))
		ledger.provisioned("a")

		err := finishLoadRun(ledger, stall, noWait, func() error {
			return errors.New("router close timeout")
		})

		assert.ErrorContains(t, err, "stop the manager: router close timeout")
	})
}
