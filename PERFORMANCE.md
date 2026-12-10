# Fred Performance Benchmarks

This document gives the measured rate at which `providerd` takes a new lease from its chain event to the backend's provision call, and says how to measure it again.

## What is measured

The stress tests and `BenchmarkManager_EndToEnd` in `internal/provisioner` drive the provision manager with `lease_created` events and count the provision calls a mock backend receives.

- **Mocked:** the chain (every lease read answers at once) and the backend (every provision call returns at once, or after a fixed delay in the latency test). No network, no Docker.
- **Real:** the Watermill router on its in-memory GoChannel transport, the handlers, the operation registry and the placement store.

The placement store decides the result. `providerd` records which backend owns a lease before it calls that backend, and updates the record around the call. Each write is a bbolt transaction, and each commit is synced to disk. The tests put the database in the test's temporary directory, so the numbers depend on what `TMPDIR` is:

- on a memory-backed filesystem (`tmpfs`) a sync costs nothing, and the result is the ceiling of everything else in the pipeline;
- on a disk, the result is the rate a deployment can reach.

Both are given below.

## Test Environment

- **Date**: 2026-12-10
- **Code**: v0.15.0-rc.1 plus the test fixture fix (#391) and the per-backend operation count (#393). Without #393 the rate falls as the number of leases in flight grows; see [History of these numbers](#history-of-these-numbers).
- **CPU**: AMD Ryzen 5 5600G, 12 threads
- **Platform**: Linux 7.3.8, Go 1.27.4
- **Disk**: NVMe, ext4, for the disk-backed runs
- **Event library**: Watermill with GoChannel (in-memory pub/sub)

The machine was shared with other work, at a load average of 2 to 5. Tests ran one at a time. Read the numbers as approximate.

## Results

### Summary

| Run | Database in memory | Database on NVMe |
|-----|--------------------|------------------|
| `BenchmarkManager_EndToEnd` (256 leases in flight) | 5,140 leases/sec | 235 leases/sec |
| 10,000-lease burst | 5,676 leases/sec (1.8 s) | 228 leases/sec (43.8 s) |
| 1,000-lease burst (`TestManager_HighThroughput`) | 6,378 leases/sec | 116 leases/sec |

**`providerd` admits about 230 new leases per second on this NVMe disk.** The disk syncs of the placement store set that rate: with them free, the same code does about 5,000. Every other result in this document was measured with the database in memory and is an upper bound.

### Burst Traffic Tests (database in memory)

Tests publish all events as fast as possible, then wait up to 60 seconds for the backend to receive them.

| Test | Events | Goroutines | Publishing rate | Throughput | Processed | Total time | Heap after |
|------|--------|------------|-----------------|------------|-----------|------------|------------|
| 10K | 10,000 | 50 | 179,262/sec | 5,676/sec | 100% | 1.8 s | 43 MB |
| 50K | 50,000 | 100 | 177,832/sec | 5,257/sec | 100% | 9.5 s | 418 MB |
| 100K | 100,000 | 200 | 137,835/sec | 4,856/sec | 100% | 20.6 s | 836 MB |
| 500K | 500,000 | 500 | 162,196/sec | not reached | 100 leases at the 60 s limit | fails | 5,641 MB |

*Throughput = events / total time, publishing included.*

- The rate changes little with the size of the burst, up to 100,000.
- Publishing a lease event only queues it, at 140,000 to 180,000 events/sec. The backlog is held in memory.
- The 500K test does not finish. At 5,000 leases/sec it needs about 100 seconds and the test waits 60; the backend had received 100 leases by then. The 1M test was not run. Both are opt-in (`STRESS_TEST_LARGE=1`) and their 60-second wait dates from the January figures.

### Sustained Load Tests (database in memory)

Tests keep a constant event rate.

#### 1,000 events/sec for 10 s

| Metric | Value |
|--------|-------|
| Total sent | 9,981 |
| Total processed | 9,981 (100%) |
| Largest backlog seen | 5 leases |

#### About 5,000 events/sec for 30 s

| Metric | Value |
|--------|-------|
| Actual send rate | 4,922 events/sec |
| Total sent | 147,664 |
| Total processed | 147,664 (100%) |
| Largest backlog seen | 47,588 leases |
| Heap after | 713 MB |

This rate is the ceiling of the pipeline, not a comfortable load. Every lease was processed, but only after sending stopped: the backlog grew for most of the 30 seconds. An earlier run of the same test kept the backlog under 6,400. At 1,000 events/sec there is no backlog.

### Backend Latency Tests (database in memory)

The mock backend waits before it answers each provision call.

| Backend latency | Events | Processing rate | Processed |
|-----------------|--------|-----------------|-----------|
| 1 ms | 1,000 | 3,267/sec | 100% |
| 5 ms | 1,000 | 4,888/sec | 100% |
| 10 ms | 1,000 | 4,912/sec | 100% |

The rate does not fall with the backend's latency: handlers run concurrently and do not wait for one another's backend call. The 1 ms case runs first and includes start-up.

## History of these numbers

Until December 2026 this document reported 56,000+ events/sec end to end, measured in January 2026 (#7). That figure was right for the code of the time and stopped describing `providerd` in two steps. The table gives the 100,000-lease burst test at each version, rerun on the machine above with the database in memory.

| Version | 100K burst | What changed |
|---------|-----------|--------------|
| v0.2.0 (April) | 44,771/sec | The pipeline of the January figures: no durable state on the provision path. |
| v0.5.0 (June) | 11,333/sec | Least-loaded routing (#117) counted the provisions in flight per backend by scanning all of them, for every provision. A burst of n cost n². |
| v0.13.0 (August) | 7,671/sec | The same code path, slowly heavier. |
| #240 (September) to v0.15.0-rc.1 | 0 processed | Ownership is persisted before the backend call (#240). The same change made the manager reject a lease without items, and the test fixture had none: every stress test processed nothing. CI runs with `-short` and skips them, so nothing failed. |
| v0.15.0-rc.1 with a valid fixture (#391) | 1,583/sec | The first real measurement since August. The scan was still there: at about 4,800 events/sec the manager stopped making progress. |
| With the per-backend count kept (#393) | 4,856/sec | The scan is gone. What remains is the placement store. |

The drop from 45,000 to 5,000 is the price of recording a lease's owner durably before acting on it, and it was chosen. The scan was not: it was a defect, and the January test would have shown it had it still measured anything.

The January commit no longer builds as committed (its `go.mod` points at a local path), so v0.2.0 stands in for it.

## Production Considerations

In production, the limiting factors are:

1. **Chain block times** (~5s, chain-dependent) - limits event arrival rate
2. **Chain acknowledgment throughput** - up to 50 acks per signer lane per block, about 10 leases/sec per lane
3. **Backend provisioning time** (seconds to minutes) - real work takes time
4. **Placement store syncs** - about 230 new leases/sec on the NVMe disk above

The placement store's rate is some twenty times what one signer lane can acknowledge, so **event ingestion is not Fred's bottleneck at realistic chain rates**. It is not the three orders of magnitude of headroom the January figure suggested, and a slower disk under `placement_store_db_path` is expected to lower it; only the NVMe disk above was measured. The other practical limit is the per-reconcile-tick `O(leases)` cost of listing provisions/retentions (now keyset-paginated); see capacity planning below.

For capacity sizing in real deployments (chain ack throughput, per-backend image-pull dominance, memory budgeting), see [OPERATIONS.md § Capacity planning](OPERATIONS.md#capacity-planning) and [DEPLOYMENT.md § Host requirements](DEPLOYMENT.md#host-requirements).

## Running Benchmarks

### Quick Benchmarks

```bash
# Run all benchmarks
go test -bench=. ./internal/provisioner/ -benchtime=1s

# Run specific benchmark
go test -bench=BenchmarkManager_EndToEnd ./internal/provisioner/
```

### Stress Tests

```bash
# Run all stress tests (skipped in short mode)
go test -v -run "StressTest|SustainedLoad|HighConcurrency|Latency" ./internal/provisioner/ -timeout 10m

# Run specific stress test
go test -v -run TestManager_StressTest_100K ./internal/provisioner/ -timeout 5m

# Run 500K / 1M event tests (gated by STRESS_TEST_LARGE=1; otherwise t.Skip).
# They wait 60 seconds for the backlog and currently fail: see Burst Traffic Tests.
STRESS_TEST_LARGE=1 go test -v -run TestManager_StressTest_500K ./internal/provisioner/ -timeout 10m
STRESS_TEST_LARGE=1 go test -v -run TestManager_StressTest_1M   ./internal/provisioner/ -timeout 15m

# Put the placement database on a disk instead of the default temporary
# directory, which is often memory-backed
TMPDIR=/path/on/a/disk go test -v -run TestManager_StressTest_10K ./internal/provisioner/ -timeout 5m
```

### Watermill Benchmarks

```bash
# Benchmark Watermill pub/sub directly
go test -bench=BenchmarkWatermill ./internal/provisioner/
```

### PayloadStore Benchmarks

```bash
# Benchmark payload storage (bbolt)
go test -bench=BenchmarkStore ./internal/provisioner/payload/ -run=^$
```

## Benchmark Files

| File | Description |
|------|-------------|
| `internal/provisioner/manager_bench_test.go` | Watermill pub/sub benchmarks |
| `internal/provisioner/manager_stress_test.go` | Stress tests (10K-1M events) and `BenchmarkManager_EndToEnd` |
| `internal/provisioner/payload/store_bench_test.go` | PayloadStore benchmarks |
| `internal/api/token_tracker_bench_test.go` | Token tracker benchmarks |
| `internal/backend/router_bench_test.go` | Backend router benchmarks |

## Tuning Recommendations

Based on benchmark results:

1. **Watermill GoChannel buffer**: Production uses unbuffered (default), benchmarks use 1000-10000
2. **Handler concurrency**: Watermill handles this automatically with goroutines
3. **Batch acknowledgments**: Ack batcher (50 items / 500ms per lane) reduces chain transactions. With authz sub-signers, N lanes flush in parallel — total throughput is up to N × 50 acks per block
4. **PayloadStore batch size**: 100-200 provides good write throughput. `providerd` runs the store at its default of 50 operations per batch; no config key sets it
5. **Memory**: A backlog of unprocessed lease events is held in memory: the 500,000-lease backlog above held 5.6 GB. Load at 1,000 events/sec kept no backlog

## Methodology Notes

- The stress tests are skipped under `-short`, which is what CI runs. **CI does not run them.** `make test` does. Run them, and compare with the figures above, when a change touches the provision path, the operation registry or the placement store
- A stress test that reports 0 processed is measuring a rejected fixture, not a slow manager
- The placement database lives in the test's temporary directory: set `TMPDIR` to a disk to include its syncs
- Stress tests use atomic counters for thread-safe progress tracking
- Memory stats collected via `runtime.ReadMemStats()`
- Progress logging every 2-5 seconds for long-running tests
- 95% success rate threshold for pass/fail determination
- Tests include proper cleanup with `context.WithCancel()` and `mgr.Close()`
