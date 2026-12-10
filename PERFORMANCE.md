# Fred Performance Benchmarks

This document gives the measured rate at which `providerd` takes a new lease from its chain event to the backend's provision call, and says how to measure it again.

## What is measured

The load tests and `BenchmarkManager_EndToEnd` in `internal/provisioner` drive the provision manager with `lease_created` events and count the provision calls a mock backend receives.

- **Mocked:** the chain (every lease read answers at once) and the backend (every provision call returns at once, or after a fixed delay in the latency test). No network, no Docker.
- **Real:** the Watermill router on its in-memory GoChannel transport, the handlers, the operation registry and the placement store.

The placement store decides the result. `providerd` records which backend owns a lease before it calls that backend, and updates the record around the call. Each write is a bbolt transaction, and each commit is synced to disk. The tests put the database in the test's temporary directory, so the numbers depend on where that is (see [Where the database goes](#where-the-database-goes)):

- on a memory-backed filesystem (`tmpfs`) a sync costs nothing, and the result is the ceiling of everything else in the pipeline;
- on a disk, the result is the rate a deployment can reach.

Both are given below.

## Test Environment

- **Date**: 2026-12-10
- **Code**: v0.15.0-rc.1 plus the load test rework (#391) and the per-backend operation count (#393). Without #393 the rate falls as the number of leases in flight grows; see [History of these numbers](#history-of-these-numbers).
- **CPU**: AMD Ryzen 5 5600G, 12 threads
- **Platform**: Linux 7.3.8, Go 1.27.4
- **Storage**: `tmpfs` for the memory-backed runs; two NVMe drives of the same model for the disk runs, one with ext4 and one with Btrfs. The Btrfs drive is also the system disk.
- **Event library**: Watermill with GoChannel (in-memory pub/sub)

The machine was shared with other work, at a load average of 2 to 4. Tests ran one at a time, and each figure is a single run. Read the numbers as approximate.

## Results

### Summary

| Run | `tmpfs` | NVMe, ext4 | NVMe, Btrfs |
|-----|---------|------------|-------------|
| `BenchmarkManager_EndToEnd` (256 leases in flight) | 5,245 leases/sec | 256 leases/sec | 54 leases/sec |
| 1,000-lease burst (`TestManager_HighThroughput`) | 5,992 leases/sec | 238 leases/sec | 82 leases/sec |

**`providerd` admits about 250 new leases per second with its placement database on ext4, and 50 to 80 on Btrfs.** The disk syncs of the placement store set that rate: with them free, the same code does about 5,000. Every other result in this document was measured on `tmpfs` and is an upper bound.

The two disk columns are one run each on two drives. They show that the storage decides the rate; they are not a comparison of filesystems.

### Burst Traffic Tests (`tmpfs`)

Tests publish all events as fast as possible, then wait up to 60 seconds for the backend to receive them.

| Test | Events | Goroutines | Publishing rate | Throughput | Processed | Total time |
|------|--------|------------|-----------------|------------|-----------|------------|
| 10K | 10,000 | 50 | 173,793/sec | 5,338/sec | 100% | 1.9 s |
| 50K | 50,000 | 100 | 167,788/sec | 4,976/sec | 100% | 10.0 s |
| 100K | 100,000 | 200 | 158,172/sec | 4,784/sec | 100% | 20.9 s |
| 500K | 500,000 | 500 | 162,196/sec | not reached | 100 leases at the 60 s limit | fails |

*Throughput = events / total time, publishing included.*

- The rate changes little with the size of the burst, up to 100,000.
- Publishing a lease event only queues it, at about 160,000 events/sec. The backlog is held in memory.
- The 500K test does not finish. At 5,000 leases/sec it needs about 100 seconds and the test waits 60; the backend had received 100 leases by then, and the heap held 5.6 GB. The 1M test was not run. Both are opt-in (`STRESS_TEST_LARGE=1`) and their 60-second wait dates from the January figures.

### Sustained Load Tests (`tmpfs`)

Tests keep a constant event rate.

#### 1,000 events/sec for 10 s

| Metric | Value |
|--------|-------|
| Total sent | 9,974 |
| Total processed | 9,974 (100%) |
| Largest backlog seen | 6 leases |

This holds on `tmpfs` only. 1,000 events/sec is four times the rate measured on ext4 and more than ten times the rate on Btrfs: on a disk the backlog grows for as long as the load lasts.

#### About 5,000 events/sec for 30 s

| Metric | Value |
|--------|-------|
| Actual send rate | 4,942 events/sec |
| Total sent | 148,253 |
| Total processed | 148,253 (100%) |
| Largest backlog seen | 9,235 leases, when sending stopped |

This rate is the ceiling of the pipeline, not a load it holds. Every lease was processed, but the backlog grew for the whole 30 seconds. In another run the same day it reached 47,588.

### Backend Latency Tests (`tmpfs`)

The mock backend waits before it answers each provision call.

| Backend latency | Events | Processing rate | Processed |
|-----------------|--------|-----------------|-----------|
| 1 ms | 1,000 | 5,665/sec | 100% |
| 5 ms | 1,000 | 6,106/sec | 100% |
| 10 ms | 1,000 | 7,822/sec | 100% |

The rate does not fall with the backend's latency: handlers run concurrently and do not wait for one another's backend call.

## History of these numbers

Until December 2026 this document reported 56,000+ events/sec end to end, measured in January 2026 (#7). That figure was right for the code of the time and stopped describing `providerd` in two steps. The table gives the 100,000-lease burst test at each version, rerun on the machine above with the database in memory.

| Version | 100K burst | What changed |
|---------|-----------|--------------|
| v0.2.0 (April) | 44,771/sec | The pipeline of the January figures: no durable state on the provision path. |
| v0.5.0 (June) | 11,333/sec | Least-loaded routing (#117) counted the provisions in flight per backend by scanning all of them, for every provision. A burst of n cost n². |
| v0.13.0 (August) | 7,671/sec | The same code path, slowly heavier. |
| #240 (September) to v0.15.0-rc.1 | 0 processed | Ownership is persisted before the backend call (#240). The same change made the manager reject a lease without items, and the test fixture had none: every stress test processed nothing. CI runs with `-short` and skips them, so nothing failed. |
| v0.15.0-rc.1 with a valid fixture (#391) | 1,583/sec | The first real measurement since August. The scan was still there: at about 4,800 events/sec the manager stopped making progress. |
| With the per-backend count kept (#393) | 4,784/sec | The scan is gone. What remains is the placement store. |

The drop from 45,000 to 5,000 is the price of recording a lease's owner durably before acting on it, and it was chosen. The scan was not: it was a defect, and the January test would have shown it had it still measured anything.

The January commit no longer builds as committed (its `go.mod` points at a local path), so v0.2.0 stands in for it.

## Production Considerations

In production, the limiting factors are:

1. **Chain block times** (~5s, chain-dependent) - limits event arrival rate
2. **Chain acknowledgment throughput** - up to 50 acks per signer lane per block, about 10 leases/sec per lane
3. **Backend provisioning time** (seconds to minutes) - real work takes time
4. **Placement store syncs** - 50 to 250 new leases/sec on the two NVMe disks above

One signer lane acknowledges about 10 leases/sec, so the placement store is five to twenty-five times faster than one lane on these disks, and **event ingestion is not Fred's bottleneck while few lanes are in use**. It is not the three orders of magnitude of headroom the January figure suggested. With several signer lanes on a slow disk the two rates meet: measure the disk under `placement_store_db_path` with the benchmark before relying on it. The other practical limit is the per-reconcile-tick `O(leases)` cost of listing provisions/retentions (now keyset-paginated); see capacity planning below.

For capacity sizing in real deployments (chain ack throughput, per-backend image-pull dominance, memory budgeting), see [OPERATIONS.md § Capacity planning](OPERATIONS.md#capacity-planning) and [DEPLOYMENT.md § Host requirements](DEPLOYMENT.md#host-requirements).

## Running Benchmarks

### Quick Benchmarks

`-run '^$'` keeps Go from running the package's tests before the benchmark. Go does not cache a benchmark's result.

```bash
# Run all benchmarks
go test -run '^$' -bench=. ./internal/provisioner/ -benchtime=1s

# Run specific benchmark
go test -run '^$' -bench '^BenchmarkManager_EndToEnd$' ./internal/provisioner/

# Measure a disk: put the placement database on it, with GOTMPDIR unset
# (see "Where the database goes"). The benchmark sizes itself to the storage.
TMPDIR=/path/on/the/disk go test -run '^$' -bench '^BenchmarkManager_EndToEnd$' ./internal/provisioner/
```

### Load Tests

`-count=1` makes Go run the test. Without it, a second run of the same command prints the timing of the first, marked `(cached)`.

```bash
# Completion tests: 1,000 leases each, and the backend must provision every
# one, by lease UUID. No deadline but a stall timeout, so they pass on any
# filesystem. make test runs them; -short skips them.
go test -count=1 -v -run "HighThroughput|BurstTraffic|WithBackendLatency" ./internal/provisioner/

# Throughput tests: they require an absolute rate and are skipped unless
# STRESS_TEST_THROUGHPUT is 1. Their deadlines assume memory-backed storage.
TMPDIR=/dev/shm STRESS_TEST_THROUGHPUT=1 go test -count=1 -v -run "StressTest|SustainedLoad|HighConcurrency" ./internal/provisioner/ -timeout 10m

# Run specific throughput test
TMPDIR=/dev/shm STRESS_TEST_THROUGHPUT=1 go test -count=1 -v -run '^TestManager_StressTest_100K$' ./internal/provisioner/ -timeout 5m

# Run 500K / 1M event tests (skipped unless STRESS_TEST_LARGE is 1).
# They wait 60 seconds for the backlog and currently fail: see Burst Traffic Tests.
TMPDIR=/dev/shm STRESS_TEST_LARGE=1 go test -count=1 -v -run '^TestManager_StressTest_500K$' ./internal/provisioner/ -timeout 10m
TMPDIR=/dev/shm STRESS_TEST_LARGE=1 go test -count=1 -v -run '^TestManager_StressTest_1M$'   ./internal/provisioner/ -timeout 15m
```

### Where the database goes

The placement database is in the test's temporary directory. Go's `testing` package creates that under `GOTMPDIR` when it is set, and under `TMPDIR` only otherwise.

- **Leave `GOTMPDIR` unset**, or set it to the storage you mean to measure. With `GOTMPDIR=/tmp TMPDIR=/dev/shm` the database is under `/tmp`, whatever `/tmp` is.
- Each throughput test logs the path of the database it opened. Check that line before reading a result.
- Go builds and runs the test binary in the same place, so the directory must permit execution. Where `/dev/shm` is mounted `noexec`, use another `tmpfs`, or build the binary elsewhere with `go test -c` and run it from the package directory with `TMPDIR` set.

### Watermill Benchmarks

```bash
# Benchmark Watermill pub/sub directly
go test -run '^$' -bench=BenchmarkWatermill ./internal/provisioner/
```

### PayloadStore Benchmarks

```bash
# Benchmark payload storage (bbolt)
go test -bench=BenchmarkStore ./internal/provisioner/payload/ -run=^$
```

## Benchmark Files

| File | Description |
|------|-------------|
| `internal/provisioner/manager_bench_test.go` | Watermill pub/sub benchmarks and two of the completion tests |
| `internal/provisioner/manager_stress_test.go` | Throughput tests (10K-1M events, sustained load), the latency completion test and `BenchmarkManager_EndToEnd` |
| `internal/provisioner/payload/store_bench_test.go` | PayloadStore benchmarks |
| `internal/api/token_tracker_bench_test.go` | Token tracker benchmarks |
| `internal/backend/router_bench_test.go` | Backend router benchmarks |

## Tuning Recommendations

Based on benchmark results:

1. **Watermill GoChannel buffer**: Production uses unbuffered (default), benchmarks use 1000-10000
2. **Handler concurrency**: Watermill handles this automatically with goroutines
3. **Batch acknowledgments**: Ack batcher (50 items / 500ms per lane) reduces chain transactions. With authz sub-signers, N lanes flush in parallel — total throughput is up to N × 50 acks per block
4. **PayloadStore batch size**: 100-200 provides good write throughput. `providerd` runs the store at its default of 50 operations per batch; no config key sets it
5. **Memory**: A backlog of unprocessed lease events is held in memory: the 500,000-lease backlog above held 5.6 GB. A load below the rate of the storage keeps almost none

## Methodology Notes

- **Nothing runs the throughput tests for you.** CI runs with `-short` and skips every load test; `make test` runs the completion tests only. Run the throughput tests and the benchmark, and compare with the figures above, when a change touches the provision path, the operation registry or the placement store
- A load test that reports 0 processed is measuring a rejected fixture, not a slow manager
- The placement database lives in the test's temporary directory: under `GOTMPDIR` when set, under `TMPDIR` otherwise. The throughput tests' deadlines assume a `tmpfs` there and they log the directory; the benchmark and the completion tests run on any storage
- `BenchmarkManager_EndToEnd` keeps 256 leases in flight and counts a lease when the backend has provisioned it, by lease ID
- The throughput tests count provision calls with an atomic counter and pass at 95% within their deadline; the completion tests require a provision of every published lease UUID, and no other
- Memory stats collected via `runtime.ReadMemStats()`
- Tests include proper cleanup with `context.WithCancel()` and `mgr.Close()`
