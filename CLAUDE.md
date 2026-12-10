# CLAUDE.md

## What this is

Fred is the Manifest Network **provider daemon**: it watches the chain for lease events and drives provisioning through pluggable backends. `providerd` and a backend are **separate processes** over HTTP, HMAC-SHA256-authenticated in both directions (`X-Fred-Signature`; canonical string = timestamp + method + request URI + sha256(body)). Fred → backend is a request; backend → Fred a callback. Changing one side's wire shape means changing the other **and** `BACKEND_GUIDE.md`.

`make all` builds five binaries; `providerd`, `docker-backend`, the offline `placement-preflight` initializer, and the offline `placement-repair` tool are released. `placement-preflight` creates the placement database of a provider that has never run (`-initialize-fresh`); it has no default mode and does not convert a v0.13 database, which is the 0.14 line's job. `mock-backend` is for dev/E2E. `cmd/loadtest` and `cmd/lease-token` have no make target — `go run ./cmd/<name>`.

## Commands

```bash
make test                    # NOTE: no -short, so the 1,000-lease load tests run; the throughput
                             # tests also need STRESS_TEST_THROUGHPUT=1 and a memory-backed TMPDIR
go test -short ./...         # what CI runs
go test -race -short ./...   # before pushing concurrency changes; CI runs bounded short race shards,
                             # and -race without -short OOM-kills the runner on the stress suite
make fmt                     # go fmt only — does NOT cover import grouping
make lint                    # go vet + golangci-lint
```

`make lint` **fails** unless golangci-lint is on `PATH` at the version in `.golangci-lint-version` (the single source of truth; the CI and release workflows read the same file). Match it exactly: a v1 binary does *not* reject the v2 `.golangci.yml` — it ignores the v2-only keys and quietly runs a different linter set. Import grouping (`github.com/manifest-network/fred` in its own block) comes from `goimports` *inside* golangci-lint, so `make fmt` alone never satisfies CI lint.

```bash
sudo -E env "PATH=$PATH" make test-integration INTEGRATION_TIMEOUT=30m  # full Docker suite, slow
```

`sudo -E` alone does not restore `PATH` (`secure_path`) — hence the `env`. The suite needs root — without it most tests `t.Skip`, which CI's SKIP guard fails. It also needs Docker + xfsprogs + capsh (libcap2-bin), and its 15m default timeout is tight. It is what is left in-process after the black-box suite took over the lifecycle, stack, restart/update, volume, restore and image tests: kernel, Docker and image-store contracts of single components, and tests of mechanisms that 0.15 removes. It selects with `-run Integration`, so a `//go:build integration` test whose *name* lacks "Integration" never runs and never trips the SKIP guard — a filtered test emits neither `--- SKIP:` nor `--- PASS:`, so CI stays green. Name every new one in those packages `TestIntegration_…`.

```bash
make test-e2e   # black-box suite (test/e2e): run as yourself, it calls sudo only for the test binaries
```

`test/e2e` starts the real `docker-backend` as a non-root process (through `capsh`, with the unit's capabilities) on its own XFS loopback and asserts only through HTTP, Docker and the host. It has no `-run` filter, so its tests need no `TestIntegration_` prefix; they still `t.Skip` on a missing prerequisite, and CI's SKIP guard covers them. Run one e2e binary at a time per Docker daemon: its `TestMain` removes every `e2e-*` backend's containers and networks and unmounts everything under `$TMPDIR/fred-e2e`. The harness is one fixture (`Backend`) and one client (`Apply`, `Get`, `List`, `Close`, `Restore`); a new feature adds a test, not harness code. The client has no restart or update: those are tested in the providerd tier, as a tenant sends them. Each backend fixture has an image registry of its own (`Backend.Registry`): a test about an image's labels, platforms or tags pushes the image it describes there instead of pinning a public one. `test/e2e/chain` is the providerd tier: each test starts a single-node chain from the real `manifestd`, one or more backends and `providerd`, and acts as a tenant. It needs `MANIFESTD` set to the release pinned in `.manifestd-version`, and skips without it. Two docker-backends cannot share a Docker daemon, so its two-backend tests also need a second daemon (`sudo scripts/e2e-second-dockerd.sh start`) listed in `FRED_E2E_DOCKER_SOCKETS`.

For the full suite, export `FRED_TEST_IMAGE_STORE` (`overlay2` or `containerd`) to match the local daemon's image store; unset, `TestIntegration_Docker_ImageStoreMatchesRunnerDeclaration` prints a `--- SKIP:`, which fails CI's SKIP guard. CI sets it per leg. A containerd daemon also needs `FRED_TEST_IMAGE_DATA_PATH=/var/lib/containerd`; leave that unset for overlay2.

Local stack: `bash scripts/dev-init.sh` (needs a running chain) registers provider + SKUs, writes `docker-backend.yaml` + `config.docker.yaml`, and prints a one-time bootstrap that normal startup never does itself: seal the backend with `./build/docker-backend -config docker-backend.yaml -initialize-storage-identity new`, start it, then create the placement db with `placement-preflight -initialize-fresh`. Only then does `providerd` start. `make run-docker` picks up `docker-backend.yaml`; `make run` is hardwired to the placeholder `config.example.yaml`, which dev-init never updates — start the daemon with `./build/providerd --config config.docker.yaml` instead.

## Architecture invariants

- **Chain is source of truth for leases; the backend is source of truth for provisions.** Never trust cached provision state — query it.
- **Level-triggered reconciliation, not event replay.** Events are an optimization; the reconciler (`internal/provisioner/reconciler.go`) periodically compares chain × backend state and applies `README.md#state-matrix`. A dropped event is a latency bug, not a correctness bug — check any "we might miss X" concern against what reconcile already fixes.
- **Two state machines run side by side.** Chain lease state (`PENDING/ACTIVE/CLOSED/REJECTED/EXPIRED`, plus a zero `UNSPECIFIED`) and Fred's provision status (`provisioning/ready/failing/failed/restarting/updating/deprovisioning/retained/unknown`). Both appear in API responses; only provision status is exported as a metric. Don't conflate them.
- **Routing is by exact SKU UUID** (`internal/backend/router.go`); on multiple matches new provisions go to the least-loaded. An **empty SKU list matches nothing**; an unmatched SKU goes to the `default: true` backend, or to the first configured backend when none is marked. The **placement store** (bbolt, `internal/provisioner/placement`) maps `lease → backend` so reads and retained-lease restores reach the source machine even after close; it is mandatory in production, and capability-safe constructors reject nil or typed-nil authority. Deprovision resolves the backend *positively* (placement, then the active operation in `operation.Registry`), never by SKU — a guessed deprovision reports success while stranding the volume.
- **Lease actor model (docker-backend).** One goroutine per lease serializes state mutation; the SM lives in the substrate-agnostic `internal/backend/shared/leasesm`. The actor holds no backend pointer and reaches the live `ProvisionState` projection only through `LeaseProvisionStore`; the ENG-229 invariant block on that interface documents the one bounded worker pre-publication needed for deprovision preemption. `Backend.provisions` guarded by `provisionsMu` is the deliberate projection substrate, **not** durable settlement authority: new request mutations are typed actor commands backed by their exact journal claims, never direct map mutation.
- **The ResourcePool rebuild keys on ownership, not status.** `recoverState` preserves a reservation when a tracked lease owns the key; three PRs patched the old status allowlist (ENG-546/562/563) before ENG-567 replaced it. The `b.provisions` merge in that same function is a *different* decision and is deliberately status-keyed (ENG-414/ENG-603) — don't "fix" it to match.
- **Startup order is load-bearing** (API server → provision manager, blocking on `Running()` → launch non-blocking maintenance recovery → one-shot `WithdrawOnce` → startup reconcile → everything else). Durable maintenance claims are rehydrated during construction, but their first network retry runs in the background so one unavailable backend cannot hold fleet startup. Reconciliation triggers backend callbacks, so callback admission and the acknowledgment lanes must be live; chain and payload events still require the Watermill handlers.
- **Work that outlives its call captures the component's lifecycle context** (`b.stopCtx`), never the caller's startup ctx — that one is canceled the moment `Start` returns. Using it squeezed migration health-waits into what was left of a 30s startup budget (against a 90s timeout) and fired the detached `-prev` grace cleanup at ~0s, silently leaking every migration's `-prev` containers (ENG-592).

## Conventions

- **Every `internal/` package carries a package doc** — a `doc.go` in about half, otherwise a leading comment on the package's main file. Read it before the code; add one for a new package.
- **`recover()` is for goroutine and foreign-code boundaries** — actor handlers, long-lived loops, per-item workers (reconciler per-lease/per-orphan, restore), and the coordinator-owned invocation of a pluggable backend or best-effort observer. At a synchronous backend boundary, a panic is an observed ambiguous call result: preserve the write-ahead attempt and never let the caller inject a replacement outcome. Ordinary internal call paths return errors. The `sdkConfigOnce` block in `cmd/providerd/main.go` retains a narrow panic-class guard. Chain event delivery instead holds the subscriber read lock through nonblocking sends; unsubscribe and close hold its write lock, so channel closure cannot race a send. `cmd/providerd` runs its long-lived components under a local `components` supervisor: a panic, a non-cancellation error, or a return before shutdown is a recorded failure that starts shutdown and makes `run` return non-nil, so providerd exits 1; recover sites should log enough bounded context and bump the matching `*_panics_total` counter when one exists.
- **No test-only hooks in production code** — no nil-in-prod fields, flags, or injection points; use consumer-side interfaces, an in-package `export_test.go`, or split the function so a white-box test drives the pieces in order (ENG-765 did the last for `runStubProvisioner`). Enforced by `internal/testutil/no_test_only_code_test.go` (walks top-level decls **and** struct fields; build tags do not hide from it). It matches names and doc phrases only; its header lists the blind spots: a helper named and documented like production code, interface methods, hedged comments ("For testing; …"), and a field production writes but only tests read. A replaceable dependency written as a default plus an option is Go's idiom and stays even when only tests pass the option (`placement.WithClock`, `imagefetch.WithRegistryTransport`): say so in its doc comment and list it in the test's `exemptDecls` with the reason. Do not turn one into a required argument to empty that list. Chain mocks live in `internal/chain/chaintest/`, the mock backend in `internal/mockbackend/`, shared fixtures in `internal/testutil/fixtures.go`.
- **`exhaustruct` is directive-only**, and its `//exhaustruct:enforce` literals sit in `internal/backend/docker/` while the struct they build, `leasesm.ProvisionState`, lives in `internal/backend/shared/leasesm` — adding a field there breaks lint in a package you never touched.
- **Integration tests `t.Skip` on a missing prerequisite, never bare-`return`.** CI fails the job on any `--- SKIP:` line (and on zero `--- PASS:`); a silent return reopens ENG-330, where these tests rotted undetected for months.
- **A new backend failure class needs a typed transport verdict before it can change durable or tenant-visible state.** `IsSuccessful` (`internal/backend/client.go`) still decides whether it trips the circuit breaker, but package-owned `backend.Invoke*` functions are the causal choke points: only the exact identity-bound HTTP client can mint a closed refusal/no-dispatch outcome. Placement and application layers project those opaque results; never recover authority with `errors.Is` over an arbitrary backend error tree. The tenant-facing `backend.Reason` + curated message is **authored at the failure source** (`internal/backend/reason.go`), never derived from `err.Error()` — an unmapped path silently degrades to `Unknown` (ENG-508).
- **Manifest limits (ports, env vars, labels) are compile-time constants, not config knobs.** Cap the aggregate as well as the unit: list endpoints use keyset pagination, and `/logs` caps both per-container and per-call.
- **Retention and cleanup gates fail open toward keeping bytes** — refusing to retain and reaping an orphan both destroy data, so collapse uncertainty toward "keep" and count it in a metric. This does not require readiness/admission to open when the kept footprint or its quota authority cannot be accounted safely; admission gates still fail closed. Either way, test the error branch.
- **User-visible changes go in `CHANGELOG.md`** in the same PR, under the matching `###` subsection of `## [Unreleased]` (Keep a Changelog: Added/Changed/Deprecated/Removed/Fixed/Security). Commits are Conventional Commits with a trailing `(#PR)`; add a scope when the change has one.
- **Process docs under `docs/superpowers/` are no longer committed** (the older ones in git predate the change). They and the ad-hoc `docs/` review notes are untracked but *not* gitignored, so `git add -A` sweeps them into your PR. A PR is code + tests + `CHANGELOG.md`.

## Where to look

| Question | File |
|---|---|
| Design decisions, event flow, metrics, security model | `ARCHITECTURE.md` |
| API + backend endpoint specs, reconciliation matrix | `README.md` |
| Config reference (per-key comments) | `config.example.yaml`, `docker-backend.example.yaml` |
| Code style, how to add a metric / endpoint / backend op | `CONTRIBUTING.md` |
| Implementing a third-party backend | `BACKEND_GUIDE.md` |
| Auth, replay-protection matrix, hardening | `SECURITY.md` |
| Why a path-rewriting proxy breaks callback HMAC | `docs/security-callback-auth.md` |
| Runbook, alerts | `OPERATIONS.md` |
| Install, host/filesystem requirements, systemd, TLS, upgrades | `DEPLOYMENT.md` |
| Tenant manifest schema | `docs/manifest-guide.md`, `docs/manifest-schema.json` |
| Docker backend internals + full SM transition diagram | `internal/backend/docker/README.md` |
