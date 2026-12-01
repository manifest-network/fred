# Security

This document describes Fred's security architecture, authentication flows, and hardening measures.

## Authentication

Fred uses three distinct authentication mechanisms depending on the caller:

### Tenant Authentication (ADR-036)

Tenants authenticate to Fred's API using signed bearer tokens. Each token is a base64-encoded JSON object containing the tenant address, lease UUID, timestamp, public key, and an ADR-036 signature.

**Token format** (base64-encoded JSON):
```json
{
  "tenant": "manifest1...",
  "lease_uuid": "...",
  "timestamp": 1234567890,
  "pub_key": "<base64-encoded-pubkey>",
  "signature": "<base64-encoded-signature>"
}
```

**Signed message format:** `{tenant}:{lease_uuid}:{unix_timestamp}`

**Payload upload variant:** The `POST /data` endpoint uses a separate token that includes a `meta_hash` field binding the token to a specific payload. Signed message format: `manifest lease data {lease_uuid} {meta_hash_hex} {unix_timestamp}`

**Validation steps:**
1. Decode base64 token, parse JSON fields
2. Validate required fields (lease_uuid, tenant, pub_key, signature)
3. Check timestamp is within window (expires at signed timestamp + 30s, max 10s in future)
4. Verify ADR-036 secp256k1 signature over the signed message
5. Derive bech32 address from public key, confirm it matches the `tenant` field
6. Normalize signature to low-S canonical form (prevents malleability)
7. Query chain to verify the lease exists, belongs to this tenant, and is served by this provider, with the retained-read exception described below

**Implementation:** `internal/api/auth.go`, `internal/adr036/adr036.go`

#### Token scope and deployment boundaries

The regular token authenticates requests for the named lease. Its signed
message does not include the chain ID, provider UUID, API address (audience),
HTTP method, operation, or request body. The payload-upload format is
separate and binds `meta_hash`, but also omits the chain, provider, and API
audience. ADR-036's outer sign document has an empty `chain_id`; selecting a
chain in a wallet does not add that chain ID to Fred's signed message.

Chain-backed authorization checks tenant/provider ownership and lease-state
requirements. These checks do not establish which API address or operation
the signer intended. For example, a regular token used for `GET /status` can
authenticate `POST /update` for the same lease while it is fresh and
unconsumed by the replay tracker, subject to the update endpoint's other
requirements. The replacement manifest is not bound to that token's signature;
the payload-hash binding applies only to `POST /data`. A token minted for a
read request must therefore be protected like a credential that can also
authorize mutations. See
[Token Replay](#token-replay-tenant-api) for the endpoints that consume tokens.

For `POST /restore`, the token names the `PENDING` target lease, while the
unsigned request body selects a retained source lease. No separate source
token is required: the source must belong to the same tenant and provider,
be `CLOSED`, `EXPIRED`, or `REJECTED`, and satisfy the restore eligibility checks. Access
to the target can therefore authorize moving another eligible lease's
retained data into it.

**Retained-read exception:** If the chain reports a lease as not found,
`GET /status` and `GET /provision` may serve metadata from a backend record
whose status is `retained` and whose nonempty tenant matches the caller.
This fallback does not compare the record's `ProviderUUID` to Fred's
configured provider. It relies on the configured backend's retained
metadata; it does not grant mutation or restore authority. A reset, lagging,
or wrong chain endpoint can expose this exception. Other chain errors do
not enable the fallback. Adding the provider comparison is tracked in
[ENG-1231](https://linear.app/liftedinit/issue/ENG-1231).

Different deployments have separate replay databases. If another deployment
accepts the same tenant/lease identity and its provider-ownership checks also
pass, such as after cloning chain state and provider identity, a captured
token can be accepted there before expiry. This requires a valid token and
matching authorization state; missing audience binding does not itself
bypass the endpoint's authorization checks.

Clients must send tokens only to the intended trusted HTTPS API, keep them
out of logs and diagnostics, and use dedicated test wallets and leases in
non-production environments. Resolve that API from the on-chain
`Provider.api_url` for the provider named by the lease, using a trusted chain
endpoint for the intended network. Preserve any URL path prefix and verify
TLS certificates. Treat a service receiving a regular token as receiving
lease access, even if the immediate request only reads status. The regular
message has no purpose tag: approving a third-party wallet integration's
request to sign `{tenant}:{lease_uuid}:{timestamp}` hands it that access.

The v0.14 release retains these signed-message formats. Versioned audience
and operation binding is a separate post-v0.14 protocol change requiring
coordinated updates to Fred and its token-minting clients, tracked in
[ENG-1213](https://linear.app/liftedinit/issue/ENG-1213).

### Callback Authentication (HMAC-SHA256)

Backends authenticate callbacks to Fred using HMAC-SHA256 with a four-field canonical string that binds the timestamp, HTTP method, request URI, and body hash. Binding the method and URI prevents cross-endpoint replay; hashing the body keeps the canonical string binary-safe.

**Header format:** `X-Fred-Signature: t=<unix-timestamp>,sha256=<hex-encoded-hmac>`

**Signed canonical string:** `<timestamp>\n<METHOD>\n<canonical-URI>\n<hex(sha256(body))>` — binding all four fields prevents timestamp substitution AND cross-endpoint replay (a captured `POST /callbacks/provision` signature cannot be replayed against any other endpoint or method).

**Path-stripping reverse proxies.** Because the canonical string includes the request URI, deployments where a reverse proxy rewrites the inbound path (e.g., Traefik `stripPrefix` middleware mapping `/api/fred/*` → fred's bare `/*`) would otherwise see a verifier/signer URI mismatch: backends sign the full external URL while fred receives the stripped URL post-proxy. The static `callback_canonical_path_prefix` config field tells fred's verifier what prefix to prepend to `r.URL.RequestURI()` before computing the canonical string, so signer and verifier agree. The value is **static config**, not derived from request headers (e.g., `X-Forwarded-Prefix`) — this rules out spoofing as a failure mode and leaves "config is correct" as the only invariant to maintain. The callback-base path, canonical prefix, and proxy strip rule must be sourced from the same deployment variable; Fred additionally rejects startup unless the first two normalize to identical escaped bytes. Drift breaks every callback. The TLS-posture context that makes the underlying ENG-191 URI binding load-bearing is documented in the `### Security` (TLS) section of the companion `manifest-deploy` operations repository's `CLAUDE.md` (a separate repo, not part of this one). See [docs/security-callback-auth.md](docs/security-callback-auth.md) for the full threat-model rationale.

**Backend trust boundary.** Production assigns each configured backend a
distinct `backends[].hmac_secret`. The same key is configured as that backend
process's `callback_secret`, authenticating both directions of only that
provider/backend channel. Fred binds the configured name to the backend's
immutable storage UUID during placement startup; callback bodies carry that
UUID inside the HMAC-covered payload, and Fred uses it to select the exact
verification key. The UUID is an untrusted selector until verification
succeeds, then callback application checks it again against durable operation
or lifecycle authority.

A compromised backend therefore cannot sign a callback for another backend's
storage UUID or authenticate a provider command sent to another backend. A
single bidirectional key does let a compromised backend forge the provider side
of its *own* channel, but that adds no storage authority: the process already
controls that substrate. Direction-separated keys would matter only if those
two principals within one backend trust boundary must be isolated. The
top-level fleet-wide `callback_secret` remains a non-production compatibility
mode and is rejected when `production_mode: true`.

| Parameter | Value |
|-----------|-------|
| Algorithm | HMAC-SHA256 |
| Canonical fields | `timestamp`, HTTP method, `r.URL.RequestURI()`, `sha256(body)` |
| Field separator | `\n` (0x0A) |
| Minimum secret length | 32 bytes |
| Maximum callback age | 5 minutes |
| Clock skew tolerance | 1 minute into the future |
| Comparison | `hmac.Equal` (constant-time) |

**Signing example (Go):**
```go
// Build the request first so the signed canonical string includes the
// same method + URI the verifier will see on the wire.
req, _ := http.NewRequest(http.MethodPost, callbackURL, bytes.NewReader(body))

timestamp := time.Now().Unix()
bodyHash := sha256.Sum256(body) // sha256.Sum256(nil) is stable
signed := fmt.Sprintf("%d\n%s\n%s\n%x",
    timestamp, req.Method, req.URL.RequestURI(), bodyHash[:])

mac := hmac.New(sha256.New, []byte(secret))
mac.Write([]byte(signed))
sig := hex.EncodeToString(mac.Sum(nil))

req.Header.Set("X-Fred-Signature", fmt.Sprintf("t=%d,sha256=%s", timestamp, sig))
```

Go backends in this repository can import `internal/hmacauth` and call `hmacauth.SignRequest(secret, req, body)` instead of computing the canonical string by hand.

**Implementation:** `internal/api/callback_auth.go`, `internal/hmacauth/`

**Callback capability confidentiality.** The canonical `operation_id` and
`lifecycle_id` values embedded in callback URLs are bearer-style causal
capabilities, not diagnostic identifiers. Their typed Go values render a
domain-separated, non-reversible fingerprint when passed to `slog` or generic
`fmt` formatting; obtaining canonical text requires an explicit wire/persistence
conversion. Raw callback URLs are still strings at HTTP and database
boundaries, so they and their canonical query values must never be copied into
logs, tickets, metrics, or traces. Use the typed fingerprint when operators
need to correlate one operation across components.

### Backend Authentication (HMAC-SHA256)

Fred authenticates requests to backends using the same HMAC-SHA256 scheme. The docker-backend verifies these signatures via auth middleware on all contract endpoints: the storage-identity-bound mutation routes `POST /_fred/storage/{storage-id}/{provision|deprovision|restart|update|restore|reconcile_custom_domain}`, which are the only mutation paths providerd calls; their unbound v0.13 compatibility forms (`POST /provision` and so on); the operator's runtime refresh, `POST /_fred/storage/{storage-id}/runtime_refresh`, `POST /runtime_refresh` and `GET /runtime_refresh`; and `GET /info/{lease_uuid}`, `GET /logs/{lease_uuid}`, `GET /provisions`, `GET /provisions/{lease_uuid}`, `GET /retentions`, `GET /releases/{lease_uuid}`. The monitoring endpoints `GET /health`, `GET /stats`, and `GET /metrics` are unauthenticated: providerd signs its `/health` and `/stats` requests, but the backend does not verify them.

**Implementation:** `cmd/docker-backend/main.go` (auth middleware), `internal/hmacauth/`

## Replay Protection

### Token Replay (Tenant API)

Used tokens are tracked in a persistent bbolt database keyed by the normalized signature. Successful cryptographic validation creates an opaque replay claim binding that signature to its signed expiry; handlers cannot supply a different key or shorten the tracking lifetime. The tracker atomically consumes that claim and rechecks expiry inside the write transaction.

| Property | Detail |
|----------|--------|
| Storage | bbolt (persistent across restarts) |
| Key | Base64-encoded normalized signature |
| Signed expiry | Signed timestamp + 30 seconds; a timestamp up to 10 seconds ahead may remain valid for up to 40 seconds after first acceptance |
| Cleanup | Default interval 30 seconds; entries remain until at least stored expiry + 10 seconds, then eligible expired entries are removed |
| Failure mode | **Fail-closed** — DB errors return 503, not pass-through |
| Concurrency | bbolt transaction serialization prevents race conditions |

**Signature malleability:** ECDSA signatures have two valid forms (high-S and low-S). Before storing and checking, all signatures are normalized to low-S canonical form. This prevents an attacker from flipping the S value to bypass deduplication.

The cleanup grace preserves older cache rows that recorded first-use time + 30
seconds, including across an upgrade or restart. It does not extend a token's
signed validity: validation and consumption both reject at or after signed
expiry. A normal restart retains consumed tokens; losing the cache can reopen
replay until those tokens expire.

**Fresh tokens and retries:** The CLI uses whole Unix seconds, and deterministic
signers produce the same signature for the same tenant, lease, and timestamp.
Re-minting in the same second does not make a consumed token usable again.
After a replay-protected attempt, wait until the current Unix timestamp is
later than the previous token's timestamp before minting another token for
that tenant and lease. This retry limitation is tracked in
[ENG-733](https://linear.app/liftedinit/issue/ENG-733).

**Which endpoints check replay:**

| Endpoint | Replay | Rationale |
|----------|--------|-----------|
| `GET /connection` | Yes | Returns sensitive connection details |
| `POST /restart` | Yes | Mutating — replaying would restart containers |
| `POST /update` | Yes | Mutating — replaying would redeploy |
| `POST /restore` | Yes | Mutating — replaying would re-trigger a restore |
| `GET /status` | No | Idempotent read |
| `GET /provision` | No | Idempotent read |
| `GET /logs` | No | Idempotent read |
| `GET /releases` | No | Idempotent read |
| `GET /events` | No | Read-only WebSocket stream |
| `POST /data` | No | Has own idempotency guard (409 on duplicate upload) |

Restart and update additionally require a canonical UUIDv4
`Idempotency-Key`. A client uses a fresh bearer token for each HTTP attempt but
reuses the same idempotency key for retries of one exact command. Fred and the
backend persist that command identity so a transport retry cannot repeat an
already-admitted container replacement; divergent reuse is rejected.

**Configuration:** Requires `token_tracker_db_path`. Mandatory when `production_mode: true`. When not configured (non-production), replay protection is disabled entirely — tokens can be replayed until signed timestamp + 30 seconds, including the accepted future-clock-skew window. This is acceptable for development but **must not be used in production**.

**Implementation:** `internal/api/token_tracker.go`

#### WebSocket authentication and lifetime

`GET /events` authenticates only at the opening handshake and does not consume
the token. An accepted connection is not re-authenticated when its token
expires; its separate maximum lifetime defaults to one hour. Fred then closes
it with code `1013`, and the client must reconnect with a valid token. The
default subscription limits are 10 per lease and 1,000 globally. A captured,
unexpired token can open multiple subscriptions and occupy the lease's
available slots until those connections close or reach their lifetime limit.

Use the `Authorization` header when the client supports it. The `?token=`
fallback is for browser WebSocket clients that cannot set this header.
Reverse proxies and other upstream infrastructure see the original URL before
Fred's `WSTokenPromoter` removes the query token. Deployments using the fallback
must redact that parameter or suppress query strings in access logs and
traces; never log the authorization header either.

### Callback Replay (Backend -> Fred)

Callback timestamps older than 5 minutes are rejected, so an identical signed
request can be replayed only within that fixed five-minute window. The
protocol intentionally has no callback nonce cache because durable backend
delivery retries the exact request after ambiguous network outcomes. Method and
complete-URI binding prevent moving a captured signature to another endpoint,
resource, or operation; body and timestamp binding prevent payload or timestamp
substitution. Typed operation/lifecycle settlement and idempotent application
remain the defense against duplicate delivery within the freshness window.
Every accepted replay still consumes the authenticated storage identity's
callback bucket. Capturing one valid request therefore permits spending that
backend's callback budget until its signature expires; HMAC and idempotent
settlement do not provide replay-based availability protection. Production TLS
and callback-capability confidentiality protect against capturing that request.

## Input Validation

### UUID Validation

All lease UUIDs are validated with `google/uuid.Parse` before use. Invalid UUIDs are rejected with 400.

### URL Validation

All configured URLs (`callback_base_url`, backend URLs) are validated at startup:
- Must be absolute `http://` or `https://` URLs with a non-empty, non-dot ASCII
  hostname (internationalized names use their punycode form); explicit ports
  must be in the range 1–65535
- Backend URLs must be origins: no user info, path, query, or fragment. Raw
  empty `?` and `#` markers are rejected instead of being silently discarded
- `callback_base_url` rejects user info, fragments, opaque URLs, malformed
  query syntax, preexisting `operation_id` or `lifecycle_id` selectors,
  non-canonical dot/empty path segments, backslashes, and percent-encoded path
  separators whose interpretation can differ across proxies
- Trailing path slashes are stripped from `callback_base_url` without
  re-encoding its other query values. Raw query bytes unsafe in an HTTP request
  target (including spaces and non-ASCII bytes) must be percent-encoded
- `callback_canonical_path_prefix` must equal the normalized escaped base path
  byte-for-byte, so a signer/verifier path mismatch fails at startup

Complete callback destinations are revalidated before backend acceptance,
durable persistence, replay, and placement decode. Their path must end in
`/callbacks/provision`, and authority, path, fragment, and raw-query ambiguity
fails closed rather than being deferred to `net/http` or a reverse proxy.

In production mode, additional SSRF checks block:
- Loopback addresses (`127.0.0.0/8`, `::1`, `::ffff:127.0.0.1`)
- Link-local addresses (`169.254.0.0/16`, `fe80::/10`)
- Unspecified addresses (`0.0.0.0`, `::`)
- `localhost` hostname (case-insensitive, including FQDN `localhost.`)

Private IPs (RFC 1918) are intentionally allowed since backends commonly run on private networks. DNS resolution is not performed — hostnames resolving to blocked addresses are not caught. Use network-level controls for defense in depth.

**Durable callback outbox trust boundary.** A bundled backend's callback
database and its configuration are trusted local state owned by the same
backend OS identity. Current outbox rows are validated fail-closed before any
egress, but validation does not make a host-controlled DNS name trustworthy.
Restrict backend callback egress at the network layer to the intended Fred
endpoint(s), and protect both the backend configuration and callback database
with the same filesystem/host controls. Every authoritative backend journal
(callback operation/maintenance/close intents and outbox, release, and retention) must be a single-link
regular file opened without following the final path component and with exact
mode `0600`; initialization and ordinary startup reject group- or world-readable
restores and later permission drift. The diagnostics database grants no
lifecycle authority and is not continuously re-attested, but its open/create
path still rejects symlinks, hard links, non-regular files, and modes other than
exact `0600`.

**Provider-local database trust boundary.** The placement and optional payload
databases contain provider, tenant, lifecycle, routing, and manifest data. Each
must be an unsymlinked, single-link regular file with exact mode `0600`.
`providerd` creates a new payload database with those properties and rejects an
insecure existing payload or placement database before use. While running, both
stores re-attest the retained inode, link count, and mode at every database
transaction boundary. Pathname, permission, or hard-link drift—and physical
parent drift for the descriptor-relative payload store—is process-sticky and
fails later access closed.

The token replay database is a separate short-lived cache. bbolt creates a
missing file with mode `0600`, but Fred does not treat an existing token cache as
provider/lineage authority and does not continuously bind its pathname, inode,
mode, or link count. Configure its parent as trusted local state and replace or
restore it only while `providerd` is stopped.

### Backend storage-lineage boundary

Fred durably pins every configured backend name to one canonical UUIDv4 storage
identity. Identity-bearing inventory responses must agree on that UUID across
all pages and both `/provisions` and `/retentions`. Once pinned, every request
includes the HMAC-covered `backend_storage_id` query, and all side effects use
only `/_fred/storage/{uuid}/...`; upgraded backends validate that path before
body decode or mutation. The client never follows redirects. A trusted proxy must
not internally rewrite that upgraded-only namespace onto a legacy mutating
route, because an internal rewrite is not an HTTP redirect Fred can reject.

`X-Fred-Backend-Storage-ID` is not cryptographic proof by itself. Request HMAC
authenticates Fred to a backend; it does not sign the backend's response.
Production deployments rely on peer-verified HTTPS using the configured
private CA or system roots, optionally mTLS, to authenticate response headers,
inventory, and refusal verdicts. The same transport authenticates
`GET /releases`: when an `ACTIVE` lease with a `meta_hash` must be
re-provisioned and Fred holds no payload for it (a restored lease), Fred stores
the owner's latest active release `manifest` as the payload and signs it into
the next `/provision` (ENG-1442). Storage identity detects accidental
same-name replacement under that authenticated transport boundary; it is not a
defense against an intermediary that can forge the backend's authenticated
response. A header on a cheap pre-dispatch error identifies only the process's
sealed ID; it is not positive inventory/effect evidence. A backend that confirms
runtime lineage drift deletes the header and returns `503`.

Storage-lineage proof does not accept a canonical-looking directory name as
substrate authority. Every managed name is parsed as one typed path component
and then proved as a real directory on the configured
XFS root with a regular no-follow nonzero project-ID marker. Container bind evidence
must independently match its label-derived volume and exact target-derived
subtree, with no symlink in any component. The XFS marker is durable project-ID
authority; startup separately re-applies the kernel project tag and limits and
refuses readiness if that enforcement cannot be proved.

XFS project IDs and dquots are scoped to the whole containing filesystem. Fred's
allocator scans only its own managed root and selects from the full nonzero
32-bit namespace, so a different Fred root or foreign project-quota manager on
the same mount could collide and make a later limit or clear affect unrelated
inodes. The deployment trust boundary therefore requires Fred to be the sole
project-ID allocator on that mount. A dedicated XFS filesystem provides that
isolation. Sharing is unsupported until a coordinated disjoint-range mechanism
is added; separate subdirectories do not provide separate project namespaces.

The Docker backend also re-attests lineage after every raw Compose, Docker,
volume-manager, and tenant-path mutation. A postcheck failure makes both a
successful return and a transport error causally ambiguous: the backend latches
that state for its process lifetime, cancels further substrate work, suppresses
callback settlement, and preserves the operation/maintenance intent or retention finalizer
for strict restart recovery. This conservative check detects a replacement
during a daemon/filesystem call; it cannot make an external daemon or CLI
mutation atomic with the marker proof. Local recursive deletion and directory
rename are descriptor-rooted after exact managed-volume-name validation, and
XFS project-marker access uses attested, no-follow descriptor lookups. External
Docker and xfs_quota operations still require a substrate-native
generation/CAS primitive to close the residual same-root replacement window.
Live XFS quota repair reads and changes only the pinned volume-root inode with
`FS_IOC_FSGETXATTR` / `FS_IOC_FSSETXATTR`, preserving unrelated attributes and
verifying the project ID and inheritance flag afterward. It does not invoke
`xfs_quota project -s -d 0`: that command still walks descendants despite
suppressing their mutation. Already-correct roots require no attribute write;
historical untagged descendants require separate offline repair with writers
stopped.

XFS also withholds the bind-ready final name until a typed hidden stage is
parent-synced, its project marker is durable, and both project tag and limits
have succeeded; publication is a descriptor-rooted no-replace rename and
requires the marker's parsed ID to match the stage name. For cleanup, the synced
typed name remains authoritative when a crash recovers the sole no-follow
regular marker as empty, partial, or zero-filled, up to the ten bytes the writer
could emit. A stage found after restart is cleanup authority only because its
original quota is not durable, so normal sealed startup clears its dquot and
removes only that bounded empty-or-single-marker shape, never publishes it.
Runtime failures after stage durability attempt exact compensation; the
external quota clear uses a detached cleanup context capped at 30 seconds and by
any earlier aggregate parent deadline. Any failed or ambiguous cleanup retains
the stage, latches and stops the current backend instance, and requires a fresh
`Start` to recover the authority before serving.

Destruction is a rename of the attested volume directory, in the same parent,
to `.fred-xfs-delete-<project-id>-<bound>m-<managed-volume>`, followed by a
parent sync. The rename refuses an existing destination, and the result is
attested before the sync: the tombstone must be the directory that was
renamed, with the volume's project marker unchanged. From then on the
tombstone's name is the deletion's whole authority. The project ID in it stays
reserved, and is never given to another volume, until the tombstone is gone;
the bound in it is what admission counts until then, so a file a tenant
process still holds open cannot make the provider hand the same disk to
another lease. Cleanup takes the tombstone's root out of the project and
verifies it, removes the content, requires numeric block and inode usage for
the project to be zero before clearing its dquot, and removes the tombstone
last. A tombstone root found in a project that is neither its volume's nor
none, and a tombstone that disappeared before its own removal, are authority
contradictions and latch the backend. The volume's name is free from the
rename on, and a volume created under it again gets a project of its own.

A delete stage left by a 0.14 backend is still finished when `Start` finds
one, under that release's distinct authority:
`.fred-xfs-delete-<project-id>-<managed-volume>` is created empty, normalized to
project ID zero, and parent-synced before the final volume is changed. Cleanup
re-normalizes and re-attests that sibling, deletes only the encoded final tree,
syncs its absence, and requires numeric block and inode usage for the encoded
project ID to be zero before clearing its dquot. This detects open-but-unlinked
files that pathname absence cannot. The sibling is removed and the parent
synced only after the strict clear; until then the project ID stays reserved
and same-name creation is refused. The tenant controls the shape of the tree
being removed, so removal uses `internal/fstree`, which bounds open
descriptors, depth and work, acts only through descriptor-relative calls, and
never follows a symlink or crosses a mount. A failure confined to that volume
holds the deletion for that volume and retries it in the background instead of
stopping the backend; the held authority keeps the caller pending until the
volume is durably gone. Only a contradiction of the authority itself, or an
outcome that cannot be classified, latches the backend. Offline proof refuses
the private authority rather than turning it into mutation permission.

The storage-identity initializer
rejects either XFS stage form without mutation. Failure or ambiguity preserves the evidence
and prevents readiness.

Bundled backends retain old HMAC-authenticated, identity-unbound mutation paths
as a bounded v0.13 compatibility surface, but the supported upgrade never sends
traffic through them. Drain pending work, stop the old provider and all
backends, fence the old host, rotate to unique per-backend credentials, seal
storage identity, and only then start the upgraded fleet. A stale provider that
still has a valid current HMAC and mTLS credential could invoke an old path, so
revoke the old credentials and do not expose those paths through a proxy. The
identity-bound namespace is the only mutation path selected by the upgraded
provider.

The reverse hop carries the same identity in the HMAC-covered callback JSON.
New outbox rows capture it immutably when the completion is enqueued, and replay
must preserve that captured value. Fred compares it with the durable pin before
settling chain or placement authority. Copying an outbox to replacement storage
therefore cannot make old completion evidence belong to the replacement.
Marker pairs, backend control databases, and their substrate are trusted
durable state: protect and back them up together. A full snapshot clone retains
the same identity by design, so operators must fence the old clone before the
restored one starts.

### Request Body Limits

All requests are wrapped with `http.MaxBytesReader` enforcing a configurable maximum via `max_request_body_size`. The tenant-facing API (providerd) defaults to 1 MiB; the docker backend defaults to 2 MiB (`DefaultMaxRequestBodySize = 2 << 20`) to leave headroom over the raw tenant body providerd forwards. The backend default is overridable via `max_request_body_size` in the backend YAML or the `DOCKER_BACKEND_MAX_REQUEST_BODY_SIZE` env var (ENG-448).

### Query Parameter Bounds

- `tail` parameter: validated as positive integer, bounded 1–10,000
- Container log reads are additionally capped at 5 MiB total (`maxContainerLogBytes`, docker backend) via a demux-output capping writer — since Docker's `tail` bounds lines, not bytes. Output beyond the cap is truncated with a `[log truncated: exceeded 5 MiB limit]` marker, preventing OOM from an adversarial container emitting oversized stdout/stderr (ENG-499).

### Manifest Validation (Docker Backend)

**Reserved image metadata.** Manifest labels reject the `fred.`, `traefik.`, and `com.docker.compose.` namespaces case-insensitively. Image-baked labels follow the same policy except for the four exact Compose build stamps: `com.docker.compose.project`, `com.docker.compose.service`, `com.docker.compose.version`, and the classic (non-BuildKit) builder's `com.docker.compose.image.builder`. Admission discards their image-supplied values. The creation sinks overwrite all four: ordinary direct containers and stopped helpers receive empty values; prepared Compose workloads receive the owned project, service, and Compose version; the builder stamp is always written empty. Direct frozen-source compensation requires an opaque service binding issued by the same image compiler, with ownership derived from the admitted source topology rather than inherited or snapshot Compose stamp values. Other reserved keys, including case and Unicode variants of those stamps, remain rejected. Helper recovery requires the same neutral projection, so a foreign project association cannot become cleanup authority. Docker inherits image labels even for stopped inspection helpers, so each service first passes one guarded image-admission step. That step mints an opaque image capability required by every helper and workload creation API; raw image strings cannot authorize creation. Secure image creation requires Docker Engine 28.1+ (API 1.49+). All image setup, extraction, and creation use the inspected immutable image ID. On the containerd image store, Fred resolves a multi-platform index to one platform manifest and, when necessary, pulls that exact digest to make it independently addressable; this remains inside the authorized mutation boundary. A first restart of an older index-based image may therefore require registry access. Classic image-store IDs and already prepared platform manifests need no extra pull. Compose compilation requires admitted images for every service and produces an immutable prepared project with exact image IDs, platforms, and repulls disabled. Only that prepared project can reach the retained Compose execution sink. Fred binds the original manifest image reference to that ID in backend-owned labels so recovery keeps exact release-reference comparisons without resolving mutable tags. This admission rule applies to new and replacement containers; existing containers are not automatically inspected, stopped, or rewritten.

Tenant-submitted manifests are validated before provisioning:
- `image` field required
- Image validated against configured allowlist using `distribution/reference` (handles Docker Hub normalization)
- Port specs validated (host port range 0–65535)
- Tmpfs paths validated as absolute paths, limited to 4 additional mounts
- Health check command validated (test field required)
- Environment variables passed as key-value map (no shell interpretation)
- Command and args are string arrays (no shell-form injection)

### Payload Hash Verification

Payloads uploaded via `POST /data` are verified against the on-chain `meta_hash`:
- SHA-256 hash computed over raw payload bytes
- Compared using `subtle.ConstantTimeCompare` (prevents timing attacks)
- meta_hash format validated as 64 hex characters

### Archive / Tar Extraction (Docker Backend)

Stateful-volume seed data is extracted from tenant-controlled container images via `sanitizeAndExtractTar` (ENG-430). The extraction is confined and bounded:
- **Structural confinement:** every write goes through an `os.Root` (`os.OpenRoot`) rooted at the destination directory, so the OS refuses any operation that would escape it.
- **Path rejection:** absolute paths and `..` traversal are rejected with an entry-named error; `.`/`./`/empty entries are skipped so a tar cannot `mkdir`/`chown` the extraction root itself.
- **Permission stripping:** setuid/setgid bits are cleared on every entry; ownership uses `Root.Lchown` (never `Chown`) so a symlink is never followed during the ownership change.
- **Symlinks:** links whose targets point outside the root are still created but are harmless — `os.Root` refuses to extract any *later* entry *through* them, and they only resolve inside the bind-mounted container.
- **Byte budget (overflow-safe):** each regular file is checked against the *remaining* budget (`maxBytes - totalBytes`) rather than a running sum, so a tenant-controlled `hdr.Size` near `math.MaxInt64` cannot overflow past the gate; negative sizes are rejected outright. This bounds zip-bomb / oversized-image extraction.
- **Entry-count cap (`maxEntries`, ENG-548):** the number of extracted entries (dirs/files/symlinks) is capped per writable path, so a crafted image can't flood the host with zero-byte files. It is applied per path rather than shared across paths, so on its own it bounds all of a container's writable paths at `maxDetectedWritablePaths × maxEntries`, not `maxEntries` alone; the volume-wide XFS `ihard` project quota is the true cross-path gate.

## Rate Limiting

### Global (Per-IP)

A token bucket is shared across tenant and observability routes, keyed per
client IP. `POST /callbacks/provision` uses the separate callback budgets below.
The IP bucket reports `fred_api_rate_limit_rejections_total{limiter="global"}`
without route/path labels; each client IP has its own budget.

| Parameter | Default |
|-----------|---------|
| Requests per second | 10 |
| Burst size | 20 |
| Max tracked IPs | 10,000 (LRU eviction) |
| TTL per entry | 3 minutes |

Because the bucket is shared across routes, all direct API operations from one client IP contend for the same budget — lease restore, update, restart, and `/data` uploads draw from a single bucket, so a burst of one can `429` the others. The defaults above are protective production values; for load tests or high-throughput direct-API workloads, raise `rate_limit_rps`/`rate_limit_burst` (and/or set `trusted_proxies`); otherwise the limiter, not the backends, becomes the binding throughput ceiling.

Trusted proxies can be configured via CIDR ranges. When the direct connection comes from a trusted proxy, `X-Forwarded-For` is used to extract the real client IP. Untrusted `X-Forwarded-For` headers are ignored. **Without `trusted_proxies`, requests behind a reverse proxy share its IP bucket.** Callback ingress uses the same proxy identity rules but its own bucket.

### Backend Callbacks

| Bucket | Fixed rate / burst | Key | Metric `limiter` |
|--------|--------------------|-----|------------------|
| Callback ingress | 100 RPS / 200 | Client IP | `callback_ingress` |
| Authenticated callback | 100 RPS / 200 | HMAC-verified immutable backend storage UUID | `callback_storage` |

An exhausted ingress bucket admits only a valid callback HMAC. The authenticated
callback then spends its storage bucket, so an unauthenticated tenant sharing a
NAT cannot starve the backend by consuming its IP budget. Claimed storage UUIDs
never select a charged bucket until the exact body is authenticated. Legacy
single-key embeddings share one authenticated bucket. IP tracking has the same
10,000-entry ceiling and three-minute lifetime as the global IP cache; storage
tracking is bounded by the configured backend count with a three-minute lifetime.

Authentication still examines a request when the ingress bucket is exhausted.
A streaming canonical envelope budget bounds that work before JSON decoding:
1 MiB of bytes, 256 structural tokens outside strings, and 16 nesting levels.
The same bounds apply to both pre-auth key selection and verified decoding.
Oversized field collections or deeply nested unknown values are rejected before
the JSON decoder can allocate per-field state; exact wire bytes remain unchanged
for HMAC verification. These fixed limits are independent of tenant rate-limit
settings. Signed retries and captured replays consume the storage budget as
described under callback replay above.

### Per-Tenant

Separate token bucket per tenant, applied after token extraction.

| Parameter | Default |
|-----------|---------|
| Requests per second | 5 |
| Burst size | 10 |
| Max tracked tenants | 10,000 (LRU eviction) |
| TTL per entry | 5 minutes |

**Design note:** Tokens are cryptographically validated (signature + timestamp + address) in the rate-limit middleware **before** consuming from the tenant's bucket. This prevents attackers from burning a victim's quota with forged tokens. The validated token is stored in request context so downstream handlers skip redundant ECDSA verification.

Bucket consumption precedes replay, lease-UUID matching, and lease-ownership
checks. A captured token can therefore consume the tenant's shared budget
until signed expiry even after replay protection has consumed it, throttling
requests for all of that tenant's leases. See
[Token Replay](#token-replay-tenant-api) for the validity window.

### Response Headers

Rate-limited responses include `Retry-After` with a conservative per-token refill
interval. Concurrent traffic may consume the next token before the retry arrives.

## Transport Security

### TLS (API Server)

Optional HTTPS for the tenant-facing API. Configured via `tls_cert_file` and `tls_key_file`. HTTP/2 is configured automatically.

### TLS (gRPC to Chain)

Optional TLS for the gRPC connection to the chain. Supports custom CA file. `grpc_tls_skip_verify` is available for testing but blocked in production mode.

### TLS (providerd → backend, ENG-103)

TLS, including optional mutual TLS, protects both backend HTTP hops. Plaintext is supported only outside production mode. Provider `production_mode: true` requires every backend URL and `callback_base_url` to use HTTPS and verifies backend peers against the configured private CA or system roots; bundled-backend production mode independently forbids disabling callback peer verification. A self-signed private CA is a valid trust anchor—the leaf chain and hostname/IP SAN are still verified. Both settings are required for the full production invariant: request HMAC does not authenticate the backend's response identity, inventory, or refusal verdict, while callback HMAC does not provide confidentiality for causal tokens. Fred's native providerd-to-backend client and bundled-backend listener pin TLS 1.3 as the minimum version (`internal/tlsconfig/tlsconfig.go:37,61`). The reverse callback connection uses Go's verified default HTTPS transport and, in the deployed topology, terminates at the operator-managed reverse proxy; its protocol floor is therefore a deployment property rather than an invariant enforced by this repository. Certificates loaded directly by Fred are loaded once at startup; rotation requires a restart (tracked in ENG-294).

The reference deployment uses different verified chains in each direction:
providerd verifies backend IP-SAN certificates against an internal private CA
and authenticates with mTLS; backend callback clients verify the public
certificate terminated by Traefik for `callback_base_url` through system roots.
The backend's `callback_insecure_skip_verify: false` is the setting that performs
that client verification. Its separate `production_mode: true` is a
configuration guard—it refuses a future `true` value for the skip flag—but it
does not create verification on another process's behalf. Providerd production
mode likewise cannot substitute for enabling the backend process's guard.

**Server side (docker-backend YAML, `internal/backend/docker/config.go:68-84`):**

| Field | Effect |
|-------|--------|
| `tls_cert_file`, `tls_key_file` | Enable HTTPS on the listener (both required) |
| `tls_client_ca_file` | Require and verify a client certificate signed by this CA (mutual TLS); requires the cert/key pair above |
| `tls_client_allowed_names` | Pin the client's identity (see below); requires `tls_client_ca_file` |

Wired via `tlsconfig.ServerConfig` (`cmd/docker-backend/main.go:197-203`).

**Client side (providerd `backends[]`, `internal/config/config.go:193-196`):**

| Field | Effect |
|-------|--------|
| `tls_ca_file` | Private CA that signed the backend's server cert (otherwise system roots) |
| `tls_client_cert_file`, `tls_client_key_file` | Client cert/key presented for mutual TLS (both or neither) |
| `tls_skip_verify` | Disable server cert verification (dev only; blocked in production mode) |

Wired via `tlsconfig.ClientConfig` (`internal/backend/connection_policy.go:71`).

**Client-identity pinning.** `tls.Config.RequireAndVerifyClientCert` only proves the client's certificate chains to the configured CA — it does not check *who* the client is. Without `tls_client_allowed_names`, any certificate signed by the configured client CA is accepted. When `tls_client_allowed_names` is set, the verified client leaf's CommonName or one of its DNS SANs must appear in the list. The check is implemented as a `tls.Config.VerifyConnection` callback, **not** `VerifyPeerCertificate` — a `VerifyPeerCertificate` callback is skipped on resumed TLS sessions, so using it would let a previously-authenticated client resume a session and bypass the name pin. `VerifyConnection` runs on every handshake, including resumptions, closing that bypass (`internal/tlsconfig/tlsconfig.go:24-27,47-49,84-113`).

### Image Registry Transport

Image downloads originate in `docker-backend` through the bounded image loader,
using anonymous HTTPS requests and system certificate trust. HTTPS is required
for registries and redirects, including private-address registries. Docker's
`daemon.json` mirrors, daemon proxy configuration, insecure-registry entries,
and `/etc/docker/certs.d` are not inherited. Upgrades must provide registry
reachability and trust to the backend process itself; see
[DEPLOYMENT.md](DEPLOYMENT.md) for the image-store requirements.

Verified content is staged beside `callback_db_path` in its `.image-staging`
directory before exact-content import. The durable import debit reserves
unsettled daemon work across restarts. Supported stores are classic `overlay2`
and containerd's overlayfs image store. Fixed metadata, layer-count and individual
path/header limits accompany typed namespace memory, retained-name and resolution
work budgets. Those scale with `image_max_size_mb` up to independent 1-GiB /
256-MiB / 512-MiB parser ceilings; decoded content retains its separate byte bound;
an image Docker can otherwise load may be refused by these bounds. These are
intentional admission limits. The registry client verifies manifest/config/blob
identity and layer expansion before dispatching the import.

A tag's HEAD `Docker-Content-Digest` only selects cached manifest bytes whose
SHA256 the loader computed for the same registry repository. The header never
supplies content or identity; bytes that contradict it are keyed by their own
digest, and only admitted bytes are cached. The manifest cache is repository
scoped, but config reuse and classic-store reuse by config ID are keyed by
content digest alone. That is safe while every pull is anonymous. A future
registry credential must therefore be a public-repository-read-only token, or
those reuse paths must become repository scoped first.

### Security Headers

All responses include:

| Header | Value |
|--------|-------|
| `X-Content-Type-Options` | `nosniff` |
| `X-Frame-Options` | `DENY` |
| `X-XSS-Protection` | `1; mode=block` |
| `Cache-Control` | `no-store` |

### HTTP Timeouts

| Timeout | Default | Purpose |
|---------|---------|---------|
| Read timeout | 15s | Time to read request headers + body |
| Write timeout | 15s | Time to write response |
| Idle timeout | 60s | Time to keep idle connections open |
| Request timeout | 30s | Total handler processing time |

### Request Head Limit

providerd's API limits the request line and headers to 64 KiB, over HTTP/1 and
HTTP/2. The limit is a compile-time constant (`maxHeaderBytes` in
`internal/api/server.go`); Go's default is 1 MiB. Go enforces it with a small
margin (4 KiB on HTTP/1, and a slightly different count on HTTP/2). A request
over the limit is refused before Fred's handler runs, so it reaches neither the
metrics nor the request log. The refusal is normally
`431 Request Header Fields Too Large`; over HTTP/2, a header block far over the
limit closes the connection instead.

API log lines keep at most the first 32 bytes of a request method and the
first 256 bytes of a path. The API metrics never label a raw method or path: see
`fred_api_requests_total` in [ARCHITECTURE.md](ARCHITECTURE.md).

## Container Hardening (Docker Backend)

Every container created by the Docker backend runs with these security measures:

| Feature | Implementation | Notes |
|---------|---------------|-------|
| Drop all capabilities | `CapDrop: ["ALL"]` | No Linux capabilities granted |
| No new privileges | `SecurityOpt: ["no-new-privileges:true"]` | Prevents escalation via setuid/setgid |
| Seccomp profile | `SecurityOpt` entry `seccomp=<profile JSON>` (`internal/backend/docker/tenantseccomp`) | Docker's default profile (`github.com/moby/profiles/seccomp` v0.2.3) with the `FS_IOC_SETFLAGS` and `FS_IOC_FSSETXATTR` ioctls and the `file_setattr`/`file_getattr` syscalls denied (`EPERM`), so a tenant cannot change its files' inode attributes, such as the XFS project ID that charges them to a quota. A launch is refused when the profile cannot be applied |
| Read-only root filesystem | `ReadonlyRootfs: true` | Configurable via `container_readonly_rootfs` |
| Tmpfs for writable paths | `/tmp` and `/run` mounted as tmpfs | Size from `container_tmpfs_size_mb` (default 64MB) |
| PID limit | `PidsLimit: 256` | Configurable via `container_pids_limit` |
| No swap | `MemorySwap == Memory` | Prevents swap usage entirely |
| Per-volume disk quota | `bhard` block limit (xfs project quota) | Enforces the SKU `disk_mb` cap on stateful volumes; requires the daemon capability noted below |
| Per-volume inode quota | `ihard` limit (xfs project quota) | Bounds host inode exhaustion from zero-byte file floods; same `xfs_quota` call and `CAP_SYS_ADMIN` requirement as the disk quota above (ENG-548) |
| Restart policy disabled | `RestartPolicyDisabled` | Failed containers stay dead for crash detection |
| Network isolation | Per-lease bridge network; leases of the same tenant cannot reach each other | Configurable via `network_isolation` |

Network isolation places each lease's containers in a dedicated Docker bridge network. Docker's `DOCKER-ISOLATION` iptables chains drop forwarded traffic between different bridge networks, so leases cannot reach each other, even leases of the same tenant. Containers created before v0.14 stay on their tenant network until they are recreated (see OPERATIONS.md, Runtime refresh).

**Daemon capabilities vs. container privileges.** Tenant containers run with
`CapDrop: ["ALL"]`. The docker-backend daemon needs `CAP_SYS_ADMIN` for XFS
quota limits, granted by systemd capabilities or by running as root; startup
rejects a missing capability (`internal/backend/docker/capability.go`). The noop backend is exempt. Repairing an XFS
root inode owned by another UID can additionally need `CAP_FOWNER`. Live repair
touches that root only, never tenant-owned descendants. The preliminary probe
checks `CAP_SYS_ADMIN`; quota reconciliation attempts all expected present live
and retained volumes and refuses readiness on inventory, durable-authority, or
enforcement errors. See [DEPLOYMENT.md](DEPLOYMENT.md) for the systemd
`AmbientCapabilities=CAP_CHOWN CAP_DAC_OVERRIDE CAP_SYS_ADMIN CAP_FOWNER` grant procedure.

## Error Handling

- **Client responses:** Generic error messages (`"internal server error"`) for 500-class errors. Validation errors (400) include specific messages since these describe client input problems.
- **Server-side logging:** Full error details logged via `slog` including stack context, lease UUIDs, and backend names.
- **Error truncation:** On-chain rejection reasons, including a backend callback's `error` text, are truncated to 256 bytes at a UTF-8 boundary. Tenant-facing provision diagnostics carry only the backend's curated `reason` and `message`; the verbose error stays on the backend (the Docker backend keeps it in its diagnostics store).
- **Auth errors:** Generic `"unauthorized"` message — does not distinguish between missing token, invalid signature, or expired token.

## Secrets Management

| Secret | Minimum Length | Constant-Time | Logged |
|--------|---------------|---------------|--------|
| `backends[].hmac_secret` (providerd) / that backend's `callback_secret` | 32 bytes; unique per backend | Yes (`hmac.Equal`) | Never |
| `backends[].hmac_secret_previous` (providerd) / a backend's `callback_secret_next` | 32 bytes; verify-only, never signs. By HMAC equivalence, providerd checks `hmac_secret_previous` against every key it holds; a backend checks `callback_secret_next` only against its own `callback_secret`, so never reuse another backend's key | Yes (`hmac.Equal`, both keys always computed) | Never; non-secret key IDs only on request (`-print-hmac-key-ids`) |
| Callback `operation_id` / `lifecycle_id` capability | Canonical random UUIDv4 | Exact typed comparison after HMAC authentication | Never; only a domain-separated fingerprint |
| Payload `meta_hash` | 64 hex chars | Yes (`subtle.ConstantTimeCompare`) | Never |
| ADR-036 signatures | N/A | secp256k1 library verify | Never in Fred's application logs; treat as bearer credentials |

**Secret rotation:** Each backend key can rotate without a coordinated stop.
During the rotation each side accepts one extra verify-only key (providerd's
`backends[].hmac_secret_previous`, the backend's `callback_secret_next`) and
signs only with its main key; the key types make the extra key unusable for
signing, and a test keeps every read of it in validation and its keys
constructor. Uniqueness across every current and previous key is checked by
HMAC equivalence. The old key stays valid until the last step, so rotate a
compromised key with a stopped restart instead. See
[DEPLOYMENT.md § Secret rotation](DEPLOYMENT.md#secret-rotation).

## Production Mode

When `production_mode: true`, Fred enforces security requirements at startup:

| Check | Rationale |
|-------|-----------|
| `token_tracker_db_path` required | Replay protection must be enabled |
| Every backend has a distinct `backends[].hmac_secret`; top-level `callback_secret` rejected | A compromised backend must not authenticate another backend's commands or callbacks |
| `grpc_tls_skip_verify` blocked (when TLS enabled) | Prevent MITM on chain connection |
| Every `backends[].url` uses `https://` | Authenticate storage-identity observations, inventory, and synchronous backend verdicts |
| `callback_base_url` uses `https://` | Protect the integrity and confidentiality of callback operation/lifecycle tokens and their signatures in transit |
| `backends[].tls_skip_verify` blocked | Prevent MITM on the providerd → backend connection |
| SSRF checks on all URLs | Block loopback, link-local, unspecified addresses |

The daemon refuses to start if any check fails.

**Docker backend.** Each backend is a separate process with its own config and its own `production_mode` flag. When set, the backend rejects `callback_insecure_skip_verify` (which would disable TLS verification on the backend → Fred callback hop) and refuses to start. This mirrors the `backends[].tls_skip_verify` gate above, closing the same MITM exposure on the reverse (backend → Fred) direction. The Docker backend's production mode also requires `docker_host` to be a canonical absolute local Unix socket URL (`unix:///absolute/path`) and refuses to start otherwise.

## Known Limitations

1. **SSRF checks are IP-literal only.** Hostnames resolving to blocked addresses (e.g., a DNS record pointing `evil.com` to `127.0.0.1`) are not caught. DNS resolution is intentionally skipped to avoid TOCTOU race conditions. Use network-level controls (firewall rules, egress policies) for defense in depth.

2. **Release history contains secrets and causal capabilities.** The `GET /releases` response includes the full manifest payload. If tenants put secrets in environment variables, those persist in the release store and are returned on read. Typed active releases also retain the operation/lifecycle callback destinations needed for non-expiring runtime recovery. Keep `releases.db`, stopped-process copies, and backups private with the matching callback/retention journals; do not expose raw records in tickets or logs. The API remains tenant-visible-to-tenant-only when properly authenticated.

3. **Per-tenant rate limiting adds ECDSA cost to every request.** Tokens are fully validated (secp256k1 signature verification) before bucket consumption, which adds CPU overhead per request. This is the correct trade-off: the previous design (skipping verification) allowed attackers to burn a victim's quota with forged tokens.

## Incident response

For runbook-style guidance on responding to active incidents — replay attempts, suspicious callback traffic, sustained auth failures, wedged actors — see [OPERATIONS.md](OPERATIONS.md). Security-relevant signals are flagged in the alert table there (rate-limit spikes, panic counters, callback timeouts, etc.).

### Containing a compromised backend

When a backend can no longer be trusted, set `fenced: true` on it in
providerd's config and restart providerd. A SIGTERM lets an in-flight
reconciliation sweep finish for up to half of `shutdown_timeout`. Before
starting providerd with the fence, run `placement-repair -classify` against the
stopped database. If `fence_restart_would_record` names the backend, a stop or
crash interrupted a sweep in which it reported, or may have reported, leases,
and starting with the fence records it as an unprojected reporter (below),
which holds new-lease admission until the fence ends. To avoid that, start
providerd once more without the fence, stop it after a `reconciliation
complete` log line, and check again; otherwise accept the hold. That unfenced
run trusts the backend again until it stops: providerd sends it requests and
accepts its callbacks. It is also no way out once the host is isolated at the
network, because the interrupted sweep clears only when the backend answers
both inventories. Keep the backend in the config: a fence contains it without
removing it, so its leases and placements stay accounted for. The fence lasts
until it is removed and providerd restarts again.

What the fence does:

- providerd builds the backend's client from its name alone: the client
  holds no address, HMAC key, or TLS material, and every request is refused
  before it exists. Nothing reaches the backend, and its TLS files are never
  loaded, so its certificate and key files may already be revoked or deleted.
  The backend's `hmac_secret` stays in the config, where it is checked for
  uniqueness and used only to recognize the backend's refused callbacks.
- Callbacks are refused. One that carries the backend's valid signature
  counts as `fred_api_callback_auth_failures_total{reason="fenced"}`; its key
  is never used to accept anything.
- No new lease is routed to it. A SKU that only fenced backends serve routes
  nowhere and its leases wait; they never fall back to the default backend.
- Its inventory is not read, and its silence is never evidence. Leases placed
  on it keep their placement: they are not closed, provisioned elsewhere, or
  deprovisioned. Restart, update, and restore against them answer `503`
  before anything is journaled. Closing one is parked
  (`fred_provisioner_deferred_closes_total{outcome="parked"}`) and resumes by
  reconciliation once the fence ends.
- Interrupted-sweep recovery does not wait for it. If the backend reported a
  positive in a sweep that never projected, recovery clears without it and
  the placement database records it as an unprojected reporter until it
  answers both inventories again. While it is recorded, no lease without a
  placement row is admitted, since the fenced backend may already hold one:
  new leases wait, leases with a row keep working, and `/readyz` reports
  `placement inventory waits on a fenced backend`
  (`fred_placement_unprojected_fenced_reporter{backend}`, and
  `unprojected_fenced_reporters` in `placement-repair -classify`). Retiring
  it while it is recorded marks the retirement `recordless_unproven`.

What it does not do: it does not stop the host or its workloads, and it does
not rotate the backend's key. Isolate the host at the network as well. If you
later lift the fence, first replace the backend's key with a stopped restart
(see [Secret rotation](#secrets-management)).

While any backend is fenced, these wait rather than act, and each fails
closed: topology changes, `placement-preflight`, and the inventory modes of
`placement-repair` refuse; a quarantine left by a live backend's half answer
cannot be lifted; and an admission baseline that was lost, for example by
retiring another backend or attesting a restored backup, cannot be rebuilt,
so new leases are not admitted until the fence ends. PENDING leases on the
fenced backend expire at the chain's pending timeout. A fence is a holding
state: end it by removing `fenced` or by retiring the backend (DEPLOYMENT.md,
"Retiring a backend whose storage is lost"), which closes its leases as lost.

Fencing requires a per-backend `hmac_secret` on every backend, and at least one
backend must stay unfenced.
