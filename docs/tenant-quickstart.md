# Tenant Quickstart

This guide walks through the tenant-side flow against a Fred provider: creating an authenticated bearer token, querying lease state, uploading a deployment manifest, and observing real-time events.

For the canonical API reference, see [README.md](../README.md#api-endpoints). For manifest format details, see [manifest-guide.md](manifest-guide.md). For the security model, see [SECURITY.md](../SECURITY.md).

> **Note**: This document describes the protocol. Fred does not ship a full tenant-side SDK, but it does ship `cmd/lease-token`, a dedicated CLI that mints the ADR-036 bearer token this guide uses (see [Step 1](#step-1-build-a-bearer-token)). For the signing internals, the reference implementations live at `internal/testutil/fixtures.go` (concise token-creation helpers) and `cmd/loadtest/workload.go` (load tester). When integrating in a non-Go stack, port these patterns to your wallet's signing primitives.

---

## Prerequisites

To exercise the API end-to-end you need:

1. **A wallet with a secp256k1 key** registered on the Manifest chain (the standard Cosmos keyring is fine). The wallet's bech32 address (with the chain's configured prefix, typically `manifest1...`) is the **tenant address**.
2. **An active or pending lease** on the chain that names a provider whose Fred you want to talk to. The lease has a UUID — that's the `lease_uuid`.
3. **The provider's Fred URL**, e.g. `https://fred.example-provider.com:8080`. Read the lease's `provider_uuid` from the intended chain, then query that provider's on-chain `Provider.api_url` through a trusted chain endpoint. Use that HTTPS URL with certificate verification enabled and preserve any path prefix when appending the routes below.

If the lease was created with a `meta_hash` set, the chain expects you to upload a deployment manifest before provisioning starts (see [Step 3](#step-3-upload-the-deployment-manifest)).

---

## Step 1: Build a bearer token

Every authenticated tenant request carries a base64-encoded JSON envelope as the `Authorization: Bearer <token>` header. The envelope includes the tenant address, lease UUID, timestamp, public key, and an ADR-036 signature.

### Token shape

```json
{
  "tenant": "manifest1abc...",
  "lease_uuid": "550e8400-e29b-41d4-a716-446655440000",
  "timestamp": 1735689600,
  "pub_key": "<base64-encoded-secp256k1-pubkey>",
  "signature": "<base64-encoded-ADR-036-signature>"
}
```

The whole object is then base64-encoded and used as the bearer token.

### Signed message

The signature covers the literal string:

```
{tenant}:{lease_uuid}:{unix_timestamp}
```

For example: `manifest1abc...:550e8400-e29b-41d4-a716-446655440000:1735689600`

This message is signed using **ADR-036** (Cosmos's standard for off-chain message signing), which wraps the message in a sign-doc structure before signing with secp256k1. The resulting signature is then **normalized to low-S** canonical form to prevent malleability — most secp256k1 libraries do this by default, but verify before going to production.

### Token scope

This token authenticates requests for the named lease; it does not distinguish
reading status from requesting a restart or update. A token for a `PENDING`
target also authorizes [restore](#restore--recover-a-soft-deleted-leases-data)
from an eligible retained source belonging to the same tenant and provider,
without a separate source token. Neither the operation nor its request body
is signed. The token also does not bind the chain, provider, or intended API
address. Fred authorizes requests separately, but a wallet's selected chain
does not make the token specific to that environment.

Send the token only to the intended trusted HTTPS provider API and keep it
out of logs. Use dedicated test wallets and leases in non-production
environments. The payload-upload token in Step 3 uses a separate signed
message that also binds the payload hash for `POST /data` only. Approving a
third-party wallet integration's request to sign the regular message hands
it lease access, even if it describes the request as a read or identity check.
See
[SECURITY.md § Token scope and deployment boundaries](../SECURITY.md#token-scope-and-deployment-boundaries)
for the current guarantees and limitations. These formats remain unchanged
for v0.14; stronger binding requires a coordinated future protocol upgrade.

### Validity window

| Constraint | Limit |
|---|---|
| Maximum age | 30 seconds |
| Maximum future skew | 10 seconds |

Tokens expire at their signed timestamp plus 30 seconds. A timestamp up to
10 seconds ahead is accepted, so a future-dated token can remain valid for up
to 40 seconds after first acceptance. Replay behavior depends on the endpoint;
see the canonical [Token Replay table](../SECURITY.md#token-replay-tenant-api).
Endpoints without replay checks can reuse an unexpired token. Replay-protected
endpoints require a fresh token for every HTTP attempt.

The CLI uses whole Unix seconds, and deterministic signing produces the same
token for the same tenant, lease, and timestamp. After a replay-protected
attempt, wait until the current Unix timestamp is later than the previous
token's timestamp before minting another token for that tenant and lease.
Calling the mint function again in the same second is not enough. The
`fresh_token` placeholder used below must account for this retry constraint.
Payload uploads use their separate token format and idempotency guard.

### Mint a token with the `lease-token` CLI

The fastest way to produce a real token is the bundled `cmd/lease-token` CLI. It derives your secp256k1 key from a BIP39 mnemonic at the standard Cosmos path (`m/44'/118'/0'/0/0`), ADR-036-signs the `{tenant}:{lease_uuid}:{timestamp}` message, and prints the base64 bearer token to stdout:

```bash
# The mnemonic is secret key material — pass it via $FRED_MNEMONIC (never a flag,
# which leaks via /proc and shell history) or pipe it on stdin.
TOKEN=$(FRED_MNEMONIC="<your 24-word mnemonic>" \
  go run ./cmd/lease-token -tenant manifest1abc... -lease-uuid "$LEASE_UUID")

curl -H "Authorization: Bearer $TOKEN" \
  https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/status
```

Flags: `-tenant` (your bech32 `manifest1...` address), `-lease-uuid` (the lease UUID in the request path), and optional `-timestamp` (defaults to now). The CLI verifies the derived address matches `-tenant` before signing, so a wrong mnemonic or HD path fails fast. Tokens are short-lived (max age 30s), so mint one immediately before each request.

### Reference implementation

To port the signing into a non-Go stack, `internal/testutil/fixtures.go::CreateTestToken` is a concise reference. The signing uses `internal/auth.FormatSignData` for the message and `internal/adr036.CreateSignBytes` for the ADR-036 wrapper. The authenticated load tester uses the same secp256k1/ADR-036 signing in `cmd/loadtest/workload.go::tenantSigner.token`, including the separate payload-upload message format.

---

## Step 2: Check lease status

The first call you'll typically make is `GET /v1/leases/{uuid}/status` — it's an idempotent read, so no replay protection is enforced and you can retry freely.

```bash
curl -H "Authorization: Bearer $TOKEN" \
  https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/status
```

```json
{
  "lease_uuid": "550e8400-...",
  "tenant": "manifest1abc...",
  "provider_uuid": "01234567-...",
  "state": "LEASE_STATE_PENDING",
  "requires_payload": true,
  "meta_hash_hex": "a1b2c3...",
  "payload_received": false,
  "provisioning_started": false
}
```

What to look at:

- **`state`** — the chain's lease state: `LEASE_STATE_PENDING` (waiting for provisioning), `LEASE_STATE_ACTIVE` (running), `LEASE_STATE_CLOSED`, `LEASE_STATE_REJECTED` or `LEASE_STATE_EXPIRED`. `LEASE_STATE_UNSPECIFIED` is returned when the chain has no record of the lease and the provider answered from its retained data. A state the provider does not recognize is returned as its number.
- **`requires_payload`** — if `true` and `payload_received` is `false`, you need to upload a manifest before provisioning can start.
- **`provision_status`** — present once provisioning has started (`provisioning`, `ready`, `failing`, `failed`, `restarting`, `updating`, `deprovisioning`, `retained`, `unknown`).
- **`retained_until`**, **`items`**, **`restore_hint`**, and **`partition`** — returned for retained data; `items` describes the source lease's shape, `retained_until`, when present, gives its scheduled expiry, and `partition`, when present, is its [retention partition](manifest-guide.md#retention-partitioning-aggregator-platforms). Retention depends on the provider's policy and available capacity; see [Restore](#restore--recover-a-soft-deleted-leases-data).
- **`fail_count`** + **`reason`** + **`message`** — present after failures; `reason` is a stable machine
  code (e.g. `ContainerExited`), `message` a short human summary. `fail_count` counts every failure
  over the lease's life and never decides whether the lease is closed. See [Step 6](#step-6-debug-failures)
  for the full `reason` enum and how to handle unrecognized values.
- **`terminal_budget`** — `consecutive_failures` and a `verdict` (`retry` or `exhausted`); see
  [Repeated failures](#repeated-failures-and-lease-closure).

For richer diagnostics during failures, use `GET /v1/leases/{uuid}/provision` (see [Step 6](#step-6-debug-failures)).

---

## Step 3: Upload the deployment manifest

Required only when `meta_hash` is set on the lease. The manifest is a JSON document — see [manifest-guide.md](manifest-guide.md) for the full schema and validation rules. A formal [JSON Schema](manifest-schema.json) is also available for client-side validation.

### Build a payload-specific token

Payload upload uses a **different** signed message format that binds the token to the manifest's hash:

```
manifest lease data {lease_uuid} {meta_hash_hex} {unix_timestamp}
```

The token JSON envelope adds a `meta_hash` field:

```json
{
  "tenant": "manifest1abc...",
  "lease_uuid": "550e8400-...",
  "meta_hash": "a1b2c3...",
  "timestamp": 1735689600,
  "pub_key": "<base64>",
  "signature": "<base64>"
}
```

Reference: `internal/testutil/fixtures.go::CreateTestPayloadToken`.

For `POST /data`, an ordinary access token is rejected, and the payload token's
hash binding prevents substituting a different manifest. This protection does
not apply to `POST /update`, which accepts a replacement manifest with an
ordinary token, subject to ownership, lease-state, and manifest validation.

### Send the manifest

```bash
# Compute the hash and verify it matches the on-chain meta_hash
sha256sum manifest.json | awk '{print $1}'   # should equal meta_hash_hex from /status

# Build the payload token (with meta_hash bound)
PAYLOAD_TOKEN=...

# Upload — body is the raw JSON (NOT base64-wrapped, unlike /update)
curl -X POST \
  -H "Authorization: Bearer $PAYLOAD_TOKEN" \
  -H "Content-Type: application/octet-stream" \
  --data-binary @manifest.json \
  https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/data
```

Possible responses:

| Code | Meaning |
|---|---|
| `202 Accepted` | Payload accepted, provisioning will start |
| `400 Bad Request` | The lease UUID is malformed, the lease has no `meta_hash`, or the body is empty, unreadable, larger than the provider's request size limit, or its hash doesn't match `meta_hash` |
| `401 Unauthorized` | Invalid token / signature / wrong meta_hash field |
| `403 Forbidden` | The lease belongs to another tenant or provider |
| `404 Not Found` | Lease doesn't exist or isn't `PENDING` |
| `409 Conflict` | The payload was not stored: usually one was already received for this lease, but the provider also returns `409` when it cannot store the payload |
| `429 Too Many Requests` | Rate limited; see [Rate limits](#rate-limits) |
| `500 Internal Server Error` | The provider could not read the lease from the chain, or could not hand the stored payload to provisioning (it then discards the payload, so you can retry) |
| `503 Service Unavailable` (rarely `504 Gateway Timeout`) | The request, including the body upload, did not complete within the provider's request timeout |

A `409 Conflict` usually means an earlier attempt succeeded, for example when its response was lost. Because a provider that cannot store the payload also returns `409`, confirm with [`GET /status`](#step-2-check-lease-status): `payload_received: true` means the provider holds your payload; if it is `false`, you can retry the upload.

The upload checks only the body's size and hash; it does not parse the manifest. A malformed or invalid manifest is accepted here and fails when the provider provisions the lease, which rejects the lease on chain. Since the lease's `meta_hash` fixes the manifest you can upload, check the manifest against the [JSON Schema](manifest-schema.json) before you create the lease.

---

## Step 4: Wait for the resource to come online

You have two choices:

### Polling

```bash
while true; do
  status=$(curl -s -H "Authorization: Bearer $(fresh_token)" \
    https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/status \
    | jq -r .provision_status)
  echo "$status"
  [[ "$status" == "ready" || "$status" == "failed" ]] && break
  sleep 5
done
```

(Generate a fresh token each iteration since they expire after 30s.)

### WebSocket events stream

```bash
# Use the Authorization header with clients that support it, such as wscat.
wscat -H "Authorization: Bearer $TOKEN" \
  -c "wss://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/events"
```

Browser WebSocket clients cannot set this header and may use `?token=` as a
fallback. Proxies can log the original URL before Fred strips the token, so
configure query-token redaction or suppress query strings in access logs and
traces before using that fallback. Keep authorization headers out of logs too.

Token expiry does not close an established stream. Authentication happens at
the handshake; clients must reconnect with a valid token when the connection's
separate lifetime limit is reached. See
[WebSocket authentication and lifetime](../SECURITY.md#websocket-authentication-and-lifetime)
for the limits and subscription-slot implications.

Each frame is JSON:

```json
{"lease_uuid":"550e8400-...","status":"provisioning","timestamp":"2024-01-15T10:30:00Z"}
{"lease_uuid":"550e8400-...","status":"ready","timestamp":"2024-01-15T10:30:42Z"}
```

The server sends WebSocket pings every 30 seconds; clients must respond with pong within 40 seconds. If the connection drops or you fall behind, fetch `/status` to catch up — events for slow clients are dropped.

---

## Step 5: Get connection details

Once the lease reaches `ready`:

```bash
curl -H "Authorization: Bearer $(fresh_token)" \
  https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/connection
```

The response contains the host (or FQDN if ingress is configured), per-port host bindings, and any backend-specific metadata. Multi-instance leases include an `instances` array; stack leases include a `services` map. See the [API reference](../README.md#get-lease-connection) for full shape.

> **Replay protection**: `/connection` returns sensitive endpoint details, so it does enforce one-time-use replay protection. Each call needs a fresh token; see the [same-second retry constraint](#validity-window).

---

## Step 6: Debug failures

If `provision_status` is `failed`, fetch full diagnostics:

```bash
curl -H "Authorization: Bearer $(fresh_token)" \
  https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/provision
```

```json
{
  "lease_uuid": "550e8400-...",
  "tenant": "manifest1abc...",
  "provider_uuid": "01234567-...",
  "status": "failed",
  "fail_count": 2,
  "terminal_budget": {"verdict": "retry", "consecutive_failures": 1},
  "reason": "ContainerExited",
  "message": "container exited unexpectedly"
}
```

`reason` is a stable, machine-readable failure code — a **K8s-shaped, open/add-only enum**: new
values may appear in future releases without notice, so treat any value your client doesn't
recognize as a generic failure and fall back to displaying `message`. The defined set today:

| Reason | Meaning |
|---|---|
| `ContainerExited` | A container exited unexpectedly (crash, non-zero exit, OOM kill) |
| `HealthCheckFailed` | A container's health check never passed during startup: it reported unhealthy, or was still not healthy at the startup deadline |
| `ContainerStartFailed` | The container runtime refused to start a container, which never ran (for example, its entrypoint does not exist in the image) |
| `ImagePullFailed` | The container image could not be pulled |
| `Internal` | An internal fred/backend error (not attributable to the tenant's workload) |
| `RestartFailed` | A tenant-initiated restart failed |
| `UpdateFailed` | A tenant-initiated manifest update failed (and was rolled back) |
| `RestoreFailed` | A tenant-initiated restore (redeploy from retained data) failed |
| `VolumeCleanupExhausted` | Volume cleanup on deprovision failed after exhausting all retries |
| `CleanupFailed` | Cleanup on deprovision failed (containers or volumes) |
| `BackendStorageLost` | An operator retired the lease's backend because its storage was irrecoverably lost; the lease is closed (or, if pending, rejected) on chain, and `/provision` answers `410 Gone` |
| `Unknown` | The lease is `failed` but no specific reason was recorded |

`message` is a short, human-readable summary and may be empty; it never contains host filesystem
paths or raw command/daemon output — that verbose detail is retained operator-side (diagnostics
store + structured logs, correlated by `lease_uuid`) for support requests, not exposed over the API.

For full container logs:

```bash
curl -H "Authorization: Bearer $(fresh_token)" \
  "https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/logs?tail=500"
```

`reason`/`message` and `logs` are kept for 7 days after the provision is gone (configurable by the operator). On-chain rejection messages are intentionally generic (`container exited unexpectedly`) so secrets in container logs cannot leak there — the rich diagnostics only flow through the authenticated API.

### Repeated failures and lease closure

A failed `ACTIVE` lease is re-provisioned automatically, with your volumes kept. For repeated
failures, the provider closes it on-chain (reason `workload failed repeatedly`) only after
**three or more consecutive failures of your own workload spanning at least 30 minutes**: your
container exiting on its own (any exit code, including an out-of-memory kill at your SKU's limit)
while the lease was ready, with the closing failure at least 30 minutes after the first one in the
streak. A quick burst of failures, such as during an outage, never closes the lease by itself.
`terminal_budget` shows the recorded count (`consecutive_failures`) and whether the lease will be
closed (`verdict`: `retry` or `exhausted`).

- Once the lease has stayed ready for ten minutes, its next failure, restart or update starts a
  fresh streak, and the 30 minutes are counted again from that streak's first failure. The count
  and verdict shown change only at such transitions, so a lease that has been healthy for a long
  time may still show an old count until then.
- A restart or update you request resets the count, and its outcome never counts, even if it
  fails and rolls back. A redeploy the provider starts on its own, for example after a
  custom-domain change, does not reset it.
- These never count: backend restarts, host reboots, an operator stopping or killing your
  container through Docker, a container that vanished, platform and image-admission errors.
- `fail_count` keeps counting every failure over the lease's life and never decides a close.

A separate rule still closes an `ACTIVE` lease at once: when its automatic re-provision is
refused as invalid, for example because its image is no longer allowed.

A container that crashes while it starts, before it ever becomes ready, counts the same way:
the lease reports `failed` with reason `ContainerExited`, usually within seconds, and is
re-provisioned, and a crash loop is closed by the same three-failures-over-30-minutes rule. In a
stack with several services, a service that crashes while another one is still starting fails the
deployment too. A service whose health check passed once is then treated as healthy for as long as
it runs, so a brief unhealthy report while the rest of the stack starts does not fail the
deployment. These never count, and such a lease keeps being re-provisioned, billed, until you fix
the manifest or close the lease:

- A health check that never passes reports `HealthCheckFailed`. It is reported only when the
  startup deadline is near (the provider's provision timeout, minus a minute), so a `PENDING`
  lease is usually rejected first with `callback timeout`.
- A container the runtime refuses to start, for example because its entrypoint does not exist in
  the image, reports `ContainerStartFailed`.
- A crash while the deployment itself is failing to start, for example a service that exits
  because another service was refused, or a `depends_on` dependency gated by `service_healthy`
  that crashes or reports unhealthy. It still reports `ContainerExited` (or `HealthCheckFailed`).

A `depends_on` dependency gated by `service_healthy` is checked by Docker Compose while the
deployment starts, not by the rule above: a brief unhealthy report from it still fails the
deployment, and a dependency that never becomes healthy fails it only at the provision timeout,
with an internal error.

A failure the provider cannot attribute to your container at once is settled later, and never
counts.

---

## Step 7: Restart, update, or restore

Restart and update operate on an `ACTIVE` lease whose provision is `ready` or `failed`. Restore adopts retained data from a closed, expired, or rejected source into a fresh `PENDING` lease.

### Restart — same manifest, fresh containers

```bash
MAINTENANCE_ID=$(uuidgen | tr '[:upper:]' '[:lower:]')
curl -X POST -H "Authorization: Bearer $(fresh_token)" \
  -H "Idempotency-Key: $MAINTENANCE_ID" \
  https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/restart
```

Volumes are preserved. Useful when a container is stuck or you want to re-run startup logic.

### Update — new manifest

```bash
NEW_MANIFEST_B64=$(base64 < new-manifest.json | tr -d '\n')   # portable across GNU and BSD/macOS
MAINTENANCE_ID=$(uuidgen | tr '[:upper:]' '[:lower:]')
curl -X POST -H "Authorization: Bearer $(fresh_token)" \
  -H "Idempotency-Key: $MAINTENANCE_ID" \
  -H "Content-Type: application/json" \
  -d "{\"payload\": \"$NEW_MANIFEST_B64\"}" \
  https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/update
```

The body shape is different from `/data` — the manifest is base64-encoded inside a JSON wrapper. Volumes are preserved across updates. On failure the operation rolls back to the previous containers.

`/update` re-runs the same service-name↔lease-item match as provision, so the manifest format must fit your lease shape — submitting a flat manifest for a named-item lease fails with `manifest service "app" has no matching lease item`. See [manifest-guide.md § Service Name ↔ Lease Item Matching](manifest-guide.md#service-name--lease-item-matching).

### Restore — recover a soft-deleted lease's data

Retention is optional: the Docker backend's `retain_on_close` setting defaults to **false**, so closing or expiring a lease normally destroys its managed volumes. When the provider enables retention, eligible volumes may be kept for later restore, subject to its retention policy and capacity limits. Confirm that policy before closing a lease and keep an independent backup of data you need to preserve.

Before creating a restore target, query [`GET /v1/leases/{uuid}/status`](#step-2-check-lease-status) for the source using a token for that source lease. Confirm `provision_status: "retained"`, read `items` for the required service names and quantities, and check `retained_until` when present. Restore before that scheduled expiry; the status response is a current observation, not a reservation or a guarantee that data will remain available until then.

`POST /v1/leases/{lease_uuid}/restore` adopts the retained data into a fresh `PENDING` lease belonging to the same tenant and provider. Request body: `{"from_lease_uuid": "<source lease UUID>"}`. The target must match the source's service names and quantities, though its SKU (disk tier) may differ. The call uses a fresh ADR-036 bearer token for the target lease and is replay-protected. Restore runs on the backend that holds the source data.

The source must be `CLOSED`, `EXPIRED`, or `REJECTED` with eligible retained data. Its UUID
is selected by the unsigned request body; it needs no token of its own.

```bash
# $LEASE_UUID is the NEW, freshly PENDING lease (also the token's -lease-uuid).
# from_lease_uuid is the original (now retained) lease whose data you want back.
curl -X POST -H "Authorization: Bearer $(fresh_token)" \
  -H "Content-Type: application/json" \
  -d '{"from_lease_uuid": "550e8400-e29b-41d4-a716-446655440000"}' \
  https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/restore
```

Choosing the same or a larger disk tier satisfies the tier-size check; choosing a smaller tier requires the backend to verify that the retained data fits the new `disk_mb` cap. Neither choice guarantees admission or successful provisioning: source availability, backend capacity, concurrent work, and deployment failures still matter. A refused tier reduction returns `422 Unprocessable Entity`; use the response's bounded `error` detail to select a suitable tier.

`202 Accepted` means restore has started; monitor the target's status or events until it reaches `ready` or `failed`. A non-`PENDING` or already-busy target returns `409 Conflict`. Missing retained data returns `404 Not Found`; unavailable source routing, an unavailable backend, or insufficient capacity can return `503 Service Unavailable`. A timeout or other ambiguous backend result can leave the target pending recovery, so an immediate retry may return `409`; check its status before trying again. See the [restore API reference](../README.md#restore-lease) for the complete response descriptions.

For `409` responses, the numeric `code` remains `409`; an optional `reason`
identifies conflicts known to the provider:

- `source_busy`: the source is still owned by lifecycle work, such as close. Keep the fresh target and retry later with a fresh token.
- `target_busy`: the target already has work or durable placement evidence. Preserve it and inspect its status; allow pending recovery to finish before deciding whether to retry.
- `target_not_pending`: the target's chain state is no longer `PENDING`, so restore cannot use it.

If a restore request got no answer or an error, send it again with a fresh
token. A repeat of a restore the provider's backend already accepted is
answered `202 Accepted`, not `409`, even once the target is `ACTIVE`: the
provider recognises the same target and source. Then check the target's
status as after any `202`.

A missing or unfamiliar `reason` does not justify automatically cancelling the
target. Keep its UUID and check its status before taking another action.

All three mutations require a fresh bearer token for every HTTP attempt (hence
`$(fresh_token)` rather than a stored `$TOKEN` variable), with a later timestamp
as explained in [Validity window](#validity-window). Restart and update
also require exactly one canonical UUIDv4 `Idempotency-Key`: create it once for
one logical command and reuse that same value for every retry. A new logical
restart/update needs a new UUID. Reusing one UUID for a different kind or
payload is rejected; a retry of the exact command is recovered without
repeating an already-admitted container replacement.

To see what's been deployed:

```bash
curl -H "Authorization: Bearer $(fresh_token)" \
  https://fred.example-provider.com:8080/v1/leases/$LEASE_UUID/releases
```

---

## Rate limits

| Layer | Default |
|---|---|
| Per-IP (all routes) | 10 RPS, burst 20 |
| Per-tenant | 5 RPS, burst 10 |

The per-IP layer is a single bucket shared across **all** routes, so your [restore](#restore--recover-a-soft-deleted-leases-data), update, restart, and `/data` upload calls from the same IP draw from one budget — pace bursts of one operation so they don't `429` the others. Rate-limited responses include a `Retry-After` header (seconds). Tokens are validated cryptographically **before** the per-tenant bucket is consumed, so attackers cannot burn your quota with forged tokens.

A captured, unexpired token can still consume the tenant-wide budget, even
after a replay-protected request has used it. See
[SECURITY.md § Per-Tenant](../SECURITY.md#per-tenant) for the scope of this limit.

---

## End-to-end example: pseudocode

```
# Wallet (out of scope for this guide — your existing Cosmos wallet)
keypair = LoadCosmosKey()
tenant = keypair.Address()

# Token helpers (see internal/testutil/fixtures.go for the canonical Go version)
def make_token(lease_uuid):
    timestamp = int(time.time())
    msg = f"{tenant}:{lease_uuid}:{timestamp}".encode()
    sign_doc = adr036_wrap(msg, tenant)
    sig = keypair.sign(sign_doc)            # secp256k1 + low-S
    envelope = {
        "tenant": tenant,
        "lease_uuid": lease_uuid,
        "timestamp": timestamp,
        "pub_key": base64(keypair.PubKey().Bytes()),
        "signature": base64(sig),
    }
    return base64(json.dumps(envelope))

def make_payload_token(lease_uuid, meta_hash_hex):
    timestamp = int(time.time())
    msg = f"manifest lease data {lease_uuid} {meta_hash_hex} {timestamp}".encode()
    sign_doc = adr036_wrap(msg, tenant)
    sig = keypair.sign(sign_doc)
    envelope = {
        "tenant": tenant,
        "lease_uuid": lease_uuid,
        "meta_hash": meta_hash_hex,
        "timestamp": timestamp,
        "pub_key": base64(keypair.PubKey().Bytes()),
        "signature": base64(sig),
    }
    return base64(json.dumps(envelope))

# Lifecycle
lease_uuid = "550e8400-..."
manifest = open("manifest.json", "rb").read()
meta_hash = sha256(manifest).hex()

# Upload manifest
http.post(
    f"{fred_url}/v1/leases/{lease_uuid}/data",
    headers={"Authorization": f"Bearer {make_payload_token(lease_uuid, meta_hash)}"},
    data=manifest,
)

# Wait for ready
while True:
    r = http.get(
        f"{fred_url}/v1/leases/{lease_uuid}/status",
        headers={"Authorization": f"Bearer {make_token(lease_uuid)}"},
    )
    if r.json()["provision_status"] in ("ready", "failed"):
        break
    sleep(5)

# Get connection
r = http.get(
    f"{fred_url}/v1/leases/{lease_uuid}/connection",
    headers={"Authorization": f"Bearer {make_token(lease_uuid)}"},
)
print(r.json())
```
