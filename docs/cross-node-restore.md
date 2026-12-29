# Cross-node restore under one provider

**Proposal · ENG-2307 / ENG-2308 · based on v0.15.0.** The routes, journal
extensions and Go types below are design contracts. No running installation
understands them yet. The [local restore](../README.md#restore-lease) keeps its
existing admission, quota delta, rollback and retry behavior.

A tenant can move a stopped set of volumes to a fresh lease on another XFS
backend, keeping the same service names, instance numbers and quantities.
Changing the SKU in either direction is allowed when each volume fits. A
running source can reserve the move before the tenant closes it. Both hosts
must participate. There is no live copy, shared filesystem, cross-provider
trust, or recovery from a lost disk in this version.

**Commit transfers the right to write.** Source A stops and durably excludes
every other use of its generation. Destination B prepares a private copy that
survives a crash. Only then can the provider decide once, in its placement
database, between abort and commit. After commit the tenant must recover on B,
even if B never reports Ready. A workload can write and then fail its first
health check. A's bytes would then be stale and A's old quota might be too
small. Waiting for Ready to choose the owner would lose that write.

```text
Reserve A and B before asking the tenant to close
    |
Stop A, pull into private staging on B, verify and sync
    |
Create and bind the target, fence A, prepare B
    |
Durable decision ------- abort -----> protect A, drain and discard B
    | commit                          reconcile any late target creation
    v
Durable custody on B --- receipt ---> retire only the fenced generation on A
    |
Adopt every instance and attempt activation once
    |                              |
ACTIVE and Ready                   expiry, rejection or failure
    |                              |
Hand off to normal service         protect the newest set on B
```

Abort can win at any undecided phase. After commit, recovery never follows
the abort branch. Source retirement and activation can proceed independently
once B has taken custody.

## Identity and durable records

The provider assigns one operation to an authenticated tenant's request UUID.
The key includes provider and tenant. The first transaction fixes source lease,
confirmed placement revision, source lifecycle generation, A and B (immutable
backend names and storage IDs), service/instance set, requested SKUs, frozen
resource profiles, policy version and protocol version. Store a canonical digest
of the intent. Use an ordered schema, reject duplicates and ambiguous encodings,
and compare the complete identity on reuse. Resolve profiles on the owning
hosts. B need not serve the old SKU. Reject a changed profile before reservation.

During planning, placement can read the original request of a confirmed
provision or restore under its exact source reservation. It checks both
durable rows against the cache and binds the request to the lifecycle ID,
tenant, provider, placement revision and storage identities. A consumed
callback generation can still identify the request. It cannot authorize a
callback or prove that storage was retained. Legacy inventory alone cannot
supply the request. The result is informational. Recheck it under the claims
at admission and obtain independent chain and backend evidence.

There are two write-once additions to the intent.

1. A running source has no retention row yet. Pin its exact active release,
   lifecycle and expected close first. Bind the retained generation, actual
   manifest digest, immutable source profiles and complete volume map under
   that pin when close settles. A retained source supplies these at entry.
   Advance a durable per-source fence when claiming the set. An ordinary
   retention row's `Generation` alone is insufficient. A close retry can merge
   names without advancing it. Block merges after sealing the complete set.
2. After verification, bind one target creation intent, then its transaction's
   fresh UUID, exact ordered items, operation ID and typed callback pair.
   Never retarget a command by changing its body. A new target after abort
   needs a new operation and fence.

Each command includes the operation, phase, participant identities, expected
revision and all bindings made so far. Later evidence must extend the exact
earlier prefix. Store command outcomes and terminal fences durably, including
abort before a delayed prepare arrives. Re-delivery of identical work returns
the recorded result. A different intent under the same key conflicts. Keep a
high-water mark or terminal record past data deletion so that delayed traffic
cannot recreate authority. No wall-clock timeout can replace that record.

| Owner | Durable evidence | What it excludes |
| --- | --- | --- |
| providerd placement store | Intent, unique source and target claims, immutable receipts, decision, target attempt and completion facts | Another migration, ordinary dispatch, payload admission, repair or an old inventory projection deciding either lease |
| A, under the lease actor and retention authority | Close protection, exact frozen generation, export grant, final source fence and retirement record | Competing restore, maintenance changing the source, eviction, ordinary reaping or reuse |
| B, under the allocation and volume owners | Full resource hold, private project set, transfer epoch, verified seal, local custody and activation journal | Spending capacity twice, ordinary inventory adoption, stale transfer writes and activation from an unverified set |

Serialize each local check and claim in the owning transaction. Span independent
stores with durable intent *before* the first effect, then confirm exact
postconditions before advancing. No cross-machine transaction or long-held
Go lock is assumed. Rebuild claims before accepting work at startup. An unknown
row, unavailable store, identity change or contradictory evidence fences the
affected work, preserves bytes and keeps its charges.

## Tenant and integrator contract

Proposed opt-in API under `/v1/leases/{source}/migrations/{id}`. Use the
existing authenticated tenant and exact provider/lease reads. Require fresh
replay-protected ADR-036 authorization binding the operation, verb and request
digest on mutations. The existing lease-only signature does not cover those
fields. Never take an arbitrary backend, path, quota, grant or callback URL
from the tenant. Check authorization on status and retries too.

| Request | Durable result or next action |
| --- | --- |
| `PUT` with target items | Journal intent and begin reservation. A running tenant waits for `reserved`. A retained source proceeds directly to copying once protected. |
| `POST /close-intent` | From `reserved`, persist the client's intent to close. Bind the digest of the exact signed close transaction and both host fences before acknowledging it. The client broadcasts only that transaction after confirmation. Fred never closes a customer's lease merely because a move was requested. |
| `GET` | Return phase, revision, bound lease IDs, the sealed manifest digest once verified, last verified progress, decision if known, retry advice and bounded failure reason. Only `awaiting_target` invites a creation intent. |
| `POST /target-intent` | After B's seal, register the CometBFT hash of the signed creation transaction before broadcast. Acknowledge the same intent on replay. Cancellation must now account for a possible late creation. |
| `PUT /target` with target lease UUID | Authenticate and bind one fresh deployable PENDING lease. The provider drives commit, adoption, activation and chain acknowledgment. |
| `POST /cancel` | Compete with commit at the same durable decision. A committed operation answers `409 already_committed` including the destination recovery path. A pending cancellation keeps both holds until resolved. |

`202` means accepted for processing. A repeat reads the same operation with
a fresh token. Use `400` for invalid shape or billing-only targets, `409` for
busy leases, changed intent, existing payload or stale phase, `422` for the
existing smaller-tier fit refusal, and retryable `503` for unavailable capacity
or unverified authority. Distinguish unsupported peers before close. Preserve
the [existing refusal prefix and numeric code](../README.md#restore-lease).
An asynchronous failure records the equivalent code, reason, affected service
and safe next action on the status resource. Do not leak paths, credentials or
other tenants' existence. A missing reply prompts a lookup by the original key.

A subscription integrator must durably bind an authenticated customer to the
source, one request ID and the eventual target before dispatch. A retention
partition is cooperative accounting metadata. Fred cannot distinguish end
customers who share a chain tenant. The integrator owns chain transactions,
payment authorization, refunds and routing. On an unknown close/create result,
reconcile the transaction and exact lease before submitting anything else.
Never send `/data` for a target. Require the new lease's nonempty
`meta_hash` to equal the SHA-256 of the exact manifest bytes covered by
B's seal. Return that digest to the integrator before it signs. This keeps
ordinary reconciliation from provisioning an empty workload. A's retained
release supplies those bytes. Its original lease hash can predate an update.

Switch the endpoint and finalize the plan only after exact chain ACTIVE and
destination Ready for the same generation. Reconcile each external effect by
its own idempotency key. A payment or route failure after commit calls for
retry or compensation on B. It cannot undo ownership. These are required
client behaviors. The third-party client's actual billing order, compensation
terms and tolerable outage still need confirmation in ENG-2306.

### The gap before a target UUID exists

The [existing chain client](../test/e2e/chain/tenant.go) learns the UUID from
its transaction's `lease_created` event. Persist the signed transaction and
its CometBFT transaction hash at the integrator before requesting
`/target-intent`. Send Fred only the hash, encoded as 64 lowercase hex
digits. It is the SHA-256 of the exact signed bytes submitted to the chain.
A lost reply to either operation requires lookup by that hash. Never build
a second transaction because a lease lookup returned nothing. The provider
must obtain the successful transaction result from its trusted chain reader,
check the returned bytes against the registered hash and require exactly
one matching creation event. Verify the UUID against that event and read
the lease to check provider, tenant, ordered items and sealed manifest hash.
Ambiguous or unavailable evidence keeps the operation pending. Bind the
observed UUID once, including on the cancellation path for
reconciliation only. Creating a new target cannot reset an expired deadline.

Placement can receive a concrete `chain.MigrationReader` from the bound
chain client. Its two methods read creation and pending evidence. It never
exposes the client's transaction or signing methods. The registered
chain ID must match the primary signer's configured network before
the first query, even if the node agrees with the request. A second client on
the same connection cannot consume the original observations. A restart
requires fresh reads even if the registration and deadline are unchanged.

The manager derives the read-only migration client from the same client
used for ordinary lease reads and acknowledgments. Placement stores that
concrete reader once when binding the backend runtime. Binding performs
no chain requests. A missing reader leaves ordinary operations available
and cannot issue a migration observation. Individual requests and retries
have no reader parameter.

The [placement lookup](../internal/provisioner/placement/migration_creation.go)
checks the target plan against the intent and takes the new UUID only
from the creation event. Its private observation binds the exact runtime,
transfer and creation query. Matching it requires the ordered plan again.
The lookup alone cannot prove registration by the tenant, reserve the
target, persist a binding, or establish the current lease states.
The coordinator must check the journal and both leases separately.

The internal [creation reader](../internal/chain/lease_creation.go) makes
two bounded reads from the same trusted node. It matches the transaction
result and its single creation event, then checks the raw bytes in the
block at that height on the expected chain. The event must name a fresh
UUID, the tenant, the provider, the number of ordered items and the exact
sealed manifest hash. The decoded message, a websocket event and the
caller's target UUID cannot supply this evidence. Missing or pruned data
keeps the same transaction unresolved. A conflicting response also
withholds the observation. Neither outcome permits another creation.

For each chain read, the RPCs share a five-second budget. Expiry of
that budget alone means the observation is unavailable. A caller
whose own deadline elapsed receives its deadline error. A live caller
can retry the same creation without treating a slow node as evidence
that the operation expired.

The returned identity belongs to this client and query. It records
historical inclusion only. The placement owner must still obtain fresh
lease and timing evidence before binding. No endpoint invokes this
reader or authorizes a broadcast.

The internal [pending reader](../internal/chain/lease_pending.go)
uses the creation block ID and time to check the target. It reads the
trusted tip, queries the current pending timeout and both leases at that
height, and confirms the same chain, height, block ID and time at the
end. Every billing reply needs exactly one matching height header.
A later height cannot reuse the creation block ID. Missing or
inconsistent evidence requires a complete new read. No caller
can select a historical height. An oversized block or an unavailable
index can prevent progress without releasing either hold.

Require the original tenant and provider, a terminal source by creation,
and an unacknowledged PENDING target with the exact creation timestamp,
manifest hash and item count. Freeze each ordered item, price and
timestamp before issuing the next query. The returned copies are for
comparison. Placement compares each lease to its own ordered plan. The
source must preserve its original SKUs, quantities and service names.
A later domain change does not rewrite the original backend request.
The target must match every signed item field, including its domains.
A fitting tier change may reorder services and change SKUs while preserving
every named instance. Placement still needs the sealed layout, billing
policy and exclusion under both claims before any effect.

The placement [pending inspection](../internal/provisioner/placement/migration_pending.go)
uses the historical creation to choose the target for the ordered pair
of registry claims. It reserves the original source under that pair,
repeats the creation lookup and reads both current leases. The original
request and absence of a target placement, lifecycle or maintenance claim
must survive a second local check. No store lock spans those queries.
The result contains only the observed height and cutoff. The source
reservation and both claims are released before return. A later admission
needs its own exclusion and fresh evidence.

The deadline is the earlier of the operation cutoff and creation time
plus the timeout observed at the pinned height. The owner must keep
that earlier bound on retry. Reject an unknown or excessive clock skew,
a stale observation or a budget that only just fits. Start at the later
of local time and chain time, deduct the entire elapsed read, and
reserve positive times for activation, readiness, callback,
acknowledgment and a safety margin. Neither a successful read nor a
timeout authorizes a lease mutation or a change of ownership.

An abort can win while the transaction is in flight. Return the source to
protected recovery and drain B independently. Keep tracking creation until
the integrator durably rules out submission, the exact transaction has
definitively failed with retries excluded, or the created lease is known
terminal. A deadline can expire while this is unresolved. The operation
must keep reporting pending cancellation. Positive conflicting payload or
placement evidence requires reconciliation before any chain cleanup. Fred
does not close a lease by inference from matching items or a shared tenant.

## Progress and failure rules

1. **Reserve before disruption.** Check the feature on all three parties,
   topology, eligibility, transfer limits, known fit and support for the
   manifest. Claim A's exact source against ordinary restore and maintenance.
   Reserve protected retention on A, including count, disk and partition
   budgets, independently of B's full CPU, RAM, disk and inode reservation.
   B charges every instance plus bounded scratch and transfer overhead.
   It also reserves the right to keep the target if activation fails.
   Neither a capacity snapshot nor the disk growth alone can pay for a
   second physical copy. Serialize competing admissions at each owner.
   Return `reserved` only after both hold receipts are durable. Failure
   before close leaves the service running. An already-retained generation
   must still be eligible when pinned.
2. **Stop and seal A.** A close, expiry or rejection can race preparation.
   Journal protection before a close can be authorized. Under A's command
   fence, hand the pin to the durable close intent and then to the retained
   set without an unprotected interval. Re-read the terminal chain state and
   require all writers stopped, the complete retained set and no pending
   substrate mutation. Pin even a partial close until recovery resolves it.
   Stop normal expiry, eviction, orphan deletion and local restore for that
   set, including sweeps selected before the pin. A running size check was
   advisory. Recheck every stopped volume using the frozen profiles.
3. **Pull and verify.** B allocates fresh local projects and enforces both
   limits before receiving bytes. A authorizes a read-only export to B for
   this exact stopped generation. B initiates bounded rsync over a private
   mutually authenticated stream. The provider never relays data. Close all
   transfer grants and prove writer quiescence before sealing B. Verify the
   full manifest, volume set, content, metadata and actual destination quotas.
   Sync files, directories, parent renames and the durable seal before replying.
   A crash during partial work resumes only against the identical generation
   in private staging. A crash after sealing cannot reopen a write stream.
4. **Bind late.** Only after verification, authorize target creation. This
   keeps transfer time out of PENDING. Ordinary restore already acquires
   source and target together under one registry lock. A busy pair leaves
   both inventory revisions untouched and reports the first busy UUID in
   lexical order. The issued pair keeps the roles distinct. Admission,
   dispatch join, backend binding and call entry require the same live pair.
   Before recording the attempt, the registry exchanges the initiation
   for one admission ticket. Joining and refusal compete for that same
   ticket. A join passes cleanup to the dispatch. A refusal keeps the
   target tracked through placement rollback, outside the registry lock.
   The pending reservation records which pair issued it. A lost pair
   can clean up its own pending source but cannot revoke a successor's
   reservation. Releasing the pair cannot prevent settlement of an
   existing call.
   This exclusion lasts only within one process.

   For cross-node restore, hold both lifecycle claims while verifying the
   registered transaction's creation event. Re-read both
   leases and compare the target's nonempty `meta_hash` to the sealed
   manifest digest. Check eligibility, provider, tenant, shape, sealed
   profiles, exact source fence, target absence, payload exclusion and the
   inventory barrier. Journal target exclusion before releasing the claims.
   Allow enough remaining chain time for activation, readiness, callback,
   acknowledgment and a safety margin. Use current chain time, creation time
   and the observed pending timeout. Refuse unknown or inadequate budgets.
   The close and transfer phases have independent work budgets. They do not
   extend the chain deadline or consume the normal callback timeout.
5. **Decide once.** A persists a final fence forbidding use of the old set.
   B confirms that the sealed set is bound to this target and will survive
   restarts and timeouts. Both promises last until an exact durable decision.
   Check both receipts and current target eligibility again. In one placement
   transaction compare the undecided revision, record commit, retire A as a
   restore source and install B's exact target attempt. Abort competes in
   that transaction. Dispatch neither decision before commit to disk.
   An ambiguous write requires re-reading durable authority. A cached
   `undecided` answer cannot issue abort. A chain transition can still race
   the last read. Safety never depends on an atomic chain and bbolt update.
6. **Adopt on B.** B verifies the provider's committed decision and records
   exclusive local custody before exposing the set. Transfer the reservation
   to destination ownership once. Journal each volume adoption, complete the
   set and use normal local activation machinery only after this point.
   Exclude ordinary local source handback. Recheck eligibility before launch.
   Redelivery must join the same actor operation. If the target closed,
   expired or was rejected, quiesce and retain the newest set on B under
   that terminal target. A late start failure, failed quota check, lost
   callback or failed acknowledgment cannot release B's data. Retry a safe
   restart or restore from B into a fresh lease when eligible. Keep the
   recovery allowance until an exact acceptance transfers responsibility
   to normal service or the protected data goes to an authorized successor.
7. **Retire A.** Only a matching durable B custody receipt, recorded against
   the commit, allows A to retire the exact fenced generation. Record a
   tombstone before destructive work, detach only that volume set and retry
   partial cleanup through the existing deletion accounting. Charge A until
   actual reclamation or a durable transfer to counted deletion holds.
   Never delete a volume by matching a reused name or project ID alone.

### What a reservation covers

Both hosts need a bounded recovery allowance in addition to physical
admission. It guarantees a protected place for the complete set even if
ordinary retention fills up during the move. It is a right to **keep**
already charged bytes. Never bill the same physical volume twice. Use the
source's immutable size on A and the full new quota on B, even when the
import was nearly empty. A protected move must not take an unrelated
customer's promised retention to cover failure.

The [ordinary close path](../internal/backend/docker/deprovision.go) rolls
the count window and can destroy incoming data on disk refusal. Serialize
against that path before it selects a destructive branch. An already
protected close consumes its exact reserved allowance instead. A late
refusal, crash or uncertain ledger means keep the protected set and repair
the accounting. Neither host may silently retry as an ordinary close.
Rebuild these entitlements from the durable journal before admission,
including failed and unacknowledged activations.

On B, a Ready callback alone cannot release the allowance. Under the target
claim, require exact ACTIVE and Ready evidence for the committed attempt,
then durably hand off to normal service. If a close or failure wins first,
convert directly to protected recovery. A late success cannot consume that
protection. Future closes after a successful handoff use ordinary policy.
The destination still owns the newest data.

For each host, sum live and reserved instances, retained sets, migration
stages, temporary space and unreclaimed deletion work, counting each
physical obligation once at its full bound. Check bytes and inodes
separately. Also enforce the local retention, tenant and applicable
partition budgets. Reducing a labeled customer's history from five to
three affects future eviction choices on that host. It does not free
unlabeled records, another machine's disk or a single byte still in
reaping. Never base a reservation on expected future eviction.

### Transfer contract

Use [Incus pull migration](https://linuxcontainers.org/incus/docs/main/howto/storage_move_volume/)
as the precedent for separating export and import. Use rsync on the two
deployment machines. A and B authenticate each other over the private
network. Each independently verifies a short-lived provider grant bound
to the operation, exact peer and storage identity, role, frozen manifest,
generation, instance and transfer epoch. Rotate the epoch on retry. The
grant authorizes one stream. Expiry stops new access but cannot certify
that a previous process has exited.

Only the adapters choose the executable, fixed arguments and local roots.
Connect the sender and receiver over a mutually authenticated TLS stream.
Expose no remote shell or general rsync daemon. Confine each process to
the intended data tree. Reject escapes, nested mounts and unsupported file
types. Never follow tenant symlinks outside the tree. A cannot write. B
can write only into fresh private quota-enforced staging. Keep root
`.fred-project-id` and Fred's sibling stage and deletion directories under
local control. Never transfer a source XFS project ID as authority.

Define a versioned metadata policy before enabling transfers. Verify file
bytes, relative names, symlink targets, numeric owners, modes, timestamps,
hard-link groups, sparse allocation, supported ACLs and xattrs. Refuse
unsupported metadata or unsafe privilege changes instead of silently
dropping or applying them. Validate the received tree independently against
the stopped set. Recheck actual block and inode usage on B. A successful
rsync exit alone cannot issue the seal.

The [XFS staging model](../models/quint/migration_stage.qnt) follows one
destination allocation. Put the exact transfer commitment and reserved
project ID in a private name outside managed volumes, create stages and
deletion tombstones. Sync the parent before setup. Require the local
marker, project inheritance and both exact hard quotas before writing
tenant data. A name by itself can only block reuse.

After a process restart, rebuild all project ID exclusions and sync the
parent **even when the private name is gone**. An earlier removal may
still be volatile. Also check for residual kernel usage or limits before
allocating the ID. Reconcile both possible outcomes of an ambiguous
rename under the committed decision. Reconcile a lost removal only
with a drained, aborted import. A revived project needs another kernel
usage check after removal, even if usage drained before the crash.
A power cut during receipt cannot supply the successful process exit
needed for verification. The model assumes exclusive namespace ownership
and exact identity observations. It does not prove a filesystem's crash
semantics or the correctness of the readbacks.

The [startup scan](../internal/backend/docker/volume_xfs_import.go)
reserves `.fred-xfs-import-<project-id>-<transfer-sha256>` before the
ordinary allocator can serve requests. It never walks the contents.
These entries do not appear in ordinary inventory or startup deletion.
An unaccounted entry blocks startup and explicit storage adoption. The
scan does not establish a funded booking or authorize a receiver.
During startup recovery, sync the scanned root once even if it was
empty. Read-only preflight performs no directory sync.

Use the [declared image bindings](../internal/backend/internal/volumetree/bindings.go)
on each host to identify durable trees. Two disjoint targets under
`/var` share one top-level directory. Require each intermediate and
declared directory and reject unexplained siblings. Fred's `_wp`
directory at the root is ephemeral. The destination recreates it
through the ordinary launch path. A nested tenant directory named
`_wp` remains durable. Refuse any binding that overlaps either the root
marker or Fred's writable-path directory.

Before reading file contents or attributes, take a complete
[local inventory](../internal/backend/shared/internal/worker/inventory_linux.go)
of the durable trees. The local volume and marker must still match the
storage owner's observations. Require every declared target and every
name in each hard-link group, even when one of the links is in an
ephemeral directory. A link leaving the durable set blocks inspection.
Check mount boundaries on individual files as well as directories.
The inventory accepts up to 262,144 entries and 32 MiB of relative
names in one instance. An image declaration is limited to 4,096 bytes.
Longer descendants still belong to their declared directory. The
inventory refuses the whole instance if a relative name exceeds 4,095
bytes. The comparison needs room for a terminating NUL in one Linux
pathname lookup. Never truncate or silently skip an entry. The caller
must hold the source stopped or staging private throughout both passes.

The [fidelity model](../models/quint/migration_fidelity.qnt) makes one
instance comparison precise. Match the exact set of relative names,
including a tenant's nested `.fred-project-id`. Authenticate the local
root marker on each host separately. For each hard-linked file, all
links must be present in that one volume. Match the sets of paths
sharing each inode on the two machines even when all bytes and link
counts are identical. Preserve source holes. Allocated zeros can become
holes if the logical contents still match. Bind evidence to the exact
instance, stopped generation and transfer epoch, even for identical
trees. These checks assume quiescent trees and trusted observations.
They cannot establish durability, fit or authority to activate.

The private [tree comparison](../internal/backend/shared/internal/worker/compare_linux.go)
takes separate observations of a stopped source and a received stage.
It hashes the transfer identity, binding list and ordered raw paths.
Each path names the first member of its link group in byte order. Hash
the metadata and data of that member once. Read symlink targets without
following them and reject symlink attributes. Keep hole ranges separate
so the receiver can check coverage per file without sending inode numbers.
A synthetic rsync test between two loopback XFS filesystems uses
`--acls` for POSIX ACLs and filters `--xattrs` to `user.*` so the
private XFS names stay local. It exercises these rules, including corruption
after a successful copy.

A separate [protocol fixture](../internal/backend/shared/internal/stream/rsync_integration_linux_test.go)
runs two real rsync processes over one authenticated, metered loopback
connection. Following the [Incus split between rsync and transport](https://github.com/lxc/incus/blob/main/internal/rsync/rsync.go),
use a direct sender on A and a client on B. The fixture sets a protocol
ceiling of 31 on both. B's client starts the [local helper](../internal/backend/shared/cmd/fred-rsync-bridge/main_linux.go)
with two inherited pipes. The helper checks the exact proposed
command, including the option and capability string, then discards
the entire argument list. It has no
remote execution or path lookup API. Standard streams connect it to
the client. Require distinct pipes or local stream sockets on slots
0 and 1. Only the receiver can query the domain, type and listening
state of these sockets. Slots 3 and 4 must be distinct anonymous pipes
in the correct direction. Each direction uses a 32 KiB buffer and ordinary
reads and writes. On a clean EOF from the client, close the reverse
writer while continuing to drain the sender. A selects the source and
excludes the root marker and transient workspace. The tests omit the
exclusions and xattr filters on B separately to check A’s local rules.
A missing source must fail both endpoints and reap both processes.
The fixture uses a quiet client with shared descriptors. Before enabling
a transfer, hide private entries in the sender's mount view and isolate
the client's standard streams from the protocol pipes.

The [rsync client waits for its helper](https://github.com/RsyncProject/rsync/blob/v3.2.7/main.c#L1280-L1297).
The [sender waits for the final protocol message](https://github.com/RsyncProject/rsync/blob/v3.2.7/main.c#L902-L909).
Once the sender stream ends, the helper must finish forwarding that
stream and exit without waiting for the client's pipe to close. The
[shutdown model](../models/quint/migration_bridge.qnt) checks that every
unfinished healthy state permits another event. Waiting for reverse EOF
would leave the helper waiting for a client that is waiting for the
helper. A final buffered write must also complete even if the same read
reported EOF. Only the supervisors can establish success after both
commands and the authenticated exchange finish. A stream can end
before its owner exits. The model treats normal client and sender
exits as successful. The [relay model](../models/quint/migration_relay.qnt)
checks both successful commands and the authenticated terminal exchange.
The reverse stream can outlive the helper
while the client holds a descriptor. Neither EOF proves command
success. The progress check assumes healthy commands, pipes and links
and makes no scheduling guarantee. After a client failure the helper
can exit separately. Cleanup still has to establish group emptiness.

The fixture verifies the transport and selected file properties on two
loopback XFS filesystems. Its terminal body is synthetic. It grants no
production launch, isolation or storage authority.

Before enabling a transfer, enforce the xattr policy independently of
rsync filters that a peer can change. Inspect the exact stopped tree,
reject unsupported namespaces, preserve supported POSIX ACLs separately
and drop `CAP_SYS_ADMIN` before starting the sender. Qualify the actual
client and server versions together and verify the entire worker group
has drained, including helpers and receiver descendants.

The [comparison description](../internal/backend/shared/internal/worker/description_linux.go)
encodes a version tag, the transfer and tree digests, and at most 65,536
hole ranges. A range gives the one-based ordinal in the sorted path
list, the start and the exclusive end. Count and ordinal are unsigned
32-bit values. Offsets are unsigned 64-bit values. Use big-endian
integers throughout. Require the exact length, canonical ordering and
separate nonempty holes within the total logical byte budget. Each
source range must be covered by a hole at that ordinal on B, even when
B also has holes in earlier files. No peer path, project or inode is a
filesystem instruction. Decoding produces comparison inputs only. It
cannot certify provenance, authorize adoption or recreate a local
stopped observation.

Before comparing a [received tree](../internal/backend/shared/internal/worker/received_linux.go),
exclude writers and check link closure. Use [fsync](https://man7.org/linux/man-pages/man2/fsync.2.html)
on each regular inode once, then on directories from leaves to root.
Keep this work inside the bounded transfer worker. A filesystem-wide
sync could force writes for unrelated paid leases. Never follow a link
to flush its target. The XFS owner still owes a metadata barrier for
symlink changes, durable marker and parent, project and quota checks
and confirmation that the receiver reported no writeback failure.

Compare the flushed stage to the authenticated observation from A.
Keep the actual hole map in B's local digest together with its tree
hash and exact transfer identity. Restoring allocated zeros over a
hole changes that digest even when the data hash matches. Recheck
the local root and marker inodes and the complete digest before
sealing. Re-establish the filesystem identity independently after
restart. A comparison grants no right to publish or clean up.

The [durable receipt model](../models/quint/migration_durable_receipt.qnt)
separates a successful comparison from permission to report a locally
durable volume. Require the [receiver's own file syncs](https://download.samba.org/pub/rsync/rsync.1)
as well as the independent reader's flush. The [fixed receiver arguments](../internal/backend/shared/internal/worker/rsync_linux.go)
select `--fsync` so the receiving process can report errors on its
original file descriptor. A reader that opens the file later can see
matching cached bytes without observing an earlier writeback error.
A failed writer, independent comparison or flush cannot authorize
even a private metadata update. A successful exit leaves directory
durability and the final storage inspection to the storage owner.
Keep the original directory and project marker open through the last
storage check. Match the exact attempt, setup, project and layout
before changing metadata.

A [stage sync check](../internal/backend/shared/migration_stage_sync_linux.go)
can be borrowed once during the original receiving step after the
worker comparison. Match the exact setup pin. Check the original step,
caller, deadline, journal, worker and connection on entry, during
storage work and on return. Retire all copies before releasing the
receiver. A failed check invalidates the comparison even when a caller
suppresses the error. The borrow carries no file handles and supplies
no proof of a completed filesystem operation.

The receiving adapter must return a `SyncedStage` from the same opening.
The shared owner only issues that handle after the storage callback
succeeds and all live checks pass. A copy identifies that issuance.
Rebuilding equal fields, omitting sync, or returning another opening's
handle fails. A racing sync must finish before the receiver can leave,
and its result is discarded. The storage owner remains responsible for
the actual filesystem operations.

The [XFS storage owner](../internal/backend/docker/volume_xfs_import_sync_linux.go)
keeps the delivery operation separate from the worker's read-only
inspection. Only a comparison from the original receiving step can
start the metadata barrier. It syncs the pinned marker, changes the
private staging root's modification time by one nanosecond with
[utimensat and AT_EMPTY_PATH](https://man7.org/linux/man-pages/man2/utimensat.2.html)
and checks the new value on the same descriptor. That fresh inode
transaction follows the independent tree flush. No tenant file or
symlink supplies a path for the update. The owner then syncs the root
and the containing directory on the original mount. The root stays
private under one storage owner. The timestamp read and update are
separate syscalls and cannot exclude a concurrent privileged writer.

Check the comparison, worker, session, journal, storage identity, pins
and project limits between operations and on return. A failed check or
I/O error leaves the original stage private and the booking charged.
The ordering assumption is specific to [XFS checkpoint sequencing](https://docs.kernel.org/filesystems/xfs/xfs-delayed-logging-design.html).
Directory sync forces the inode log on
[Linux 5.15](https://github.com/gregkh/linux/blob/linux-5.15.y/fs/xfs/xfs_file.c#L102-L112)
and [Linux 6.18](https://github.com/torvalds/linux/blob/v6.18/fs/xfs/xfs_file.c#L62-L72).
The model checks the order of successful operations. It assumes the
filesystem and device honor their persistence contracts.

Recheck custody, quota, file identities and storage authority after
the barrier, while both pins are live. A call already in progress may
finish after revocation. Reject further changes and discard its result.
The outer dispatch checks the worker, caller, session, journal and
original deadline. It cannot reopen those paths. It must accept the
exact issued receipt at most once. The later receipt commit separately
rechecks storage under its own borrow. A local receipt grants no
permission to activate or refund.

The [verification model](../models/quint/migration_verification.qnt)
starts when the receiver has joined. Keep the same claimed epoch, group
identity and exclusive lock. Wait for every writer to leave the group
before starting a single local reader. The reader is a separate,
bounded inspection under the original claim. It has no peer connection,
rsync role or right to restart a transfer. Closing the data connection
does not renew local authority. The rsync start grant may already have
expired when verification begins.

Reservation consumes the reader slot. It checks the original session
and caller window, the exact command and delivery, the locked worker
group, its configured device and limits, and vacancy. Preparing the
command then checks the description and the populated inode and marker.
Reject changed mode, UID, GID or a directory link count below two during
preparation. A refusal after reservation leaves the slot spent.

Creation is a separate decision. A changed booking or a device mismatch
with the storage owner can leave a prepared command. Check the current
journal owner, storage custody, directory mode and ownership, group
and deadline before starting the reader. Repeat the checks before
lending the root and accepting the result. A spent reservation alone
never authorizes a reader, root loan or comparison.

Pin the stage throughout. Populating it can change the directory's
timestamps and link count. Require the original device and inode plus
the unchanged identity and metadata of the project marker. Recheck
before creation, before lending the root and before accepting the
result. Refuse a substituted stage, wrong epoch, other paired link,
wrong loan or invalid description. Keep the reader in the same domain
through its exit. A clean wait can precede the last task leaving the
group. Require an independent observation of vacancy and the matching
result before returning a comparison. Any wait for vacancy remains
inside the original session and the exclusive claim.

This model fixes the child role to a local reader with no peer socket.
Its input must come from the original receiver's paired connection.
The [pairing model](../models/quint/migration_pair.qnt) covers admission
on that connection. The [confinement model](../models/quint/migration_confinement.qnt)
covers the preceding rsync role and the handoff to its child.

The [comparison input](../internal/backend/shared/internal/worker/verification_linux.go)
uses the exact receiver command, paired connection and loan. A foreign
receipt cannot consume it. Reserve once across copies and freeze the
authenticated bytes in a sealed file for the reader. An unavailable
volume after reservation spends that attempt. Check the original packet
commitment, directory identity, ownership, permissions and full marker
snapshot before using the populated directory's new size, link count
and timestamps. The input alone cannot start a reader or
certify the received tree.

The model treats the child and its private result channel as trusted.
It assumes the kernel keeps creation serialized with drain, and the
owner excludes outside writers while the stage is pinned. It checks
loss of the supervisor before the reader becomes visible and after it
queues a result. The claim still guards reconciliation in either case.
A restart cannot recreate a delivery from the claim. A partial,
unaccepted stage remains charged until the storage owner settles it.
The model gives no time bound for a stuck syscall.

The [result model](../models/quint/migration_result.qnt) checks the
reader's local handoff separately. Create a new pipe per reader with
`O_CLOEXEC`. Pass only the write end to this reader and close the
parent's duplicate after creation. Keep the whole record within
`PIPE_BUF` for a single atomic write. The [wire test](../internal/backend/shared/internal/worker/result_linux_test.go)
caps it at 512 bytes. Return one fixed-size message containing a version, the
stage loan and source description commitments, and the measured stage
digest. A nonblocking write must succeed in full before a clean exit.
Reading only after the child exits would deadlock with a blocking
write to a full pipe.

After a clean wait and an empty group, drain the message using
nonblocking reads. Short successful reads are allowed. Require the
exact message followed immediately by EOF. An extra byte or an open
writer with no more data invalidates the result. The model abstracts
the message into two units and tests both a single read and a split.
Rejecting a valid split read violates the model's integrity check.
The [verification model](../models/quint/migration_verification.qnt)
covers final custody, group vacancy and recovery. The
[session model](../models/quint/migration_window.qnt) covers expiry.
Neither bounds the duration of an outstanding kernel operation.

The static [stage reader](../internal/backend/shared/internal/worker/reader_linux.go)
is a trusted, disposable process with its own invocation. It runs as a
dedicated non-root identity in new PID and network namespaces. It checks
the sealed executable and requires exactly `CAP_SYS_ADMIN` for namespace
setup and trusted attributes, `CAP_DAC_OVERRIDE` for tenant permissions
and `CAP_FOWNER` for reads with `O_NOATIME`. It sets no-new-privileges
and keeps its inspection on the checked thread. This trusted code retains
broad kernel privileges. It uses no rsync bundle, shell or peer socket.

Give the reader null standard streams, the one-shot stage socket,
the sealed input, the executable and the write end of the private
[result pipe](../internal/backend/shared/internal/worker/result_linux.go).
Both invocations check XFS and the commitments to the loan and input.
The `verify` role syncs and inspects a new delivery against the sender's
authenticated description. The `recheck` role reads an existing member
without repeating the delivery sync. Its [local input](../internal/backend/shared/internal/worker/recheck_linux.go)
binds the original transfer, the active journal checksum, both inodes
and the exact local tree digest, including sparse layout. Its result
has a distinct wire tag. Neither reader accepts the other's input.

The child cannot establish that the journal or its assignment is still
current. The supervisor must check those independently, enforce the
resource and time limits through process exit, and require a clean
exit and a complete reply on the original pipe. A digest alone grants
no right to accept, publish or delete a stage.

The [local reader supervisor](../internal/backend/shared/internal/worker/recheck_supervisor_linux.go)
requires a fresh [reservation](../internal/backend/shared/internal/worker/recheck_claim_linux.go)
under the original idle lock. A persisted checkpoint alone cannot
create a process. All copies spend the same attempt before opening the
reader. The worker rechecks custody before starting the child, before
lending the directory and after a clean exit. Each call needs its own
`CheckedReaderClaim`. The owner checks the exact reservation, record,
device and group using that callback’s `ReaderAttempt`. A zero answer
or a previous answer from the same reader must fail. Retire the attempt
on return or panic. The answer alone says nothing about the journal or
storage, which the owner must also inspect. Check the exact group,
device, release, pidfd and populated directory and marker independently.
A refused loan still needs a joined child. Keep the original domain
locked until that wait finishes, including during cancellation or panic.

The local result has a separate Go type and carries no paired delivery
authority. Its owner must check it after joining the exclusive operation,
while the original caller and idle lease are live. Another borrow
invalidates that result even under the same lock. The journal and XFS
owners still owe the final storage and checkpoint checks. After losing
the supervisor, reconcile the outstanding hold under the original
vacant group and perform a fresh comparison if needed.

The private [regular file reader](../internal/backend/shared/internal/worker/content_linux.go)
compares logical bytes independently of sparse layout. Version 1 hashes
a length and ascending nonzero 4 KiB blocks with their offsets. It reads
partial boundaries and records all ranges reported as holes by
[Linux](https://man7.org/linux/man-pages/man2/lseek.2.html). Require
each such range to remain a hole on B. A filesystem can underreport
holes. Measure actual quota usage on each host separately.

The format refuses observations over 1 TiB of logical file data or
65,536 reported holes across one volume. Count each distinct file once.
These parser bounds leave room above the surveyed quota sizes. A sparse
file can exceed its quota in apparent size. A refusal must keep custody
and every reservation intact. Operational admission still needs measured
limits on verification, memory, I/O and elapsed time.

Version 1 [file and directory metadata](../internal/backend/shared/internal/worker/metadata_linux.go)
includes type, numeric UID and GID, permissions and modification time
through nanoseconds. Access, change and creation times are local.
Keep group inheritance on directories. Reject set-UID objects and
set-GID files. Compare Linux POSIX access and default directory ACLs
and `user.*` attributes as exact bytes. Reject `user.rsync.*`,
`user.overlay.*` and all other namespaces. Do not log tenant values.

[Privileged XFS listings](https://github.com/torvalds/linux/blob/v5.15/fs/xfs/xfs_xattr.c#L136-L175)
can include `trusted.SGI_ACL_FILE` and `trusted.SGI_ACL_DEFAULT` for
the [same ACLs](https://github.com/torvalds/linux/blob/v5.15/fs/xfs/xfs_acl.c#L120-L160).
Recognize each alias only on a verified XFS descriptor with the matching
POSIX name. Count both names against the budget. Read and compare the
POSIX representation alone. Refuse all other trusted attributes.

Refuse ambiguous reads, more than 256 attributes on one inode or more
than 64 MiB of names and values per walk. Full visibility is a separate
host requirement. For example, [Linux](https://man7.org/linux/man-pages/man7/xattr.7.html)
can omit trusted attributes for an unprivileged caller. The inspector
must establish that visibility before relying on a listing. Do not give
the rsync process the inspector's host privileges.

Reserve and rate-limit transfer work at **both** endpoints, including
verification, sync, retries and cleanup. Bound concurrent streams,
temporary space, disk I/O, CPU and network use. Deny new transfers when
paid-service headroom is unknown or exhausted. Drain surviving workers
before verification, retry or reclamation. Set numeric limits only after
two-host measurements under paid load. A smaller ordinary retention count
can free space, but never overrides a protection pin or funds remote disk.

### Cancellation, timeout and restart

| Observed durable state | Permitted recovery |
| --- | --- |
| Preparing or reserved, no close intent | Expiry may request abort. Record it before releasing holds. Reject a delayed prepare even if abort reached a peer first. |
| Close authorized, submission unknown | Preserve A's pin across cancellation. A current ACTIVE read cannot disprove a delayed transaction. Resolve the transaction or keep protection and request operator reconciliation. |
| Source stopped, undecided | Retry the exact transfer. On refusal or cancellation, decide abort, fence and drain transfer workers, discard only matching private staging and release B after accounting settles. Hand A directly to protected recovery. |
| Creation authorized, UUID unknown | Track the original transaction through cancellation. Reconcile any late target. Do not claim cancellation is complete or authorize a replacement while the original can land. |
| Target bound, still undecided | A terminal target or insufficient time requests abort. Reconcile or cancel the unused target on chain. Release target exclusion only after positive terminal evidence. A new attempt must acquire A's pin without an eviction gap. |
| Decision or receipt unknown | Read the same journal revision and retry exact commands. Keep claims, bytes and charges. Missing inventory, a transient error, silence and an old receipt cannot resolve an unknown decision. |
| Committed, including a lost commit response | Finish B's adoption even if activation is now impossible. Keep A fenced. Ignore every abort or expiry request for that generation. Retry cleanup separately. |
| Contradictory decisions, lost authority, restored older database or storage identity mismatch | Stop both affected paths. Require offline reconciliation of the provider and both host journals against the exact storage seals. Never recreate a decision from listings or select an older copy for convenience. |

An abort after close does not resurrect a closed lease. Offer a successor
operation from A, including an original-tier restore if capacity permits.
Carry the recovery pin until an exact successor takes it or a deliberate
authorized release transfers it to funded retention with a fresh recovery
window. Apply the same protection on B after failed activation. Bound the
number and cost of outstanding pins at admission. Alert on old pins and
unresolved decisions. A timeout is a reason to reconcile, never permission
to drop data. Recovery needs surviving durable storage, one active provider
authority, eventual communication, repeated reconciliation and a cooperative
client for chain actions. A permanent partition can block progress indefinitely.

The [temporal checks](../models/quint/README.md#conditional-progress)
cover two distinct obligations. Before transfer, an abort can revoke B's
booking even while the client owes evidence about a possible close. Keep A
protected until that uncertainty and any pinned close resolve. After a
transfer decision, keep retrying each unfinished effect across restarts.
For example, a controller can return A on abort and then repeatedly restart
after rereading the decision, leaving B's stage allocated indefinitely.
Test a restart in that window, resume with stable hosts and controller,
and check that the matching stage is eventually discarded. On commit,
retry custody acknowledgment before deleting A, even if B failed to start.
Neither path can infer completion from a timeout.

### Inventory, compatibility and rollout

Keep A's original placement for diagnostics with an explicit migration fence.
B reports private stages only through authenticated migration status. It never
advertises A's lease or publishes a normal target from a partial set. Before
any projection, re-read both fences under the placement store lock. Reject
stale listings captured before reservation or retirement. After adoption,
only the exact paired target generation at B can confirm the target. Preserve
conflicting positives for repair. A late A report cannot revive restore.
Startup, callback settlement, timeout, ordinary reconciliation, delayed local
restore, close, inventory repair and operator tools obey the same fences.

Default off. Require authenticated version and storage-identity negotiation
on both hosts, a compatible placement schema and an eligible destination.
Unsupported peers refuse the new request before close. Never reinterpret
one as a fresh provision or a local restore. Explicit local restores retain
their existing API. Disabling admission leaves recovery, cleanup and status
running. Drain or repair all operations and attest compatible durable state
before rolling binaries back. Old readers must fail closed on new authority
records. Pool exclusivity and CPU overcommit remain separate rollout decisions.

When pools are enabled, close **new** admission before changing a host's
role. Maintain the old profiles and recovery/export paths while draining.
Include held bookings, live workloads, retained sets and incomplete cleanup
in the drain check. Require complete journal and inventory evidence.
Change roles only after these obligations have settled or moved safely.
Revalidate queued requests under the new local policy before booking.
Unknown inventory blocks new work without removing existing authority.
A paid subscription price or a routing preference is never an admission
credential. A mixed stack cannot qualify for the free-only discount.

## Go boundaries for implementation and review

Extend the existing owners. These proposed method signatures show the
private calls behind a coordinator, with package-local names. HTTP handlers
submit authenticated requests and obtain read-only outcomes. No handler
constructs an effect argument or chooses an outcome.

| Sole effect owner | Proposed signature | Issuer and check at consumption |
| --- | --- | --- |
| `placement` | `(*Store).reserveMove(authorizedMove) (moveIntent, error)` | Coordinator joins exact chain observations under ordered claims. Store checks placement revision, issuer, inventory barrier and exclusion in its write. |
| `placement` | `(*Store).authorizeClose(reservedMove) (closeIntent, error)` | Coordinator supplies both hold receipts. Store rechecks the active source and exact undecided revision before authorizing one client close. |
| `shared` on A | `(*CloseSettlement).protectMove(closeProtection) (sourcePin, error)` | Local command owner joins verified command to release or eligible retention evidence. Serialize against close, claims and reap. |
| `shared` on B | `(*ResourcePool).holdMove(pricedMove) (heldMove, error)` | Allocation owner resolves complete immutable profiles and checks durable budget and generation under admission serialization before issuing a hold. |
| `docker` on A / B | `(*exporter).send(ctx context.Context, grant exportGrant) error` and `(*importer).pull(ctx context.Context, grant importGrant) error` | Each local adapter binds verified peer, role, fence, volume set and worker epoch. It alone resolves roots and starts a process. |
| `docker` on B | `(*importer).seal(drainedImport) (verifiedImport, error)` | The staging owner drains all writers, proves whole-set fit, identity and content, and syncs before publishing a receipt. |
| `placement` | `(*Store).authorizeCreation(sealedMove) (creationIntent, error)` | Coordinator verifies the seal and tenant's transaction digest. Store checks the same protected intent, absence of a prior different digest and no cancellation. |
| `placement` | `(*Store).bindMove(unclaimedTarget) (boundMove, error)` | Under ordered lifecycle claims the coordinator verifies the event for the registered hash, exact UUID, provider, tenant, items and nonempty `meta_hash` matching the sealed manifest. Store rechecks that creation intent, exclusion and exact target absence before installing the claim. |
| `shared` on A | `(*RetentionStore).fenceMove(boundSource) (fencedSource, error)` | Retention authority checks the pin, stopped manifest, target binding and current generation. Its transaction records the irrevocable promise to wait for a decision. |
| `shared` on B | `(*RestoreSettlement).prepareMove(boundImport) (preparedImport, error)` | Receiving authority joins the exact seal, transfer epoch, booking and target binding. Persist the promise before returning preparation evidence. |
| `placement` | `(*Store).commitMove(preparedMove) (committedMove, error)` and `(*Store).abortMove(abortableMove) (abortedMove, error)` | Coordinator checks authenticated preparation or cancellation evidence. Store rechecks exact undecided revision and claims in the decision transaction. No public `SetOwner`. |
| `shared` on B | `(*RestoreSettlement).adoptMove(localCommit) (ownedImport, error)` | The receiving authority validates the committed command against the local seal and ledger. The actor checks current custody again before issuing a start. |
| `shared` on B | `(*RestoreSettlement).acceptMove(servingTarget) error` | The target actor joins exact ACTIVE and Ready to committed custody. Settlement rechecks the live attempt, excludes close, records ordinary ownership and releases only that recovery allowance. |
| `shared` on A or B | `(*CloseSettlement).retainMove(protectedClose) error` | The actor binds a stopped generation to its local allowance. Settlement takes protected custody before any ordinary cap refusal or reaper can act. |
| `docker` on B | `(*activation).start(ctx context.Context, work admittedStart) error` | Actor admits only a complete owned import under the exact live target operation and close fence. |
| `docker` on B | `(*importer).discard(abortedStage) error` | The stage owner joins durable abort to a drained, unadopted stage before exact destruction. |
| `shared` on B | `(*ResourcePool).releaseMove(settledAbort) error` | The allocation owner requires local cleanup settlement and exact abort. It can release only the still-held booking, never an adopted allocation. |
| `shared` on A | `(*CloseSettlement).cancelMove(resolvedClose) error` | The source owner requires matching abort and definitive submission outcome. It transfers a stopped set to protection or releases a never-used pin. |
| `shared` on A | `(*RetentionStore).retireMove(retirement) error` | Settlement joins commit and B custody with the current fenced source, then issues only the corresponding deletion claim. |

Use domain types with unexported fields and package-private constructors.
Keep raw methods off consumer interfaces. Reuse Fred's storage IDs, lifecycle
generations, resource snapshots, operation IDs and typed transport outcomes.
A receipt, JSON row or callback is data. Decode strictly, validate against
the current authoritative transaction and mint a fresh local capability
inside the owner. Never deserialize a live capability. Distinguish absence,
refusal, unknown and success. Recovery and repair enter the same boundaries.

For example, passing a `verifiedImport` value to `activation.start` must fail
to typecheck. The actor must issue an `admittedStart` first.
A copied `admittedStart` typechecks but must produce zero starts when replayed
after close. Likewise a zero, nil, foreign or stale hold cannot spend or
release capacity. Pin the first property with a negative compilation fixture
or an architecture guard shown to catch a deliberate bypass. Test the second
by counting effects and comparing durable rows and pool totals across races,
lost replies and process restart. Characterize the current local path before
refactoring. Review type changes independently from policy changes.

The current local change is narrower. In
[`volume_xfs.go`](../internal/backend/docker/volume_xfs.go) `usageBytes`
requires an `xfsProjectQuotaRow` receiver. A raw integer cannot call it. The
[constructor guard and its violation fixtures](../internal/backend/docker/volume_delete_hold_pins_test.go)
pin provenance to `parseXfsReportRow`. At runtime a missing project, an
inode row, a zero-value row or an unrepresentable block count cannot prove
volume fit. The local downgrade gate also rejects a negative reading from
any volume manager. Its [refusal tests](../internal/backend/docker/restore_test.go)
check the retained record, renames, allocation and new provision. This does
not yet grant any cross-node authority.

## Implemented backend boundaries

The internal code below has no public endpoint or production command
issuer yet. A normal installation creates no migration records.

- [Volume fit](../internal/backend/docker/migration_fit.go) derives durable
  instances from the admitted images and frozen profiles. It checks every
  stopped volume and requires independent XFS block and inode reports for
  each receiving project. The version 2 layout digest includes B's
  complete booked sizing, with the exact inode limit paired to each SKU.
  Both hosts use those limits even when A has a different policy or B's
  configuration has changed since reservation. Fit alone grants no file
  access.
- [Source commands](../internal/migration/command.go) use the existing
  storage-bound paths and request keys. The signed body covers the
  migration identity and observed retention row. Pin and abort have
  different paths and Go types. The journal accepts only a command from
  its paired verifier within the signature lifetime.
- [Retained-source protection](../internal/backend/shared/migration_source.go)
  requires a principal-bound completed close and the exact observed row.
  A partial close, an expired first claim or a merged row fails admission.
  The source changes to `migrating` in the transaction that issues its
  fence. The protected record keeps its full disk charge and namespace.
  Ordinary expiry, reaping, orphan pruning, close retry and local restore
  cannot claim it. Cancellation keeps a stopped source protected. A new
  authenticated request can take that protection in one transaction.

- [Destination bookings](../internal/backend/shared/migration_destination.go)
  accept a separately signed request with the stopped generation, ordered
  target and policy version. B resolves [its own prices](../internal/backend/docker/resource_profiles.go)
  at admission, including scratch, block and inode limits and a bounded
  transfer allowance. Only an exact quote match can reserve. The ledger
  holds the entire second copy and checks an independent limit for
  keeping the durable bytes on failure. This allowance does not add a
  second physical charge.
- [Pool accounting](../internal/backend/shared/migration_ledger.go)
  serializes the booking with fresh provision, updates and local restore.
  The hold has no lease ID. An inventory rebuild or ordinary release
  cannot remove it. The pool projects all held instances into global and
  tenant usage and rebuilds them from frozen records before startup.
  An ambiguous commit blocks ordinary admission and routing as well.
  A fresh signed abort can refund only an untouched reservation. Neither
  a timeout nor a copied receipt can refund it.

For running sources, `internal/migration/running.go` separates four
authenticated source commands. Pin and abort refer to the same exact
active release and callback head. Arm and exclusion also bind the source
and destination fences and the SHA-256 of the signed close transaction.
The integrator stores the signed bytes and sends only their digest.
The provider may assert exclusion only after proving that transaction
cannot land and that further submission is ruled out. A cancellation
alone cannot make that assertion. These are internal command formats.
They do not expose routes, sign customer transactions or stop a service.
The [running-source model](../models/quint/migration_live.qnt) separates
the journal commits, physical renames and external close permission.

The [running hold](../internal/backend/shared/migration_running.go)
binds a non-legacy active release to a settled callback head. The host
prices the right to keep the entire durable quota from the release's
immutable profiles. Dedicated limits apply to the host, tenant and
partition, including the default partition. This does not change the
physical charge for a running lease. A retry uses the frozen allowance
even if new admissions are disabled or the configured limits shrink.

The [callback journal](../internal/backend/shared/migration_running_journal.go)
keeps the request and fence in `migration_running_requests_v1`. While the
hold is active, `migration_running_owners_v1` binds the lease to that
exact record, and the lease's permanent mutation slot carries a guard.
The ordinary mutation writer checks both in the same transaction before
changing a head or spending a receipt slot. An abort before authorization
leaves a terminal fence. An abort after authorization enters
`awaiting_exclusion` and retains the charge. Only a matching exclusion
can release it while the lease is still running. The two source journals
also reject reuse of a request ID across stopped and running operations.

The [protected close](../internal/backend/shared/migration_close.go)
consumes only the frozen active release and callback head. A lease expiry
or other ordinary projected close must also preserve this data. Admission
strengthens the retention policy for this lease even if the caller observed
retention disabled. The callback journal advances the reservation and the
close head in the same write. Cleanup-only, replacement and maintenance
mutations cannot spend this authority.

[Docker](../internal/backend/docker/migration_close.go) checks the complete
inventory and freezes the durable names before any rename. One retention
transaction creates a migrating row and a `sealing` record bound to the
running fence and close ID. The operation uses its own recovery budget,
skips eviction and refuses destructive fallback. Only positively identified
writable-path scaffolding outside the durable set may be discarded. Empty,
foreign, duplicate or unproved inventory leaves the close pending.
A retry accounts for both canonical and already retained names. A recovery
scan alone cannot shrink the cohort. Close completion requires a new
inventory with no surviving workload or canonical volumes and exactly the
retained names, attested under the current execution generation.

Release retirement may precede the permanent callback receipt across a
crash. The exact protected cohort must still exist. A missing release
cannot by itself authorize export. Cancellation after close begins records
the cancellation and keeps the allowance charged through the close.
The [stopped reservation](../internal/backend/shared/migration_stopped.go)
joins a permanent receipt to the same armed close and the exact protected
generation. The coordinator signs the close and retention fences, intent
ID and row digest through a separate authenticated command. A retry can
recover the same reservation under a fresh command. A copied local pin
expires when the store instance changes, or when the record changes
hands. Inspecting it returns a detached snapshot. No pin authorizes a
process, transfer or filesystem mutation.

Before the receipt exists, an abort marks the running journal and blocks
binding. After the receipt exists, one retention transaction arbitrates
binding versus abort. Replay a pending cancellation after close to finish
the transition to protected recovery. If expiry closed an unarmed lease,
only recovery with a fresh request is possible. Neither route reopens the
ordinary eviction window.

A new request takes a recoverable row and advances its generation in one
transaction. Every successor carries the original request key directly.
The frozen callback reservation remains charged once across all retries.
Startup checks both directions and rejects a missing or foreign allowance.
An old abort cannot change the current holder. The
[custody model](../models/quint/migration_custody.qnt) exercises two
successive replacements, lost responses and stale pins.

A [running destination booking](../internal/backend/shared/migration_running_destination.go)
requires the exact release, callback head and A's reservation fence. B
recomputes the entire target cost just as it does for an already retained
source. The same migration ID cannot switch between these two origins,
even if cancellation arrives first. Both booking types reserve 384 bytes
of journal space for the protected source and layout, plus 320 bytes per
requested instance for later verification. The running origin needs a
further 512 bytes until the stopped details are recorded. Startup rebuilds
the unused allowance from each row. The first authenticated admission or
retirement fixes the source fence, protected row and layout in that row.
On recovery B rederives the exact transfer from the booking and compares
it with the independent epoch checkpoint.
Admission also checks that the largest signed stopped statement fits both
hosts' command limits.

Once A acknowledges the protected generation, the provider signs a
separate [binding for B](../internal/migration/running_destination.go).
B joins both fences and the original request to the close transaction,
close ID, retention fence, generation and row digest. A second binding
must match in full. Neither a lost reply nor a restart can reprice the
hold. The [binding model](../models/quint/migration_binding.qnt) checks
that a refund invalidates even a copied binding. A booking with no worker
or staging remains refundable through an authenticated abort.

The [transfer commands](../internal/migration/transfer.go) identify one
volume by its one-based position in the ordered layout. A and B receive
different signed requests for the same transfer digest. The digest covers
the intent, protected generation and row, both fences, layout, volume and
attempt. The origin digest covers either the exact retained observation
before the pin or the entire stopped statement after an armed close.
A retained pin advances the observed generation once. A protected close
has already advanced to its final generation.

Each [host check](../internal/backend/shared/migration_transfer.go) reads
the current journal. A rechecks the closed lease, absence of a live
release, actual frozen profiles and service quantities. B requires its
original retained booking or a fully bound stopped receipt. For a retained
booking the provider supplies A's newer fence and protected row. A must
independently confirm them. B must freeze the pair at staging admission
and refuse a change on retry. A signed grant or either observation alone
cannot start a worker.

Each host also constructs a [local transfer plan](../internal/backend/docker/migration_plan.go).
Recompute the protected row digest, requested service order, source
profiles and exact destination quote. Derive the durable set from the
admitted images. Select an instance only if the transfer names the same
protected source and layout. A valid service quantity is an upper bound.
An image with no declared volumes contributes no durable ordinal. The
selected instance is a description. A live launch must still check the
original authorization, destination fence and current epoch.

The [multi-volume model](../models/quint/migration_prefix.qnt) checks
how B remembers progress when each grant covers one volume. Start with
the first durable instance. Advance one position only after the worker
has drained, the exact tree is durable and a comparison for that instance
and epoch succeeded. Record the result and settle the worker in one
transaction. A restart can recover only recorded members. A complete
sync, matching cached bytes or a delayed comparison cannot substitute
for that transaction. Keep the unrecorded attempt private and charged.
Prove the worker group has drained and reclaim that exact attempt
before advancing to a fresh epoch. A failed second transfer or an
unused grant preserves the verified first volume. A trusted digest for
reinspection must come from the recorded member for that attempt.

Before sealing the set, inspect every recorded member again. On abort,
check both the empty recorded prefix and the absence of physical
staging trees before refund. Separate controls lose track of an
existing tree or leave a recorded obligation after physical removal.
One schedule rechecks both recorded volumes after restart. Another
loses the second attempt after sync but before recording, then drains,
reclaims and retries it at epoch three.

The [stream model](../models/quint/migration_stream.qnt) specifies the
remaining admission and drain requirements. Check the actual layout,
peer, signature lifetime, ownership and epoch again at consumption.
Consume each attempt once per role before launching. An uncertain launch
counts as a possible surviving process. Regaining an empty in-memory
worker table after restart cannot justify a refund or a new attempt.

The [epoch model](../models/quint/migration_epoch.qnt) separates the two
hosts' replies. Start at epoch one. Before advancing by one, send
[role-specific retirement commands](../internal/migration/retire.go)
naming the full transfer to both hosts. Each host must record retirement
even if the grant never arrived. Otherwise a late grant can start a worker
after the provider has retried. If launch was possible, require independent
proof of worker absence before acknowledging retirement. A lost reply is
safe to recover by signing the same retirement request with a fresh
timestamp. A delayed retirement for an older epoch must never clear a
newer worker or count as a reply for a later attempt.

Persist both acknowledgments against the current role and transfer before
issuing another grant. An acknowledgment for a previous volume or epoch
cannot count. Retiring an import does not free its disk. Any possible
receiver writes require verified staging cleanup before a refund. The
model assumes authenticated scopes and independent worker evidence. It
checks retry and refund safety, including restart and message reordering.
The [retirement handlers](../internal/backend/shared/migration_retire.go)
record an unused epoch on each backend. They require a current source pin
or the correct kind of destination receipt. A running booking must already
be bound to a stopped cohort. These checks occur under the source lease
and command locks or B's allocation lock. The [checkpoint](../internal/backend/shared/migration_epoch.go)
belongs to the same bbolt transaction as its owner. Each role uses at
most one bounded row per owner, including after many retries. The owner
tag requires the row, and its checksum covers the role and exact owner.
On A the owner's digest covers both the protected retention and current
checkpoint. On B the live capacity ledger checks the current checksum.
These checks catch a superseded row during ordinary reads without a
scan of unrelated migrations. Startup and offline inspection also
compare the sum of the live epochs
with a separate counter. This detects a missing or individually reverted
checkpoint. A consistent rollback of the entire database is outside this
check. Never restore a stale backend snapshot into a live transfer.

Redelivering the latest retirement for the same volume changes nothing.
Issuing a later request with a different layout, protected source or
destination fence fails. Each new attempt must use the next epoch. An
abort can remove an unused checkpoint only while making its owner
permanently ineligible in the same transaction. No process can launch
through a retirement handler.

The [private peer channel](../internal/backend/shared/internal/stream/session.go) has
separate source and destination endpoints. The destination opens the
connection to a configured private IP and port. Neither a command nor an
HTTP redirect can change the address. The source accepts an existing TCP
connection on that configured address. Each endpoint needs a grant from
its own verifier before authenticating the peer. The caller must supply
connection limits, a handshake deadline and a finite session lifetime.

The [certificate policy](../internal/backend/shared/internal/stream/identity.go) uses
a dedicated trust bundle, mutual TLS 1.3 and ALPN `fred-migration/1`.
Issue one leaf per role with exactly one DNS subject alternative name.
The source uses `<storage-uuid>.export.transfer.fred.internal` and only
the server authentication extended key usage. The destination uses
`<storage-uuid>.import.transfer.fred.internal` and only client authentication.
These are certificate identities. No DNS lookup is needed. Both endpoints
use [Go's certificate verification](https://pkg.go.dev/crypto/tls#Config)
and check the exact role and identity. They disable session resumption.

After TLS, each endpoint confirms the same transfer digest with a
direction-specific MAC derived from the connection's
[TLS exporter](https://www.rfc-editor.org/rfc/rfc8446.html#section-7.5).
A confirmation from another connection cannot be replayed here. The
stream does not carry the original control-plane signature. The session
type exposes only close to consumers. Channel success grants no file
access, epoch consumption or proof that a worker exited.

[Local worker admission](../internal/backend/shared/migration_admission.go)
requires the matching session and the original grant behind it, plus
current custody. A fresh signature cannot extend an old session. Each
backend records possible worker activity before issuing a process-local
attempt receipt. At most one channel per role can reserve an epoch.
The receipt can recheck the transfer and participate in pairing. It
cannot expose a socket or launch a process. An admission may outlive
its receipt.

Closing the channel, canceling the context or reopening either database
leaves an admitted epoch busy. An old retirement cannot clear a newer
admission. Busy epochs block retries and the ordinary abort and refund
paths. Reconciliation must distinguish a launch that was impossible
from one that might have dirtied staging. The two hosts could select
different connections when the same grant arrives twice. Require both admissions on one connection before transferring
data, and keep the holds if that connection never materializes.

The [pairing model](../models/quint/migration_pair.qnt) checks two
channels carrying the same transfer. Once B holds the local import
attempt, B sends a readiness proof bound to that TLS connection. A checks
the request against its admitted connection and sends a distinct reply
for the sender. A separate TLS exporter label isolates this exchange
from the initial handshake. The distinct `ready-import` and `ready-export`
tags prevent a reflected request from passing as a reply.
Recheck local validity and allow only one process per admitted role.

A sent reply may never reach B. A can have started even if B never did.
This exchange establishes matching admissions. Neither side can infer
simultaneous starts or successful copying. A split selection, timeout or
lost reply must follow the same drain protocol as an interrupted transfer.

The [transfer lifetime model](../models/quint/migration_window.qnt)
distinguishes the short launch window from the finite lifetime of
an active stream. Check both at pairing, preparation and the single
local launch. The model covers sessions ending before, with and after
the grant. The provider signature currently lasts five
minutes. A 120 GiB volume would need about 410 MiB/s to finish in that
time, even before verification. Never increase the rate to beat a
command deadline.

At launch, bind the running operation to its original session, role,
epoch and exact worker. Only this operation can outlive the signature.
Keep the original session deadline measured from admission, including
handshake time. Do not reset it on launch, credential redelivery or
traffic. Keep all resource ceilings and recheck session liveness before
accepting a terminal result. A lost handle, cancellation or session
timeout prevents further authorization and reporting. No deadline
proves a pending syscall settled, an old task exited or a charge can
be released. The model abstracts one role, assumes a nondecreasing
clock and treats each check as an authorization point. It specifies no
deployment rates or timeouts.

The [command checks](../internal/backend/shared/internal/stream/admission.go)
use the pipe owner before process creation and the bound run before
root submission. Both require the exact command, unchanged pipe ends,
the original channel and the original live grant. A check cannot start
a process, submit a root or take over waiting for a child.

The [loader context](../internal/backend/shared/internal/stream/lifetime.go)
inherits the earlier of the caller and session deadlines. Local session
closure also cancels the returned loader context. Recheck both parents
after registration since propagating cancellation can take time. At
session expiry either cancellation or the deadline timer can win.
Releasing this context cannot close the underlying connection or free a
worker charge. Each new effect still requires its own authorization check.

The [relay model](../models/quint/migration_relay.qnt) starts after
pairing. Carry the rsync protocol in both directions, including B's
requests to A. Charge every payload before forwarding. Each direction
ends explicitly after its last output. Deliver every byte to the local
pipe before closing it, even if the peer's process exited earlier.
A transport disconnect cannot stand in for an end record.

Only A sends a terminal success notice. It requires the reverse stream
to finish, local output to end and the sender process to exit cleanly.
B must receive that notice on this connection after the forward stream
has reached B's local pipe in full and B has read its end record.
Require B's own process to exit cleanly and the local attempt to
remain live at acceptance. A failure after EOF, a lost notice or an
unwritten suffix leaves B without a successful transport observation.
Even success leaves the worker claim and the staging charge in place.
Prove drain, stable storage and content independently.

The private [record codec](../internal/backend/shared/internal/stream/frame.go)
uses a one-byte tag followed by one unsigned 64-bit big-endian number.
A to B uses tags `0x11` for data and `0x12` for end. B to A uses `0x21`
and `0x22`. Each direction must begin with a four-byte data record
containing the little-endian integer 31. The rsync
[version exchange](https://github.com/RsyncProject/rsync/blob/v3.2.7/compat.c#L557-L586)
can otherwise negotiate a lower version even with `--protocol=31`.
Gather short local pipe reads into a single record. Validate the entire
word before sending it and again before forwarding it to a child.
Reject a split or combined first record. The relay model abstracts
this prerequisite into the first data unit.

At least one more payload byte must follow. Subsequent data lengths
range from one byte to 32 KiB. Charge the version and its header too.
The end record contains the cumulative payload count for its direction
including the version and has no body. Require the exact total, successful pipe writes and a clean close
of the worker input. Leave any later records for the terminal exchange.

Require a local payload cap per direction and a shared byte rate.
Use one budget across competing routes, directions and attempts.
Copying a budget shares its tokens. Account for headers and data,
with one initial burst of at most 32 KiB plus nine bytes. This bounds
the application relay. TLS, network overhead and kernel buffers require
separate host headroom. No deployment rate has been selected.
The adapter that lends the pipes must interrupt blocked reads and
writes on cancellation.

The private [running session](../internal/backend/shared/internal/stream/run.go)
can bind only an already started process before the original grant
expires. The launcher still owes a separate check before process creation.
Each role binds once to the exact paired channel and command. Require
the exit status of that process and matching, nonzero totals from both
directions before the [terminal exchange](../internal/backend/shared/internal/stream/terminal.go).
The [supervisor](../internal/backend/shared/internal/stream/pump.go)
prepares a single pair of pipes for that exact command before launch.
The launcher must defer discarding them immediately, including on a
failed start or a refused binding. The sole owner drops the parent's
copies of the child's descriptors, joins both directions with a
successful wait and keeps all three observations private. A competing
caller cannot reap the child or interrupt a different operation.
This layer cannot start a worker or open volume data.

The [teardown model](../models/quint/migration_teardown.qnt) distinguishes
ownership of the pipes from ownership of the final report. Discarding a
started command before binding must still reap it. Once a sender starts
writing the report, a competing copy can neither interrupt the write nor
retry it after failure.

The [relay adapter](../internal/backend/shared/internal/stream/adapter.go)
keeps separate sender and receiver handles. Preparation fixes the
command, original channel and verifier. Bind the same command once after
start. Join the sender before collecting its sealed description. Defer
abandoning publication so a missing report closes the connection. A
competing copy cannot cancel a publication already in progress. Only a
successful terminal write returns a publication tied to that sender,
command and transfer. After waiting for the worker group to empty, the
sender checks the original session deadline and cancellation again.
Publication proves neither receipt nor acceptance by the destination.
A receiver can read a detached copy of the authenticated comparison input
only for the original command, link and transfer. This remains evidence
of the exchange after the connection closes. Storage verification,
drain and adoption require separate checks.

The [wiring model](../models/quint/migration_wiring.qnt) allows two
sessions to present the same loan. Check and reserve the command
under the loan lock. Check the spend before reading the standard
streams, which the winner may already be filling in. Require distinct
file handles in the fixed slots and no preexisting streams or process.
Reject stale loans and abandoned reports again after reservation.
A failed pipe setup cannot restore the reservation.

The [worker](../internal/backend/shared/internal/worker/relay_linux.go)
checks each private endpoint against the original loan before wiring
the command. The source must also present the matching report socket.
Each loan can reserve one relay. Different loans have independent locks.
First compare the fixed inheritance slots against the loan. This rejects
a foreign loan before inspecting stream or process fields that its own
lock cannot protect. After the receiver joins, validate the authenticated
description against the transfer before retaining it together with the
local loan. These checks issue comparison input only. Leave the flush
and tree scan to a separately bounded process after excluding writers.

The [backpressure model](../models/quint/migration_pressure.qnt)
checks interruption at an explicit polling turn or deadline callback.
It tracks a stalled input pump. A reachable peer that aborts while
pumping or joining sends a reset. After restoring normal close, that
peer can cancel during the terminal exchange. A FIN queued behind
unsent data can then look like a silent partition. In that case the
original session deadline interrupts the pumps. Separate witnesses
show the supervisor returning after this timeout and after a visible
hangup with output already complete. A negative control allows a queued
FIN during the pump phase. Separate controls miss the hangup while
input is blocked and after the input pump finishes. Other controls
fail to interrupt the input pump, confuse TLS end with disconnect,
ignore expiry, abandon outstanding work, restore normal close before
accepting the joined pumps or retain abortive close for a terminal write.
The model assumes no scheduling bound. It checks the requests to stop
and the conditions for returning, without promising when a kernel
operation will finish.

A child can stop reading and writing at the same time. Both pumps may
then be blocked on local pipes. During the pumps, use nonblocking
[Linux hangup polling](https://man7.org/linux/man-pages/man2/poll.2.html)
within [descriptor control](https://pkg.go.dev/syscall#RawConn) to
observe a visible disconnect without reading any TLS bytes. Use
[abortive TCP close](https://pkg.go.dev/net#TCPConn.SetLinger) in this
phase so a full receive window does not hold the close behind queued
data. Join the watcher and restore normal close before the terminal
exchange. [TLS half-close](https://pkg.go.dev/crypto/tls#Conn.CloseWrite)
leaves TCP open. A lost network path can still be silent. Keep the
original session deadline as the fallback.

On failure, interrupt both pipes and the channel, kill the exact leader
if necessary and wait for it. Descendants may still hold the volume.
Only the separate domain drain protocol can clear the worker claim.

B ends its application output after the reverse end. A rejects any
suffix there and sends tag `0x13`, two unsigned 64-bit payload counts
(A to B, then B to A), an unsigned 32-bit length and the tree description.
All integers are big-endian. Use a separate envelope of one byte to
2 MiB for the description. Authenticate the entire header and description
with HMAC-SHA-256 under a 32-byte TLS exporter key with label
`EXPORTER-Fred-Migration-Terminal-v1` and the transfer digest as context.
Charge header, body and authenticator to the shared traffic budget on
each host. Close the TLS write side after the authenticator. B must
observe the exact counts, the entire authenticated record and no suffix.
A channel ending before this record is a failed transfer. A complete
record still needs parsing and independent local verification.

The TLS implementation lives inside the custody owner's Go `internal`
boundary. Code outside `backend/shared` cannot import the package to
write a readiness message on its own. The owner must first check the
appropriate admission receipt.

[Pairing](../internal/backend/shared/migration_pair.go) first rechecks
local custody, releases the local locks during the bounded exchange and
checks custody again before returning a role-specific receipt. Copies
of a session share one attempt to exchange proofs. A pre-canceled call
or duplicate cannot disturb a live exchange. Failure after the exchange
begins closes that channel and preserves the durable admission. Neither
paired receipt can authorize process launch by itself.

Replacing the endpoints with a bundle containing both CAs permits a
staged certificate rotation. Retire the old CA after replacing both leaves.
Revoke old admissions and drain prior sessions separately. Production
listener wiring, trust distribution and firewall changes remain disabled.

### Process launch and drain

The fault case `unlockAfterInspect` retains an empty observation but
drops the lock before drain. A new launch can then race the old drain.
Separate witnesses exercise release after a rejected fork and restart
during preparation, creation or inspection. The creation cases require
both a rejected fork and a child that appears after supervisor loss.
The inspection case requires a prior start. An abort before claim is
insufficient evidence for any of those paths.

The [launch model](../models/quint/migration_launch.qnt) follows one
role in one epoch after pairing. The local host must durably spend the
right to launch exactly once, under a guard shared with reconciliation.
Recheck the receipt at that point. An admission whose launch right is
still unspent may retire atomically with its invalidation. After a launch
claim, require independent evidence that the exact worker domain has no
surviving tasks. A timeout, lost parent, empty replacement domain or exit
status from the leader cannot provide that evidence. Keep a possibly
dirty receiver charged through verified cleanup.

The [drain commands](../internal/migration/drain.go) authenticate that
request independently for each role. Ordinary retirement still refuses
an admitted attempt. A [local drain](../internal/backend/shared/migration_drain.go)
without a kernel guard can revoke only the exact unspent admission or
replay an earlier drain. The host checks the grant scope, custody and
checkpoint in one transaction, changes the phase without advancing the
epoch and invalidates even a copied paired receipt. Recovery uses the
same checks. Draining leaves the destination charged and the source
protected. A separate cancellation or handoff controls their release.

A [claimed sender](../internal/backend/shared/migration_export_drain_linux.go)
requires the exact signed export drain under a bounded caller. Reopen
the pinned source and the assigned group after a process restart.
Acquire the group before the source command lock and hold it through
the journal update. Recheck the group even on a guarded replay. A
replacement group or an unspent admission cannot establish this result.
A late cancellation can hide a committed drain. Retry the same attempt
with a fresh signature. This only settles the sender. It preserves the
source pin and cannot attest a destination receipt.

A [source export closure](../internal/backend/shared/migration_export_close_linux.go)
prevents a delayed command from starting the next epoch. First settle
the last local attempt. Then authenticate a separate command naming the
exact transfer set, volume and epoch. Under the source command lock,
check the held pin and replace only the phase of the settled checkpoint.
Keep any worker stamp and bind the new row to its owner. New grants,
advances and stale cancellations cannot overwrite the closure. A fresh
abort still preserves the original data for recovery.

An error after the transaction has staged the closed checkpoint can mean
the write committed. In that case the caller gets `ErrExportClosureUnknown`.
A rejected write or a failed replay of an existing stop returns the error
without that marker. Neither case returns a usable result on error.

After a lost reply, reacquire the pin and retry the same scope with a
live command. Compare the result with the full final transfer using
`ClosesTransfer`. The result is a historical fact about A. It cannot prove
that B received a volume or authorize a placement change, activation or
source deletion. The source and its billing record remain protected.

For Linux the intended domain is a dedicated, bounded cgroup v2. Pin its
identity in the launch claim. Place the child into that group at creation
with [CLONE_INTO_CGROUP](https://man7.org/linux/man-pages/man2/clone.2.html).
Check the entire subtree via [cgroup.events](https://www.kernel.org/doc/html/latest/admin-guide/cgroup-v2.html#un-populated-notification).
The worker must be unable to migrate out of the domain. Exclude launches
while inspecting it and committing the drain. There is a second gap if a
supervisor dies during the fork. Hold the same guard until the kernel has
either rejected the fork or made the child visible in that domain. A
process-local mutex alone cannot bridge that gap. Any uncertainty keeps
the obligation in place. The model assumes this ordering. The kernel
adapter must establish it before launch can be enabled.

The [loader admission model](../models/quint/migration_birth.qnt)
separates two decisions under the same exclusive borrow. Start the child
with a sealed copy of the locally qualified executable in the exact empty,
bounded domain. Then bind the original command to the paired connection
and recheck custody, expiry, borrow, domain identity and limits before
submitting the root. The expected group is now occupied. Require the
original live child alone, with no prior wait or transfer of ownership.
Binding checks the command and pipes against the live session. It can
succeed after the child has exited but before the parent reaps it. The
loan must still fail in that case.

A [PID list](https://docs.kernel.org/admin-guide/cgroup-v2.html#core-interface-files)
alone cannot distinguish a reused number. Reject ambiguous membership and
check the [process descriptor](https://man7.org/linux/man-pages/man2/pidfd_open.2.html)
as well. The private socket still fixes the recipient if the child dies
after the last check. Only the supervisor can wait for that child. Keep
the lock across both decisions, even on failure. Subsequent drain still
requires the entire subtree to be empty.

The [local launch guard](../internal/backend/shared/internal/worker/birth_linux.go)
retains one exclusive borrow for a single callback. A concurrent return
revokes further checks and waits for that callback before releasing
the kernel lock. Require a leaf group with no nested groups, an exact
one-line PID list after launch, matching PID information on the original
descriptor, no stop or exit status from [a non-reaping wait](https://man7.org/linux/man-pages/man2/waitid.2.html)
and no pending exit from poll. Reject a child from a different borrow.
These observations do not replace the custody check or issue a loan.

The model explores one invalidation per attempt. It combines grant and
session expiry at admission. The [confinement model](../models/quint/migration_confinement.qnt)
distinguishes them. The birth model assumes lock retention on failure.
The [launch model](../models/quint/migration_launch.qnt) covers
exclusion against drain. The birth model includes execution
after replacement of the input file, delivery after grant expiry and a
stale numeric PID before submission. It assumes a trusted administrator,
a dedicated domain with no outside movers or controller changes during
an admitted effect, effective file seals and private channel endpoints.
The checks cannot make independent kernel observations atomic.

The [confinement model](../models/quint/migration_confinement.qnt)
covers the interval between a claim and rsync. Start only a trusted
loader, already in its exact bounded domain with isolated networking.
Bind the exact child to the original paired session before lending it a
single pinned XFS root over a private [descriptor channel](https://man7.org/linux/man-pages/man7/unix.7.html).
Never ask the child to reopen a host path by name. Start with no volume
descriptor. Check the exact child, session and local endpoint before
admitting a single loan. Require both the short grant and the original
session to be live at creation, binding and submission. After making
detached clones, enter a new mount namespace with `CLONE_NEWNS` before
changing propagation or attaching mounts. Require
`MOUNT_ATTR_NOSYMFOLLOW` on the data and mask mounts.

A queued descriptor can reach its recipient after either check expires.
Even an expired grant can leave the loader holding a volume or running
under the original session. If the session expires first, the child
can still receive the queued root and execute before interruption.
The separate window model bounds success and the drain model covers
retirement. A parent abort after submission cannot retract a queued
descriptor. The loader can still receive it. In this model a refusal
ends the loader's attempt. Even a refusal or a lost acknowledgment
leaves custody outstanding until an independent drain.

Build the [disposable command](../internal/backend/shared/internal/worker/cmd/fred-rsync-loader/main_linux.go)
statically. Its private startup parameters consist of the fixed executable
slot, the local role, the predicted loan and the qualified runtime digests.
The only environment setting is `GOMAXPROCS=2`. Pass distinct anonymous
protocol pipes, a write-only null diagnostic sink, the loan socket (3),
the bundle directory (4), the executing file (5) and, on export only,
a distinct report socket (6). Reject any other inherited descriptor.
The loader checks the slots before opening its descriptor directory and
registers the loan socket with the Go poller before releasing slots 4 or 5.
Runtime descriptors marked close-on-exec are allowed above the fixed slots.
The loader allows 15 seconds to receive the loan after building the image.
Every return terminates the process without a protocol response. Only a
successful exec reaches rsync.

The [release model](../models/quint/migration_release.qnt) tracks
configuration changes while an attempt holds the worker lock. Bind a
trusted local directory, service identity, loader digest and both runtime
digests to a new [domain assignment](../internal/backend/shared/internal/worker/release_linux.go).
Keep the directory open read-only with `FD_CLOEXEC` set. Rotation creates
another assignment even when the cgroup and its journal stamp stay the
same. Stop admission and drain all `WithIdle` calls for every assignment
sharing the file before closing it. Each claim keeps its original handle.
Binding verifies the reference. Preparing the loader can still fail when
duplicating the mount or verifying the runtime, spending the birth slot.
An unconfigured domain remains usable for cleanup.

The sender takes its installation from the original claim. The receiver
and its comparison reader must use the same rule. A role-specific runtime
still has to match the qualified bytes on this kernel. No peer, request
or on-disk observation can set the expected digest.

The [parent command](../internal/backend/shared/internal/worker/command_linux.go)
reserves a single preparation attempt on the live borrow. Require a finite
deadline and the exact local peer, XFS device, root and marker. Use the
pinned release directory for both the static loader and its `runtime`
subdirectory. Require a dedicated non-root UID and GID. Keep the command
private, with a fixed child cgroup, PID and network namespaces, a pidfd
request and a parent-death signal. A preparation failure closes the
private sockets and all descriptors intended for inheritance. No volume
descriptor goes into the command.

A [launch claim](../internal/backend/shared/internal/worker/claim_linux.go)
retains the original open lock. At the first custody check, bind every
copy to the exact command whose creation attempt was spent. Keep this
binding even if the fork fails. Each later check must see that command
on the same live borrow, peer and device. The [attempt model](../models/quint/migration_attempt.qnt)
covers two successive borrows, including a new opening of the same
group with an identical journal stamp. Checking custody alone proves
neither group emptiness nor the identity of a running child.

The [creation model](../models/quint/migration_spawn.qnt) follows the
numeric cgroup descriptor from preparation to kernel use. For both
the loader and verification reader, match the recorded command, the
cgroup placement option, the current lock descriptor and the pidfd
output slot. Hold the lease mutex from the final vacancy check through
the return from process creation. A copied callback cannot close the
descriptor and reuse its number for a different group during that
interval. No journal or storage lookup runs under this mutex. Release
it before submission, relay or wait.

The [launch sequence](../internal/backend/shared/internal/worker/launch_linux.go)
keeps a private command with its own unbound pipe receipt. Recheck the
role-specific claim, XFS anchors, cgroup limits and original signed
grant before creation. Close the parent's copies of the inherited
extra files as soon as the start attempt returns. The stream owner
keeps the standard input and output handles until supervision or
discard closes the child ends. Only a bound worker can submit a root.
Repeat those checks with the observed sole child and its pidfd before
submission.
Keep the creating thread locked until the stream has reaped the child.
Linux delivers the [parent-death signal](https://man7.org/linux/man-pages/man2/PR_SET_PDEATHSIG.2const.html)
on loss of the creating thread. A crash can precede arming that signal.
Still require the independent domain drain after a crash or uncertainty.

After a clean join, allow at most one second inside the original
deadline for a departing task to disappear from the group. Repeat
only the occupancy check. Revalidate the same domain on every probe.
A timeout, changed identity or ambiguous observation refuses the
handoff and leaves the claim charged.

The [inspection supervisor](../internal/backend/shared/internal/worker/handoff_linux.go)
holds the same exclusive borrow and creating thread across both
children. Reserve the reader once against the exact joined receiver.
Check custody before creation, before submitting the populated root
and again after a successful wait and an exact result. Check the
original local session synchronously as well as the caller deadline
at each decision. Detached report bytes can outlive that session.
They cannot extend the window. Recheck the loaned snapshot and an
empty group before returning the transfer-bound comparison.

The paired integration fixture exercises both roles over loopback TLS
using two XFS filesystems and two worker groups. It substitutes a local
claim checker for the durable journal read. It compares the reported
facts with a second independent inspection. No storage adoption follows.

The checks inside this process cannot establish trust in its own code.
The parent must qualify and pin the executable before starting it, bind
the child, enforce a lifetime through exit and keep the volume inaccessible
until the last admission check. The backend has no enabled launcher.

The [executable check](../internal/backend/shared/internal/worker/executable_linux.go)
takes the loader's SHA-256 from local release configuration. Open the fixed
entry `loader` in the pinned installation directory. Both objects must be
root owned and deny group and other writes. Require a single-link regular
file of at most 64 MiB, without set-ID bits. Copy to a private memory
file, seal writes and size, then hash the actual sealed bytes. Parse only
the qualified copy. Require a static amd64 ELF executable with no interpreter
or dynamic segment and an entry in executable file data. Each loadable
segment’s file range must fit both the sealed copy and its declared
memory size.

Enable execution on the verified copy, finish sealing and reopen it
read-only for inheritance. Use [explicit executable memory files](https://docs.kernel.org/userspace-api/mfd_noexec.html)
where supported. Only an unrecognized flag (`EINVAL`) permits the older
Linux 5.15 creation call. An execution policy denial stops the attempt.
The supervisor must budget the separate sealed loader and the child's
private runtime for every concurrent attempt.

The private [root channel](../internal/backend/shared/internal/worker/loan_linux.go)
uses a connected Unix sequence-packet pair with no listener. Prepare
the canonical message and fix its digest before spawn. Pass only the
loader's endpoint. The sender must still check the original grant,
custody, domain and project at the point of use. It rechecks the
directory and marker observations before a single nonblocking
submission. Only a matching expectation can spend this attempt.
All copies share that spend even on failure. A foreign expectation
cannot close the original owner's socket. The owner must always
abandon an unused loan. Retry only an interrupted syscall with no
transfer and bound each burst of retries.

Require one descriptor with close-on-exec, the expected role, the
exact committed message, valid transfer and sorted volume targets.
Compare the directory and marker again on receipt. Refuse truncated or
extra rights and close any descriptors installed by the kernel. The
132 KiB bound covers the 32 KiB canonical transfer, up to 96 KiB of
JSON-escaped targets and 4 KiB of framing and local metadata. Check
the private send buffer against the [Linux size limit](https://github.com/torvalds/linux/blob/v6.18/net/unix/af_unix.c#L2022-L2025)
before starting a child. Increase it locally if needed, without changing
host limits. No host path crosses this channel. A digest alone authorizes nothing. The codec neither creates
a process nor verifies the XFS project, mount policy or grant itself.

The [report reservation model](../models/quint/migration_report_admission.qnt)
lets two commands race copies of one pending source loan. Only one can
reserve the report. Check the loan again after reserving and before
allocating the socket pair. Submission may start while the allocation
is in progress. A failed allocation consumes the reservation, and
abandoning the loan cannot produce a submission receipt.

The low-level receipt identifies the loan alone. A test may race that
operation with allocation. The launcher has a stricter order. It must
first obtain the inbox and wire its endpoints into the private command.
In production, submit a sender loan only through the bound launcher's
`holdsClaim` check on the exact command, loan and inbox. On collection,
require the original command and the submission receipt for the same
loan. The model checks substitution at each boundary separately.

The [inspection report model](../models/quint/migration_report.qnt)
covers a different direction. Before pivoting, the trusted sender
inspects its stopped source and produces a bounded comparison
description. The supervisor is responsible for relaying the two data
streams. With collection delayed until both pumps finish, a blocking
write of a large report to an unread pipe could prevent exec and
leave both pumps waiting for a child that cannot start.

Use a dedicated local channel for this one child. Queue one sealed
file descriptor with the original loan commitment in a single
nonblocking packet. A full queue aborts setup. The model distinguishes
a producer that retained write access from an unsealed replacement at
collection. It also checks for a trailing zero-byte packet that carries
a file descriptor. Close the channel
before exec. The supervisor can collect after both pumps and a
successful wait. Require the original command, loan and epoch. Accept
exactly one descriptor and an intact packet with no truncation of
data or rights. Use nonblocking receives and require immediate EOF
after the packet. Refuse another packet or a writer still present.

Check all four seals (`F_SEAL_SEAL`, `F_SEAL_WRITE`, `F_SEAL_SHRINK`
and `F_SEAL_GROW`) before trusting size. Require an anonymous regular file
on tmpfs with zero links and mode `0400`. A mode change cannot revoke
an existing writer. Require the write seal regardless of the descriptor
access mode. Bound the size from the header through `maxDescription`.
Read the exact canonical bytes at offset zero,
independent of any file offset shared with the loader.

An earlier queue submission cannot turn a
failed exec, disconnect or partial transfer into success. A report
permits neither adoption nor activation. A terminal notice carries
only comparison input to the receiver.

The model treats the loader as trusted and the file seals as
effective. It challenges those assumptions with a retained writer,
a substituted report and a blocked producer. It checks this particular
circular wait and the safety of emitting the terminal notice. It
makes no general progress guarantee for the network or filesystem.

The [local report channel](../internal/backend/shared/internal/worker/report_linux.go)
belongs to one pending source loan and one command. The loader creates
a private memory file, writes the complete description, removes execute
and write permissions and seals writes, growth, shrinkage and further
sealing. It sends just one descriptor and the loan commitment over an
unnamed Unix sequence-packet pair. Only a successful submission of
that exact volume can yield a receipt for collection.

The wait owner checks the command and successful exit, consumes the
inbox once and requires full hangup. A write-side shutdown alone is
insufficient. An empty sequence packet can look like EOF even with
more packets queued. For the final nonblocking receive only, enable
`SO_PASSCRED` without a control buffer. Reject control truncation,
which distinguishes that empty packet from EOF on Linux.
Check the seals before trusting the size. Read at offset zero regardless
of the sender's seek position. Parse the entire bounded description
against the exact transfer. The supervisor still owes both successful
pumps before publishing it. The channel alone cannot certify a relay.

[Inspect the accepted root](../internal/backend/shared/internal/worker/inspection_linux.go)
on the loader thread before mounting it. Check XFS and the root identity
again. For the stopped source, require a complete inventory and submission
on the loan's report channel. For the destination, reopen the directory at
offset zero. Require a private mode-0700 stage with two directory links
and exactly the expected marker inode. Admission spends the inspection
attempt even on failure. Only the inspected loan can enter the mount step.

The [mount loader](../internal/backend/shared/internal/worker/mount_linux.go)
requires PID 1 in a fresh PID namespace with the parent’s procfs still
visible. Compare the child PID with the [PID visible in that procfs](https://man7.org/linux/man-pages/man7/pid_namespaces.7.html)
through `/proc/self`. This avoids requiring access to the host init
process. Reserve entry once across the process, including failed attempts.
Check namespace devices as well as inode numbers. The loader
[locks the OS thread](https://pkg.go.dev/runtime#LockOSThread)
for the rest of the process. Require new network, IPC and UTS
namespace inodes on the original namespace device after isolation.
The accepted loan belongs to that thread. A copy cannot substitute another
role or root. Even failure spends the mount attempt after admission.

[Clone](https://man7.org/linux/man-pages/man2/open_tree.2.html) just
the pinned XFS root without submounts. Make a detached copy while
the descriptor still refers to a mount in the current namespace, as
required by [Linux 5.15](https://github.com/torvalds/linux/blob/v5.15/fs/namespace.c#L2216-L2237).
The private runtime starts detached. Attach it directly. A second
clone of that detached mount failed on the 5.15 test kernel.
[Restrict](https://man7.org/linux/man-pages/man2/mount_setattr.2.html)
the data mount against symlink traversal, device use, privilege changes
and code execution. Check the detached mount flags, including the
[Linux symlink restriction](https://github.com/torvalds/linux/blob/v5.15/include/linux/statfs.h#L42),
before attachment. Make the source read-only. Only the destination
stage can be writable. [Unshare](https://man7.org/linux/man-pages/man2/unshare.2.html)
the mount namespace and verify the new identity. Make propagation
private recursively with `MS_REC | MS_PRIVATE` on `/` before attaching
anything, including beneath an existing submount. Cover the project marker
and any source workspace with empty read-only mounts. Reject a
workspace on the stage. Pivot into the read-only runtime with its one
data view and [detach the old root](https://man7.org/linux/man-pages/man2/pivot_root.2.html).

The resulting view is still privileged. Keep secrets and host controls
out of the qualified runtime. The loader must terminate on any error.
No launch path is enabled.
Close [inherited descriptors](https://man7.org/linux/man-pages/man2/close_range.2.html)
other than the protocol pipes and explicitly intended standard streams
before exec. Drop administrative capabilities and require
[no new privileges](https://man7.org/linux/man-pages/man2/PR_SET_NO_NEW_PRIVS.2const.html).

The [exec model](../models/quint/migration_exec.qnt) follows the
calling thread across an ordinary executable and the receiver’s local
helper. Require a non-root identity, a fixed role, a syscall filter,
no new privileges and the exact filesystem rights. Reducing only the
effective set leaves [ambient capabilities](https://man7.org/linux/man-pages/man7/capabilities.7.html)
that can return at exec. The sender reads a read-only volume. The
receiver additionally needs to restore numeric owners, change modes
and preserve directory group inheritance within the private stage.

The loader starts under a dedicated credential. Refuse any discrepancy
across the real, effective, saved or filesystem IDs and any extra groups.
The model starts at this readback, after the launcher has installed
the credential. Check permitted, effective, inheritable and ambient
sets. The [bounding set](https://man7.org/linux/man-pages/man7/capabilities.7.html)
may still include administrative rights. Only ordinary, qualified
executables on a set-ID-disabled mount may run. The loader has no
`CAP_SETPCAP` to reconfigure the bounding set or securebits. Keep that
privilege out of the loader. The filter requires [no new privileges
or administrative authority](https://man7.org/linux/man-pages/man2/seccomp.2.html).
The model checks both exec boundaries, including entry to the trusted
helper with the receiver's rights. It makes no claim that the helper
subsequently drops those rights. Each fault changes one assumption.
The root-ID cases retain the no-new-privileges lock, so they test
identity rejection independently of the bounding set. The model does
not combine a root ID with removal of that lock.

The [credential check](../internal/backend/shared/internal/worker/credentials_linux.go)
requires matching real, effective, saved and filesystem IDs and no
supplementary groups.
Both roles require exactly the same five capabilities to build the
private image. The loader checks `CAP_SYS_ADMIN`, `CAP_DAC_OVERRIDE`,
`CAP_CHOWN`, `CAP_FOWNER` and `CAP_FSETID` before construction. Both
roles enter rsync without `CAP_SYS_ADMIN` or `CAP_SETFCAP`, including
on the destination. The sender retains only `CAP_DAC_OVERRIDE` on its
read-only view. The receiver additionally retains `CAP_CHOWN`,
`CAP_FOWNER` and `CAP_FSETID` for the private stage. This last right
allows restoring directories with group inheritance. The separate
metadata policy still refuses set-ID files before transfer and before
acceptance. A host lacking these rights cannot launch the receiver.

Set no-new-privileges and lower the permitted, inheritable and
effective sets on the locked thread. Read back both capability words,
the required ambient bits and the privilege lock. Linux keeps ambient
rights within both the permitted and inheritable sets. Checking those
sets exactly excludes any other ambient bits. The resulting value
cannot authorize a process start. Abort the entire loader on failure.

The handles in this model are those inherited from the loader. They
exclude new pipes between rsync and its local helper. A close-on-exec
sweep on a shared descriptor table can miss a concurrent open.
[Unshare the table](https://man7.org/linux/man-pages/man2/close_range.2.html)
on the locked thread before sweeping it, even within a single syscall.
Inspect and redirect the protocol streams only on the private table.
The [descriptor check](../internal/backend/shared/internal/worker/descriptors_linux.go)
checks for distinct anonymous blocking pipes, the expected access
modes, and a write-only `/dev/null` for diagnostics. The trusted
[relay](../internal/backend/shared/internal/stream/pump.go) creates both
pipes locally with `os.Pipe` and controls their other ends. The read end
cannot reveal packet mode on the write end. A short read in packet
mode can discard data. Never substitute an externally supplied pipe.
Require the original loan and runtime slots to be vacant. Mark all slots above standard error close-on-exec
in the same operation that makes the table private.

The sender keeps protocol input and output as standard streams. On
the receiver, copy them to slots 3 and 4 for the fixed helper and
redirect all standard streams to the write-only null sink. Reading
slot 0 fails with `EBADF`. Neither the client nor its fixed helper may
require standard input. Qualify each release using this layout. Recheck the
original pipe identities and direction before use. Sealing only
prepares the table for exec. The loader must remain trusted until
then. The stream is still off limits to the loader.

The [syscall filter](../internal/backend/shared/internal/worker/filter_linux.go)
is installed only on that thread after sealing. The
[Linux x86-64 policy](../internal/backend/shared/internal/worker/filter_linux_amd64.go)
checks the [audit architecture and syscall ABI](https://man7.org/linux/man-pages/man2/seccomp.2.html)
and denies unlisted calls. Other architectures refuse setup. Deny
new namespaces, access to other processes’ memory, device controls,
credential changes and network sockets. Resource limit queries require
a null proposed limit. Check both words of the pointer and the full
ambient capability selector. The receiver can create a
local stream pair for its helper. Only the receiver needs the metadata
mutation calls. The private mounts remain responsible for the path
boundary, including write access through ordinary open calls.

Verify the filter installation and read the resulting mode on the
same thread. The mode alone cannot identify which filter was installed.
The [kernel inherits the filter](https://docs.kernel.org/userspace-api/seccomp_filter.html)
across process creation and exec. The [fixed exec path](../internal/backend/shared/internal/worker/rsync_linux.go)
replaces the loader on this same thread. The accepted volume selects
the role. Pass only the C locale and a two-thread Go scheduler setting
for the helper. A failed exec consumes the attempt and requires
immediate process exit. There is no alternate executable.

Both roles cap rsync at protocol 31 and exclude the two private root
names. The supervised relay enforces the exact version. The fixed
sender option string and the bridge's expected client request must
agree on capabilities. Requalify changes to either binary or flag set.
The non-root receiver uses `--super` to restore numeric ownership
with its ambient capabilities. The syscall filter allows directory-relative
extended attribute reads for both roles, plus writes and removals for the
receiver. This includes ACLs. The filter cannot inspect attribute names.
The kernel enforces access according to the reduced credentials. In particular,
the worker lacks `CAP_SYS_ADMIN` for `trusted.*`, but readable attributes
outside `user.*` can still be visible. The rsync filters select what to copy.
`hidePrivate` masks the actual private entries independently of the peer.
A successful exit still requires a separate content, metadata and
sparse-range comparison.

Qualify the kernel, binary and library combination together. The
[confined transfer fixture](../internal/backend/shared/internal/worker/rsync_integration_linux_test.go)
uses separate namespaces and XFS filesystems with direct pipes between
them. Guest tests passed with rsync 3.2.8 on Linux 5.15 and 3.5.2 on
6.18, including cross-version transfers both ways on 6.18. The same
3.5.2 receiver build with libacl 2.4.0 on 5.15 failed ACL operations
with `EBADF` and exited 23. That combination is unqualified. Keep the
stage charged and refuse success on any such error. Do not expose a
host procfs, weaken isolation or drop ACL preservation to retry.

The test parent computes its own expected digest for a fixture.
Production still needs a trusted, independently qualified digest,
resource limits and authorization before making a live volume available.

The [runtime model](../models/quint/migration_runtime.qnt) refines the
trusted runtime assumption. A local operator qualifies a particular
kernel, role and set of binaries. Only trusted local configuration
can supply the expected digest. The model treats that digest as
collision free. Provisioning can replace files during an attempt,
including one library between two otherwise successful reads.

Both roles qualify rsync, its local bridge, the dynamic linker and
the libraries. Model the libraries by one representative file. Only
single-link regular files with safe ownership and mode can enter the
copy. Reject links, unsafe modes and oversized inputs. The digest binds
each input name, size and the bytes actually copied. Destination paths,
file types, ownership and modes are fixed by trusted loader code. No
input can choose them.

Build on a fresh, private filesystem. A read-only mount alone says
nothing about a previously acquired writer. Close each writer, verify
the entire image and check the read-only, `nodev` and `nosuid` restrictions
before execution. Keep the image inaccessible to other writers from
the beginning. Rotation after freezing leaves this attempt on the
qualified version. The model exercises a late write after a leaked
handle or premature exposure, plus refusal during construction, sealing
or execution. A separate fault closes an escaped writer between the
digest check and sealing. Require witnesses of a write on the sealed,
read-only image itself when a writer escapes or the draft is exposed.
Check both explicit refusal and digest mismatch for fallback to host
binaries.

The [runtime builder](../internal/backend/shared/internal/worker/runtime_linux.go)
uses one detached tmpfs per loader, with at most 64 input files and
64 MiB of file data, charging each file in whole pages. Budget this
memory and filesystem overhead in the transfer cgroup before launch. Refuse a bundle that is not a flat, root-owned directory or
allows group or world writes. Require single-link regular files owned
by root, without set-ID or group or world write bits. On Linux amd64,
require `rsync`, `bridge`, `ld-linux-x86-64.so.2` and `libc.so.6`.
Only additional versioned library names in the permitted alphabet
can enter the copy. Create directories, masks, ownership and modes
locally. Set modes after ownership changes even under a restrictive
service umask. Recheck mount restrictions on the detached root before
attachment. Inherit no executable metadata from the bundle.

For qualification, hash the following bytes with SHA-256. Numbers
are unsigned 64-bit big endian. Each field is its byte length as
a number followed by exactly those bytes.

1. Start with the literal `fred/rsync-runtime/v1` and one NUL byte.
2. Append fields for `amd64` and the kernel release reported by
   `uname`, excluding its terminating NUL.
3. Append the numeric role (1 for sender or 2 for receiver) and
   the number of files.
4. In ascending byte order of basename, append two fields per
   entry, its basename and its complete contents.

The expected digest is independent of the supplied directory.
A mismatch spends this loader's single build attempt. Only a
successfully frozen image for the same thread and role permits
the loader to accept the volume or mount it. The
[qualification tests](../internal/backend/shared/internal/worker/runtime_integration_linux_test.go)
exercise replacement before and after the copy without lending a
volume to any of the test loaders.

The confinement model treats the runtime, loader and host configuration as trusted.
It tracks device and set-ID restrictions across all mounts and
execution and symlink restrictions on the data and private masks.
Each flag denotes coverage of every applicable mount. Runtime and
mask writability and the no-new-privileges lock are checked separately.
It abstracts the effects of successful kernel calls. It cannot prove
the kernel policy, implementation or availability on a given host.
[Systemd namespace restrictions](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html#RestrictNamespaces=)
can prevent this setup. Require a separately qualified launch context
and refuse unavailable isolation. Never retry without the restrictions.

The [Linux domain check](../internal/backend/shared/internal/worker/domain_linux.go)
pins a preconfigured group to a local backend, storage ID, boot and
cgroup device and inode. It opens beneath the cgroup v2 mount with
[openat2](https://man7.org/linux/man-pages/man2/openat2.2.html), rejects
symlinks and nested mounts and serializes with a nonblocking
[flock](https://man7.org/linux/man-pages/man2/flock.2.html). Closing the
last reference releases the lock. Never explicitly unlock a descriptor
that a child might still share.

The host administrator must reserve the group for this adapter, prevent
external task migration and keep the controls under trusted ownership.
At startup and again under the lock, require a finite CPU ceiling with
no burst, capped memory with swap disabled, a task limit, and finite
read and write limits for both bytes and operations on the local data
device. Check emptiness under the lock before admitting work. A changed
boot or replacement group cannot prove absence for an old stamp.
Quarantine unresolved claims. The group check alone does not attest
which filesystem a volume uses, give write access or start a process.

The [launch claim](../internal/backend/shared/migration_worker_linux.go) spends
a paired receipt before a process could start. Bind it to the exact
locked domain and refuse retries even if the supervisor dies before
fork. Reconciliation of a claim requires a fresh inspection under the
same kernel lock, matching the original domain stamp. After an empty
domain is confirmed the sender can retire. A possible receiver remains
dirty until its staged data is independently sealed or discarded.
Replaying an old checkpoint from the same epoch fails its owner check.
The change of phase preserves the epoch total and checks the exact
previous bytes. No launch claim itself exposes a process entry point.

The [preparation model](../models/quint/migration_preparation.qnt)
covers a separate race before the data worker exists. A copied Go
value can reach setup while its original callback returns or another
copy tries to reconcile the claim. Spend one shared right to prepare.
Exclude reconciliation through that same guard. Recheck the exact
booking inside the exclusive section and release the booking lock
before disk work. Revoke new users on callback return and keep the
kernel lock until an in-flight operation is finished.

The [exclusive worker guard](../internal/backend/shared/internal/worker/exclusive_linux.go)
implements this local exclusion. While a borrower is running, copies of
the idle receipt cannot certify an empty group. Returning from the outer
callback revokes new checks immediately and waits for the current
borrower before closing the lock descriptor. Ending the inner callback
revokes that borrower permanently, even on a panic. No Go mutex spans
the operation.

The [source permit](../internal/backend/shared/migration_export_guard_linux.go)
can retry if the worker is busy or either journal lock is unavailable
before the initial custody check. A failed custody check, including a
stale worker claim, spends the opening. So does entering storage, even
if a later recheck encounters contention. Every copy checks the
exact source store, transfer, device, settled close, active pin, journal
epoch and authenticated session. A conflicting lease or source command
returns busy immediately so a holder of physical reservations never
waits for that owner. Both storage roles check that the borrow belongs
to the original open worker lock, even if a later opening has the same
stamp. Check again on successful return. A failed operation still needs
reconciliation.

The [retained set model](../models/quint/migration_export_root.qnt)
specifies the storage steps inside this scope. Take the lease namespace
and physical identities before inspecting existing writers. A live
writer can outlast its launch reservations. Refuse interference, including
access through another name. Check the fit of every retained instance,
including the ones the current command will skip. Keep both the selected
directory and its marker open through launch and submission. Check those
files, the project, the store and the grant at each boundary. The permit
alone cannot attest the filesystem or make it available to a process.

The [stopped XFS reader](../internal/backend/docker/volume_xfs_export_linux.go)
uses the ordinary retained names derived by the transfer plan. Under
the physical reservation, match the scanned parent, original directory,
active allocator indexes, project inheritance and single local marker.
Reject conflicting staging or deletion claims. Require enforced block
and inode quotas, then measure each project on its own descriptor.
Check inode usage against the booked count and convert 512-byte blocks
to bytes with overflow protection. Exact fit passes. The smaller-tier
refusal covers unverifiable usage as well as a volume over its limit.
The destination must still measure its own allocation after copying.

Before inspecting a grant or opening a retained root for measurement,
match every planned name to a distinct live directory reservation.
An absent directory or incomplete set is a storage failure on every tier.
The allocator's startup scan records the parent mount identity using
`STATX_MNT_ID_UNIQUE` when available and `STATX_MNT_ID` otherwise.
If `statx` is unavailable (`ENOSYS`) or reports neither ID bit, the
scan still reserves the namespace for ordinary allocation and refuses
transfers. An advertised zero ID or any other probe error aborts the
scan before it publishes the new allocation maps. Rescans and recovery
require the original directory and mount, including agreement when
both observations lack a mount ID. Recovery checks the parent again
after the namespace sync, before releasing any hold.

Compare the parent mount with the startup scan at writer inventory,
import setup and every transfer mount check. This detects a bind
already in place before inventory. When opening a rooted lookup and
a separate identity handle, bind both to the device, inode and mount
recorded by the allocator. One owner keeps the lookup, witness and
directory pin together through setup, inspection or recovery. Recheck
the path and mount around storage waits and before pinning a stage.
A bind can disappear while one handle still refers to the detached
mount. A sibling directory can share the mount and have another inode.

Pin the scanned XFS parent throughout measurement. A bind between
volumes cannot shift or recycle the mount before the selected volume
is opened. Release the parent once the selected pins take over.
Keep only one additional directory and marker open while measuring
the other instances. Recheck the selected files and quota before use.
XFS may finish reclaiming a previously unlinked inode during inspection.
Track both counts under the lock shared by all copies of the reader.
A panic or a failed recheck retires every copy before releasing the lock.
Report cancellation only while the physical reservation still holds,
including at the final grant check.
Accept a decrease only with the same project and unchanged limits.
[Reject growth](../models/quint/migration_export_usage.qnt) above the
last accepted count, even below the original fit. A failed inspection
invalidates all copies of that reader. Restoring the old counts cannot
revive it. Require a fresh reservation and inspection. Losing the physical
reservation is a custody failure regardless of the target tier.
Serialize rechecks against close, including failure and panic.

The [writer model](../models/quint/migration_writers.qnt) separates
a Docker request still in flight from a container already running.
A clean list can precede the completion of an earlier launch. Reserve
the namespace and every physical root under the original worker borrow.
Match the entire set to the pinned row on the worker's filesystem.
Before and after listing Docker writers, inspect the durable launch
journal for the same lease or any reserved identity. Treat either
overlap as busy, including one observed only by the second read.
Recheck custody before starting the measurement, even after a clean
second read. Do not settle a request or stop a container here.

Check the unfiltered writer list against all instances. A bind can
survive the rename from its canonical name to the retained name.
Check both names and physical ancestors. Require a clean absolute
source before using Fred's launch evidence. For a Fred-launched
container, ignore the tenant-controlled tail below its own managed
volume root. Open the remaining path with `RESOLVE_NO_SYMLINKS`.
For other sources apply this check to the entire path. A chain of
links can pass through the former name and resolve somewhere unrelated
after retention. Its final target cannot prove where the original bind
still writes. This conservative rule can also refuse a disjoint host
bind that depends on a symlink. Keep the provider data path and host
bind sources free of symlinks when enabling export. For writable binds,
reject links before classifying physical ancestors. After classification,
repeat the lookup with `RESOLVE_NO_SYMLINKS` and require the same
device, mount and inode.
Ordinary launch checks are unchanged.

A bind of a nested directory can hide its original parent. Refuse
writable sources on other mounts of the data filesystem and recursive
binds containing such mounts. The read-only setting in Docker's list
covers the root.
[Docker can leave nested mounts writable](https://docs.docker.com/engine/storage/bind-mounts/#recursive-mounts).
Refuse any data filesystem mount strictly below a listed source even
when its root is read-only. Refuse sources at or below the old
canonical name. A nested mount can follow its parent during retention
while Docker keeps the previous name and a replacement directory hides
the change. Reject missing or uncertain evidence.

A disjoint writer or a read-only mount with no such children on an
unrelated lease can coexist with a read.

This assumes a trusted local daemon, stable host mount topology visible
to the provider, and all lifecycle operations using the same reservation
and launch journal. Out-of-band writes and a daemon with another view of
host storage are outside the contract. Hold both reservations through
the callback and return checks on the original descriptors, then release
them on every path.

The [source pin model](../models/quint/migration_source_pin.qnt) and
[attachment](../internal/backend/shared/migration_source_attachment_linux.go)
join the source claim to one stopped directory, project marker and
ordered set of bindings. A matched guard has one capture attempt. Its
original permit has one attachment attempt. A copied claim and a new
borrow of the same lock can have the same domain stamp. Neither can
replace the original operation.

Only the attached source can answer a sender's custody check. Check
the journal, live borrow and issued command before inspecting storage.
Require the original open directory and marker, unchanged observations,
sender role, exact transfer and targets, and an unspent loan. A storage
check can block. Keep both descriptors open under writer exclusion,
mount, quota and project custody until the worker returns. After each
storage wait compare both handles with the worker's own snapshot and
loan again, then check the journal before the stream owner checks the
grant and session. Creation and root submission each
require these checks. Only the loader can read tenant data.

The [XFS reader](../internal/backend/docker/volume_xfs_export_pins_linux.go)
pins the selected directory and marker after admitting the whole set
and excluding writers. Only the matching pin can recheck the local
backend, storage identity and open files. Reject an absent or mismatched
pin before taking the shared view. It cannot retire the live owner's
inspection, even when its own context is canceled. Repeat the check before
passing the pin and recheck together to the caller and again on a
successful return. A failed, panicked or closing matched recheck retires all
copies before releasing the lock. Block new rechecks before waiting
for any in-flight recheck, clear the pin and all backend references
under the same lock, and fail the return if any copy failed or
overlapped closure before closing either handle or releasing storage.

The [sender return model](../models/quint/migration_export_return.qnt)
separates the unused borrow from a completed command. Starting the
worker spends the borrow. Check the signed grant at creation and again
when submitting the root. It may expire while the admitted relay runs.
The original session deadline and cancellation still govern the run.

Join both pumps and wait for the child. All three must succeed before
validating the private report and writing the authenticated terminal
notice. A descendant could still occupy the group at publication.
A later drain must preserve any concurrent loss of the session,
journal or storage identity. The model records occupancy at the write
and requires a path from that write to successful drain and return.
It records authority at each guarded effect and occupancy at each
empty-leaf check. A later loss cannot hide the same loss just before
a check. Joining and cleanup can finish after a loss. Separate traces
require a drain after loss of the journal, session or storage identity.
Wait for the same group to become an empty leaf, then let the launch
callback finish cleanup. An empty group after a failed command proves
no success. Record a separate storage inspection after cleanup. A
returned command without that inspection cannot complete. Recheck the
same empty leaf, original sender link, lease, borrow, command, session
and journal after the storage wait.
A refused, returned or completed attempt grants neither another launch
nor a refund. Independent drain and reconciliation still own the claim.

The [sender return check](../internal/backend/shared/internal/worker/export_return_linux.go)
rejects an already-bound claim before entering the birth callback so a
fresh exclusive borrow stays unspent. Under the lease lock the first
successful attempt pairs one claim and one command in both directions.
A second claim on the same lock cannot take that command, even if two
checks race or the owner changes between creation and submission.
The worker verifies the exact pair after the custody callback before
starting the loader and again before lending the root. A rejected
attempt cannot publish a terminal notice. After teardown it requires the
command that bound the claim, the exact exclusive borrow and its
finished callback. It reopens the configured group, checks limits,
descendants and occupancy, then checks the terminal write against
the original session and caller. The ordinary unused-borrow check
rejects both spent slots and previously bound claims.

Before entering the birth callback, verify the original directory,
the marker handle and its name. A stale reservation leaves the borrow
unspent. Recheck the same files after each custody callback and before
starting the sender or submitting the root. A successful claim check
alone cannot replace either file.

The result retains the exact source reservation. Before accepting it,
recheck both read handles and the command’s root and marker commitments.
Even a second capture of the same two files cannot replace the original pin.

The [receiver return model](../models/quint/migration_import_return.qnt)
follows the stage from the independent comparison through cleanup,
storage inspection and the final journal check. A caller may lose its
session or its borrow during any of these waits. A failed check leaves
the destination charged. The short grant to start rsync may expire
during a successful receive.

The [receiver return check](../internal/backend/shared/internal/worker/import_return_linux.go)
requires the original claim, receiver, authenticated delivery, reader
and empty worker group. Check the reciprocal claim and command binding
after the owner callback at writer start, writer loan, reader start,
reader loan and comparison. An omitted initial binding or a different
claim from the same lease must fail before the next effect.
Before birth, match the empty directory and the original marker. After
each custody callback, verify that the same handles still match the
current phase. Then match the reader’s populated directory and unchanged
project marker against the same open handles and comparison. Directory
timestamps can change between the two loans. A second capture of the
same handles cannot take the first reservation’s place.

Keep storage exclusion across the file checks and the transaction.
The storage owner still owes project and quota checks. After a journal
wait, recheck the domain, session, caller and deadline without reading
the volume. The comparison alone cannot make a volume live. This step
does not publish the stage or release either claim.

The [source owner](../internal/backend/shared/migration_source_attachment_linux.go)
checks the completed sender and the current claim before and after the
backend inspects its retained files. It reads no volume inside a journal
transaction. Once the transaction has established custody, a check bound
to the original sender confirms the worker domain and session again.
The sender still owes independent drain even after a successful check.

The [destination owner](../internal/backend/shared/migration_attachment_linux.go)
checks the returned receiver and its current booking on each side of
the storage check. Only the delivered-stage check applies here. After
acquiring the pool and journal, compare the original live domain to
the exact checkpoint again. Return the comparison only after this last
check succeeds. Keep the claim charged pending independent drain.

The [storage return model](../models/quint/migration_storage_return.qnt)
covers one local operation. Inspection and setup alone cannot start a
transfer. A sender or receiver may return a private receipt only once.
The storage owner can still fail its postcheck, skip the worker, or
present a receipt from another opening. Require both the exact receipt
and successful storage completion. For an import, distinguish cancellation
before or during the worker from normal release of the storage step
after its work. A canceled attempt can spend its slot without launching.
Check liveness before launch and before issuing the worker receipt.
Detach the step cancellation callback at successful worker return.
Step cleanup may then overlap the postcheck without revoking the proof.

Keep the exclusive worker borrow through that storage wait. After the
callback, check the original caller, session, borrow and journal without
reopening any files. The storage owner may already have closed them.
A successful local return neither acknowledges the other side's result
nor releases its own durable claim.

The [sender](../internal/backend/shared/migration_send_linux.go) and
[receiver](../internal/backend/shared/migration_receive_linux.go)
connect these checks to the paired journal owners. Only the sender
can use the stopped pin from this opening. Only the receiver can use
the empty stage, with the receipt from its exact preparation. The
worker derives the program, session, grant issuer and device from
those owners. The inspection and preparation permits still have no
method that can launch a child.

During launch, root submission and verification the worker passes the
session-bounded context to both claim owners. Carry the earlier deadline
through each storage check. Refuse a busy destination pool during worker
custody, leaving the booking and claim intact. A running filesystem call
or bbolt read can still block. Check the clock again before granting the
next effect and keep the original borrow until the call returns.

All copies of a sender or receiver share one start. On callback return
or panic, seal the opening, cancel the work and join the active call
before releasing the exclusive worker borrow. Never wait under the
opening mutex. Storage must keep its own pins and reservations until
the call ends. Cancellation cannot interrupt every filesystem operation.

The sender checks the original caller directly around journal, file
and storage observations. The cancelable opening wakes blocked work
even if storage returns early. The session can end independently.

The receiver checks the mutation context directly before and after
each claim inspection. Its cancellation also stops an active worker.
After verifying the worker return, detach this cancellation path before
normal cleanup of the storage step. Keep the earlier deadline, original
caller and session through the last journal observation.

The [dispatch model](../models/quint/migration_dispatch.qnt) covers
the outer adapter. [RunSender and RunReceiver](../internal/backend/shared/migration_dispatch_linux.go)
take the peer from the paired transfer, acquire its local worker domain
and commit a launch claim before entering storage. The source adapter
returns a publication for its own permit. The destination adapter
returns a comparison carrying the receipt from its own preparation.
Even another permit for an equal launch fails the identity check.

On success, the receiver returns a private receipt to the local caller.
It retains the issuing store, transfer, claimed worker domain, durable
volume count and one member's project ID, root and marker inodes, epoch
and tree digest. The XFS owner supplies the project and the number of
persistent volumes from its checked allocation and local layout. The
booking bounds the first count. An existing prefix fixes it exactly.
For each later volume, the launch retains a detached copy of the earlier
members. Recheck that copy against the journal while preparing and using
the stage. Both the initial pin and the final comparison must name a
valid project and two distinct inodes. Reject reuse of a previous
member's project or either inode, including a directory and marker
exchanging roles. A collision at the initial pin prevents delivery to
the worker. A collision at comparison withholds the receipt.

The comparison must match the worker's local device. The receipt keeps
the device number in memory to constrain drain on this boot. It carries
no file, process or connection. Never persist a device number as evidence
of filesystem identity.

The receipt is volatile. It leaves the claim and all charges in place.
A separate authenticated drain and journal commit are required before
the instance can count toward the received prefix. Recovery must never
infer success from a directory or an empty worker group alone.

[DrainPrivateImport](../internal/backend/shared/migration_receipt_drain_linux.go)
takes a separate signed destination drain. It checks the original
issuer and transfer, locks the original worker on the same device and
rechecks vacancy against the claimed boot and cgroup. Reject a stale
epoch, volume or phase before checking the worker stamp. Preserve
caller cancellation and grant expiry across the group check, including
on replay. A busy worker and an expired caller require different
recovery actions. A successful drain records only
the dirty phase. A lost acknowledgment can be retried there with a
live command and the same evidence. An expired caller or command after
commit withholds the result even when the dirty checkpoint survived.
The booking, previous prefix and all charges remain in place.
Incomplete accounting blocks both initial receipt issuance at drain
and replay. Ordinary drain reconciliation remains available without
issuing evidence of a successful transfer.

[The receipt journal](../internal/backend/shared/migration_receipt_commit_linux.go)
records the next member and the received checkpoint in one transaction.
It reconstructs the transfer from the booking, durable layout, ordinal
and epoch, requires the drained worker stamp and retains the previous
members and the full charge. A canceled caller may lose a reply after
the transaction commits. Exact replay compares the entire member and
durable count without appending again. A new process cannot reuse the
old local evidence.

Commit requires the same opaque comparison on both the signed drain
and the storage result. Only the original storage owner can recheck
the pinned files. It checks the canonical directory, project marker,
quota and local authority before entering the transaction. Keep the
pins locked through commit. Release them on a refused write and inspect
again on replay. Another caller cannot take the same pins concurrently.
A copied release can end only its own hold, once. Check the caller
again after release. Cancellation during release withholds the reply
and preserves the committed member for an exact retry.

The comparison-only adapter closes the originals before dispatch
returns. For durable progress, the [XFS storage owner](../internal/backend/docker/storage_mutation_guard_import_linux.go)
holds them across [ReceiveAndRecord](../internal/backend/shared/migration_receipt_scope_linux.go).
Before claiming the attempt, check the assigned scope against the
local plan. Repeat the selection on dispatch. Bind the same paired
attempt, worker group and device for receive and drain. After dispatch
releases its worker group, recheck the caller before requesting a
separately signed drain for the exact transfer.
No worker, pool, journal or pin lock crosses that request. The storage
owner keeps both descriptors open and closes them on every exit.

Only a successful drain and fresh inspection of the original pins can
advance the prefix. Recheck the caller at the outer return as well as
after journal pin release. An interrupted reply may leave a committed member.
After the scope closes, recovery requires an independent check of that
member. Never infer success from a dirty checkpoint, an empty worker
group or a directory. A journal entry by itself cannot expose data,
acknowledge the peer or authorize a refund.

The [journal lookup](../internal/backend/shared/migration_recorded_linux.go)
starts from a fresh receipt for the retained booking or the exact stopped
cohort. Select an ordinal only from its committed prefix. Reconstruct the
transfer from the member’s original epoch, even after an unused grant or
a later success. A pending or dirty worker, an accounting hold or a stale
store blocks the lookup. Rechecking compares the complete observation,
including the latest checkpoint checksum. Any intervening retirement or
new admission requires a fresh lookup.

Each observation describes the journal at one locked read. A retirement
can invalidate it before the caller sees the reply. Keep journal and
pool locks out of filesystem checks.

The [XFS recovery check](../internal/backend/docker/volume_xfs_import_recovery_linux.go)
selects a committed member from the destination plan. Require the local
scan's root and mount, both allocation indexes and the name derived from
the original transfer. Pin the directory and classify its marker before
opening the regular inode through procfs. Match both inodes and the
project against the current journal before reading the marker. Check the
project inheritance, marker contents, limits and usage, then recheck the
allocation and journal. A missing mount ID blocks inspection while the
scan continues to reserve the name and project.

The check closes both pins. It does not restore a live setup, reclaim a
project or grant permission to adopt the data. The daemon never walks
the payload. Recovery still needs an isolated reader to compare the tree
and sparse layout with the recorded digest under fresh custody.

The [reader hold](../internal/backend/shared/migration_reader_claim_linux.go)
reserves that local check independently of the transfer. Claim only a
current member of a settled, charged prefix under the vacant worker
group. One transaction advances the reader revision to an odd value
and records the ordinal, local device and group identity. The transfer
epoch, member epochs, prefix and prior worker phase do not advance.
While the hold exists, neither a transfer nor a second reader can use
this booking. A lost reply can leave the hold in place even if no
process started.

After restart, recover the retained booking or the exact stopped cohort
from the reopened store. Reconciliation takes the original group lock
outside the accounting lock, verifies vacancy and compares the pending
record again inside the transaction. A replacement group, a stale
booking or incomplete accounting leaves the hold intact. Retirement
advances the revision to the next even value. Each claim reserves that
increment, so counter exhaustion can only block new claims.

The [journal encoding](../internal/backend/shared/migration_reader_journal.go)
uses the existing prepaid prefix space and checkpoint slot. A zero
revision and an absent hold leave earlier encodings unchanged. An
observation reconstructed after a restart cannot launch a worker or
recover its result. Clearing the hold preserves the charge and still
requires an independent physical check and comparison.

The [local comparison](../internal/backend/shared/migration_recheck_linux.go)
starts from a fresh member observation and a bounded caller. Match the
member's directory and marker to the worker device before spending a
reader revision. The one-use reader runs in the assigned destination
group with no peer connection. It checks the recorded tree digest,
then leaves the group empty. Verify that result on both sides of the
last storage inspection. Retire only the matching claim and check the
result again before releasing the worker domain. A failed comparison
can leave a pending claim for reconciliation. When a wait fails, check
the caller and the worker domain before returning a journal or storage
error. Cancellation on either lifetime takes precedence, even after
the child has exited. A canceled reply cannot settle a recorded hold.

The [ordered check](../internal/backend/shared/migration_recorded_set_linux.go)
starts at volume one of a complete prefix. Each reader must answer its
own request in the current invocation. The next journal read must see
the identical owner with exactly one claim and retirement per checked
member. A competing retirement, a changed volume or even a second
completed reader invalidates the pass. A retry starts over. Success
describes the journal at the last read and carries no right to adopt
or release a volume. The [ordered recovery model](../models/quint/migration_recorded_set.qnt)
exercises these interleavings.

For a [local XFS reader](../internal/backend/docker/volume_xfs_import_recovery_linux.go),
the storage owner derives the selected instance from the destination
plan. It keeps the original directory and marker descriptors until the
worker and journal checks return. The storage inspection observes the
same mount, allocator entries, project, marker, quota and usage while
the reader owns the journal. It cannot use a new lookup in place of
that active claim. Check the exact reply and storage owner while the
pair is still open, including for a single member. After retirement,
close the pair before opening the next member. Keep the parent mount
pinned across the entire ordered read and check it again at return.
An interruption on a later volume requires reconciliation of any
pending reader followed by a new pass from volume one. Caller
cancellation or backend shutdown interrupts the check even when
propagation to the worker is delayed.

### Space for the verified layout

A new [target](../internal/migration/destination.go) can reserve a byte
limit for the exact layout on B. Include the limit in the signed intent
before requesting a close. Size for the final retained generation, even
when the running source has yet to stop. Both the per-row limit and the
aggregate journal budget must cover the field and its framing in addition
to all volume receipts. Reserve the charge through restart. A transfer-only
intent that omits the limit buys no snapshot space.

The [planner](../internal/backend/docker/migration_fit.go) encodes the v2
layout once. Both hosts check its digest. The [detached description](../internal/backend/shared/migration_layout.go)
keeps the exact canonical bytes for the destination journal. It includes
the stack manifest, ordered source and destination items, immutable
image IDs, container volume declarations and frozen sizing. No host
volume name or callback is part of this encoding. An ordinary transfer
plan keeps only the digest and the locally derived volume mapping.
Neither description permits storage access or activation.

Validate the canonical ordered container paths of every image on
admission and recovery, including services without durable storage.
Every service with a durable target disk needs paths that satisfy the
XFS rules for project markers and component lengths. This includes an
upgrade from scratch. Check project byte and inode limits against the
frozen sizing, including new disks. Only existing durable source volumes
contribute members to the sealed transfer, which must have at least one.
Recover the committed order exactly. Sorting the stored description
cannot repair duplicate or overlapping declarations.

The [private seal](../internal/backend/shared/migration_private_seal_linux.go)
requires a new ordered comparison while the storage owner holds the
entire destination set. A completed comparison from a previous call
cannot seal a booking. Start at volume one with a bounded caller and
a current receipt for the complete, settled prefix.

The [journal transition](../internal/backend/shared/migration_private_seal.go)
checks the exact predecessor and the two reader revisions spent per
member. It replaces only the four-byte booking phase and its matching
owner checksum in one transaction. The complete prefix, transfer epoch,
worker state and charge stay in place. Keep the physical reservations
until the store returns. A failed reply after admission can leave a
durable seal. Reopen the store and recover a fresh retained booking or
the exact bound cohort before reading it again. An unreadable result
cannot authorize another write or a refund.

The [seal model](../models/quint/migration_private_seal.qnt) separates
admission from the outcome of the write and the caller's reply.
The seal records a private checkpoint. Both sides remain protected.
It grants no permission to launch, expose, discard or release storage.

The [XFS owner](../internal/backend/docker/volume_xfs_private_set_linux.go)
pins the startup mount and holds the layout gate. Journal validation,
root selection and the reservation check reject any repeated inode
across root and marker roles. The owner verifies a single device before
waiting for roots. It reserves every recorded root on that device in physical order before opening the
first directory. The journal checks for unsettled launches and a
matching revision before and after each storage inspection. Even a
read-only alias of a private root blocks the seal. Reopen and inspect
each directory and marker under these reservations, one pair at a time.
After the last reader finishes, repeat the checks against the new
revision and revisit every project, quota and marker.

Both replies must identify the same reservation attempt and device.
A retry must obtain new evidence even if the journal bytes are unchanged.
A failed reservation releases partial holds even if inspection panics.
A canceled wait checks the caller and shutdown independently. A live
caller receives a conflict on shutdown. If a seal may have committed
before a release error or a lost reply, recover its status from the
journal before deciding what to do next.

### Recovering the retained layout on B

The [snapshot transition](../internal/backend/shared/migration_snapshot_linux.go)
requires the current local seal. Recheck its issuer, fence, accounting
and complete owner checksum in the transaction. Persist only the exact
v2 layout committed by the import set. A fresh read of the same result
spends no extra space. An old seal, a changed plan, a missing reservation
or an unsettled ledger cannot advance the booking.

The [journal](../internal/backend/shared/migration_snapshot.go) replaces
the four-byte phase with `snap` and binds the layout and receipt prefix
to the same transfer checkpoint. It verifies the complete source and
destination profiles and rechecks the instance count against durable
mount declarations. Only the reserved journal bytes are consumed. No
change passes through the live price resolver. After losing a response,
recover a current local seal using the retained booking or exact stopped
cohort. Read that seal again before retrying. A blocked store, uncertain
commit or stale handle cannot establish absence. A failed readback after
an admitted write leaves its outcome uncertain. A failed read of an
identical replay returns the read error alone. Neither permits a refund.

B reports the retained stack digest only for the exact last local
transfer. Both roles compare the full set digest, volume and epoch. A
later unused retirement counts even though it adds no durable member.
Keep the two observations independent. A match on one side cannot stand
in for the other. The local seal also pins the store and booking across
a first save. An unchanged owner checksum distinguishes a pure replay.

The digest covers the stack encoded as JSON in the layout. This can
differ from an earlier upload. B can verify the saved description after
A is gone. The snapshot grants no permission to create or bind a lease,
activate, release or delete anything. The placement decision, both
participants' promises and custody still require separate evidence.

A reply can also be lost after journal readback, during the last check
of the caller or the storage owner. The adapter compares the returned
seal with the one it presented. If the checkpoint changed, reconcile
the possible write. An unchanged checkpoint identifies a read-only
replay. Both failures withhold the result and leave the set private.

The source has two distinct return checks. An inspection leaves the
command slot unused and rechecks the original borrow. A send consumes
that slot. Once the private file check succeeds, the sender must present
the [completed command receipt](../internal/backend/shared/migration_send_linux.go)
to its original guard while the files and reservations are still held.
After storage cleanup the same guard rechecks that receipt before
publishing. An empty or foreign receipt cannot advance either check.

A successful adapter finishes the exclusive storage operation before
returning. If it exits early or panics, cancel its session context before
waiting for the current sender, preparation or receiver. Storage uses
that context or a shorter child for its waits. A separate storage
deadline cannot extend the worker lifetime. Check the actual domain
deadline on entry to a borrow and at each preparation guard, including
when timer delivery is delayed. Retain the earlier deadline on both
adapter results even when the storage context has no deadline of its
own. Keep the kernel lock until the borrower exits, even if a storage
operation does not respond to cancellation. On pool contention, refuse
a preparation check without waiting or releasing the claim.

After releasing the exclusive borrow, check the original storage
caller and worker domain again. Retiring the opening cancels its own
work context even on success. A detached storage caller can also be
canceled during that wait. The receiver still enforces the earlier
step deadline before returning a comparison.

Dispatch checks its original caller before the claim and before
entering storage. Recheck the journal owner, idle group, session and
deadlines before accepting a result. After releasing the group, check
the original caller, the earlier deadline retained on the exact result
and the same bound session. Session closure during teardown invalidates
a result even if the caller is still live. This last check does not
renew the start grant or require the canceled adapter context.
An adapter error discards even a genuine result. Neither result authorizes activation,
acknowledges the peer's storage outcome or clears the claim.
The [dispatch tests](../internal/backend/shared/migration_dispatch_integration_linux_test.go)
also try an empty response, a substituted receipt, a late storage error
and cancellation after successful local work.

The [journal integration tests](../internal/backend/shared/migration_transfer_integration_linux_test.go)
use separate XFS devices, workers and stores. They count the storage
callbacks in place of Docker project and quota checks. They close the
files before the final checks, withhold results on missing or swapped
receipts, storage failure and cancellation, and verify the original
charges on both sides.

The [Docker sender](../internal/backend/docker/storage_mutation_guard_export_linux.go)
keeps all retained instances reserved until the selected worker and
the final file check return. It also follows backend shutdown. An
inspection permit can still only inspect. The
[Docker receiver](../internal/backend/docker/storage_mutation_guard_import_linux.go)
uses the local plan to choose the signed instance. It prepares and
receives under separate storage mutation checks. Require successful
attestation of each change. After delivery, check the still-open files,
project, quota and storage identity again before returning the receipt.
Both adapters attach backend shutdown cancellation before entering
storage and keep it attached through journal confirmation and cleanup.
A wake-up can arrive after a storage wait ends. At each check of the
linked context, observe both original owners directly. If either has
expired, close the linked context before reporting cancellation. This
also wakes children already waiting on it. If the caller’s deadline wins,
the adapter reports `context.DeadlineExceeded` even while the timer is
pending. A child woken by this check can report `context.Canceled` with
the timeout in `context.Cause`. A backend stop or an explicit cancellation
that wins first remains a cancellation. A check after an effect can reject
the reply but cannot undo a transaction that already committed.
After detachment, recheck the original caller, shutdown and local storage
authority before returning a result. Check the caller and backend again
if the local check took time. Each mutation still owes its own storage
attestation even on cancellation. These callbacks have no external request path.

The [adapter model](../models/quint/migration_adapters.qnt) exercises
both directions of local failure after the terminal notice. The source
can reject its final check while the destination completes comparison.
The destination can also fail its mutation postcheck after a successful
send. Neither observation can settle the other host or refund storage.
Keep both reservations until the child has drained.
The receiver can lose authority after inspecting the open files, even
after the journal has confirmed. It must then discard the comparison.
Eventual refusal on shutdown or cancellation assumes delivery of the
cancel signal, completion of outstanding calls and fair cleanup.

The [destination permit](../internal/backend/shared/migration_preparation_linux.go)
spends the one preparation attempt shared by all copies of the launch
once it enters the exclusive section. Contention before entry returns
a busy response and leaves that attempt available. A refusal after
entry consumes the attempt. The storage owner must present its own
store, transfer and filesystem device. Recheck the paired session,
original signed grant, charged booking, next instance, claimed epoch
and kernel identity at each mutation boundary. Disk failure, cancellation
or a panic still leaves the claim charged and requires reconciliation.
Recheck after successful disk work, before returning a stage receipt.
The permit has no launch, cleanup or publication methods.

The [custody checks](../internal/backend/shared/migration_custody_linux.go)
keep the two roles separate. Only the completed setup for that exact
claim can supply the receiving worker's local owner. The storage owner
keeps the receipt with the observations of the new stage. Reopening
the stage still requires independent XFS identity and quota checks.

Before admitting a child or a volume loan, match the original connection
and transfer. On the source, reread the pin and stopped generation under
the source lock. On the destination, match the live charge, booking and
next volume under the pool lock. In each case require the same claimed
epoch, set, volume and domain, then check the live command against the
original lock. Repeat the destination checks for the reader. Keep the
exclusive borrow across those steps. Release the journal and pool locks
before process creation or a network wait. The stream owner checks the
original grant for launch and the remaining session window for reading.

The model distinguishes a synchronous syscall from an unguarded helper
that could survive its supervisor and change a project after reclamation.
Use [descriptor-based quota operations](https://man7.org/linux/man-pages/man2/quotactl_fd.2.html)
on the pinned XFS filesystem for import setup. Treat missing support
or a failed readback as a blocked import.

The [XFS quota reader](../internal/backend/docker/volume_xfs_import_quota_linux.go)
checks both project accounting and enforcement on the same directory
descriptor as the project lookup. Only a missing record from the exact
project query establishes absence. The [Linux quota interface](https://codebrowser.dev/linux/linux/include/uapi/linux/dqblk_xfs.h.html)
uses 512-byte basic blocks. Compare in that unit, even when the ordinary
volume report uses KiB. Require the booked block and inode hard limits,
no soft limits or realtime allocations, and enough charged inodes for
the stage and marker. Check the actual identities separately. This
observation alone grants no mutation or publication rights.

The [storage bracket](../internal/backend/docker/storage_mutation_guard_import_linux.go)
binds one destination store, backend identity and XFS manager. It supplies
a [private allocator](../internal/backend/docker/volume_xfs_import_setup_linux.go)
with the exact selected instance and the single-use permit. Reject a
parent with project inheritance, a setgid bit or a default ACL before
creating anything. Reserve
the transfer commitment in both allocator indexes and probe the pinned
filesystem for collisions. After registration, keep that reservation
even when exclusive directory creation fails. A live allocation cannot
be replaced by a startup scan.

Create a mode 0700 directory, sync the parent and check the new inode
without crossing a mount. The [quota writer](../internal/backend/docker/volume_xfs_import_configure_linux.go)
sets both hard limits in one synchronous call. Verify the empty record,
assign the project to that directory with inheritance, then write and
sync the local marker and directory. Require both charged inodes and
the booked limits on readback. Recheck the guard at each boundary.
Open [read-only handles](../internal/backend/docker/volume_xfs_import_pins_linux.go)
to the directory and marker while the original handles are still open.
Keep both through the storage postcheck and one synchronous callback.
Otherwise a replacement could reuse an inode number between checks.
After the postcheck, verify the parent, both names without crossing
mounts, the live allocation, inheritance, the marker contents, the
exact directory listing and both quotas again. A bind mount can preserve
both device and inode. In particular, a bind over the parent itself
moves the starting point for every child lookup. Compare the live mount
ID of that path and the lookup directory with the still-open volume
and marker [on both hosts](../internal/backend/docker/volume_xfs_transfer_mount_linux.go).
An unavailable mount ID fails the check. Never persist a mount ID
as a storage identity. The callback can run the check without receiving
the pair of file handles. Close even a partial pair on return or panic.
The [Quint model](../models/quint/migration_pins.qnt) checks this interval.

This callback conveys evidence for an empty stage. The setup borrow
has already ended. A worker still needs a new exclusive borrow of the
original claim, live session and booking checks, and another check of
the pinned objects before delivery. These files cannot authorize
cleanup, adoption or deletion. Setup remains disconnected from external
requests.

The [attachment model](../models/quint/migration_attachment.qnt) separates
the files observed during setup from the receipt issued after the
successful guard check. [Bind the pins](../internal/backend/shared/migration_attachment_linux.go)
once, while the setup guard still owns the exclusive borrow. Match
the original launch by pointer when attaching the storage owner
after the outer postcheck. A copy of that receipt cannot attach a
second owner, even if an earlier attachment failed.

At each process start, each root submission and the final comparison,
check the journal before and after storage I/O. The [worker](../internal/backend/shared/internal/worker/attachment_linux.go)
checks the exact command, original directory handle, still-open marker,
matching target list and setup snapshot. Check the presence of data
independently of delivery authentication and quota changes. Before
rsync, require only
the private marker. A spent socket alone cannot select the populated
check. The original receiver must have reserved verification after
authenticating its report. Allow changed directory timestamps and
link count then. Keep checking the owner, mode, marker, active project,
inheritance, hard limits, usage and backend identity. The independent
reader still owes full name, content and metadata verification. The
storage owner serializes these descriptor checks with return of the
borrow so a copied observation cannot check a recycled descriptor.

B [tracks verified instances](../internal/backend/shared/migration_received.go)
in the booking, independently of the most recent transfer. Admit only
the next unverified ordinal. Keep the exact project, root and marker
inodes, original epoch and tree digest for every earlier instance.
A retirement may fence even an out-of-order grant without advancing
that list. A verified or reclaimed worker may settle only from its
exact dirty predecessor. Roll back any refund that would abandon an
earlier instance, even when the last attempt left no writes. The
journal validates these states on recovery. Only the original verified
delivery can append a member. A future cleanup owner must independently
prove reclamation before recording a cleared attempt.

The local inode and recovery limits here are dedicated migration budgets.
The external feature remains disabled pending host headroom checks,
policy wiring, source verification, staging, handoff and recovery.
A quote or reservation alone never authorizes a process or filesystem
mutation.

Each accepted request, including an abort that arrives first, occupies
a permanent slot on each participating host. A running source uses its
callback journal. A retained source or destination uses
`migration_sources_v1` or `migration_destinations_v1` in its retention journal.
A live hold also [reserves space](../internal/backend/shared/migration_source_slots.go)
for its eventual stopped-source record. New stopped claims and early
abort tombstones share this admission gate. Count each request once
even while it appears in both journals. Startup verifies the combined
capacity before admitting any work, including after restoring journals
from different snapshots. The [close model](../models/quint/migration_close.qnt)
checks the last-slot race and the intended ordering of the independent
retention, release and callback commits.

The first such write makes the journal incompatible with older binaries.
The store checks the existing 100,000-row and 256 MiB inspection limits,
with room for cancellation in each source slot. A canceled destination
row keeps its fence and intent digest and drops the full quote. Exhaustion
refuses new IDs. Existing IDs remain replayable. Long-lived installations
will need a way to compact that history while retaining replay protection.
Never clear the bucket to make room. It prevents stale commands from
reacquiring a generation.

## Counterexamples to reproduce in Go

The [Quint cases and bounds](../models/quint/README.md#cross-node-restore)
make the following failures reproducible by disabling individual rules.
Exercise the real command owners across restart and record effect counts.
These are implementation acceptance cases.

| Fault and schedule | Required assertion |
| --- | --- |
| `activeMeansCanceled`. Authorize close, submit, lose the result, observe ACTIVE, cancel, deliver close late. | Retention stays funded and pinned. Recovery produces one protected set. |
| `staleSweep` and `sameLease`. Select a retained row, then pin it or cycle a local restore before applying a stale command. | Zero removals or stale grants. Reload the exact generation, status and set in the consuming transaction. |
| `trustQuote` and `localDelta`. Two callers see room, then contend for one slot. Credit bytes held only on A. | Only a full, current booking on B succeeds. Check all resource totals before and after restart. |
| `trustOldQuote`. Quote free work, drain and convert the empty host, reserve paid work, then deliver the old request. | No free booking, no change to paid ownership or accounting. An outstanding hold or retained set must block conversion first. |
| `trustMemory` and `staleGrant`. Lose the supervisor with the receiver still alive. Retry an earlier grant against the same path. | No verification or deletion with a writer. A late grant starts zero processes. |
| `firstOnly` and `noSync`. Pass one instance, overflow another or power off between copying and syncing. | Zero adoptions and zero source removals. Equality passes. Include unreadable, negative, overflowing, inode-limited and durable-to-scratch cases. |
| `forgetCreate` and `freshRetry`. Lose the creation reply, cancel, restart and deliver the event late. | Identify the sole target by the original transaction. Do not finish cancellation before resolving it. No replacement broadcast. |
| `staleUpload` and `ignoreUpload`. Race a prechecked upload with binding on the same UUID. | Exactly one admission wins, including across restart. After restore binds, upload returns `409` and stores nothing. |
| `lostReply`. Commit, drop the result and deliver an old abort or ordinary listing. | No source release, no second booking and no ordinary target deployment. Restart and adopt once on B. |
| `cleanupOnFence`. Abort, discard B, then deliver cleanup to A without a custody receipt. | No deletion on A. A fence proves exclusion only. Even a commit alone cannot start cleanup. |
| `rollbackOnFailure` and `replayStart`. Start, exceed A's old quota, fail health and redeliver start. | One start for the original operation. Read the new bytes from B after restart and a subsequent restore. |
| `ordinaryClose` and `releaseOnReady`. Fill ordinary history, receive Ready, then expire the target before acknowledgment. | One protected set on B. Neither an ordinary disk refusal nor a late success can drop its recovery allowance. |
| `creditReaping`. Mark two of five records for deletion and request another transfer. | Refuse while the disk charges remain. Admit only after actual reclamation and rechecking all budgets. |
| `lateRelease` and `restoreLiveOnly`. Restart during a hold or cleanup, then replay release after conversion to a live owner. | No missing charges and no double release. A stale abort cannot spend a successor's capacity. |
| `bySlot`. Upgrade from A to B, reclaim A, downgrade to A, then deliver the original retirement command again. | Zero deletes and zero project releases for the returned generation, even if its storage slot was reused. |

Run the mixed-version, two-host XFS and loaded paid-service tests separately.
A passing safety invariant cannot establish network bandwidth, failure-free
workloads or responsiveness under contention.
