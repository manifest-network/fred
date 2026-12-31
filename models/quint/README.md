# Quint models

These models preserve the November 2026 formal-modeling findings and subsequent
regressions. They are executable specifications of selected behaviors, not a Go
test harness. A passing simulation does not establish that the implementation
refines the model or prove correctness for every execution.

## Run

Use Node.js 22 or later, npm, and Python 3.10 or later. Quint is pinned to 0.33.0
with its dependency lockfile; the runner rejects other versions.

Two of Quint's dependencies are held where they are on purpose. `package.json`
overrides `adm-zip` to 0.6.1, outside the range Quint 0.33.0 declares, for its
security fixes. `tar` stays on 7.x: with `tar` 8, `quint verify` cannot unpack
the Apalache release it downloads ("Error unpacking .tgz"). Do not override it
to 8 until Quint supports it.

```sh
npm ci --prefix models/quint --ignore-scripts
make test-models

# Deeper run, or one model (includes its positive and negative controls):
python3 models/quint/run.py --samples 20000
python3 models/quint/run.py --model ack_lane_flush --samples 20000
python3 models/quint/run.py --model ack_retry_budget --samples 20000
```

The default suite typechecks each selected source and samples 2,000 traces per
case, at most 30 steps each, using seed 1517 and Quint's TypeScript backend.
`cases.json` records the invariant, entry module, step action, expected
outcome and any [temporal property](#conditional-progress) for each case.
A sampled negative control passes only when Quint explicitly reports an
invariant violation. A syntax error, crash or timeout fails the suite.
The settlement witness wrappers select a known failing schedule because ordinary
random sampling can miss that race at this budget.

Generated logs, ITF traces, commands, source hashes, and a JSON result summary go
to ignored `results/`. Use `--out /path`, `--seed`, `--steps`, `--samples`, or
`--jobs` to change a run. A trace count is a sampling limit, not a proof bound.
Apalache bounded checking requires a separate installation; this runner does not
execute it. Historical Apalache claims in FINDINGS.md have not been independently
reproduced by this suite.

## Exhaustive check

Sampling can miss a violation. A case marked `"exhaustive": true` in
`cases.json` is also checked in every reachable state:

```sh
make test-models-exhaustive
python3 models/quint/verify.py --model deletion_settlement
```

This runs `quint verify --backend=tlc`, one case at a time. It needs a Java
runtime on `PATH` (Java 21 was used), and on its first run Quint downloads the
checkers into `~/.quint`. `make test-models` needs neither and does not run it.

A case that should hold passes only when TLC reports a completed search with no
error and, where the case records `distinct_states`, exactly that many distinct
states. A changed count means the model's state space changed: check the change,
then update the number. A negative control passes only on a reported violation.
Mark a case only if its model is finite: TLC enumerates every state and cannot
pick from an unbounded set. A case with `"sample": false` is skipped by the
sampler: it is one that only a complete search decides.

Each case is checked in a copy of its model that keeps only that case's variant.
With every variant in one file, the compiled form of `deletion_settlement.qnt`
is just above the 20 MB input limit of the Apalache release Quint uses to
produce TLA+, and the command fails with `error: error`. A model that imports
another file is checked whole. Copies, logs and a JSON summary go to ignored
`results/exhaustive/`.

A case that exceeds `--timeout` (600 seconds by default) fails. The runner then
stops the Java processes Quint started for it and removes their temporary
files; `verify_test.py` checks this with a stand-in command and needs neither
Quint nor Java.

A completed search covers the model as bounded in its source (for example two
leases), not larger instances, and says nothing about the implementation.

## Model map and implementation status

`current` means the historical baseline modeled in the bundle, **not today's
main branch**. `fixed` means the proposed model variant; it does not imply that
its corresponding product change has shipped.

| Model | Finding / scope | Implementation status |
| --- | --- | --- |
| `lease_death_routing.qnt` | ENG-2126: death races replacement Ready | Fixed in PR #295 |
| `ack_lane_flush.qnt` | ENG-2127: one non-PENDING member poisons a batch | Filtered retry implemented alongside this suite |
| `ack_retry_budget.qnt` | ENG-2127: deadlines, exact evidence, bounded retries | Follow-up model of the implemented retry |
| `lease_settlement.qnt` | ENG-2129: timeout after authenticated Success | Fixed in PR #296; witness wrappers exercise the original race |
| [`inline_callback_completion.qnt`](../../internal/provisioner/operation/testdata/inline_callback_completion.qnt) | ENG-2129: synchronous completion after an inline callback | Fixed in PR #296; remains beside operation regression tests, included by this runner |
| `restore_retention.qnt` | ENG-2130: terminal destination strands retained data | Shared terminal-source eligibility implemented alongside the recovery model |
| `restore_source_recovery.qnt` | ENG-2130: admitted EXPIRED/REJECTED sources must remain recoverable after restart | Shared eligibility used by admission and recovery |
| `close_recovery_routing.qnt` | ENG-2154: recovery resumes a close that a retiring actor never ran | Typed close answer and re-admitting `routeClose` implemented alongside the model |
| `cohort_divergence_close.qnt` | ENG-2155: a close admitted before recovery's cohort-divergence report aborts the pass | Typed cohort-divergence answer implemented alongside the model |
| `billing_ledger.qnt` | ENG-2131: fractional seconds lost at withdrawal | Proposed manifest-ledger change; requires a chain upgrade |
| `custom_domain_handoff.qnt` | ENG-2132: overlapping and restored stale routes | Deferred architectural change; partial-fix mutants are included |
| `billing_fairness.qnt` | ENG-858: reservation contract | Candidate contract, awaiting a product decision |
| `maintenance_commands.qnt` | Maintenance payload, receipt, and recovery consistency | Baseline audit invariants; no new fix claimed |
| `deletion_settlement.qnt` | Deletion by rename: when a caller or a listing reader may settle, with crashes, failed and independent publications, and a recycled project ID | Proposed plan, revision 6; not implemented |
| `deletion_quota.qnt` | Deletion by rename: tombstone size, limit and tombstone lifetime against a leftover writer; project-ID allocation with a kernel check | Proposed plan, revision 6; not implemented |
| [Cross-node restore](#cross-node-restore) | ENG-2307 / ENG-2308, `cross_node_restore.qnt` and `migration_*.qnt` | Proposed protocol. The existing local downgrade gate rejects invalid usage measurements. |

ENG-2128 was a stale comment and unused event cleanup, included in PR #295; it
has no separate model.

## Cross-node restore

The [protocol and Go acceptance cases](../../docs/cross-node-restore.md)
map the checks to the effects that must be serialized. Each model isolates
one decision. The bounds and state counts apply to that model only. TLC
checks the safe variant and requires a counterexample for each deliberately
weakened rule. A failing `never…` property in a safe variant is a witness
that an outcome is reachable, not a guarantee that it eventually occurs.

| File | Bounds and guarantee | Distinct states in the safe variant |
| --- | --- | ---: |
| [migration_reservation](migration_reservation.qnt) | One running or retained source, two generations, one retention slot and one destination booking. Close authorization requires both holds. A pending submission, stale sweep or partial close cannot open an eviction gap. | 793 |
| [migration_source](migration_source.qnt) | One stopped source, two versions of its volume list at the same generation, two requests and a delayed cancellation. Only the settled exact row can be pinned. Protection survives abort and restart until an authenticated successor takes over. | 70 |
| [migration_live](migration_live.qnt) | Two instances, a competing mutation, independent close and retention commits, and a full ordinary history. A delayed close keeps its allowance. Export requires settlement and recovery preserves even a partial rename. | 86 |
| [migration_close](migration_close.qnt) | One remaining replay slot, two instances, two execution generations and three journals. Close recovery must survive release retirement and a lost answer. A stale execution, a different close receipt or a missing release cannot establish settlement. | 80 |
| [migration_custody](migration_custody.qnt) | One funded source and two successive requests. A permanent close and the armed transaction must match before the original pin is issued. Cancellation keeps the original charge through both successors. A copied pin fails after replacement or restart. | 83 |
| [migration_binding](migration_binding.qnt) | One destination key with a retained prefix and two running prefixes. The booking promises room for the stopped record. Binding once requires the same prefix and destination fence. A refund or restart invalidates a copied receipt. | 41 |
| [migration_capacity](migration_capacity.qnt) | Three requests of the same shape on one host under four resource conditions. Recheck the entire stack and full remote charge at admission. Keep holds, ownership and cleanup funded across restart and pool conversion. | 1,647 |
| [migration_booking](migration_booking.qnt) | One migration and two ordinary units. A stale quote, inventory rebuild or lost commit result cannot make the same capacity available twice. Recovery uses the frozen price even if the configured price changes. | 126 |
| [migration_pool](migration_pool.qnt) | One free and one paid request compete on a host changing roles. Stale quotes cannot mix classes. Held, live and retained work all block conversion and removal of a needed profile. | 324 |
| [migration_launch](migration_launch.qnt) | One admitted role. Process creation, supervisor crash, surviving descendants, group identity and durable drain. A dirty receiver stays charged. Witnesses distinguish release after failed creation and crashes in preparation, creation or inspection. | 82 |
| [migration_preparation](migration_preparation.qnt) | One claimed import, copied Go handles and a closing worker guard. Check the booking after taking exclusive access, keep the guard through kernel effects and reject a detached helper that could run after cleanup. | 120 |
| [migration_pair](migration_pair.qnt) | Two channels, one grant per role. Local admission can split across connections. A worker requires the peer’s admission on this connection, a current local session and single use. | 108 |
| [migration_relay](migration_relay.qnt) | One paired stream with two data units per direction. Distinguish a short pipe write, output EOF, process exit, loss of the sender’s terminal notice and an observation from another channel. | 3,310 |
| [migration_teardown](migration_teardown.qnt) | Race cleanup against binding and relay supervision, then abandonment against a blocked or failed terminal write. Require one wait owner and at most one publication attempt. | 16 |
| [migration_wiring](migration_wiring.qnt) | Two sessions contend for one loan. Exclude command inspection while the winner wires pipes. Reject a concurrent foreign loan by its immutable endpoint even after the winner spends its loan or report. Refuse malformed slots and recheck the loan and report after reservation. | 213 |
| [migration_attempt](migration_attempt.qnt) | One recorded claim and two successive exclusive borrows. Bind all copies to the presented command. Exercise replay of a failed first attempt during the second borrow. Recheck through loan and inspection, including a failed start, a returned borrow and a new lock with an identical stamp. | 126 |
| [migration_birth](migration_birth.qnt) | One claim, a pinned executable, group membership and the original child. Distinguish starting the loader, binding its session, admitting a loan and receiving it. Check PID reuse, competing occupants, binding after exit, and changes during setup. | 477 |
| [migration_spawn](migration_spawn.qnt) | One loader or reader and a closing lease. Serialize final placement through descriptor use. Check copied callbacks, a changed command, disabled placement and reuse of a closed number for another group. | 50 |
| [migration_confinement](migration_confinement.qnt) | One claimed role and trusted loader. Check the exact child, endpoint and session, one pinned loan, separate grant and session expiry, queued delivery, detached clones, namespace and propagation order, mount flags, masked data, inherited handles and privilege limits before rsync. | 256 |
| [migration_exec](migration_exec.qnt) | Check real, effective, saved and filesystem IDs, group scope and capability sets across both exec boundaries. Explore a concurrent open between descriptor operations, the filter precondition and an unrelated thread. | 102 |
| [migration_report_admission](migration_report_admission.qnt) | Two commands race a shared sender loan. Check reservation and revalidation, refusal during sending or abandonment, and command ownership at launch and collection. | 128 |
| [migration_report](migration_report.qnt) | One sender, two sizes of inspection report and a bounded queue. Check endpoint closure before exec, single intact descriptor, trailing rights and EOF, producer and receiver seals, command and loan identity, and one notice after a good relay. | 408 |
| [migration_runtime](migration_runtime.qnt) | A qualified pair of executables, linker and library. Check rotation, entry rules, resource bounds, private construction, writer closure, mount flags and refusal through exec. | 1596 |
| [migration_bridge](migration_bridge.qnt) | Early reverse half-close or retained descriptor, buffered data and independent process exits. Require both commands and both pipe endings. Exercise circular wait, lost writes and helper exit after client failure. | 181 |
| [migration_pressure](migration_pressure.qnt) | One blocked relay. Distinguish a peer abort behind queued data, a silent partition and a TLS half-close. Check interrupt requests at each observation, stalls after output ends and cancellation before restoring normal close. | 201 |
| [migration_result](migration_result.qnt) | One private result pipe. Check atomic submission, clean exit, complete reads, exact stage and input commitments and immediate EOF. Exercise a busy pipe, a leaked writer, a suffix and missing or failed output. | 267 |
| [migration_verification](migration_verification.qnt) | One joined import with possible surviving writers, one bounded local reader and one result channel. Distinguish start grant and session expiry. Spend the slot before validating the input and directory access. Recheck full custody at creation, loan and result acceptance. Include changing ownership, both exit orders and recovery after a crash during creation. | 5,344 |
| [migration_window](migration_window.qnt) | One claimed role with grant expiry at tick 2 and session expiry at tick 1, 2 or 4. Allow bounded work after grant expiry on its original connection. Prevent substitution, late starts, timer resets, late success and early refunds. | 570 |
| [migration_stream](migration_stream.qnt) | One volume and two attempts, with independent exporter and importer. Launch consumes the current grant once, even across restart. A missing handle cannot prove a surviving process has drained. | 288 |
| [migration_epoch](migration_epoch.qnt) | Two hosts, two issued transfers and independently delayed grants. Retire even an unused epoch on both hosts before retry. A worker exit alone leaves the staging charge in place. | 381 |
| [migration_fidelity](migration_fidelity.qnt) | One quiet instance, four identical files in two link groups, a nested marker name, a symlink and 18 copy scenarios. Check project and metadata policy on each host, preserve holes, reject external links and bind the comparison to this attempt. | 20 |
| [migration_stage](migration_stage.qnt) | One XFS import, a competing allocation and a stale attempt. Check independent marker, inheritance and quota readbacks. Check supervised exit, rebuild ID exclusions across restart and restore project charges when a lost unlink revives a stamped inode. | 292 |
| [migration_export_usage](migration_export_usage.qnt) | Both copies of an export use the last observed block and inode counts. Retire both copies after a failed observation. Lost custody takes precedence over cancellation and growth after fit invalidates the read. | 44 |
| [migration_import](migration_import.qnt) | Two instances, one worker and two transfer epochs. Revoke and drain before checking or discarding. Only synchronized, complete data survives a host crash and only a whole adoption can be published. | 230 |
| [migration_pins](migration_pins.qnt) | Keep both XFS objects open across the storage postcheck and one receiving action. Check reused inode numbers, child and parent bind mounts, lost scope, duplicate delivery and descriptor cleanup. | 30 |
| [migration_attachment](migration_attachment.qnt) | Match an empty stage and the original setup receipt. Require populated storage independently of authentication. Recheck the same files, quota, allocation, bindings and store at loader and reader creation, both submissions and result acceptance. | 117 |
| [migration_export_root](migration_export_root.qnt) | Select either volume. Require a known startup mount at writer inventory and both measurements, including the interval before the selected pair is open. Check existing writers, namespace and physical exclusion, quota fit, grant, store, files and project before lending the root. | 293 |
| [migration_writers](migration_writers.qnt) | Inspect the unfiltered Docker inventory under both reservations. Exclude an outstanding launch by namespace or physical alias, a writer bound before rename, writable parent, writable submount under a read-only or renamed root, a chain of links hiding a pre-rename writer and an unresolved mount. Check both journal observations and the live claim before the first read. | 432 |
| [migration_source_pin](migration_source_pin.qnt) | Bind the selected files to one exclusive borrow and command. Check replacement, repeated use and revocation during a storage inspection before process creation or root submission. Check failed capture, failed attachment and custody loss while attaching. | 51 |
| [migration_export_return](migration_export_return.qnt) | Join the child and both pumps in any order, validate the private report and send the terminal notice. An occupant can linger through publication and drain before completion. Record authority at each effect and occupancy at each empty-leaf check. Draining cannot restore lost authority. Require inspection after cleanup and recheck the same empty leaf, link and borrow at return. | 870 |
| [migration_release](migration_release.qnt) | Rotate the local worker configuration before and after taking a claim. Check one loader, role, runtime and reader revision per attempt. | 30 |
| [migration_import_return](migration_import_return.qnt) | Follow the receiver and reader through cleanup and storage inspection. Permit an earlier journal change to survive both worker and file inspection. Require the original stage, borrow, session and live claim at the final journal check. | 90 |
| [migration_opening](migration_opening.qnt) | Both roles can race storage exit or panic with one active call. Seal copies, cancel and join before returning the exclusive borrow. Distinguish a session lost during storage from delivery of cancellation. | 838 |
| [migration_storage_return](migration_storage_return.qnt) | One storage callback around a local transfer. Keep inspection and setup separate from launch. Require the exact receipt, successful storage postcheck and live original caller, session, borrow and journal after the wait. Recheck the storage caller and worker domain after the exclusive borrow ends. | 1,571 |
| [migration_dispatch](migration_dispatch.qnt) | Check both roles, receipt ownership, journal and earlier deadlines. A returning or panicking adapter cancels before the domain joins a sender, preparation or receiver. Cleanup needs a responsive borrower and fair retirement and unlock. Keep both claims charged. The deadline model checks detached, earlier, equal and later storage deadlines with delayed timer delivery at entry, issuance, journal confirmation and after releasing the worker domain. | 674 / 143 |
| [migration_adapters](migration_adapters.qnt) | Two XFS storage owners around the same exchange. Keep reservations and pins until their independent checks finish. Distinguish the final inspection, journal confirmation, close and return. Exercise late shutdown, cancellation, store loss and failures on either host. | 485 |
| [migration_retirement_inventory](migration_retirement_inventory.qnt) | Retire a confirmed or detached generation while an inventory or callback holds an older observation. A sibling can resume work while the disputed owner remains quarantined. | 1,770 |
| [migration_retained_placement](migration_retained_placement.qnt) | Reopen a confirmed typed placement with its lifecycle active or consumed. Distinguish a terminal callback from inconsistent rows and forbid a second publication. | 146 with faults, 21 for progress |
| [migration_adapter_commit](migration_adapter_commit.qnt) | Check both original lifetimes at the journal writer even if notifications lag. Separate a durable write from permission to acknowledge it. | 396 |
| [migration_durable_receipt](migration_durable_receipt.qnt) | Distinguish delayed writer errors from independent reader and barrier errors. Check private metadata ordering, original handles, the last storage observation and single-use dispatch. | 443 |
| [migration_prefix](migration_prefix.qnt) | Two durable volumes and three epochs. Reinspect recorded members. Require fresh drain evidence for the exact interrupted attempt before reclamation, even after another restart. Check drain and physical removal separately. Require an empty recorded prefix and no remaining trees at refund. | 3,008 normally, 7,668 with a missed removal, 3,296 with a pending record |
| [migration_receipt_commit](migration_receipt_commit.qnt) | Second private instance after an unused epoch. Separate signed drain, exclusive storage recheck, atomic ordered append and acknowledgment. Lose either reply, drop a volatile comparison on restart and recheck a recorded member before reporting it. A failed inspection or canceled commit releases the pin under fair cleanup. A fresh caller must acquire a new pin and inspect again. Authenticate the worker stamp at drain and append, including both retries. Stable progress requires fair drain, inspection and publication. | 1,210 |
| [migration_receipt_recovery](migration_receipt_recovery.qnt) | Reconstruct only a committed member from a retained or bound booking. Check initial receipt origin and stopped cohort at lookup; bind phase and cohort changes thereafter to the owner revision inside `epochJournal.checksum`. Linearize lookup and confirmation at the locked journal read (capturing `checkedStamp` so journal advances and owner updates may interleave while `Checked` or `Reported`), then recheck the caller on return. Distinguish busy (`ErrTransferBusy`) from stale/conflict (`ErrTransferConflict`) refusals, cover re-indexed volume aliasing, all scope/member fields, member-2 retirement invalidation and repeated confirmation. Under fair scheduling each call finishes; a fresh retry after a transient failure or settled busy row succeeds under stable conditions. | 12,598 |
| [migration_recovery_reader](migration_recovery_reader.qnt) | One charged prefix, two local reader claims, one transfer retirement and one accounting or group interruption. Protect against stale releases, a crash during process creation and a late orphan. | 540 |
| [migration_reader_return](migration_reader_return.qnt) | Require the original live caller and lease, the latest exclusive borrow, a clean exit, vacancy and the exact local reply. A paired result or a reopened group cannot replace them. | 921 |
| [migration_reader_checks](migration_reader_checks.qnt) | Demand a fresh answer to each of the three custody calls. Reject omitted and replayed answers and join a started child on refusal. | 301 |
| [migration_recorded_set](migration_recorded_set.qnt) | Recheck all committed members in order. Require the same owner, the current pass and exactly two reader transitions per comparison. | 3,412 |
| [migration_private_seal](migration_private_seal.qnt) | Seal only the freshly compared, excluded set at the current booking. Reconcile an interrupted write without exposing the data or refunding the booking. | 330 |
| [migration_private_reservation](migration_private_reservation.qnt) | Bracket physical inspection with two launch and journal checks. Require fresh replies from the same reservation attempt and device. | 668 |
| [migration_handoff_snapshot](migration_handoff_snapshot.qnt) | Preserve the exact layout under one private seal, spend prepaid journal bytes only once and recover a committed layout without A. | 1,540 |
| [migration_fit](migration_fit.qnt) | Two volumes. Exact byte and inode boundaries pass. One excess, expansion on B, unreadable usage or a durable-to-scratch transition blocks the whole seal. | 5 for exact fit, 2 per refusal |
| [migration_target](migration_target.qnt) | Two possible signed transaction identities and one competing uploader. Restart permits replay of the same signed bytes. Only one distinct broadcast and one creation can reach the chain. Cancellation resolves outstanding work and target binding excludes uploads. | 710 |
| [migration_lease_pair](migration_lease_pair.qnt) | Acquire both lease claims or neither, fence inventory and check ownership before each restore transition. | 184 for inventory, 142 for dispatch, 736 combined |
| [migration_creation_read](migration_creation_read.qnt) | Identify the new lease from one registered transaction, its creation event and the exact bytes on the expected chain. | 255 |
| [migration_pending_read](migration_pending_read.qnt) | Read and consume a terminal source, pending target and timeout at one current height with time left for activation. | 2,896 for reads, 3,901 through delivery |
| [migration_recovery](migration_recovery.qnt) | Two imports, eight disk units, one recovery allowance and a full five-entry history rolling down to three. Reaping stays charged. A failed activation keeps its protected set even at the ordinary retention cap. | 50 |
| [cross_node_restore](cross_node_restore.qnt) | One provider, two independent hosts, one stopped generation and one target. Durable promises precede commit. A cannot revive after commit. Deletion requires custody on B, including after failure with newer writes. | 3,072 |
| [migration_export_inspection](migration_export_inspection.qnt) | Refuse unrelated pins without consuming the owner’s view. Retire all copies on matched failure and drain live checks before a private final read. | 99 |
| [migration_sync_window](migration_sync_window.qnt) | One comparison and one callback. Join in-flight storage work and accept only the original result after successful sync. | 2649 |
| [migration_sync_guard](migration_sync_guard.qnt) | One owner check around a locked read. A contended closer cancels work before joining the holder. | 528 |
| [migration_restore_admission](migration_restore_admission.qnt) | One restore, two copies and a foreign registry. Track placement rollback until it returns. Only the issuing pair may release the pending source. | 171 |
| [migration_command_claim](migration_command_claim.qnt) | Two claims on one open Idle lease and up to two births. Reject already-bound claims before entering `withBirth` so fresh borrows stay unspent. Require a read-only binding check after custody returns nil, failing before `cmd.Start`, `submitLoan` and `publishReport`. Distinguish failed start, failed publication after the loan and failed teardown after publication. | 460 |
| [migration_export_drain](migration_export_drain.qnt) | Settle a claimed sender under the original vacant group. Retain the source pin across a lost reply, replay and a later epoch. | 588 |
| [migration_export_close](migration_export_close.qnt) | End exports at the exact last settled epoch. Hold the protected source through abort, lost replies and restart. | 690 |
| [migration_generation](migration_generation.qnt) | Two reusable slots, four generations and repeatable retirement commands. A delayed command for an earlier visit cannot delete the latest data. | 7 |

The capacity example uses two CPUs and a 3:2 ratio on the elastic pool
only. Those are illustrative values. RAM, disk, inodes and paid CPU remain
fully charged. This checks admission arithmetic and exclusion. It cannot
establish acceptable latency or throughput. The import model abstracts the
results of content, metadata and quota checks. The fidelity model refines
one instance under quiescence. It assumes trustworthy local observations
and collision-free comparisons. Its rewiring case preserves every file’s
link count and bytes while changing which paths refer to the same inode.
It checks an exact copy and a copy that also sparsifies an allocated
zero range. It does not model kernel extent reporting or rsync’s encoder.
The relay model assumes ordered, authenticated frames on one connection.
Process exit can precede the delivery of buffered output. An end frame
can precede process failure. A successful transport observation requires
both directions to finish, a clean local exit and a terminal message
from the sender on this channel. The model checks cumulative payload
limits, disconnect before an end, and ordering at both emission and
receipt of the notice. It does not check a rate in wall-clock time,
framing bytes, cryptography, eventual progress or process isolation.

The target model deliberately
allows the chain to expire a lease between observation and commit. The
ownership model must keep the data even then.

Use the [simulation](#run) and [exhaustive](#exhaustive-check) commands
above. To inspect one group, run
`python3 models/quint/verify.py --model cross_node_restore` and read the
per-case logs in `results/exhaustive/`.
The cases that require a specific long interleaving run only under TLC.

### Retiring during inventory or callback settlement

The [retirement model](migration_retirement_inventory.qnt) tracks a
confirmed generation, its placement revision and an unrelated lease in
the same sweep. Teardown can consume an attached generation or remove
a detached one. A committed retirement must fence the older sweep for
just that lease. The sibling must still record its observation. Projection
can finish before retirement, after a failed write or after a duplicate
retirement. The oracle uses the order of events. The store compares
per-lease revisions against the cutoff captured at the start of the sweep.

If a live generation outlasts placement deletion, only an exact report
can rediscover its owner in this model. A conflicting generation leaves
the placement disputed through restart and a later exact report. With
the placement still attached, the same contradiction preserves the
teardown owner. Both cases withdraw lifecycle authority.

A rejected read can leave one owner on hold. A complete, matching
provision from the sole reporter can lift that hold during an operation
or after restart; once idle, a complete sole retention report can also
lift that hold without reviving lifecycle authority. In-flight trusted
rows that cannot reaffirm ownership are excluded; repeated retention or
partial-principal reads on a held busy owner preserve that hold without
stalling unrelated sibling admission. A contradiction on a held revision
must survive ticket return and restart. It revokes settlement and source
access immediately. The next exact sweep records the dispute or
quarantines the live generation while preserving the known teardown
owner. A sweep predating retirement cannot poison the newer revision. An
idle contradiction, a second owner, or a contradictory provision paired
with retention creates a lasting dispute. Placing or clearing a hold
advances the placement revision, so a fresh local source reservation
succeeds after hold recovery while the pre-hold source plan is rejected;
retirement alone preserves the pre-hold plan. The model separately checks
callback refusal. These checks confer no dispatch rights.

An independent probe asks whether the sibling can start work. An exact
report already covered by the durable record permits admission even with
a ticket outstanding. An unaccounted positive keeps the recovery marker
across ticket return and restart. This includes a wrong generation from
a sweep that crossed retirement, even though it cannot dispute the newer
owner. The model permits one further sweep with complete coverage after
a fence, hold or dispute. The next report is exact, a repeated retention
or partial-principal read on a busy held owner, or, while the registry
is still waiting after a tenant mismatch, another tenant or provider
mismatch. Committing the denial restores sibling admission without
requiring a callback from the disputed owner. The model requires progress
only once this second sweep starts.

A callback ticket can span both retirement and projection. Each settlement
compares the store slot with the caller's ticket and the bound revision.
The caller must return the ticket even after revocation. A stale return
must leave a replacement in place. The model bounds this to a single
replacement and covers a confirmed callback. It excludes a new generation,
unresolved attempts, overlapping sweeps, crashes during collection and
actual I/O. A sweep begun while live has exact, wrong-generation or legacy
evidence. No new sweep begins after deletion of a detached generation,
even if a backend could report the old copy again.

The [124 schedules](migration_retirement_inventory_test.qnt) exercise
successful and failed returns, restart, both orders of seal and retirement,
repeated busy-hold reads, pre-hold plan invalidation, and sibling admission
before and after recovery. The 73 exhaustive checks cover safety, 40
mutations, 26 reachability witnesses and six temporal checks.

### Reopening a retained placement

The [retained placement model](migration_retained_placement.qnt) starts
with one confirmed typed operation and allows two restarts. A deprovision
callback consumes the right to publish once. The placement can still refer
to that generation while the source holds retained data. Reopening must
preserve the tombstone and reject maintenance and operation recovery.
Deletion here covers cleanup after retirement. This also removes the
consumed lifecycle row. Explicit deletion of a live placement can leave
detached teardown authority in Go. That flow and explicit deletion of
quarantined rows are outside this model.

The model permits one inconsistent row during downtime. It distinguishes
an unknown legacy principal from a contradictory one. Reading the
original request for comparison requires an exact principal and confers
no right to restore. The backend reservation, placement revision, chain
evidence and both physical identities are independent checks outside
this model. The progress run excludes inconsistent rows and deletion.
It assumes eventual reopen and delivery of an exact terminal callback.
It makes no delivery promise after consumption.

The [51 schedules](migration_retained_placement_test.qnt) exercise
duplicate and stale callbacks, mismatched generations, explicit
quarantine and reopening after deletion. A later success cannot erase a
failed authority check. A refusal after deletion must come from a new
callback. The 34 exhaustive checks include 21 mutations, eight
reachability witnesses and three temporal checks.

### Retained source inspections

The [pin model](migration_export_inspection.qnt) starts after the worker
has bound the retained files to the source. Copies share one inspection
slot. An empty or foreign pin records a rejected probe without touching
the slot. A matched failure or panic permanently retires it. On return,
the owner stops admitting checks, waits for any active copy and uses a
private final observation. The model abstracts the mutex and the contents
of the XFS checks. It assumes that a running check can finish.

Both `make test-models` and `make test-models-exhaustive` check the CLI
version before running five [fixed schedules](migration_export_inspection_test.qnt).
One follows a rejected pin through a successful matching check and
return. This deep witness also runs under TLC because random sampling
can miss it. To reproduce just these checks from the repository root, run

```sh
python3 models/quint/run.py --model migration_export_inspection
python3 models/quint/verify.py --model migration_export_inspection
```

### Returning a synchronized stage

The [sync window](migration_sync_window.qnt) starts after the worker
has compared a single private stage. The storage owner can try sync
once. Returning early must join any in-flight work and discard its
result. A copy of the same handle names the original issuance. An
identical set of observations under a different pointer cannot replace
it. The [fixed schedules](migration_sync_window_test.qnt) include a
race with callback return, stale authority and substitution. Even an
original result must be discarded on a callback error or panic.

A wrong pin does not spend the attempt. The first failed owner check
does. Even a rejected copy can briefly hold the lock. If closure sees
contention it signals closing, waits for the holder, then discards any
receipt. A rejection completed before closure leaves the result intact.
A successful final check and the assignment of the receipt are separate
steps. Closure or revocation between them can leave an issued token
that the receiver must reject.

After a successful sync, cleanup may cancel the storage step. The
earlier deadline still binds the receiver along with the caller,
journal, domain and original session. Closing assumes that the closer is
scheduled and an active operation eventually returns. Signaling closure
does not forcibly stop arbitrary storage work. Three temporal controls
drop progress of the operation, signaling or joining independently.

The model groups the XFS operations, checks on the borrowed permit and
its retirement into the storage result. A copy that misses the lock
has no effect. Rejected attempts after the closing signal are omitted
because they cannot change acceptance. For progress they must unlock
promptly and allow the closer to acquire the mutex. A failed initial
owner check also holds the mutex in Go. Its atomic step here assumes
the check and loan retirement finish without issuing a receipt.
Deterministic schedules and TLC cover the issuance, attempted reissue
and acceptance paths, including a rare second start. Sampling also
exercises the shorter refusal controls. This model grants no journal
progress, cleanup, activation or refund.

The [owner check](migration_sync_guard.qnt) expands one wait inside
the window. A check samples the owner while holding the journal lock.
An owner change before that read invalidates the comparison. A change
after it leaves the observation intact. The original attachment, worker
domain, storage step and retained work must still be live on return,
even when cancellation has yet to propagate or a deadline has elapsed
before a timer fires. Passing a check does not authorize a receipt.

The [guard schedules](migration_sync_guard_test.qnt) include work
blocked until cancellation and an overlapping check that finishes
before the signal. Separate controls ignore that signal at entry and
return. The deadline witness requires both delayed timer delivery
and no closer cancellation. A contended closer cancels before waiting for the
borrow. The outer window discards any racing result. This model
allows one lifetime loss, one owner change and one borrower. It
assumes that cancellation can unwind the borrower. Omitting the
signal or permitting an early release violates the protocol.

### Consuming restore admission once

The [admission model](migration_restore_admission.qnt) follows one local
restore from reservation to refusal or return. Two callers can present
copies of the same preparation or admission. A zero value and a ticket
from another registry go through the same take, pair check, join and
refusal predicates as a local ticket. A live pair alone cannot authorize
an unrelated source reservation. The owner of an admission can still
unwind after losing either lease. A provision ticket can be presented
to restore admission. The separate provision dispatch path that rejects
a restore ticket is outside this model.

Placement can record a target between the pair check and a failed join.
A successful write leaves a copyable claim even after rollback removes
the target. Replaying it cannot undo a dispatch or restart cleanup. An
admission refusal takes its own ticket before releasing the pending
source or rolling back the attempt. A joined dispatch instead keeps its
ticket while undoing placement. Both paths retire the tracked operation
only after the store returns. A positive inline callback releases the
source immediately while the synchronous call still blocks drain.

The model records when a reservation changes, whether a write was
denied or accepted, and whether the pair was still held at write and
confirmation. A mismatch while the pair is held cannot witness a
replacement after release, even if the pair is released later. Cleaning
up a pending reservation cannot witness rollback of a written attempt.

The model covers successful local rollback. It assumes the same source
and target except for the explicit reservation substitution. Ambiguous
backend results, failed storage updates, restart and cross-node custody
have separate obligations. The [107 schedules](migration_restore_admission_test.qnt)
include replays during and after both cleanup paths. The 62 TLC cases
cover safety, 35 mutations, 20 reachability witnesses and six temporal
checks. Fairness begins after a winning take. A refused replay cannot
satisfy the progress assumption at a later phase.

### Competing launch claims

The [command claim model](migration_command_claim.qnt) bounds one open
`Idle` lease to two claims and two births. A borrow can close without
spending either birth. A pre-birth refusal leaves the same borrow usable
by an unbound claim. Closing the borrow clears that reuse witness.

Each `CheckAttempt` pairs the claim and command under the lease mutex.
Both orders of two checks within one callback and a change of claim
between start and root loan are possible. A callback that propagates
the competing check's failure denies the effect. Ignoring the losing
check leaves the winning binding intact. If neither binds, the wrapper
sees the same state as an omitted check. The read-only wrapper requires
that pair at start and inside `lendRoot` before `submitLoan`. Return
checks use reciprocal ownership after teardown. An independent invariant
compares the accepted claimant with the caller. Restoring the old
one-way check admits a second claimant and a wrong return. The
`originalClaimant` control demands that wrong return. Separately,
`lostCommand` lets the original caller return after a second claim
takes the reverse pointer. Only the caller can return in this control.
In `lostFirstOwner`, the caller takes the reverse pointer from the
first winner and retains it through return. The oracle records the
first winner independently and checks start, loan, publication and
return. Both controls must violate `noInvalidReturn`.

The read-only wrapper must preserve the owner's bindings. A pure forward
write can burn an unbound claim even when the reverse check denies start.
`forwardOnly` isolates that error. `wrapperBinds` also bypasses the reverse
check, and `wrapperCalls` binds a pair after an omitted owner check.
Preparation, start, publication and teardown can fail independently.
Failure withholds the publication while preserving every spent claim.
Separate controls catch leaking a failed result and accepting that leak.

The positive `bindingSticky` check covers every behavior, even a stuck
birth. Four controls clear one claim and command pair on close. Each must
show a violation on a fair infinite behavior (`stickyOnFairTrace`).
This demands a loop in addition to the finite prefix that already
demonstrates a lost binding.

This model fixes the peer, device and lease, and only enters on a clean
borrow. The [attempt model](migration_attempt.qnt) separately covers
unspent and spent attempts, closing and reopening with an identical stamp, and
checks after return. Lease, peer and device mismatches are Go guard checks
outside this model.

Both `make test-models` and `make test-models-exhaustive` run fourteen
[fixed schedules](migration_command_claim_test.qnt) after checking the
CLI version. To run just this model from the repository root:

```sh
python3 models/quint/run.py --model migration_command_claim
python3 models/quint/verify.py --model migration_command_claim
```

### Claimed sender recovery

The [export drain model](migration_export_drain.qnt) follows one sender
through a launch claim, a fork that may still be invisible, and an empty
group. The journal check needs the original group and lock, even when the
same claim has already drained. An empty replacement and a revoked unused
admission cannot substitute. The caller deadline and signed grant can
expire independently. A committed drain preserves the source pin and
settles only the epoch observed in the transaction. A newer epoch can
start before that result is reported. After a lost reply, a fresh request
for the old epoch must refuse if the journal has moved on.

TLC reaches 588 distinct states for both safety and conditional progress.
Fifteen safety mutations, seven reachability witnesses and four missing
fairness controls complement the positive checks. The [35 schedules](migration_export_drain_test.qnt)
exercise replay after process restart on the same boot, an overtaking
epoch, and refusals before and after commit. The group and signature
checks stand for their Go implementations. The model does not assume the
worker exits or the original group remains available.

### Closing exports on the source

The [export closure model](migration_export_close.qnt) starts with a
missing, retired, admitted, claimed or drained grant. A separate command
can close the set only after the last named grant was retired unused
or drained. The worker group issued at launch is tracked independently
of the stamp in the journal. A stop must preserve the exact group, or
the absence of a group if nobody launched. The command carries no
worker stamp. It cannot attest to a journal already corrupt at entry.

A newer grant can win the race before the write. The model records the
reason for a refusal at the locked read, so a later change cannot explain
a refusal retroactively. Once the write commits, A rejects even a higher
epoch for this pin. An abort can still leave the source in protected
recovery. An earlier success reports a historical stop. It cannot decide
custody or prove delivery on B.

The outcome tracks this invocation separately from the owner row.
If staging succeeds, a lost reply can leave a committed close. Failure
inside the write helper rolls the transaction back. A replay can only
observe the prior close. Neither a rollback nor a failed replay reports
an uncertain write, even if a peer commits or aborts before the reply.

The model covers two epochs, one restart and one competing close. It
abstracts authentication and atomic owner updates. The [78 schedules](migration_export_close_test.qnt)
include worker substitution, stamp loss, both sides of a lost reply,
a competing close, an interrupted retry and a delayed abort. TLC reaches
690 states for safety and termination, and 373 for stable recovery.
The suite includes 35 safety mutations, 19 reachability witnesses and
four controls that each drop a fairness assumption.

### Acquiring both lifecycle claims

The [lease pair model](migration_lease_pair.qnt) covers one registry
with two UUIDs in lexical order and at most two successful pair issues.
Either lease can be the source. A failed acquisition reports the first
busy UUID in lexical order and changes neither slot nor inventory fence.
A copied pair from another registry or a previous issue releases nothing.

`inventory` interleaves single claims, pairs and an observation taken
between any two operations. Track which leases changed since that
observation separately from the fences installed by the registry.
`dispatch` checks the current pair at registration, durable admission,
join, backend binding and call entry. A lost pair can still unwind.
`together` allows the source to be reused after release while the tracked
target remains busy. Installing or removing an operation fences the
target again, including when inventory ran during the call. Skipping
the installation fence is visible in the history at installation. A
later release or retirement could otherwise mask that missed fence.

A registry lock makes each slot change atomic. The model abstracts a
store admission and its subsequent join as separate steps. It checks
the ownership needed to progress between them. It does not model a
shared lock with storage, durable recovery, remote activation or a
migration decision. A return includes eventual settlement of an
accepted call. Drain progress assumes no further recovery traffic.
In the combined model independent claims admitted before closure must
also return. Either occupied slot alone can delay drain, even after the
pair and the tracked operation are gone.

The [70 schedules](migration_lease_pair_test.qnt) include both conflict
orders, opposing claims, old tokens, mismatched source records, release
at each preparation boundary, drain during a call and inventory before
settlement. A replay encounters free slots, an ordinary claim or another
pair. Stale release and initiation tests change only the generation. Each schedule
keeps earlier failed comparisons visible through subsequent actions.
The 52 exhaustive cases cover three safety checks, 26 mutations, 16
reachability witnesses and seven temporal checks.

### Reading a registered creation

The [creation read](migration_creation_read.qnt) refines the observation
in [target registration](migration_target.qnt). The provider has already
recorded one signed transaction hash. A successful result must have that
hash, a positive height and one creation event. Each required attribute
has one value. Match the tenant, provider, number of ordered items and
sealed manifest digest. Take the new UUID from the event and exclude
the source. Check the same height on the expected chain and exactly one
copy of the registered bytes in that block.

The model assumes a trusted node and abstracts byte equality under the
registered hash. Two matching fixtures vary the height and created UUID.
Each bad fixture changes one fact at a time. Missing RPC evidence and a
contradictory response are distinct failures. Neither changes the durable
registration. Restart discards both partial and completed observations.
The new client must read both records again. The reader checks the
original caller at each RPC and through the reply. The observation does not
establish current lease state, time remaining, exact items or permission
to bind. This model has no broadcast, placement or cleanup action.

Separate controls cover zero and multiple creation events, a missing
UUID and reuse of the source UUID, missing and incorrect manifest
hashes, and zero and multiple copies of the registered bytes. Each
mutation can admit only its own faulty case. Eight schedules check
that the other bad input still fails. Cancellation controls also
check the classification of a failed RPC. A completed response cannot
supply evidence to a reader on a later boot.

There are [75 schedules](migration_creation_read_test.qnt), 31 safety
mutations, ten witnesses and six controls that each remove one fairness
assumption. TLC visits 255 states for safety and termination and 179 for
recovery under a stable retry.

### Checking the pending window

The [pending reader](migration_pending_read.qnt) starts from creation
evidence on the same client. The opening tip must belong to the same
chain and be at least as recent as the creation block. At the creation
height the block ID and timestamp must also match. A later height must
have a different block ID. Require a terminal
source and a clean PENDING target. The timeout and both leases must
use the opening height. Check the chain, height, block ID and timestamp
again before returning. A moving tip discards the whole read.

The trusted node supplies the facts. The model represents a failure at
each of the five RPCs. It combines the three height-pinned replies in
one step, in request order, because they have no effects and no partial
reply escapes. When more than one fault is present, an earlier refusal
survives a later outage. Cancellation can interrupt each phase. An invalid request,
a contradictory record, unavailable evidence, a lost caller and an
exhausted budget have distinct outcomes. The model abstracts the wire
format and item validation. It grants no placement or transfer authority.

Each of activation, readiness, callback, acknowledgment and safety
margin needs a positive reservation. The sum must be strictly below the
timeout ceiling. Use the earlier of the operation cutoff and creation
plus the current timeout. Require strictly more time than the full
reservation. Count elapsed work from the later of the starting wall
clock and chain time. Also charge any later reading of the wall clock.
Independently bound the initial skew, elapsed read time and final skew
by the margin. A backward clock step cannot earn time. The fixtures
exercise jumps in both directions, two margins and up to three seconds
of elapsed work per attempt.

A retry reacquires the creation evidence and the complete query on
a new client. It carries elapsed time into its new local clock and
keeps the original cutoff. The retry fixtures assume no clock rollback
across reboot. One schedule restarts at the new tip after it moved.

A successful read can age before use. At an arbitrary invocation of
`CheckedLeases`, match the issuing client, query, creation block, cutoff
and each budget component. Redistributing an equal total is a different
request. Charge all elapsed time up to delivery, including the copy, and
recheck both directions of wall clock skew. Require strict room against
the original deadline. The model checks one invocation per observed read
because checking a copy leaves the underlying evidence unchanged. It
allows a restart to discard an unconsumed observation. A completed
probe ends this trace. Reboot cannot erase the consumer's elapsed time.
Separate controls expose skipping the initial read time, accepting an
over-age result and relying on an old block despite ample budget.

The [240 schedules](migration_pending_read_test.qnt) include equality at
the cutoff, independent clock jumps, competing errors and a restart
before use. The 135 TLC cases include two safety checks, 90 mutations,
31 witnesses and 12 temporal checks. TLC reaches 2,896 states for a read,
1,909 for stable retry and 3,901 through delivery.

### Conditional progress

```sh
python3 models/quint/verify.py --temporal-only
```

Each temporal case pairs `--temporal` with the ordinary safety invariant on
the same finite graph. A temporal entry in `cases.json` names one property,
sets `exhaustive` to true and `sample` to false. The runner requires TLC's
complete temporal pass for a positive result. A negative control must
produce a temporal counterexample with a loop or infinite stuttering.
An invariant failure, deadlock or failed translation fails that control.

[Quint's `leadsTo`](https://quint.sh/docs/builtin#leadsto) requires every
occurrence of a condition to be followed by its outcome, possibly immediately.
[`weakFair`](https://quint.sh/docs/builtin#weakfair) requires a continuously
enabled action to make a state change eventually. Fairness applies to the
named recovery commands. Polling forever cannot substitute for delivery.

| Model | Trigger | Required progress | Assumptions |
| --- | --- | --- | --- |
| `migration_export_inspection` | Callback returns or unwinds | The owner finishes or refuses the source. | The running copy can finish and the owner can retire the slot under weak fairness. Admitting new copies after return and restoring the slot on their release can starve the owner. |
| `migrationStorageReturn` | The journal confirms the local storage result | The owner accepts it or refuses it after retiring the opening. | The exclusive borrower returns and the final decision runs under weak fairness. |
| `migrationDispatchDeadline` | The journal confirms the exact adapter result | Dispatch accepts it or refuses it after the join. | Weak fairness for the final check after worker release. A late timer cannot keep an expired result live. |
| `migration_adapters` | Caller cancellation or backend shutdown during a live receive | The receiver refuses the result and closes its pins. | Weak fairness for delivery of cancellation and for cleanup. Pending storage and journal calls must eventually return. |
| `migration_retirement_inventory` | A sweep starts or a ticket is held. A second sweep starts after a sibling was refused. | The sweep finishes and the ticket is released. The covered retry admits the sibling. | Weak fairness for sealing and projection. Drain also needs fair ticket return. Sibling admission needs a fair probe. Retirement may never commit. |
| `migration_retained_placement` | One confirmed generation awaits deprovision | Its publication right is consumed exactly once. | At most two restarts, no competing deletion or inconsistent row, weak fairness for recovery and the exact callback. |
| `migration_adapter_commit` | Waiting at the journal with the stage pinned | The adapter returns a result or a refusal and releases its pins. | Weak fairness for the writer check, write, detach and answer. Cancellation callbacks can remain pending forever. |
| `migration_sync_window` | Adapter returns | The window closes after joining any storage work. | Weak fairness for storage completion and the closer. Separate controls stall the holder, signaling or joining. |
| `migration_sync_guard` | Contended close | The holder returns before the window closes. | A scheduled closer signals cancellation, canceled work returns and the closer joins. Each assumption is checked separately. |
| `migration_restore_admission` | A caller consumes the preparation ticket | The restore unwinds or finishes. | Independent weak fairness for the winner's preparation and join, dispatch, call return, placement rollback and retirement. |
| `migration_command_claim` | Birth starts or exclusive borrow opens | A birth settles to `Returned` with weakly fair `advance`. Release to `Idle` also requires weakly fair `closeBorrow`. Bindings persist unconditionally. | Re-entering `Birth` on refusal can starve release. Clearing a bound claim on close violates `bindingSticky` without violating state invariants. |
| `migration_export_drain` | Drain requested, with at most one lost response | Return success or refusal under weak fairness for request, transaction, reply and reopen. | Removing any one obligation permits indefinite stuttering. No fairness on worker exit is assumed. |
| `migration_export_close` | A close command arrives, or a matching closed owner reopens | A request settles. A fresh command after restart can recover the same stop. | Weak fairness for the write and the answer. Successful replay requires a stable closed owner, successful readback and a fresh matching command and caller that stay live through the reply. |
| `migration_lease_pair` | A registry closes during a restore | Both claims and the operation eventually leave the registry. | Weak fairness for releasing the pair, aborting a remaining preparation and completing a started call. Combined drain also requires each independent slot to return. No new recovery traffic. |
| `migration_creation_read` | One registered lookup, with at most one restart | The call settles. On retry the reader can recover the UUID from complete matching evidence. | Weak fairness for the result, block and reply separately. A successful retry also needs a live caller and the trusted node to return both exact records. |
| `migration_pending_read` | A bounded read of one lease pair, with one optional retry and a consumer | Each read settles. An observation is checked or discarded on restart. A retry can return a fresh observation. | Weak fairness for the initial tip, paired reads, tip confirmation and reply separately. The consumer needs its own fairness assumption. Successful retry also requires a live caller, matching records, a stable tip and enough time. |
| `migration_recovery_reader` | Reader supervisor lost | The reader hold is eventually retired without restoring a result. | The original group and ledger become available, any pending creation resolves, an orphan exits and reconciliation runs. |
| `migration_recovery_reader` | Cancellation while the supervisor is live | The hold is eventually retired by the supervisor or by reconciliation after a crash. | The same assumptions as for a lost supervisor, plus a live supervisor eventually attempting retirement when enabled. |
| `migration_reader_return` | A local reader has received the stage | The supervisor returns a local observation or refuses it. | The child eventually exits and the original supervisor completes its wait, result check, join and return decision under weak fairness. |
| `migration_reader_checks` | One spent reader reservation | Each call completes or refuses and the supervisor joins a started child. | Weak fairness for owner response, callback return, the local check and wait. Dropping any one allows indefinite delay. |
| `migration_recorded_set` | An ordered pass starts | It reports a local observation or refuses it. | Selection, the bounded reader call, journal inspection and reply each need weak fairness. |
| `migration_private_seal` | A local seal attempt starts | It reports success, refusal or uncertainty. A recoverable restart under stable conditions succeeds. | Lookup, comparison, admission, commit and readback each require weak fairness. After restart the stronger property also requires successful operations and no interference. |
| `migration_private_reservation` | A complete private set reaches storage | The check settles. A stable retry can replace a lost first reply. | Weak fairness for each scan, physical inspection, reply and ordered pass. A successful retry also needs the original device, current replies, no new launch debt, a stable journal and a live caller. |
| `migration_handoff_snapshot` | A snapshot caller begins, or B reopens a recoverable booking with no outstanding accounting hold | An attempt settles. After restart B recovers the exact saved layout, or writes it with fresh input and enough space. | Weak fairness for lookup, write admission, commit and readback. The stronger retry property assumes stable storage and no further interference. |
| `cross_node_restore` | Commit | B owns the generation and A deletes its old copy after custody. A protected copy on B counts even after a failed start. | Both hosts eventually stay available. Controller resets eventually stop losing evidence. Decision reads, adoption, custody acknowledgments and cleanup are weakly fair. |
| `cross_node_restore` | Abort | A can restore or has already admitted a rival restore. B discards staging. | Same availability and controller assumptions. Decision reads, source return and staging discard are weakly fair. |
| `migration_reservation` | Cancellation begins | B revokes its booking independently. | Revocation is weakly fair, even if the client never answers. |
| `migration_reservation` | Cancellation begins | Cancellation settles. A releases the pin or hands it directly to protected recovery. | Both hosts fairly process cancellation, including finishing a pinned close. The client eventually submits or proves no submission if still authorized. An in-flight close eventually takes effect in this model. |

The decision can also reach either host independently. With the same
controller and retry assumptions for the local command alone, A can
return an aborted source while B is down. B can discard an aborted
stage or adopt a committed generation while A is down. These three
checks make no promise about completing work on the unavailable host.

The seven `neverFair…` counterexamples witness each outcome under its
assumptions. Eight other controls remove individual assumptions. For
example, after abort the controller can read the decision, return A,
then repeatedly restart and reread the decision before discarding B.
Both hosts stay up. Discard keeps becoming disabled, so weak fairness
alone allows this cycle. See `results/exhaustive/*-controllerChurn.log`.
The `missingRetention` trace keeps a pinned generation in the middle
of close forever. Revoking B cannot make that generation safe to release.

These checks start at an existing decision or cancellation. They give no
deadline and do not require a decision, service activation, loss of a
recovery pin or success during a permanent partition.

### Lean proofs

The [Quint CLI's Veil backend](https://quint.sh/posts/quint-and-lean)
checks the proof files against the Quint sources. Install the newer CLI
separately to keep the simulation and TLC lockfile unchanged. With `elan`
and its `lake` executable on `PATH`, run these from the repository root.
Initial setup downloads and builds the toolchain and needs several GiB.

```sh
make setup-models-lean
make test-models-lean
```

The [separate npm lockfile](lean-cli/package-lock.json) pins Quint 0.35.0
and its dependencies. The CLI selects Veil revision
`57447722e7f25f06c75cff8735d10d41697afc14` with Lean 4.35.0. Their
caches live under `results/lean-cli/`. To reuse an existing installation, set `QUINT_LEAN` to the
absolute CLI path and point `QUINT_HOME` and `ELAN_HOME` to its caches.
The target omits `--trust-smt`. The proofs use induction on reachable states.

- [`protocolSafety`](cross_node_restore.lean) proves all seven `safe`
  conditions for `FAULT = "none"`. The induction tracks which receipts
  remain usable, which host can own the bytes and when a start has already
  been spent. It covers arbitrary interleavings of the modeled actions
  with one provider, one source and one destination.
- [`allFit`](migration_fit.lean) covers an arbitrary finite input set and
  integer observations. Sealing means the set is nonempty and every member
  satisfies `fits`. The caller must supply the exact, complete manifest and
  accurate measurements for one frozen generation.
- [`latest`](migration_generation.lean) covers every integer generation
  bound. Each successful move installs the next generation. All retirement
  receipts refer to older generations, so exactly one slot holds the latest.
  It assumes serialized compare-and-delete and non-repeating generations.
- [`safe`](migration_pool.lean) covers any finite set of classified
  requests. Every held, live or retained request matches the host's role
  and retains its profile. Booking requires open admission and a retired
  request cannot be booked again. This assumes stable request identity,
  accurate classification and authoritative retirement.

The proofs rely on the Quint-to-Lean embedding and Lean's kernel. The
separate models assume each other's stated prerequisites. No check proves
their composition, the Go implementation, the effects of rsync or XFS,
eventual recovery during a partition, or the safety of a lost journal.

## Deletion by rename: correspondence and limits

`deletion_settlement.qnt` and `deletion_quota.qnt` model a proposed design, not
code. Their `plan` variant is revision 6 of the deletion-by-rename plan; every
other variant turns off one rule of that plan. Read from the fred `main` of
2026-11-27 (`b1f8a39d8`): the reservation is durable, settlement readers read
the volume listing without the lease's lock, a publication snapshots first and
acknowledges after the pool update, the pool serves only after the first
successful full refresh of a process, and a destroy that runs before that
refresh (startup's own reap) answers without publishing.

Two variants are expected to hold although they drop a rule. `restartCounted`
treats tombstones found at startup as already counted; it holds because the
pool does not serve before the first publication. `tombstoneRuleOnly` drops the
allocator's kernel check; it holds because a tombstone stays until usage is
zero. Both rules are a second layer in these models, not the only guard.

`unlockedStartupPublish` keeps the counterexample behind one rule the plan had
not stated: a destroy's publication takes the lock of every refresh, also
before the first full refresh. `limitOnlyBound` starts the volume above its
limit, where a size equal to the limit alone is too small.

`ackByProjectID` needs the `recycledKeyWitness` schedule: random sampling at
the default budget does not find it. The exhaustive check finds it under the
full `step`, in two cases the sampler skips. `neverBothDone` and `neverReclaimed` are
reachability controls: a violation shows that the good end state can be reached.

Both models are small enough to check completely, and every case under the
full `step` or `progressStep` is marked exhaustive: the `plan` variants have 19,076 distinct states
(`deletion_settlement.qnt`) and 2,310 (`deletion_quota.qnt`), and hold their
safety invariants in all of them. The cases under `recycledKeyWitness` are
left to sampling; the full `step` covers them.

Neither model covers the cleanup failure classes, executor fairness, storage
identity checks, a new volume created under a name whose old tombstone still
exists, block rounding, or a crash between two steps of one cleanup.

## ENG-2127 correspondence and limits

The original `ack_lane_flush.qnt` models failed simulation and queries as costing
zero blocks. Its `noSpuriousAckError` invariant holds only under that abstraction;
real RPC delay, failed transaction inclusion, or repeated cancellations can
exhaust the flush deadline even after this fix. The model also uses sets of lease
IDs, so duplicate caller delivery is verified in Go tests instead.

The implementation retries only the typed `ErrLeaseNotPending` race, after exact
lease/provider observations. `observedAckBatch` binds the remaining PENDING
requests to their observing lane. ACTIVE observations settle without claiming a
transaction hash; terminal, missing, foreign, and failed observations return
errors to their callers. Every batch retry removes at least one member. A stale
reader that makes no progress uses the existing individual fallback, and fee/gas
errors are surfaced without individualizing.

`ack_retry_budget.qnt` adds finite time, state changes between observation and
broadcast, stale reads, fee/gas failures, and unrelated RPC failures. It checks
that retries require observed evidence, batch retries are bounded by the initial
membership, successes have ACTIVE evidence, and no write starts after the budget
is exhausted. The `missingDeadlineCheck` mutant must violate the deadline
invariant. Its observation step is atomic; Go tests cover a deadline expiring
partway through sequential exact reads. These models do not prove network
liveness, model chain reorganization, or replace the actual acknowledgment tests
in `internal/provisioner/ack_batch_retry_test.go`.

## ENG-2130 correspondence and limits

`restore_retention.qnt` preserves the original stranded-data counterexample.
`restore_source_recovery.qnt` adds admission followed by interrupted dispatch and
restart recovery, which the original model did not cover. The historical and
admission-only variants must violate recovery parity. The shared-policy variant
preserves parity and refuses dispatch after source authority is lost. Negative
controls also detect an ownership-check bypass and an added retention gate that
would block exact retries after the same operation consumed the source.

`Redelivered` means Fred authorized a retry with the same durable operation ID,
not backend acceptance or successful restoration. Recovery does not query retained
data and deliberately permits an absent source placement. The model distinguishes
retained data, data consumed by the same operation, and reaped data; the backend's
idempotent replay and missing-data responses are outside this model. Its ownership
flag abstracts exact UUID, tenant, provider, and compatible source placement/backend
checks. Go regressions separately exercise identity mismatches; the recovery-source
gate tests cover confirmed matching/foreign backends, pending source operations,
ambiguous placement, and absent placement. The model assumes the other recovery
gates (including the PENDING target and exact durable generation) are satisfied.

The source-state observation is constant in this model. It tests admission/recovery
policy parity, but cannot detect a missing terminal-state recheck after a lagging or
reset RPC node reports a different state. The terminal half of the dispatch invariant
therefore follows from admission; Go recovery regressions separately exercise changed
nonterminal and unknown observations. In `fixed`, the premise of
`consumedSourceCanRetry` is unreachable because eligible consumed sources are
redelivered, never preserved. The `retentionGatedRetry` negative control makes that
premise reachable and demonstrates that the property detects an erroneous gate.

The fleet regression runs Fred's actual timeout, orphan cleanup, inventory, restore
application service, and Fred-to-backend HMAC HTTP paths. It covers provider timeout
rejection and the chain outcome of tenant cancellation; it does not execute the
ledger's `CancelLease` transaction or the tenant API handler. Its backend fixture
represents the committed-destination retention outcome and does not execute Docker
volume operations. Docker's
`TestDeprovision_ReadyRestoreDestinationFinalizesSourceBeforeClose` separately checks
the source-finalizer handoff and destination retained-volume rename.

## ENG-2154 correspondence and limits

`close_recovery_routing.qnt` models one lease whose close intent docker-backend's
periodic recovery pass resumes. Either a live close is still tearing down (the
reported race), or an earlier close failed and waits for recovery. The lease
actor answers a close it handled with that close's outcome, or says it handled
nothing because it was retiring. `current` reports the second answer as a failed
close and must violate `noSpuriousCloseError`. `fixed` admits the close again
under the command fence, re-reading the intent, and routes it only while it is
still pending. Two mutants show that the re-admission is what makes it safe:
`rerouteUnread` routes again without re-reading and tears down a later admission
of the same lease (`noStaleTeardown`), and `dropNotRun` treats the answer as done
while the intent is still pending (`noDroppedPendingClose`).

The model has one live close and one recovery worker. It abstracts a later
admission of the lease as a single environment action allowed only once the close
has settled and the fence is free. It does not model the blocking wait itself:
recovery's close still waits behind a live close's teardown. Go regressions in
`internal/backend/docker/close_recovery_routing_test.go` run the real recovery
pass and both recovery entry points; `internal/testutil/close_routing_guard_test.go`
pins close-command minting to `routeClose`.

## ENG-2155 correspondence and limits

`cohort_divergence_close.qnt` models one Ready lease whose cohort diverged.
Recovery publishes it and later routes the divergence report, while a close may
be admitted, tear down, and succeed or fail. Routing delivers only while the
projection reads Ready, which it still does while a close is admitted, so the
report can queue behind the close. `current` reports the superseded answers as
errors and must violate `noAbortOnSupersededReport`. `fixed` skips a superseded
report and holds that invariant, `handledFailureAborts` and
`noDivergenceUnderClose`. Two mutants check the other invariants: `skipAllErrors`
hides a handled failure, and `applyDespiteClose` applies the report although a
failed close still owns the lease.

The model has one lease and one report, and abstracts the handler's failure as a
nondeterministic outcome when no close owns the actor. It does not model a stale
generation separately; routing and the actor treat it as superseded, like a
projection that left Ready. The Go regression
`TestRecoverState_CloseAdmittedBeforeCohortDivergenceDoesNotAbortThePass` holds
a real close in admission while the real recovery pass routes the report.

## Provenance

The eight original `.qnt` files and `ack_current_cex.itf.json` are copied verbatim
from `fred-quint.zip`; `SOURCE.sha256` identifies that archive. They modeled Fred
at `a802bca` and manifest-ledger billing at `43e2e1a`. [FINDINGS.md](FINDINGS.md)
preserves the original report with a provenance note. The settlement witness
wrappers, inline-callback model, budget and restore-recovery models, and runner were added during review
and remediation. No private session transcript or agent execution prompt is
required to run the suite.

### Storage callbacks and exclusive borrows

The [opening schedules](migration_opening_test.qnt) race callback exit
against a sender or receiver that already started. A copy can acquire
the single start before retirement seals the opening. Cancellation and
the join happen after unlocking. The exclusive borrow cannot end until
the active call unwinds, even if either side panics. Direct caller checks
cover the interval before cancellation reaches derived work. A receiver
checks the storage step around a whole claim. An in-flight claim may
finish read-only storage and journal observations before detecting step
cancellation. It must refuse the claim before starting a worker.
For either role the session can also expire during a storage read.
The read may finish before cancellation arrives. The final journal
check still has to reject that session. Separate controls omit the
cancellation signal or forget the session at either journal gate
or at publication. Schedules exercise both receiver gates and a
successful receiver return with an expired session under the fault.

Each run follows one local role and at most one lifetime loss. The
journal and file checks are gates around waits. The model abstracts
the contents of each observation, the peer and storage attestation.
It treats a successfully checked step as detached while preserving
its earlier deadline. A concurrent success after sealing is discarded.
Progress begins at retirement. It assumes fair cancellation, eventual
unwinding of canceled operations and a scheduled join. Omitting any
one permits a stuttering counterexample. A stuck filesystem call can
therefore still delay return. No wall clock bound follows.

```sh
quint test --backend=typescript --main=migrationOpeningTests migration_opening_test.qnt
quint test --backend=rust --main=migrationOpeningTests migration_opening_test.qnt
```

The [adapter schedules](migration_adapters_test.qnt) exercise cancellation
while waiting for delivery, shutdown during journal confirmation, loss
of the store after confirmation and cancellation after cleanup. They
also check that the two storage owners can reach different outcomes.

```sh
quint test --backend=typescript --main=migrationAdaptersTests migration_adapters_test.qnt
quint test --backend=rust --main=migrationAdaptersTests migration_adapters_test.qnt
```

The [journal adapter schedules](migration_adapter_commit_test.qnt) separate
the final check inside the writer from the durable effect. A canceled caller,
a stopped backend or an expired deadline at the check prevents the write,
even if the linked context has yet to wake. Cancellation between that check
and commit can leave a durable receipt. The final check must suppress the
reply while preserving the receipt and the booking charge. Storage ownership
can also change independently before the reply. The model assumes the
journal has already authenticated its row.

A caller timeout can be visible before its timer or parent notification
runs. The first signal fixes the linked context’s error. A backend stop
can win even if the caller’s deadline has also elapsed. Once observed,
the error must remain stable. The model tracks the adapter’s own error.
A child woken by the adapter may see cancellation with a timeout cause.

TLC explores 396 distinct states for safety and conditional progress.
Twelve safety mutations cover stale admission, missed wake-up, wrong or
changing errors, premature release, incorrect replies, rollback and
refund. Seven reachability checks include a late write, simultaneous
owner loss and both error outcomes. Removing each of the four fairness
assumptions separately must give a stuttering or looping counterexample.

```sh
quint test --backend=typescript --main=migrationAdapterCommitTests migration_adapter_commit_test.qnt
quint test --backend=rust --main=migrationAdapterCommitTests migration_adapter_commit_test.qnt
```

The [storage return schedules](migration_storage_return_test.qnt)
pin revocation before, during and after the postcheck. They also try
copied callbacks from reservation through acceptance and exercise
normal step cancellation after detachment. After journal confirmation,
losing either the original storage caller or the worker domain forces
a refusal on return from the exclusive borrow. Inspection and preparation
can return with an unused command slot. Their controls lose the storage
caller on retirement. The receiver also keeps the earlier step deadline
after normal step cleanup. Separate faults skip each of these checks.

```sh
quint test --backend=typescript --main=migrationStorageReturnTests migration_storage_return_test.qnt
quint test --backend=rust --main=migrationStorageReturnTests migration_storage_return_test.qnt
```

### Volume receipts and recovery

The writer and reader use distinct file descriptions. In the delayed
writeback control, the reader observes matching cached bytes after the
writer skips its own sync. The first private root update is already
unsafe. A separate schedule carries the fault through all four storage
operations to a false success. The two evaluators also exercise a loss
during a pending call, a failed final inspection and substitution of an
earlier receipt.

The storage owner makes its last observation while the original
directory and marker are open. A later dispatch cannot inspect those
files. Its result is volatile until a separate drain and journal
transaction records the member. Progress after losing authority assumes
that the pending call eventually returns and the owner runs cleanup.
The temporal controls drop each condition in turn.

In the prefix model, a warm restart may preserve every byte. A crash
still invalidates the unfinished attempt. Reclaim it only after fresh
evidence of drain. An already recorded prefix can survive the same
crash, but sealing requires a new inspection of all its entries.
The inspection abstracts local verification of the committed identity
and contents. It does not grant filesystem access.

Both CLI runners select these schedules by model. To check them with
the other evaluator, run the following from this directory.

```sh
quint test --backend=rust --main=migrationDurableReceiptTests migration_durable_receipt_test.qnt
quint test --backend=rust --main=migrationPrefixTests migration_prefix_test.qnt
```

### Rechecking a committed member after restart

The [local recovery reader](migration_recovery_reader.qnt) starts
with a recorded, charged member. The earlier journal lookup model
covers how the booking, cohort, layout and ordinal were established.
A fresh local claim changes the reader revision before a process can
start. An odd revision means a reader may still exist. The next even
revision retires it. Revisions stop at four in the model, so the last
claim must leave room for retirement. An unused transfer grant can
advance the transfer epoch independently while the reader is idle.

The [fixed schedules](migration_recovery_reader_test.qnt) cover a
second claim on the same member and group, a wrong device, a stale
retirement and a late creation reply. If the supervisor disappears,
the domain must still exclude a competing start while creation is
unresolved. Reconciliation requires the same vacant domain, the
current reader record and complete accounting. It discards the
comparison even if a child reported a match and exited cleanly.
The reader's report and process exit are separate observations.
A live supervisor must have both a match and a successful exit.
Two fault schedules continue past the first failure. A later retirement
cannot restore a lost charge, and advancing the epoch cannot hide
an earlier double debit.
A comparison in this model is a local observation at retirement.
It confers no handoff, refund or activation authority.

The model abstracts the actual filesystem and worker observations.
One interruption may temporarily block the journal change or access
to the original group. Losing the original group permanently leaves
the hold in place. Progress after a crash requires weak fairness for
restoring access, settling creation, task exit and reconciliation.
For a canceled call whose supervisor remains alive, that supervisor
must also attempt retirement when enabled. Separate counterexamples
cover each missing assumption, including access to the group and
complete accounting independently. Separate fault controls bypass
each obstacle at claim, process creation and retirement.

```sh
quint test --backend=typescript --main=migrationRecoveryReaderTests migration_recovery_reader_test.qnt
quint test --backend=rust --main=migrationRecoveryReaderTests migration_recovery_reader_test.qnt
```

The [reader custody model](migration_reader_checks.qnt) gives creation,
submission and result collection distinct callback identities. A valid
answer matches the reservation, record, device and assigned group. A
previous answer from this invocation cannot substitute. The worker
retires the challenge on return or panic and rechecks the caller, lease
and pins before proceeding. A refusal after start must still join the
child. The model assumes an honest journal and storage owner. Its proof
of callback identity alone cannot establish the contents of either.

TLC explores 301 states for both safety and conditional progress.
Seventeen safety mutations, five reachability witnesses and four
missing fairness controls accompany the two positive checks. The
[45 schedules](migration_reader_checks_test.qnt) include recovered
failure, stale and omitted responses, and loss during each call.

The [ordered recovery model](migration_recorded_set.qnt) checks a
single bound volume or a pair of retained members. A later unused
grant can leave both receipts intact. Every answer must match the
pass, member, starting revision, group, device and owner stamp. The
journal must advance twice per comparison, once to claim and once to
retire. Losing the retirement leaves a different active hold from a
second reader starting after retirement.

A retry opens a new pass against the current journal. A completed
answer from the first pass has an old revision. Even if an abandoned
callback saved the first request before claiming the reader, the
invocation still differs. A second pass cannot reset a busy reader or
wrap the revision. In this finite model a pass can end at six, the
last usable even revision. A pair starting at four cannot fit.

The last journal read is the observation point. A subsequent grant
retirement can change the owner before the reply. Cancellation before
the final liveness check suppresses the reply. No observation seals
a stage, exposes a volume or permits a refund. The model assumes
single-member pin and child custody. It makes no claim that earlier
files remain unchanged after their descriptors close.

TLC explores 3,412 states for safety and conditional progress. The
[82 schedules](migration_recorded_set_test.qnt) exercise admission,
re-entry, exact exhaustion, competing claims, interrupted reads,
second passes and cancellation.

The [private seal model](migration_private_seal.qnt) adds one local
journal transition after a complete ordered comparison. The storage
owner excludes writers through the transaction. The two members together
advance the reader revision by four. The ordered model checks those
individual calls. Here the storage scope, complete answer, current owner,
retirement, reader revision and accounting status must still agree at
write admission. A seal freezes the booking and preserves its full
charge. It grants no right to expose data, start a workload or release
the source.

A crash can discard the comparison, roll back the transaction or lose
the reply after commit. Only an exact readback can report success. A
late cancellation can hide a committed seal. After restart, a matching
booking with a settled worker can read back the seal or perform a new
comparison from the beginning. A changed owner or unfinished reader
still blocks recovery.

TLC explores 330 states for safety and conditional progress and
140 for successful recovery after at most one interruption. Each
progress property has five controls that remove one fairness assumption
at a time. The [56 schedules](migration_private_seal_test.qnt) cover
competing claims, a lost storage reservation, interruption on either
side of commit, ambiguous readback and retry.

The [reservation model](migration_private_reservation.qnt) checks
the storage assumption in the seal model. A Docker launch with no
known outcome can still attach either private directory. An unrelated
directory on the same device stays available. The journal checks both
sides of physical inspection because its database lock cannot span a
Docker call. The storage owner must keep the roots excluded through
the ensuing seal transaction.

Both reads require the expected owner, a settled reader, the exact
checkpoint, a live caller and neither root at risk from a launch.
One fault at a time may arrive before the initial scan, between the
two scans, during the ordered pass or before a retry. A reader can
finish and advance the checkpoint even when the journal is idle.
This model assumes the physical checks of inode, mount, pins and
quota succeed. Those checks are separate from journal freshness.

A reply identifies one attempt, journal revision and device. Losing
the first reply permits a fresh attempt against the same bytes. The
ordered pass advances the revision by four. Neither change permits
reuse of an earlier reply. A refused reply retains the proof actually
received. Only refusal of a current proof on a different device
witnesses drift. This model stops at delivery of the second reply.
The seal model checks the write and recovery.

The [98 schedules](migration_private_reservation_test.qnt) distinguish
pre-inspection, post-inspection and delivery failures. TLC explores
668 states for safety and termination and 372 for a stable retry.
The 39 cases include fifteen safety mutations, eleven reachability
witnesses and twelve temporal checks. Each progress property has five
controls that remove one weak fairness assumption at a time.

The [handoff snapshot](migration_handoff_snapshot.qnt) starts at the
private volume seal. B also needs the ordered layout to recover without
A. The example uses two encoded bytes in a journal with four available.
B can finish at exact fit even if another booking consumes all remaining
space. A legacy booking and a request one byte too large both refuse.
The caller freezes an immutable copy before the write. A competing
writer can win the same seal first. Only the matching store, fence and
checkpoint can admit the transition.

The layout stands for canonical manifest bytes, source and destination
profiles, ordered instances and image bindings. Equality abstracts a
verified layout commitment. The returned digest covers the retained
manifest alone. It may differ from the original upload after an update.
A crash can interrupt either side of the transaction. A fresh local read
can distinguish a missing snapshot from a durable one. An unavailable
or conflicting answer after a seal change leaves the write outcome
unknown. The same failure on a read or an unchanged-seal replay yields a
read error. Neither error establishes absence. Losing ownership or
observing shutdown after reading the journal also suppresses a successful
reply. Independent checks track which call froze a fresh layout so a
mutation that blames a replay for a lost write fails even if the durable
bytes match. Both copies stay charged and private throughout. No step binds a lease,
transfers custody, releases storage or launches a workload.

An accounting hold prevents both writes and reads. On restart the model
retains this exclusion until reconciliation, which lies outside the model.
An outstanding hold can force a refusal even if a write committed before
the crash. Restart changes the local issuer. Cached observations and
replays with a different layout cannot stand in for a fresh matching seal.

TLC visits 1,540 states for safety and conditional termination, and 628
for successful recovery with at most one restart. The 75 cases include
ten temporal checks. Each temporal property has four controls that omit
one fairness assumption at a time. The
[86 schedules](migration_handoff_snapshot_test.qnt) cover both commit
outcomes, accounting holds, caller mutation, competing owners, stale
replays, readback faults, owner loss, shutdown, and recovery without a
source.

The [reader return model](migration_reader_return.qnt) follows the
original owner from a submitted root through the final decision. A
matching report, a successful wait and group vacancy are independent.
The worker checks the original caller and the latest exclusive borrow
after joining. The journal and XFS owners must separately confirm the
same active record and pins. The model allows one loss of authority
per run. The [fixed schedules](migration_reader_return_test.qnt) include
a canceled caller and an intervening borrow under the same group lock.
A successful observation still leaves the prefix charged and confers
no receipt or activation authority.

Progress assumes that the supervisor survives this interval, its child
eventually exits and pending storage calls return. The four temporal
controls stall the wait, the result check, the join or the decision.
The preceding recovery model covers a lost supervisor.

```sh
quint test --backend=typescript --main=migrationReaderReturnTests migration_reader_return_test.qnt
quint test --backend=rust --main=migrationReaderReturnTests migration_reader_return_test.qnt
```

### Reader reservation and creation

The [reader schedules](migration_verification_test.qnt) fix the point
where a booking or device check is lost. They also cover creation after
session expiry and a crash during creation. The two corresponding faults
can be missed by seeded sampling. Run both evaluators from this directory
and use TLC to check every reachable interleaving of those faults.

Once a supervisor is lost, eventual reconciliation assumes that a
surviving writer exits, an outstanding creation request completes
or fails, an orphan reader exits and the reconciler gets a turn.
TLC checks each assumption by omitting it separately. Reconciliation
only establishes that the group is quiet. A lost reader result cannot
be reused, even when the comparison and flush succeeded. Schedules
also lose the supervisor after a successful exit, on either side of
the reader leaving its group. Separate controls retain a report or an exit
across the crash and violate the requirement to clear both.

```sh
quint test --backend=typescript --main=migrationVerificationTests migration_verification_test.qnt
quint test --backend=rust --main=migrationVerificationTests migration_verification_test.qnt
```
