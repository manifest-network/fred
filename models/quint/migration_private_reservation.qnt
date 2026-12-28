// ENG-2313. Refine the storage exclusion in migrationPrivateSeal.
// Two roots share a device. The ordered pass advances the checkpoint
// by four. Stop at delivery of the final proof, before journal admission.
module migrationPrivateReservation {
  type Phase = Before | Inspect | After | Reply | Compare | Ready | Denied | Unstable | Refused
  type Launch = Quiet | OtherRoot | FirstRoot | LastRoot
  type Change = Stable | FirstDebt | LastDebt | NewOwner | ActiveReader | Advanced | Canceled
  type Answer = Current | Missing | Prior | ZeroDevice
  type Skip = None | LaunchCheck | Owner | Idle | Checkpoint | Lifetime | ReplyIdentity | Attempt | Revision | Nonzero | Device
  type Proof = { attempt: int, revision: int, device: int }
  type Observation = { launch: Launch, owner: int, reading: bool, checkpoint: int, live: bool }
  type State = {
    phase: Phase, attempt: int, revision: int, device: int,
    first: Proof, previous: Proof, issued: Proof, seen: Observation,
  }
  var s: State
  pure val empty = { attempt: 0, revision: 0, device: 0 }
  pure val changes = Set(Stable, FirstDebt, LastDebt, NewOwner, ActiveReader, Advanced, Canceled)

  // Introduce one fault at a time, including a reader that has already
  // settled but advanced the checkpoint. Owner 1 is the expected owner.
  pure def observe(l: Launch, v: int, c: Change): Observation = {
    launch: if (c == FirstDebt) FirstRoot else if (c == LastDebt) LastRoot else l,
    owner: if (c == NewOwner) 2 else 1, reading: c == ActiveReader,
    checkpoint: if (c == Advanced) v + 1 else v, live: c != Canceled,
  }
  action startWith(l: Launch, d: int, c: Change): bool = s' = {
    phase: Before, attempt: 1, revision: 0, device: d,
    first: empty, previous: empty, issued: empty, seen: observe(l, 0, c),
  }
  action init = {
    nondet l = Set(Quiet, OtherRoot).oneOf()
    nondet d = Set(1, 2).oneOf()
    nondet c = changes.oneOf()
    startWith(l, d, c)
  }
  val terminal = Set(Ready, Denied, Unstable, Refused).contains(s.phase)
  val initial = s.first == empty
  val interrupted = s.attempt == 2
  val requested = { attempt: s.attempt, revision: s.revision, device: s.device }

  // An unresolved launch can still attach after a clean Docker listing.
  // Both journal reads enforce the same conditions.
  def checked(skip: Skip): bool = and {
    s.seen.launch == Quiet or s.seen.launch == OtherRoot or skip == LaunchCheck,
    s.seen.owner == 1 or skip == Owner,
    not(s.seen.reading) or skip == Idle,
    s.seen.checkpoint == s.revision or skip == Checkpoint,
    s.seen.live or skip == Lifetime,
  }
  action begin(skip: Skip): bool = all {
    s.phase == Before,
    s' = { ...s, phase: if (checked(skip)) Inspect else Denied },
  }
  action before = begin(None)
  action inspect(c: Change): bool = all {
    s.phase == Inspect,
    s' = { ...s, phase: After, seen: observe(s.seen.launch, s.revision, c) },
  }
  action physical = {
    nondet c = changes.oneOf()
    inspect(c)
  }
  // The journal lock does not span physical inspection.
  action issue(skip: Skip): bool = {
    val ok = checked(skip)
    all {
      s.phase == After,
      s' = { ...s, phase: if (ok) Reply else Unstable, issued: if (ok) requested else empty },
    }
  }
  action after = issue(None)

  action deliver(a: Answer, skip: Skip): bool = {
    val received = match a {
      | Current => s.issued
      | Missing => empty
      | Prior => s.previous
      | ZeroDevice => { ...s.issued, device: 0 }
    }
    val ok = or {
      skip == ReplyIdentity,
      and {
        received.device > 0 or skip == Nonzero,
        received.attempt == s.attempt or skip == Attempt,
        received.revision == s.revision or skip == Revision,
        initial or received.device == s.first.device or skip == Device,
      }
    }
    all {
      s.phase == Reply,
      a != Prior or s.previous != empty,
      s' = if (not(ok)) { ...s, phase: Refused, previous: received }
           else { ...s, phase: if (initial) Compare else Ready,
             first: if (initial) received else s.first, previous: received },
    }
  }
  action answer = {
    nondet a = Set(Current, Missing, Prior, ZeroDevice).oneOf()
    deliver(a, None)
  }
  // The next scan may already see interference during the ordered pass.
  action passWith(d: int, c: Change): bool = all {
    s.phase == Compare,
    s' = { ...s, phase: Before, device: d, revision: s.revision + 4,
      issued: empty, seen: observe(s.seen.launch, s.revision + 4, c) },
  }
  action pass(d: int): bool = passWith(d, Stable)
  action compare = {
    nondet d = Set(1, 2).oneOf()
    nondet c = changes.oneOf()
    passWith(d, c)
  }
  // Loss of the first reply before the pass changes no journal bytes.
  action retryWith(c: Change): bool = all {
    s.phase == Reply, initial, not(interrupted),
    s' = { ...s, phase: Before, attempt: 2, previous: s.issued,
      issued: empty, seen: observe(s.seen.launch, s.revision, c) },
  }
  action retry = retryWith(Stable)
  action restart = {
    nondet c = changes.oneOf()
    retryWith(c)
  }
  action normal = any { before, physical, after, answer, compare, s' = s }
  action step = any { normal, restart }

  val valid = or {
    s.seen == observe(Quiet, s.revision, Stable),
    s.seen == observe(OtherRoot, s.revision, Stable),
  }
  val guarded = s.phase == Inspect implies valid
  val fresh = s.phase == Reply implies (valid and s.issued == requested)
  val matched = s.phase == Compare implies (valid and s.first == requested and s.revision == 0)
  val complete = s.phase == Ready implies and {
    valid, s.first == { attempt: s.attempt, revision: 0, device: s.device },
    s.revision == 4, s.previous == requested,
  }
  val scoped = matched and complete
  val safe = and { guarded, fresh, scoped }
  val noFirstDebt = not(s.seen.launch == FirstRoot and s.phase == Denied and initial and not(interrupted))
  val noLateDebt = not(s.seen.launch == LastRoot and s.phase == Unstable and not(initial))
  val noPaidNeighbor = not(s.phase == Ready and s.seen.launch == OtherRoot)
  val noRetry = not(s.phase == Ready and interrupted)
  val noSecondDevice = not(s.phase == Ready and s.device == 2)
  val noDrift = not(s.phase == Refused and not(initial) and s.device != s.first.device and s.previous == requested)
  val noZero = not(s.phase == Refused and initial and s.previous == { ...requested, device: 0 })
  val noRetryDebt = not(s.phase == Denied and interrupted and initial and s.seen.launch == LastRoot)
  val noSecondDebt = not(s.phase == Denied and not(initial) and s.seen.launch == FirstRoot)
  val noRetryAdvance = not(s.phase == Denied and interrupted and initial and s.seen.checkpoint != s.revision)
  val noSecondOwner = not(s.phase == Denied and not(initial) and s.seen.owner != 1)

  action unguarded = any { step, begin(LaunchCheck) }
  action wrongOwner = any { step, begin(Owner) }
  action busy = any { step, begin(Idle) }
  action advanced = any { step, begin(Checkpoint) }
  action canceled = any { step, begin(Lifetime) }
  action staleDebt = any { step, issue(LaunchCheck) }
  action staleOwner = any { step, issue(Owner) }
  action stillBusy = any { step, issue(Idle) }
  action staleCheckpoint = any { step, issue(Checkpoint) }
  action late = any { step, issue(Lifetime) }
  action trustNil = any { step, deliver(Missing, ReplyIdentity) }
  action trustZero = any { step, deliver(ZeroDevice, Nonzero) }
  action trustAttempt = any { step, deliver(Prior, Attempt) }
  action trustRevision = any { step, deliver(Prior, Revision) }
  action drift = any { step, deliver(Current, Device) }

  temporal settles = not(terminal) leadsTo terminal
  temporal progress = (weakFair(before,s) and weakFair(physical,s) and weakFair(after,s)
    and weakFair(answer,s) and weakFair(compare,s)) implies settles
  temporal noFirstScan = (weakFair(physical,s) and weakFair(after,s) and weakFair(answer,s) and weakFair(compare,s)) implies settles
  temporal noInspection = (weakFair(before,s) and weakFair(after,s) and weakFair(answer,s) and weakFair(compare,s)) implies settles
  temporal noLastScan = (weakFair(before,s) and weakFair(physical,s) and weakFair(answer,s) and weakFair(compare,s)) implies settles
  temporal noResponse = (weakFair(before,s) and weakFair(physical,s) and weakFair(after,s) and weakFair(compare,s)) implies settles
  temporal noComparison = (weakFair(before,s) and weakFair(physical,s) and weakFair(after,s) and weakFair(answer,s)) implies settles

  action stableStorage = inspect(Stable)
  action currentReply = deliver(Current, None)
  action unchanged = pass(s.device)
  action recover = any {
    all { not(interrupted), any { normal, retry } },
    all { interrupted, any { before, stableStorage, after, currentReply, unchanged, s' = s } },
  }
  temporal succeeds = interrupted leadsTo (s.phase == Ready)
  temporal recovery = (weakFair(before,s) and weakFair(stableStorage,s) and weakFair(after,s)
    and weakFair(currentReply,s) and weakFair(unchanged,s)) implies succeeds
  temporal noRecoveryFirstScan = (weakFair(stableStorage,s) and weakFair(after,s)
    and weakFair(currentReply,s) and weakFair(unchanged,s)) implies succeeds
  temporal noRecoveryStorage = (weakFair(before,s) and weakFair(after,s)
    and weakFair(currentReply,s) and weakFair(unchanged,s)) implies succeeds
  temporal noRecoveryLastScan = (weakFair(before,s) and weakFair(stableStorage,s)
    and weakFair(currentReply,s) and weakFair(unchanged,s)) implies succeeds
  temporal noRecoveryReply = (weakFair(before,s) and weakFair(stableStorage,s)
    and weakFair(after,s) and weakFair(unchanged,s)) implies succeeds
  temporal noRecoveryPass = (weakFair(before,s) and weakFair(stableStorage,s)
    and weakFair(after,s) and weakFair(currentReply,s)) implies succeeds
}
