// ENG-2313. Refine the storage exclusion in migrationPrivateSeal.
// A complete inventory has two roots on the same device. A successful
// ordered read advances the checkpoint by four. This model stops at
// delivery of the final reservation check, before journal admission.
module migrationPrivateReservation {
  type Phase = Before | Inspect | After | Reply | Compare | Ready | Refused
  type Launch = Quiet | OtherRoot | FirstRoot | LastRoot
  type Change = Stable | Debt | NewOwner | ActiveReader | LostPin | Canceled
  type Answer = Current | Missing | Prior
  type Skip = None | BeforeDebt | AfterDebt | AfterOwner | AfterBusy | Pin | Lifetime | ReplyIdentity | Attempt | Revision | Device
  type Proof = { attempt: int, revision: int, device: int }
  type State = {
    phase: Phase, attempt: int, revision: int, device: int,
    first: Proof, previous: Proof, issued: Proof,
    launch: Launch, changed: Change,
  }
  var s: State
  pure val empty = { attempt: 0, revision: 0, device: 0 }
  action start(l: Launch, d: int): bool = s' = {
    phase: Before, attempt: 1, revision: 0, device: d,
    first: empty, previous: empty, issued: empty,
    launch: l, changed: Stable,
  }
  action init = {
    nondet l = Set(Quiet, OtherRoot, FirstRoot, LastRoot).oneOf()
    nondet d = Set(1, 2).oneOf()
    start(l, d)
  }
  val terminal = s.phase == Ready or s.phase == Refused
  val initial = s.first == empty
  val interrupted = s.attempt == 2
  val clean = s.launch == Quiet or s.launch == OtherRoot
  val requested = { attempt: s.attempt, revision: s.revision, device: s.device }

  // An existing launch can still attach after a clean Docker listing.
  // The first check protects the inspection itself.
  action begin(skip: Skip): bool = all {
    s.phase == Before,
    s' = { ...s, phase: if (clean or skip == BeforeDebt) Inspect else Refused },
  }
  action before = begin(None)
  action inspect(c: Change): bool = all {
    s.phase == Inspect,
    s' = { ...s, phase: After, changed: c,
      launch: if (c == Debt) LastRoot else s.launch },
  }
  action physical = {
    nondet c = Set(Stable, Debt, NewOwner, ActiveReader, LostPin, Canceled).oneOf()
    inspect(c)
  }
  // No database lock spans the filesystem and Docker calls. Require
  // an unchanged record and a second clean scan before issuing evidence.
  action issue(skip: Skip): bool = {
    val ok = and {
      clean or skip == AfterDebt,
      s.changed != NewOwner or skip == AfterOwner,
      s.changed != ActiveReader or skip == AfterBusy,
      s.changed != LostPin or skip == Pin,
      s.changed != Canceled or skip == Lifetime,
    }
    all {
      s.phase == After,
      s' = { ...s, phase: if (ok) Reply else Refused, issued: if (ok) requested else empty },
    }
  }
  action after = issue(None)

  // A response can be dropped, or an adapter can substitute a prior
  // genuine response from a different attempt or reader revision.
  action deliver(a: Answer, skip: Skip): bool = {
    val received = if (a == Current) s.issued else if (a == Prior) s.previous else empty
    val ok = or {
      skip == ReplyIdentity,
      and {
        received.device > 0,
        received.attempt == s.attempt or skip == Attempt,
        received.revision == s.revision or skip == Revision,
        initial or received.device == s.first.device or skip == Device,
      }
    }
    all {
      s.phase == Reply,
      a != Prior or s.previous != empty,
      s' = if (not(ok)) { ...s, phase: Refused }
           else { ...s, phase: if (initial) Compare else Ready,
             first: if (initial) received else s.first,
             previous: received },
    }
  }
  action answer = {
    nondet a = Set(Current, Missing, Prior).oneOf()
    deliver(a, None)
  }
  // The device may differ on the second inspection. The exact ordered
  // pass and commit of the private seal are checked in sibling models.
  action pass(d: int): bool = all {
    s.phase == Compare,
    s' = { ...s, phase: Before, device: d, revision: s.revision + 4,
      issued: empty, changed: Stable },
  }
  action compare = {
    nondet d = Set(1, 2).oneOf()
    pass(d)
  }
  // Loss of the first reply before the pass changes no journal bytes.
  // The old reply can be replayed against the same device on attempt two.
  action retry = all {
    s.phase == Reply, initial, not(interrupted),
    s' = { ...s, phase: Before, attempt: 2,
      previous: s.issued, issued: empty },
  }
  action step = any { before, physical, after, answer, compare, retry, s' = s }
  val guarded = s.phase == Inspect implies clean
  val fresh = s.phase == Reply implies (clean and s.changed == Stable and s.issued == requested)
  val matched = s.phase == Compare implies (s.first == requested and s.revision == 0)
  val complete = s.phase == Ready implies and {
    s.first == { attempt: s.attempt, revision: 0, device: s.device },
    s.revision == 4, s.previous == requested,
  }
  val scoped = matched and complete
  val safe = and { guarded, fresh, scoped }
  val noFirstDebt = not(s.launch == FirstRoot and s.phase == Refused)
  val noLateDebt = not(s.changed == Debt and s.phase == Refused and not(initial))
  val noPaidNeighbor = not(s.phase == Ready and s.launch == OtherRoot)
  val noRetry = not(s.phase == Ready and interrupted)
  val noSecondDevice = not(s.phase == Ready and s.device == 2)
  val noDrift = not(s.phase == Refused and not(initial) and s.device != s.first.device and s.issued == requested)

  action unguarded = any { step, begin(BeforeDebt) }
  action staleDebt = any { step, issue(AfterDebt) }
  action staleOwner = any { step, issue(AfterOwner) }
  action stillBusy = any { step, issue(AfterBusy) }
  action released = any { step, issue(Pin) }
  action late = any { step, issue(Lifetime) }
  action trustNil = any { step, deliver(Missing, ReplyIdentity) }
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
    all { not(interrupted), step },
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
