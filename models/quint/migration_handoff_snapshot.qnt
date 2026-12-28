// ENG-2313. B can remember the exact v2 layout behind an already sealed
// volume set. Equality stands for comparing the complete canonical bytes
// committed by the layout digest. A manifest digest alone cannot do that.
// Keep the transfer seal, ownership decision and snapshot distinct.
module migrationHandoffSnapshot {
  type Phase = Lookup | Ready | Writing | Readback | Reported | Refused | Unknown | ReadFailed | Absent
  type Layout = { manifest: int, profiles: int, order: int, images: int }
  type Origin = { store: int, fence: int, checkpoint: int }
  type Reply = Exact | Unreadable | Missing | Altered | OwnerLost | Shutdown
  type Input = Fit | Spare | Legacy | TooLarge | Unsealed | Foreign | WrongFence | Stale
    | Payload | Profile | Reordered | TagMoved
  type Change = Stable | Canceled | Blocked | Competitor | Mutated | Replaced
  type Retry = Fresh | NoSource | Cached | OtherStore | OtherFence | OldCheckpoint | DifferentInput
  type LookupFault = CheckAll | ForgetBlock | SkipTicket | SkipLayout | InventInput
  type State = {
    phase: Phase, input: Input, change: Change, local: Origin, ticket: Origin,
    caller: Layout, frozen: Layout, saved: Layout, stopped: bool,
    blocked: bool, interrupted: bool, found: bool, debt: bool, reserved: int, other: int, writes: int, reopened: bool, supplied: bool,
    reply: Reply, digest: int, charged: bool, hidden: bool,
  }
  var s: State
  pure val expected = { manifest: 1, profiles: 1, order: 1, images: 1 }
  pure val none = { manifest: 0, profiles: 0, order: 0, images: 0 }
  pure val original = { store: 1, fence: 1, checkpoint: 1 }
  pure val capacity = 4
  pure val encoded = 2

  // Budget counts encoded bytes including framing. The rest of the
  // booking is paid separately. Legacy reservations buy no extension.
  pure def allowance(i: Input): int = match i {
    | Legacy => 0
    | TooLarge => 1
    | Spare => 3
    | _ => 2
  }
  pure def observation(i: Input): Origin = match i {
    | Foreign => { ...original, store: 2 }
    | WrongFence => { ...original, fence: 2 }
    | Stale => { ...original, checkpoint: 2 }
    | _ => original
  }
  pure def description(i: Input): Layout = match i {
    | Payload => { ...expected, manifest: 2 }
    | Profile => { ...expected, profiles: 2 }
    | Reordered => { ...expected, order: 2 }
    | TagMoved => { ...expected, images: 2 }
    | _ => expected
  }
  action start(i: Input): bool = s' = {
    phase: Lookup, input: i, change: Stable, local: original, ticket: observation(i),
    caller: description(i), frozen: none, saved: none, stopped: false,
    blocked: false, interrupted: false, found: false, debt: false, reserved: allowance(i), other: 0, writes: 0, reopened: false, supplied: true,
    reply: Missing, digest: 0, charged: true, hidden: true,
  }
  action init = {
    nondet i = Set(Fit, Spare, Legacy, TooLarge, Unsealed, Foreign, WrongFence,
      Stale, Payload, Profile, Reordered, TagMoved).oneOf()
    start(i)
  }
  val durable = s.saved != none
  val terminal = Set(Reported, Refused, Unknown, ReadFailed, Absent).contains(s.phase)
  val used = if (durable) encoded else 0
  val ticketMatches = and {
    s.ticket == s.local, s.local.store == (if (s.reopened) 3 else 1),
    s.local.fence == original.fence, s.local.checkpoint == 1 + s.writes,
  }
  val exact = s.input != Unsealed and not(s.blocked) and ticketMatches
  val room = encoded <= s.reserved
  val eligible = exact and room and s.supplied and s.caller == expected
  val replay = not(s.supplied) or s.caller == s.saved
  // The durable result is private to its local owner. A caller reading
  // only the journal supplies no layout. An idempotent write retry does.
  action begin(ignore: Input, fault: LookupFault): bool = {
    val bypass = not(s.reopened) and s.input == ignore and ignore != Fit
    val inaccessible = or {
      s.blocked and fault != ForgetBlock, s.input == Unsealed,
      not(ticketMatches) and fault != SkipTicket,
    }
    val wrongInput = s.caller != expected or not(room)
    all {
      s.phase == Lookup,
      s' = if (bypass) { ...s, phase: Ready, frozen: s.caller }
           else if (inaccessible) { ...s, phase: Refused }
           else if (durable) { ...s, phase: if (replay or fault == SkipLayout) Readback else Refused }
           else if (not(s.supplied) and fault == InventInput) { ...s, phase: Ready, frozen: expected }
           else if (not(s.supplied)) { ...s, phase: Absent }
           else if (wrongInput) { ...s, phase: Refused }
           else { ...s, phase: Ready, frozen: s.caller },
    }
  }
  action open(ignore: Input): bool = begin(ignore, CheckAll)
  action lookup = open(Fit)
  pure def commit(v: State, l: Layout): State = {
    ...v, phase: Readback, writes: v.writes + 1, saved: l,
    reserved: v.reserved - encoded, local: { ...v.local, checkpoint: v.local.checkpoint + 1 },
  }
  // A second holder of the same predecessor can win before this
  // transaction acquires its lock. Mutation affects caller data only.
  action race(c: Change): bool = {
    val other = commit(s, expected)
    all {
      s.phase == Ready, s.change == Stable, c != Stable,
      s' = if (c == Competitor) { ...other, phase: Ready, change: c }
           else if (c == Mutated) { ...s, caller: description(Payload), change: c }
           else if (c == Replaced) { ...s, change: c, local: { ...s.local, fence: 2 } }
           else { ...s, change: c, blocked: s.blocked or c == Blocked },
    }
  }
  action interfere = {
    nondet c = Set(Canceled, Blocked, Competitor, Mutated, Replaced).oneOf()
    race(c)
  }
  // One unrelated booking can consume every byte outside this hold.
  action fill(steal: bool): bool = all {
    s.other == 0, not(terminal),
    s' = { ...s, other: capacity - used - (if (steal) 0 else s.reserved) },
  }
  action enter(ignore: Change): bool = all {
    s.phase == Ready,
    s' = if ((s.change == Canceled and ignore != Canceled) or (s.blocked and ignore != Blocked)
            or (s.ticket.fence != s.local.fence and ignore != Replaced)
            or (s.ticket.checkpoint != s.local.checkpoint and ignore != Competitor))
         { ...s, phase: Refused } else { ...s, phase: Writing },
  }
  action admit = enter(Stable)
  action finish(applied: bool, alias: bool): bool = all {
    s.phase == Writing,
    s' = if (applied) commit(s, if (alias) s.caller else s.frozen) else { ...s, phase: Unknown },
  }
  action write = any { finish(true, false), finish(false, false) }
  action cancel = all {
    Set(Writing, Readback).contains(s.phase), not(s.stopped),
    s' = { ...s, stopped: true },
  }
  // Losing the owner after a good journal read can still suppress the
  // reply. Only a call that changed the seal can have lost its write.
  // A read error never certifies absence, even on a pure replay.
  action rejectReply(r: Reply, changed: bool): bool = all {
    s.phase == Readback,
    s' = { ...s, phase: if (changed) Unknown else ReadFailed, reply: r },
  }
  action read(r: Reply, ignore: bool, wrongDigest: bool): bool = all {
    s.phase == Readback,
    Set(OwnerLost, Shutdown).contains(r) implies s.supplied,
    if ((r == Exact and not(s.stopped) and not(s.blocked) and s.saved == expected) or ignore)
      s' = { ...s, phase: Reported, reply: r, digest: if (wrongDigest) 2 else s.saved.manifest }
    else rejectReply(r, s.local != s.ticket),
  }
  action confirm = {
    nondet r = Set(Exact, Unreadable, Missing, Altered, OwnerLost, Shutdown).oneOf()
    read(r, false, false)
  }
  // A store accounting exclusion can also arrive after commit. A
  // restart alone never resolves it. This model has no reconciliation.
  action blockRead = all {
    s.phase == Readback, not(s.blocked), s' = { ...s, blocked: true },
  }
  // Store 3 denotes a new local issuer, even when the bytes survived.
  // Only caller observations are renewed. Retain input and budget faults.
  action reopen(applied: bool, how: Retry): bool = {
    val after = if (applied) commit(s, s.frozen) else s
    val newLocal = { ...after.local, store: 3 }
    val fresh = { ...newLocal, fence: original.fence }
    val renewed = match how {
      | Cached => after.ticket
      | OtherStore => { ...fresh, store: 2 }
      | OtherFence => { ...fresh, fence: 2 }
      | OldCheckpoint => { ...fresh, checkpoint: 1 }
      | _ => fresh
    }
    val source = how != NoSource
    val originalInput = if (Set(Foreign, WrongFence, Stale).contains(s.input)) Fit else s.input
    all {
      not(s.reopened), not(terminal) or s.phase == Unknown,
      not(applied) or s.phase == Writing,
      Set(Fresh, NoSource).contains(how) or (s.phase == Readback and durable),
      s' = { ...after, phase: Lookup, reopened: true, supplied: source, stopped: false,
        debt: after.blocked, found: after.saved != none, interrupted: s.phase == Writing or (s.phase == Unknown and not(durable)),
        input: originalInput, ticket: renewed, local: newLocal, change: Stable, reply: Missing, frozen: none,
        caller: if (how == DifferentInput) description(Profile)
                else if (source) description(originalInput) else none },
    }
  }
  action restart(applied: bool, source: bool): bool = reopen(applied, if (source) Fresh else NoSource)
  action crash = {
    nondet how = Set(Fresh, NoSource, Cached, OtherStore, OtherFence, OldCheckpoint, DifferentInput).oneOf()
    nondet a = Bool.oneOf()
    reopen(a, how)
  }
  action step = any { lookup, interfere, fill(false), admit, write, cancel, confirm, crash, blockRead, s' = s }

  val scope = (s.phase == Ready or s.phase == Writing) implies and {
    s.ticket == { ...original, store: if (s.reopened) 3 else 1 },
    s.input != Unsealed, s.frozen == expected, s.supplied, allowance(s.input) >= encoded,
  }
  val serialized = s.phase == Writing implies and {
    s.change != Canceled, not(s.blocked), not(durable), s.ticket == s.local,
  }
  val recovered = (s.found and s.phase == Readback) implies (ticketMatches and replay)
  val protected = s.debt implies (s.blocked and Set(Lookup, Refused).contains(s.phase))
  val once = and {
    s.writes <= 1, durable == (s.writes == 1),
    s.local.checkpoint == 1 + s.writes, durable implies s.saved == expected,
  }
  val prepaid = and {
    s.reserved >= 0, used + s.reserved == allowance(s.input),
    used + s.reserved + s.other <= capacity,
  }
  val honest = s.phase == Reported implies and {
    s.reply == Exact, durable, not(s.stopped), not(s.blocked), s.digest == expected.manifest,
  }
  val missing = s.phase == Absent implies (not(durable) and s.reopened and not(s.supplied) and exact)
  // Independent of the seal comparison. Only the invocation that
  // captured a fresh layout can pass through writing. Reopening clears
  // that input, even if the caller supplies identical bytes again.
  val classified = and {
    s.phase == Unknown implies (s.supplied and not(s.found) and s.frozen == expected),
    s.phase == ReadFailed implies (s.found and durable and s.frozen == none and ticketMatches),
    Set(OwnerLost, Shutdown).contains(s.reply) implies s.supplied,
  }
  val privateSet = s.charged and s.hidden
  val safe = and { scope, serialized, recovered, protected, once, prepaid, honest, missing, classified, privateSet }

  // Each fault bypasses one comparison or substitutes one observation.
  action legacy = any { step, open(Legacy) }
  action over = any { step, open(TooLarge) }
  action noSeal = any { step, open(Unsealed) }
  action store = any { step, open(Foreign) }
  action fence = any { step, open(WrongFence) }
  action checkpoint = any { step, open(Stale) }
  action manifest = any { step, open(Payload) }
  action profiles = any { step, open(Profile) }
  action order = any { step, open(Reordered) }
  action images = any { step, open(TagMoved) }
  action forgetDebt = any { step, begin(Fit, ForgetBlock) }
  action lostOwner = any { step, enter(Replaced) }
  action cachedTicket = any { step, all { durable, begin(Fit, SkipTicket) } }
  action changedLayout = any { step, begin(Fit, SkipLayout) }
  action unsupplied = any { step, begin(Fit, InventInput) }
  action readBlocked = any { step, all { s.blocked, read(Exact, true, false) } }
  action earlyAbsence = any { step, all { s.phase == Lookup, not(s.reopened), s' = { ...s, phase: Absent } } }
  action secondWrite = any { step, all { s.phase == Lookup, s.found, s' = commit(s, s.saved) } }
  action releaseSpare = any { step, all { durable, s.reserved > 0, s' = { ...s, reserved: 0 } } }
  action overspend = any { step, all { durable, s.reserved == 0, s' = { ...s, reserved: -1 } } }
  action stealUsed = any { step, all { durable, s.other == 0, s' = { ...s, other: capacity - s.reserved } } }
  action skipCancel = any { step, enter(Canceled) }
  action skipAccounting = any { step, enter(Blocked) }
  action overwrite = any { step, enter(Competitor) }
  action alias = any { step, finish(true, true) }
  action spend = any { step, fill(true) }
  action originalPayload = any { step, read(Exact, false, true) }
  action unavailable = any { step, read(Unreadable, true, false) }
  action trustMissing = any { step, read(Missing, true, false) }
  action trustOther = any { step, read(Altered, true, false) }
  action late = any { step, all { s.stopped, read(Exact, true, false) } }
  action early = any { step, all { s.phase == Writing, s' = { ...s, phase: Reported } } }
  action falseAbsence = any { step, all { s.phase == Lookup, durable, s' = { ...s, phase: Absent } } }
  action blameReplay = any { step, all { s.supplied, s.found, rejectReply(OwnerLost, true) } }
  action blameRead = any { step, all { not(s.supplied), rejectReply(Unreadable, true) } }
  action denyWrite = any { step, all { not(s.found), rejectReply(Shutdown, false) } }
  action ignoreOwnerLoss = any { step, read(OwnerLost, true, false) }
  action ignoreShutdown = any { step, read(Shutdown, true, false) }
  action refund = any { step, all { durable, s' = { ...s, charged: false } } }
  action publish = any { step, all { durable, s' = { ...s, hidden: false } } }

  // Counterexamples to these predicates witness reachable outcomes.
  val noDebt = not(s.debt and s.supplied and not(durable) and s.phase == Refused)
  val noBlockedRead = not(s.debt and durable and s.phase == Refused)
  val noStale = not(s.found and not(ticketMatches) and s.phase == Refused)
  val noMismatch = not(s.found and not(replay) and s.phase == Refused)
  val noReplaced = not(s.change == Replaced and not(durable) and s.phase == Refused)
  val noFailedReplay = not(s.phase == ReadFailed and s.supplied and s.reply == OwnerLost)
  val noLostWrite = not(s.phase == Unknown and durable and s.reply == OwnerLost)
  val noFailedRead = not(s.phase == ReadFailed and not(s.supplied) and s.reply == Unreadable)
  val noStoppedReplay = not(s.phase == ReadFailed and s.supplied and s.stopped and s.reply == Exact)
  val noClosedReplay = not(s.phase == ReadFailed and s.reply == Shutdown)
  val noClosedWrite = not(s.phase == Unknown and s.reply == Shutdown)
  val noRetryWriteLoss = not(s.phase == Unknown and durable and s.reopened and s.interrupted and s.reply == Exact and s.stopped)
  val noReplayed = not(s.found and s.supplied and s.phase == Reported)
  val noFit = not(s.phase == Reported and s.input == Fit and s.other == 2 and not(s.reopened))
  val noSpare = not(s.phase == Reported and s.input == Spare and s.reserved == 1 and s.other == 1)
  val noCompetition = not(s.change == Competitor and s.phase == Refused and durable)
  val noMutation = not(s.phase == Reported and s.change == Mutated and s.saved != s.caller)
  val noRefusal = not(s.phase == Refused and s.change == Canceled and not(durable))
  val noBlock = not(s.phase == Refused and s.change == Blocked and not(durable))
  val noLate = not(s.phase == Unknown and s.stopped and durable)
  val noRollback = not(s.phase == Unknown and not(durable))
  val noAbsence = not(s.interrupted and s.phase == Absent)
  val noLocal = not(s.phase == Reported and s.reopened and not(s.supplied))
  val noRetry = not(s.phase == Reported and s.interrupted and s.reopened and s.supplied and not(s.found))

  temporal settles = not(terminal) leadsTo terminal
  temporal progress = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(write,s) and weakFair(confirm,s)) implies settles
  temporal noFairLookup = (weakFair(admit,s) and weakFair(write,s) and weakFair(confirm,s)) implies settles
  temporal noFairAdmit = (weakFair(lookup,s) and weakFair(write,s) and weakFair(confirm,s)) implies settles
  temporal noFairWrite = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(confirm,s)) implies settles
  temporal noFairConfirm = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(write,s)) implies settles

  // After the one restart assume a stable store, no further competition
  // and responsive local operations. A committed layout needs no source.
  // Retrying an absent write still needs the exact input and enough space.
  action goodWrite = finish(true, false)
  action goodRead = read(Exact, false, false)
  action recover = any {
    all { not(s.reopened), step },
    all { s.reopened, any { lookup, fill(false), admit, goodWrite, goodRead, s' = s } },
  }
  val possible = s.phase == Lookup and s.reopened and ((durable and exact and replay) or (not(durable) and eligible))
  temporal succeeds = possible leadsTo (s.phase == Reported)
  temporal restored = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(goodWrite,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryLookup = (weakFair(admit,s) and weakFair(goodWrite,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryAdmit = (weakFair(lookup,s) and weakFair(goodWrite,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryGoodWrite = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryGoodRead = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(goodWrite,s)) implies succeeds
}
