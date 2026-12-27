// ENG-2313. B can remember the exact v2 layout behind an already sealed
// volume set. Equality stands for comparing the complete canonical bytes
// committed by the layout digest. A manifest digest alone cannot do that.
// Keep the transfer seal, ownership decision and snapshot distinct.
module migrationHandoffSnapshot {
  type Phase = Lookup | Ready | Writing | Readback | Reported | Refused | Unknown | Absent
  type Layout = { manifest: int, profiles: int, order: int, images: int }
  type Origin = { store: int, fence: int, checkpoint: int }
  type Reply = Exact | Unreadable | Missing | Altered
  type Input = Fit | Spare | Legacy | TooLarge | Unsealed | Foreign | WrongFence | Stale
    | Payload | Profile | Reordered | TagMoved
  type Change = Stable | Canceled | Blocked | Competitor | Mutated
  type State = {
    phase: Phase, input: Input, change: Change, local: Origin, ticket: Origin,
    caller: Layout, frozen: Layout, saved: Layout, stopped: bool,
    reserved: int, other: int, writes: int, reopened: bool, supplied: bool,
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
    reserved: allowance(i), other: 0, writes: 0, reopened: false, supplied: true,
    reply: Missing, digest: 0, charged: true, hidden: true,
  }
  action init = {
    nondet i = Set(Fit, Spare, Legacy, TooLarge, Unsealed, Foreign, WrongFence,
      Stale, Payload, Profile, Reordered, TagMoved).oneOf()
    start(i)
  }
  val durable = s.saved != none
  val terminal = Set(Reported, Refused, Unknown, Absent).contains(s.phase)
  val used = if (durable) encoded else 0
  val exact = s.input != Unsealed and s.local == s.ticket
  val room = encoded <= s.reserved
  val eligible = exact and room and s.caller == expected
  // Reopening loses the seal handle. Only a fresh booking can read the
  // local result. The old source and its layout need not be available.
  action open(ignore: Input): bool = {
    val admitted = eligible or (s.input == ignore and ignore != Fit)
    all {
      s.phase == Lookup,
      s' = if (durable) { ...s, phase: Readback }
           else if (s.input == Unsealed and ignore != Unsealed) { ...s, phase: Refused }
           else if (not(s.supplied)) { ...s, phase: Absent }
           else if (admitted) { ...s, phase: Ready, frozen: s.caller }
           else { ...s, phase: Refused },
    }
  }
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
           else { ...s, change: c },
    }
  }
  action interfere = {
    nondet c = Set(Canceled, Blocked, Competitor, Mutated).oneOf()
    race(c)
  }
  // One unrelated booking can consume every byte outside this hold.
  action fill(steal: bool): bool = all {
    s.other == 0, not(terminal),
    s' = { ...s, other: capacity - used - (if (steal) 0 else s.reserved) },
  }
  action enter(ignore: Change): bool = all {
    s.phase == Ready,
    s' = if ((s.change == Canceled and ignore != Canceled) or (s.change == Blocked and ignore != Blocked)
            or ((s.ticket != s.local or durable) and ignore != Competitor))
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
  action read(r: Reply, ignore: bool, wrongDigest: bool): bool = all {
    s.phase == Readback,
    s' = if ((r == Exact and not(s.stopped) and s.saved == expected) or ignore)
      { ...s, phase: Reported, reply: r, digest: if (wrongDigest) 2 else s.saved.manifest }
      else { ...s, phase: Unknown, reply: r },
  }
  action confirm = {
    nondet r = Set(Exact, Unreadable, Missing, Altered).oneOf()
    read(r, false, false)
  }
  action restart(applied: bool, source: bool): bool = {
    val after = if (applied) commit(s, s.frozen) else s
    all {
      not(s.reopened), not(terminal) or s.phase == Unknown,
      not(applied) or s.phase == Writing,
      s' = { ...after, phase: Lookup, reopened: true, supplied: source, stopped: false,
        ticket: after.local, change: Stable, reply: Missing, frozen: none,
        caller: if (source) description(s.input) else none },
    }
  }
  action crash = {
    nondet a = Bool.oneOf()
    nondet b = Bool.oneOf()
    restart(a, b)
  }
  action step = any { lookup, interfere, fill(false), admit, write, cancel, confirm, crash, s' = s }

  val scope = (s.phase == Ready or s.phase == Writing) implies and {
    s.ticket == original, s.input != Unsealed, s.frozen == expected, s.supplied,
    allowance(s.input) >= encoded,
  }
  val serialized = s.phase == Writing implies and {
    s.change != Canceled, s.change != Blocked, not(durable), s.ticket == s.local,
  }
  val once = and {
    s.writes <= 1, durable == (s.writes == 1),
    s.local.checkpoint == 1 + s.writes, durable implies s.saved == expected,
  }
  val prepaid = and {
    s.reserved >= 0, used + s.reserved == allowance(s.input),
    used + s.reserved + s.other <= capacity,
  }
  val honest = s.phase == Reported implies and {
    s.reply == Exact, durable, not(s.stopped), s.digest == expected.manifest,
  }
  val missing = s.phase == Absent implies (not(durable) and s.reopened and not(s.supplied) and s.input != Unsealed)
  val privateSet = s.charged and s.hidden
  val safe = and { scope, serialized, once, prepaid, honest, missing, privateSet }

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
  action refund = any { step, all { durable, s' = { ...s, charged: false } } }
  action publish = any { step, all { durable, s' = { ...s, hidden: false } } }

  // Counterexamples to these predicates witness reachable outcomes.
  val noFit = not(s.phase == Reported and s.input == Fit and s.other == 2 and not(s.reopened))
  val noSpare = not(s.phase == Reported and s.input == Spare and s.reserved == 1 and s.other == 1)
  val noCompetition = not(s.change == Competitor and s.phase == Refused and durable)
  val noMutation = not(s.phase == Reported and s.change == Mutated and s.saved != s.caller)
  val noRefusal = not(s.phase == Refused and s.change == Canceled and not(durable))
  val noBlock = not(s.phase == Refused and s.change == Blocked and not(durable))
  val noLate = not(s.phase == Unknown and s.stopped and durable)
  val noRollback = not(s.phase == Unknown and not(durable))
  val noAbsence = not(s.phase == Absent)
  val noLocal = not(s.phase == Reported and s.reopened and not(s.supplied))
  val noRetry = not(s.phase == Reported and s.reopened and s.supplied and s.ticket == original)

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
    all { s.reopened, any { lookup, admit, goodWrite, goodRead, s' = s } },
  }
  val possible = s.phase == Lookup and s.reopened and (durable or (s.supplied and eligible))
  temporal succeeds = possible leadsTo (s.phase == Reported)
  temporal restored = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(goodWrite,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryLookup = (weakFair(admit,s) and weakFair(goodWrite,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryAdmit = (weakFair(lookup,s) and weakFair(goodWrite,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryGoodWrite = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryGoodRead = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(goodWrite,s)) implies succeeds
}
