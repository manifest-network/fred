// ENG-2313. A complete retained pair or single bound volume. Each reader
// has its own durable start and retirement. We assume the single-member
// reader compares the exact pinned files and joins its child before a
// successful reply. A pass yields no authority over subsequent storage.
module migrationRecordedSet {
  type Input = Pair | One | Retired | Partial | Busy | OtherStore | NonFirst | Nested | Overflow | Stale
  type Phase = Selecting | Reading | Answered | Checked | Reported | Refused
  type Answer = Exact | Omitted | PriorPass | OtherMember | OtherGroup | OtherDevice | WrongStamp | Failed
  type Drift = Stable | Replaced | Intervening | Unfinished | Unchanged
  type Fault = Normal | Trust(Answer) | Ignore(Drift) | Early | RejectGood
  type State = {
    input: Input, phase: Phase, ordinal: int, verified: Set[int],
    answer: Answer, owner: int, revision: int, busy: bool, checkedRevision: int,
    canceled: bool, canceledReply: bool, pinned: bool, deniedGood: bool,
    charged: bool, privateCopy: bool, sealed: bool,
  }
  var s: State
  pure def count(k: Input): int = if (k == One) 1 else 2
  pure def origin(k: Input): int = if (k == Retired) 2 else 1
  pure def firstRevision(k: Input): int = if (k == Overflow) 4 else 0
  // Six is the last usable even revision in this finite analogue.
  pure def admissible(k: Input): bool = and {
    not(Set(Partial, Busy, OtherStore, NonFirst, Nested, Stale).contains(k)),
    firstRevision(k) + 2 * count(k) <= 6,
  }
  pure def prefix(n: int): Set[int] = if (n == 0) Set() else if (n == 1) Set(1) else Set(1, 2)
  val last = count(s.input)
  val wanted = firstRevision(s.input) + 2 * s.ordinal
  val live = not(s.canceled)
  val done = s.phase == Reported or s.phase == Refused
  val fresh = s.owner == origin(s.input) and not(s.busy) and s.revision == wanted
  val genuine = s.answer == Exact and fresh and live
  action init = s' = {
    input: Pair, phase: Selecting, ordinal: 0, verified: Set(), answer: Omitted,
    owner: 1, revision: 0, busy: false, checkedRevision: 0, canceled: false,
    canceledReply: false, pinned: false, deniedGood: false,
    charged: true, privateCopy: true, sealed: false,
  }
  action openSet(k: Input, force: bool): bool = all {
    s.phase == Selecting,
    s' = if ((admissible(k) or force) and live)
      { ...s, input: k, phase: Reading, ordinal: 1, pinned: true,
        owner: origin(k), revision: firstRevision(k) }
      else { ...s, phase: Refused, input: k },
  }
  action choose = {
    nondet k = Set(Pair, One, Retired, Partial, Busy, OtherStore, NonFirst, Nested, Overflow, Stale).oneOf()
    openSet(k, false)
  }
  // A successful comparison advances the row twice. Treat even a typed
  // proof as untrusted across the callback boundary. Failed includes a
  // correct proof accompanied by an error. Unchanged models a spurious
  // response. Intervening is another complete reader before the reread.
  action reply(a: Answer, d: Drift, leak: bool): bool = all {
    s.phase == Reading, a == Exact or d == Stable,
    a != OtherMember or s.ordinal == 2,
    s' = { ...s, phase: Answered, answer: a, pinned: leak,
      owner: if (d == Replaced) s.owner + 1 else s.owner,
      revision: s.revision + (if (d == Unchanged) 0 else if (d == Intervening) 4
                else if (d == Unfinished) 3 else 2),
      busy: d == Unfinished },
  }
  action deliver = any {
    { nondet a = Set(Exact, Omitted, PriorPass, OtherMember, OtherGroup, OtherDevice, WrongStamp, Failed).oneOf()
      reply(a, Stable, false) },
    { nondet d = Set(Replaced, Intervening, Unfinished, Unchanged).oneOf()
      reply(Exact, d, false) },
  }
  // The stamp commits to all owner fields except the separately checked
  // revision. A still-active reader has an odd revision and a busy hold.
  action inspect(f: Fault): bool = {
    val sameOwner = s.owner == origin(s.input) or f == Ignore(Replaced)
    val advanced = s.revision == wanted or (f == Ignore(Intervening) and s.revision == wanted + 2)
       or (f == Ignore(Unchanged) and s.revision == wanted - 2)
    val settled = (not(s.busy) and advanced) or (f == Ignore(Unfinished) and s.busy)
    val ok = live and sameOwner and settled and (s.answer == Exact or f == Trust(s.answer)) and f != RejectGood
    val seen = if (genuine) s.verified.union(Set(s.ordinal)) else s.verified
    all {
      s.phase == Answered,
      s' = if (not(ok)) { ...s, phase: Refused, deniedGood: genuine }
        else if (s.ordinal == last or f == Early)
          { ...s, phase: Checked, verified: seen, checkedRevision: s.revision }
        else { ...s, phase: Reading, verified: seen, ordinal: s.ordinal + 1, pinned: true, answer: Omitted },
    }
  }
  action check = inspect(Normal)
  // A later retirement can change the journal after the locked read.
  // A later cancellation can also follow a successful return. Neither
  // makes the observation a durable seal or a continuing storage pin.
  action advance = all {
    s.phase == Checked or s.phase == Reported, s.owner == origin(s.input),
    s' = { ...s, owner: s.owner + 1, revision: s.revision + 2 },
  }
  action cancel = all {
    s.phase != Refused, live, s' = { ...s, canceled: true },
  }
  action publish(skip: bool): bool = all {
    s.phase == Checked,
    s' = if (live or skip) { ...s, phase: Reported, canceledReply: not(live) }
         else { ...s, phase: Refused },
  }
  action finish = publish(false)
  action step = any { choose, deliver, check, finish, cancel, advance, s' = s }

  val scoped = s.ordinal == 0 or admissible(s.input)
  val ordered = and {
    (s.phase == Reading or s.phase == Answered) implies s.verified == prefix(s.ordinal - 1),
    (s.phase == Checked or s.phase == Reported) implies
      (s.verified == prefix(last) and s.checkedRevision == firstRevision(s.input) + 2 * last),
  }
  val closed = s.pinned == (s.phase == Reading)
  val onTime = not(s.canceledReply)
  val possible = not(s.deniedGood)
  val privateOnly = s.privateCopy and s.charged and not(s.sealed)
  val safe = and { scoped, ordered, closed, onTime, possible, privateOnly }
  action trust(a: Answer): bool = any { step, inspect(Trust(a)) }
  action ignore(d: Drift): bool = any { step, inspect(Ignore(d)) }
  action noAnswer = trust(Omitted)
  action replay = trust(PriorPass)
  action reuseFirst = trust(OtherMember)
  action otherGroup = trust(OtherGroup)
  action otherDevice = trust(OtherDevice)
  action wrongStamp = trust(WrongStamp)
  action ignoreError = trust(Failed)
  action newOwner = ignore(Replaced)
  action extraReader = ignore(Intervening)
  action lostRetirement = ignore(Unfinished)
  action noTransitions = ignore(Unchanged)
  action firstOnly = any { step, inspect(Early) }
  action leak = any { step, reply(Exact, Stable, true) }
  action ignoreCancel = any { step, publish(true) }
  action refuseExact = any { step, inspect(RejectGood) }
  action refund = any { step, all { s.phase == Refused, s' = { ...s, charged: false } } }
  action seal = any { step, all { s.phase == Reported, s' = { ...s, sealed: true } } }
  action expose = any { step, all { s.phase == Reported, s' = { ...s, privateCopy: false } } }
  action incomplete = any { step, openSet(Partial, true) }
  action wrongIssuer = any { step, openSet(OtherStore, true) }
  action skipFirst = any { step, openSet(NonFirst, true) }
  action resumePass = any { step, openSet(Nested, true) }
  action useBusy = any { step, openSet(Busy, true) }
  action wrap = any { step, openSet(Overflow, true) }
  action useStale = any { step, openSet(Stale, true) }

  val noPair = not(s.phase == Reported and s.input == Pair)
  val noOne = not(s.phase == Reported and s.input == One)
  val noRetired = not(s.phase == Reported and s.input == Retired)
  val noLastFailure = not(s.phase == Refused and s.ordinal == 2 and s.answer == Failed)
  val noPostAdvance = not(s.phase == Reported and s.checkedRevision != s.revision)
  val noPostCancel = not(s.phase == Reported and s.canceled)
  val noLateRefusal = not(s.phase == Refused and s.checkedRevision > 0 and s.canceled)

  temporal settles = not(done) leadsTo done
  temporal progress = (weakFair(choose,s) and weakFair(deliver,s) and weakFair(check,s) and weakFair(finish,s)) implies settles
  temporal noSelection = (weakFair(deliver,s) and weakFair(check,s) and weakFair(finish,s)) implies settles
  temporal noReader = (weakFair(choose,s) and weakFair(check,s) and weakFair(finish,s)) implies settles
  temporal noJournal = (weakFair(choose,s) and weakFair(deliver,s) and weakFair(finish,s)) implies settles
  temporal noReply = (weakFair(choose,s) and weakFair(deliver,s) and weakFair(check,s)) implies settles
}
