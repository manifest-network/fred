// ENG-2313. One bound volume or a retained pair. Assume that a successful
// reader compares the exact pinned files and joins its child. A response
// describes an observation only. The callback itself may return bad data.
module migrationRecordedSet {
  type Input = Pair | One | Retired | Partial | Busy | OtherStore | NonFirst
             | Overflow | Stale | PairEdge | OneEdge | OneFull
  type Phase = Selecting | Reading | Answered | Checked | Reported | Refused
  type Answer = Exact | Omitted | PriorPass | OtherMember | OtherGroup | OtherDevice
              | OtherRevision | WrongStamp | Failed
  type Drift = Stable | Replaced | Intervening | Unfinished | CompetingBusy | Unchanged
  type Fault = Normal | Trust(Answer) | Ignore(Drift) | Early | RejectGood | IgnoreCancellation
  type Prior = NoneSaved | Abandoned | Completed
  type Request = {
    count: int, committed: int, first: int, issuer: int, observation: int,
    owner: int, start: int, held: bool, nested: bool,
  }
  type State = {
    input: Input, request: Request, phase: Phase, ordinal: int, verified: Set[int],
    attempt: int, prior: Prior, priorRevision: int, answerRevision: int,
    answer: Answer, owner: int, revision: int, busy: bool, checkedRevision: int,
    canceled: bool, late: bool, pinned: bool, deniedGood: bool,
    charged: bool, privateCopy: bool, sealed: bool,
  }
  var s: State
  pure def requestFor(k: Input): Request = {
    val n = if (Set(One, OneEdge, OneFull).contains(k)) 1 else 2
    val owner = if (k == Retired) 2 else 1
    {
      count: n, committed: if (k == Partial) 1 else n, first: if (k == NonFirst) 2 else 1,
      issuer: if (k == OtherStore) 2 else 1, observation: if (k == Stale) 0 else owner,
      owner: owner, held: k == Busy, nested: false,
      start: if (k == OneFull) 6 else if (k == OneEdge or k == Overflow) 4
             else if (k == PairEdge) 2 else if (k == Busy) 1 else 0,
    }
  }
  // Reserve room for a claim and retirement per member. Six represents
  // the final usable even revision. Use subtraction at the admission site.
  pure def admissible(r: Request): bool = and {
    r.first == 1, r.issuer == 1, r.observation == r.owner, not(r.nested),
    not(r.held), r.committed == r.count, r.start <= 6 - 2 * r.count,
  }
  pure def prefix(n: int): Set[int] = if (n == 0) Set() else if (n == 1) Set(1) else Set(1, 2)
  val last = s.request.count
  val wanted = s.request.start + 2 * s.ordinal
  val live = not(s.canceled)
  val done = s.phase == Reported or s.phase == Refused
  val fresh = s.owner == s.request.owner and not(s.busy) and s.revision == wanted
  val genuine = s.answer == Exact and s.answerRevision == wanted - 2 and fresh and live
  action init = s' = {
    input: Pair, request: requestFor(Pair), phase: Selecting, ordinal: 0, verified: Set(),
    attempt: 1, prior: NoneSaved, priorRevision: 0, answerRevision: 0, answer: Omitted,
    owner: 1, revision: 0, busy: false, checkedRevision: 0, canceled: false,
    late: false, pinned: false, deniedGood: false,
    charged: true, privateCopy: true, sealed: false,
  }
  action begin(k: Input, r: Request, force: bool, skipCancel: bool): bool = {
    val accepted = (admissible(r) or force) and (live or skipCancel)
    all {
      s.phase == Selecting,
      s' = { ...s, input: k, request: r, phase: if (accepted) Reading else Refused,
        ordinal: if (accepted) r.first else 0, pinned: accepted, late: accepted and not(live),
        owner: r.owner, revision: r.start, busy: r.held },
    }
  }
  action openSet(k: Input, force: bool): bool = all {
    s.attempt == 1, begin(k, requestFor(k), force, false),
  }
  // Re-read the owner after an actual pass. Neither the revision nor
  // a pending hold is reset. Only the next caller's lifetime is fresh.
  action retry = all {
    done, s.attempt == 1, s.ordinal > 0,
    s' = { ...s, attempt: 2, phase: Selecting, ordinal: 0, verified: Set(), answer: Omitted,
      request: { ...s.request, owner: s.owner, observation: s.owner, start: s.revision, held: s.busy },
      answerRevision: 0, checkedRevision: 0, canceled: false },
  }
  action reopen = all { s.attempt == 2, begin(s.input, s.request, false, false) }
  action choose = any {
    { nondet k = Set(Pair, One, Retired, Partial, Busy, OtherStore, NonFirst, Overflow, Stale, PairEdge, OneEdge, OneFull).oneOf()
      openSet(k, false) },
    reopen,
  }
  // Passing a reader already assigned to the running pass back into
  // the set API cannot disturb that pass or start another reader.
  action reenter(force: bool): bool = {
    val nested = { ...s.request, nested: true }
    all {
      s.phase == Reading, s.ordinal == 1,
      s' = if (force or admissible(nested)) { ...s, request: nested } else s,
    }
  }
  // A failed callback can retain its request before starting a reader.
  // Only a second invocation may replay that value or a prior answer.
  // The former isolates pass identity even at an identical revision.
  action reply(a: Answer, d: Drift, leak: bool): bool = {
    val delta = match d {
      | Unchanged => 0
      | Unfinished => 1
      | CompetingBusy => 3
      | Intervening => 4
      | _ => 2
    }
    val retain = s.attempt == 1 and s.ordinal == 1
    val saved = if (not(retain)) s.prior
      else if (a == Exact and d == Stable) Completed
      else if (a == Failed and d == Unchanged) Abandoned else NoneSaved
    all {
      s.phase == Reading, s.revision + delta <= 6,
      a == Exact or d == Stable or
        (Set(Failed, Omitted).contains(a) and Set(Unfinished, Unchanged, Replaced).contains(d)),
      a != OtherMember or s.ordinal == 2,
      a != PriorPass or (s.attempt == 2 and s.prior != NoneSaved and s.ordinal == 1),
      s' = { ...s, phase: Answered, answer: a, pinned: leak, prior: saved,
        priorRevision: if (retain) s.revision else s.priorRevision,
        answerRevision: if (a == OtherRevision) s.revision + 1
          else if (a == PriorPass) s.priorRevision else s.revision,
        owner: if (d == Replaced) s.owner + 1 else s.owner,
        revision: s.revision + delta, busy: d == Unfinished or d == CompetingBusy },
    }
  }
  action deliver = any {
    { nondet a = Set(Exact, Omitted, PriorPass, OtherMember, OtherGroup, OtherDevice, OtherRevision, WrongStamp, Failed).oneOf()
      reply(a, Stable, false) },
    { nondet d = Set(Replaced, Intervening, Unfinished, CompetingBusy, Unchanged).oneOf()
      reply(Exact, d, false) },
    { nondet a = Set(Failed, Omitted).oneOf()
      nondet d = Set(Unchanged, Unfinished, Replaced).oneOf()
      reply(a, d, false) },
  }

  // Compare the answer's starting revision, then the owner's final
  // revision. Neither comparison can stand in for the other.
  action inspect(f: Fault): bool = {
    val sameOwner = s.owner == s.request.owner or f == Ignore(Replaced)
    val advanced = s.revision == wanted or (f == Ignore(Intervening) and s.revision == wanted + 2)
       or (f == Ignore(Unchanged) and s.revision == wanted - 2)
    val settled = (not(s.busy) and advanced) or (s.busy and
      ((f == Ignore(Unfinished) and s.revision == wanted - 1)
        or (f == Ignore(CompetingBusy) and s.revision == wanted + 1)))
    val stampOK = s.answerRevision == wanted - 2 or f == Trust(OtherRevision)
    val answerOK = s.answer == Exact or s.answer == OtherRevision or f == Trust(s.answer)
    val ok = (live or f == IgnoreCancellation) and sameOwner and settled and stampOK and answerOK and f != RejectGood
    val seen = if (genuine) s.verified.union(Set(s.ordinal)) else s.verified
    all {
      s.phase == Answered,
      s' = if (not(ok)) { ...s, phase: Refused, deniedGood: genuine }
        else if (s.ordinal == last or f == Early)
          { ...s, phase: Checked, verified: seen, checkedRevision: s.revision, late: not(live) }
        else { ...s, phase: Reading, verified: seen, ordinal: s.ordinal + 1, pinned: true,
          answer: Omitted, late: not(live) },
    }
  }
  action check = inspect(Normal)
  // An unused grant retired after the locked read changes the owner
  // checksum without advancing the local reader revision.
  action advance = all {
    s.phase == Checked or s.phase == Reported, s.owner == 1,
    s' = { ...s, owner: 2 },
  }
  action cancel = all {
    s.phase != Refused, live, s' = { ...s, canceled: true },
  }
  action publish(skip: bool): bool = all {
    s.phase == Checked,
    s' = if (live or skip) { ...s, phase: Reported, late: not(live) }
         else { ...s, phase: Refused },
  }
  action finish = publish(false)
  action step = any { choose, deliver, check, finish, cancel, advance, retry, reenter(false), s' = s }

  // Independent admission oracle. Neither the admission guard nor the
  // reader's own result determines whether this history was admissible.
  val scoped = and {
    s.revision <= 6, s.checkedRevision <= 6,
    s.ordinal != 0 implies and {
      Set(Pair, Retired, One, PairEdge, OneEdge).contains(s.input),
      not(s.request.nested), not(s.request.held), s.request.first == 1,
      s.request.start + 2 * last <= 6, s.ordinal <= s.request.committed,
    },
  }
  val ordered = and {
    (s.phase == Reading or s.phase == Answered) implies s.verified == prefix(s.ordinal - 1),
    (s.phase == Checked or s.phase == Reported) implies
      (s.verified == prefix(last) and s.checkedRevision == s.request.start + 2 * last),
  }
  val closed = s.pinned == (s.phase == Reading)
  val onTime = not(s.late)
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
  action wrongRevision = trust(OtherRevision)
  action ignoreError = trust(Failed)
  action newOwner = ignore(Replaced)
  action extraReader = ignore(Intervening)
  action lostRetirement = ignore(Unfinished)
  action competingReader = ignore(CompetingBusy)
  action noTransitions = ignore(Unchanged)
  action firstOnly = any { step, inspect(Early) }
  action leak = any { step, reply(Exact, Stable, true) }
  action leakOnError = any { step, reply(Failed, Unfinished, true) }
  action startCanceled = any { step, all { s.attempt == 1, begin(Pair, requestFor(Pair), false, true) } }
  action checkCanceled = any { step, inspect(IgnoreCancellation) }
  action ignoreCancel = any { step, publish(true) }
  action refuseExact = any { step, inspect(RejectGood) }
  action dropCharge = all { s.phase == Refused, s' = { ...s, charged: false } }
  action refund = any { step, dropCharge }
  action publishSeal = all { s.phase == Reported, s' = { ...s, sealed: true } }
  action seal = any { step, publishSeal }
  action exposeCopy = all { s.phase == Reported, s' = { ...s, privateCopy: false } }
  action expose = any { step, exposeCopy }
  action incomplete = any { step, openSet(Partial, true) }
  action wrongIssuer = any { step, openSet(OtherStore, true) }
  action skipFirst = any { step, openSet(NonFirst, true) }
  action resumePass = any { step, reenter(true) }
  action useBusy = any { step, openSet(Busy, true) }
  action wrap = any { step, openSet(Overflow, true) }
  action wrapOne = any { step, openSet(OneFull, true) }
  action useStale = any { step, openSet(Stale, true) }

  val noPair = not(s.phase == Reported and s.input == Pair)
  val noOne = not(s.phase == Reported and s.input == One)
  val noRetired = not(s.phase == Reported and s.input == Retired)
  val noLastFailure = not(s.phase == Refused and s.ordinal == 2 and s.answer == Failed)
  val noPostAdvance = not(s.phase == Reported and s.request.owner != s.owner)
  val noPostCancel = not(s.phase == Reported and s.canceled)
  val noLateRefusal = not(s.phase == Refused and s.checkedRevision > 0 and s.canceled)
  val noPairLimit = not(s.phase == Reported and s.input == PairEdge and s.checkedRevision == 6)
  val noOneLimit = not(s.phase == Reported and s.input == OneEdge and s.checkedRevision == 6)
  val noRetry = not(s.phase == Reported and s.attempt == 2 and s.prior == Completed)
  val noReplay = not(s.phase == Refused and s.answer == PriorPass and s.prior == Completed and live)
  val noSameStamp = not(s.phase == Refused and s.answer == PriorPass and s.prior == Abandoned and live)
  val noExhaustion = not(s.attempt == 2 and s.phase == Refused and s.ordinal == 0 and live
    and s.prior == Completed and s.request.start == 4 and last == 2 and not(s.busy))
  val noHeldRetry = not(s.attempt == 2 and s.phase == Refused and s.ordinal == 0 and s.busy and live)
  temporal settles = not(done) leadsTo done
  temporal progress = (weakFair(choose,s) and weakFair(deliver,s) and weakFair(check,s) and weakFair(finish,s)) implies settles
  temporal noSelection = (weakFair(deliver,s) and weakFair(check,s) and weakFair(finish,s)) implies settles
  temporal noReader = (weakFair(choose,s) and weakFair(check,s) and weakFair(finish,s)) implies settles
  temporal noJournal = (weakFair(choose,s) and weakFair(deliver,s) and weakFair(finish,s)) implies settles
  temporal noReply = (weakFair(choose,s) and weakFair(deliver,s) and weakFair(check,s)) implies settles
}
