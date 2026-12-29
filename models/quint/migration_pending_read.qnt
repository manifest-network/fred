// ENG-2304. Observe an already identified target at one trusted height.
// A caller still compares the ordered items with the sealed plan and
// obtains fresh evidence under the placement claims. No lease is bound.
module migrationPendingRead {
  type Phase = Open | Read | Confirm | Reply | Observed | Interrupted | InvalidQuery | Refused | Unavailable | Exhausted
  type Tip = { chain: int, height: int, block: int, now: int }
  type Source = { at: int, id: int, tenant: int, provider: int, stopped: bool }
  type Target = { at: int, id: int, tenant: int, provider: int, pending: bool, clean: bool,
                  manifest: int, count: int, created: int }
  type Budget = { activate: int, ready: int, callback: int, ack: int, margin: int }
  type Outage = Online | Opening | Parameters | OldLease | NewLease | FinalTip
  type Evidence = {
    first: Tip, last: Tip, paramsAt: int, timeout: int, source: Source, target: Target,
    client: int, outage: Outage, cutoff: int, cost: Budget, wall: int, jump: int,
  }
  type Fault = Sound | WrongChain | ReusedID | OldHeight | NoBlock | UnknownTime | TrustFuture | TrustStale
    | StaleParams | ShortTimeout | LongTimeout | StaleSource | OtherSource | SourceTenant | SourceProvider | LiveSource
    | StaleTarget | OtherTarget | TargetTenant | TargetProvider | NotPending | PriorEffect
    | TrustMissing | TrustWrong | TrustCount | TrustCreated | BypassConfirm
    | ChangedNetwork | ChangedHeight | ChangedBlock | ChangedTime
    | IgnoreCutoff | ResetTimeout | SkipDelay | IgnoreWall | EqualBudget | EmptyBudget
    | SkipCaller | ReuseRead | ExtendRetry | InventReply | ForeignClient | LargeBudget
    | NoReady | NoCallback | NoAck | NoMargin | NoCutoff | BirthID | BirthTime | EarlierTip
    | IgnoreChain | IgnoreJump | TrustFinalAge | TrustFinalFuture | TrustElapsed
    | IgnoreParamsOutage | IgnoreSourceOutage | IgnoreTargetOutage | IgnoreTipOutage
    | RejectSkew | RejectHeight | RejectOutage | RetryInvalid | RetryMismatch | RetryExpired
    | ConflateCancel | SpendStale | StaleOrigin
    | PreferOutage | PreferMismatch | RejectMoved
  // Consumer failures are independent of the RPC phase.
  type UseFault = CheckAll | SkipClient | SkipQuery | SkipOrigin | SkipCutoff | TotalOnly | TrustReply
    | SkipReadAge | SkipAge | SkipPast | SkipFuture | RefundTime | SkipForward | RenewWindow
  type Request = { client: int, query: int, block: int, cost: Budget, cutoff: int }
  type Delivery = { request: Request, pause: int, shift: int, result: Phase }
  type Inspection = Waiting | Checked(Delivery)
  type Caller = Active | Lost(Phase)
  type State = {
    phase: Phase, facts: Evidence, caller: Caller, boot: int, delay: int, opened: int,
    sampled: int, confirmed: int, deadline: int, limit: int, retried: bool, delivery: Inspection,
  }
  var s: State

  // Whole seconds. Positive timestamps before creation are distinct
  // from malformed timestamps. Block 5 is the inclusion evidence.
  pure val birth = { chain: 1, height: 5, block: 7, now: 2 }
  pure val tip = { chain: 1, height: 6, block: 8, now: 51 }
  pure val nextTip = { chain: 1, height: 7, block: 9, now: 52 }
  pure val original = { at: 6, id: 1, tenant: 1, provider: 1, stopped: true }
  pure val candidate = { at: 6, id: 2, tenant: 1, provider: 1, pending: true, clean: true,
                         manifest: 1, count: 2, created: 2 }
  pure val work = { activate: 1, ready: 1, callback: 1, ack: 1, margin: 4 }
  pure val exact = {
    first: tip, last: tip, paramsAt: 6, timeout: 60, source: original, target: candidate,
    client: 1, outage: Online, cutoff: 66, cost: work, wall: 51, jump: 0,
  }
  pure val creation = {
    ...exact, first: birth, last: birth, paramsAt: 5, wall: 2,
    source: { ...original, at: 5 }, target: { ...candidate, at: 5 },
  }
  pure val another = {
    ...exact, first: nextTip, last: nextTip, paramsAt: 7, timeout: 65,
    source: { ...original, at: 7 }, target: { ...candidate, at: 7 },
    cutoff: 81, cost: { ...work, ready: 2 },
  }
  pure val tight = { ...exact, cutoff: 60 }
  pure val behind = { ...tight, wall: 50 }
  pure val skewed = { ...exact, wall: 52 }
  pure val offline = { ...exact, outage: Opening }
  pure val moving = { ...exact, last: nextTip }
  pure val staleAtEnd = { ...exact, wall: 54, timeout: 65 }
  pure val slow = { ...exact, wall: 50, timeout: 65, cost: { ...work, activate: 3, margin: 2 } }
  pure val forward = { ...exact, jump: 3 }
  pure val backward = { ...skewed, jump: -1 }
  pure val badParams = { ...exact, timeout: 59, outage: NewLease }
  pure val badSource = { ...exact, source: { ...original, stopped: false }, outage: NewLease }
  pure val badHeader = { ...exact, source: { ...original, at: 5 }, target: { ...candidate, pending: false } }
  pure def earliest(a: int, b: int): int = if (a < b) a else b
  pure def later(a: int, b: int): int = if (a > b) a else b
  pure def total(b: Budget): int = b.activate + b.ready + b.callback + b.ack + b.margin
  action start(e: Evidence): bool = s' = {
    phase: Open, facts: e, caller: Active, boot: 1, delay: 0,
    opened: 0, sampled: 0, confirmed: 0, deadline: 0, limit: e.cutoff, retried: false, delivery: Waiting,
  }
  val live = s.caller == Active
  val finished = Set(Observed, Interrupted, InvalidQuery, Refused, Unavailable, Exhausted).contains(s.phase)
  action cancel = all { not(finished), live, s' = { ...s, caller: Lost(s.phase) } }
  action waitSome = all {
    not(finished), s.delay < 3,
    s' = { ...s, delay: s.delay + 1 },
  }

  action beginRead(f: Fault): bool = {
    val e = s.facts
    val h = e.first
    val c = e.cost
    val query = and {
      c.activate > 0 or f == EmptyBudget, c.ready > 0 or f == NoReady,
      c.callback > 0 or f == NoCallback, c.ack > 0 or f == NoAck,
      c.margin > 0 or f == NoMargin, total(c) < 86400 or f == LargeBudget,
      e.cutoff > 0 or f == NoCutoff, e.client == s.boot or f == ForeignClient,
    }
    val linked = and {
      h.chain == birth.chain or f == WrongChain, h.height >= birth.height or f == OldHeight,
      h.block > 0 or f == NoBlock,
      h.height <= birth.height or h.block != birth.block or f == ReusedID,
      if (h.now <= 0) f == UnknownTime else h.now >= birth.now or f == EarlierTip,
      h.height != birth.height or h.block == birth.block or f == BirthID,
      h.height != birth.height or h.now == birth.now or f == BirthTime,
    }
    val close = (h.now - e.wall <= c.margin or f == TrustFuture)
      and (e.wall - h.now <= c.margin or f == TrustStale)
    all {
      s.phase == Open,
      s' = if (not(query)) { ...s, phase: if (f == RetryInvalid) Unavailable else InvalidQuery }
           else if (not(live) and f != SkipCaller) { ...s, phase: Interrupted }
           else if (e.outage == Opening and f != InventReply) { ...s, phase: Unavailable }
           else if (not(linked)) { ...s, phase: Refused }
           else if (not(close)) { ...s, phase: if (f == RejectSkew) Refused else Unavailable }
           else { ...s, phase: Read, opened: s.boot },
    }
  }
  // Each height header is checked before the corresponding record.
  // A bad response header or RPC error does not contradict a lease.
  action readPair(f: Fault): bool = {
    val e = s.facts
    val a = e.source
    val b = e.target
    val at = e.first.height
    val oldOK = and {
      a.id == 1 or f == OtherSource, a.provider == 1 or f == SourceProvider,
      a.tenant == 1 or f == SourceTenant, a.stopped or f == LiveSource,
    }
    val newOK = and {
      b.id == 2 or f == OtherTarget, b.provider == 1 or f == TargetProvider,
      b.tenant == 1 or f == TargetTenant, b.pending or f == NotPending, b.clean or f == PriorEffect,
      b.manifest == 1 or (b.manifest == 0 and f == TrustMissing)
        or (b.manifest != 0 and f == TrustWrong),
      b.count == 2 or f == TrustCount, b.created == birth.now or f == TrustCreated,
    }
    val mismatch = if (f == RetryMismatch) Unavailable else Refused
    val badHeader = if (f == RejectHeight) Refused else Unavailable
    val result =
      if (not(live) and f != SkipCaller) Interrupted
      else if (f == PreferOutage and e.outage == NewLease) Unavailable
      else if (f == PreferMismatch and not(newOK)) mismatch
      else if (e.outage == Parameters and f != IgnoreParamsOutage) Unavailable
      else if (e.paramsAt != at and f != StaleParams) badHeader
      else if ((e.timeout < 60 and f != ShortTimeout) or (e.timeout > 86400 and f != LongTimeout)) mismatch
      else if (e.outage == OldLease and f != IgnoreSourceOutage) Unavailable
      else if (a.at != at and f != StaleSource) badHeader
      else if (not(oldOK)) mismatch
      else if (e.outage == NewLease and f != IgnoreTargetOutage) Unavailable
      else if (b.at != at and f != StaleTarget) badHeader
      else if (not(newOK)) mismatch
      else Confirm
    all {
      s.phase == Read,
      s' = { ...s, phase: result, sampled: if (result == Confirm) s.boot else 0 },
    }
  }
  action recheck(f: Fault): bool = {
    val a = s.facts.first
    val b = s.facts.last
    val stable = and {
      a.chain == b.chain or f == ChangedNetwork,
      a.height == b.height or f == ChangedHeight,
      a.block == b.block or f == ChangedBlock,
      a.now == b.now or f == ChangedTime,
    }
    all {
      s.phase == Confirm,
      s' = if (not(live) and f != SkipCaller)
             { ...s, phase: if (f == ConflateCancel) Refused else Interrupted }
           else if (s.facts.outage == FinalTip and f != IgnoreTipOutage)
             { ...s, phase: if (f == RejectOutage) Refused else Unavailable }
           else if (not(stable)) { ...s, phase: if (f == RejectMoved) Refused else Unavailable }
           else { ...s, phase: Reply, confirmed: s.boot },
    }
  }
  action supply(f: Fault): bool = {
    val e = s.facts
    val origin = if (f == ResetTimeout) e.first.now else e.target.created
    val by = if (f == IgnoreCutoff) origin + e.timeout else earliest(s.limit, origin + e.timeout)
    val base = if (f == IgnoreWall) e.first.now else if (f == IgnoreChain) e.wall else later(e.wall, e.first.now)
    val now = e.wall + s.delay + e.jump
    val accounted = base + (if (f == SkipDelay) 0 else s.delay)
    val need = total(e.cost) + (if (f == IgnoreJump) accounted else later(accounted, now))
    val staleClock = or {
      s.delay > e.cost.margin and f != TrustElapsed,
      now - e.first.now > e.cost.margin and f != TrustFinalAge,
      e.first.now - now > e.cost.margin and f != TrustFinalFuture,
    }
    all {
      s.phase == Reply or (s.phase == Confirm and f == BypassConfirm),
      s' = if (staleClock) { ...s, phase: if (f == SpendStale) Exhausted else Unavailable }
           else if (need > by or (need == by and f != EqualBudget))
             { ...s, phase: if (f == RetryExpired) Unavailable else Exhausted }
           else if (not(live) and f != SkipCaller) { ...s, phase: Interrupted }
           else { ...s, phase: Observed, deadline: by },
    }
  }

  // Reacquire both historical inclusion and the entire query on a new
  // client. Only a moving tip advances to the next reference snapshot.
  // Preserve the operation cutoff and the elapsed work across restart.
  // Check exactly one use of a reply. Reboot can discard an unconsumed
  // observation, but must not rewind time after the consumer's probe.
  val canRestart = s.delivery == Waiting and s.boot == 1 and
    Set(exact, offline, tight, skewed, moving).contains(s.facts)
  action restart(f: Fault): bool = {
    val e = s.facts
    val source = if (e == moving) another else e
    all {
      canRestart,
      s' = if (f == ReuseRead) { ...s, boot: 2, caller: Active }
           else { ...s, phase: Open, boot: 2, caller: Active, delay: 0,
                  facts: { ...source, client: if (f == StaleOrigin) 1 else 2, outage: Online,
                    wall: e.wall + s.delay, cutoff: e.cutoff, cost: e.cost },
                  opened: 0, sampled: 0, confirmed: 0, deadline: 0,
                  delivery: Waiting, retried: s.phase == Unavailable, limit: if (f == ExtendRetry) 100 else s.limit },
    }
  }
  action openTip = beginRead(Sound)
  action sample = readPair(Sound)
  action confirmTip = recheck(Sound)
  action reply = supply(Sound)
  action reboot = restart(Sound)
  action step = any { openTip, sample, confirmTip, reply, waitSome, cancel, reboot, s' = s }

  // Reference records and expected failure classes are independent of
  // the transition guards. All fixtures use one of three positive costs.
  val anchored = s.limit == s.facts.cutoff and (s.boot == 2 implies s.facts.client == 2)
  val validRequest = and {
    s.facts.client == s.boot, s.facts.cutoff > 0,
    Set(work, another.cost, slow.cost).contains(s.facts.cost),
  }
  val knownTip = Set(birth, tip, nextTip).contains(s.facts.first)
  val openClock = and {
    s.facts.wall >= s.facts.first.now - s.facts.cost.margin,
    s.facts.wall <= s.facts.first.now + s.facts.cost.margin,
  }
  val usable = validRequest and s.facts.outage != Opening and knownTip and openClock
  val parametersHere = s.facts.outage != Parameters and s.facts.paramsAt == s.facts.first.height
  val timeoutMatches = Set(60, 65).contains(s.facts.timeout)
  val sourceHere = s.facts.outage != OldLease and s.facts.source.at == s.facts.first.height
  val sourceMatches = { ...s.facts.source, at: 6 } == original
  val targetHere = s.facts.outage != NewLease and s.facts.target.at == s.facts.first.height
  val targetMatches = { ...s.facts.target, at: 6 } == candidate
  val matching = usable and parametersHere and timeoutMatches and sourceHere and sourceMatches and targetHere and targetMatches
  val coherent = matching and s.facts.outage == Online and s.facts.last == s.facts.first
  val attentive = finished or live or s.caller == Lost(s.phase)
  val opened = s.opened != 0 implies (s.opened == s.boot and usable)
  val sampled = s.sampled != 0 implies (s.sampled == s.boot and s.opened == s.boot and matching)
  val confirmed = s.confirmed != 0 implies (s.confirmed == s.boot and s.sampled == s.boot and coherent)
  val expected = if (s.facts.cutoff == 60) 60
    else if (s.facts.timeout == 60) 62 else if (s.facts.cutoff == 66) 66 else 67
  val fresh = and {
    s.delay <= s.facts.cost.margin,
    s.facts.wall + s.delay + s.facts.jump >= s.facts.first.now - s.facts.cost.margin,
    s.facts.wall + s.delay + s.facts.jump <= s.facts.first.now + s.facts.cost.margin,
  }
  val demand = if (s.facts.cost == another.cost) 9 else 8
  val enough = and {
    s.facts.first.now + s.delay + demand < expected,
    s.facts.wall + s.delay + demand < expected,
    s.facts.wall + s.delay + s.facts.jump + demand < expected,
  }
  val current = if (s.phase == Observed)
    and { live, coherent, fresh, enough, s.confirmed == s.boot, s.deadline == expected }
    else s.deadline == 0
  // At the return boundary Go checks the window before the last caller
  // check. The preceding RPCs check cancellation before the response.
  val outcome =
    if (not(validRequest)) InvalidQuery
    else if (s.confirmed == s.boot and not(fresh)) Unavailable
    else if (s.confirmed == s.boot and not(enough)) Exhausted
    else if (not(live)) Interrupted
    else if (s.facts.outage == Opening) Unavailable
    else if (not(knownTip)) Refused
    // A later RPC cannot overwrite a result already returned.
    else if (not(openClock) or not(parametersHere)) Unavailable
    else if (not(timeoutMatches)) Refused
    else if (not(sourceHere)) Unavailable
    else if (not(sourceMatches)) Refused
    else if (not(targetHere)) Unavailable
    else if (not(targetMatches)) Refused
    else if (not(coherent)) Unavailable
    else Observed
  // CheckedLeases validates a caller-supplied origin and the full
  // reservation before copying. Each invocation reads the same pair.
  // Pick an arbitrary invocation, including time spent in the copy.
  val issued = { client: s.boot, query: 1, block: birth.block, cost: s.facts.cost, cutoff: s.limit }
  val redistributed = { ...s.facts.cost, callback: s.facts.cost.callback + 1, margin: s.facts.cost.margin - 1 }
  val foreign = { ...issued, client: 3 - s.boot }
  val otherQuery = { ...issued, query: 2 }
  val otherBlock = { ...issued, block: 8 }
  val otherBudget = { ...issued, cost: redistributed }
  val otherCutoff = { ...issued, cutoff: s.limit + 1 }

  action inspect(q: Request, pause: int, shift: int, f: UseFault): bool = {
    val e = s.facts
    val bound = and {
      q.client == e.client or f == SkipClient, q.query == 1 or f == SkipQuery,
      q.block == birth.block or f == SkipOrigin, q.cutoff == e.cutoff or f == SkipCutoff,
      q.cost == e.cost or (f == TotalOnly and total(q.cost) == total(e.cost)),
    }
    val elapsed = if (f == SkipReadAge) pause else s.delay + pause
    val wall = e.wall + e.jump + s.delay + pause + shift
    val accounted = later(e.first.now, e.wall) + elapsed
    val at = if (f == RefundTime) wall else if (f == SkipForward) accounted else later(wall, accounted)
    val stale = or {
      elapsed > e.cost.margin and f != SkipAge,
      wall - e.first.now > e.cost.margin and f != SkipPast,
      e.first.now - wall > e.cost.margin and f != SkipFuture,
    }
    val result = if (not(bound)) InvalidQuery
      else if (f == TrustReply) Observed
      else if (stale) Unavailable
      else if (at + total(e.cost) >= s.deadline and f != RenewWindow) Exhausted
      else Observed
    all {
      s.phase == Observed, s.delivery == Waiting,
      s' = { ...s, delivery: Checked({ request: q, pause: pause, shift: shift, result: result }) },
    }
  }

  // The reference checks independent upper bounds at the instant of
  // delivery. Neither a clock rollback nor a new consumer restarts time.
  pure def fits(now: int, need: int, by: int): bool = by - now > need
  def deliveryOutcome(d: Delivery): Phase = {
    val age = d.pause + s.delay
    val now = s.facts.wall + age + s.facts.jump + d.shift
    val limit = s.facts.cost.margin
    if (d.request != issued) InvalidQuery
    else if (age > limit or now < s.facts.first.now - limit or now > s.facts.first.now + limit) Unavailable
    else if (fits(s.facts.first.now + age, demand, expected) and fits(s.facts.wall + age, demand, expected)
             and fits(now, demand, expected)) Observed
    else Exhausted
  }
  val delivered = match s.delivery {
    | Waiting => true
    | Checked(d) => s.phase == Observed and d.result == deliveryOutcome(d)
  }
  action checkDelivery = any {
    inspect(issued, 0, 0, CheckAll),
    inspect(issued, 1, 0, CheckAll),
    inspect(issued, 3, -3, CheckAll),
    inspect(issued, 0, 3, CheckAll),
    inspect(issued, 4, 0, CheckAll),
    inspect(issued, 5, 0, CheckAll),
    inspect(issued, 5, -5, CheckAll),
    inspect(issued, 0, 5, CheckAll),
    inspect(issued, 0, -5, CheckAll),
    inspect(foreign, 0, 0, CheckAll),
    inspect(otherQuery, 0, 0, CheckAll),
    inspect(otherBlock, 0, 0, CheckAll),
    inspect(otherBudget, 0, 0, CheckAll),
    inspect(otherCutoff, 0, 0, CheckAll),
    inspect(otherBudget, 5, 0, CheckAll),
  }
  action consume = any { step, checkDelivery }
  temporal checked = (s.phase == Observed) leadsTo (s.phase != Observed or s.delivery != Waiting)
  temporal consumerProgress = weakFair(checkDelivery, s) implies checked

  val reason = finished implies s.phase == outcome
  val safe = and { anchored, attentive, opened, sampled, confirmed, current, reason, delivered }

  action init = any {
    start(another),
    start(exact),
    start(creation),
    start(tight),
    start(behind),
    start(skewed),
    start(offline),
    start(moving),
    start(staleAtEnd),
    start(slow),
    start(forward),
    start(backward),
    start(badParams),
    start(badSource),
    start(badHeader),
    start({ ...exact, jump: -5 }),
    start({ ...offline, cutoff: 0 }),
    start({ ...exact, first: { ...tip, chain: 2 } }),
    start({ ...exact, first: { ...tip, height: 4 } }),
    start({ ...exact, first: { ...tip, block: 0 } }),
    start({ ...exact, first: { ...tip, block: birth.block } }),
    start({ ...exact, first: { ...tip, now: 0 }, wall: 1 }),
    start({ ...exact, wall: 46 }),
    start({ ...exact, wall: 56 }),
    start({ ...exact, first: { ...tip, now: 1 }, wall: 2 }),
    start({ ...exact, first: { ...birth, block: 9 }, wall: 2 }),
    start({ ...exact, first: { ...birth, now: 3 }, wall: 2 }),
    start({ ...exact, cost: { ...work, activate: 0 } }),
    start({ ...exact, cost: { ...work, ready: 0 } }),
    start({ ...exact, cost: { ...work, callback: 0 } }),
    start({ ...exact, cost: { ...work, ack: 0 } }),
    start({ ...exact, cost: { ...work, margin: 0 } }),
    start({ ...exact, cutoff: 0 }),
    start({ ...exact, cost: { ...work, activate: 86393 } }),
    start({ ...exact, client: 0 }),
    start({ ...exact, outage: Parameters }),
    start({ ...exact, outage: OldLease }),
    start({ ...exact, outage: NewLease }),
    start({ ...exact, paramsAt: 5 }),
    start({ ...exact, timeout: 59 }),
    start({ ...exact, timeout: 86401 }),
    start({ ...exact, source: { ...original, at: 5 } }),
    start({ ...exact, source: { ...original, id: 3 } }),
    start({ ...exact, source: { ...original, tenant: 2 } }),
    start({ ...exact, source: { ...original, provider: 2 } }),
    start({ ...exact, source: { ...original, stopped: false } }),
    start({ ...exact, target: { ...candidate, at: 7 } }),
    start({ ...exact, target: { ...candidate, id: 3 } }),
    start({ ...exact, target: { ...candidate, tenant: 2 } }),
    start({ ...exact, target: { ...candidate, provider: 2 } }),
    start({ ...exact, target: { ...candidate, pending: false } }),
    start({ ...exact, target: { ...candidate, clean: false } }),
    start({ ...exact, target: { ...candidate, manifest: 0 } }),
    start({ ...exact, target: { ...candidate, manifest: 2 } }),
    start({ ...exact, target: { ...candidate, count: 1 } }),
    start({ ...exact, target: { ...candidate, created: 1 } }),
    start({ ...exact, outage: FinalTip }),
    start({ ...exact, last: { ...tip, height: 7 } }),
    start({ ...exact, last: { ...tip, block: 9 } }),
    start({ ...exact, last: { ...tip, now: 52 } }),
    start({ ...exact, last: { ...tip, chain: 2 } }),
  }

  // Inject each regression separately alongside the ordinary actions.
  action wrongChain = any { step, beginRead(WrongChain) }
  action reuseBirthBlock = any { step, beginRead(ReusedID) }
  action oldBlock = any { step, beginRead(OldHeight) }
  action noIdentity = any { step, beginRead(NoBlock) }
  action noTime = any { step, beginRead(UnknownTime) }
  action future = any { step, beginRead(TrustFuture) }
  action stale = any { step, beginRead(TrustStale) }
  action beforeBirth = any { step, beginRead(EarlierTip) }
  action wrongBirthBlock = any { step, beginRead(BirthID) }
  action wrongBirthTime = any { step, beginRead(BirthTime) }
  action emptyDemand = any { step, beginRead(EmptyBudget) }
  action noReady = any { step, beginRead(NoReady) }
  action noCallback = any { step, beginRead(NoCallback) }
  action noAck = any { step, beginRead(NoAck) }
  action noMarginBudget = any { step, beginRead(NoMargin) }
  action badCutoff = any { step, beginRead(NoCutoff) }
  action hugeDemand = any { step, beginRead(LargeBudget) }
  action oldClient = any { step, beginRead(ForeignClient) }
  action noParams = any { step, readPair(IgnoreParamsOutage) }
  action noSource = any { step, readPair(IgnoreSourceOutage) }
  action noTarget = any { step, readPair(IgnoreTargetOutage) }
  action staleParameters = any { step, readPair(StaleParams) }
  action shortTimeout = any { step, readPair(ShortTimeout) }
  action overflow = any { step, readPair(LongTimeout) }
  action oldSource = any { step, readPair(StaleSource) }
  action otherSource = any { step, readPair(OtherSource) }
  action sourceTenant = any { step, readPair(SourceTenant) }
  action sourceProvider = any { step, readPair(SourceProvider) }
  action liveSource = any { step, readPair(LiveSource) }
  action oldTarget = any { step, readPair(StaleTarget) }
  action otherTarget = any { step, readPair(OtherTarget) }
  action targetTenant = any { step, readPair(TargetTenant) }
  action targetProvider = any { step, readPair(TargetProvider) }
  action targetActive = any { step, readPair(NotPending) }
  action acknowledged = any { step, readPair(PriorEffect) }
  action emptyHash = any { step, readPair(TrustMissing) }
  action wrongHash = any { step, readPair(TrustWrong) }
  action wrongCount = any { step, readPair(TrustCount) }
  action changedBirth = any { step, readPair(TrustCreated) }
  action noConfirmation = any { step, recheck(IgnoreTipOutage) }
  action advanced = any { step, recheck(ChangedHeight) }
  action replaced = any { step, recheck(ChangedBlock) }
  action changedClock = any { step, recheck(ChangedTime) }
  action switchedChain = any { step, recheck(ChangedNetwork) }
  action skipChain = any { step, supply(IgnoreChain) }
  action skipFinalSkew = any { step, supply(TrustFinalAge) }
  action skipFinalFuture = any { step, supply(TrustFinalFuture) }
  action skipMargin = any { step, supply(TrustElapsed) }
  action skipJump = any { step, supply(IgnoreJump) }
  action conflateSkew = any { step, beginRead(RejectSkew) }
  action conflateHeight = any { step, readPair(RejectHeight) }
  action conflateOutage = any { step, recheck(RejectOutage) }
  action conflateInvalid = any { step, beginRead(RetryInvalid) }
  action conflateMismatch = any { step, readPair(RetryMismatch) }
  action conflateExpired = any { step, supply(RetryExpired) }
  action conflateCancel = any { step, recheck(ConflateCancel) }
  action conflateStale = any { step, supply(SpendStale) }
  action lateOpening = any { step, beginRead(SkipCaller) }
  action latePair = any { step, readPair(SkipCaller) }
  action lateConfirmation = any { step, recheck(SkipCaller) }
  action staleOrigin = any { step, restart(StaleOrigin) }
  action reuseTip = any { step, all { s.phase == Read, restart(ReuseRead) } }
  action reuseConfirmed = any { step, all { s.phase == Reply, restart(ReuseRead) } }
  action reuseObserved = any { step, all { s.phase == Observed, restart(ReuseRead) } }
  action outage = any { step, beginRead(InventReply) }
  action early = any { step, supply(BypassConfirm) }
  action late = any { step, supply(SkipCaller) }
  action skipElapsed = any { step, supply(SkipDelay) }
  action skipLocal = any { step, supply(IgnoreWall) }
  action noCeiling = any { step, supply(IgnoreCutoff) }
  action restartClock = any { step, supply(ResetTimeout) }
  action noMargin = any { step, supply(EqualBudget) }
  action reusePair = any { step, all { s.phase == Confirm, restart(ReuseRead) } }
  action extend = any { step, restart(ExtendRetry) }

  action preferOutage = any { step, readPair(PreferOutage) }
  action preferMismatch = any { step, readPair(PreferMismatch) }
  action rejectMovedTip = any { step, recheck(RejectMoved) }
  action useForeign = any { step, inspect(foreign, 0, 0, SkipClient) }
  action useDifferentQuery = any { step, inspect(otherQuery, 0, 0, SkipQuery) }
  action useOtherOrigin = any { step, inspect(otherBlock, 0, 0, SkipOrigin) }
  action useEquivalentTotal = any { step, inspect(otherBudget, 0, 0, TotalOnly) }
  action useLaterCutoff = any { step, inspect(otherCutoff, 0, 0, SkipCutoff) }
  action useInitialReply = any { step, inspect(issued, 5, -5, TrustReply) }
  action forgetReadAge = any { step, inspect(issued, 3, -3, SkipReadAge) }
  action useOverAge = any { step, inspect(issued, 5, -5, SkipAge) }
  action useOldBlock = any { step, inspect(issued, 0, 5, SkipPast) }
  action useFutureBlock = any { step, inspect(issued, 0, -5, SkipFuture) }
  action refundElapsed = any { step, inspect(issued, 3, -3, RefundTime) }
  action missForward = any { step, inspect(issued, 0, 3, SkipForward) }
  action renewDeadline = any { step, inspect(issued, 1, 0, RenewWindow) }

  // Reachable histories of the unmodified reader.
  val noTimeoutFirst = not(s.phase == Refused and s.facts == badParams)
  val noSourceFirst = not(s.phase == Refused and s.facts == badSource)
  val noHeaderFirst = not(s.phase == Unavailable and s.facts == badHeader)
  val noRefund = not(s.phase == Exhausted and s.facts == backward and s.delay == 2)
  val noFarFuture = not(s.phase == Unavailable and s.confirmed == s.boot and s.facts.jump == -5)
  val noFreshCopy = not(s.delay == 0 and s.facts == exact and
    s.delivery == Checked({ request: issued, pause: 1, shift: 0, result: Observed }))
  val noAgedCopy = not(s.delay == 2 and s.facts == exact and
    s.delivery == Checked({ request: issued, pause: 1, shift: 0, result: Exhausted }))
  val noStaleCopy = not(s.facts == creation and
    s.delivery == Checked({ request: issued, pause: 5, shift: -5, result: Unavailable }))
  val noWrongBudget = not(s.facts == exact and
    s.delivery == Checked({ request: otherBudget, pause: 5, shift: 0, result: InvalidQuery }))
  val noCopyAfterRestart = not(s.boot == 2 and s.retried and
    s.delivery == Checked({ request: issued, pause: 0, shift: 0, result: Observed }))
  val noRefusedRestart = not(s.boot == 2 and s.retried and
    s.delivery == Checked({ request: foreign, pause: 0, shift: 0, result: InvalidQuery }))
  val noMovedRetry = not(s.phase == Observed and s.boot == 2 and s.retried and s.facts.first == nextTip and s.deadline == 66)
  val noCreationTip = not(s.phase == Observed and s.facts.first == birth)
  val noLateSkew = not(s.phase == Unavailable and s.confirmed == s.boot and enough and s.facts == staleAtEnd)
  val noLongRead = not(s.phase == Unavailable and s.confirmed == s.boot and enough and s.facts == slow)
  val noLaggingClock = not(s.phase == Exhausted and s.facts == behind and s.delay == 1)
  val noForwardJump = not(s.phase == Exhausted and s.facts == forward and s.delay == 0)
  val noInvalid = not(s.phase == InvalidQuery and s.facts.outage == Opening)
  val noMidReadOutage = not(s.phase == Unavailable and s.facts.outage == NewLease and s.opened == s.boot)
  val noConfirmOutage = not(s.phase == Unavailable and s.facts.outage == FinalTip and s.sampled == s.boot)
  val noNewTip = not(s.phase == Observed and s.deadline == 67 and s.facts == another)
  val noSuccess = not(s.phase == Observed and s.deadline == 62 and s.boot == 1)
  val noTighterLimit = not(s.phase == Observed and s.deadline == 60)
  val noTightRefusal = not(s.phase == Exhausted and s.facts.cutoff == 60 and s.delay == 1)
  val noElapsedRefusal = not(s.phase == Exhausted and s.facts.wall == 51 and s.delay == 3)
  val noSkewRefusal = not(s.phase == Exhausted and s.facts.wall == 52 and s.delay == 2)
  val noLateCancel = not(s.phase == Interrupted and s.confirmed == s.boot)
  val noMixedHeight = not(s.phase == Unavailable and s.facts.first == tip and s.facts.source.at == 5)
  val noTipChange = not(s.phase == Unavailable and s.sampled == s.boot and s.facts.last != s.facts.first)
  val noRetry = not(s.phase == Observed and s.boot == 2 and s.retried)
  val noExpiredRetry = not(s.phase == Exhausted and s.boot == 2 and s.delay == 0)

  // A bounded RPC can deny the observation or time out. A successful
  // retry needs a matching pair, a live caller and sufficient time.
  action recover = any {
    all { s.boot == 1, step },
    all { s.boot == 2, any { openTip, sample, confirmTip, reply, s' = s } },
  }
  temporal completes = not(finished) leadsTo finished
  temporal resumes = (s.boot == 2 and coherent and fresh and enough and s.phase == Open) leadsTo (s.phase == Observed)
  temporal progress = (weakFair(openTip, s) and weakFair(sample, s) and weakFair(confirmTip, s) and weakFair(reply, s)) implies completes
  temporal progressWithoutOpenTip = (weakFair(sample, s) and weakFair(confirmTip, s) and weakFair(reply, s)) implies completes
  temporal progressWithoutSample = (weakFair(openTip, s) and weakFair(confirmTip, s) and weakFair(reply, s)) implies completes
  temporal progressWithoutConfirmTip = (weakFair(openTip, s) and weakFair(sample, s) and weakFair(reply, s)) implies completes
  temporal progressWithoutReply = (weakFair(openTip, s) and weakFair(sample, s) and weakFair(confirmTip, s)) implies completes
  temporal recovery = (weakFair(openTip, s) and weakFair(sample, s) and weakFair(confirmTip, s) and weakFair(reply, s)) implies resumes
  temporal recoveryWithoutOpenTip = (weakFair(sample, s) and weakFair(confirmTip, s) and weakFair(reply, s)) implies resumes
  temporal recoveryWithoutSample = (weakFair(openTip, s) and weakFair(confirmTip, s) and weakFair(reply, s)) implies resumes
  temporal recoveryWithoutConfirmTip = (weakFair(openTip, s) and weakFair(sample, s) and weakFair(reply, s)) implies resumes
  temporal recoveryWithoutReply = (weakFair(openTip, s) and weakFair(sample, s) and weakFair(confirmTip, s)) implies resumes
}
