// ENG-2304. Read a lease pair and the pending window for an already
// identified target. This observation cannot bind it or switch owners.
// A caller must still compare the ordered items with the sealed plan
// and obtain new evidence under the placement claims.
module migrationPendingRead {
  type Phase = Open | Read | Confirm | Reply | Observed | Interrupted | Refused | Unavailable | Exhausted
  type Tip = { chain: int, height: int, block: int, now: int }
  type Source = { at: int, id: int, tenant: int, provider: int, stopped: bool }
  type Target = { at: int, id: int, tenant: int, provider: int, pending: bool, clean: bool,
                  manifest: int, count: int, created: int }
  type Evidence = {
    first: Tip, last: Tip, paramsAt: int, timeout: int, source: Source, target: Target,
    client: int, available: bool, cutoff: int, demand: int, wall: int,
  }
  type Fault = Sound | WrongChain | OldHeight | NoBlock | UnknownTime | TrustFuture | TrustStale
    | StaleParams | ShortTimeout | LongTimeout | StaleSource | OtherSource | SourceTenant | SourceProvider | LiveSource
    | StaleTarget | OtherTarget | TargetTenant | TargetProvider | NotPending | PriorEffect
    | TrustMissing | TrustWrong | TrustCount | TrustCreated | BypassConfirm
    | ChangedNetwork | ChangedHeight | ChangedBlock | ChangedTime
    | IgnoreCutoff | ResetTimeout | SkipDelay | IgnoreWall | EqualBudget | EmptyBudget
    | SkipCaller | ReuseRead | ExtendRetry | InventReply | ForeignClient | LargeBudget
  type State = {
    phase: Phase, facts: Evidence, live: bool, boot: int, delay: int, opened: int,
    sampled: int, confirmed: int, deadline: int, limit: int, retried: bool,
  }
  var s: State

  // Time in seconds. Block 5 at time 1 created the known lease.
  // Source and target are distinct UUIDs at the same provider.
  pure val tip = { chain: 1, height: 6, block: 8, now: 50 }
  pure val original = { at: 6, id: 1, tenant: 1, provider: 1, stopped: true }
  pure val candidate = { at: 6, id: 2, tenant: 1, provider: 1, pending: true, clean: true,
                         manifest: 1, count: 2, created: 1 }
  pure val exact = {
    first: tip, last: tip, paramsAt: 6, timeout: 60, source: original, target: candidate,
    client: 1, available: true, cutoff: 65, demand: 8, wall: 50,
  }
  // The trusted chain can advance between separate observations. This
  // valid pair has a later height, a new block, and a different timeout.
  pure val nextTip = { chain: 1, height: 7, block: 9, now: 51 }
  pure val another = {
    ...exact, first: nextTip, last: nextTip, paramsAt: 7, timeout: 65,
    source: { ...original, at: 7 }, target: { ...candidate, at: 7 },
    cutoff: 80, demand: 9,
  }
  // The fixed ceiling already recorded by placement may be earlier than
  // the chain deadline. Local elapsed time consumes the budget as well.
  pure val tight = { ...exact, cutoff: 59 }
  pure val skewed = { ...exact, wall: 51 }
  pure val offline = { ...exact, available: false }
  pure def earliest(a: int, b: int): int = if (a < b) a else b
  action start(e: Evidence): bool = s' = {
    phase: Open, facts: e, live: true, boot: 1, delay: 0,
    opened: 0, sampled: 0, confirmed: 0, deadline: 0, limit: e.cutoff, retried: false,
  }
  val finished = Set(Observed, Interrupted, Refused, Unavailable, Exhausted).contains(s.phase)
  action cancel = all { not(finished), s.live, s' = { ...s, live: false } }
  // Vary the time of the delay, including after the final chain check.
  action waitSome = all {
    not(finished), s.delay < 3,
    s' = { ...s, delay: s.delay + 1 },
  }
  action beginRead(f: Fault): bool = {
    val e = s.facts
    val h = e.first
    val ok = and {
      h.chain == 1 or f == WrongChain, h.height >= 5 or f == OldHeight,
      h.block > 0 or f == NoBlock, h.now >= 1 or f == UnknownTime,
      h.now - e.wall <= 4 or f == TrustFuture, e.wall - h.now <= 4 or f == TrustStale,
      e.demand > 0 or f == EmptyBudget, e.demand < 86400 or f == LargeBudget,
      e.client == s.boot or f == ForeignClient,
    }
    all {
      s.phase == Open,
      s' = if (not(s.live)) { ...s, phase: Interrupted }
           else if (not(e.available) and f != InventReply) { ...s, phase: Unavailable }
           else if (not(ok)) { ...s, phase: Refused }
           else { ...s, phase: Read, opened: s.boot },
    }
  }
  action readPair(f: Fault): bool = {
    val e = s.facts
    val a = e.source
    val b = e.target
    val at = e.first.height
    val ok = and {
      e.paramsAt == at or f == StaleParams,
      e.timeout >= 60 or f == ShortTimeout, e.timeout <= 86400 or f == LongTimeout,
      a.at == at or f == StaleSource, a.id == 1 or f == OtherSource,
      a.provider == 1 or f == SourceProvider, a.tenant == 1 or f == SourceTenant,
      a.stopped or f == LiveSource,
      b.at == at or f == StaleTarget, b.id == 2 or f == OtherTarget,
      b.provider == 1 or f == TargetProvider, b.tenant == 1 or f == TargetTenant,
      b.pending or f == NotPending, b.clean or f == PriorEffect,
      b.manifest == 1 or (b.manifest == 0 and f == TrustMissing)
        or (b.manifest != 0 and f == TrustWrong),
      b.count == 2 or f == TrustCount,
      b.created == 1 or f == TrustCreated,
    }
    all {
      s.phase == Read,
      s' = if (not(s.live)) { ...s, phase: Interrupted }
           else if (not(ok)) { ...s, phase: Refused }
           else { ...s, phase: Confirm, sampled: s.boot },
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
      s' = if (not(s.live)) { ...s, phase: Interrupted }
           else if (not(stable)) { ...s, phase: Unavailable }
           else { ...s, phase: Reply, confirmed: s.boot },
    }
  }
  action supply(f: Fault): bool = {
    val e = s.facts
    val creation = if (f == ResetTimeout) e.first.now else e.target.created
    val by = if (f == IgnoreCutoff) creation + e.timeout else earliest(s.limit, creation + e.timeout)
    val later = if (e.wall > e.first.now and f != IgnoreWall) e.wall else e.first.now
    val need = later + e.demand + (if (f == SkipDelay) 0 else s.delay)
    all {
      s.phase == Reply or (s.phase == Confirm and f == BypassConfirm),
      s' = if (not(s.live) and f != SkipCaller) { ...s, phase: Interrupted }
           else if (need > by or (need == by and f != EqualBudget)) { ...s, phase: Exhausted }
           else { ...s, phase: Observed, deadline: by },
    }
  }

  // A retry uses a fresh observation. Time spent before restart is
  // reflected by the new local clock, never by moving the cutoff.
  action restart(f: Fault): bool = all {
    s.boot == 1, Set(exact, offline, tight, skewed).contains(s.facts),
    s' = if (f == ReuseRead) { ...s, boot: 2, live: true }
         else { ...s, phase: Open, boot: 2, live: true, delay: 0,
                facts: { ...s.facts, client: 2, available: true, wall: s.facts.wall + s.delay },
                opened: 0, sampled: 0, confirmed: 0, deadline: 0,
                retried: s.phase == Unavailable, limit: if (f == ExtendRetry) 100 else s.limit },
  }
  action openTip = beginRead(Sound)
  action sample = readPair(Sound)
  action confirmTip = recheck(Sound)
  action reply = supply(Sound)
  action reboot = restart(Sound)
  action step = any { openTip, sample, confirmTip, reply, waitSome, cancel, reboot, s' = s }

  // The expected evidence comes from two complete reference snapshots.
  // Restart reacquires historical inclusion on the new client.
  val anchored = s.limit == s.facts.cutoff
  val usable = s.facts == another or and {
    s.facts.available, s.facts.client == s.boot, s.facts.first == tip,
    s.facts.wall >= 46, s.facts.wall <= 54, s.facts.demand == 8,
  }
  val matching = s.facts == another or and {
    usable, s.facts.source == original, s.facts.target == candidate,
    s.facts.paramsAt == 6, s.facts.timeout == 60,
  }
  val coherent = s.facts == another or (matching and s.facts.last == tip)
  val opened = s.opened != 0 implies (s.opened == s.boot and usable)
  val sampled = s.sampled != 0 implies and {
    s.sampled == s.boot, s.opened == s.boot, matching,
  }
  val confirmed = s.confirmed != 0 implies and {
    s.confirmed == s.boot, s.sampled == s.boot, coherent,
  }
  val expected = if (s.facts == another) 66 else if (s.facts.cutoff == 59) 59 else 61
  val enough = if (s.facts == another) 60 + s.delay < 66 else and {
    58 + s.delay < expected, s.facts.wall + 8 + s.delay < expected,
  }
  val current = if (s.phase == Observed)
    and { s.live, coherent, enough, s.confirmed == s.boot, s.deadline == expected }
    else s.deadline == 0
  val reason = and {
    (s.phase == Exhausted) implies (s.live and coherent and not(enough)),
    (s.phase == Unavailable) implies and {
      s.live, not(s.facts.available) or (matching and not(coherent)),
    },
    (s.phase == Interrupted) implies not(s.live),
    (s.phase == Refused) implies (s.live and s.facts.available and not(matching)),
  }
  val safe = and { anchored, opened, sampled, confirmed, current, reason }

  action init = any {
    start(another),
    start(exact),
    start(tight),
    start(skewed),
    start(offline),
    start({ ...exact, first: { ...tip, chain: 2 } }),
    start({ ...exact, first: { ...tip, height: 4 } }),
    start({ ...exact, first: { ...tip, block: 0 } }),
    start({ ...exact, first: { ...tip, now: 0 }, wall: 1 }),
    start({ ...exact, wall: 45 }),
    start({ ...exact, wall: 55 }),
    start({ ...exact, demand: 0 }),
    start({ ...exact, demand: 86400 }),
    start({ ...exact, client: 0 }),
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
    start({ ...exact, target: { ...candidate, created: 2 } }),
    start({ ...exact, last: { ...tip, height: 7 } }),
    start({ ...exact, last: { ...tip, block: 9 } }),
    start({ ...exact, last: { ...tip, now: 51 } }),
    start({ ...exact, last: { ...tip, chain: 2 } }),
  }

  // Inject each regression separately alongside the ordinary actions.
  action wrongChain = any { step, beginRead(WrongChain) }
  action oldBlock = any { step, beginRead(OldHeight) }
  action noIdentity = any { step, beginRead(NoBlock) }
  action noTime = any { step, beginRead(UnknownTime) }
  action future = any { step, beginRead(TrustFuture) }
  action stale = any { step, beginRead(TrustStale) }
  action emptyDemand = any { step, beginRead(EmptyBudget) }
  action hugeDemand = any { step, beginRead(LargeBudget) }
  action oldClient = any { step, beginRead(ForeignClient) }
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
  action advanced = any { step, recheck(ChangedHeight) }
  action replaced = any { step, recheck(ChangedBlock) }
  action changedClock = any { step, recheck(ChangedTime) }
  action switchedChain = any { step, recheck(ChangedNetwork) }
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

  // Reachable histories of the unmodified reader.
  val noNewTip = not(s.phase == Observed and s.deadline == 66 and s.facts == another)
  val noSuccess = not(s.phase == Observed and s.deadline == 61 and s.boot == 1)
  val noTighterLimit = not(s.phase == Observed and s.deadline == 59)
  val noTightRefusal = not(s.phase == Exhausted and s.facts.cutoff == 59 and s.delay == 1)
  val noElapsedRefusal = not(s.phase == Exhausted and s.facts.wall == 50 and s.delay == 3)
  val noSkewRefusal = not(s.phase == Exhausted and s.facts.wall == 51 and s.delay == 2)
  val noLateCancel = not(s.phase == Interrupted and s.confirmed == s.boot)
  val noMixedHeight = not(s.phase == Refused and s.facts.source.at == 5)
  val noTipChange = not(s.phase == Unavailable and s.sampled == s.boot)
  val noRetry = not(s.phase == Observed and s.boot == 2 and s.retried)
  val noExpiredRetry = not(s.phase == Exhausted and s.boot == 2 and s.delay == 0)

  // A bounded RPC can deny the observation or time out. A successful
  // retry needs a matching pair, a live caller and sufficient time.
  action recover = any {
    all { s.boot == 1, step },
    all { s.boot == 2, any { openTip, sample, confirmTip, reply, s' = s } },
  }
  temporal completes = not(finished) leadsTo finished
  temporal resumes = (s.boot == 2 and coherent and enough and s.phase == Open) leadsTo (s.phase == Observed)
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
