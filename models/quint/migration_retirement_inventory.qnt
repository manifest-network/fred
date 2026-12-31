// ENG-2304. One confirmed placement, its callback generation and a
// second lease in the same inventory. No backend writes or new workloads.
module migrationRetirementInventory {
  type Generation = Live | Spent | Gone | Damaged
  type Owner = Confirmed | Held | Disputed | NoPlacement
  type Phase = Ready | Collecting | Sealed | Projected
  type Row = Unread | Exact | Retention | UnknownID | PartialPeer | WrongID
           | WrongTenant | WrongProvider | PartialPrincipal | Legacy | Mixed
           | MatchingOverlap | OtherOwner
  type Outcome = NoneYet | Fenced | Excluded | Preserved | Blocked | Reaffirmed | Rediscovered
  type Claim = Free | Old | New
  type Decision = Unchecked | Granted | Refused
  type Return = Pending | BeforeRetire | AfterRetire
  type Fault = Correct | SkipAttached | SkipDetached | IgnoreCutoff | FenceAll
             | AdvanceOnFailure | BumpToken | DestroyHistory | TrustIdle | TrustRetention
             | TrustUnknown | TrustPartial | TrustTenant | TrustProvider | TrustID
             | TrustLegacy | TrustHalf | IgnoreMixed | RefuseExact | LoseHold
             | ReserveConflict | Revive | LeakClaim | ConfirmRevoked | ReleaseNew
             | ForgetDispute | IgnoreClaim | AcceptPeer | AdvanceTwice | PromoteOverlap
             | LosePending | GrantPending | RoutePending | OmitPending
             | LoseRecovery | KeepRecovery | WaitForRegistry | TrustDetached
             | StallBusyHold | KeepHoldToken | AcceptStalePlan

  // These are input facts at projection. Later restart and ticket
  // release cannot change the history against which we check the result.
  type Input = {
    owner: Owner, generation: Generation, issued: Claim, busy: bool, reopened: bool,
    crossed: bool, failed: bool, repeated: bool,
  }
  pure val initialInput = {
    owner: Confirmed, generation: Live, issued: Free, busy: false, reopened: false,
    crossed: false, failed: false, repeated: false,
  }
  type State = {
    owner: Owner, durable: Owner, generation: Generation, retired: bool,
    phase: Phase, report: Row, outcome: Outcome, at: Input,
    revision: int, cutoff: int, beganLive: bool, failed: bool, repeated: bool,
    round: int, sibling: int, previous: Outcome, busy: bool, rebooted: bool,
    pendingDenial: bool, priorReport: Row, priorCrossed: bool, restartRound: int,
    recoveryRequired: bool, siblingAdmission: Decision, priorRefusal: bool,
    token: int, planToken: int, placementChanged: bool, ticket: Claim, holder: Claim, claimToken: int,
    dropped: bool, returned: Return, settlement: Decision, staleSpent: bool,
    reservation: Decision, plan: Decision, callback: Decision, observedTicket: Claim,
  }
  var s: State
  pure val start = {
    owner: Confirmed, durable: Confirmed, generation: Live, retired: false,
    phase: Ready, report: Unread, outcome: NoneYet, at: initialInput,
    revision: 0, cutoff: 0, beganLive: false, failed: false, repeated: false,
    round: 0, sibling: 0, previous: NoneYet, busy: false, rebooted: false,
    pendingDenial: false, priorReport: Unread, priorCrossed: false, restartRound: -1,
    recoveryRequired: false, siblingAdmission: Unchecked, priorRefusal: false,
    token: 1, planToken: 1, placementChanged: false, ticket: Free, holder: Free, claimToken: 0,
    dropped: false, returned: Pending, settlement: Unchecked, staleSpent: false,
    reservation: Unchecked, plan: Unchecked, callback: Unchecked, observedTicket: Free,
  }
  action init = s' = start
  val available = s.owner == Confirmed and s.ticket == Free
  val collecting = s.phase == Collecting or s.phase == Sealed
  val detached = s.owner == NoPlacement

  // Deletion before teardown retains the exact generation. Its later
  // removal advances a per-lease inventory fence even without a placement.
  action detach = all {
    s == start,
    s' = { ...s, owner: NoPlacement, durable: NoPlacement },
  }
  action consume(commits: bool, f: Fault): bool = {
    val advance = if (commits)
      (if (detached) f != SkipDetached else f != SkipAttached)
      else f == AdvanceOnFailure
    val result = if (detached) Gone else Spent
    all {
      not(s.retired), s.phase != Projected, s.round <= 1, commits or not(s.failed),
      s' = { ...s, generation: if (commits) result else s.generation,
        retired: commits, failed: not(commits), revision: if (advance) s.revision + 1 else s.revision,
        token: if (commits and f == BumpToken) s.token + 1 else s.token },
    }
  }
  action retire = consume(true, Correct)
  action duplicate(f: Fault): bool = all {
    s.retired, s.phase == Sealed, not(s.beganLive), not(s.repeated),
    s.report == Exact, s.owner == Confirmed,
    s' = { ...s, repeated: true, revision: if (f == AdvanceTwice) s.revision + 1 else s.revision },
  }

  // An issued ticket is held outside the store. The store slot may be
  // released only by that ticket. A replacement follows an actual release.
  action reserve = all {
    s == start,
    s' = { ...s, ticket: Old, holder: Old, claimToken: s.token },
  }
  action drop = all {
    s.ticket == Old, s.phase == Ready, not(s.retired),
    s' = { ...s, dropped: true, ticket: Free, holder: Free },
  }
  action replace = all {
    s.dropped, s.ticket == Free, s.returned == Pending, not(s.retired), s.phase == Ready,
    s' = { ...s, ticket: New, holder: New, claimToken: s.token },
  }
  action finish(who: Claim, f: Fault): bool = {
    val own = who == s.ticket
    val release = (own and not(f == LeakClaim and s.retired)) or (f == ReleaseNew and s.ticket == New)
    val applied = own and s.claimToken == s.token and s.owner == Confirmed
      and (not(s.pendingDenial) or f == GrantPending)
      and (s.generation == Live or f == ConfirmRevoked)
    val current = who == s.holder
    all {
      s.ticket != Free, who != Free, who == Old or s.ticket == New,
      s' = { ...s, ticket: if (release) Free else s.ticket, holder: if (current) Free else s.holder,
        returned: if (current) (if (s.retired) AfterRetire else BeforeRetire) else s.returned,
        settlement: if (applied) Granted else Refused,
        staleSpent: s.staleSpent or (not(current) and s.retired) },
    }
  }
  action settle = all { s.holder != Free, finish(s.holder, Correct) }

  // The previous sweep rejected one endpoint. A transient hold keeps its
  // provenance on disk. A real ownership dispute is a different state.
  action quarantine(inFlight: bool): bool = all {
    s.retired, s.phase == Ready, available, not(s.rebooted),
    s.reservation == Unchecked, s.claimToken == 0,
    s' = { ...s, owner: Held, durable: Held, busy: inFlight,
      token: s.token + 1, placementChanged: true },
  }
  action restart(f: Fault): bool = all {
    s.ticket == Free, not(collecting), not(s.rebooted),
    s.owner == Held or s.owner == Disputed or (s.outcome == Fenced and s.claimToken != 0),
    s.reservation == Unchecked,
    s' = { ...s, busy: false, rebooted: true, restartRound: s.round,
      pendingDenial: s.pendingDenial and f != LosePending,
      recoveryRequired: s.recoveryRequired and f != LoseRecovery, siblingAdmission: Unchecked,
      owner: if (f == LoseHold) Confirmed else s.durable },
  }

  // The second sweep has complete coverage. A still-busy registry
  // may see another contradiction before the original callback returns.
  // No fresh sweep after removal of the last detached tombstone.
  val followUp = s.phase == Projected and s.round == 1 and not(detached)
    and s.ticket == Free and (s.outcome == Fenced or s.owner != Confirmed)
  action begin = all {
    s.phase == Ready or followUp, not(detached and s.retired),
    s.reservation == Unchecked, not(s.dropped), s.returned == Pending or followUp,
    s' = { ...s, phase: Collecting, cutoff: s.revision, beganLive: not(s.retired),
      priorReport: s.report, priorCrossed: s.at.crossed,
      priorRefusal: s.siblingAdmission == Refused, siblingAdmission: Unchecked,
      round: s.round + 1, previous: s.outcome, outcome: NoneYet, report: Unread,
      failed: false, repeated: false, at: initialInput },
  }
  pure val reports = Set(Exact, Retention, UnknownID, PartialPeer, WrongID,
    WrongTenant, WrongProvider, PartialPrincipal, Legacy, Mixed, MatchingOverlap, OtherOwner)
  action seal(row: Row): bool = all {
    s.phase == Collecting, reports.contains(row),
    s.round == 1 or row == Exact or
      (s.busy and s.owner == Held and (row == Retention or row == PartialPrincipal)) or
      (s.busy and s.priorReport == WrongTenant and (row == WrongTenant or row == WrongProvider)),
    not(s.beganLive) or Set(Exact, WrongID, Legacy).contains(row),
    s.claimToken == 0 or row == Exact or row == WrongID,
    s' = { ...s, phase: Sealed, report: row },
  }
  action collect = {
    nondet row = reports.oneOf()
    seal(row)
  }

  // One pinned local store. PartialPeer omits a different endpoint,
  // OtherOwner includes a competing reporter. Mixed has a provision
  // naming another tenant plus retention at this same endpoint.
  type Evidence = {
    provision: bool, complete: bool, sole: bool, overlap: bool, typed: bool,
    generation: bool, provider: bool, tenant: bool, principal: bool,
  }
  pure def evidence(row: Row): Evidence = {
    val overlap = row == Mixed or row == MatchingOverlap
    {
      provision: row != Retention, complete: row != PartialPeer,
      sole: row != OtherOwner, overlap: overlap, typed: row != Legacy and row != UnknownID,
      generation: row != WrongID, provider: row != WrongProvider,
      tenant: row != WrongTenant and row != Mixed, principal: row != PartialPrincipal,
    }
  }
  pure def classify(row: Row, prior: Owner, busy: bool, f: Fault): Owner = {
    val obs = evidence(row)
    val tenant = obs.tenant or (row == WrongTenant and f == TrustTenant) or (row == Mixed and f == IgnoreMixed)
    val known = obs.typed or (row == UnknownID and f == TrustUnknown) or (row == Legacy and f == TrustLegacy)
    val identity = and {
      obs.sole or f == AcceptPeer, obs.generation or f == TrustID, tenant,
      obs.provider or f == TrustProvider, row != Legacy or f == TrustLegacy,
    }
    val complete = obs.complete or f == TrustPartial
    val readable = obs.principal or f == TrustHalf
    val proves = identity and known and complete and readable and
      (obs.provision or not(busy) or f == TrustRetention) and (not(obs.overlap) or f == PromoteOverlap)
    if (prior == Disputed and f != ForgetDispute) Disputed
    else if (prior == Held and not(busy) and f == TrustIdle) Confirmed
    else if (not(identity)) Disputed
    else if (not(readable)) Held
    else if (prior == Held and (not(proves) or f == RefuseExact)) Held
    else Confirmed
  }

  action project(f: Fault): bool = {
    val older = s.cutoff < s.revision and f != IgnoreCutoff
    val stop = older or (s.ticket != Free and f != IgnoreClaim)
    val classified = classify(s.report, s.owner, s.busy, f)
    // The registry can delay a new observation. It cannot delay committing
    // an existing denial while waiting for a callback that denial forbids.
    // The store ticket and revision cutoff still take precedence.
    val excluded = s.busy and (not(s.pendingDenial) or f == WaitForRegistry) and classified != Confirmed and
      not(Set(OtherOwner, Mixed, MatchingOverlap).contains(s.report))
    val live = s.generation == Live
    // A contradictory report fenced by a claim takes effect immediately
    // as a durable denial. An older sweep cannot dispute a newer revision.
    val deferDenial = not(older) and (stop or excluded) and s.owner != Disputed
      and classified == Disputed and f != OmitPending
    // A live generation can outlast placement deletion. A contradiction
    // withdraws its authority in both cases, but only an attached placement
    // already names a teardown owner. A detached match can rediscover it.
    val keepOwner = live and (not(detached) or classified != Disputed or f == TrustDetached)
    val owner = if (stop or excluded) s.owner else if (keepOwner) Confirmed
      else if (s.pendingDenial) Disputed else classified
    val result = if (stop) Fenced else if (excluded) Excluded
      else if (owner != Confirmed) Blocked else if (detached) Rediscovered
      else if (s.owner == Held) Reaffirmed else Preserved
    val generation = if (stop or excluded) s.generation
      else if (live and (s.report != Exact or s.pendingDenial)) Damaged
      else if (s.report == Retention and f == DestroyHistory) Damaged
      else s.generation
    // The second lease has a new observation and no intervening local
    // writes. Its own last mutation precedes the sweep's cutoff.
    val siblingRevision = if (f == FenceAll) s.revision else 0
    // A skipped positive can hold up new work even if it is too old to
    // dispute this owner. A redundant observation or an existing hold on a
    // busy owner needs no recovery.
    val busyHold = s.busy and s.owner == Held and classified != Disputed and f != StallBusyHold
    val represented = s.owner == Disputed or busyHold or (not(detached) and classified != Disputed
      and s.report != PartialPrincipal and (s.report != Retention or s.owner == Confirmed))
    val recovery = ((stop or excluded) and not(represented)) or (f == KeepRecovery and s.recoveryRequired)
    val wrote = not(stop or excluded) and owner != s.owner
    val input = { owner: s.owner, generation: s.generation, issued: s.holder, busy: s.busy,
      reopened: s.rebooted, crossed: s.beganLive and s.retired, failed: s.failed, repeated: s.repeated }
    all {
      s.phase == Sealed,
      s' = { ...s, phase: Projected, owner: owner, durable: owner, generation: generation,
        outcome: result, at: input, pendingDenial: deferDenial, recoveryRequired: recovery,
        token: if (wrote and f != KeepHoldToken) s.token + 1 else s.token,
        placementChanged: s.placementChanged or wrote,
        sibling: if (siblingRevision <= s.cutoff) s.sibling + 1 else s.sibling },
    }
  }
  action applyInventory = project(Correct)

  // Observe the sibling's admission gate after commit or reopen. A
  // successful sibling projection alone does not imply this check passes.
  action probeSibling = all {
    s.phase == Projected, s.siblingAdmission == Unchecked,
    s' = { ...s, siblingAdmission: if (s.recoveryRequired or s.sibling != s.round) Refused else Granted },
  }

  // Try independent requests on the resulting state. A fresh local source
  // reservation uses the current revision, while the original source plan
  // pins planToken (invalidated by placing or clearing a hold, preserved by
  // retirement). A callback also requires the original live generation.
  action use(f: Fault): bool = {
    val route = s.owner == Confirmed or (f == ReserveConflict and not(detached))
    val source = route and s.generation == Spent and s.ticket == Free
      and (not(s.pendingDenial) or f == RoutePending)
    val plan = source and (s.token == s.planToken or f == AcceptStalePlan)
    val callback = available and (s.generation == Live or (s.generation == Spent and f == Revive))
    all {
      s.retired, not(collecting), s.reservation == Unchecked,
      s' = { ...s, observedTicket: s.holder,
        reservation: if (source) Granted else Refused,
        plan: if (plan) Granted else Refused,
        callback: if (callback) Granted else Refused },
    }
  }
  action step = any {
    detach, reserve, drop, replace, settle, finish(Old, Correct),
    consume(false, Correct), retire, duplicate(Correct),
    probeSibling,
    quarantine(true), quarantine(false), restart(Correct), begin, collect, applyInventory,
    use(Correct), s' = s,
  }

  // The oracle uses event order and durable effects, never mutation
  // selectors, implementation classifiers or the numerical sweep cutoff.
  pure def contradicts(row: Row): bool =
    Set(WrongID, WrongTenant, WrongProvider, Legacy, Mixed, OtherOwner).contains(row)
  val outstanding = s.phase == Projected and s.round == 1 and not(s.at.crossed)
    and (s.at.issued != Free or s.outcome == Excluded) and contradicts(s.report)
  val inherited = s.round == 2 and not(s.priorCrossed)
    and (s.previous == Fenced or s.previous == Excluded) and contradicts(s.priorReport)
  val deniedReturn = s.claimToken != 0 and (outstanding or inherited)
  // Derive the expected result from the observation and its timing.
  // Only the first sweep can leave a positive unaccounted for here.
  val mustWait = s.round == 1 and (
    ((s.at.crossed or s.at.issued != Free) and (s.at.owner == NoPlacement or contradicts(s.report))) or
    (s.at.busy and Set(WrongID, WrongTenant, WrongProvider, Legacy).contains(s.report))
  )
  val projectionSafe = {
    val before = s.at
    val held = before.owner == Held
    val exact = s.report == Exact
    val conflict = contradicts(s.report)
    val ordinary = not(Set(Mixed, MatchingOverlap, OtherOwner).contains(s.report))
    val mustFence = before.crossed or before.issued != Free
    if (s.phase != Projected) true
    else if (mustFence) and {
      s.outcome == Fenced, s.owner == before.owner, s.generation == before.generation,
    }
    else if (inherited and before.generation == Live) and {
      s.owner == Confirmed, s.outcome == Preserved, s.generation == Damaged,
    }
    else if (inherited) s.owner == Disputed and s.outcome == Blocked and s.generation == Spent
    else if (before.owner == Disputed) and {
      s.owner == Disputed, s.generation == before.generation, not(s.pendingDenial),
      s.outcome == (if (before.busy and ordinary) Excluded else Blocked),
    }
    else if (before.owner == NoPlacement and before.generation == Live and conflict) and {
      s.owner == Disputed, s.outcome == Blocked, s.generation == Damaged,
    }
    else if (before.generation == Live) and {
      s.owner == Confirmed, s.generation == (if (exact) Live else Damaged),
      s.outcome == (if (before.owner == NoPlacement) Rediscovered else Preserved),
    }
    else if (before.busy and ordinary and not(held and exact)) and {
      s.owner == before.owner, s.outcome == Excluded,
    }
    else if (conflict) s.owner == Disputed and s.outcome == Blocked
    else if (held and (exact or (not(before.busy) and s.report == Retention))) s.owner == Confirmed and s.outcome == Reaffirmed
    else if (held or s.report == PartialPrincipal) s.owner == Held and s.outcome == Blocked
    else s.owner == Confirmed and s.outcome == Preserved
  }
  val safe = and {
    projectionSafe, s.owner == s.durable,
    (s.phase == Projected) implies s.sibling == s.round,
    (s.siblingAdmission != Unchecked) implies (s.siblingAdmission == (if (mustWait) Refused else Granted)),
    s.retired implies s.generation == (if (detached) Gone else Spent),
    s.ticket == s.holder,
    (s.returned != Pending) implies s.ticket == Free,
    (s.settlement == Granted) == (s.returned == BeforeRetire and not(deniedReturn)),
    (s.returned == AfterRetire) implies s.settlement == Refused,
    s.callback != Granted,
    (s.reservation != Unchecked) implies and {
      (s.reservation == Granted) == (s.durable == Confirmed and s.observedTicket == Free and not(outstanding)),
      (s.plan == Granted) == (s.reservation == Granted and not(s.placementChanged)),
    },
  }
  // No fairness assumption on teardown, retries or successful writes.
  // Once a covered retry actually starts, the sibling must be admitted
  // even if the original lease remains disputed and the registry busy.
  temporal drained = (collecting or s.ticket != Free) leadsTo
    (not(collecting) and s.ticket == Free)
  temporal resumed = (s.round == 2 and s.priorRefusal and collecting) leadsTo
    (s.siblingAdmission == Granted)
  temporal progress = (weakFair(collect, s) and weakFair(applyInventory, s) and
    weakFair(settle, s)) implies drained
  temporal siblingProgress = (weakFair(collect, s) and weakFair(applyInventory, s) and
    weakFair(probeSibling, s)) implies resumed
  temporal noProbe = (weakFair(collect, s) and weakFair(applyInventory, s)) implies resumed
  temporal noSeal = (weakFair(applyInventory, s) and weakFair(settle, s)) implies drained
  temporal noProject = (weakFair(collect, s) and weakFair(settle, s)) implies drained
  temporal noReturn = (weakFair(collect, s) and weakFair(applyInventory, s)) implies drained

  // Negating each witness must produce the named causal sequence.
  val reopenedHold = s.at.reopened and not(s.at.busy) and s.at.owner == Held
  val neverOldAttached = not(s.at.crossed and s.at.issued == Free and s.outcome == Fenced
    and s.generation == Spent and s.report == WrongID)
  val neverOldDetached = not(s.at.crossed and s.outcome == Fenced and s.generation == Gone)
  val neverHeldLive = not(s.at.busy and s.at.owner == Held and s.outcome == Reaffirmed)
  val neverHeldReopened = not(reopenedHold and s.outcome == Reaffirmed)
  val neverIdleMismatch = not(reopenedHold and s.outcome == Blocked and s.report == WrongTenant)
  val neverIdleRetention = not(reopenedHold and s.outcome == Reaffirmed and s.report == Retention)
  val neverRouted = not(s.reservation == Granted and s.outcome == Preserved and s.report == Retention)
  val neverMixedReport = not(s.outcome == Blocked and s.report == Mixed and s.owner == Disputed)
  val neverSpent = not(s.staleSpent and s.ticket == New and s.settlement == Refused)
  val neverDrained = not(s.returned == AfterRetire and s.settlement == Refused and available)
  val neverFailedProjection = not(s.at.failed and s.at.owner == Confirmed and s.outcome == Preserved
    and s.generation == Live)
  val neverFailedDetached = not(s.at.failed and s.outcome == Rediscovered and s.generation == Live)
  val neverDetachedRefutation = not(s.at.owner == NoPlacement and s.at.generation == Live and not(s.retired)
    and s.report == WrongID and s.owner == Disputed and s.outcome == Blocked and s.generation == Damaged)
  val neverTicketFence = not(s.at.issued == Old and not(s.at.crossed) and s.outcome == Fenced)
  val neverDuplicate = not(s.at.repeated and s.outcome == Preserved)
  val neverFreshAfterFence = not(s.previous == Fenced and s.claimToken == 0 and s.priorCrossed and s.priorReport == WrongID
    and s.priorRefusal and s.report == Exact and s.outcome == Preserved and s.generation == Spent
    and s.sibling == 2 and s.siblingAdmission == Granted)
  val neverBusyRecovery = not(inherited and s.previous == Excluded and s.priorReport == WrongTenant
    and s.priorRefusal and s.report == WrongProvider and s.busy and not(s.rebooted)
    and s.owner == Disputed and s.reservation == Refused and s.siblingAdmission == Granted)
  val neverReopenedRecovery = not(inherited and s.previous == Fenced and s.priorRefusal
    and s.returned == AfterRetire and s.settlement == Refused and s.restartRound == 1
    and s.owner == Disputed and s.reservation == Refused and s.siblingAdmission == Granted)
  val neverPersistentDispute = not(s.previous == Blocked and s.restartRound == 1 and s.at.owner == Disputed and
    s.at.reopened and s.report == Exact and s.outcome == Blocked and s.reservation == Refused)
  val neverFreshAfterHold = not(s.previous == Blocked and s.at.owner == Held and s.outcome == Reaffirmed)
  val neverDeniedReturn = not(outstanding and s.at.issued == Old and s.returned == BeforeRetire
    and s.settlement == Refused and s.ticket == Free)
  val neverDeniedReservation = not(outstanding and s.at.issued == Old and s.returned == AfterRetire
    and s.reservation == Refused and s.observedTicket == Free and s.restartRound == 1)
  val neverExcludedDispute = not(inherited and s.previous == Excluded and s.at.reopened
    and s.restartRound == 1 and s.at.owner == Held and s.report == Exact
    and s.owner == Disputed and s.reservation == Refused)
  val neverRevokedLive = not(inherited and s.previous == Fenced and s.at.reopened
    and s.restartRound == 1 and s.returned == BeforeRetire and s.report == Exact
    and s.outcome == Preserved and s.generation == Damaged)
  val neverBusyHoldRepeat = not(s.round == 2 and s.previous == Excluded and s.at.busy
    and s.at.owner == Held and s.priorReport == Retention and s.report == Retention
    and s.outcome == Excluded and s.owner == Held and s.siblingAdmission == Granted)
  val neverHoldInvalidatesPlan = not(s.outcome == Reaffirmed and s.reservation == Granted and s.plan == Refused)


  // Each negative control adds one faulty action to the real relation.
  action missAttached = any { step, consume(true, SkipAttached) }
  action missDetached = any { step, consume(true, SkipDetached) }
  action staleProjection = any { step, project(IgnoreCutoff) }
  action globalCutoff = any { step, project(FenceAll) }
  action lostHistory = any { step, project(DestroyHistory) }
  action restartShortcut = any { step, project(TrustIdle) }
  action retentionProof = any { step, project(TrustRetention) }
  action unknownProof = any { step, project(TrustUnknown) }
  action partialProof = any { step, project(TrustPartial) }
  action foreignTenant = any { step, project(TrustTenant) }
  action foreignProvider = any { step, project(TrustProvider) }
  action otherGeneration = any { step, project(TrustID) }
  action allowLegacy = any { step, project(TrustLegacy) }
  action partialIdentity = any { step, project(TrustHalf) }
  action retentionWins = any { step, project(IgnoreMixed) }
  action stuckQuarantine = any { step, project(RefuseExact) }
  action failedRevision = any { step, consume(false, AdvanceOnFailure) }
  action invalidatedToken = any { step, consume(true, BumpToken) }
  action volatileHold = any { step, restart(LoseHold) }
  action unsafeReservation = any { step, use(ReserveConflict) }
  action newCallback = any { step, use(Revive) }
  action leakedClaim = any { step, finish(Old, LeakClaim) }
  action acceptRevoked = any { step, finish(New, ConfirmRevoked) }
  action stealNew = any { step, finish(Old, ReleaseNew) }
  action trustDetached = any { step, project(TrustDetached) }
  action trustLaterReport = any { step, project(ForgetDispute) }
  action ticketBypass = any { step, project(IgnoreClaim) }
  action trustSecondOwner = any { step, project(AcceptPeer) }
  action duplicateRevision = any { step, duplicate(AdvanceTwice) }
  action overlapProof = any { step, project(PromoteOverlap) }
  action volatileDenial = any { step, restart(LosePending) }
  action settleDispute = any { step, finish(Old, GrantPending) }
  action routeDispute = any { step, use(RoutePending) }
  action omitDenial = any { step, project(OmitPending) }
  action lostRecovery = any { step, restart(LoseRecovery) }
  action stuckRecovery = any { step, project(KeepRecovery) }
  action blockedByRegistry = any { step, project(WaitForRegistry) }
  action stallBusyHold = any { step, project(StallBusyHold) }
  action keepHoldToken = any { step, project(KeepHoldToken) }
  action stalePlan = any { step, use(AcceptStalePlan) }
}
