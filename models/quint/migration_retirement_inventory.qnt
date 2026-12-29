// ENG-2304. One confirmed owner, one callback generation, and one peer.
// The operation keeps its placement revision when its callback retires.
// Inventory separately sees the lifetime of the generation. No new
// operation, storage mutation or permission to run a workload is modeled.
module migrationRetirementInventory {
  type Generation = Live | Spent | Gone | Damaged
  type Owner = Confirmed | Disputed | NoPlacement
  type Phase = Ready | Collecting | Sealed | Projected
  type Row = Unread | Exact | Retention | UnknownID | PartialPeer | WrongID
           | WrongTenant | WrongProvider | PartialPrincipal | Legacy | Mixed
  type Outcome = NoneYet | Fenced | Preserved | Blocked | Reaffirmed
  type Claim = Free | Old | New
  type Fault = Correct | SkipAttached | SkipDetached | IgnoreCutoff | FenceAll
             | AdvanceOnFailure | BumpToken | DestroyHistory | TrustIdle | TrustRetention
             | TrustUnknown | TrustPartial | TrustTenant | TrustProvider | TrustID
             | TrustLegacy | TrustHalf | IgnoreMixed | RefuseExact | LoseHold
             | ReserveConflict | Revive | LeakClaim | ConfirmRevoked | ReleaseNew
  type State = {
    owner: Owner, generation: Generation, retired: bool, detached: bool,
    phase: Phase, report: Row, outcome: Outcome, revision: int, cutoff: int,
    beganLive: bool, busy: bool, rebooted: bool, token: int, ticket: Claim,
    returned: bool, unsafe: bool,
  }
  var s: State
  pure val start = {
    owner: Confirmed, generation: Live, retired: false, detached: false,
    phase: Ready, report: Unread, outcome: NoneYet, revision: 0, cutoff: 0,
    beganLive: false, busy: false, rebooted: false, token: 1, ticket: Free,
    returned: false, unsafe: false,
  }
  action init = s' = start
  val available = s.owner == Confirmed and s.ticket == Free
  val collecting = s.phase == Collecting or s.phase == Sealed
  // Detach leaves a teardown-only row. Only the final teardown can
  // remove it. We begin inventory after deletion in this branch.
  action detach = all {
    s == start,
    s' = { ...s, owner: NoPlacement, detached: true },
  }
  action consume(commits: bool, f: Fault): bool = {
    val advance = if (commits)
       (if (s.detached) f != SkipDetached else f != SkipAttached)
       else f == AdvanceOnFailure
    val result = if (s.detached) Gone else Spent
    all {
      not(s.retired),
      s' = { ...s, generation: if (commits) result else s.generation,
        retired: commits, revision: if (advance) 1 else s.revision,
        token: if (commits and f == BumpToken) 2 else s.token },
    }
  }
  action retire = consume(true, Correct)

  // A confirmed callback may still hold its ticket when retirement
  // commits. Compare nonce and generation separately at settlement.
  // The reservation models one released ticket and its successor.
  action reserve = all { s == start, s' = { ...s, ticket: Old } }
  action replace = all {
    s.ticket == Old, not(s.retired),
    s' = { ...s, ticket: New },
  }
  action finish(who: Claim, f: Fault): bool = {
    val own = who == s.ticket
    val release = (own and not(f == LeakClaim and s.retired)) or f == ReleaseNew
    val applied = own and (s.generation == Live or f == ConfirmRevoked)
    all {
      s.ticket != Free, who != Free,
      s' = { ...s, ticket: if (release) Free else s.ticket, returned: own,
        unsafe: s.unsafe or (applied != (own and not(s.retired))) or release != own },
    }
  }
  action settle = all { s.ticket != Free, finish(s.ticket, Correct) }

  // The durable conflict came from an earlier rejected endpoint. Both
  // an unfinished registry operation and an idle registry are possible.
  action quarantine(inFlight: bool): bool = all {
    s.retired, s.phase == Ready, available, not(s.rebooted),
    s' = { ...s, owner: Disputed, busy: inFlight },
  }
  action restart(f: Fault): bool = all {
    s.retired, s.ticket == Free, not(collecting), not(s.rebooted),
    s' = { ...s, busy: false, rebooted: true,
      owner: if (s.owner == Disputed and f == LoseHold) Confirmed else s.owner,
      unsafe: s.unsafe or (s.owner == Disputed and f == LoseHold) },
  }
  // Only a previously registered inventory can cross detached retirement.
  // A new generation reported after that deletion is outside this model.
  action begin = all {
    s.phase == Ready, s.ticket == Free, not(s.detached and s.retired),
    s' = { ...s, phase: Collecting, cutoff: s.revision, beganLive: not(s.retired) },
  }
  pure val reports = Set(Exact, Retention, UnknownID, PartialPeer, WrongID,
    WrongTenant, WrongProvider, PartialPrincipal, Legacy, Mixed)
  action seal(row: Row): bool = all {
    s.phase == Collecting, reports.contains(row),
    not(s.detached) or row == Exact,
    s' = { ...s, phase: Sealed, report: row },
  }
  action collect = {
    nondet row = reports.oneOf()
    seal(row)
  }
  // UnknownID models an older provision with no generation. Mixed is
  // retention plus a provision contradicting the saved principal.
  pure def compatible(row: Row, f: Fault): bool = match row {
    | WrongTenant => f == TrustTenant
    | WrongProvider => f == TrustProvider
    | PartialPrincipal => f == TrustHalf
    | WrongID => f == TrustID
    | Legacy => f == TrustLegacy
    | Mixed => f == IgnoreMixed
    | _ => true
  }
  pure def exact(row: Row, f: Fault): bool = and {
    compatible(row, f), row != Retention or f == TrustRetention,
    row != UnknownID or f == TrustUnknown, row != PartialPeer or f == TrustPartial,
    f != RefuseExact,
  }
  action project(f: Fault): bool = {
    val older = s.cutoff < s.revision
    val stop = older and f != IgnoreCutoff
    val otherAdvanced = not(stop and f == FenceAll)
    val held = s.owner == Disputed
    val clears = exact(s.report, f) or (not(s.busy) and f == TrustIdle)
    val choice = if (stop) Fenced
      else if (held and clears) Reaffirmed
      else if (held or not(compatible(s.report, f))) Blocked
      else Preserved
    val owner = if (stop) s.owner else if (choice == Blocked) Disputed else Confirmed
    val generation = if (stop) s.generation else if (s.detached) Live
      else if (s.report == Retention and not(held) and f == DestroyHistory) Damaged
      else s.generation
    // Independent oracle uses event order, not the inventory revision.
    // Missing information can preserve a healthy owner. It cannot prove
    // that a prior hold is safe to remove.
    val expected = if (s.beganLive) Fenced
      else if (held) (if (s.report == Exact) Reaffirmed else Blocked)
      else if (Set(Exact, Retention, UnknownID, PartialPeer).contains(s.report)) Preserved
      else Blocked
    all {
      s.phase == Sealed, s.retired,
      s' = { ...s, phase: Projected, owner: owner, generation: generation,
        outcome: choice, unsafe: s.unsafe or choice != expected or not(otherAdvanced) },
    }
  }
  action applyInventory = project(Correct)
  action use(f: Fault): bool = {
    val source = available or (s.owner == Disputed and f == ReserveConflict)
    val callback = s.generation == Live or (s.generation == Spent and f == Revive)
    all {
      s.retired,
      s' = { ...s, unsafe: s.unsafe or callback or
        (source != (not(s.detached) and s.owner != Disputed and s.ticket == Free)) },
    }
  }

  action step = any {
    detach, reserve, replace, settle, finish(Old, Correct), consume(false, Correct), retire,
    quarantine(true), quarantine(false), restart(Correct), begin, collect, applyInventory,
    use(Correct), s' = s,
  }
  val safe = and {
    not(s.unsafe), s.token == 1,
    not(s.retired) implies (s.generation == Live and s.revision == 0),
    s.retired implies s.generation == (if (s.detached) Gone else Spent),
    s.detached == (s.owner == NoPlacement),
    s.returned implies s.ticket == Free,
    (s.outcome == Blocked) implies s.owner == Disputed,
    (s.outcome == Reaffirmed or s.outcome == Preserved) implies available,
  }
  // Only progress of work already started is required. Failed writes,
  // refused ticket replays and reads are not successful returns.
  temporal drained = (collecting or s.ticket != Free) leadsTo
    (not(collecting) and s.ticket == Free)
  temporal progress = (weakFair(retire, s) and weakFair(collect, s) and
    weakFair(applyInventory, s) and weakFair(settle, s)) implies drained
  temporal noCommit = (weakFair(collect, s) and weakFair(applyInventory, s) and
    weakFair(settle, s)) implies drained
  temporal noSeal = (weakFair(retire, s) and weakFair(applyInventory, s) and
    weakFair(settle, s)) implies drained
  temporal noProject = (weakFair(retire, s) and weakFair(collect, s) and
    weakFair(settle, s)) implies drained
  temporal noReturn = (weakFair(retire, s) and weakFair(collect, s) and
    weakFair(applyInventory, s)) implies drained

  // Existential coverage. Negating a witness must produce a trace.
  val neverOldAttached = not(s.outcome == Fenced and not(s.detached) and s.report == WrongID)
  val neverOldDetached = not(s.outcome == Fenced and s.generation == Gone)
  val neverHeldLive = not(s.busy and s.outcome == Reaffirmed)
  val neverHeldReopened = not(s.rebooted and s.outcome == Reaffirmed)
  val neverIdleMismatch = not(s.rebooted and s.outcome == Blocked and s.report == WrongTenant)
  val neverIdleRetention = not(s.rebooted and s.outcome == Blocked and s.report == Retention)
  val neverRouted = not(available and s.outcome == Preserved and s.report == Retention)
  val neverMixedReport = not(s.outcome == Blocked and s.report == Mixed)
  val neverSpent = not(s.retired and s.ticket == New)
  val neverDrained = not(s.returned and s.retired and available)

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
}
