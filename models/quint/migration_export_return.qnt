// ENG-2310. One source inspection borrows an empty worker. Once its
// command has spent creation the unused check can never succeed again.
// Model the separate return path before leaving this exact opening.
module migrationExportReturn {
  type Phase = Open | Created | Submitted | Joined | Validated | Reported | Vacant
             | Returned | Inspecting | Complete | Refused
  type Part = Child | Outbound | Inbound
  type Drift = Live | SessionEnded | Canceled | Journal | Domain
             | NonLeaf | Storage
  // All alternative proofs can carry the same peer, scope and stamp.
  type Proof = Mine | OtherLease | PreviousBorrow | OtherCommand | OtherLink
  type Fault = Enforce | LateStart | LateLoan | Reuse | NoValidation | NoNotice
             | Trust(Proof) | Ignore(Drift) | IgnoreOccupants
  type State = {
    phase: Phase, drift: Drift, expired: bool, spent: bool, startedLate: bool,
    pending: Set[Part], validated: bool, notice: bool, empty: bool, returned: bool,
    occupied: bool, publishedOccupied: bool,
    failed: bool, result: Proof, charged: bool, retry: bool,
  }
  var s: State
  action init = s' = {
    phase: Open, drift: Live, expired: false, spent: false, startedLate: false,
    pending: Set(Child, Outbound, Inbound), validated: false, notice: false, empty: false, returned: false,
    occupied: false, publishedOccupied: false,
    failed: false, result: Mine, charged: true, retry: false,
  }

  // The grant and session are separate clocks. The only effect still
  // requiring the grant after creation is submission of the original loan.
  action expire = all {
    s.phase != Complete, s' = { ...s, expired: true },
  }
  action lose = {
    nondet loss = Set(SessionEnded, Canceled, Journal, Domain, NonLeaf, Storage).oneOf()
    all {
      s.phase != Complete, s.drift == Live,
      s' = { ...s, drift: loss },
    }
  }
  // Occupancy can change independently of session, storage and journal
  // validity. Observing an empty leaf does not prevent repopulation.
  action populate = all {
    not(s.occupied), s.phase != Complete,
    s.empty or Set(Joined, Validated, Reported).contains(s.phase),
    s' = { ...s, occupied: true },
  }
  action start(fault: Fault): bool = all {
    s.phase == Open or (Set(Refused, Returned, Complete).contains(s.phase) and fault == Reuse),
    s.drift == Live, not(s.expired) or fault == LateStart,
    s' = { ...s, phase: Created, retry: s.spent, spent: true, startedLate: s.expired },
  }
  action submit(fault: Fault): bool = all {
    s.phase == Created, s.drift == Live, not(s.expired) or fault == LateLoan,
    s' = { ...s, phase: Submitted, startedLate: s.startedLate or s.expired },
  }
  // Wait and the two pumps can finish in any order. Do not collect the
  // private report until all three successful results have been observed.
  action join = {
    nondet part = s.pending.oneOf()
    val rest = s.pending.exclude(Set(part))
    all {
      s.phase == Submitted,
      s' = { ...s, pending: rest, phase: if (rest.size() == 0) Joined else Submitted },
    }
  }
  action skipPart(part: Part): bool = all {
    s.phase == Submitted, s.pending == Set(part),
    s' = { ...s, phase: Joined },
  }
  val mayWrite = s.drift == Live
  action validateReport = all {
    s.phase == Joined, mayWrite, s' = { ...s, phase: Validated, validated: true },
  }
  // A successful terminal write precedes the separate empty-leaf check.
  // It says nothing about lingering descendants or remote acceptance.
  action publish(fault: Fault): bool = all {
    s.phase == Validated or (s.phase == Joined and fault == NoValidation), mayWrite,
    s' = { ...s, phase: Reported, notice: fault != NoNotice,
           publishedOccupied: s.occupied and fault != NoNotice },
  }
  action lingerEnds = all {
    s.phase == Reported, s.occupied, s' = { ...s, occupied: false },
  }
  action observeEmpty = all {
    s.phase == Reported, s.drift == Live, not(s.occupied),
    s' = { ...s, phase: Vacant, empty: true },
  }
  // Only after the synchronous birth callback and deferred cleanup
  // return can its owner use the completion. Neither fact clears debt.
  action finish = all {
    s.phase == Vacant, s' = { ...s, phase: Returned, returned: true },
  }
  // Includes a panic, launch refusal, failed wait, failed notice and
  // timeout. Cleanup can return to an empty group even in these cases.
  action refuse = all {
    not(Set(Open, Complete, Refused).contains(s.phase)),
    s' = { ...s, phase: Refused, failed: true, returned: true, empty: true, occupied: false },
  }
  action inspect(from: Phase): bool = all {
    s.phase == from, s.drift == Live, not(s.occupied),
    s' = { ...s, phase: Inspecting },
  }
  // The final XFS check may block. Check again after it with the same
  // proof and the original session. There is no new admission here.
  action accept(fault: Fault): bool = {
    nondet candidate = Set(Mine, OtherLease, PreviousBorrow, OtherCommand, OtherLink).oneOf()
    all {
      s.phase == Inspecting, candidate == Mine or fault == Trust(candidate),
      s.drift == Live or fault == Ignore(s.drift),
      not(s.occupied) or fault == IgnoreOccupants,
      s' = { ...s, phase: Complete, result: candidate },
    }
  }
  action progress = any {
    start(Enforce), submit(Enforce), join, validateReport, publish(Enforce), lingerEnds, observeEmpty, finish,
    inspect(Returned), accept(Enforce),
  }
  action step = any { progress, expire, lose, populate, refuse, s' = s }

  val admission = not(s.startedLate)
  val single = not(s.retry)
  val completed = s.phase == Complete
  val original = completed implies s.result == Mine
  val liveReturn = completed implies (s.drift == Live and not(s.occupied))
  val published = and {
    s.validated implies s.pending.size() == 0,
    s.notice implies s.validated,
  }
  val sent = s.phase == Reported implies s.notice
  val successful = completed implies (not(s.failed) and s.pending.size() == 0 and s.validated
    and s.notice and s.empty and s.returned)
  val charged = s.charged
  val safe = and { admission, single, original, liveReturn, published, sent, successful, charged }

  action expiredStart = any { step, start(LateStart) }
  action expiredLoan = any { step, submit(LateLoan) }
  action retry = any { step, start(Reuse) }
  action retryRefused = any { step, all { s.phase == Refused, start(Reuse) } }
  action retryReturned = any { step, all { s.phase == Returned, start(Reuse) } }
  action retryCompleted = any { step, all { completed, start(Reuse) } }
  action noChild = any { step, skipPart(Child) }
  action noOutbound = any { step, skipPart(Outbound) }
  action noInbound = any { step, skipPart(Inbound) }
  action uncheckedReport = any { step, publish(NoValidation) }
  action noTerminal = any { step, publish(NoNotice) }
  action trustFailure = any { step, inspect(Refused) }
  action onlyExit = any { step, inspect(Joined) }
  action onlyReport = any { step, inspect(Reported) }
  action stillInside = any { step, inspect(Vacant) }
  action sameStamp = any { step, accept(Trust(OtherLease)) }
  action sameLease = any { step, accept(Trust(PreviousBorrow)) }
  action copyCommand = any { step, accept(Trust(OtherCommand)) }
  action reconnect = any { step, accept(Trust(OtherLink)) }
  action late = any { step, accept(Ignore(SessionEnded)) }
  action ignoreCancel = any { step, accept(Ignore(Canceled)) }
  action staleOwner = any { step, accept(Ignore(Journal)) }
  action staleDomain = any { step, accept(Ignore(Domain)) }
  action nested = any { step, accept(Ignore(NonLeaf)) }
  action repopulate = any { step, accept(IgnoreOccupants) }
  action changedFiles = any { step, accept(Ignore(Storage)) }
  action refundFrom(p: Phase): bool = all {
    s.phase == p, s' = { ...s, charged: false },
  }
  action refund = any { step, refundFrom(Refused), refundFrom(Returned), refundFrom(Complete) }
  action refundRefused = any { step, refundFrom(Refused) }
  action refundReturned = any { step, refundFrom(Returned) }
  action refundCompleted = any { step, refundFrom(Complete) }

  // A successful check after grant expiry must remain reachable. A
  // returned slot alone can also describe a failed command.
  val noLongSuccess = not(completed and s.expired)
  val noLingeringNotice = not(s.phase == Reported and s.notice and s.publishedOccupied)
  val noLingeringSuccess = not(completed and s.publishedOccupied)
  val noMixedLoss = not(s.phase == Reported and s.publishedOccupied and s.occupied and s.drift == Journal)
  val noFailedEmpty = not(s.phase == Refused and s.empty and s.pending.size() > 0)
  val noStaleInspection = not(s.phase == Inspecting and s.drift == Journal)
}
