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
  type Fault = Enforce | LateStart | LateLoan | Reuse | NoValidation | NoNotice | SkipInspection
             | Trust(Proof) | Ignore(Drift) | IgnoreOccupants | RestoreAfterDrain
  type State = {
    phase: Phase, drift: Drift, expired: bool, spent: bool, startedLate: bool,
    pending: Set[Part], validated: bool, notice: bool, empty: bool, returned: bool, inspected: bool,
    occupied: bool, publishedOccupied: bool, drainedLoss: Drift,
    lost: Drift, staleEffect: bool, occupiedCheck: bool,
    failed: bool, result: Proof, charged: bool, retry: bool,
  }
  var s: State
  action init = s' = {
    phase: Open, drift: Live, expired: false, spent: false, startedLate: false,
    pending: Set(Child, Outbound, Inbound), validated: false, notice: false, empty: false, returned: false, inspected: false,
    occupied: false, publishedOccupied: false, drainedLoss: Live,
    lost: Live, staleEffect: false, occupiedCheck: false,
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
      s' = { ...s, drift: loss, lost: loss },
    }
  }
  // Occupancy can change independently of session, storage and journal
  // validity. Observing an empty leaf does not prevent repopulation.
  action populate = all {
    not(s.occupied), s.phase != Complete,
    s.empty or Set(Joined, Validated, Reported).contains(s.phase),
    s' = { ...s, occupied: true },
  }
  // Remember the facts at the point of use. A loss or a new occupant
  // after a successful check otherwise leads to the same visible state
  // as a check which incorrectly admitted a stale or occupied worker.
  val effect = { ...s, staleEffect: s.staleEffect or s.drift != Live }
  val emptyCheck = { ...effect, occupiedCheck: s.occupiedCheck or s.occupied }
  def live(fault: Fault): bool = s.drift == Live or fault == Ignore(s.drift)
  def emptyLeaf(fault: Fault): bool = not(s.occupied) or fault == IgnoreOccupants

  action start(fault: Fault): bool = all {
    s.phase == Open or (Set(Refused, Returned, Complete).contains(s.phase) and fault == Reuse),
    live(fault), not(s.expired) or fault == LateStart,
    s' = { ...effect, phase: Created, retry: s.spent, spent: true, startedLate: s.expired },
  }
  action submit(fault: Fault): bool = all {
    s.phase == Created, live(fault), not(s.expired) or fault == LateLoan,
    s' = { ...effect, phase: Submitted, startedLate: s.startedLate or s.expired },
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
  action validateReport(fault: Fault): bool = all {
    s.phase == Joined, live(fault), s' = { ...effect, phase: Validated, validated: true },
  }
  // A successful terminal write precedes the separate empty-leaf check.
  // It says nothing about lingering descendants or remote acceptance.
  action publish(fault: Fault): bool = all {
    s.phase == Validated or (s.phase == Joined and fault == NoValidation), live(fault),
    s' = { ...effect, phase: Reported, notice: fault != NoNotice,
           publishedOccupied: s.occupied and fault != NoNotice },
  }
  action lingerEnds(fault: Fault): bool = all {
    s.phase == Reported, s.occupied,
    s' = { ...s, occupied: false, drainedLoss: s.drift,
           drift: if (fault == RestoreAfterDrain) Live else s.drift },
  }
  action observeEmpty(fault: Fault): bool = all {
    s.phase == Reported, live(fault), emptyLeaf(fault),
    s' = { ...emptyCheck, phase: Vacant, empty: true },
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
  action inspect(from: Phase, fault: Fault): bool = all {
    s.phase == from, live(fault), emptyLeaf(fault),
    s' = { ...emptyCheck, phase: Inspecting, inspected: true },
  }
  // The final XFS check may block. Check again after it with the same
  // proof and the original session. There is no new admission here.
  action accept(fault: Fault): bool = {
    nondet candidate = Set(Mine, OtherLease, PreviousBorrow, OtherCommand, OtherLink).oneOf()
    all {
      s.phase == Inspecting or (s.phase == Returned and fault == SkipInspection),
      candidate == Mine or fault == Trust(candidate),
      live(fault), emptyLeaf(fault),
      s' = { ...emptyCheck, phase: Complete, result: candidate },
    }
  }
  action progress = any {
    start(Enforce), submit(Enforce), join, validateReport(Enforce), publish(Enforce),
    lingerEnds(Enforce), observeEmpty(Enforce), finish,
    inspect(Returned, Enforce), accept(Enforce),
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
    and s.notice and s.empty and s.returned and s.inspected)
  val charged = s.charged
  val authority = not(s.staleEffect)
  val vacant = not(s.occupiedCheck)
  val sticky = s.lost == s.drift
  val safe = and {
    admission, single, original, liveReturn, published, sent, successful, charged,
    authority, vacant, sticky,
  }

  action lostStart = any { step, start(Ignore(Journal)) }
  action lostSubmit = any { step, submit(Ignore(Canceled)) }
  action lostValidation = any { step, validateReport(Ignore(SessionEnded)) }
  action lostPublication = any { step, publish(Ignore(SessionEnded)) }
  action lostEmpty = any { step, observeEmpty(Ignore(Domain)) }
  action lostInspection = any { step, inspect(Returned, Ignore(Storage)) }
  action busyEmpty = any { step, observeEmpty(IgnoreOccupants) }
  action busyInspection = any { step, inspect(Returned, IgnoreOccupants) }
  action forgetOnDrain = any { step, lingerEnds(RestoreAfterDrain) }

  action expiredStart = any { step, start(LateStart) }
  action expiredLoan = any { step, submit(LateLoan) }
  action retryRefused = any { step, all { s.phase == Refused, start(Reuse) } }
  action retryReturned = any { step, all { s.phase == Returned, start(Reuse) } }
  action retryCompleted = any { step, all { completed, start(Reuse) } }
  action noChild = any { step, skipPart(Child) }
  action noOutbound = any { step, skipPart(Outbound) }
  action noInbound = any { step, skipPart(Inbound) }
  action uncheckedReport = any { step, publish(NoValidation) }
  action noTerminal = any { step, publish(NoNotice) }
  action trustFailure = any { step, inspect(Refused, Enforce) }
  action onlyExit = any { step, inspect(Joined, Enforce) }
  action onlyValidated = any { step, inspect(Validated, Enforce) }
  action onlyReport = any { step, inspect(Reported, Enforce) }
  action stillInside = any { step, inspect(Vacant, Enforce) }
  action skipInspection = any { step, accept(SkipInspection) }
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
  action refundRefused = any { step, refundFrom(Refused) }
  action refundReturned = any { step, refundFrom(Returned) }
  action refundCompleted = any { step, refundFrom(Complete) }

  // A successful check after grant expiry must remain reachable. A
  // returned slot alone can also describe a failed command.
  val noLongSuccess = not(completed and s.expired)
  val noLingeringNotice = not(s.phase == Reported and s.notice and s.publishedOccupied)
  val noLingeringSuccess = not(completed and s.publishedOccupied)
  // A loss after a clean drain cannot satisfy these witnesses.
  def drainedDuring(loss: Drift): bool = and {
    s.phase == Reported, s.publishedOccupied, not(s.occupied),
    s.drift == loss, s.drainedLoss == loss,
  }
  val noJournalDrain = not(drainedDuring(Journal))
  val noSessionDrain = not(drainedDuring(SessionEnded))
  val noStorageDrain = not(drainedDuring(Storage))
  val noFailedEmpty = not(s.phase == Refused and s.empty and s.pending.size() > 0)
  val noStaleInspection = not(s.phase == Inspecting and s.drift == Journal)
}
