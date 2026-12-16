// ENG-2310. One source inspection borrows an empty worker. Once its
// command has spent creation the unused check can never succeed again.
// Model the separate return path before leaving this exact opening.
module migrationExportReturn {
  type Phase = Open | Created | Submitted | Joined | Validated | Reported | Vacant
             | Returned | Inspecting | Complete | Refused
  type Part = Child | Outbound | Inbound
  type Drift = Live | SessionEnded | Canceled | Journal | Domain
             | NonLeaf | Occupied | Storage
  // All alternative proofs can carry the same peer, scope and stamp.
  type Proof = Mine | OtherLease | PreviousBorrow | OtherCommand | OtherLink
  type State = {
    phase: Phase, drift: Drift, expired: bool, spent: bool, startedLate: bool,
    pending: Set[Part], validated: bool, notice: bool, empty: bool, returned: bool,
    failed: bool, result: Proof, charged: bool, retry: bool,
  }
  var s: State
  action init = s' = {
    phase: Open, drift: Live, expired: false, spent: false, startedLate: false,
    pending: Set(Child, Outbound, Inbound), validated: false, notice: false, empty: false, returned: false,
    failed: false, result: Mine, charged: true, retry: false,
  }

  // The grant and session are separate clocks. The only effect still
  // requiring the grant after creation is submission of the original loan.
  action expire = all {
    s.phase != Complete, s' = { ...s, expired: true },
  }
  action lose = {
    nondet loss = Set(SessionEnded, Canceled, Journal, Domain, NonLeaf, Occupied, Storage).oneOf()
    all {
      s.phase != Complete, s.drift == Live,
      // A descendant can outlive Wait, or appear after an empty observation.
      loss != Occupied or s.empty or Set(Joined, Validated, Reported).contains(s.phase),
      s' = { ...s, drift: loss },
    }
  }
  action start(fault: str): bool = all {
    s.phase == Open or (Set(Refused, Returned, Complete).contains(s.phase) and fault == "reuse"),
    s.drift == Live, not(s.expired) or fault == "create",
    s' = { ...s, phase: Created, retry: s.spent, spent: true, startedLate: s.expired },
  }
  action submit(fault: str): bool = all {
    s.phase == Created, s.drift == Live, not(s.expired) or fault == "lend",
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
  val mayWrite = s.drift == Live or s.drift == Occupied
  action validateReport = all {
    s.phase == Joined, mayWrite, s' = { ...s, phase: Validated, validated: true },
  }
  // A successful terminal write precedes the separate empty-leaf check.
  // It says nothing about lingering descendants or remote acceptance.
  action publish(fault: str): bool = all {
    s.phase == Validated or (s.phase == Joined and fault == "unchecked"), mayWrite,
    s' = { ...s, phase: Reported, notice: fault != "omitted" },
  }
  action lingerEnds = all {
    s.phase == Reported, s.drift == Occupied, s' = { ...s, drift: Live },
  }
  action observeEmpty = all {
    s.phase == Reported, s.drift == Live,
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
    s' = { ...s, phase: Refused, failed: true, returned: true, empty: true },
  }
  action inspect(from: Phase): bool = all {
    s.phase == from, s.drift == Live,
    s' = { ...s, phase: Inspecting },
  }
  // The final XFS check may block. Check again after it with the same
  // proof and the original session. There is no new admission here.
  action accept(allow: Proof, ignore: Drift): bool = {
    nondet candidate = Set(Mine, OtherLease, PreviousBorrow, OtherCommand, OtherLink).oneOf()
    all {
      s.phase == Inspecting, candidate == Mine or candidate == allow,
      s.drift == Live or s.drift == ignore,
      s' = { ...s, phase: Complete, result: candidate },
    }
  }
  action progress = any {
    start("ok"), submit("ok"), join, validateReport, publish("ok"), lingerEnds, observeEmpty, finish,
    inspect(Returned), accept(Mine, Live),
  }
  action step = any { progress, expire, lose, refuse, s' = s }

  val admission = not(s.startedLate)
  val single = not(s.retry)
  val completed = s.phase == Complete
  val original = completed implies s.result == Mine
  val liveReturn = completed implies s.drift == Live
  val published = s.notice implies (s.pending.size() == 0 and s.validated)
  val sent = s.phase == Reported implies s.notice
  val successful = completed implies (not(s.failed) and s.pending.size() == 0 and s.validated
    and s.notice and s.empty and s.returned)
  val charged = s.charged
  val safe = and { admission, single, original, liveReturn, published, sent, successful, charged }

  action expiredStart = any { step, start("create") }
  action expiredLoan = any { step, submit("lend") }
  action retry = any { step, start("reuse") }
  action retryRefused = any { step, all { s.phase == Refused, start("reuse") } }
  action retryCompleted = any { step, all { completed, start("reuse") } }
  action noChild = any { step, skipPart(Child) }
  action noOutbound = any { step, skipPart(Outbound) }
  action noInbound = any { step, skipPart(Inbound) }
  action uncheckedReport = any { step, publish("unchecked") }
  action noTerminal = any { step, publish("omitted") }
  action trustFailure = any { step, inspect(Refused) }
  action onlyExit = any { step, inspect(Joined) }
  action onlyReport = any { step, inspect(Reported) }
  action stillInside = any { step, inspect(Vacant) }
  action sameStamp = any { step, accept(OtherLease, Live) }
  action sameLease = any { step, accept(PreviousBorrow, Live) }
  action copyCommand = any { step, accept(OtherCommand, Live) }
  action reconnect = any { step, accept(OtherLink, Live) }
  action late = any { step, accept(Mine, SessionEnded) }
  action ignoreCancel = any { step, accept(Mine, Canceled) }
  action staleOwner = any { step, accept(Mine, Journal) }
  action staleDomain = any { step, accept(Mine, Domain) }
  action nested = any { step, accept(Mine, NonLeaf) }
  action repopulate = any { step, accept(Mine, Occupied) }
  action changedFiles = any { step, accept(Mine, Storage) }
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
  val noLingeringNotice = not(s.notice and s.phase == Reported and s.drift == Occupied)
  val noFailedEmpty = not(s.phase == Refused and s.empty and s.pending.size() > 0)
  val noStaleInspection = not(s.phase == Inspecting and s.drift == Journal)
}
