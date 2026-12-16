// ENG-2310. One source inspection borrows an empty worker. Once its
// command has spent creation the unused check can never succeed again.
// Model the separate return path before leaving this exact opening.
module migrationExportReturn {
  type Phase = Open | Created | Submitted | Joined | Reported | Vacant
             | Returned | Inspecting | Complete | Refused
  type Drift = Live | SessionEnded | Canceled | Journal | Domain
             | NonLeaf | Occupied | Storage
  // All alternative proofs can carry the same peer, scope and stamp.
  type Proof = Mine | OtherLease | PreviousBorrow | OtherCommand | OtherLink
  type State = {
    phase: Phase, drift: Drift, expired: bool, spent: bool, startedLate: bool,
    joined: bool, notice: bool, empty: bool, returned: bool,
    failed: bool, result: Proof, charged: bool, retry: bool,
  }
  var s: State
  action init = s' = {
    phase: Open, drift: Live, expired: false, spent: false, startedLate: false,
    joined: false, notice: false, empty: false, returned: false,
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
      // A second occupant can invalidate an earlier observation of drain.
      loss != Occupied or s.empty,
      s' = { ...s, drift: loss },
    }
  }
  action start(fault: str): bool = all {
    s.phase == Open or (s.phase == Returned and fault == "reuse"),
    s.drift == Live, not(s.expired) or fault == "create",
    s' = { ...s, phase: Created, retry: s.spent, spent: true, startedLate: s.expired },
  }
  action submit(fault: str): bool = all {
    s.phase == Created, s.drift == Live, not(s.expired) or fault == "lend",
    s' = { ...s, phase: Submitted, startedLate: s.startedLate or s.expired },
  }
  // Successful waits and both pumps are one fact. A valid inspection
  // report and successful authenticated terminal write are another.
  action join = all {
    s.phase == Submitted, s' = { ...s, phase: Joined, joined: true },
  }
  action publish = all {
    s.phase == Joined, s.drift == Live,
    s' = { ...s, phase: Reported, notice: true },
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
    start("ok"), submit("ok"), join, publish, observeEmpty, finish,
    inspect(Returned), accept(Mine, Live),
  }
  action step = any { progress, expire, lose, refuse, s' = s }

  val admission = not(s.startedLate)
  val single = not(s.retry)
  val completed = s.phase == Complete
  val original = completed implies s.result == Mine
  val liveReturn = completed implies s.drift == Live
  val successful = completed implies (not(s.failed) and s.joined and s.notice and s.empty and s.returned)
  val charged = s.charged
  val safe = and { admission, single, original, liveReturn, successful, charged }

  action expiredStart = any { step, start("create") }
  action expiredLoan = any { step, submit("lend") }
  action retry = any { step, start("reuse") }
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
  action refund = any { step, all { completed, s' = { ...s, charged: false } } }

  // A successful check after grant expiry must remain reachable. A
  // returned slot alone can also describe a failed command.
  val noLongSuccess = not(completed and s.expired)
  val noFailedEmpty = not(s.phase == Refused and s.empty and not(s.joined))
  val noStaleInspection = not(s.phase == Inspecting and s.drift == Journal)
}
