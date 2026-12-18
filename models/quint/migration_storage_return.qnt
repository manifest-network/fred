// ENG-2310. One local storage opening. The two worker return
// models cover the files up to the last check. Here the independent
// storage postcheck, cleanup and journal observation can still fail.
module migrationStorageReturn {
  type Role = Inspect | Prepare | Send | Receive
  type Phase = Open | Reserved | Running | Checked | Postcheck | Released | Accepted
  type Receipt = Missing | Same | Previous
  type Loss = Live | SessionEnded | CallerEnded | BorrowEnded | OwnerChanged
  type State = {
    role: Role, phase: Phase, proof: Receipt, loss: Loss,
    issued: bool, retried: bool, stopped: bool, stepEnded: bool, attested: bool,
    stale: bool, touchedAfterClose: bool, charged: bool, peerAck: bool,
  }
  var s: State

  action opening(role: Role): bool = s' = {
    role: role, phase: Open, proof: Missing, loss: Live,
    issued: false, retried: false, stopped: false, stepEnded: false, attested: false,
    stale: false, touchedAfterClose: false, charged: true, peerAck: false,
  }
  action init = {
    nondet role = Set(Inspect, Prepare, Send, Receive).oneOf()
    opening(role)
  }

  val transfer = s.role == Send or s.role == Receive
  val live = s.loss == Live
  val accepted = s.phase == Accepted

  // Copies share the single attempt. Spending it is local, even
  // if the next check finds an expired context before starting.
  action reserve(fault: str): bool = all {
    s.phase == Open or fault == "copy",
    transfer or (fault == "inspect" and s.role == Inspect)
      or (fault == "prepare" and s.role == Prepare),
    s' = { ...s, phase: Reserved, issued: true, retried: s.issued or s.phase != Open },
  }
  action enter(fault: str): bool = all {
    s.phase == Reserved,
    live or fault == "stale", not(s.stopped) or fault == "stop",
    s' = { ...s, phase: Running, stale: s.stale or not(live) or s.stopped },
  }
  // Step cancellation propagates until the receiver has detached.
  // The outer caller and journal remain mandatory after detachment.
  action stop = all {
    s.role == Receive, s.phase.in(Set(Open, Reserved, Running)),
    s' = { ...s, stopped: true },
  }
  action finish(fault: str): bool = all {
    s.phase == Running, live or fault == "stale", not(s.stopped) or fault == "stop",
    s' = { ...s, phase: Checked, proof: Same, stale: s.stale or not(live) },
  }
  action endStep(attached: bool): bool = all {
    s.role == Receive, s.phase.in(Set(Checked, Postcheck, Released)), not(s.stepEnded),
    s' = { ...s, stepEnded: true, stopped: s.stopped or attached },
  }
  // The owner can skip the worker, lose its receipt, or present an
  // older receipt for an otherwise identical transfer.
  action returned(proof: Receipt): bool = all {
    transfer, s.phase.in(Set(Open, Reserved, Running, Checked)),
    proof != Same or s.phase == Checked,
    s' = { ...s, phase: Postcheck, proof: proof },
  }
  action release(ok: bool): bool = all {
    s.phase == Postcheck,
    s' = { ...s, phase: Released, attested: ok },
  }
  action lose(why: Loss): bool = all {
    not(accepted), live, why != Live, s' = { ...s, loss: why },
  }

  // Files may already be closed. Keep the original borrow, session
  // and caller, and recheck the domain under the same journal claim.
  action confirm(allowed: Receipt, ignored: Loss, fault: str): bool = all {
    (s.phase == Released and (s.attested or fault == "storage"))
      or (s.phase.in(Set(Checked, Postcheck)) and fault == "early"),
    s.proof == Same or s.proof == allowed,
    live or s.loss == ignored,
    s' = { ...s, phase: Accepted },
  }
  action accept = confirm(Same, Live, "normal")
  action step = any {
    reserve("normal"), enter("normal"), stop, finish("normal"), endStep(false),
    { nondet proof = Set(Missing, Same, Previous).oneOf()
      returned(proof) },
    { nondet ok = Set(true, false).oneOf()
      release(ok) },
    { nondet why = Set(SessionEnded, CallerEnded, BorrowEnded, OwnerChanged).oneOf()
      lose(why) },
    accept, s' = s,
  }
  val roleBound = s.issued implies transfer
  val unique = not(s.retried)
  val stoppedInTime = not(s.stopped and s.proof == Same)
  val original = accepted implies (s.issued and s.proof == Same)
  val storage = accepted implies s.attested
  val current = accepted implies live
  val freshEffects = not(s.stale)
  val closed = not(s.touchedAfterClose)
  val funded = s.charged
  val localOnly = not(s.peerAck)
  val safe = and {
    roleBound, unique, stoppedInTime, original, storage, current,
    freshEffects, closed, funded, localOnly,
  }

  action launchInspector = any { step, reserve("inspect") }
  action launchPreparer = any { step, reserve("prepare") }
  action useCopy = any { step, reserve("copy") }
  action startStopped = any { step, enter("stop") }
  action staleStart = any { step, enter("stale") }
  action staleFinish = any { step, finish("stale") }
  action maskStop = any { step, finish("stop") }
  action skipDetach = any { step, endStep(true) }
  action trustNil = any { step, confirm(Missing, Live, "normal") }
  action staleReceipt = any { step, confirm(Previous, Live, "normal") }
  action unissued = any { step, all {
    s.phase == Postcheck, not(s.issued), s' = { ...s, proof: Same },
  } }
  action beforeWait = any { step, confirm(Same, Live, "early") }
  action maskFailure = any { step, confirm(Same, Live, "storage") }
  action expired = any { step, confirm(Same, SessionEnded, "normal") }
  action canceled = any { step, confirm(Same, CallerEnded, "normal") }
  action newBorrow = any { step, confirm(Same, BorrowEnded, "normal") }
  action newOwner = any { step, confirm(Same, OwnerChanged, "normal") }
  val returnedToCaller = s.phase == Released or accepted
  action useClosedFiles = any { step, all { returnedToCaller, s' = { ...s, touchedAfterClose: true } } }
  action refund = any { step, all { returnedToCaller, s' = { ...s, charged: false } } }
  action acknowledge = any { step, all { accepted, s' = { ...s, peerAck: true } } }

  val noSender = not(accepted and s.role == Send)
  val noReceiver = not(accepted and s.role == Receive)
  val noReleasedStep = not(accepted and s.role == Receive and s.stepEnded)
  val noSpentStop = not(s.phase == Reserved and s.stopped)
  val noFailedPostcheck = not(s.phase == Released and not(s.attested) and s.proof == Same)
  val noRevokedReturn = not(s.phase == Released and s.attested and s.proof == Same and not(live))
}
