// ENG-2310. The local storage owner calls one synchronous transfer
// operation inside the claimed worker borrow. The two return models
// cover the worker up to its last file check. This model covers the
// later storage postcheck, cleanup and journal observation.
module migrationStorageReturn {
  type Role = Inspect | Prepare | Send | Receive
  type Phase = Open | Running | Checked | Postcheck | Released | Accepted
  type Receipt = Missing | Same | Previous
  type Loss = Live | SessionEnded | CallerEnded | BorrowEnded | OwnerChanged
  type State = {
    role: Role, phase: Phase, proof: Receipt, loss: Loss,
    issued: bool, retried: bool, stopped: bool, attested: bool,
    touchedAfterClose: bool, charged: bool,
  }
  var s: State

  action init = {
    nondet role = Set(Inspect, Prepare, Send, Receive).oneOf()
    s' = {
      role: role, phase: Open, proof: Missing, loss: Live,
      issued: false, retried: false, stopped: false, attested: false,
      touchedAfterClose: false, charged: true,
    }
  }

  val transfer = s.role == Send or s.role == Receive
  val live = s.loss == Live
  val accepted = s.phase == Accepted

  // The opening fixes its local role. A copy cannot borrow the
  // inspection or setup capability to launch a transfer.
  action enter(fault: str): bool = all {
    s.phase == Open or (fault == "copy" and s.phase == Checked),
    transfer or (fault == "inspect" and s.role == Inspect)
      or (fault == "prepare" and s.role == Prepare),
    live,
    s' = { ...s, phase: Running, issued: true, retried: s.issued },
  }
  // A destination storage step has its own shorter lifetime. Cancellation
  // before the worker finishes differs from cleanup after the step.
  action stop = all {
    s.role == Receive, s.phase == Running, s' = { ...s, stopped: true },
  }
  action finish(skipStop: bool): bool = all {
    s.phase == Running, live, not(s.stopped) or skipStop,
    s' = { ...s, phase: Checked, proof: Same },
  }
  // Storage may skip the worker, lose its return or supply an old
  // receipt for an otherwise identical transfer. Even an authentic
  // local result can be followed by a failing storage postcheck.
  action returnToStorage = {
    nondet proof = Set(Missing, Same, Previous).oneOf()
    all {
      transfer, s.phase == Open or s.phase == Running or s.phase == Checked,
      proof != Same or s.phase == Checked,
      s' = { ...s, phase: Postcheck, proof: proof },
    }
  }
  action release = {
    nondet ok = Set(true, false).oneOf()
    all {
      s.phase == Postcheck,
      s' = { ...s, phase: Released, attested: ok },
    }
  }
  action invalidate = {
    nondet why = Set(SessionEnded, CallerEnded, BorrowEnded, OwnerChanged).oneOf()
    all {
      not(accepted), live, s' = { ...s, loss: why },
    }
  }

  // Files may already be closed. Keep the original borrow, session
  // and caller, and recheck the domain under the same journal claim.
  action confirm(allowed: Receipt, ignored: Loss, fault: str): bool = all {
    s.phase == Released or (s.phase == Postcheck and fault == "early"),
    s.attested or fault == "early" or fault == "storage",
    s.proof == Same or s.proof == allowed,
    live or s.loss == ignored,
    s' = { ...s, phase: Accepted, touchedAfterClose: fault == "reopen" },
  }
  action step = any {
    enter("normal"), stop, finish(false), returnToStorage, release, invalidate,
    confirm(Same, Live, "normal"), s' = s,
  }
  val roleBound = s.issued implies transfer
  val unique = not(s.retried)
  val stoppedInTime = not(s.stopped and s.proof == Same)
  val original = accepted implies (s.issued and s.proof == Same)
  val storage = accepted implies s.attested
  val current = accepted implies live
  val closed = not(s.touchedAfterClose)
  val funded = s.charged
  val safe = and { roleBound, unique, stoppedInTime, original, storage, current, closed, funded }

  action launchInspector = any { step, enter("inspect") }
  action launchPreparer = any { step, enter("prepare") }
  action useCopy = any { step, enter("copy") }
  action maskStop = any { step, finish(true) }
  action trustNil = any { step, confirm(Missing, Live, "normal") }
  action staleReceipt = any { step, confirm(Previous, Live, "normal") }
  action beforeWait = any { step, confirm(Same, Live, "early") }
  action maskFailure = any { step, confirm(Same, Live, "storage") }
  action expired = any { step, confirm(Same, SessionEnded, "normal") }
  action canceled = any { step, confirm(Same, CallerEnded, "normal") }
  action newBorrow = any { step, confirm(Same, BorrowEnded, "normal") }
  action newOwner = any { step, confirm(Same, OwnerChanged, "normal") }
  action useClosedFiles = any { step, confirm(Same, Live, "reopen") }
  action refund = any { step, all { accepted, s' = { ...s, charged: false } } }

  val noSender = not(accepted and s.role == Send)
  val noReceiver = not(accepted and s.role == Receive)
  val noFailedPostcheck = not(s.phase == Released and not(s.attested) and s.proof == Same)
  val noRevokedReturn = not(s.phase == Released and s.attested and s.proof == Same and not(live))
}
