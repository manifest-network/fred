// ENG-2310. One local storage opening. The two worker return
// models cover the files up to the last check. Here the independent
// storage postcheck, cleanup and journal observation can still fail.
module migrationStorageReturn {
  type Role = Inspect | Prepare | Send | Receive
  type Phase = Open | Reserved | Running | Returning | Checked | Postcheck | Released | Confirmed | Accepted | Refused
  type Receipt = Missing | Same | Previous | IdleProof
  type Loss = Live | SessionEnded | CallerEnded | BorrowEnded | OwnerChanged | StepExpired
  type Fault = Normal | CopyAttempt | Inspector | Preparer | Stale | IgnoreStop | Early | FailedStorage | KeepHook
  type State = {
    role: Role, phase: Phase, proof: Receipt, loss: Loss,
    spent: bool, checked: bool, attached: bool, canceledAtSpend: bool, lostAt: Phase,
    retried: bool, stopped: bool, stepEnded: bool, attested: bool,
    stale: bool, touchedAfterClose: bool, charged: bool, peerAck: bool,
  }
  var s: State

  action opening(role: Role): bool = s' = {
    role: role, phase: Open, proof: Missing, loss: Live,
    spent: false, checked: false, attached: false, canceledAtSpend: false, lostAt: Open,
    retried: false, stopped: false, stepEnded: false, attested: false,
    stale: false, touchedAfterClose: false, charged: true, peerAck: false,
  }
  action init = {
    nondet role = Set(Inspect, Prepare, Send, Receive).oneOf()
    opening(role)
  }

  val transfer = s.role == Send or s.role == Receive
  val live = s.loss == Live
  val accepted = s.phase == Accepted
  val confirmed = s.phase == Confirmed or accepted
  val resolved = s.phase == Refused or accepted

  // Inspection and preparation finish with an unused command slot.
  // Abstract the successful precheck and storage callback. Neither can
  // issue a command receipt. Each can still lose its caller on return.
  action idleCheck = all {
    not(transfer), s.phase == Open, live,
    s' = { ...s, phase: Confirmed, proof: IdleProof, attested: true },
  }

  // Copies share the single attempt. Spending it is local, even
  // if the next check finds an expired context before starting.
  action reserve(fault: Fault): bool = all {
    s.phase == Open or fault == CopyAttempt,
    transfer or (fault == Inspector and s.role == Inspect)
      or (fault == Preparer and s.role == Prepare),
    s' = { ...s, phase: Reserved, spent: true, retried: s.spent or s.phase != Open,
           canceledAtSpend: s.stopped, attached: s.role == Receive },
  }
  action enter(fault: Fault): bool = all {
    s.phase == Reserved,
    live or fault == Stale, not(s.stopped) or fault == IgnoreStop,
    s' = { ...s, phase: Running, stale: s.stale or not(live) or s.stopped },
  }
  // Step cancellation propagates until the receiver has detached.
  // The outer caller and journal remain mandatory after detachment.
  action stop = all {
    s.role == Receive, s.phase.in(Set(Open, Reserved, Running, Returning)),
    s' = { ...s, stopped: true },
  }
  // The worker can finish just before the step expires. Detach only
  // after the final check and keep a record of completion even if the
  // storage owner discards the proof.
  action workerReturned = all {
    s.phase == Running, s' = { ...s, phase: Returning },
  }
  action finish(fault: Fault): bool = all {
    s.phase == Returning, live or fault == Stale, not(s.stopped) or fault == IgnoreStop,
    s' = { ...s, phase: Checked, proof: Same, checked: true,
           attached: s.attached and fault == KeepHook, stale: s.stale or not(live) or s.stopped },
  }
  action endStep = all {
    s.role == Receive, s.phase.in(Set(Checked, Postcheck, Released, Confirmed)), not(s.stepEnded),
    s' = { ...s, stepEnded: true, stopped: s.stopped or s.attached },
  }
  // The owner can skip the worker, lose its receipt, or present an
  // older receipt for an otherwise identical transfer.
  action returned(proof: Receipt): bool = all {
    transfer, s.phase.in(Set(Open, Reserved, Running, Returning, Checked)),
    proof != Same or s.phase == Checked,
    s' = { ...s, phase: Postcheck, proof: proof },
  }
  action release(ok: bool): bool = all {
    s.phase == Postcheck,
    s' = { ...s, phase: Released, attested: ok },
  }
  action lose(why: Loss): bool = all {
    not(resolved), live, why != Live,
    // Confirmation checked the borrow and journal. The caller, domain
    // and the receiver's earlier step deadline still bound retirement.
    why != StepExpired or (s.phase == Confirmed and s.role == Receive and s.stepEnded),
    s.phase != Confirmed or Set(CallerEnded, SessionEnded, StepExpired).contains(why),
    s' = { ...s, loss: why, lostAt: s.phase },
  }

  // Files may already be closed. Keep the original borrow, session
  // and caller, and recheck the domain under the same journal claim.
  action confirm(allowed: Receipt, ignored: Loss, fault: Fault): bool = all {
    (s.phase == Released and (s.attested or fault == FailedStorage))
      or (s.phase.in(Set(Checked, Postcheck)) and fault == Early),
    s.proof == Same or s.proof == allowed,
    live or s.loss == ignored,
    s' = { ...s, phase: Confirmed },
  }
  action attest = confirm(Same, Live, Normal)
  // Retiring the opening cancels its own work context. That cleanup
  // cannot cancel the storage owner or the original worker domain.
  // Recheck both independently after the exclusive borrow has joined.
  action afterBorrow(ignore: Loss): bool = all {
    s.phase == Confirmed,
    s' = { ...s, phase: if (live or s.loss == ignore) Accepted else Refused },
  }
  action answer = afterBorrow(Live)
  action step = any {
    idleCheck, reserve(Normal), enter(Normal), stop, workerReturned, finish(Normal), endStep,
    { nondet proof = Set(Missing, Same, Previous).oneOf()
      returned(proof) },
    { nondet ok = Set(true, false).oneOf()
      release(ok) },
    { nondet why = Set(SessionEnded, CallerEnded, BorrowEnded, OwnerChanged, StepExpired).oneOf()
      lose(why) },
    attest, answer, s' = s,
  }
  val roleBound = s.spent implies transfer
  val unique = not(s.retried)
  val stoppedInTime = not(s.stopped and s.checked)
  val detached = s.checked implies not(s.attached)
  val original = confirmed implies (
    if (transfer) s.spent and s.checked and s.proof == Same
    else not(s.spent) and s.proof == IdleProof
  )
  val storage = confirmed implies s.attested
  val current = (confirmed implies (live or s.lostAt == Confirmed)) and (accepted implies live)
  val freshEffects = not(s.stale)
  val closed = not(s.touchedAfterClose)
  val funded = s.charged
  val localOnly = not(s.peerAck)
  val safe = and {
    roleBound, unique, stoppedInTime, detached, original, storage, current,
    freshEffects, closed, funded, localOnly,
  }

  action launchInspector = any { step, reserve(Inspector) }
  action launchPreparer = any { step, reserve(Preparer) }
  action useCopy = any { step, reserve(CopyAttempt) }
  action startStopped = any { step, enter(IgnoreStop) }
  action staleStart = any { step, enter(Stale) }
  action staleFinish = any { step, finish(Stale) }
  action maskStop = any { step, finish(IgnoreStop) }
  action skipDetach = any { step, finish(KeepHook) }
  action trustNil = any { step, confirm(Missing, Live, Normal) }
  action staleReceipt = any { step, confirm(Previous, Live, Normal) }
  action unissued = any { step, all {
    s.phase == Postcheck, not(s.spent), s' = { ...s, proof: Same },
  } }
  // Relax just the completion guard. A reservation or a running
  // command must not suffice even if the current opening is named.
  action forge(phase: Phase): bool = all {
    s.phase == phase, s.spent, not(s.checked),
    s' = { ...s, phase: Postcheck, proof: Same },
  }
  action reservedProof = any { step, forge(Reserved) }
  action runningProof = any { step, forge(Running) }
  action returningProof = any { step, forge(Returning) }
  action beforeWait = any { step, confirm(Same, Live, Early) }
  action maskFailure = any { step, confirm(Same, Live, FailedStorage) }
  action expired = any { step, confirm(Same, SessionEnded, Normal) }
  action canceled = any { step, confirm(Same, CallerEnded, Normal) }
  action newBorrow = any { step, confirm(Same, BorrowEnded, Normal) }
  action newOwner = any { step, confirm(Same, OwnerChanged, Normal) }
  action lostSender = any { step, all { s.role == Send, afterBorrow(CallerEnded) } }
  action lostReceiver = any { step, all { s.role == Receive, afterBorrow(CallerEnded) } }
  action lostDomain = any { step, afterBorrow(SessionEnded) }
  action lostInspection = any { step, all { s.role == Inspect, afterBorrow(CallerEnded) } }
  action lostSetup = any { step, all { s.role == Prepare, afterBorrow(CallerEnded) } }
  action lateStep = any { step, afterBorrow(StepExpired) }
  val returnedToCaller = s.phase == Released or confirmed or resolved
  action useClosedFiles = any { step, all { returnedToCaller, s' = { ...s, touchedAfterClose: true } } }
  action refund = any { step, all { returnedToCaller, s' = { ...s, charged: false } } }
  action acknowledge = any { step, all { accepted, s' = { ...s, peerAck: true } } }

  val noSender = not(accepted and s.role == Send)
  val noReceiver = not(accepted and s.role == Receive)
  val noReleasedStep = not(accepted and s.role == Receive and s.stepEnded)
  val noSpentStop = not(s.phase == Reserved and s.canceledAtSpend)
  val noFailedPostcheck = not(s.phase == Released and not(s.attested) and s.proof == Same)
  def revokedAt(phase: Phase): bool = and {
    s.phase == Released, s.attested, s.proof == Same, not(live), s.lostAt == phase,
  }
  val noRevokedCheck = not(revokedAt(Checked))
  val noRevokedReturn = not(revokedAt(Postcheck))
  val noRevokedRelease = not(revokedAt(Released))
  val noSenderRefusal = not(s.role == Send and s.phase == Refused and s.loss == CallerEnded)
  val noReceiverRefusal = not(s.role == Receive and s.phase == Refused and s.loss == CallerEnded)
  val noDomainRefusal = not(s.phase == Refused and s.loss == SessionEnded)
  val noInspectionRefusal = not(s.role == Inspect and s.phase == Refused and s.loss == CallerEnded)
  val noSetupRefusal = not(s.role == Prepare and s.phase == Refused and s.loss == CallerEnded)
  val noLateStep = not(s.phase == Refused and s.loss == StepExpired and s.stepEnded)
  val noInspection = not(accepted and s.role == Inspect)
  val noPreparation = not(accepted and s.role == Prepare)
  temporal completion = (s.phase == Confirmed) leadsTo resolved
  temporal progress = weakFair(answer, s) implies completion
}
