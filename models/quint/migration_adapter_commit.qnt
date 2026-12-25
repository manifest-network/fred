// ENG-2310 and ENG-2313. The storage inspection is returning with both
// files pinned. The writer can wait for the journal. The last context
// check in its transaction and the later durable effect are separate.
module migrationAdapterCommit {
  type Signal = Sleeping | Canceled | Timeout
  type Life = Open | Stopped | Expired
  type Phase = Waiting | Authorized | Written | Rejected | Detached | Reported | Refused
  type Fault = Sound | WakeOnly | IgnoreCaller | IgnoreBackend | IgnoreTimers
             | AsCancel | LeaveAsleep | SkipReturn | RollBack | DropCharge | LoseReply

  type State = {
    phase: Phase, caller: Life, backend: Life, store: bool,
    signal: Signal, observed: Signal,
    wrote: bool, stale: bool, pinned: bool, committed: bool, charged: bool,
  }
  var s: State

  action init = s' = {
    phase: Waiting, caller: Open, backend: Open, store: true, signal: Sleeping, observed: Sleeping,
    wrote: false, stale: false, pinned: true, committed: false, charged: true,
  }
  val done = s.phase == Reported or s.phase == Refused
  val awake = s.signal != Sleeping
  val callerReason = if (s.caller == Expired) Timeout else Canceled
  val alive = s.caller == Open and s.backend == Open
  val holding = not(done) and s.phase != Detached

  // Either owner may end independently of the other. The backend
  // callback is no longer attached at the final decision.
  action callerEnds(why: Life): bool = all {
    not(done), s.caller == Open, why != Open, s' = { ...s, caller: why },
  }
  action backendEnds(why: Life): bool = all {
    not(done), s.backend == Open, why != Open, s' = { ...s, backend: why },
  }
  action notify = all {
    not(done), not(awake),
    s.caller != Open or (s.backend != Open and holding),
    s' = { ...s, signal: callerReason },
  }
  // A shutdown notification can win before an expired caller's
  // notification arrives. A pending caller timeout alone is unambiguous.
  action shutdownWins = all {
    holding, not(awake), s.backend != Open, s' = { ...s, signal: Canceled },
  }
  action observe = all {
    not(done), awake, s.observed == Sleeping, s' = { ...s, observed: s.signal },
  }
  // Store loss is independent of a cancellation. The storage owner
  // detects it at return. Journal row authentication is modeled in
  // migration_receipt_commit and is assumed to succeed here.
  action loseStore = all { not(done), s.store, s' = { ...s, store: false } }
  action interrupt = any {
    callerEnds(Stopped), callerEnds(Expired), backendEnds(Stopped),
    backendEnds(Expired), notify, shutdownWins, observe, loseStore,
  }

  def see(life: Life, f: Fault, bypass: Fault): bool =
    life == Open or f == WakeOnly or f == bypass or (f == IgnoreTimers and life == Expired)
  action check(f: Fault): bool = all {
    s.phase == Waiting,
    val ok = not(awake) and see(s.caller, f, IgnoreCaller) and see(s.backend, f, IgnoreBackend)
    val reason = if (f == AsCancel) Canceled else callerReason
    s' = { ...s, phase: if (ok) Authorized else Rejected, stale: ok and not(alive),
           signal: if (awake or ok or f == LeaveAsleep) s.signal else reason },
  }
  action inspect = check(Sound)
  // A cancellation after the last check may still race a commit. It
  // cannot erase a written receipt and must preclude a positive reply.
  action write = all {
    s.phase == Authorized, s' = { ...s, phase: Written, wrote: true, committed: true },
  }
  action detach = all {
    s.phase == Written or s.phase == Rejected,
    s' = { ...s, phase: Detached, pinned: false },
  }
  action answer(f: Fault): bool = all {
    s.phase == Detached,
    val ok = s.committed and (f == SkipReturn or (alive and s.store)) and f != LoseReply
    s' = { ...s, phase: if (ok) Reported else Refused,
           signal: if (awake) s.signal else Canceled,
           committed: s.committed and (f != RollBack or ok), charged: f != DropCharge },
  }
  action finish = answer(Sound)
  action step = any { interrupt, inspect, write, detach, finish, s' = s }

  val current = not(s.stale)
  val wakes = s.phase == Rejected implies awake
  val classified = and {
    s.signal == Timeout implies s.caller == Expired,
    (s.phase == Rejected and s.backend == Open and s.caller == Expired) implies s.signal == Timeout,
  }
  val stable = s.observed == Sleeping or s.observed == s.signal
  val custody = s.pinned == holding and s.charged
  val ack = s.phase == Reported implies (s.wrote and s.committed and alive and s.store)
  val available = done and alive and s.store implies s.phase == Reported
  // A stale reply cannot erase a write. The history bit records whether
  // the transaction ran even when its result is never acknowledged.
  val durable = s.wrote == s.committed
  val safe = and { current, wakes, classified, stable, custody, ack, available, durable }

  action lateSignal = any { step, check(WakeOnly) }
  action lateCaller = any { step, check(IgnoreCaller) }
  action lateStop = any { step, check(IgnoreBackend) }
  action lateTimers = any { step, check(IgnoreTimers) }
  action misclassify = any { step, check(AsCancel) }
  action changeReason = all {
    not(done), s.observed == Timeout, s.backend != Open, s' = { ...s, signal: Canceled },
  }
  action overwrite = any { step, changeReason }
  action missWake = any { step, check(LeaveAsleep) }
  action dropPins = all { s.phase == Authorized, s' = { ...s, pinned: false } }
  action earlyRelease = any { step, dropPins }
  action staleAck = any { step, answer(SkipReturn) }
  action undo = any { step, answer(RollBack) }
  action refund = any { step, answer(DropCharge) }
  action drop = any { step, answer(LoseReply) }

  val neverDeadline = not(s.phase == Rejected and s.observed == Timeout)
  val neverShutdownFirst = not(s.phase == Rejected and s.caller == Expired and s.observed == Canceled)
  val neverSuccess = s.phase != Reported
  val neverLate = not(s.phase == Refused and s.committed and not(alive))
  val neverBoth = not(s.phase == Rejected and s.caller != Open and s.backend != Open)
  val neverDetachedStop = not(s.phase == Detached and s.committed and s.backend == Stopped and not(awake))
  val neverStoreCancel = not(s.phase == Refused and not(s.store) and s.caller == Stopped)

  // No fairness assumption on delivery of the cancellation callbacks.
  temporal returns = not(done) leadsTo done
  temporal progress = (weakFair(inspect,s) and weakFair(write,s) and weakFair(detach,s) and weakFair(finish,s)) implies returns
  temporal noWriter = (weakFair(write,s) and weakFair(detach,s) and weakFair(finish,s)) implies returns
  temporal noWrite = (weakFair(inspect,s) and weakFair(detach,s) and weakFair(finish,s)) implies returns
  temporal noDetach = (weakFair(inspect,s) and weakFair(write,s) and weakFair(finish,s)) implies returns
  temporal noAnswer = (weakFair(inspect,s) and weakFair(write,s) and weakFair(detach,s)) implies returns
}
