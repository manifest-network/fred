// ENG-2310 and ENG-2313. The storage inspection is returning with both
// files pinned. The writer can wait for the journal. The last context
// check in its transaction and the later durable effect are separate.
module migrationAdapterCommit {
  type Life = Open | Stopped | Expired
  type Phase = Waiting | Authorized | Written | Rejected | Detached | Reported | Refused
  type Fault = Sound | WakeOnly | IgnoreCaller | IgnoreBackend | IgnoreTimers
             | LeaveAsleep | SkipReturn | RollBack | DropCharge | LoseReply

  type State = {
    phase: Phase, caller: Life, backend: Life, store: bool, awake: bool,
    wrote: bool, stale: bool, pinned: bool, committed: bool, charged: bool,
  }
  var s: State

  action init = s' = {
    phase: Waiting, caller: Open, backend: Open, store: true, awake: false,
    wrote: false, stale: false, pinned: true, committed: false, charged: true,
  }
  val done = s.phase == Reported or s.phase == Refused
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
    not(done), not(s.awake),
    s.caller != Open or (s.backend != Open and holding),
    s' = { ...s, awake: true },
  }
  // Store loss is independent of a cancellation. The storage owner
  // detects it at return. Journal row authentication is modeled in
  // migration_receipt_commit and is assumed to succeed here.
  action loseStore = all { not(done), s.store, s' = { ...s, store: false } }
  action interrupt = any {
    callerEnds(Stopped), callerEnds(Expired), backendEnds(Stopped),
    backendEnds(Expired), notify, loseStore,
  }

  def see(life: Life, f: Fault, bypass: Fault): bool =
    life == Open or f == WakeOnly or f == bypass or (f == IgnoreTimers and life == Expired)
  action check(f: Fault): bool = all {
    s.phase == Waiting,
    val ok = not(s.awake) and see(s.caller, f, IgnoreCaller) and see(s.backend, f, IgnoreBackend)
    s' = { ...s, phase: if (ok) Authorized else Rejected,
           stale: ok and not(alive), awake: s.awake or (not(ok) and f != LeaveAsleep) },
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
    s' = { ...s, phase: if (ok) Reported else Refused, awake: true,
           committed: s.committed and (f != RollBack or ok), charged: f != DropCharge },
  }
  action finish = answer(Sound)
  action step = any { interrupt, inspect, write, detach, finish, s' = s }

  val current = not(s.stale)
  val wakes = s.phase == Rejected implies s.awake
  val custody = s.pinned == holding and s.charged
  val ack = s.phase == Reported implies (s.wrote and s.committed and alive and s.store)
  val available = done and alive and s.store implies s.phase == Reported
  // A stale reply cannot erase a write. The history bit records whether
  // the transaction ran even when its result is never acknowledged.
  val durable = s.wrote == s.committed
  val safe = and { current, wakes, custody, ack, available, durable }

  action lateSignal = any { step, check(WakeOnly) }
  action lateCaller = any { step, check(IgnoreCaller) }
  action lateStop = any { step, check(IgnoreBackend) }
  action lateTimers = any { step, check(IgnoreTimers) }
  action missWake = any { step, check(LeaveAsleep) }
  action earlyRelease = any { step, all { s.phase == Authorized, s' = { ...s, pinned: false } } }
  action staleAck = any { step, answer(SkipReturn) }
  action undo = any { step, answer(RollBack) }
  action refund = any { step, answer(DropCharge) }
  action drop = any { step, answer(LoseReply) }

  val neverSuccess = s.phase != Reported
  val neverLate = not(s.phase == Refused and s.committed and not(alive))
  val neverBoth = not(s.phase == Rejected and s.caller != Open and s.backend != Open)
  val neverDetachedStop = not(s.phase == Detached and s.committed and s.backend == Stopped and not(s.awake))
  val neverStoreCancel = not(s.phase == Refused and not(s.store) and s.caller == Stopped)

  // No fairness assumption on delivery of the cancellation callbacks.
  temporal returns = not(done) leadsTo done
  temporal progress = (weakFair(inspect,s) and weakFair(write,s) and weakFair(detach,s) and weakFair(finish,s)) implies returns
  temporal noWriter = (weakFair(write,s) and weakFair(detach,s) and weakFair(finish,s)) implies returns
  temporal noWrite = (weakFair(inspect,s) and weakFair(detach,s) and weakFair(finish,s)) implies returns
  temporal noDetach = (weakFair(inspect,s) and weakFair(write,s) and weakFair(finish,s)) implies returns
  temporal noAnswer = (weakFair(inspect,s) and weakFair(write,s) and weakFair(detach,s)) implies returns
}
