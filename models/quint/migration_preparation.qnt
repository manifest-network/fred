// ENG-2313. One B launch claim. A callback has the flock for one
// volume, but another goroutine can copy a Go value before it returns.
// Model stage setup as an in-process mutation. A detached helper that
// can outlive its parent does not have the same failure semantics.
module migrationPreparation {
  type Phase = Claimed | Dirty | Reclaimed
  type Gate = Held | Closing | Free
  type Work = Idle | Checking | Armed | InKernel
  type State = {
    phase: Phase, gate: Gate, work: Work, spent: bool, active: bool,
    valid: bool, tree: bool, rejected: bool, violation: bool,
    writes: int, lostDuringCall: bool, waited: bool,
  }
  var s: State
  action init = s' = {
    phase: Claimed, gate: Held, work: Idle, spent: false, active: false,
    valid: true, tree: false, rejected: false, violation: false,
    writes: 0, lostDuringCall: false, waited: false,
  }

  // Exclude an observer using even a copy of this same open lock.
  // All copies share one right to prepare, including on a failed call.
  action enter(fault: str): bool = all {
    s.work == Idle, s.writes < 2,
    s.gate == Held or fault == "escaped",
    not(s.spent) or fault == "copy",
    s' = { ...s, spent: true, active: true, work: Checking,
           violation: s.violation or s.gate != Held },
  }
  // Read the durable phase under the booking lock *after* taking the
  // exclusive borrow. No booking lock crosses a disk operation.
  action check(current: bool): bool = all {
    s.work == Checking,
    s' = if (s.phase == Claimed or not(current))
         { ...s, work: Armed }
         else { ...s, work: Idle, active: false, rejected: true },
  }
  action expire = s' = { ...s, valid: false }
  action invoke(fault: str): bool = {
    nondet exact = Set(true, false).oneOf()
    all {
      s.work == Armed, s.gate == Held or fault == "closing",
      s.valid or fault == "expired", exact or fault == "binding",
      s' = { ...s, work: InKernel, violation: s.violation or not(exact)
             or not(s.valid) or s.gate != Held or s.phase != Claimed },
    }
  }
  action cancel = all {
    s.work == Checking or s.work == Armed,
    s' = { ...s, work: Idle, active: false },
  }
  action finish = {
    nondet changed = Set(true, false).oneOf()
    all {
      s.work == InKernel,
      s' = { ...s, work: Idle, active: false, tree: s.tree or changed,
             writes: s.writes + (if (changed) 1 else 0) },
    }
  }
  // Callback return revokes future users before waiting for any
  // outstanding syscall. No mutex used by the borrower is held here.
  action leave = all {
    s.gate == Held, s' = { ...s, gate: Closing,
      waited: s.waited or s.work == InKernel },
  }
  action unlock(wait: bool): bool = all {
    s.gate == Closing, not(s.active) or not(wait),
    s' = { ...s, gate: Free },
  }
  // The process loses its Go handles. A kernel task retains the open
  // lock until its in-flight syscall returns. The fault case models
  // an independent quota helper that inherited no such reference.
  action crash(pin: bool): bool = all {
    s.gate != Free,
    s' = if (s.work == InKernel)
         { ...s, gate: if (pin) Closing else Free, valid: false, lostDuringCall: true }
         else { ...s, gate: Free, valid: false, active: false, work: Idle },
  }
  action drain(exclusive: bool): bool = all {
    s.phase == Claimed,
    // Same-holder reconciliation must also respect an active borrow.
    // A new holder only gets the kernel lock once it is free.
    s.gate == Free or (s.gate == Held and (not(s.active) or not(exclusive))),
    s' = { ...s, phase: Dirty },
  }
  action reclaim = all {
    s.phase == Dirty, s' = { ...s, phase: Reclaimed, tree: false },
  }

  action step = any {
    enter("normal"), check(true), expire, invoke("normal"), cancel,
    finish, leave, unlock(true), crash(true), drain(true), reclaim,
  }
  val protected = s.work == InKernel implies s.gate != Free and s.phase == Claimed
  val clean = s.phase == Reclaimed implies not(s.tree)
  val authorized = not(s.violation)
  val once = s.writes <= 1
  val safe = and { protected, clean, authorized, once }

  action afterReturn = any { step, enter("escaped") }
  action replay = any { step, enter("copy") }
  action priorCheck = any { step, check(false) }
  action allowClosing = any { step, invoke("closing") }
  action allowExpired = any { step, invoke("expired") }
  action wrongDevice = any { step, invoke("binding") }
  action abandonBorrow = any { step, unlock(false) }
  action detachedHelper = any { step, crash(false) }
  action sameGuard = any { step, drain(false) }

  val noLateRejection = not(s.rejected and s.phase == Reclaimed)
  val noWaitedSuccess = not(s.waited and s.writes == 1 and s.gate == Free and s.phase == Claimed)
  val noCrashReclaim = not(s.lostDuringCall and s.writes == 1 and s.phase == Reclaimed)
}
