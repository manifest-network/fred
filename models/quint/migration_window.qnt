// ENG-2310. One role after pairing and durable claim. The signed
// admission envelope is short-lived. A bounded run already in progress
// can outlast it, never the independent session deadline. Each clock
// value stands for an interval, not a deployment duration.
module migrationWindow {
  type Phase = Claimed | Running | Exited | Reported
  type Link = Original | Replacement
  type State = {
    now: int, admittedEnd: int, deadline: int, phase: Phase, launched: bool,
    replacement: bool, interrupted: bool, crashed: bool, charged: bool,
    units: int, lateUnit: bool, badStart: bool, badUse: bool,
  }
  var s: State
  pure val grantEnd = 2
  // The session can end before, with or after the signature.
  action init = {
    nondet end = Set(1, 2, 4).oneOf()
    s' = {
      now: 0, admittedEnd: end, deadline: end, phase: Claimed, launched: false,
      replacement: false, interrupted: false, crashed: false, charged: true,
      units: 0, lateUnit: false, badStart: false, badUse: false,
    }
  }
  val sessionEnd = s.admittedEnd

  action tick = all { s.now < sessionEnd, s' = { ...s, now: s.now + 1 } }
  // The provider sends a fresh signature for the same scope. It can
  // neither extend the old grant nor adopt the running connection.
  action redeliver = s' = { ...s, replacement: true }
  action cancel = s' = { ...s, interrupted: true }
  action restart = s' = { ...s, interrupted: true, crashed: true }
  val live = not(s.interrupted) and s.now < s.deadline

  // One local start consumes this exact channel. The check is at
  // launch, not admission. The deadline was fixed before the handshake.
  action launch(fault: str): bool = all {
    s.phase == Claimed or (fault == "again" and s.phase == Exited),
    live or (fault == "resume" and s.crashed)
      or (fault == "lateStart" and s.now == sessionEnd and not(s.interrupted)),
    s.now < grantEnd or (fault == "resign" and s.replacement),
    s' = { ...s, phase: Running, launched: true,
      deadline: if (fault == "reset") s.now + sessionEnd else s.deadline,
      badStart: s.badStart or s.launched or s.now >= grantEnd or s.now >= sessionEnd or s.interrupted },
  }

  // A unit represents a relay operation or the terminal acceptance
  // point. A started syscall can settle later. This is not a claim
  // that an in-flight process dies when its owner loses authority.
  action use(fault: str): bool = {
    nondet link = Set(Original, Replacement).oneOf()
    val report = s.phase == Exited
    all {
      (s.phase == Running and s.units < 2) or (report and s.units == 2),
      link == Original or (fault == "substitute" and s.replacement),
      live or (fault == "late" and s.now == sessionEnd)
           or (fault == "stale" and s.interrupted)
           or (fault == "lateReport" and report and not(s.interrupted)),
      s' = { ...s,
        phase: if (report) Reported else s.phase,
        units: if (report) s.units else s.units + 1,
        lateUnit: s.lateUnit or (not(report) and s.now >= grantEnd),
        badUse: s.badUse or s.now >= sessionEnd or s.interrupted or link != Original },
    }
  }
  // Process exit may be observed even after timeout. A fresh observer
  // cannot reconstruct a lost handle or authenticate the old stream.
  action exitChild = all { s.phase == Running, s' = { ...s, phase: Exited } }

  // Only an independent drain and storage reconciliation, outside
  // this model, may release the claim.
  action step = any {
    tick, redeliver, cancel, restart, launch("normal"), use("normal"), exitChild,
  }
  val fresh = not(s.badStart)
  val scoped = not(s.badUse)
  val retained = s.charged
  val fixed = s.deadline == sessionEnd
  val safe = and { fresh, scoped, retained, fixed }
  action ignoreSessionAtLaunch = any { step, launch("lateStart") }
  action renew = any { step, launch("resign") }
  action relaunch = any { step, launch("again") }
  action resume = any { step, launch("resume") }
  action resetDeadline = any { step, launch("reset") }
  action swapChannel = any { step, use("substitute") }
  action ignoreCancel = any { step, use("stale") }
  action ignoreDeadline = any { step, use("late") }
  action staleSuccess = any { step, use("lateReport") }
  action refund = any { step, all { s.now == sessionEnd, s' = { ...s, charged: false } } }

  // A report before session expiry includes an actual post-grant unit.
  val noLongRun = not(s.phase == Reported and s.lateUnit and not(s.interrupted) and s.now < sessionEnd)
  // A shorter session can also finish while both credentials are live.
  val noShortRun = not(sessionEnd < grantEnd and s.phase == Reported and s.now < sessionEnd)
  // A crash can strand a charged child even before its first data unit.
  val noStranded = not(s.launched and s.phase == Running and s.crashed and s.units == 0
    and s.now == sessionEnd and s.charged)
}
