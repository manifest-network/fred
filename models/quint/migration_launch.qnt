// ENG-2310. One admitted role for one exact epoch on a host. The import
// case includes a possibly dirty staging tree. Model the launch syscall
// separately from the moment its child is visible to a draining observer.
module migrationLaunch {
  type Phase = Admitted | Claimed | Drained | Released
  type Gate = Free | Preparing | Creating | Inspecting
  type Task = Leader | Helper
  type State = {
    phase: Phase, gate: Gate,
    valid: bool, pending: bool, started: bool, duplicate: bool,
    tasks: Set[Task], staged: bool, wrongAuthority: bool,
    detached: bool, failedAt: Gate, restartAt: Gate,
  }
  var s: State

  action init = s' = {
    phase: Admitted, gate: Free, valid: true, pending: false,
    started: false, duplicate: false, tasks: Set(), staged: false,
    wrongAuthority: false, detached: false, failedAt: Free, restartAt: Free,
  }

  // One durable launch claim is shared by all copies of the paired
  // receipt. Its group identity is frozen before a fork is possible.
  action claim(fault: str): bool = all {
    s.valid, s.gate == Free,
    s.phase == Admitted or (fault == "reuse" and s.phase == Claimed)
      or (fault == "stale" and s.phase == Drained),
    s' = { ...s, phase: Claimed, gate: Preparing,
           wrongAuthority: s.wrongAuthority or s.phase == Drained },
  }

  // Session expiration can win even after the durable claim commits.
  action expire = s' = { ...s, valid: false }
  action start(recheck: bool): bool = all {
    s.gate == Preparing, s.valid or not(recheck),
    s' = { ...s, gate: Creating, pending: true,
           wrongAuthority: s.wrongAuthority or not(s.valid) },
  }
  action appear = all {
    s.pending,
    s' = { ...s, pending: false, started: true, duplicate: s.duplicate or s.started,
           gate: if (s.gate == Creating) Free else s.gate,
           tasks: s.tasks.union(Set(Leader)), staged: true },
  }
  action failed = all {
    s.gate == Preparing or s.gate == Creating,
    s' = { ...s, gate: Free, pending: false, failedAt: s.gate },
  }

  // A crash destroys local handles. The open lock description must stay
  // pinned through process creation, even if the parent is gone.
  action restart(keepGate: bool): bool =
    s' = { ...s, valid: false, detached: false, restartAt: s.gate,
           gate: if (s.gate == Creating and keepGate) Creating else Free }
  action forkHelper = all {
    s.tasks.contains(Leader), s' = { ...s, tasks: s.tasks.union(Set(Helper)) },
  }
  action exitTask = {
    nondet task = s.tasks.oneOf()
    s' = { ...s, tasks: s.tasks.exclude(Set(task)) }
  }

  // Inspect the exact domain under the launch gate. A newly configured
  // empty group cannot substitute for the original one. Keep the gate
  // through the durable transition to Drained.
  action inspect(fault: str): bool = all {
    s.phase == Admitted or s.phase == Claimed,
    s.gate == Free or (s.gate == Creating and fault == "race"),
    s.tasks == Set() or (fault == "leader" and not(s.tasks.contains(Leader)))
      or fault == "foreign",
    // Fault injection keeps a stale observation after dropping the lock.
    s' = { ...s, gate: if (fault == "detach") Free else Inspecting,
           detached: fault == "detach" },
  }
  action drain = all {
    s.gate == Inspecting or s.detached,
    s' = { ...s, phase: Drained, gate: Free, detached: false },
  }
  action clean = all {
    s.phase == Drained, s.staged,
    s' = { ...s, staged: false },
  }
  action release(check: bool): bool = all {
    s.phase == Drained, not(s.staged) or not(check),
    s' = { ...s, phase: Released },
  }

  action step = any {
    claim("normal"), expire, start(true), appear, failed, restart(true),
    forkHelper, exitTask, inspect("normal"), drain, clean, release(true),
  }
  val quiet = (s.phase == Drained or s.phase == Released) implies and {
    s.tasks == Set(), not(s.pending),
  }
  val authorized = not(s.wrongAuthority)
  val once = not(s.duplicate)
  val charged = s.staged implies s.phase != Released
  val safe = and { quiet, authorized, once, charged }

  action unlockAfterInspect = any { step, inspect("detach") }
  action race = any { step, inspect("race") }
  action unlockOnCrash = any { step, restart(false) }
  action leaderOnly = any { step, inspect("leader") }
  action wrongGroup = any { step, inspect("foreign") }
  action expired = any { step, start(false) }
  action staleReceipt = any { step, claim("stale") }
  action replay = any { step, claim("reuse") }
  action refundDirty = any { step, release(false) }

  // Ghost fields failedAt and restartAt distinguish specific recovery
  // paths from a simple abort before claim. These witnesses establish
  // reachability only. They make no fairness or eventual progress claim.
  val noComplete = not(s.phase == Released and s.started)
  val noAbort = not(s.phase == Released and not(s.started))
  val noFailedFork = not(s.phase == Released and s.failedAt == Creating and s.valid)
  val noPreparingCrash = not(s.phase == Released and s.restartAt == Preparing
    and not(s.valid) and s.failedAt == Free and not(s.started))
  val noCreatingCrash = not(s.phase == Released and s.restartAt == Creating
    and not(s.valid) and s.failedAt == Creating)
  val noSurvivingFork = not(s.phase == Released and s.restartAt == Creating
    and not(s.valid) and s.started and s.failedAt == Free)
  val noInspectingCrash = not(s.phase == Released and s.restartAt == Inspecting
    and not(s.valid) and s.started)
  val noHelper = not(s.tasks == Set(Helper) and not(s.valid))
}
