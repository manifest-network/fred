// ENG-2310. Dispatch a paired worker to the local storage adapter.
// The inner operation is migration_storage_return. The adapter can
// stop before calling it, fail after it or return another receipt.
// A local success never acknowledges the other machine.
module migrationDispatch {
  type Role = Sender | Receiver
  type Phase = Paired | Claimed | Completed | Returned | Observed
  type Evidence = Absent | Previous | Here
  type Loss = Live | Caller | Channel | Domain | Journal | Deadline
  type State = {
    role: Role, phase: Phase, proof: Evidence, loss: Loss,
    finished: bool, callbackOK: bool, charged: bool, reused: bool,
  }
  var s: State

  action init = {
    nondet role = Set(Sender, Receiver).oneOf()
    s' = {
      role: role, phase: Paired, proof: Absent, loss: Live,
      finished: false, callbackOK: false, charged: true, reused: false,
    }
  }

  val live = s.loss == Live
  val observed = s.phase == Observed

  // A rejected claim gives the adapter nothing. Before entry,
  // recheck the paired session inside the durable journal update.
  action enter(again: bool): bool = all {
    live, s.phase == Paired or (again and s.phase == Claimed),
    s' = { ...s, phase: Claimed, reused: s.phase != Paired },
  }

  // Successful return through the inner storage check and teardown,
  // while the host's original worker domain is still held.
  action finish = all {
    live, s.phase == Claimed,
    s' = { ...s, phase: Completed, finished: true },
  }

  action giveBack = {
    nondet proof = Set(Absent, Previous, Here).oneOf()
    nondet ok = Set(true, false).oneOf()
    all {
      s.phase == Claimed or s.phase == Completed,
      proof != Here or s.phase == Completed,
      s' = { ...s, phase: Returned, proof: proof, callbackOK: ok },
    }
  }

  // A mutation deadline can also be shorter than both the caller
  // and the original session. Cancellation callbacks can run late.
  action lose = {
    nondet loss = Set(Caller, Channel, Domain, Journal, Deadline).oneOf()
    all {
      live, not(observed), s' = { ...s, loss: loss },
    }
  }

  action accept(extra: Evidence, ignore: Loss, mask: bool): bool = all {
    s.phase == Returned,
    s.proof == Here or s.proof == extra,
    s.callbackOK or mask,
    live or s.loss == ignore,
    s' = { ...s, phase: Observed },
  }
  action step = any {
    enter(false), finish, giveBack, lose, accept(Here, Live, false), s' = s,
  }

  val once = not(s.reused)
  val local = observed implies (s.finished and s.proof == Here and s.callbackOK)
  val current = observed implies live
  val funded = s.charged
  val safe = and { once, local, current, funded }

  action repeatClaim = any { step, enter(true) }
  action skipped = any { step, accept(Absent, Live, false) }
  action substitute = any { step, accept(Previous, Live, false) }
  action ignoreFailure = any { step, accept(Here, Live, true) }
  // The original caller has ended, but its cancellation callback is
  // still queued on the child used by storage. Check each role even
  // when the inner request returned a genuine successful result.
  action canceled = any { step, all { s.role == Sender, accept(Here, Caller, false) } }
  action canceledReceiver = any { step, all { s.role == Receiver, accept(Here, Caller, false) } }
  action disconnected = any { step, accept(Here, Channel, false) }
  action busy = any { step, accept(Here, Domain, false) }
  action differentOwner = any { step, accept(Here, Journal, false) }
  action delayedTimer = any { step, accept(Here, Deadline, false) }
  action refund = any { step, all { observed, s' = { ...s, charged: false } } }

  val noSend = not(observed and s.role == Sender)
  val noReceive = not(observed and s.role == Receiver)
  val noLateFailure = not(s.phase == Returned and s.proof == Here and not(s.callbackOK))
  val noSubstitution = not(s.phase == Returned and s.finished and s.proof == Previous and s.callbackOK)
}
