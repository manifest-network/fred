// ENG-2310. One paired worker and a local storage adapter. The inner
// storage postcheck is migration_storage_return. An adapter may exit
// while a copy of its permit still has the worker's exclusive slot.
// Success here never acknowledges the other machine.
module migrationDispatch {
  type Role = Sender | Receiver
  type Phase = Paired | Claimed | Prepared | Completed | Exiting | Waiting | Returned | Observed
  type Borrow = Free | Sending | Preparing | Receiving
  type Evidence = Absent | Previous | Here
  type Exit = OK | Failed | Panicked
  type Loss = Live | Caller | Channel | Domain | Journal | Deadline
  type State = {
    role: Role, phase: Phase, proof: Evidence, loss: Loss,
    slot: Borrow, outcome: Exit, signaled: bool,
    finished: bool, charged: bool, reused: bool,
  }
  var s: State

  action initial(role: Role): bool = s' = {
    role: role, phase: Paired, proof: Absent, loss: Live, slot: Free,
    outcome: Failed, signaled: false, finished: false, charged: true, reused: false,
  }
  action init = {
    nondet role = Set(Sender, Receiver).oneOf()
    initial(role)
  }

  val live = s.loss == Live
  val observed = s.phase == Observed
  val released = s.phase == Returned or observed
  val active = s.slot != Free

  // Confirm admission inside the journal. The pairing is spent even
  // when storage returns no evidence or a callback panics.
  action enter(again: bool): bool = all {
    live, s.phase == Paired or (again and s.phase == Claimed and not(active)),
    s' = { ...s, phase: Claimed, reused: s.phase != Paired },
  }

  // The receiver must close its preparation borrow before attaching.
  // The domain admits one borrow at a time, including copied permits.
  action borrow = all {
    live, not(active), s.phase == Claimed or s.phase == Prepared,
    s' = { ...s, slot: if (s.role == Sender) Sending else if (s.phase == Claimed) Preparing else Receiving },
  }
  action finish = all {
    live, active, s.phase == Claimed or s.phase == Prepared,
    s' = { ...s, phase: if (s.slot == Preparing) Prepared else Completed,
      finished: s.slot != Preparing, slot: Free },
  }

  action leave(proof: Evidence, outcome: Exit): bool = all {
    Set(Claimed, Prepared, Completed).contains(s.phase),
    proof != Here or s.phase == Completed,
    outcome != Panicked or proof == Absent,
    s' = { ...s, phase: Exiting, proof: proof, outcome: outcome },
  }
  action giveBack = {
    nondet proof = Set(Absent, Previous, Here).oneOf()
    nondet outcome = Set(OK, Failed, Panicked).oneOf()
    leave(proof, outcome)
  }

  // Dispatch cancels before lease.release waits. The borrower may
  // require cancellation to unwind. An independent storage wait
  // need not be bounded, so progress below assumes it responds.
  action retire(signal: bool): bool = all {
    s.phase == Exiting, s' = { ...s, phase: Waiting, signaled: signal },
  }
  action drain = all {
    s.phase == Waiting, s.signaled, active,
    s' = { ...s, slot: Free },
  }
  action unlock(early: bool): bool = all {
    s.phase == Waiting, early or not(active),
    s' = { ...s, phase: Returned },
  }

  // A mutation deadline may be shorter than the caller or session.
  // Cancellation delivery and deadline timers may run late.
  action lose(which: Loss): bool = all {
    live, not(observed), s' = { ...s, loss: which },
  }
  action disrupt = {
    nondet loss = Set(Caller, Channel, Domain, Journal, Deadline).oneOf()
    lose(loss)
  }
  action accept(extra: Evidence, ignore: Loss, mask: bool): bool = all {
    s.phase == Returned,
    s.proof == Here or s.proof == extra,
    s.outcome == OK or mask,
    live or s.loss == ignore,
    s' = { ...s, phase: Observed },
  }
  // Separate a complete exchange from an interrupted one so that
  // seeded schedules also exercise each post-return decision. Both
  // alternatives occur in the exhaustive transition relation.
  action advance = any {
    enter(false), borrow, finish, leave(Here, OK), leave(Here, Failed),
    retire(true), drain, unlock(false), accept(Here, Live, false),
  }
  action interrupt = any { giveBack, disrupt }
  action step = any { advance, interrupt, s' = s }

  val once = not(s.reused)
  val local = observed implies (s.finished and s.proof == Here and s.outcome == OK)
  val current = observed implies live
  val funded = s.charged
  val ordered = (s.phase == Waiting or released) implies s.signaled
  val joined = released implies not(active)
  val safe = and { once, local, current, funded, ordered, joined }

  action repeatClaim = any { step, enter(true) }
  action skipped = any { step, accept(Absent, Live, false) }
  action substitute = any { step, accept(Previous, Live, false) }
  action ignoreFailure = any { step, accept(Here, Live, true) }
  action canceled = any { step, all { s.role == Sender, accept(Here, Caller, false) } }
  action canceledReceiver = any { step, all { s.role == Receiver, accept(Here, Caller, false) } }
  action disconnected = any { step, accept(Here, Channel, false) }
  action busy = any { step, accept(Here, Domain, false) }
  action differentOwner = any { step, accept(Here, Journal, false) }
  action delayedTimer = any { step, accept(Here, Deadline, false) }
  action refund = any { step, all { observed, s' = { ...s, charged: false } } }
  action waitBeforeCancel = any { step, all { active, retire(false) } }
  action releaseActive = any { step, unlock(true) }

  val noSend = not(observed and s.role == Sender)
  val noReceive = not(observed and s.role == Receiver)
  val noLateFailure = not(s.phase == Returned and s.proof == Here and s.outcome == Failed)
  val noSubstitution = not(s.phase == Returned and s.finished and s.proof == Previous and s.outcome == OK)
  val noSenderWait = not(s.phase == Waiting and s.slot == Sending and s.outcome == Failed)
  val noSetupWait = not(s.phase == Waiting and s.slot == Preparing and s.outcome == Panicked)
  val noReceiverWait = not(s.phase == Waiting and s.slot == Receiving and s.outcome == Panicked)
  temporal joinedAfterExit = (s.phase == Exiting leadsTo released)
  temporal cleanup = (weakFair(retire(true), s) and weakFair(drain, s) and weakFair(unlock(false), s)) implies joinedAfterExit
  temporal noRetirement = (weakFair(drain, s) and weakFair(unlock(false), s)) implies joinedAfterExit
  temporal noDrain = (weakFair(retire(true), s) and weakFair(unlock(false), s)) implies joinedAfterExit
  temporal noUnlock = (weakFair(retire(true), s) and weakFair(drain, s)) implies joinedAfterExit
}

// Refine one local storage boundary. Deadline order is sufficient.
// The session expires at 2 and the caller at 3. Storage may have no
// deadline (0), an earlier one, the same one or a later one. Nothing forces timer
// delivery before a check. The adapter can discard its context after
// postcheck, so dispatch sees only the time retained on the result.
module migrationDispatchDeadline {
  type Phase = Outside | Borrowed | Issued | Confirmed | Accepted | Rejected
  type Record = Bound | StorageOnly | DomainOnly
  type State = {
    phase: Phase, now: int, storage: int, timer: bool, until: int, stale: bool,
  }
  var s: State
  pure val caller = 3
  pure val domain = 2
  val timely = s.now < domain and (s.storage == 0 or s.now < s.storage)
  val effective = if (s.storage > 0 and s.storage < domain) s.storage else domain
  action opening(by: int): bool = s' = {
    phase: Outside, now: 0, storage: by, timer: false, until: 0, stale: false,
  }
  action init = { nondet by = Set(0, 1, 2, 3).oneOf() opening(by) }
  action tick = all { s.now < 3, s' = { ...s, now: s.now + 1 } }
  action signal = all { not(timely), s' = { ...s, timer: true } }
  action enter(timerOnly: bool): bool = all {
    s.phase == Outside, not(s.timer), timerOnly or s.now < effective,
    s' = { ...s, phase: Borrowed, stale: not(timely) },
  }
  action postcheck(timerOnly: bool, keep: Record): bool = all {
    s.phase == Borrowed, not(s.timer), timerOnly or s.now < effective,
    s' = { ...s, phase: Issued, stale: s.stale or not(timely),
      until: match keep {
        | Bound => effective
        | StorageOnly => s.storage
        | DomainOnly => domain
      } },
  }
  action dispatch(ignoreStorage: bool): bool = all {
    s.phase == Issued, s.now < domain, s.until > 0,
    ignoreStorage or s.now < s.until,
    s' = { ...s, phase: Confirmed, stale: s.stale or not(timely) },
  }
  // Dispatch confirmed the journal while the group was held. Teardown
  // can take time. The original caller may still be live after either
  // the session or an earlier storage deadline has elapsed.
  action afterJoin(callerOnly: bool): bool = {
    val accept = s.now < caller and (callerOnly or s.now < s.until)
    all {
      s.phase == Confirmed,
      s' = { ...s, phase: if (accept) Accepted else Rejected,
        stale: s.stale or (accept and not(timely)) },
    }
  }
  action step = any { enter(false), postcheck(false, Bound), dispatch(false), afterJoin(false),
    tick, signal, s' = s }
  val timelyUse = not(s.stale)
  // A deadline must be one of the inputs, and no later than either.
  // In particular a missing storage deadline must not suppress success.
  val exact = Set(Issued, Confirmed, Accepted, Rejected).contains(s.phase) implies and {
    s.until > 0, s.until == domain or s.until == s.storage,
    s.until <= domain, s.storage == 0 or s.until <= s.storage,
  }
  val safe = timelyUse and exact
  action lateEntry = any { step, enter(true) }
  action lateIssue = any { step, postcheck(true, Bound) }
  action rawAdapter = any { step, postcheck(false, StorageOnly) }
  action dropShorter = any { step, postcheck(false, DomainOnly) }
  action lateDispatch = any { step, dispatch(true) }
  action lateReturn = any { step, afterJoin(true) }
  val noShortWait = not(s.phase == Confirmed and s.until == 1 and s.now == 1 and not(s.timer))
  val noSessionWait = not(s.phase == Confirmed and s.until == domain and s.now == domain and not(s.timer))
  val noRefusal = not(s.phase == Rejected and s.now < caller)
  temporal answered = (s.phase == Confirmed) leadsTo Set(Accepted, Rejected).contains(s.phase)
  temporal resolution = weakFair(afterJoin(false), s) implies answered
  val noIndependent = not(s.phase == Accepted and s.storage == 0)
  val noShort = not(s.phase == Accepted and s.storage == 1)
  val noLong = not(s.phase == Accepted and s.storage == 3)
  val noDelayed = not(s.phase == Borrowed and not(s.timer) and s.now == domain and s.storage == 0)
}
