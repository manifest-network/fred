// ENG-2310. One borrowed opening, shared by all copies of either role.
// Storage return is concurrent with work from an escaped copy. The
// storage-return model checks receipt provenance and storage attestation.
// Here a receipt is only a candidate, never a right to use the stage.
module migrationOpening {
  type Side = Sender | Receiver
  type Owner = Lending | Sealed | Stopping | Released
  type Job = Unused | Starting | FirstJournal | Storage | LastJournal | Postcheck | Finished | Failed
  type Loss = Live | Caller | Session | Step | Deadline
  type Exit = Inside | Normal | Panic
  type State = {
    side: Side, owner: Owner, job: Job, loss: Loss, exit: Exit,
    workCanceled: bool, accepted: bool, duplicate: bool, escaped: bool,
    stale: bool, lateRead: bool, activeOnReturn: bool, exitedByPanic: bool,
  }
  var s: State

  action opening(side: Side): bool = s' = {
    side: side, owner: Lending, job: Unused, loss: Live, exit: Inside,
    workCanceled: false, accepted: false, duplicate: false, escaped: false,
    stale: false, lateRead: false, activeOnReturn: false, exitedByPanic: false,
  }
  action init = { nondet side = Set(Sender, Receiver).oneOf() opening(side) }
  val active = Set(Starting, FirstJournal, Storage, LastJournal, Postcheck).contains(s.job)
  val spent = s.job != Unused
  // begin and seal serialize on the same per-opening mutex. Neither
  // cancellation nor a join runs under that mutex.
  action begin(ignoreSpent: bool, ignoreSeal: bool): bool = all {
    not(spent) or ignoreSpent, s.owner == Lending or ignoreSeal,
    s' = { ...s, job: Starting, duplicate: s.duplicate or spent,
      escaped: s.escaped or s.owner != Lending },
  }
  action start = begin(false, false)

  // Loss and cancellation delivery are separate. Deadline is the
  // earlier receiver deadline, which survives detachment. Step is a
  // cancellation before detachment and cannot occur after finish.
  action lose(d: Loss): bool = all {
    s.loss == Live, d != Live, s.owner == Lending,
    d != Step or (s.side == Receiver and active),
    d != Deadline or s.side == Receiver,
    s' = { ...s, loss: d },
  }
  action propagate = all {
    s.loss != Live, not(s.workCanceled), s.owner == Lending,
    s' = { ...s, workCanceled: true },
  }

  pure def following(j: Job): Job = match j {
    | Starting => FirstJournal
    | FirstJournal => Storage
    | Storage => LastJournal
    | LastJournal => Postcheck
    | Postcheck => Finished
    | _ => j
  }
  // Each advance is a successful gate after a potentially blocking
  // observation. The postcheck includes validation of the returned
  // worker before the receiver detaches the step. A racing call may
  // advance between sealing and cancellation but cannot be accepted.
  action advance(ignore: Loss, at: Job): bool = all {
    active, not(s.workCanceled), s.loss == Live or (s.loss == ignore and s.job == at),
    s' = { ...s, job: following(s.job), stale: s.stale or s.loss != Live },
  }
  // receivingStep directly checks the storage step around the entire
  // claim. Its cancellation callback may lag while the inner journal,
  // storage and second journal observations finish. No completed
  // claim, worker creation or accepted receipt can follow that loss.
  // A session may also end while either role awaits storage. The
  // pinned read can finish before cancellation is delivered, but the
  // final journal check must observe the lost session.
  action delayedObservation = all {
    not(s.workCanceled),
    (s.side == Receiver and s.loss == Step and (s.job == FirstJournal or s.job == Storage))
      or (s.loss == Session and s.job == Storage),
    s' = { ...s, job: following(s.job), lateRead: true },
  }
  action passed = advance(Live, Unused)
  action abortJob(panic: bool): bool = all {
    active, s' = { ...s, job: Failed, exitedByPanic: panic },
  }
  // An error or panic still runs the inner deferred close(done).
  action unwind = all { s.workCanceled, abortJob(false) }

  // Success is checked before the deferred retirement. An early
  // return cannot present a completed receipt from this opening.
  action seal(kind: Exit, ignore: Loss): bool = all {
    s.owner == Lending, kind != Inside,
    s' = { ...s, owner: Sealed, exit: kind, activeOnReturn: active,
      accepted: kind == Normal and s.job == Finished and (s.loss == Live or s.loss == ignore) },
  }
  action cancel = all {
    s.owner == Sealed, s' = { ...s, owner: Stopping, workCanceled: true },
  }
  action join = all {
    s.owner == Stopping, not(active), s' = { ...s, owner: Released },
  }
  action step = any {
    start, passed, delayedObservation, propagate, abortJob(false), abortJob(true), seal(Normal, Live), seal(Panic, Live),
    cancel, join, s' = s,
    { nondet d = Set(Caller, Session, Step, Deadline).oneOf() lose(d) },
  }

  val single = not(s.duplicate or s.escaped)
  val fresh = not(s.stale) and (s.lateRead implies
    (not(s.accepted) and ((s.side == Receiver and s.loss == Step and
      Set(Storage, LastJournal, Failed).contains(s.job)) or
      (s.loss == Session and Set(LastJournal, Failed).contains(s.job)))))
  val joined = s.owner == Released implies (not(active) and s.workCanceled)
  val exact = s.accepted implies (s.job == Finished and s.exit == Normal and s.loss == Live and not(s.activeOnReturn))
  val safe = single and fresh and joined and exact
  action retryCopy = any { step, begin(true, false) }
  action escape = any { step, begin(false, true) }
  action omitCancel = all { s.owner == Sealed, s' = { ...s, owner: Stopping } }
  action skipCancel = any { step, omitCancel }
  action skipJoin = any { step, all { s.owner == Stopping, s' = { ...s, owner: Released } } }
  action trustFirst = any { step, advance(Caller, FirstJournal) }
  action trustStorage = any { step, advance(Caller, Storage) }
  action trustLast = any { step, advance(Caller, LastJournal) }
  action trustBound = any { step, advance(Step, LastJournal) }
  action trustStep = any { step, advance(Step, Postcheck) }
  action trustFirstSession = any { step, advance(Session, FirstJournal) }
  action trustSession = any { step, advance(Session, LastJournal) }
  action forgetDeadline = any { step, seal(Normal, Deadline) }
  action forgetSession = any { step, seal(Normal, Session) }
  action forgetCaller = any { step, seal(Normal, Caller) }
  action publishOnPanic = any { step, all {
    s.owner == Sealed, s.exit == Panic, s.job == Finished, s' = { ...s, accepted: true },
  } }
  val noSender = not(s.accepted and s.side == Sender and s.owner == Released)
  val noReceiver = not(s.accepted and s.side == Receiver and s.owner == Released)
  val noEarly = not(s.activeOnReturn and s.owner == Released and s.job == Failed)
  val noBothPanics = not(s.activeOnReturn and s.owner == Released and s.exit == Panic and s.exitedByPanic)
  val noSessionRead = not(s.lateRead and s.loss == Session and s.job == LastJournal and not(s.workCanceled))
  val noLateRead = not(s.lateRead and s.loss == Step and s.job == LastJournal and not(s.workCanceled))
  val noLag = not(s.loss == Caller and s.job == LastJournal and not(s.workCanceled))
  // Weak fairness for unwind assumes blocked operations eventually
  // return when canceled. No bound on a kernel wait is implied.
  temporal drains = (s.owner == Sealed leadsTo (s.owner == Released))
  temporal progress = (weakFair(cancel, s) and weakFair(unwind, s) and weakFair(join, s)) implies drains
  temporal noCancel = (weakFair(unwind, s) and weakFair(join, s)) implies drains
  temporal noUnwind = (weakFair(cancel, s) and weakFair(join, s)) implies drains
  temporal noJoin = (weakFair(cancel, s) and weakFair(unwind, s)) implies drains
}
