// ENG-2313. One storage owner's synchronization check. Refine a single
// journal wait inside migrationSyncWindow. Passing this check is not
// a durable receipt. Storage must still finish and close its window.
module migrationSyncGuard {
  type Phase = Entry | Journal | Confirmed | Waiting | Passed | Refused
  type Window = Borrowed | Contended | Joining | Closed
  type Loss = Live | Attachment | Domain | Step | Work | Elapsed
  type Fault = Enforce | Ignore(Loss) | IgnoreStop
  type State = {
    phase: Phase, waited: bool, window: Window, loss: Loss, delivered: bool,
    row: int, checked: int, canceled: bool, staleEntry: bool, staleReturn: bool,
  }
  var s: State
  action init = s' = {
    phase: Entry, waited: false, window: Borrowed, loss: Live, delivered: false,
    row: 1, checked: 0, canceled: false, staleEntry: false, staleReturn: false,
  }

  val active = s.phase != Passed and s.phase != Refused
  // The original caller, worker domain, current mutation and retained
  // work all have independent checks. Elapsed includes a deadline
  // whose timer has not fired. No callback needs to run for refusal.
  def current(ignore: Fault): bool = not(s.delivered)
    and (not(s.canceled) or ignore == IgnoreStop)
    and (s.loss == Live or ignore == Ignore(s.loss))
  action lose(cause: Loss): bool = all {
    active, cause != Live, s.loss == Live, s' = { ...s, loss: cause },
  }
  action propagate = all {
    active, s.loss != Live, not(s.delivered), s' = { ...s, delivered: true },
  }
  // Record loss at the decision itself. A later signal can overlap
  // a valid completion without changing the earlier observation.
  val stale = s.canceled or s.delivered or s.loss != Live
  action enter(ignore: Fault): bool = all {
    s.phase == Entry,
    s' = if (current(ignore)) { ...s, phase: Journal, staleEntry: stale }
         else { ...s, phase: Refused },
  }
  // The transaction samples the owner at the locked read. An update
  // afterward cannot rewrite that past observation, even before return.
  action replaceOwner = all { s.row == 1, active, s' = { ...s, row: 2 } }
  action confirm(ignore: bool): bool = all {
    s.phase == Journal,
    s' = { ...s, checked: s.row,
      phase: if (s.row == 1 or ignore) Confirmed else Refused },
  }
  action finish(ignore: Fault): bool = all {
    s.phase == Confirmed,
    s' = if (current(ignore)) { ...s, phase: Passed, staleReturn: stale }
         else { ...s, phase: Refused },
  }

  // A borrower may instead be waiting on its derived work before a
  // guard check. Such a wait can need explicit cancellation to return.
  action waitOnWork = all {
    s.phase == Entry, s.window == Borrowed, current(Enforce),
    s' = { ...s, phase: Waiting, waited: true },
  }
  action closeBusy = all {
    active, s.window == Borrowed, s' = { ...s, window: Contended },
  }
  action signal(cancel: bool): bool = all {
    s.window == Contended, s' = { ...s, window: Joining, canceled: cancel },
  }
  action unwind = all {
    active, s.canceled, s' = { ...s, phase: Refused },
  }
  action join(skip: bool): bool = all {
    s.window == Joining, not(active) or skip, s' = { ...s, window: Closed },
  }
  action step = any {
    enter(Enforce), confirm(false), finish(Enforce), replaceOwner, propagate,
    { nondet d = Set(Attachment, Domain, Step, Work, Elapsed).oneOf() lose(d) },
    waitOnWork, closeBusy, signal(true), unwind, join(false), s' = s,
  }

  val fresh = not(s.staleEntry or s.staleReturn)
  val exact = s.phase == Passed implies s.checked == 1
  val retained = s.window == Closed implies not(active)
  val joined = retained and
    (Set(Joining, Closed).contains(s.window) implies s.canceled)
  val safe = fresh and exact and joined
  action ignoreEntry = any { step, enter(Ignore(Attachment)) }
  action ignoreDomainEntry = any { step, enter(Ignore(Domain)) }
  action ignoreStepEntry = any { step, enter(Ignore(Step)) }
  action ignoreWorkEntry = any { step, enter(Ignore(Work)) }
  action ignoreElapsedEntry = any { step, enter(Ignore(Elapsed)) }
  action ignoreStopEntry = any { step, enter(IgnoreStop) }
  action ignoreStopReturn = any { step, finish(IgnoreStop) }
  action ignoreCaller = any { step, finish(Ignore(Attachment)) }
  action ignoreDomain = any { step, finish(Ignore(Domain)) }
  action ignoreStep = any { step, finish(Ignore(Step)) }
  action ignoreWork = any { step, finish(Ignore(Work)) }
  action timerOnly = any { step, finish(Ignore(Elapsed)) }
  action oldOwner = any { step, confirm(true) }
  action releaseEarly = any { step, join(true) }
  action silent = any { step, signal(false) }

  val noAdvance = not(s.phase == Passed and s.checked == 1 and s.row == 2)
  val noLateCancel = not(s.phase == Refused and s.checked == 1 and
    s.loss == Attachment and not(s.delivered or s.canceled))
  val noJoinedWait = not(s.phase == Refused and s.window == Closed and s.canceled and s.waited)
  val noLag = not(s.phase == Refused and s.loss == Elapsed and not(s.delivered or s.canceled) and s.checked == 1)

  // Only a contended close needs the stop-before-join path. Assume an
  // in-flight operation returns after cancellation and the closer runs.
  temporal settled = (s.window == Contended leadsTo (s.window == Closed))
  temporal progress = (weakFair(signal(true), s) and weakFair(unwind, s)
    and weakFair(join(false), s)) implies settled
  temporal noStop = (weakFair(unwind, s) and weakFair(join(false), s)) implies settled
  temporal noReturn = (weakFair(signal(true), s) and weakFair(join(false), s)) implies settled
  temporal noJoin = (weakFair(signal(true), s) and weakFair(unwind, s)) implies settled
}
