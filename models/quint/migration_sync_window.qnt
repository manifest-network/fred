// ENG-2313. One comparison, one synchronous receiver callback, arbitrary
// copies. The storage action includes the XFS work and loan retirement.
// No authorization for journal progress, release or activation.
module migrationSyncWindow {
  type Phase = Ready | Syncing | Checked | Failed | Issued
  type Window = Open | Contended | Closing | Closed
  type Offer = Missing | Original | AnotherOpening | Rebuilt
  type Outcome = Returned | Error | Panic
  type Fault = Enforce | SkipSync | TrustFields | Suppress | Race | Retry | Stale
             | Foreign | Lost | IgnoreError | IgnorePanic | Concurrent | AfterSuccess
             | AfterClose | AfterRevoke | IssueClosing | IssueRevoked
             | AfterClosing | Overlap | Expired | FailedReturn | WrongPin
  type State = {
    phase: Phase, window: Window, offered: Offer, outcome: Outcome,
    ownerLive: bool, stepLive: bool, deadlineLive: bool, storageOK: bool,
    rejecting: bool, overlapped: bool, issuedClosing: bool,
    inFlight: int, badStart: bool, badCheck: bool, accepted: bool,
  }
  var s: State
  action init = s' = {
    phase: Ready, window: Open, offered: Missing, outcome: Returned,
    ownerLive: true, stepLive: true, deadlineLive: true, storageOK: false,
    rejecting: false, overlapped: false, issuedClosing: false,
    inFlight: 0, badStart: false, badCheck: false, accepted: false,
  }

  val live = s.ownerLive and s.stepLive and s.deadlineLive
  val busy = s.inFlight > 0 or s.rejecting
  // A failed TryLock precedes the store that announces closure. A new
  // attempt could still win the lock between these two observations.
  val admitting = s.window == Open or s.window == Contended
  val available = admitting and not(busy) and s.phase == Ready
  action begin(matched: bool, fault: Fault): bool = all {
    s.inFlight < 2, not(s.rejecting),
    or {
      available and live and (matched or fault == WrongPin),
      fault == Retry and s.phase == Failed and admitting and live,
      fault == Concurrent and s.phase == Syncing and admitting and live,
      fault == AfterSuccess and s.phase == Issued and admitting and live,
      fault == AfterClosing and s.window == Closing and s.phase == Ready and live,
      fault == AfterClose and s.window == Closed and s.phase == Ready and live,
      fault == AfterRevoke and not(live) and available,
    },
    s' = { ...s, phase: Syncing, inFlight: s.inFlight + 1,
           badStart: s.badStart or not(available and live and matched) },
  }
  // The first failed owner check spends the slot without entering storage.
  // Collapse its lock hold and retirement into one step. It can delay
  // closure, but it cannot issue a token. Assume the check returns.
  // An overlapping offer during that hold can observe contention in
  // Go. Omitting this observation is safe here: both outcomes discard
  // the failed slot and neither can produce Original.
  action failPrecheck = all {
    available, not(live), s' = { ...s, phase: Failed },
  }
  // A wrong pin or spent attempt can hold the lock while refusing a
  // copy. A copy that misses TryLock is just a stutter. After the closing
  // store we elide transient rejections that cannot change the result.
  // Progress assumes these callers release the mutex promptly and cannot
  // starve the closer as it enters Lock and waits for ownership.
  action rejectCopy = all {
    admitting, not(busy), s' = { ...s, rejecting: true },
  }
  action unlockCopy = all { s.rejecting, s' = { ...s, rejecting: false } }

  // Sample the last check, separately from assigning the receipt and
  // unlocking. A failed action or failed loan retirement sets ok=false.
  action postcheck(ok: bool, fault: Fault): bool = {
    val passed = (ok or fault == Suppress) and (live or fault == IssueRevoked)
      and (admitting or fault == IssueClosing)
    all {
      s.phase == Syncing, s.inFlight == 1,
      s' = { ...s, storageOK: ok, inFlight: if (passed) 1 else 0,
        badCheck: s.badCheck or (passed and (not(ok) or not(live) or not(admitting))),
        phase: if (passed) Checked else Failed },
    }
  }
  action issue = all {
    s.phase == Checked, s.inFlight == 1,
    s' = { ...s, phase: Issued, inFlight: 0, issuedClosing: s.window == Closing },
  }
  action finish = any { postcheck(true, Enforce), postcheck(false, Enforce), issue, unlockCopy }
  action revoke = all {
    s.window != Closed, s.ownerLive, s' = { ...s, ownerLive: false },
  }
  action endStep = all {
    s.window != Closed, s.stepLive, s' = { ...s, stepLive: false },
  }
  action expire = all {
    s.window != Closed, s.deadlineLive, s' = { ...s, deadlineLive: false },
  }

  // Snapshot the adapter result and TryLock observation. On contention
  // the closer must join and discard even a previously issued receipt.
  action offer(value: Offer, outcome: Outcome): bool = all {
    s.window == Open, value != Original or s.phase == Issued,
    s' = { ...s, window: if (busy) Contended else Closing,
           offered: value, outcome: outcome, overlapped: busy },
  }
  action leave = {
    nondet value = Set(Missing, Original, AnotherOpening, Rebuilt).oneOf()
    nondet outcome = Set(Returned, Error, Panic).oneOf()
    offer(value, outcome)
  }
  action signal = all { s.window == Contended, s' = { ...s, window: Closing } }
  action join(fault: Fault): bool = {
    val matchReceipt = s.phase == Issued and or {
      s.offered == Original,
      fault == TrustFields and s.offered == Rebuilt,
      fault == Foreign and s.offered == AnotherOpening,
      fault == Lost and s.offered == Missing,
    }
    val callbackOK = s.outcome == Returned or
      (fault == IgnoreError and s.outcome == Error) or
      (fault == IgnorePanic and s.outcome == Panic)
    // Normal storage cleanup may end the step. Its deadline and the
    // original owner, including the receiver session, still apply.
    all {
      s.window == Closing, not(busy) or fault == Race,
      s' = { ...s, window: Closed,
        accepted: callbackOK and (s.ownerLive or fault == Stale)
          and (s.deadlineLive or fault == Expired) and (not(s.overlapped) or fault == Overlap)
          and (matchReceipt or (fault == SkipSync and s.phase == Ready)
            or (fault == FailedReturn and s.phase == Failed)) },
    }
  }
  action close = any { signal, join(Enforce) }
  action step = any {
    begin(true, Enforce), failPrecheck, rejectCopy, finish, revoke, endStep, expire, leave, close, s' = s,
  }

  val authentic = s.accepted implies (s.ownerLive and s.deadlineLive and s.storageOK
    and s.offered == Original and s.outcome == Returned and s.phase == Issued
    and not(s.overlapped) and s.window == Closed)
  val exclusive = s.inFlight <= 1 and not(s.badStart)
    and (s.window == Closed implies not(busy))
    and (s.rejecting implies s.inFlight == 0)
    and ((s.inFlight > 0) == (s.phase == Syncing or s.phase == Checked))
  val validIssue = not(s.badCheck)
    and (s.phase == Issued implies s.storageOK)
    and (s.issuedClosing implies (s.overlapped and not(s.accepted)))
  val safe = authentic and exclusive and validIssue
  action skipped = any { step, join(SkipSync) }
  action failedReturn = any { step, join(FailedReturn) }
  action rebuilt = any { step, join(TrustFields) }
  action substituted = any { step, join(Foreign) }
  action omitted = any { step, join(Lost) }
  action callbackError = any { step, join(IgnoreError) }
  action panicReturn = any { step, join(IgnorePanic) }
  action revoked = any { step, join(Stale) }
  action expired = any { step, join(Expired) }
  action contended = any { step, join(Overlap) }
  action suppressed = any { step, postcheck(false, Suppress) }
  action lateIssue = any { step, postcheck(true, IssueClosing) }
  action staleIssue = any { step, postcheck(true, IssueRevoked) }
  action detached = any { step, join(Race) }
  action retried = any { step, begin(true, Retry) }
  action concurrent = any { step, begin(true, Concurrent) }
  action reissued = any { step, begin(true, AfterSuccess) }
  action closingStart = any { step, begin(true, AfterClosing) }
  action closedStart = any { step, begin(true, AfterClose) }
  action revokedStart = any { step, begin(true, AfterRevoke) }
  action wrongPin = any { step, begin(false, WrongPin) }

  val neverAccepted = not(s.accepted)
  val neverJoined = not(s.overlapped and s.storageOK and s.window == Closed and s.phase == Failed)
  val neverStale = not(s.phase == Issued and s.offered == Original and s.window == Closed and not(s.ownerLive))
  val neverDiscarded = not(s.window == Closed and s.offered == Original and s.overlapped)
  val neverLate = not(s.window == Closed and s.issuedClosing)
  val neverCleaned = not(s.accepted and not(s.stepLive))

  // Assume the closer is scheduled and any outstanding storage call,
  // final check or refusing copy eventually returns. No timeout proof.
  temporal settles = ((s.window == Contended or s.window == Closing) leadsTo (s.window == Closed))
  temporal retires = (weakFair(finish, s) and weakFair(close, s)) implies settles
  temporal noFinishFairness = weakFair(close, s) implies settles
  temporal noJoinFairness = (weakFair(signal, s) and weakFair(finish, s)) implies settles
  temporal noSignalFairness = (weakFair(join(Enforce), s) and weakFair(finish, s)) implies settles
}
