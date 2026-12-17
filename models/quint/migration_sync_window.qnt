// ENG-2313. One completed comparison and its single receiver callback.
// Copies share an opening. Only the exact token issued on successful
// storage return can leave that opening. Drain and durable progress
// are later operations. See migration_durable_receipt for XFS effects.
module migrationSyncWindow {
  type Phase = Ready | Syncing | Failed | Issued
  type Window = Open | Closing | Closed
  type Offer = Missing | Original | AnotherOpening | Rebuilt
  type Outcome = Returned | Error | Panic
  type Fault = Enforce | SkipSync | TrustFields | Suppress | Race | Retry | Stale
             | Foreign | Lost | IgnoreError | IgnorePanic | Concurrent | AfterSuccess
             | AfterClose | AfterRevoke | IssueClosing | IssueRevoked
  type State = {
    phase: Phase, window: Window, offered: Offer,
    outcome: Outcome, live: bool, storageOK: bool, overlapped: bool,
    inFlight: int, badStart: bool, badIssue: bool,
    accepted: bool, releasedBusy: bool,
  }
  var s: State
  action init = s' = {
    phase: Ready, window: Open, offered: Missing, live: true,
    outcome: Returned, storageOK: false, overlapped: false,
    inFlight: 0, badStart: false, badIssue: false,
    accepted: false, releasedBusy: false,
  }

  // Admission to the storage action follows the first live check.
  // A second copy cannot start another action or erase a prior result.
  val eligible = s.window == Open and s.live and s.phase == Ready
  action refuseCopy = all { not(eligible), s' = s }
  action begin(fault: Fault): bool = all {
    s.inFlight < 2,
    or {
      eligible,
      fault == Retry and s.phase == Failed and s.window == Open and s.live,
      fault == Concurrent and s.phase == Syncing and s.window == Open and s.live,
      fault == AfterSuccess and s.phase == Issued and s.window == Open and s.live,
      fault == AfterClose and s.window != Open and s.phase == Ready and s.live,
      fault == AfterRevoke and not(s.live) and s.window == Open and s.phase == Ready,
    },
    s' = { ...s, phase: Syncing, inFlight: s.inFlight + 1,
           badStart: s.badStart or s.phase != Ready or s.window != Open or not(s.live) },
  }
  action complete(ok: bool, fault: Fault): bool = {
    val issue = (ok or fault == Suppress) and (s.live or fault == IssueRevoked)
      and (s.window == Open or fault == IssueClosing)
    all {
      s.phase == Syncing, s.inFlight == 1,
      s' = { ...s, storageOK: ok, inFlight: 0,
        badIssue: s.badIssue or (issue and (not(ok) or not(s.live) or s.window != Open)),
        phase: if (issue) Issued else Failed },
    }
  }
  action finish = any { complete(true, Enforce), complete(false, Enforce) }
  action revoke = all {
    s.window != Closed, s.live,
    s' = { ...s, live: false },
  }

  // Snapshot the result when the adapter returns. A token from another
  // opening or a new pointer to equal fields cannot name this issuance.
  action offer(value: Offer, outcome: Outcome): bool = all {
    s.window == Open,
    value != Original or s.phase == Issued,
    s' = { ...s, window: Closing, offered: value, outcome: outcome, overlapped: s.inFlight > 0 },
  }
  action leave = {
    nondet value = Set(Missing, Original, AnotherOpening, Rebuilt).oneOf()
    nondet outcome = Set(Returned, Error, Panic).oneOf()
    offer(value, outcome)
  }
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
    all {
      s.window == Closing, s.inFlight == 0 or fault == Race,
      s' = { ...s, window: Closed, releasedBusy: s.inFlight > 0,
        accepted: callbackOK and (s.live or fault == Stale) and
          (matchReceipt or (fault == SkipSync and s.phase == Ready)) },
    }
  }
  action step = any {
    begin(Enforce), refuseCopy, finish, revoke, leave, join(Enforce), s' = s,
  }

  val authentic = s.accepted implies (s.live and s.storageOK and s.offered == Original
    and s.outcome == Returned and s.phase == Issued and not(s.overlapped) and s.window == Closed)
  val exclusive = s.inFlight <= 1 and not(s.badStart or s.releasedBusy)
  val validIssue = not(s.badIssue)
  val safe = authentic and exclusive and validIssue
  action skipped = any { step, join(SkipSync) }
  action rebuilt = any { step, join(TrustFields) }
  action substituted = any { step, join(Foreign) }
  action omitted = any { step, join(Lost) }
  action callbackError = any { step, join(IgnoreError) }
  action panicReturn = any { step, join(IgnorePanic) }
  action revoked = any { step, join(Stale) }
  action suppressed = any { step, complete(false, Suppress) }
  action lateIssue = any { step, complete(true, IssueClosing) }
  action staleIssue = any { step, complete(true, IssueRevoked) }
  action detached = any { step, join(Race) }
  action retried = any { step, begin(Retry) }
  action concurrent = any { step, begin(Concurrent) }
  action reissued = any { step, begin(AfterSuccess) }
  action closedStart = any { step, begin(AfterClose) }
  action revokedStart = any { step, begin(AfterRevoke) }

  val neverAccepted = not(s.accepted)
  val neverJoined = not(s.overlapped and s.storageOK and s.window == Closed and s.phase == Failed)
  val neverStale = not(s.phase == Issued and s.offered == Original and s.window == Closed and not(s.live))
  temporal retires = (weakFair(finish, s) and weakFair(join(Enforce), s))
    implies ((s.window == Closing) leadsTo (s.window == Closed))
  temporal noFinishFairness = weakFair(join(Enforce), s)
    implies ((s.window == Closing) leadsTo (s.window == Closed))
  temporal noJoinFairness = weakFair(finish, s)
    implies ((s.window == Closing) leadsTo (s.window == Closed))
}
