// ENG-2313. One completed comparison and its single receiver callback.
// Copies share an opening. Only the exact token issued on successful
// storage return can leave that opening. Drain and durable progress
// are later operations. See migration_durable_receipt for XFS effects.
module migrationSyncWindow {
  type Phase = Ready | Syncing | Failed | Issued
  type Window = Open | Closing | Closed
  type Offer = Missing | Original | AnotherOpening | Rebuilt
  type Fault = Enforce | SkipSync | TrustFields | Suppress | Race | Retry | Stale
  type State = {
    phase: Phase, window: Window, offered: Offer,
    live: bool, storageOK: bool, overlapped: bool, repeated: bool,
    accepted: bool, releasedBusy: bool,
  }
  var s: State
  action init = s' = {
    phase: Ready, window: Open, offered: Missing, live: true,
    storageOK: false, overlapped: false, repeated: false,
    accepted: false, releasedBusy: false,
  }

  // The first matching call spends the opportunity, including on error.
  action begin(fault: Fault): bool = all {
    s.window == Open, s.live,
    s.phase == Ready or (s.phase == Failed and fault == Retry),
    s' = { ...s, phase: Syncing, repeated: s.phase != Ready },
  }
  action complete(ok: bool, fault: Fault): bool = all {
    s.phase == Syncing,
    s' = { ...s, storageOK: ok,
      phase: if ((ok or fault == Suppress) and s.live and s.window == Open) Issued else Failed },
  }
  action finish = any { complete(true, Enforce), complete(false, Enforce) }
  action revoke = all {
    s.window != Closed, s.live,
    s' = { ...s, live: false },
  }

  // Snapshot the result when the adapter returns. A token from another
  // opening or a new pointer to equal fields cannot name this issuance.
  action offer(value: Offer): bool = all {
    s.window == Open,
    value != Original or s.phase == Issued,
    s' = { ...s, window: Closing, offered: value, overlapped: s.phase == Syncing },
  }
  action leave = {
    nondet value = Set(Missing, Original, AnotherOpening, Rebuilt).oneOf()
    offer(value)
  }
  action join(fault: Fault): bool = {
    val matchReceipt = s.phase == Issued and
      (s.offered == Original or (fault == TrustFields and s.offered == Rebuilt))
    all {
      s.window == Closing, s.phase != Syncing or fault == Race,
      s' = { ...s, window: Closed, releasedBusy: s.phase == Syncing,
        accepted: (s.live or fault == Stale) and
          (matchReceipt or (fault == SkipSync and s.phase == Ready)) },
    }
  }
  action step = any {
    begin(Enforce), finish, revoke, leave, join(Enforce), s' = s,
  }

  val authentic = s.accepted implies (s.live and s.storageOK and s.offered == Original
    and s.phase == Issued and not(s.overlapped) and s.window == Closed)
  val exclusive = not(s.repeated or s.releasedBusy)
  val safe = authentic and exclusive
  action skipped = any { step, join(SkipSync) }
  action rebuilt = any { step, join(TrustFields) }
  action suppressed = any { step, complete(false, Suppress) }
  action detached = any { step, join(Race) }
  action retried = any { step, begin(Retry) }
  action revoked = any { step, join(Stale) }

  val neverAccepted = not(s.accepted)
  val neverJoined = not(s.overlapped and s.window == Closed and s.phase == Failed)
  val neverStale = not(s.phase == Issued and s.offered == Original and s.window == Closed and not(s.live))
  temporal retires = (weakFair(finish, s) and weakFair(join(Enforce), s))
    implies ((s.window == Closing) leadsTo (s.window == Closed))
  temporal noJoin = weakFair(join(Enforce), s)
    implies ((s.window == Closing) leadsTo (s.window == Closed))
}
