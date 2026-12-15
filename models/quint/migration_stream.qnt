// ENG-2310. One protected set, two roles and up to two independent
// transfer attempts. A grant is signed for one role, exact connection
// peer, layout, volume and epoch. A request at the other endpoint can
// arrive after a disconnect, supervisor restart or cancellation.
module migrationStream {
  type Role = Export | Import
  type State = {
    epoch: int, spent: Set[Role], starts: Set[Role],
    // The supervisor may lose both the process handle and its reply.
    worker: Set[Role], tracked: Set[Role], expired: bool,
    revoked: bool, released: bool, connected: bool,
    // Violations at launch stay visible after the processes exit.
    repeated: bool, invalid: bool, advanced: bool,
  }
  var s: State
  pure val both = Set(Export, Import)
  action init = {
    s' = { epoch: 1, spent: Set(), starts: Set(), worker: Set(), tracked: Set(),
           expired: false, revoked: false, released: false, connected: false,
           repeated: false, invalid: false, advanced: false }
  }

  // Cryptographic and resource checks are abstract. A successful session
  // confirms peer identities and matching transfer digests on both sides.
  // It confers no independent permission to start a worker.
  action connect = all {
    not(s.revoked), not(s.expired), s' = { ...s, connected: true },
  }
  action disconnect = s' = { ...s, connected: false }
  action expire = s' = { ...s, expired: true }
  action revoke = s' = { ...s, revoked: true }
  action restart = s' = { ...s, tracked: Set(), connected: false }

  // Each host serializes the last check, durable consumption and launch
  // admission. Treat an ambiguous launch as a surviving process until an
  // independent drain establishes absence. No receipt can launch again.
  action start(fault: str): bool = {
    nondet role = both.oneOf()
    nondet epoch = Set(1, s.epoch).oneOf()
    nondet exact = Set(true, false).oneOf()
    all {
      not(s.worker.contains(role)), not(s.released),
      not(s.spent.contains(role)) or fault == "replay",
      s.connected or fault == "noPeer",
      exact or fault == "wrongScope",
      not(s.expired) or fault == "oldTime",
      not(s.revoked) or fault == "oldOwner",
      epoch == s.epoch or fault == "oldEpoch",
      s' = { ...s, spent: s.spent.union(Set(role)), starts: s.starts.union(Set(role)),
             worker: s.worker.union(Set(role)), tracked: s.tracked.union(Set(role)),
             repeated: s.repeated or s.starts.contains(role),
             invalid: s.invalid or not(s.connected) or not(exact) or s.expired or
                      s.revoked or epoch != s.epoch },
    }
  }
  action drain = {
    nondet role = both.oneOf()
    all {
      s.worker.contains(role),
      s' = { ...s, worker: s.worker.exclude(Set(role)), tracked: s.tracked.exclude(Set(role)) },
    }
  }
  action nextAttempt(check: bool): bool = all {
    s.epoch == 1, not(s.revoked), if (check) s.worker == Set() else s.tracked == Set(),
    s' = { ...s, epoch: 2, spent: Set(), starts: Set(), expired: false, connected: false,
           advanced: s.worker != Set() },
  }
  action refund(check: bool): bool = all {
    s.revoked, if (check) s.worker == Set() else s.tracked == Set(),
    s' = { ...s, released: true },
  }
  action step = any {
    connect, disconnect, expire, revoke, restart, start("none"), drain,
    nextAttempt(true), refund(true),
  }
  val once = not(s.repeated)
  val authorized = not(s.invalid)
  val quiet = not(s.advanced) and (s.released implies s.worker == Set())
  val safe = and { once, authorized, quiet, s.tracked.subseteq(s.worker) }
  val neverBoth = s.worker != both
  val neverSecond = not(s.epoch == 2 and s.starts == both)
  val neverReleased = not(s.released and s.starts == both)
  action replay = any { step, start("replay") }
  action forgetOnRestart = any { step, s' = { ...s, tracked: Set(), spent: Set(), connected: false } }
  action skipPeer = any { step, start("noPeer") }
  action skipScope = any { step, start("wrongScope") }
  action skipExpiry = any { step, start("oldTime") }
  action skipRevocation = any { step, start("oldOwner") }
  action skipEpoch = any { step, start("oldEpoch") }
  action retryEarly = any { step, nextAttempt(false) }
  action refundEarly = any { step, refund(false) }
}
