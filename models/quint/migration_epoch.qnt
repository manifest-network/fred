// ENG-2310. Refines migration_stream.nextAttempt and refund.
// Each host can receive a previously issued grant after the other host
// has already stopped. The provider may receive a reply from a prior
// attempt, or lose all its replies and query the durable fences again.
module migrationEpoch {
  type Role = Export | Import
  pure val both = Set(Export, Import)
  type State = {
    issued: int, floor: Role -> int,
    busy: Set[Role], live: Set[Role], ack: Set[Role],
    started: Set[(Role, int)], stale: bool,
    dirty: bool, discarded: bool, refunded: bool,
  }
  var s: State

  action init = {
    s' = { issued: 1, floor: Map(Export -> 0, Import -> 0),
           busy: Set(), live: Set(), ack: Set(), started: Set(), stale: false,
           dirty: false, discarded: false, refunded: false }
  }

  // grant and retire can arrive in either order on either host.
  // Exact scope, trusted peer and valid signature are assumed here.
  action deliver(check: bool): bool = {
    nondet role = both.oneOf()
    nondet e = Set(1, s.issued).oneOf()
    all {
      not(s.busy.contains(role)), check implies e == s.floor.get(role) + 1,
      s' = { ...s, busy: s.busy.union(Set(role)), live: s.live.union(Set(role)),
             dirty: s.dirty or role == Import, started: s.started.union(Set((role, e))),
             stale: s.stale or e != s.issued or s.started.contains((role, e)) or
                    s.ack.contains(role) or s.refunded or s.discarded },
    }
  }

  // Worker absence is an independent fact. A durable busy marker still
  // blocks a second launch even after an exit with no observed result.
  action exitWorker = {
    nondet role = both.oneOf()
    s' = { ...s, live: s.live.exclude(Set(role)) }
  }
  // A retirement can also be an old command from the prior attempt.
  // Only the next contiguous epoch can change a local fence. Replaying
  // the latest one can recover its reply without disturbing a new worker.
  action retire(check: bool, fenceUnused: bool, allowStale: bool): bool = {
    nondet role = both.oneOf()
    nondet e = Set(1, s.issued).oneOf()
    val contiguous = e == s.floor.get(role) + 1
    val change = contiguous or allowStale
    all {
      e <= s.floor.get(role) or contiguous,
      (change and check) implies not(s.live.contains(role)),
      s' = { ...s, busy: if (change) s.busy.exclude(Set(role)) else s.busy,
             ack: if (e == s.issued) s.ack.union(Set(role)) else s.ack,
             floor: if (change and (fenceUnused or s.busy.contains(role)))
                    s.floor.set(role, e) else s.floor },
    }
  }
  action restart = s' = { ...s, ack: Set() }
  action retry(check: bool): bool = all {
    s.issued == 1, not(s.refunded), not(s.discarded),
    if (check) s.ack == both else s.ack.size() > 0,
    s' = { ...s, issued: 2, ack: Set() },
  }
  action discard = all {
    s.ack == both, s.dirty, s' = { ...s, dirty: false, discarded: true },
  }
  action refund(check: bool): bool = all {
    s.ack == both, check implies not(s.dirty), s' = { ...s, refunded: true },
  }
  action step = any {
    deliver(true), exitWorker, retire(true, true, false), restart,
    retry(true), discard, refund(true),
  }

  val once = not(s.stale)
  val quiet = s.live.subseteq(s.busy) and s.busy.intersect(s.ack) == Set()
  val advanced = both.forall(r => s.floor.get(r) >= s.issued - 1)
  val confirmed = s.ack.forall(r => s.floor.get(r) == s.issued)
  val reclaimed = (s.discarded or s.refunded) implies and {
    not(s.dirty), s.busy == Set(), both.forall(r => s.floor.get(r) == s.issued),
  }
  val safe = and { once, quiet, advanced, confirmed, reclaimed }
  val neverReclaimed = not(s.discarded and s.refunded and s.started.size() == 4)
  val neverRetriedUnseen = not(s.issued == 2 and s.started == Set())

  action forgetUnused = any { step, retire(true, false, false) }
  action oldReply = {
    nondet role = both.oneOf()
    any { step, all { s.issued == 2, s' = { ...s, ack: s.ack.union(Set(role)) } } }
  }
  action replay = any { step, deliver(false) }
  action inferExit = any { step, retire(false, true, false) }
  action staleRetire = any { step, retire(true, true, true) }
  action onePeer = any { step, retry(false) }
  action earlyRefund = any { step, refund(false) }
  action forgetBusy = any { step, s' = { ...s, busy: Set(), ack: Set() } }
}
