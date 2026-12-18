// ENG-2310. The supervisor prepares the two pipes as a unit. Start
// is synchronous and owned by the launcher. After it returns, copies
// can race for pipe cleanup, the only Wait and (on the sender) notice
// publication. Neither reservation says anything about durable drain.
module migrationTeardown {
  type Owner = Cleanup | Relay
  type Outcome = Pending | Failed | Complete
  type State = {
    started: bool, bound: bool, lateBind: bool,
    owners: Set[Owner], done: Set[Owner], waits: int, joined: bool,
    writes: int, abandoned: bool, outcome: Outcome,
  }
  var s: State

  action init = s' = {
    started: false, bound: false, lateBind: false,
    owners: Set(), done: Set(), waits: 0, joined: false,
    writes: 0, abandoned: false, outcome: Pending,
  }

  action start = all {
    not(s.started), s.owners == Set(), s' = { ...s, started: true },
  }
  action bind(stale: bool): bool = all {
    s.started, not(s.bound), s.owners == Set() or stale,
    s' = { ...s, bound: true, lateBind: s.owners != Set() },
  }
  // Reserve under the session mutex before reading mutable process
  // state. Discarding pre-start closes pipes without calling Wait.
  action take(owner: Owner, shared: bool): bool = all {
    owner == Cleanup or s.bound, not(s.owners.contains(owner)),
    s.owners == Set() or shared,
    s' = { ...s, owners: s.owners.union(Set(owner)) },
  }
  action finish(owner: Owner, success: bool, leak: bool): bool = all {
    s.owners.contains(owner), not(s.done.contains(owner)),
    not(success) or owner == Relay,
    s' = { ...s, done: s.done.union(Set(owner)),
           waits: if (s.started and not(leak)) s.waits + 1 else s.waits,
           joined: s.joined or success },
  }

  // A foreign command or scope fails before spending (a stutter).
  // SenderExit copies share one spend. The writer can block after
  // taking it. A bad body, cancellation and a failed write all spend it.
  // Abstract session shutdown and the separate terminal frame guard.
  action publish(fault: str): bool = all {
    s.joined or (fault == "early" and s.owners.contains(Relay)),
    not(s.abandoned) or fault == "abandoned",
    s.writes == 0 or (s.writes == 1 and
      ((fault == "race" and s.outcome == Pending) or (fault == "retry" and s.outcome == Failed))),
    s' = { ...s, writes: s.writes + 1 },
  }
  action abandon(interrupt: bool): bool = all {
    s.joined, not(s.abandoned),
    s.writes == 0 or (interrupt and s.outcome == Pending),
    s' = { ...s, abandoned: true },
  }
  action terminal = {
    nondet result = Set(Failed, Complete).oneOf()
    all {
      s.writes == 1, s.outcome == Pending,
      s' = { ...s, outcome: result },
    }
  }
  action step = any {
    start, bind(false), take(Cleanup,false), take(Relay,false),
    finish(Cleanup,false,false), finish(Relay,false,false), finish(Relay,true,false),
    publish("normal"), abandon(false), terminal, s' = s,
  }

  val noLateBind = not(s.lateBind)
  val oneOwner = s.owners.size() <= 1
  val oneWait = s.waits <= 1
  val reaped = (s.done != Set() and s.started) implies s.waits == 1
  val afterJoin = s.writes > 0 implies s.joined
  val oneWrite = s.writes <= 1
  val uninterrupted = s.abandoned implies s.writes == 0
  val safe = and { noLateBind, oneOwner, oneWait, reaped, afterJoin, oneWrite, uninterrupted }

  action bindAfterTake = any { step, bind(true) }
  action sharedWait = any { step, take(Cleanup,true) }
  action loseChild = any { step, finish(Cleanup,false,true) }
  action loseRelayChild = any { step, finish(Relay,false,true) }
  action raceWrite = any { step, publish("race") }
  action retryFailed = any { step, publish("retry") }
  action writeBeforeWait = any { step, publish("early") }
  action writeAfterClose = any { step, publish("abandoned") }
  action closeDuringWrite = any { step, abandon(true) }
  val noCleanupBeforeBind = not(s.started and not(s.bound) and s.done.contains(Cleanup))
  val noAbandon = not(s.abandoned)
  val noFailedWrite = s.outcome != Failed
  val noPublication = s.outcome != Complete
}
