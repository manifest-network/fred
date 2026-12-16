// ENG-2310. Refines one epoch of migration_stream with two different
// TLS connections for the very same grant. The endpoint that wins the
// local admission race need not be the connection chosen on the other
// host. A readiness message can be delayed or lost independently.
module migrationPair {
  type Role = Sender | Receiver
  pure val both = Set(Sender, Receiver)
  type State = {
    chosen: Role -> int,
    // Validity is local. Neither endpoint can observe an instantaneous
    // remote disconnection or restart. The durable hold survives both.
    valid: Set[Role],
    request: int, response: int,
    paired: Set[Role], started: Set[Role],
    duplicate: bool, invalid: bool,
  }
  var s: State
  action init = s' = {
    chosen: Map(Sender -> 0, Receiver -> 0), valid: both,
    request: 0, response: 0, paired: Set(), started: Set(),
    duplicate: false, invalid: false,
  }

  // 0 means no admission. 1 and 2 identify different authenticated TLS
  // exporters even when the grants, identities and trust roots coincide.
  action admit = {
    nondet role = both.oneOf()
    nondet channel = Set(1, 2).oneOf()
    all {
      s.valid.contains(role), s.chosen.get(role) == 0,
      s' = { ...s, chosen: s.chosen.set(role, channel) },
    }
  }
  action lose = {
    nondet role = both.oneOf()
    s' = { ...s, valid: s.valid.exclude(Set(role)) }
  }
  action ask = all {
    s.chosen.get(Receiver) > 0, s.valid.contains(Receiver), s.request == 0,
    s' = { ...s, request: s.chosen.get(Receiver) },
  }
  // Acknowledging attests that the sender admitted on this connection.
  // It cannot imply the receiver got the reply or either worker started.
  action acknowledge(matchChannel: bool): bool = all {
    s.chosen.get(Sender) > 0, s.valid.contains(Sender),
    s.response == 0, s.request > 0,
    matchChannel implies s.request == s.chosen.get(Sender),
    s' = { ...s, response: s.chosen.get(Sender), paired: s.paired.union(Set(Sender)) },
  }
  action accept(checkDirection: bool): bool = all {
    s.request > 0, s.valid.contains(Receiver),
    s.response == s.request or not(checkDirection),
    s' = { ...s, paired: s.paired.union(Set(Receiver)) },
  }
  action launch(fault: str): bool = {
    nondet role = both.oneOf()
    all {
      s.chosen.get(role) > 0,
      s.paired.contains(role) or fault == "unpaired",
      s.valid.contains(role) or fault == "expired",
      not(s.started.contains(role)) or fault == "copy",
      s' = { ...s, started: s.started.union(Set(role)),
             duplicate: s.duplicate or s.started.contains(role),
             invalid: s.invalid or not(s.valid.contains(role)) or not(s.paired.contains(role)) },
    }
  }
  action step = any { admit, lose, ask, acknowledge(true), accept(true), launch("none") }

  val connected = s.chosen.get(Sender) == s.chosen.get(Receiver) and s.chosen.get(Sender) > 0
  val matched = s.paired != Set() implies connected
  val answered = s.paired.contains(Receiver) implies and {
    s.request > 0, s.request == s.response, s.paired.contains(Sender),
  }
  val authorized = not(s.invalid)
  val once = not(s.duplicate)
  val safe = and { matched, answered, authorized, once }
  val noSplit = s.chosen.get(Sender) == 0 or s.chosen.get(Receiver) == 0 or connected
  val noPair = s.started != both
  val noLostReply = not(s.started == Set(Sender) and not(s.valid.contains(Receiver))
                         and not(s.paired.contains(Receiver)))

  action sameGrantOnly = any { step, acknowledge(false) }
  action reflectRequest = any { step, accept(false) }
  action beforeReady = any { step, launch("unpaired") }
  action afterExpiry = any { step, launch("expired") }
  action reuse = any { step, launch("copy") }
}
