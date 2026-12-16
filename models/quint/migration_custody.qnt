// ENG-2312. Refine the handoff from migration_close into migration_source.
// Start after the first protected record. The callback journal owns the
// permanent receipt and the original recovery allowance. The retention
// journal owns the mutable request and row. One original and two successive
// requests exercise the same lease at three distinct generations.
module migrationCustody {
  type Row = Sealing | Held | Recovery
  type State = {
    closed: bool, armed: bool, row: Row, owner: int, canceled: int,
    // The origin and charge stay fixed while ownership advances.
    origin: int, charges: int, observed: int, predecessor: int,
    // A reply may survive cancellation, lease reuse or process restart.
    pin: int, revoked: bool, readBy: int,
  }
  var s: State
  action init = all {
    nondet armed = Set(false, true).oneOf()
    s' = { closed: false, armed: armed, row: Sealing, owner: 1, canceled: 0,
           origin: 1, charges: 1, observed: 0, predecessor: 0,
           pin: 0, revoked: false, readBy: 0 },
  }

  action receipt = all {
    not(s.closed), s' = { ...s, closed: true },
  }
  action bind(requireClosed: bool, requireArm: bool, checkCancel: bool): bool = all {
    s.row == Sealing, not(requireClosed) or s.closed,
    not(requireArm) or s.armed, not(checkCancel) or s.canceled == 0,
    s' = { ...s, row: Held, pin: 1, revoked: false },
  }
  // During close only the cancellation intent is durable. A replay after
  // settlement can finish the abort. An abort after settlement advances
  // the protected row atomically and never reopens ordinary retention.
  action cancel(keep: bool): bool = all {
    s' = { ...s, canceled: s.owner, row: if (s.closed) Recovery else s.row,
           charges: if (keep) s.charges else 0 },
  }
  action observe = all {
    s.row == Recovery, s' = { ...s, observed: s.owner },
  }
  action take(check: bool, inherit: bool): bool = all {
    s.row == Recovery, s.owner < 3, s.observed > 0,
    not(check) or s.observed == s.owner,
    s' = { ...s, owner: s.owner + 1, predecessor: s.observed, row: Held,
           origin: if (inherit) s.origin else s.owner + 1,
           charges: if (inherit) s.charges else s.charges + 1 },
  }
  // A lost or expired reply can be replaced only for the current holder.
  action reply = all {
    s.row == Held, s' = { ...s, pin: s.owner, revoked: false },
  }
  action restart = all {
    s.pin > 0, s' = { ...s, revoked: true },
  }
  action inspect(checkIssuer: bool, checkFence: bool): bool = all {
    s.pin > 0, s.row == Held, not(checkIssuer) or not(s.revoked),
    not(checkFence) or s.pin == s.owner,
    s' = { ...s, readBy: s.pin },
  }
  // End a trace at the row read. A detached observation cannot authorize
  // later filesystem work. Worker admission must repeat these checks.
  action step = any {
    all {
      s.readBy == 0,
      any { receipt, bind(true, true, true), cancel(true), observe, take(true, true),
            reply, restart, inspect(true, true) },
    },
    all { s.readBy > 0, s' = s },
  }

  val terminal = s.row != Sealing implies s.closed
  val authorized = (s.owner == 1 and s.row == Held) implies s.armed
  val irreversible = s.row == Held implies s.canceled < s.owner
  val exact = s.predecessor == s.owner - 1
  val funded = s.origin == 1 and s.charges == 1
  val current = s.readBy > 0 implies and {
    s.readBy == s.owner, s.row == Held, not(s.revoked),
  }
  val safe = and { terminal, authorized, irreversible, exact, funded, current }
  val neverOriginal = s.readBy != 1
  val neverReclaimed = s.readBy != 3
  val neverStale = not(s.row == Held and s.pin > 0 and s.pin < s.owner)
  val neverExpiry = not(not(s.armed) and s.readBy == 2)

  action earlyBind = any { step, all { s.readBy == 0, bind(false, true, true) } }
  action noIntent = any { step, all { s.readBy == 0, bind(true, false, true) } }
  action forgetAbort = any { step, all { s.readBy == 0, bind(true, true, false) } }
  action oldObservation = any { step, all { s.readBy == 0, take(false, true) } }
  action oldIssuer = any { step, all { s.readBy == 0, inspect(false, true) } }
  action oldFence = any { step, all { s.readBy == 0, inspect(true, false) } }
  action creditOnAbort = any {
    step, all { s.readBy == 0, s.closed, cancel(false) },
  }
  action reprice = any {
    step, all { s.readBy == 0, take(true, false) },
  }
}
