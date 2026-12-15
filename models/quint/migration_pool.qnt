// ENG-2315. New placement and existing custody are different decisions.
// The router can retain earlier quotes for both pools. This host must check
// eligibility locally. A drain stops new bookings but leaves their settlement,
// existing recovery and export available. Here a profile is the exact frozen
// SKU class needed by the request. Pricing and stack checks live in the ledger.
module migrationPool {
  type Work = { id: int, paid: bool }
  const requests: Set[Work]
  type Gate = Open | Draining | Unknown
  type State = {
    paidPool: bool,
    profiles: Set[bool],
    gate: Gate,
    lastAdmission: Gate,
    quoted: Set[Work],
    held: Set[Work],
    live: Set[Work],
    retained: Set[Work],
    retired: Set[Work],
  }
  var s: State
  val owed = s.held.union(s.live).union(s.retained)

  action init = s' = {
    paidPool: false, profiles: Set(false, true), gate: Open, lastAdmission: Open,
    quoted: Set(), held: Set(), live: Set(), retained: Set(), retired: Set(),
  }

  action changeGate = {
    nondet gate = Set(Open, Draining, Unknown).oneOf()
    s' = { ...s, gate: gate }
  }
  action quote = {
    nondet w = requests.oneOf()
    all {
      s.gate == Open, w.paid == s.paidPool, s.profiles.contains(w.paid),
      s' = { ...s, quoted: s.quoted.union(Set(w)) },
    }
  }
  action book = {
    nondet w = s.quoted.oneOf()
    all {
      s.gate == Open, w.paid == s.paidPool, s.profiles.contains(w.paid),
      not(owed.contains(w)), not(s.retired.contains(w)),
      s' = { ...s, held: s.held.union(Set(w)), lastAdmission: s.gate },
    }
  }
  action settleBooking = {
    nondet w = s.held.oneOf()
    s' = { ...s, held: s.held.exclude(Set(w)), live: s.live.union(Set(w)) }
  }
  action retain = {
    nondet w = s.live.oneOf()
    s' = { ...s, live: s.live.exclude(Set(w)), retained: s.retained.union(Set(w)) }
  }

  // Only the separate custody protocol can attest retirement. Lack of a
  // listing, a drain or the absence of live instances cannot take this step.
  action retire = {
    nondet w = s.retained.oneOf()
    s' = { ...s, retained: s.retained.exclude(Set(w)), retired: s.retired.union(Set(w)) }
  }
  action convert = all {
    s.gate == Draining, owed == Set(),
    s' = { ...s, paidPool: not(s.paidPool) },
  }
  action removeProfile = {
    nondet tier = s.profiles.oneOf()
    all {
      s.gate == Draining, owed.forall(w => w.paid != tier),
      s' = { ...s, profiles: s.profiles.exclude(Set(tier)) },
    }
  }
  // Reload durable claims before reopening. Old quotes can still arrive.
  action restart = s' = { ...s, gate: Unknown }

  action step = any {
    quote, changeGate, book, settleBooking, retain, retire, convert, removeProfile, restart,
  }

  val isolated = owed.forall(w => w.paid == s.paidPool)
  val recoverable = owed.forall(w => s.profiles.contains(w.paid))
  val authorized = s.lastAdmission == Open
  val noReplay = owed.forall(w => not(s.retired.contains(w)))
  val safe = and { isolated, recoverable, authorized, noReplay }
}

module twoPlans {
  pure val small = { id: 1, paid: false }
  pure val large = { id: 2, paid: true }
  import migrationPool(requests = Set(small, large)).*

  val neverBothQuoted = s.quoted != Set(small, large)
  val neverSwitched = not(s.live.contains(large) and s.retired.contains(small))
  val noSharing = not(owed.contains(large) and owed.contains(small))

  // Quote Small, drain, convert, book Large, then accept the old quote.
  action trustOldQuote = any {
    step,
    all {
      s.gate == Open, s.quoted.contains(small), s.held.contains(large),
      s.profiles.contains(false), not(s.retired.contains(small)),
      s' = { ...s, held: s.held.union(Set(small)) },
    },
  }
  action partialInventory = any {
    step,
    all {
      s.gate == Unknown, s.quoted.contains(small), not(s.paidPool),
      s.profiles.contains(false), not(owed.contains(small)), not(s.retired.contains(small)),
      s' = { ...s, held: s.held.union(Set(small)), lastAdmission: s.gate },
    },
  }
  action replayBooking = any {
    step,
    all {
      s.gate == Open, not(s.paidPool), s.profiles.contains(false),
      s.quoted.contains(small), s.retired.contains(small),
      s' = { ...s, held: s.held.union(Set(small)) },
    },
  }
  action omitHeld = any {
    step,
    all {
      s.gate == Draining, s.live == Set(), s.retained == Set(),
      s' = { ...s, paidPool: not(s.paidPool) },
    },
  }
  action omitRetained = any {
    step,
    all {
      s.gate == Draining, s.live == Set(), s.held == Set(),
      s' = { ...s, paidPool: not(s.paidPool) },
    },
  }
  action forgetProfile = any {
    step,
    all {
      s.gate == Draining, s.live == Set(), s.held == Set(),
      s' = { ...s, profiles: Set() },
    },
  }
}
