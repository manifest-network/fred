// ENG-2312. Refine one booking in migration_capacity. The durable row,
// pool projection and signed request have different lifetimes. A commit
// failure can lose the answer after the write reached disk. Until restart
// the owner must shut admission to ordinary requests too.
module migrationBooking {
  type Phase = Absent | Booked | Staging | Cleaning | Aborted
  type State = {
    phase: Phase, frozen: int, charged: int, local: int,
    profile: int, quoted: int, open: bool, restarted: bool, touched: bool,
  }
  var s: State

  pure val capacity = 2
  val resident = Set(Booked, Staging, Cleaning).contains(s.phase)
  val obligation = if (resident) s.frozen else 0

  action init = s' = {
    phase: Absent, frozen: 0, charged: 0, local: 0,
    profile: 2, quoted: 0, open: true, restarted: false, touched: false,
  }

  action quote = all {
    s.open, s.phase == Absent, s.quoted == 0, s.local + s.profile <= capacity,
    s' = { ...s, quoted: s.profile },
  }
  val current = and { s.open, s.phase == Absent, s.quoted == s.profile }
  action book = all {
    current, s.local + s.profile <= capacity,
    nondet lost = Set(true, false).oneOf()
    s' = { ...s, phase: Booked, frozen: s.profile,
           open: not(lost), charged: if (lost) 0 else s.profile },
  }
  action stage = all {
    s.open, s.phase == Booked, s' = { ...s, phase: Staging, touched: true },
  }
  // Abort before delivery persists a tombstone. After the first possible
  // staging write it cannot release anything until cleanup is proven.
  action abort = all {
    s.open, s.phase != Aborted,
    nondet lost = Set(true, false).oneOf()
    s' = { ...s, phase: if (s.touched) Cleaning else Aborted,
           open: not(lost), charged: if (s.touched or lost) s.charged else 0 },
  }
  action cleaned = all {
    s.open, s.phase == Cleaning, s' = { ...s, phase: Aborted, touched: false, charged: 0 },
  }
  action provision = all {
    s.open, s.local + s.charged < capacity, s' = { ...s, local: s.local + 1 },
  }
  action releaseLocal = all { s.open, s.local > 0, s' = { ...s, local: s.local - 1 } }
  action restart = {
    nondet newPrice = Set(1, 2).oneOf()
    s' = { ...s, charged: obligation, profile: newPrice, open: true, restarted: true }
  }
  action step = any { quote, book, stage, abort, cleaned, provision, releaseLocal, restart }

  val exact = s.open implies s.charged == obligation
  val currentQuote = resident implies s.quoted == s.frozen
  val paid = s.local + obligation <= capacity
  val protected = s.touched implies resident
  val safe = and { exact, currentQuote, paid, protected }
  val neverRepriced = not(s.restarted and resident and s.profile != s.frozen and s.open)
  val neverShared = not(s.local == 1 and s.phase == Cleaning and s.open)

  action admitOnUnknown = any { step, all { not(s.open), s' = { ...s, open: true } } }
  action liveOnlyReset = any { step, all { s.open, s' = { ...s, charged: 0 } } }
  action reprice = any { step, all { resident, s' = { ...s, open: true, charged: s.profile } } }
  action useOldQuote = any {
    step,
    all {
      s.open, s.phase == Absent, s.quoted > 0, s.local + s.profile <= capacity,
      s' = { ...s, phase: Booked, frozen: s.profile, charged: s.profile },
    },
  }
  action skipTenantGate = any {
    step, all { s.open, s.local < capacity, s' = { ...s, local: s.local + 1 } },
  }
  action earlyRefund = any {
    step, all { s.phase == Staging, s' = { ...s, phase: Aborted, charged: 0 } },
  }
}
