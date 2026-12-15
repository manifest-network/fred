// ENG-2308 / ENG-2311. B has eight disk units and one protected recovery
// allowance for a two-unit target. The ordinary history is full. Cutting
// its count from five to three first marks two units for reaping. They
// remain physical until settlement. A second import can race the first.
//
// The recovery allowance is an entitlement to KEEP already charged data.
// It does not allocate a second copy or borrow ordinary history slots.
module migrationRecovery {
  const FAULT: str
  type History = Five | Reaping | Three
  type Phase = New | Booked | Owned | Written | Ready | Accepted | Protected | Lost
  type State = {
    history: History,
    journal: int -> Phase,
    permits: Set[int],
  }
  var s: State
  pure val moves = Set(1, 2)
  pure def charge(p: Phase): int =
    if (p == New or p == Lost) 0 else if (p == Booked) 3 else 2
  val targets = charge(s.journal.get(1)) + charge(s.journal.get(2))
  val ordinary = if (s.history == Three) 3 else 5
  val counted = if (FAULT == "creditReaping" and s.history == Reaping) 3 else ordinary
  val owed = moves.filter(i => Set(Booked, Owned, Written, Ready, Protected).contains(s.journal.get(i)))

  action init = s' = {
    history: Five, journal: Map(1 -> New, 2 -> New), permits: Set(),
  }

  // A policy change alone cannot remove bytes. This step includes the
  // later eviction pass selecting unprotected ordinary history.
  action reduce = all {
    s.history == Five,
    s' = { ...s, history: Reaping },
  }
  action settle = all {
    s.history == Reaping,
    s' = { ...s, history: Three },
  }

  action reserve(i: int): bool = all {
    s.journal.get(i) == New, s.permits == Set(),
    counted + targets + 3 <= 8,
    s' = { ...s, journal: s.journal.put(i, Booked), permits: Set(i) },
  }

  // Adoption frees temporary space only after cleanup has actually settled.
  action adopt(i: int): bool = all {
    s.journal.get(i) == Booked,
    s' = { ...s, journal: s.journal.put(i, Owned) },
  }
  action write(i: int): bool = all {
    s.journal.get(i) == Owned,
    s' = { ...s, journal: s.journal.put(i, Written) },
  }
  action ready(i: int): bool = all {
    s.journal.get(i) == Written,
    s' = { ...s, journal: s.journal.put(i, Ready),
           permits: if (FAULT == "releaseOnReady") s.permits.exclude(Set(i)) else s.permits },
  }

  // The actor has checked exact ACTIVE + Ready and serialized the transfer
  // to ordinary service against close. A delayed success after failure loses.
  action accept(i: int): bool = all {
    s.journal.get(i) == Ready,
    s' = { ...s, journal: s.journal.put(i, Accepted), permits: s.permits.exclude(Set(i)) },
  }

  // A terminal target, failed start or failure to acknowledge before
  // acceptance must bypass ordinary destroy-on-refusal at a full cap.
  action failActivation(i: int): bool = all {
    Set(Owned, Written, Ready).contains(s.journal.get(i)),
    val keep = s.permits.contains(i) and FAULT != "ordinaryClose"
    s' = { ...s, journal: s.journal.put(i, if (keep) Protected else Lost) },
  }
  action restart = s' = {
    ...s, permits: if (FAULT == "forgetRecovery")
      moves.filter(i => s.journal.get(i) == Booked) else owed,
  }

  action step = {
    nondet i = moves.oneOf()
    any { reduce, settle, reserve(i), adopt(i), write(i), ready(i), accept(i), failActivation(i), restart }
  }

  val physical = ordinary + targets <= 8
  val funded = s.permits == owed and s.permits.size() <= 1
  val survives = moves.forall(i => s.journal.get(i) != Lost)
  val safe = and { physical, funded, survives }
  val neverRecovered = not(moves.exists(i => s.journal.get(i) == Protected))
  val neverBothServed = not(moves.forall(i => s.journal.get(i) == Accepted))
}

module recovery {
  import migrationRecovery(FAULT = "none").*
}

module creditReaping {
  import migrationRecovery(FAULT = "creditReaping").*
}

module releaseOnReady {
  import migrationRecovery(FAULT = "releaseOnReady").*
}

module ordinaryClose {
  import migrationRecovery(FAULT = "ordinaryClose").*
}

module forgetRecovery {
  import migrationRecovery(FAULT = "forgetRecovery").*
}
