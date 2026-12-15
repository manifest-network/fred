// ENG-2312 / ENG-2315 / ENG-928. A destination ledger. Three independent
// requests of the same shape race for one host. A quote can go stale after
// another booking or a pool conversion. An owned target can outlive every
// process that observed its reservation. All quantities are integral.
//
// Two CPU cores, measured in thirds. A one-core elastic workload costs two
// thirds in this example. A paid two-core workload costs all six thirds.
// RAM, remote disk (including staging overhead) and inodes are never discounted.
module migrationCapacity {
  const FAULT: str
  type Pool = Elastic | Paid
  type Shape = Small | Large | Mixed
  type Pressure = None | LowRAM | LowDisk | LowInodes
  type Phase = New | Quoted | Held | Cleaning | Owned | Done
  type State = {
    pool: Pool,
    shape: Shape,
    pressure: Pressure,
    journal: int -> Phase,
    charged: Set[int],
  }
  var s: State
  pure val requests = Set(1, 2, 3)
  val resident = requests.filter(i => Set(Held, Cleaning, Owned).contains(s.journal.get(i)))
  val eligible = or {
    s.pool == Elastic and s.shape == Small,
    s.pool == Paid and s.shape == Large,
  }

  val cpu = if (s.shape == Small) 2 else 6
  val memory = if (s.shape == Small) 1 else 2
  val disk = if (s.shape == Small) 2 else 3
  val inodes = if (s.shape == Small) 1 else 2
  val availableMemory = if (s.pressure == LowRAM) 2 else 4
  val availableDisk = if (s.pressure == LowDisk) 4 else 6
  val availableInodes = if (s.pressure == LowInodes) 2 else 4

  def accepts(n: int): bool = and {
    n * (if (FAULT == "discountPaid" and s.shape == Large) 3 else cpu) <= 6,
    n * memory <= availableMemory,
    // The local disk delta would credit bytes that are on a different host.
    n * (if (FAULT == "localDelta") disk - 1 else disk) <= availableDisk,
    n * inodes <= availableInodes,
  }

  action init = {
    nondet initial = Set(Elastic, Paid).oneOf()
    nondet request = Set(Small, Large, Mixed).oneOf()
    nondet pressure = Set(None, LowRAM, LowDisk, LowInodes).oneOf()
    s' = {
      pool: initial, shape: request, pressure: pressure,
      journal: Map(1 -> New, 2 -> New, 3 -> New), charged: Set(),
    }
  }

  action quote(i: int): bool = all {
    s.journal.get(i) == New,
    // A mixed request could receive a candidate based on the first service.
    eligible or s.shape == Mixed,
    accepts(s.charged.size() + 1),
    s' = { ...s, journal: s.journal.put(i, Quoted) },
  }

  action convertPool = all {
    resident == Set() or FAULT == "convertOccupied",
    s' = { ...s, pool: if (s.pool == Paid) Elastic else Paid },
  }

  // The ledger, not the router, checks the complete stack under its lock.
  action hold(i: int): bool = all {
    s.journal.get(i) == Quoted,
    eligible or (FAULT == "trustRoute" and s.shape != Mixed)
             or (FAULT == "firstService" and s.shape == Mixed),
    accepts(s.charged.size() + 1) or FAULT == "trustQuote",
    s' = { ...s, journal: s.journal.put(i, Held), charged: s.charged.union(Set(i)) },
  }

  action consume(i: int): bool = all {
    s.journal.get(i) == Held,
    s' = { ...s, journal: s.journal.put(i, Owned) },
  }

  // Abort can also be delivered ahead of a delayed hold. A duplicate
  // after adoption has no right to release the new owner's allocation.
  action abort(i: int): bool = all {
    s.journal.get(i) != Owned or FAULT == "lateRelease",
    val pending = s.journal.get(i) == Held or s.journal.get(i) == Cleaning
    s' = { ...s,
      journal: if (s.journal.get(i) == Owned) s.journal
               else s.journal.put(i, if (pending) Cleaning else Done),
      charged: if (pending and FAULT != "dropDuringCleanup") s.charged
               else s.charged.exclude(Set(i)),
    },
  }

  action reclaimed(i: int): bool = all {
    s.journal.get(i) == Cleaning,
    s' = { ...s, journal: s.journal.put(i, Done), charged: s.charged.exclude(Set(i)) },
  }

  action restart = s' = {
    ...s, charged: if (FAULT == "restoreLiveOnly")
      requests.filter(i => s.journal.get(i) == Owned) else resident,
  }

  action step = {
    nondet i = requests.oneOf()
    any { quote(i), hold(i), consume(i), abort(i), reclaimed(i), convertPool, restart }
  }

  val funded = s.charged == resident
  val isolated = resident == Set() or eligible
  val fits = and {
    resident.size() * cpu <= 6, resident.size() * memory <= availableMemory,
    resident.size() * disk <= availableDisk, resident.size() * inodes <= availableInodes,
  }
  val safe = and { funded, isolated, fits }
  val neverDense = not(s.pool == Elastic and requests.forall(i => s.journal.get(i) == Owned))
  val neverPaid = not(s.pool == Paid and requests.exists(i => s.journal.get(i) == Owned))
}

module ledger {
  import migrationCapacity(FAULT = "none").*
}

module discountPaid {
  import migrationCapacity(FAULT = "discountPaid").*
}

module localDelta {
  import migrationCapacity(FAULT = "localDelta").*
}

module convertOccupied {
  import migrationCapacity(FAULT = "convertOccupied").*
}

module trustRoute {
  import migrationCapacity(FAULT = "trustRoute").*
}

module firstService {
  import migrationCapacity(FAULT = "firstService").*
}

module trustQuote {
  import migrationCapacity(FAULT = "trustQuote").*
}

module lateRelease {
  import migrationCapacity(FAULT = "lateRelease").*
}

module dropDuringCleanup {
  import migrationCapacity(FAULT = "dropDuringCleanup").*
}

module restoreLiveOnly {
  import migrationCapacity(FAULT = "restoreLiveOnly").*
}
