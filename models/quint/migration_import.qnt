// ENG-2308 / ENG-2310 / ENG-2313. Refines verifyCopy and adoption in
// cross_node_restore. A partial file, omitted path, bad metadata or failed
// quota check all mean that the instance is absent from "exact". A transfer
// process may outlive the backend process that started it.
module migrationImport {
  const FAULT: str

  type Phase = Receiving | Draining | Inspecting | Sealed | Adopting | Published | Aborting | Reclaimed
  type State = {
    phase: Phase,
    epoch: int,           // durable grant generation, one retry
    worker: int,          // 0 = no process, otherwise its grant generation
    tracked: bool,        // supervisor memory
    exact: Set[int],      // whole instances matching the stopped snapshot
    synced: Set[int],     // content and directory entries durable
    checked: Set[int],    // verification since entering the drained phase
    adopted: Set[int],    // durable local adoption progress
  }
  var s: State
  pure val instances = Set(1, 2)
  val sealed = Set(Sealed, Adopting, Published).contains(s.phase)
  val drained = if (FAULT == "trustMemory") not(s.tracked) else s.worker == 0

  action init = s' = {
    phase: Receiving, epoch: 1, worker: 0, tracked: false,
    exact: Set(), synced: Set(), checked: Set(), adopted: Set(),
  }

  // A receiver for this peer, set and role, with either the current grant
  // or a delayed grant from epoch 1. Revocation and launch serialize.
  action launch = {
    nondet grant = Set(1, s.epoch).oneOf()
    all {
      s.phase == Receiving, s.worker == 0,
      grant == s.epoch or FAULT == "staleGrant",
      s' = { ...s, worker: grant, tracked: true },
    }
  }

  // An already admitted process can still modify the set after revocation.
  // It may stop after a partial write or disconnect after a complete write.
  action write = {
    nondet i = instances.oneOf()
    nondet complete = Set(true, false).oneOf()
    all {
      s.worker != 0,
      s' = { ...s,
        exact: if (complete) s.exact.union(Set(i)) else s.exact.exclude(Set(i)),
        synced: s.synced.exclude(Set(i)),
      },
    }
  }
  action exitWorker = all {
    s.worker != 0,
    s' = { ...s, worker: 0, tracked: false },
  }
  action revoke = all {
    s.phase == Receiving,
    s' = { ...s, phase: Draining },
  }
  action inspect = all {
    s.phase == Draining, drained,
    s' = { ...s, phase: Inspecting },
  }
  action retry = all {
    s.phase == Inspecting, s.epoch == 1, drained,
    s' = { ...s, phase: Receiving, epoch: 2, checked: Set() },
  }
  action verifyOne = {
    nondet i = instances.oneOf()
    all {
      s.phase == Inspecting, s.exact.contains(i),
      s' = { ...s, checked: s.checked.union(Set(i)) },
    }
  }
  action syncOne = {
    nondet i = instances.oneOf()
    all {
      s.phase == Inspecting, s.checked.contains(i),
      s' = { ...s, synced: s.synced.union(Set(i)) },
    }
  }
  action seal = all {
    s.phase == Inspecting,
    if (FAULT == "firstVolume") s.synced.contains(1) and s.checked.contains(1)
    else s.checked == instances and (FAULT == "noSync" or s.synced == instances),
    s' = { ...s, phase: Sealed },
  }

  // The ownership model supplies mutually exclusive abort and commit.
  action commit = all {
    s.phase == Sealed,
    s' = { ...s, phase: Adopting },
  }
  action adoptOne = {
    nondet i = instances.oneOf()
    all {
      s.phase == Adopting,
      s' = { ...s, adopted: s.adopted.union(Set(i)) },
    }
  }
  action publish = all {
    s.phase == Adopting,
    s.adopted == instances or (FAULT == "partialPublish" and s.adopted.contains(1)),
    s' = { ...s, phase: Published },
  }
  action abort = all {
    Set(Receiving, Draining, Inspecting, Sealed).contains(s.phase),
    s' = { ...s, phase: Aborting },
  }
  action discard = all {
    s.phase == Aborting, drained or FAULT == "reclaimEarly",
    s' = { ...s, phase: Reclaimed, exact: Set(), synced: Set(), checked: Set() },
  }

  // A supervisor restart loses its worker handle. A host crash also kills
  // the worker and can lose every unsynced instance. Neither permits an
  // import to infer verification from the presence of files.
  action restart = s' = { ...s, tracked: false, checked: Set() }
  action powerLoss = s' = {
    ...s, tracked: false, worker: 0, exact: s.synced, checked: Set(),
  }

  action step = any {
    launch, write, exitWorker, revoke, inspect, retry, verifyOne, syncOne,
    seal, commit, adoptOne, publish, abort, discard, restart, powerLoss,
  }

  val currentGrant = s.worker == 0 or s.worker == s.epoch
  val quiet = (sealed or s.phase == Inspecting or s.phase == Reclaimed) implies s.worker == 0
  val survives = sealed implies s.exact == instances
  val wholeSet = s.phase == Published implies s.adopted == instances
  val safe = and { currentGrant, quiet, survives, wholeSet }
  val neverPublishedAfterRetry = not(s.epoch == 2 and s.phase == Published)
}

module staged {
  import migrationImport(FAULT = "none").*
}

module staleGrant {
  import migrationImport(FAULT = "staleGrant").*
}

module trustMemory {
  import migrationImport(FAULT = "trustMemory").*
}

module reclaimEarly {
  import migrationImport(FAULT = "reclaimEarly").*
}

module firstVolume {
  import migrationImport(FAULT = "firstVolume").*
}

module noSync {
  import migrationImport(FAULT = "noSync").*
}

module partialPublish {
  import migrationImport(FAULT = "partialPublish").*
}
