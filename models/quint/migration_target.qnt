// ENG-2306 / ENG-2308. Refines the interval between verification on B and
// binding a fresh PENDING lease. The client's chain transaction is a third
// durable effect, independent of both Fred's decision and the upload store.
// There is no UUID to claim until the transaction creates the target.
module migrationTarget {
  const FAULT: str
  type Phase = Open | Canceling | Canceled | Committed
  type Creation = Unissued | Authorized | InFlight | RuledOut | Created
  type Window = Absent | Enough | Tight | Terminal
  type State = {
    phase: Phase,
    sealed: bool,           // historical verification before authorizing create
    create: Creation,       // exact client transaction and its outcome
    window: Window,         // actual chain state, independent of Fred's clock
    seen: Window,           // latest authenticated chain read (lost on restart)
    checked: bool,          // earlier observation by a competing uploader
    uploaded: bool,         // a payload was actually accepted
    bound: bool,            // history of migration admission
    excluded: bool,         // durable local target claim
    tx: int,                // durable transaction identity, zero before registration
    sent: Set[int],         // external broadcasts, independent of local restart
    landed: Set[int],       // distinct transactions that created a lease
    lost: bool,             // restart with an unresolved broadcast
    replayed: bool,         // resubmitted the same signed transaction
  }
  var s: State
  val pending = s.window == Enough or s.window == Tight

  action init = s' = {
    phase: Open, sealed: false, create: Unissued, window: Absent, seen: Absent,
    checked: false, uploaded: false, bound: false, excluded: false,
    tx: 0, sent: Set(), landed: Set(), lost: false, replayed: false,
  }

  action verify = all {
    s.phase == Open, not(s.sealed),
    s' = { ...s, sealed: true },
  }

  // An authorization stays actionable after a later cancellation. The client
  // can atomically surrender it only before submitting any transaction.
  // Two signed transactions could create two leases. Only the registered
  // identity can be retried, even when local observations were lost. The
  // mutant lets a restart forget that authorization already happened.
  action authorize(id: int): bool = all {
    s.phase == Open, s.sealed or FAULT == "earlyCreate",
    s.create == Unissued or (FAULT == "freshRetry" and s.lost and s.create == Created),
    s' = { ...s, create: Authorized, tx: id, lost: false },
  }
  action submit = all {
    s.create == Authorized or (s.lost and s.create == InFlight),
    s' = { ...s, create: InFlight, sent: s.sent.union(Set(s.tx)), lost: false,
           replayed: s.replayed or s.sent.contains(s.tx) },
  }
  action ruleOut = all {
    // Either a durable surrender, or definitive failure of the submitted
    // transaction with any retry excluded. Silence cannot take this step.
    s.phase == Canceling, s.create == Authorized or s.create == InFlight,
    s' = { ...s, create: RuledOut },
  }
  action deliver = all {
    s.create == InFlight,
    s.sent.contains(s.tx),
    s' = { ...s, create: Created, window: Enough, landed: s.landed.union(Set(s.tx)) },
  }
  action delay = all {
    s.window == Enough,
    s' = { ...s, window: Tight },
  }
  action close = all {
    // After commit cross_node_restore takes over. The expiry witness below
    // must reach Terminal *before* the decision, not by closing afterwards.
    pending, s.phase != Committed,
    s' = { ...s, window: Terminal },
  }
  action readTarget = all {
    s.create == Created,
    s' = { ...s, seen: s.window, lost: false },
  }

  // The target carries a meta_hash. Without a payload, ordinary provision
  // waits. Upload and restore must check each other's durable admission under
  // the same claim, even if a preliminary check predated the other writer.
  action checkUpload = all {
    pending, not(s.excluded),
    s' = { ...s, checked: true },
  }
  action upload = all {
    pending, s.checked, not(s.excluded) or FAULT == "staleUpload",
    s' = { ...s, uploaded: true },
  }
  action bind = all {
    s.phase == Open, s.seen == Enough, not(s.bound),
    not(s.uploaded) or FAULT == "ignoreUpload",
    s' = { ...s, bound: true, excluded: true, seen: Absent },
  }

  // Require a second read before deciding. Chain expiry after that read
  // remains possible. The custody model handles that race on the new owner.
  action decide = all {
    s.phase == Open, s.bound, s.seen == Enough,
    s' = { ...s, phase: Committed },
  }
  action abort = all {
    s.phase == Open,
    s' = { ...s, phase: Canceling },
  }
  action settle = all {
    s.phase == Canceling,
    s.create == Unissued or s.create == RuledOut or s.seen == Terminal
      or (FAULT == "forgetCreate" and s.create == InFlight)
      or (FAULT == "forgetTarget" and s.bound),
    s' = { ...s, phase: Canceled, excluded: false },
  }
  action restart = s' = {
    ...s, seen: Absent, checked: false,
    lost: s.create == InFlight or (s.create == Created and s.seen == Absent),
    excluded: if (FAULT == "volatileClaim") false else s.excluded,
  }

  action step = any {
    verify, authorize(1), authorize(2), submit, ruleOut, deliver, delay, close,
    readTarget, checkUpload, upload, bind, decide, abort, settle, restart,
  }

  val lateCreate = s.create != Unissued implies s.sealed
  val oneBroadcast = s.sent.size() <= 1
  val oneCreation = s.landed.size() <= 1
  val neverReplayed = not(s.replayed and s.create == Created and s.phase == Committed)
  val exclusive = not(s.bound and s.uploaded)
  val covered = (s.bound and pending) implies s.excluded
  val resolved = s.phase == Canceled implies or {
    s.create == Unissued, s.create == RuledOut, s.window == Terminal,
  }
  val safe = and { lateCreate, oneBroadcast, oneCreation, exclusive, covered, resolved }
  val neverExpiredCommit = not(s.phase == Committed and s.window == Terminal)
  val neverSettledAfterCreation = not(s.phase == Canceled and s.create == Created)
}

module target {
  import migrationTarget(FAULT = "none").*
}

module earlyCreate {
  import migrationTarget(FAULT = "earlyCreate").*
}

module freshRetry {
  import migrationTarget(FAULT = "freshRetry").*
}

module staleUpload {
  import migrationTarget(FAULT = "staleUpload").*
}

module ignoreUpload {
  import migrationTarget(FAULT = "ignoreUpload").*
}

module forgetCreate {
  import migrationTarget(FAULT = "forgetCreate").*
}

module forgetTarget {
  import migrationTarget(FAULT = "forgetTarget").*
}

module volatileClaim {
  import migrationTarget(FAULT = "volatileClaim").*
}
