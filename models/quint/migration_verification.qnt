// ENG-2310. Refine the local writer-to-reader transition of one
// claimed import. The transport has joined. Its private loan and the
// authenticated comparison input live only in this supervisor.
// The reader can flush and inspect this one stage. It never runs rsync.
module migrationVerification {
  type Phase = Joined | Reserved | Starting | Rootless | Reading | Measured
             | Waited | Compared | Lost | Reconciled
  type Identity = Unchanged | Populated | OtherRoot | OtherMarker
  type Input = Original | WrongLoan | OtherLink | OtherEpoch | Invalid
  type Authority = Current | Canceled | Expired | Rebooked | NewGroup | Unlimited | WrongDevice
  type State = {
    phase: Phase, identity: Identity, input: Input, authority: Authority,
    startGrantExpired: bool,
    writer: bool, pending: bool, reader: bool, bornLate: bool, issued: bool,
    exact: bool, flushed: bool, report: bool, survived: bool,
    badEntry: bool, badStart: bool, badLoan: bool,
  }
  var s: State

  // The original directory is pinned. Local writes change ordinary
  // metadata on that inode. The marker and its metadata must not change.
  action init = {
    nondet root = Set(Unchanged, Populated, OtherRoot, OtherMarker).oneOf()
    nondet desc = Set(Original, WrongLoan, OtherLink, OtherEpoch, Invalid).oneOf()
    nondet busy = Set(false, true).oneOf()
    s' = {
      phase: Joined, identity: root, input: desc, authority: Current,
      startGrantExpired: false,
      writer: busy, pending: false, reader: false, bornLate: false, issued: false,
      exact: false, flushed: false, report: false, survived: false,
      badEntry: false, badStart: false, badLoan: false,
    }
  }

  val quiet = not(s.writer or s.pending or s.reader)
  val authentic = s.input == Original
  val pinned = s.identity == Unchanged or s.identity == Populated
  val authorized = s.authority == Current
  val open = s.phase != Lost and s.phase != Reconciled and s.phase != Compared
  action invalidate = {
    nondet cause = Set(Canceled, Expired, Rebooked, NewGroup, Unlimited, WrongDevice).oneOf()
    all { open, authorized, s' = { ...s, authority: cause } }
  }
  // The receiver already started. Its start-only grant may lapse before
  // reservation. Only the original session deadline still binds the reader.
  action expireGrant = all {
    s.phase == Joined, not(s.startGrantExpired),
    s' = { ...s, startGrantExpired: true },
  }
  action writerExit = all { s.writer, s' = { ...s, writer: false } }

  // Check the whole original domain, including receiver helpers. An
  // accepted notice by itself is neither exclusion nor launch authority.
  action reserve(fault: str): bool = all {
    s.phase == Joined, authorized or fault == "stale",
    quiet or fault == "leader",
    authentic or (fault == "loan" and s.input == WrongLoan)
      or (fault == "link" and s.input == OtherLink)
      or (fault == "epoch" and s.input == OtherEpoch)
      or (fault == "parse" and s.input == Invalid),
    pinned or (fault == "path" and s.identity == OtherRoot)
      or (fault == "marker" and s.identity == OtherMarker),
    s' = { ...s, phase: Reserved,
           badEntry: not(quiet and authorized and authentic and pinned) },
  }

  // A copy cannot start a second verification. A restart cannot turn
  // a charged checkpoint back into the lost delivery. Kernel creation
  // retains the lock until the bounded reader appears or creation fails.
  action start(fault: str): bool = all {
    s.phase == Reserved or (fault == "copy" and s.phase == Waited)
      or (fault == "restart" and s.phase == Lost),
    quiet, authorized or fault == "stale", pinned or fault == "changed",
    s' = { ...s, phase: Starting, pending: true, issued: true,
           badStart: s.issued or s.phase == Lost or not(authorized and pinned) },
  }
  action appear = all {
    s.pending,
    s' = { ...s, pending: false, reader: true, bornLate: s.phase == Lost,
           phase: if (s.phase == Starting) Rootless else s.phase },
  }
  action refused = all {
    s.pending, s' = { ...s, pending: false, phase: Lost },
  }
  // Recheck current custody before lending the pinned stage to the
  // exact reader. An identity change can also occur before creation or
  // while the reader measures, exits or waits for result acceptance.
  action substitute = {
    nondet changed = Set(OtherRoot, OtherMarker).oneOf()
    all {
      Set(Reserved, Starting, Rootless, Reading, Measured, Waited).contains(s.phase),
      pinned, s' = { ...s, identity: changed },
    }
  }
  action lend(fault: str): bool = all {
    s.phase == Rootless, s.reader,
    pinned or fault == "changed",
    authorized or (fault == "cancel" and s.authority == Canceled)
      or (fault == "expired" and s.authority == Expired)
      or (fault == "device" and s.authority == WrongDevice)
      or (fault == "owner" and s.authority == Rebooked)
      or (fault == "group" and s.authority == NewGroup)
      or (fault == "limits" and s.authority == Unlimited),
    s' = { ...s, phase: Reading,
           badLoan: not(pinned and authorized) },
  }

  // A complete packet may already be queued when the child fails.
  // The reverse case, a clean exit without the exact packet, also fails.
  action measure = {
    nondet equalTrees = Set(false, true).oneOf()
    nondet synced = Set(false, true).oneOf()
    all {
      s.phase == Reading,
      s' = { ...s, phase: Measured, exact: equalTrees, flushed: synced,
             report: equalTrees and synced },
    }
  }
  // Wait records exit status. The cgroup can still report a departing
  // task. Keep the reader bit until a separate observation of vacancy.
  action waitForReader = {
    nondet success = Set(false, true).oneOf()
    all {
      s.phase == Measured,
      s' = { ...s, phase: Waited, survived: success },
    }
  }

  action readerGone = all {
    s.phase == Waited, s.reader, s' = { ...s, reader: false },
  }

  // Abstract an unforgeable child-specific result channel and a final
  // check of the same claim. The comparison does not settle the epoch.
  action collect(fault: str): bool = all {
    s.phase == Waited or (s.phase == Measured and fault == "packet"),
    quiet or fault == "packet" or fault == "wait",
    s.survived or fault == "packet" or fault == "failed",
    s.report or (fault == "bytes" and s.flushed)
      or (fault == "flush" and s.exact),
    authorized or (fault == "expired" and s.authority == Expired)
      or (fault == "device" and s.authority == WrongDevice),
    pinned or (fault == "path" and s.identity == OtherRoot)
      or (fault == "marker" and s.identity == OtherMarker),
    s' = { ...s, phase: Compared },
  }

  // Losing the parent destroys its private channel and all results.
  // Even after measurement, restart has no successful receive to replay.
  action crash = all {
    open, s' = { ...s, phase: Lost, report: false, survived: false },
  }
  action exitOrphan = all {
    s.phase == Lost, s.reader, s' = { ...s, reader: false },
  }
  action reconcile(fault: str): bool = all {
    s.phase == Lost, not(s.writer) or fault == "writer",
    not(s.pending) or fault == "creating",
    not(s.reader) or fault == "orphan",
    s' = { ...s, phase: Reconciled },
  }

  action step = any {
    writerExit, invalidate, expireGrant, reserve("normal"), start("normal"), refused,
    appear, substitute, lend("normal"), measure, waitForReader, readerGone,
    collect("normal"), crash, exitOrphan, reconcile("normal"), s' = s,
  }

  val admitted = not(s.badEntry)
  val bounded = not(s.badStart or s.badLoan)
  val excluded = (s.phase == Compared or s.phase == Reconciled) implies quiet
  val observed = s.phase == Compared implies and {
    authorized, pinned, authentic, s.survived, s.report, s.flushed, s.exact,
  }
  val safe = and { admitted, bounded, excluded, observed }

  action leaderOnly = any { step, reserve("leader") }
  action otherLoan = any { step, reserve("loan") }
  action otherLink = any { step, reserve("link") }
  action staleEntry = any { step, reserve("stale") }
  action oldEpoch = any { step, reserve("epoch") }
  action trustPeer = any { step, reserve("parse") }
  action reopenPath = any { step, reserve("path") }
  action replaceMarker = any { step, reserve("marker") }
  action copyReceipt = any { step, start("copy") }
  action reuseAfterCrash = any { step, start("restart") }
  action staleStart = any { step, start("stale") }
  action changeBeforeStart = any { step, start("changed") }
  action changeAfterStart = any { step, lend("changed") }
  action canceledLoan = any { step, lend("cancel") }
  action expiredLoan = any { step, lend("expired") }
  action wrongDeviceLoan = any { step, lend("device") }
  action newOwner = any { step, lend("owner") }
  action swappedGroup = any { step, lend("group") }
  action removeLimits = any { step, lend("limits") }
  action trustPacket = any { step, collect("packet") }
  action trustWait = any { step, collect("wait") }
  action failedExit = any { step, collect("failed") }
  action skipMatch = any { step, collect("bytes") }
  action skipFlush = any { step, collect("flush") }
  action staleReport = any { step, collect("expired") }
  action wrongDeviceReport = any { step, collect("device") }
  action replacedRootReport = any { step, collect("path") }
  action replacedMarkerReport = any { step, collect("marker") }
  action abandonWriter = any { step, reconcile("writer") }
  action raceCreation = any { step, reconcile("creating") }
  action abandonReader = any { step, reconcile("orphan") }

  val noLateGrantSuccess = not(s.phase == Compared and s.startGrantExpired)
  val noPopulatedComparison = not(s.phase == Compared and s.identity == Populated)
  val noLateReader = not(s.bornLate)
  val noDepartingReader = not(s.phase == Waited and s.report and s.survived and s.reader)
  val noFailedAfterReport = not(s.phase == Waited and s.report and not(s.survived))
  val noRecovery = not(s.phase == Reconciled and s.issued and s.exact and s.flushed)
}
