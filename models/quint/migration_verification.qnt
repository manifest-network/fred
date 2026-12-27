// ENG-2310. Refine the local writer-to-reader transition of one
// claimed import. The transport has joined. Its private loan and the
// authenticated comparison input live only in this supervisor.
// The reader can flush and inspect this one stage. It never runs rsync.
module migrationVerification {
  type Phase = Joined | Reserved | Prepared | Denied | Starting | Rootless | Reading | Measured
             | Waited | Compared | Lost | Reconciled
  type Identity = Unchanged | Populated | AccessChanged | OtherRoot | OtherMarker
  type Input = Original | WrongLoan | OtherLink | OtherEpoch | Invalid
  type Authority = Current | Canceled | Expired | Rebooked | NewGroup | Unlimited | WrongDevice
  type State = {
    phase: Phase, identity: Identity, input: Input, authority: Authority,
    startGrantExpired: bool, deferred: bool, deniedAtPreparation: bool,
    writer: bool, pending: bool, reader: bool, bornLate: bool, creationAttempted: bool,
    exact: bool, flushed: bool, report: bool, survived: bool,
    badEntry: bool, badStart: bool, badLoan: bool,
  }
  var s: State

  // The original directory is pinned. Local writes change ordinary
  // metadata on that inode. The marker and its metadata must not change.
  action joined(root: Identity, desc: Input, busy: bool): bool = {
    s' = {
      phase: Joined, identity: root, input: desc, authority: Current,
      startGrantExpired: false, deferred: false, deniedAtPreparation: false,
      writer: busy, pending: false, reader: false, bornLate: false, creationAttempted: false,
      exact: false, flushed: false, report: false, survived: false,
      badEntry: false, badStart: false, badLoan: false,
    }
  }

  action init = {
    nondet root = Set(Unchanged, Populated, AccessChanged, OtherRoot, OtherMarker).oneOf()
    nondet desc = Set(Original, WrongLoan, OtherLink, OtherEpoch, Invalid).oneOf()
    nondet busy = Set(false, true).oneOf()
    joined(root, desc, busy)
  }

  val quiet = not(s.writer or s.pending or s.reader)
  val authentic = s.input == Original
  val pinned = s.identity == Unchanged or s.identity == Populated
  val authorized = s.authority == Current
  // Canceled/Expired are caller/session losses. The lease checks the
  // assigned device, vacancy, group identity and limits. WrongDevice
  // denotes disagreement with the storage owner, not the cached device.
  val reservationLive = authorized or s.authority == Rebooked or s.authority == WrongDevice
  val linked = s.input == Original or s.input == Invalid
  def ignoreAuthority(fault: str): bool = or {
    fault == "cancel" and s.authority == Canceled,
    fault == "expired" and s.authority == Expired,
    fault == "device" and s.authority == WrongDevice,
    fault == "owner" and s.authority == Rebooked,
    fault == "group" and s.authority == NewGroup,
    fault == "limits" and s.authority == Unlimited,
  }
  def ignoreIdentity(fault: str): bool = or {
    fault == "path" and s.identity == OtherRoot,
    fault == "marker" and s.identity == OtherMarker,
    fault == "access" and s.identity == AccessChanged,
  }
  val open = s.phase != Denied and s.phase != Lost and s.phase != Reconciled and s.phase != Compared
  action lose(cause: Authority): bool = all {
    open, authorized, cause != Current, s' = { ...s, authority: cause },
  }
  action invalidate = {
    nondet cause = Set(Canceled, Expired, Rebooked, NewGroup, Unlimited, WrongDevice).oneOf()
    lose(cause)
  }
  // The receiver already started. Its start-only grant may lapse before
  // reservation. Only the original session deadline still binds the reader.
  action expireGrant = all {
    s.phase == Joined, not(s.startGrantExpired),
    s' = { ...s, startGrantExpired: true },
  }
  action writerExit = all { s.writer, s' = { ...s, writer: false } }

  // inReaderWindow and reserveReader spend issuedReader before
  // sealVerification parses the input or checks the populated anchor.
  // Neither operation calls holdsClaim. Losing the owner can therefore
  // leave a spent slot and even a prepared command, but never a start.
  action reserve(fault: str): bool = all {
    s.phase == Joined, reservationLive or ignoreAuthority(fault),
    quiet or fault == "leader",
    linked or (fault == "loan" and s.input == WrongLoan)
      or (fault == "link" and s.input == OtherLink)
      or (fault == "epoch" and s.input == OtherEpoch),
    s' = { ...s, phase: Reserved, deferred: not(authorized),
           badEntry: not(quiet and reservationLive and linked) },
  }

  // Populated permits changed directory size, times and valid link
  // counts. AccessChanged includes a changed mode, UID, GID or an
  // invalid link count. populatedAnchor refuses it before preparation
  // completes. A later substitution can still precede creation.
  action prepare(fault: str): bool = all {
    s.phase == Reserved,
    authentic or (fault == "parse" and s.input == Invalid),
    pinned or ignoreIdentity(fault),
    s' = { ...s, phase: Prepared, badEntry: s.badEntry or not(authentic and pinned) },
  }
  action deny = all {
    (s.phase == Reserved and not(authentic and pinned)) or
      (s.phase == Prepared and not(authorized and pinned)),
    s' = { ...s, phase: Denied, deniedAtPreparation: s.phase == Reserved },
  }

  // A copy cannot start a second verification. A restart cannot turn
  // a charged checkpoint back into the lost delivery. Kernel creation
  // retains the lock until the bounded reader appears or creation fails.
  action start(fault: str): bool = all {
    s.phase == Prepared or (fault == "copy" and s.phase == Waited)
      or (fault == "restart" and s.phase == Lost) or (fault == "denied" and s.phase == Denied),
    quiet, authorized or ignoreAuthority(fault), pinned or ignoreIdentity(fault),
    s' = { ...s, phase: Starting, pending: true, creationAttempted: true,
           badStart: s.creationAttempted or s.phase != Prepared or not(authorized and pinned) },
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
    nondet changed = Set(OtherRoot, OtherMarker, AccessChanged).oneOf()
    all {
      Set(Reserved, Prepared, Starting, Rootless, Reading, Measured, Waited).contains(s.phase),
      pinned, s' = { ...s, identity: changed },
    }
  }
  action lend(fault: str): bool = all {
    s.phase == Rootless, s.reader,
    pinned or ignoreIdentity(fault), authorized or ignoreAuthority(fault),
    s' = { ...s, phase: Reading,
           badLoan: not(pinned and authorized) },
  }

  // A complete packet may already be queued when the child fails.
  // The reverse case, a clean exit without the exact packet, also fails.
  action measured(equalTrees: bool, synced: bool): bool = all {
    s.phase == Reading,
    s' = { ...s, phase: Measured, exact: equalTrees, flushed: synced,
           report: equalTrees and synced },
  }
  action measure = {
    nondet equalTrees = Set(false, true).oneOf()
    nondet synced = Set(false, true).oneOf()
    measured(equalTrees, synced)
  }
  // Kernel exit and collection of the exit status are independent.
  // The group may empty before Wait or still report a departing task
  // afterward. Result acceptance requires both observations.
  action waited(success: bool): bool = all {
    s.phase == Measured,
    s' = { ...s, phase: Waited, survived: success },
  }
  action waitForReader = {
    nondet success = Set(false, true).oneOf()
    waited(success)
  }

  action readerGone = all {
    s.phase == Measured or s.phase == Waited, s.reader, s' = { ...s, reader: false },
  }

  // Abstract an unforgeable child-specific result channel and a final
  // check of the same claim. The comparison does not settle the epoch.
  action collect(fault: str): bool = all {
    s.phase == Waited or (s.phase == Measured and fault == "packet"),
    quiet or fault == "wait",
    s.survived or (fault == "packet" and s.phase == Measured) or fault == "failed",
    s.report or (fault == "bytes" and s.flushed)
      or (fault == "flush" and s.exact),
    authorized or ignoreAuthority(fault), pinned or ignoreIdentity(fault),
    s' = { ...s, phase: Compared },
  }

  // Losing the parent destroys its private channel and all results.
  // Even after measurement, restart has no successful receive to replay.
  action loseSupervisor(keepReport: bool, keepExit: bool): bool = all {
    open, s' = { ...s, phase: Lost, report: keepReport and s.report, survived: keepExit and s.survived },
  }
  action crash = loseSupervisor(false, false)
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
    writerExit, invalidate, expireGrant, reserve("normal"), prepare("normal"), deny, start("normal"), refused,
    appear, substitute, lend("normal"), measure, waitForReader, readerGone,
    collect("normal"), crash, exitOrphan, reconcile("normal"), s' = s,
  }

  val admitted = not(s.badEntry)
  val bounded = not(s.badStart or s.badLoan)
  val excluded = (s.phase == Compared or s.phase == Reconciled) implies quiet
  val observed = s.phase == Compared implies and {
    authorized, pinned, authentic, s.survived, s.report, s.flushed, s.exact,
  }
  val cleared = (s.phase == Lost or s.phase == Reconciled) implies not(s.report or s.survived)
  val safe = and { admitted, bounded, excluded, observed, cleared }

  action replayReport = any { step, loseSupervisor(true, false) }
  action replayExit = any { step, loseSupervisor(false, true) }

  action leaderOnly = any { step, reserve("leader") }
  action otherLoan = any { step, reserve("loan") }
  action otherLink = any { step, reserve("link") }
  action staleEntry = any { step, reserve("expired") }
  action oldEpoch = any { step, reserve("epoch") }
  action trustPeer = any { step, prepare("parse") }
  action reopenPath = any { step, prepare("path") }
  action replaceMarker = any { step, prepare("marker") }
  action ignoreAccess = any { step, prepare("access") }
  action reuseDenied = any { step, start("denied") }
  action copyReceipt = any { step, start("copy") }
  action reuseAfterCrash = any { step, start("restart") }
  action staleStart = any { step, start("expired") }
  action changeBeforeStart = any { step, start("path") }
  action changeAfterStart = any { step, lend("path") }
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

  action canceledEntry = any { step, reserve("cancel") }
  action newGroupEntry = any { step, reserve("group") }
  action unlimitedEntry = any { step, reserve("limits") }
  action canceledStart = any { step, start("cancel") }
  action lateOwnerStart = any { step, start("owner") }
  action wrongDeviceStart = any { step, start("device") }
  action newGroupStart = any { step, start("group") }
  action unlimitedStart = any { step, start("limits") }
  action markerBeforeStart = any { step, start("marker") }
  action accessBeforeStart = any { step, start("access") }
  action markerAfterStart = any { step, lend("marker") }
  action accessAfterStart = any { step, lend("access") }
  action canceledReport = any { step, collect("cancel") }
  action newOwnerReport = any { step, collect("owner") }
  action newGroupReport = any { step, collect("group") }
  action unlimitedReport = any { step, collect("limits") }
  action changedAccessReport = any { step, collect("access") }
  // Pin the asymmetric boundary independently. A model that checked
  // current custody too early would make these states unreachable.
  val noDeferredOwner = not(s.phase == Prepared and s.deferred and s.authority == Rebooked)
  val noDeferredDevice = not(s.phase == Prepared and s.deferred and s.authority == WrongDevice)
  val noSpentInvalid = not(s.phase == Denied and s.deniedAtPreparation and s.input == Invalid and not(s.creationAttempted))
  val noDeferredRefusal = not(s.phase == Denied and s.deferred and authentic and pinned and not(s.creationAttempted))
  // Substitution after preparation must not satisfy this witness.
  val noChangedAccess = not(s.phase == Denied and s.deniedAtPreparation and authentic
                          and s.identity == AccessChanged and not(s.creationAttempted))
  val noEarlyVacancy = not(s.phase == Measured and s.report and not(s.reader))
  val noLateGrantSuccess = not(s.phase == Compared and s.startGrantExpired)
  val noPopulatedComparison = not(s.phase == Compared and s.identity == Populated)
  val noLateReader = not(s.bornLate)
  val noDepartingReader = not(s.phase == Waited and s.report and s.survived and s.reader)
  val noFailedAfterReport = not(s.phase == Waited and s.report and not(s.survived))
  val noRecovery = not(s.phase == Reconciled and s.creationAttempted and s.exact and s.flushed)

  // Recovery starts at Lost. The kernel need only resolve creation,
  // not create a child. A late child is still covered by orphan exit.
  // Neither reconciliation nor reaping acknowledges a comparison.
  action resolveBirth = any { appear, refused }
  action recover = reconcile("normal")
  temporal drains = (s.phase == Lost leadsTo (s.phase == Reconciled))
  temporal tasksExit = weakFair(writerExit, s) and weakFair(exitOrphan, s)
  temporal eventuallyReaped = (tasksExit and weakFair(resolveBirth, s) and weakFair(recover, s)) implies drains
  temporal noWriterExit = (weakFair(exitOrphan, s) and weakFair(resolveBirth, s) and weakFair(recover, s)) implies drains
  temporal noOrphanExit = (weakFair(writerExit, s) and weakFair(resolveBirth, s) and weakFair(recover, s)) implies drains
  temporal noBirthReply = (tasksExit and weakFair(recover, s)) implies drains
  temporal noReconcile = (tasksExit and weakFair(resolveBirth, s)) implies drains
}
