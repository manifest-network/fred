// ENG-2313. One receiver, a private volume and one dispatch. The receipt
// is volatile. Only a later drained journal commit advances the prefix.
module migrationDurableReceipt {
  type Barrier = ProjectMarker | RootUpdate | RootSync | ParentSync
  type Phase = Receiving | Written | Compared | Applying | Running(Barrier)
             | Synced | Checked | Offered | Returned | Abandoned
  type Storage = Sound | Revoked | ReplacedRoot | ReplacedMarker | Quota | Occupant
  type Loss = Live | Caller | Session | Borrow | Worker | OtherClaim | Timeout | Restart
  type Refusal = NoneSeen | WriterFault | ReaderFault | SyncFault(Barrier) | PostDenied | DispatchDenied
  type Pins = Original | ReopenedRoot | ReopenedMarker | Closed
  type Binding = { attempt: int, setup: int, project: int, layout: int }
  type Receipt = { serial: int, binding: Binding }
  type State = {
    phase: Phase, storage: Storage, loss: Loss, pins: Pins, proof: Binding,
    pendingIO: bool, writerFlushed: bool, writerOK: bool, measured: bool,
    attempted: Set[Barrier], done: Set[Barrier], metadataStable: bool,
    checked: bool, rejected: Refusal, issued: Receipt, presented: Receipt,
    redemptions: int, invalidWrite: bool, outside: bool, privateCopy: bool, charged: bool,
  }
  var s: State
  pure val required = Set(ProjectMarker, RootUpdate, RootSync, ParentSync)
  pure val bound = { attempt: 2, setup: 3, project: 4, layout: 5 }
  pure val prior = { ...bound, attempt: 1 }
  pure val copy = { ...bound, setup: 6 }
  pure val wrongID = { ...bound, project: 7 }
  pure val otherLayout = { ...bound, layout: 8 }
  pure val missing = { serial: 0, binding: bound }
  pure val stale = { serial: 1, binding: prior }
  pure val forged = { serial: 9, binding: bound }
  pure def issue(b: Binding): Receipt = { serial: 2, binding: b }

  val result = s.phase == Returned
  val active = not(result) and s.phase != Abandoned
  val running = required.exists(op => s.phase == Running(op))
  val inStorage = s.phase == Applying or running or s.phase == Synced
  val sound = s.loss == Live and s.storage == Sound
  val authorized = sound and s.proof == bound and s.writerOK and s.measured and s.pins == Original
  val abandoned = { ...s, phase: Abandoned, pins: Closed }

  action init = s' = {
    phase: Receiving, storage: Sound, loss: Live, pins: Original, proof: bound,
    pendingIO: false, writerFlushed: false, writerOK: false, measured: false,
    attempted: Set(), done: Set(), metadataStable: false, checked: false, rejected: NoneSeen,
    issued: missing, presented: missing, redemptions: 0, invalidWrite: false,
    outside: false, privateCopy: true, charged: true,
  }

  // The original open writer sees a delayed writeback error. A later
  // reader can see matching page-cache bytes and still miss that error.
  action delayedError = all {
    s.phase == Receiving, sound, not(s.pendingIO), s' = { ...s, pendingIO: true },
  }
  action finishWriter(flush: bool): bool = all {
    s.phase == Receiving, sound,
    s' = if (flush and s.pendingIO) { ...abandoned, rejected: WriterFault }
         else { ...s, phase: Written, writerOK: true, writerFlushed: flush },
  }
  // A failed independent digest or flush never produces a comparison.
  action compare(ok: bool, ignore: bool): bool = all {
    s.phase == Written, sound, s.writerOK,
    s' = if (ok or ignore) { ...s, phase: Compared, measured: ok }
         else { ...abandoned, rejected: ReaderFault },
  }
  action enter(b: Binding, ignore: bool): bool = all {
    s.phase == Compared, sound,
    s' = if ((b == bound and s.measured and s.writerOK and s.pins == Original) or ignore)
         { ...s, phase: Applying, proof: b } else abandoned,
  }
  val nextOp = if (not(s.attempted.contains(ProjectMarker))) ProjectMarker
    else if (not(s.attempted.contains(RootUpdate))) RootUpdate
    else if (not(s.attempted.contains(RootSync))) RootSync else ParentSync
  // Separate issue from completion. A revocation during a wait cannot
  // undo that call. Each subsequent call needs fresh authority.
  action begin(op: Barrier, ignore: bool): bool = all {
    s.phase == Applying, not(s.attempted.contains(op)), op == nextOp or ignore,
    authorized or ignore,
    s' = { ...s, phase: Running(op),
      invalidWrite: s.invalidWrite or (op == RootUpdate and
        (not(authorized) or not(s.writerFlushed) or s.pendingIO)) },
  }
  action finish(op: Barrier, ok: bool, ignore: bool): bool = {
    val attempted = s.attempted.union(Set(op))
    all {
      s.phase == Running(op),
      s' = if (not(ok) and not(ignore)) { ...abandoned, rejected: SyncFault(op) } else {
        ...s, phase: if (attempted == required) Synced else Applying,
        attempted: attempted, done: if (ok) s.done.union(Set(op)) else s.done,
        metadataStable: s.metadataStable or (ok and op == RootSync and s.done.contains(RootUpdate)),
      },
    }
  }
  action omit(op: Barrier): bool = {
    val attempted = s.attempted.union(Set(op))
    all {
      s.phase == Applying, op == nextOp, authorized,
      s' = { ...s, phase: if (attempted == required) Synced else Applying, attempted: attempted },
    }
  }
  // This is the last storage observation. No dispatch code can reopen
  // a path to substitute for the original directory or marker.
  action postcheck(ignore: Storage, checked: bool): bool = all {
    s.phase == Synced,
    s' = if ((s.storage == Sound or s.storage == ignore) and s.loss == Live and s.pins == Original)
         { ...s, phase: Checked, checked: checked, issued: issue(s.proof) }
         else { ...abandoned, rejected: PostDenied },
  }
  action offer(r: Receipt): bool = all {
    s.phase == Checked, s' = { ...s, phase: Offered, pins: Closed, presented: r },
  }
  // The original worker, caller and journal still have to agree. The
  // presented receipt can be missing, stale or copied from another call.
  action accept(ignore: Loss, trust: bool, replay: bool): bool = all {
    s.phase == Offered or (replay and result and s.redemptions == 1),
    s' = if ((s.loss == Live or s.loss == ignore) and
          (trust or (s.issued != missing and s.presented == s.issued)))
         { ...s, phase: Returned, redemptions: s.redemptions + 1 }
         else { ...abandoned, rejected: DispatchDenied },
  }
  action damage(d: Storage): bool = all {
    inStorage or s.phase == Receiving or s.phase == Written or s.phase == Compared,
    sound, d != Sound, s' = { ...s, storage: d },
  }
  action lose(d: Loss): bool = all {
    active, sound, d != Live, s' = { ...s, loss: d },
  }
  action abandon = all { active, not(running), s' = abandoned }
  action completeIO = { nondet op = required.oneOf() finish(op, true, false) }
  // Group ordinary progress separately from interruption so a sampled
  // run can follow an apparently healthy reader after a hidden writer
  // error. The exhaustive transition relation includes both alternatives.
  action advance = any {
    finishWriter(true), compare(true, false), enter(bound, false),
    begin(nextOp, false), completeIO, postcheck(Sound, true),
    offer(s.issued), accept(Live, false, false),
  }
  action interrupt = any {
    compare(false, false),
    { nondet b = Set(prior, copy, wrongID, otherLayout).oneOf() enter(b, false) },
    { nondet op = required.oneOf() finish(op, false, false) },
    { nondet r = Set(missing, stale, forged).oneOf() offer(r) },
    { nondet d = Set(Revoked, ReplacedRoot, ReplacedMarker, Quota, Occupant).oneOf() damage(d) },
    { nondet d = Set(Caller, Session, Borrow, Worker, OtherClaim, Timeout, Restart).oneOf() lose(d) },
    abandon,
  }
  action step = any { advance, delayedError, interrupt, s' = s }

  val ordered = result implies (s.writerFlushed and not(s.pendingIO) and s.measured and
    s.done == required and s.metadataStable)
  val confined = not(s.outside or s.invalidWrite) and (inStorage implies s.pins == Original)
  val exact = result implies and {
    s.proof == bound, s.checked, sound, s.pins == Closed, s.redemptions == 1,
    s.issued == issue(bound), s.presented == s.issued,
  }
  val retained = s.privateCopy and s.charged
  val safe = and { ordered, confined, exact, retained }
  // A bad setup must never authorize even the first root metadata write.
  action badBinding(b: Binding): bool = any {
    step, enter(b, true), all { s.proof == b, begin(nextOp, true) },
  }
  action priorAttempt = badBinding(prior)
  action copiedSetup = badBinding(copy)
  action wrongProject = badBinding(wrongID)
  action wrongLayout = badBinding(otherLayout)
  action noComparison = any {
    step, compare(false, true), enter(bound, true), all { not(s.measured), begin(nextOp, true) },
  }
  action noWriterFlush = any { step, finishWriter(false) }
  action silentWriterError = any { step, all { s.pendingIO, finishWriter(false) } }
  action afterLoss = any { step, all { not(sound), nextOp == RootUpdate, begin(RootUpdate, true) } }
  action syncMount = any { step, all { s.phase == Applying, s' = { ...s, outside: true } } }
  action replacePin(p: Pins): bool = all {
    s.phase == Compared or s.phase == Applying or s.phase == Synced or s.phase == Offered,
    s' = { ...s, pins: p },
  }
  action reopen(p: Pins): bool = any { step, replacePin(p) }
  action reopenRoot = reopen(ReopenedRoot)
  action reopenMarker = reopen(ReopenedMarker)
  action earlySync = any { step, all { nextOp == RootUpdate, authorized, begin(RootSync, true) } }
  action skipMarker = any { step, omit(ProjectMarker) }
  action skipUpdate = any { step, omit(RootUpdate) }
  action skipRoot = any { step, omit(RootSync) }
  action skipParent = any { step, omit(ParentSync) }
  action ignoreMarkerIO = any { step, finish(ProjectMarker, false, true) }
  action ignoreUpdateIO = any { step, finish(RootUpdate, false, true) }
  action ignoreRootIO = any { step, finish(RootSync, false, true) }
  action ignoreParentIO = any { step, finish(ParentSync, false, true) }
  action skipPostcheck = any { step, postcheck(Sound, false) }
  action revoked = any { step, postcheck(Revoked, true) }
  action foreignRoot = any { step, postcheck(ReplacedRoot, true) }
  action foreignMarker = any { step, postcheck(ReplacedMarker, true) }
  action limitChanged = any { step, postcheck(Quota, true) }
  action occupied = any { step, postcheck(Occupant, true) }
  action forget(d: Loss): bool = any { step, accept(d, false, false) }
  action staleClaim = forget(OtherClaim)
  action lostSession = forget(Session)
  action lostCaller = forget(Caller)
  action lostBorrow = forget(Borrow)
  action lostWorker = forget(Worker)
  action late = forget(Timeout)
  action afterCrash = forget(Restart)
  action trust(r: Receipt): bool = any {
    step, all { s.presented == r, accept(Live, true, false) },
  }
  action missingReceipt = trust(missing)
  action oldReceipt = trust(stale)
  action copiedReceipt = trust(forged)
  action doubleUse = any { step, accept(Live, false, true) }
  action innerReturn = any { step, all { s.phase == Checked, s' = { ...s, phase: Returned } } }
  action reuseAbandoned = all { s.phase == Abandoned, s.checked, s' = { ...s, phase: Returned } }
  action revive = any { step, reuseAbandoned }
  action activate = any { step, all { result, s' = { ...s, privateCopy: false } } }
  action refund = any { step, all { s.phase == Abandoned, s' = { ...s, charged: false } } }
  val noReceipt = not(result)
  val noLateQuotaLoss = not(s.rejected == PostDenied and s.storage == Quota)
  val noPartialAbort = not(s.phase == Abandoned and s.done.size() > 0 and s.done != required)
  val noCaughtError = s.rejected != WriterFault
  val noRefusedReceipt = not(s.rejected == DispatchDenied and s.presented == forged and sound)
  val noRestart = not(s.phase == Abandoned and s.loss == Restart and s.checked)
  // Conditional progress. A pending filesystem call must return and
  // the owner must get a turn to retire. Never assume bounded I/O.
  temporal retired = (not(sound) leadsTo (s.phase == Abandoned))
  temporal progress = (weakFair(completeIO, s) and weakFair(abandon, s)) implies retired
  temporal noReply = weakFair(abandon, s) implies retired
  temporal noRetirement = weakFair(completeIO, s) implies retired
}
