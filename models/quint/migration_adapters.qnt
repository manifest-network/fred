// ENG-2310, ENG-2313. One admitted transfer between independent XFS
// storage owners. Notice delivery precedes the sender's last storage
// check. A positive comparison can coexist with a failed source check.
module migrationAdapters {
  type Source = Reserved | Sending | Published | Sent | LostSource
  type Stage = Preparing | Empty | Writing | Delivered | Attested | Inspected | Confirmed | Closed | Compared | LostStage
  type Stop = Live | CallerCanceled | BackendStopped | StoreLost
  type Fault = Clean | SourceChanged | StageChanged | QuotaChanged | SetupFailed | StepFailed
  type State = {
    a: Source, b: Stage, fault: Fault, notice: bool, held: bool, pinned: bool,
    early: bool, broken: bool, released: bool, stop: Stop, awake: bool,
  }
  var s: State

  action init = s' = {
    a: Reserved, b: Preparing, fault: Clean, notice: false,
    held: true, pinned: true, early: false, broken: false, released: false, stop: Live, awake: false,
  }

  val sourceLive = s.a != Sent and s.a != LostSource
  val stageLive = s.b != Compared and s.b != LostStage
  val inspecting = s.b == Attested or s.b == Delivered
  val live = s.stop == Live
  val canceled = s.stop == CallerCanceled or s.stop == BackendStopped
  val sourceOK = s.held and s.fault != SourceChanged
  val stageOK = s.pinned and s.fault != StageChanged and s.fault != QuotaChanged

  // One failure is sufficient to test each boundary. Losing authority
  // after the local result does not change that historical observation.
  action invalidate = {
    nondet why = Set(SourceChanged, StageChanged, QuotaChanged, SetupFailed, StepFailed).oneOf()
    change(why)
  }
  action change(why: Fault): bool = all {
    why != Clean, s.fault == Clean,
    if (why == SourceChanged) sourceLive else stageLive,
    // Physical observations end at inspection. Local authority
    // must remain live beyond confirmation and closing the files.
    why == SourceChanged or not(Set(Inspected, Confirmed, Closed).contains(s.b)),
    why != SetupFailed or s.b == Preparing,
    why != StepFailed or s.b == Delivered,
    s' = { ...s, fault: why },
  }

  action lose(why: Stop): bool = all {
    stageLive, live, why != Live,
    s' = { ...s, stop: why },
  }
  // A callback can run late. Only a direct caller and backend check
  // establishes authority at entry and after closing the files.
  action wake = all {
    canceled, s.b == Writing, not(s.awake), s' = { ...s, awake: true },
  }
  action send = all { s.a == Reserved, sourceOK, s' = { ...s, a: Sending } }
  action prepare(skip: bool, stale: bool): bool = all {
    s.b == Preparing, stageOK, live or stale, s.fault != SetupFailed or skip,
    s' = { ...s, b: Empty, early: s.fault == SetupFailed, broken: s.broken or not(live) },
  }
  action beginWrite(skip: bool): bool = all {
    s.b == Empty, stageOK, live or skip,
    s' = { ...s, b: Writing, broken: s.broken or not(live) },
  }
  action start = beginWrite(false)
  // Model only a successful data exchange. Both local storage
  // reservations still owe independent postchecks.
  action exchange = all {
    s.a == Sending, s.b == Writing, sourceOK, stageOK, not(s.awake),
    s' = { ...s, a: Published, b: Delivered, notice: true },
  }
  action sourcePost(skip: bool): bool = all {
    s.a == Published, sourceOK or skip,
    s' = { ...s, a: Sent, held: false, broken: s.broken or not(sourceOK) },
  }
  action storagePost(skip: bool): bool = all {
    s.b == Delivered, s.fault != StepFailed or skip,
    s' = { ...s, b: Attested, broken: s.broken or s.fault == StepFailed },
  }
  action inspect(fault: str): bool = all {
    inspecting, live, s.b == Attested or fault == "early",
    stageOK or (s.fault == StageChanged and fault == "stage")
      or (s.fault == QuotaChanged and fault == "quota"),
    s' = { ...s, b: Inspected,
           broken: s.broken or not(stageOK) or s.b != Attested },
  }
  // The locked read may succeed while shutdown notification is
  // pending. Neither the read nor cleanup may publish a comparison.
  action confirm = all { s.b == Inspected, s' = { ...s, b: Confirmed } }
  action closeFiles = all { s.b == Confirmed, s' = { ...s, b: Closed, pinned: false } }
  action publish(skip: Stop): bool = all {
    s.b == Closed, live or s.stop == skip,
    s' = { ...s, b: Compared, broken: s.broken or not(live) },
  }
  action failA = all { sourceLive, s' = { ...s, a: LostSource, held: false } }
  action failB = all { stageLive, s' = { ...s, b: LostStage, pinned: false } }

  // A blocked receiver first needs the cancellation notification.
  // Cleanup assumes any in-flight storage or journal call eventually returns.
  action cleanup = all { canceled, s.b != Writing or s.awake, failB }

  // Group independent interruptions so a sampled run still reaches
  // inspection before a fault. Every transition remains available to TLC.
  action interrupted = any {
    lose(CallerCanceled), lose(BackendStopped), lose(StoreLost), failA, failB,
  }
  action step = any {
    send, prepare(false, false), start, exchange, sourcePost(false),
    storagePost(false), inspect("normal"), confirm, closeFiles, publish(Live),
    wake, invalidate, interrupted, s' = s,
  }
  val setup = not(s.early)
  val original = sourceLive == s.held and (stageLive and s.b != Closed) == s.pinned
  val checked = not(s.broken)
  val delivered = (s.a == Sent or s.b == Compared) implies s.notice
  val charged = not(s.released)
  val safe = and { setup, original, checked, delivered, charged }

  action reuseSetup = any { step, prepare(true, false) }
  action skipEntry = any { step, prepare(false, true) }
  action skipReady = any { step, beginWrite(true) }
  action skipShutdown = any { step, publish(BackendStopped) }
  action skipCaller = any { step, publish(CallerCanceled) }
  action skipStore = any { step, publish(StoreLost) }
  action skipSource = any { step, sourcePost(true) }
  action failedWrite = any { step, storagePost(true) }
  action skipPost = any { step, inspect("early") }
  action skipStage = any { step, inspect("stage") }
  action skipQuota = any { step, inspect("quota") }
  action dropReservation = any { step, all { s.a == Published, s' = { ...s, held: false } } }
  action dropPins = any { step, all { s.b == Attested, s' = { ...s, pinned: false } } }
  action prematureRelease = any {
    step, all { s.a == LostSource, s.b == Compared, s' = { ...s, released: true } },
  }

  val noBoth = not(s.a == Sent and s.b == Compared)
  val noSourceFailure = not(s.a == LostSource and s.b == Compared and s.fault == SourceChanged)
  val noStepFailure = not(s.a == Sent and s.b == LostStage and s.fault == StepFailed)
  val noLateStop = not(s.b == Confirmed and s.stop == BackendStopped)
  val noBlockedWake = not(s.b == Writing and s.awake and s.stop == BackendStopped)
  temporal refused = (canceled and stageLive) leadsTo (s.b == LostStage)
  temporal progress = (weakFair(wake, s) and weakFair(cleanup, s)) implies refused
  temporal noWake = weakFair(cleanup, s) implies refused
  temporal noCleanup = weakFair(wake, s) implies refused
}
