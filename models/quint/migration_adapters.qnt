// ENG-2310, ENG-2313. One admitted transfer between independent XFS
// storage owners. Notice delivery precedes the sender's last storage
// check. A positive comparison can coexist with a failed source check.
module migrationAdapters {
  type Source = Reserved | Sending | Published | Sent | LostSource
  type Stage = Preparing | Empty | Writing | Delivered | Attested | Compared | LostStage
  type Fault = Clean | SourceChanged | StageChanged | QuotaChanged | SetupFailed | StepFailed
  type State = {
    a: Source, b: Stage, fault: Fault, notice: bool, held: bool, pinned: bool,
    early: bool, broken: bool, released: bool,
  }
  var s: State

  action init = s' = {
    a: Reserved, b: Preparing, fault: Clean, notice: false,
    held: true, pinned: true, early: false, broken: false, released: false,
  }

  val sourceLive = s.a != Sent and s.a != LostSource
  val stageLive = s.b != Compared and s.b != LostStage
  val sourceOK = s.held and s.fault != SourceChanged
  val stageOK = s.pinned and s.fault != StageChanged and s.fault != QuotaChanged

  // One failure is sufficient to test each boundary. Losing authority
  // after the local result does not change that historical observation.
  action invalidate = {
    nondet why = Set(SourceChanged, StageChanged, QuotaChanged, SetupFailed, StepFailed).oneOf()
    all {
      s.fault == Clean,
      if (why == SourceChanged) sourceLive else stageLive,
      why != SetupFailed or s.b == Preparing,
      why != StepFailed or s.b == Delivered,
      s' = { ...s, fault: why },
    }
  }

  action send = all { s.a == Reserved, sourceOK, s' = { ...s, a: Sending } }
  action prepare(skip: bool): bool = all {
    s.b == Preparing, stageOK, s.fault != SetupFailed or skip,
    s' = { ...s, b: Empty, early: s.fault == SetupFailed },
  }
  action start = all { s.b == Empty, stageOK, s' = { ...s, b: Writing } }
  // Model only a successful data exchange. Both local storage
  // reservations still owe independent postchecks.
  action exchange = all {
    s.a == Sending, s.b == Writing, sourceOK, stageOK,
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
    s.b == Attested or (s.b == Delivered and fault == "early"),
    stageOK or (s.fault == StageChanged and fault == "stage")
      or (s.fault == QuotaChanged and fault == "quota"),
    s' = { ...s, b: Compared, pinned: false,
           broken: s.broken or not(stageOK) or s.b != Attested },
  }
  action failA = all { sourceLive, s' = { ...s, a: LostSource, held: false } }
  action failB = all { stageLive, s' = { ...s, b: LostStage, pinned: false } }

  action step = any {
    invalidate, send, prepare(false), start, exchange, sourcePost(false),
    storagePost(false), inspect("normal"), failA, failB, s' = s,
  }
  val setup = not(s.early)
  val original = sourceLive == s.held and stageLive == s.pinned
  val checked = not(s.broken)
  val delivered = (s.a == Sent or s.b == Compared) implies s.notice
  val charged = not(s.released)
  val safe = and { setup, original, checked, delivered, charged }

  action reuseSetup = any { step, prepare(true) }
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
}
