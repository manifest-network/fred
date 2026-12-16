// ENG-2310. The sender's trusted loader inspects a stopped source.
// It must pass the supervisor a potentially large comparison description
// before exec. The supervisor is busy relaying data until both pumps and
// the child finish. A descriptor fits in a single small control packet.
module migrationReport {
  type Phase = Scanning | Ready | Queued | Executing | Done | Failed | QueueFull | Blocked
  type Payload = Empty | Original | Changed | Short | OtherEpoch
  type Origin = Mine | OtherLoan | OtherProcess
  type State = {
    phase: Phase, large: bool, room: bool, origin: Origin,
    payload: Payload, sealed: bool, sent: bool, duplicate: bool,
  }
  var s: State

  action init = {
    nondet large = Set(false, true).oneOf()
    nondet room = Set(false, true).oneOf()
    s' = {
      phase: Scanning, large: large, room: room, origin: Mine,
      payload: Empty, sealed: false, sent: false, duplicate: false,
    }
  }

  action measure = all {
    s.phase == Scanning, s' = { ...s, phase: Ready, payload: Original },
  }

  // The sending side queues one immutable file or aborts. A blocked
  // inline write would need a reader before exec, while the supervisor
  // cannot collect before exec and successful relay completion.
  action enqueue(fault: str): bool = {
    val fits = s.room and (not(s.large) or fault != "inline")
    val wait = fault == "blocking" or (s.room and fault == "inline")
    all {
      s.phase == Ready,
      s' = { ...s, sealed: fits and fault != "mutable",
             phase: if (fits) Queued else if (wait) Blocked else QueueFull },
    }
  }
  // A stale writable alias could replace the bytes with a different
  // but well-formed digest of the same epoch.
  action rewrite = all {
    s.phase == Queued, not(s.sealed), s' = { ...s, payload: Changed },
  }
  action execute = all {
    s.phase == Queued, s' = { ...s, phase: Executing },
  }
  // Failure includes a failed exec, cancellation, failed pump, nonzero
  // exit and a lost supervisor. A queued report can survive these.
  action abort = all {
    s.phase != Blocked, s.phase != Failed, s.phase != QueueFull, not(s.sent),
    s' = { ...s, phase: Failed },
  }
  action finish = all { s.phase == Executing, s' = { ...s, phase: Done } }

  // Independently challenge the receiving boundary. These substitutions
  // describe a broken binding or packet, not peer access to the socket.
  action substitute = all {
    s.phase == Done, not(s.sent), s.origin == Mine, s.payload == Original,
    any {
      s' = { ...s, origin: OtherProcess },
      s' = { ...s, origin: OtherLoan },
      s' = { ...s, payload: Empty },
      s' = { ...s, payload: Short },
      s' = { ...s, payload: OtherEpoch },
      s' = { ...s, sealed: false },
    },
  }

  // Sending an authenticated terminal record is the only effect in
  // this model. The destination still owes independent comparison.
  action notify(fault: str): bool = all {
    s.phase == Done or (s.phase == Queued and fault == "early")
      or (s.phase == Failed and fault == "failed"),
    not(s.sent) or fault == "twice",
    s.origin == Mine or (s.origin == OtherProcess and fault == "command")
      or (s.origin == OtherLoan and fault == "root"),
    s.sealed or fault == "mutable",
    s.payload == Original or s.payload == Changed
      or (s.payload == Empty and fault == "missing")
      or (s.payload == Short and fault == "truncated")
      or (s.payload == OtherEpoch and fault == "epoch"),
    s' = { ...s, sent: true, duplicate: s.sent },
  }

  action step = any {
    measure, enqueue("normal"), execute, finish, abort,
    substitute, notify("normal"), s' = s,
  }
  val noCircularWait = s.phase != Blocked
  val afterExit = s.sent implies s.phase == Done
  val correctRun = s.sent implies s.origin == Mine
  val exact = s.sent implies s.payload == Original
  val immutable = s.sent implies s.sealed
  val once = not(s.duplicate)
  val safe = and { noCircularWait, afterExit, correctRun, exact, immutable, once }

  action inlineWrite = any { step, enqueue("inline") }
  action waitForRoom = any { step, enqueue("blocking") }
  action early = any { step, notify("early") }
  action failed = any { step, notify("failed") }
  action switchProcess = any { step, notify("command") }
  action switchRoot = any { step, notify("root") }
  action mutable = any { step, enqueue("mutable"), rewrite, notify("mutable") }
  action skipFile = any { step, notify("missing") }
  action shortFile = any { step, notify("truncated") }
  action oldEpoch = any { step, notify("epoch") }
  action reuse = any { step, notify("twice") }

  val noLargeSuccess = not(s.large and s.sent)
  val noQueuedFailure = not(s.phase == Failed and s.sealed)
  val noFullQueue = s.phase != QueueFull
}
