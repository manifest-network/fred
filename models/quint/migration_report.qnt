// ENG-2310. The sender's trusted loader inspects a stopped source.
// It must pass the supervisor a potentially large comparison description
// before exec. The supervisor is busy relaying data until both pumps and
// the child finish. A descriptor fits in a single small control packet.
module migrationReport {
  type Phase = Scanning | Ready | Queued | Executing | Done | Failed | QueueFull | Blocked
  type Payload = Empty | Original | Changed | Short | OtherEpoch
  type Seal = Absent | Fixed | Writable | Substituted
  type Origin = Mine | OtherLoan | OtherProcess
  type Packet = Single | ExtraRights | Truncated | ExtraPacket | TrailingRight | EmptyPacket | HalfClosed | WriterOpen
  type State = {
    phase: Phase, large: bool, room: bool, origin: Origin,
    payload: Payload, seal: Seal, sent: bool, duplicate: bool,
    channelOpen: bool, latePacket: bool, packet: Packet,
  }
  var s: State

  action init = {
    nondet large = Set(false, true).oneOf()
    nondet room = Set(false, true).oneOf()
    s' = {
      phase: Scanning, large: large, room: room, origin: Mine,
      payload: Empty, seal: Absent, sent: false, duplicate: false,
      channelOpen: true, latePacket: false, packet: Single,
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
      s' = { ...s, seal: if (not(fits)) Absent else if (fault == "mutable") Writable else Fixed,
             phase: if (fits) Queued else if (wait) Blocked else QueueFull },
    }
  }
  // A stale writable alias could replace the bytes with a different
  // but well-formed digest of the same epoch.
  action rewrite = all {
    Set(Queued, Executing, Done).contains(s.phase), not(s.sent),
    s.seal == Writable, s' = { ...s, payload: Changed },
  }
  action execute(leakChannel: bool): bool = all {
    s.phase == Queued, s.channelOpen,
    s' = { ...s, phase: Executing, channelOpen: leakChannel },
  }
  // Refusing a second packet at collection cannot prevent rsync
  // inheriting the sending endpoint in the first place.
  action afterExec = all {
    s.phase == Executing, s.channelOpen,
    s' = { ...s, latePacket: true, packet: ExtraPacket },
  }
  // Failure includes a failed exec, cancellation, failed pump, nonzero
  // exit and a lost supervisor. A queued report can survive these.
  action abort = all {
    s.phase != Blocked, s.phase != Failed, s.phase != QueueFull, not(s.sent),
    s' = { ...s, phase: Failed, channelOpen: false },
  }
  action finish = all { s.phase == Executing, s' = { ...s, phase: Done, channelOpen: false } }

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
      // An unsealed replacement tests collection independently.
      // It gives no writer access to the original producer's bytes.
      s' = { ...s, seal: Substituted },
    },
  }

  // Check the control frame independently of its sealed file. A
  // writer on a second endpoint is still a fault after the child exits.
  // A closed peer can leave a zero-byte packet at the front of the
  // queue. A half-closed writer can also look like EOF. Checking for
  // a full hangup and detecting control truncation address different
  // observations. WriterOpen covers an ordinary would-block result.
  action badPacket = all {
    s.phase == Done, not(s.sent), s.packet == Single,
    {
      nondet other = Set(ExtraRights, Truncated, ExtraPacket, TrailingRight, EmptyPacket, HalfClosed, WriterOpen).oneOf()
      s' = { ...s, packet: other }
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
    s.seal == Fixed or fault == "mutable",
    s.packet == Single or (s.packet == ExtraRights and fault == "rights")
      or (s.packet == Truncated and fault == "cut")
      or (s.packet == ExtraPacket and fault == "extra")
      or (s.packet == TrailingRight and fault == "control")
      or (s.packet == EmptyPacket and fault == "empty")
      or (s.packet == HalfClosed and fault == "half")
      or (s.packet == WriterOpen and fault == "writer"),
    s.payload == Original or s.payload == Changed
      or (s.payload == Empty and fault == "missing")
      or (s.payload == Short and fault == "truncated")
      or (s.payload == OtherEpoch and fault == "epoch"),
    s' = { ...s, sent: true, duplicate: s.sent },
  }

  action step = any {
    measure, enqueue("normal"), rewrite, execute(false), afterExec, finish, abort,
    substitute, badPacket, notify("normal"), s' = s,
  }
  val noCircularWait = s.phase != Blocked
  val afterExit = s.sent implies s.phase == Done
  val correctRun = s.sent implies s.origin == Mine
  val exact = s.sent implies s.payload == Original
  val immutable = s.sent implies s.seal == Fixed
  val once = not(s.duplicate)
  val sealedBeforeExec = s.phase == Queued implies s.seal == Fixed
  val closedBeforeExec = s.phase == Executing implies not(s.channelOpen)
  val noLatePacket = not(s.latePacket)
  val intact = s.sent implies s.packet == Single
  val safe = and {
    noCircularWait, afterExit, correctRun, exact, immutable, once,
    sealedBeforeExec, closedBeforeExec, noLatePacket, intact,
  }

  action inlineWrite = any { step, enqueue("inline") }
  action waitForRoom = any { step, enqueue("blocking") }
  action early = any { step, notify("early") }
  action failed = any { step, notify("failed") }
  action switchProcess = any { step, notify("command") }
  action switchRoot = any { step, notify("root") }
  action sealProducer = any { step, enqueue("mutable") }
  action sealReceiver = any { step, notify("mutable") }
  // Both omissions together admit changed but otherwise valid bytes.
  action mutable = any { sealProducer, notify("mutable") }
  action leak = any { step, execute(true) }
  action acceptRights = any { step, notify("rights") }
  action acceptTruncation = any { step, notify("cut") }
  action acceptExtra = any { step, notify("extra") }
  // After the valid packet a zero-byte receive may still discard
  // ancillary rights, signalled by MSG_CTRUNC.
  action ignoreControl = any { step, notify("control") }
  action trustHangup = any { step, notify("empty") }
  action trustShutdown = any { step, notify("half") }
  action acceptWriter = any { step, notify("writer") }
  action skipFile = any { step, notify("missing") }
  action shortFile = any { step, notify("truncated") }
  action oldEpoch = any { step, notify("epoch") }
  action reuse = any { step, notify("twice") }

  val noLargeSuccess = not(s.large and s.sent)
  val noQueuedFailure = not(s.phase == Failed and s.seal == Fixed)
  val noFullQueue = s.phase != QueueFull
}
