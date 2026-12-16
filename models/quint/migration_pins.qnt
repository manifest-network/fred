// ENG-2313. Hold the two local inodes continuously from synchronous
// setup through the storage postcheck and one receiving action. The
// setup callback can finish before the storage authority attests it.
module migrationPins {
  type Object = Root | Marker
  type Phase = Setup | Pending | Attested | Using | Closed
  // A replacement with a recycled number fools a device/inode comparison.
  // A bind mount can retain both numbers even with the files pinned.
  // Mount-confined child resolution alone misses a bind of the parent.
  type Identity = Original | Different | Recycled | Mounted | ParentMounted
  type State = {
    phase: Phase, held: Set[Object], identity: Identity, ready: bool,
    calls: int, unauthorized: bool, wrong: bool,
  }
  var s: State
  pure val both = Set(Root, Marker)
  action init = s' = {
    phase: Setup, held: Set(), identity: Original, ready: true,
    calls: 0, unauthorized: false, wrong: false,
  }

  // The setup owner still holds both originals while it creates the
  // independent read handles. A partial failure cannot expose either.
  action pin(fault: str): bool = all {
    s.phase == Setup,
    s' = { ...s, phase: Pending, held:
      if (fault == "root") Set(Marker) else if (fault == "marker") Set(Root) else both },
  }
  action attest = all {
    s.phase == Pending, s.ready,
    s' = { ...s, phase: Attested },
  }
  // Model changing one entry. A number cannot be reused until its
  // last open reference is gone. The grant and booking models cover
  // the independent checks at actual worker creation and submission.
  action swap = {
    nondet file = both.oneOf()
    nondet outcome = Set(Different, Recycled, Mounted, ParentMounted).oneOf()
    all {
      s.phase == Pending or s.phase == Attested,
      s.identity == Original,
      outcome != Recycled or not(s.held.contains(file)),
      s' = { ...s, identity: outcome },
    }
  }
  // Loss of the storage scope, allocation or initial quota before the
  // callback. This callback is not the later worker submission.
  action revoke = all {
    s.phase != Closed, s' = { ...s, ready: false },
  }
  action handoff(fault: str): bool = all {
    s.phase == Attested or (fault == "early" and s.phase == Pending)
      or (fault == "again" and s.phase == Using)
      or (fault == "escaped" and s.phase == Closed),
    s.ready or fault == "expired",
    s.identity == Original or s.identity == Recycled
      or (fault == "bind" and s.identity == Mounted)
      or (fault == "parent" and s.identity == ParentMounted)
      or (fault == "changed" and s.identity == Different),
    s.calls < 2,
    s' = { ...s, phase: Using, calls: s.calls+1,
           unauthorized: s.unauthorized or s.phase != Attested or not(s.ready),
           wrong: s.wrong or s.identity != Original },
  }
  // Successful return, refusal, an uncertain storage postcheck or a
  // panic all close local handles. This transition never refunds space.
  action release(leak: bool): bool = all {
    s.phase != Closed,
    s' = { ...s, phase: Closed, held: if (leak) s.held else Set() },
  }
  action closeDuringUse = all {
    s.phase == Using, s' = { ...s, held: Set() },
  }
  action step = any {
    pin("both"), attest, swap, revoke, handoff("checked"), release(false), s' = s,
  }

  val authorized = not(s.unauthorized)
  val original = not(s.wrong)
  val once = s.calls <= 1
  val pinned = (s.phase != Setup and s.phase != Closed) implies s.held == both
  val released = s.phase == Closed implies s.held == Set()
  val safe = and { authorized, original, once, pinned, released }

  action reuseRoot = any { step, pin("root") }
  action reuseMarker = any { step, pin("marker") }
  action bindParent = any { step, handoff("parent") }
  action mountOver = any { step, handoff("bind") }
  action staleName = any { step, handoff("changed") }
  action beforeAttestation = any { step, handoff("early") }
  action skipRecheck = any { step, handoff("expired") }
  action duplicate = any { step, handoff("again") }
  action escaped = any { step, handoff("escaped") }
  action earlyClose = any { step, closeDuringUse }
  action lostHandle = any { step, release(true) }

  val noUse = s.phase != Using
  val noFinished = not(s.phase == Closed and s.calls == 1)
  val noRefusal = not(s.phase == Closed and s.identity == Mounted and s.calls == 0)
}
