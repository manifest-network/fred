// ENG-2310. Refine the last step in migrationConfinement. The loader
// has already pivoted. It must still replace the exact calling thread,
// shed admin rights and account for what crosses each exec boundary.
module migrationExec {
  type Side = Export | Import
  type Phase = Mounted | Reduced | Prepared | Filtered | Server | Client | Helper | Refused
  type Right = Inspect | ChangeOwner | ChangeMode | KeepGroup | Admin
  type Handle = In | Out | Quiet | BridgeRead | BridgeWrite | Host | Surprise
  type State = {
    side: Side, phase: Phase, root: bool, noGain: bool,
    permitted: Set[Right], effective: Set[Right], ambient: Set[Right],
    privateTable: bool, inherit: Set[Handle], filter: bool,
  }
  var s: State

  pure val initial = Set(Inspect, ChangeOwner, ChangeMode, KeepGroup, Admin)
  pure def required(side: Side): Set[Right] =
    if (side == Export) Set(Inspect) else initial.exclude(Set(Admin))
  pure val protocol = Set(In, Out, Quiet)
  pure val bridge = Set(BridgeRead, BridgeWrite, Quiet)

  action init = {
    nondet side = Set(Export, Import).oneOf()
    nondet root = Set(true, false).oneOf()
    s' = {
      side: side, phase: Mounted, root: root, noGain: false,
      permitted: initial, effective: initial, ambient: initial,
      privateTable: false, inherit: protocol.union(Set(Host)), filter: false,
    }
  }

  // Setting only the effective set leaves other ways to carry rights
  // through exec. Require an ordinary non-root identity at this boundary.
  action reduce(fault: str): bool = {
    val rights = if (fault == "swap") required(Import) else required(s.side)
    val kept = if (fault == "effectiveOnly") s.permitted else rights
    all {
      s.phase == Mounted, not(s.root) or fault == "root",
      s' = { ...s, phase: Reduced, noGain: fault != "skipLock",
             permitted: kept, effective: rights,
             ambient: if (fault == "clear") Set() else kept },
    }
  }
  // The sender speaks directly over standard streams. Only the receiver
  // reserves the two dedicated descriptors needed by the local helper.
  action prepare(fault: str): bool = {
    val keep = if (fault == "leak") Set(Host) else Set()
    val desired = if (s.side == Export or fault == "noBridge") protocol else bridge
    all {
      s.phase == Reduced,
      s' = { ...s, phase: Prepared, privateTable: fault != "shared",
             inherit: desired.union(keep) },
    }
  }
  // A flag sweep alone can race another thread opening a descriptor.
  action siblingOpen = all {
    s.phase == Prepared or s.phase == Filtered,
    s' = { ...s, inherit: if (s.privateTable) s.inherit else s.inherit.union(Set(Surprise)) },
  }
  action install = all {
    s.phase == Prepared, s' = { ...s, phase: Filtered, filter: true },
  }

  // A trusted ordinary executable receives the ambient set. The root
  // fault conservatively admits the old bounding set. A receiver starts
  // a second fixed binary which inherits the same confinement.
  action execute(fault: str): bool = {
    val processPhase = if (s.side == Export) Server else Client
    val rights = if (s.root or fault == "otherThread") initial else s.ambient
    all {
      s.phase == Filtered or (s.phase == Prepared and fault == "noFilter"),
      s' = { ...s, phase: processPhase, permitted: rights, effective: rights },
    }
  }
  action helper(drop: bool): bool = all {
    s.phase == Client,
    s' = { ...s, phase: Helper, effective: s.ambient, permitted: s.ambient,
           inherit: if (drop) s.inherit.exclude(Set(BridgeRead)) else s.inherit },
  }
  val running = s.phase == Server or s.phase == Client or s.phase == Helper
  action refuse = all { not(running), s' = { ...s, phase: Refused } }
  action step = any {
    reduce("ok"), prepare("ok"), siblingOpen, install,
    execute("ok"), helper(false), refuse, s' = s,
  }
  val rightsMatch = running implies and {
    s.noGain, s.filter, not(s.root), s.permitted == required(s.side),
    s.effective == required(s.side), s.ambient == required(s.side),
  }
  val exactHandles = running implies
    s.inherit == (if (s.side == Export) protocol else bridge)
  val safe = rightsMatch and exactHandles

  action effectiveOnly = any { step, reduce("effectiveOnly") }
  action wrongRole = any { step, reduce("swap") }
  action allowRoot = any { step, reduce("root") }
  action omitLock = any { step, reduce("skipLock") }
  action loseAmbient = any { step, reduce("clear") }
  action hostHandle = any { step, prepare("leak") }
  action sharedTable = any { step, prepare("shared") }
  action skipBridge = any { step, prepare("noBridge") }
  action wrongThread = any { step, execute("otherThread") }
  action noFilter = any { step, execute("noFilter") }
  action dropPipe = any { step, helper(true) }

  val noSender = s.phase != Server
  val noHelper = s.phase != Helper
  val noRefusal = not(s.root and s.phase == Refused)
}
