// ENG-2310. Refine the last step in migrationConfinement. The loader
// has already pivoted. It must still replace the exact calling thread,
// shed admin rights and account for what crosses each exec boundary.
module migrationExec {
  type Side = Export | Import
  type Phase = Mounted | Reduced | Detached | Prepared | Filtered | Server | Client | Helper | Refused
  type Right = Inspect | ChangeOwner | ChangeMode | KeepGroup | Admin
  type Handle = In | Out | Quiet | BridgeRead | BridgeWrite | Host | Surprise
  // The dedicated credential is installed before the loader starts.
  // Each bad class represents a failed readback, including a partial
  // UID change, differing filesystem IDs or an extra group.
  type Identity = Service | RealRoot | EffectiveRoot | SavedRoot | WrongFS | WrongGroups
  type State = {
    side: Side, phase: Phase, identity: Identity, noGain: bool,
    permitted: Set[Right], effective: Set[Right], ambient: Set[Right],
    inheritable: Set[Right], bounding: Set[Right],
    privateTable: bool, inherit: Set[Handle], filter: bool,
  }
  var s: State

  pure val initial = Set(Inspect, ChangeOwner, ChangeMode, KeepGroup, Admin)
  pure def required(side: Side): Set[Right] =
    if (side == Export) Set(Inspect) else initial.exclude(Set(Admin))
  pure val protocol = Set(In, Out, Quiet)
  pure val bridge = Set(BridgeRead, BridgeWrite, Quiet)
  pure val shared = protocol.union(Set(Host))

  action init = {
    nondet side = Set(Export, Import).oneOf()
    nondet identity = Set(Service, RealRoot, EffectiveRoot, SavedRoot, WrongFS, WrongGroups).oneOf()
    // Either bounding ceiling is possible. Neither grants rights to a
    // non-root thread executing ordinary files on a nosuid mount.
    nondet ceiling = Set(initial, required(Import)).oneOf()
    s' = {
      side: side, phase: Mounted, identity: identity, noGain: false,
      permitted: initial, effective: initial, ambient: initial,
      inheritable: initial, bounding: ceiling,
      privateTable: false, inherit: shared, filter: false,
    }
  }

  // Lowering either permitted or inheritable also lowers ambient.
  action reduce(fault: str): bool = {
    val rights = if (fault == "swap") required(Import) else required(s.side)
    val kept = if (fault == "effectiveOnly") s.permitted else rights
    val pass = if (fault == "keepInheritable") s.inheritable
               else if (fault == "emptyInheritable") Set() else kept
    all {
      s.phase == Mounted,
      or {
        s.identity == Service, fault == "root" and s.identity == EffectiveRoot,
        fault == "real" and s.identity == RealRoot, fault == "saved" and s.identity == SavedRoot,
        fault == "fs" and s.identity == WrongFS, fault == "groups" and s.identity == WrongGroups,
      },
      s' = { ...s, phase: Reduced, noGain: fault != "skipLock",
             permitted: kept, effective: rights, inheritable: pass,
             ambient: if (fault == "clear") Set() else kept.intersect(pass) },
    }
  }

  // Split the order within close_range(UNSHARE | CLOEXEC). Model a
  // competing open even if the implementation forgot to detach.
  action detach = all {
    s.phase == Reduced, s' = { ...s, phase: Detached, privateTable: true },
  }
  action prepare(fault: str): bool = {
    val keep = if (fault == "leak") Set(Host) else Set()
    val desired = if (s.side == Export or fault == "noBridge") protocol else bridge
    all {
      s.phase == Detached or (s.phase == Reduced and fault == "shared"),
      s' = { ...s, phase: Prepared, inherit: desired.union(keep) },
    }
  }
  action siblingOpen = all {
    s.phase == Reduced or s.phase == Detached or s.phase == Prepared or s.phase == Filtered,
    s' = { ...s, inherit: if (s.privateTable) s.inherit else s.inherit.union(Set(Surprise)) },
  }
  val canFilter = s.noGain or Admin.in(s.effective)
  action install = all {
    s.phase == Prepared, canFilter or s.filter, s' = { ...s, phase: Filtered, filter: true },
  }
  // Fault only. A filter installed before shedding Admin can survive a
  // missing no-new-privileges lock. A late unprivileged install would fail.
  action earlyFilter = all {
    s.phase == Mounted, canFilter, s' = { ...s, filter: true },
  }

  // Ordinary executables keep the ambient set. Bound the root fault
  // conservatively, respecting the old permitted ceiling under NNP.
  // Check the identity at the boundary even if exec resets a saved ID.
  val execPermit = {
    val root = s.identity == RealRoot or s.identity == EffectiveRoot
    val fromRoot = s.bounding.union(s.inheritable)
    if (not(root)) s.ambient
    else if (s.noGain) fromRoot.intersect(s.permitted) else fromRoot
  }
  val execEffective = if (s.identity == EffectiveRoot) execPermit else s.ambient
  action execute(fault: str): bool = {
    val nextPhase = if (s.side == Export) Server else Client
    all {
      s.phase == Filtered or (s.phase == Prepared and fault == "noFilter"),
      s' = if (fault == "otherThread")
        { ...s, phase: nextPhase, permitted: initial, effective: initial, inheritable: initial,
          ambient: initial, privateTable: false, inherit: shared, noGain: false, filter: false }
      else { ...s, phase: nextPhase, permitted: execPermit, effective: execEffective },
    }
  }
  // Observe helper entry, before any subsequent runtime actions.
  action helper(drop: bool): bool = all {
    s.phase == Client,
    s' = { ...s, phase: Helper, effective: execEffective, permitted: execPermit,
           inherit: if (drop) s.inherit.exclude(Set(BridgeRead)) else s.inherit },
  }
  val running = s.phase == Server or s.phase == Client or s.phase == Helper
  action refuse = all { not(running), s' = { ...s, phase: Refused } }
  action step = any {
    reduce("ok"), detach, prepare("ok"), siblingOpen, install,
    execute("ok"), helper(false), refuse, s' = s,
  }
  val rightsMatch = running implies and {
    s.noGain, s.filter, s.identity == Service, s.permitted == required(s.side),
    s.effective == required(s.side), s.ambient == required(s.side),
    s.inheritable == required(s.side),
  }
  val exactHandles = running implies
    s.inherit == (if (s.side == Export) protocol else bridge)
  val safe = rightsMatch and exactHandles and (running implies s.privateTable)

  action effectiveOnly = any { step, reduce("effectiveOnly") }
  action keepInheritable = any { step, reduce("keepInheritable") }
  action emptyInheritable = any { step, reduce("emptyInheritable") }
  action wrongRole = any { step, reduce("swap") }
  action allowRoot = any { step, reduce("root") }
  action allowReal = any { step, reduce("real") }
  action allowSaved = any { step, reduce("saved") }
  action allowFS = any { step, reduce("fs") }
  action allowGroups = any { step, reduce("groups") }
  action omitLock = any { step, earlyFilter, reduce("skipLock") }
  action loseAmbient = any { step, reduce("clear") }
  action hostHandle = any { step, prepare("leak") }
  action sharedTable = any { step, prepare("shared") }
  action skipBridge = any { step, prepare("noBridge") }
  action wrongThread = any { step, execute("otherThread") }
  action noFilter = any { step, execute("noFilter") }
  action dropPipe = any { step, helper(true) }

  val noSender = s.phase != Server
  val noHelper = s.phase != Helper
  val noRefusal = not(s.identity == EffectiveRoot and s.phase == Refused)
}
