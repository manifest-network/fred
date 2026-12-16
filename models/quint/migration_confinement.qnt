// ENG-2310. Refine one already claimed launch through the first
// instruction of rsync. The trusted bootstrap has no volume until
// the parent binds it to the original session and lends a pinned root.
// A cancellation may race a delivery already admitted by the kernel.
module migrationConfinement {
  type Role = Send | Receive
  type Phase = Claimed | Waiting | Assigned | Mounted | Restricted | Running | Refused
  type Object = Origin | Stage | Other | Host | Project | Scratch | Submount | Runtime
  type State = {
    role: Role, phase: Phase, live: bool, invalid: bool,
    view: Set[Object], writable: Set[Object], openFds: Set[Object],
    admin: bool, independentNet: bool, propagated: bool, bounded: bool,
  }
  var s: State

  pure def volume(role: Role): Object = if (role == Send) Origin else Stage
  pure def writes(role: Role): Set[Object] = if (role == Send) Set() else Set(Stage)
  action init = {
    nondet role = Set(Send, Receive).oneOf()
    s' = {
      role: role, phase: Claimed, live: true, invalid: false,
      view: Set(Host), writable: Set(Host), openFds: Set(),
      admin: true, independentNet: false, propagated: false, bounded: false,
    }
  }

  // The child is born inside the domain. Only the trusted loader can
  // run here. A missing namespace or cgroup is a refusal, never a
  // reason to start an ordinary process on the host.
  action spawn(fault: str): bool = all {
    s.phase == Claimed, s.live,
    s' = { ...s, phase: Waiting, independentNet: fault != "network",
           bounded: fault != "moveLater" },
  }
  // The check and the decision to submit a single descriptor are the
  // authorization point. Expiry cannot revoke a queued descriptor.
  action lendRoot(fault: str): bool = all {
    s.phase == Waiting, s.live or fault == "late",
    s' = { ...s, phase: Assigned, invalid: not(s.live),
           openFds: Set(if (fault == "path") Other else volume(s.role)) },
  }
  action expire = s' = { ...s, live: false }
  action refuse = all {
    s.phase != Running, s' = { ...s, phase: Refused },
  }

  // A nonrecursive clone excludes nested mounts. Private propagation
  // must precede any changes. Only the receiver's one stage is writable.
  // The trusted runtime contains no credentials or host control files.
  action attach(fault: str): bool = {
    val extra = if (fault == "recursive") Set(Submount) else Set()
    val objects = s.openFds.union(Set(Project, Runtime)).union(extra)
    val data = if (s.role == Send) objects.union(Set(Scratch)) else objects
    all {
      s.phase == Assigned,
      s' = { ...s, phase: Mounted, view: data.union(Set(Host)),
             openFds: s.openFds.union(Set(Host)), propagated: fault == "shared",
             writable: if (s.role == Receive or fault == "write") s.openFds else Set() },
    }
  }
  // Changing the root alone neither revokes old descriptors nor drops
  // capabilities. Model the original objects behind the private masks,
  // not their empty read-only replacements.
  action isolate(fault: str): bool = {
    val removed = Set(Host, Project, Scratch)
    val keep = if (fault == "marker") Set(Project) else
               if (fault == "scratch") Set(Scratch) else
               if (fault == "root") Set(Host) else Set()
    all {
      s.phase == Mounted,
      s' = { ...s, phase: Restricted, view: s.view.exclude(removed.exclude(keep)),
             openFds: if (fault == "inherit") s.openFds else Set(),
             admin: fault == "privileged" },
    }
  }
  // Only the restricted process may parse the tenant protocol. Actual
  // interruption and reconciliation after assignment are separate.
  action execute(check: bool): bool = all {
    s.phase == Restricted or (not(check) and s.phase == Mounted),
    s' = { ...s, phase: Running },
  }
  action step = any {
    spawn("ok"), lendRoot("ok"), attach("ok"), isolate("ok"), execute(true),
    expire, refuse, s' = s,
  }

  val contained = not(s.propagated) and
    ((s.phase != Claimed and s.phase != Refused) implies (s.bounded and s.independentNet))
  val granted = not(s.invalid) and
    (s.phase == Assigned implies s.openFds == Set(volume(s.role)))
  val confined = s.phase == Running implies and {
    not(s.admin), s.openFds == Set(), s.view == Set(Runtime, volume(s.role)),
    s.writable == writes(s.role),
  }
  val safe = and { contained, granted, confined }

  action moveLater = any { step, spawn("moveLater") }
  action hostNetwork = any { step, spawn("network") }
  action lateLoan = any { step, lendRoot("late") }
  action reopenPath = any { step, lendRoot("path") }
  action sharedMount = any { step, attach("shared") }
  action recursive = any { step, attach("recursive") }
  action writableSender = any { step, attach("write") }
  action exposeMarker = any { step, isolate("marker") }
  action exposeScratch = any { step, isolate("scratch") }
  action oldRoot = any { step, isolate("root") }
  action inherited = any { step, isolate("inherit") }
  action keepAdmin = any { step, isolate("privileged") }
  action earlyExec = any { step, execute(false) }

  val noSender = not(s.phase == Running and s.role == Send and s.live)
  val noReceiver = not(s.phase == Running and s.role == Receive and s.live)
  val noStranded = not(s.phase == Assigned and not(s.live) and s.openFds == Set(Stage))
}
