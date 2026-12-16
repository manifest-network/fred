// ENG-2310. Refine one already claimed launch through the first
// instruction of rsync. The trusted bootstrap has no volume until
// the parent binds it to the original session and lends a pinned root.
// A cancellation may race a delivery already admitted by the kernel.
module migrationConfinement {
  type Role = Send | Receive
  type Phase = Claimed | Waiting | Bound | Queued | Assigned | Detached | Namespaced | Private | Mounted | Restricted | Running | Refused
  type Object = Origin | Stage | Other | Host | Project | Scratch | Submount | Runtime | Mask
  type Binding = Unbound | Exact | OtherChild | OtherSession | OtherSocket
  type Flag = NoDev | NoSuid | NoExec | NoFollow
  type State = {
    role: Role, phase: Phase, grant: bool, session: bool, invalid: bool,
    binding: Binding, loans: int, lateReceipt: bool,
    flags: Set[Flag], noNewPrivs: bool,
    view: Set[Object], writable: Set[Object], openFds: Set[Object],
    admin: bool, independentNet: bool, mountNs: bool, changedMounts: bool,
    propagated: bool, bounded: bool,
  }
  var s: State

  pure def volume(role: Role): Object = if (role == Send) Origin else Stage
  pure def writes(role: Role): Set[Object] = if (role == Send) Set() else Set(Stage)
  action init = {
    nondet role = Set(Send, Receive).oneOf()
    s' = {
      role: role, phase: Claimed, grant: true, session: true, invalid: false,
      binding: Unbound, loans: 0, lateReceipt: false, flags: Set(), noNewPrivs: false,
      view: Set(Host), writable: Set(Host), openFds: Set(),
      admin: true, independentNet: false, mountNs: false, changedMounts: false,
      propagated: false, bounded: false,
    }
  }

  val live = s.grant and s.session

  // The child is born inside the domain. Only the trusted loader can
  // run here. A missing namespace or cgroup is a refusal, never a
  // reason to start an ordinary process on the host.
  action spawn(fault: str): bool = all {
    s.phase == Claimed, s.grant or fault == "late", s.session or fault == "closed",
    s' = { ...s, phase: Waiting, independentNet: fault != "network",
           bounded: fault != "moveLater", invalid: s.invalid or not(live),
           openFds: if (fault == "earlyRoot") Set(volume(s.role)) else Set() },
  }
  // Compare the child, the paired transport and the local endpoint
  // independently. A refused binding cannot admit a descriptor.
  action bind(fault: str): bool = {
    nondet who = Set(Exact, OtherChild, OtherSession, OtherSocket).oneOf()
    val allow = who == Exact or (who == OtherChild and fault == "child")
      or (who == OtherSession and fault == "session")
      or (who == OtherSocket and fault == "socket")
    all {
      s.phase == Waiting, s.grant or fault == "late", s.session or fault == "closed",
      s' = { ...s, phase: if (allow) Bound else Refused, binding: who,
             invalid: s.invalid or (allow and not(live)) },
    }
  }
  // Check the short grant and the original session deadline at
  // submission. Expiry cannot revoke an already queued descriptor.
  action lendRoot(fault: str): bool = all {
    s.phase == Bound or (s.phase == Waiting and fault == "skip")
      or (s.phase == Queued and fault == "again"),
    s.grant or fault == "late", s.session or fault == "closed",
    s' = { ...s, phase: Queued, invalid: s.invalid or not(live), loans: s.loans + 1 },
  }
  action receive(fault: str): bool = all {
    s.phase == Queued,
    s' = { ...s, phase: Assigned, lateReceipt: not(live),
           openFds: Set(if (fault == "path") Other else volume(s.role)) },
  }
  action expire = any {
    s' = { ...s, grant: false },
    s' = { ...s, session: false },
  }
  action refuse = all {
    s.phase != Running, s' = { ...s, phase: Refused },
  }

  // The pinned sources are still in the original namespace. Prepare
  // detached clones there. Creating them does not change the host view.
  action detach = all {
    s.phase == Assigned, s' = { ...s, phase: Detached },
  }
  action unshare = all {
    s.phase == Detached, s' = { ...s, phase: Namespaced, mountNs: true },
  }
  // Changing propagation is itself a mount mutation. Both this and a
  // direct attachment must be safe even if the loader refuses later.
  action privatize(check: bool): bool = all {
    s.phase == Namespaced or (not(check) and s.phase == Detached),
    s' = { ...s, phase: Private, changedMounts: true },
  }

  // A nonrecursive clone excludes nested mounts. Only the receiver's
  // one stage is writable. The trusted runtime contains no host secrets.
  action attach(fault: str): bool = {
    // Each flag represents its presence on every applicable mount.
    // Runtime needs nodev and nosuid. Data and masks need all four.
    val omitted = if (fault == "devices") Set(NoDev)
                  else if (fault == "setid") Set(NoSuid)
                  else if (fault == "exec") Set(NoExec)
                  else if (fault == "links") Set(NoFollow) else Set()
    val otherWrites = if (fault == "runtime") Set(Runtime)
                      else if (fault == "mask") Set(Mask) else Set()
    val extra = if (fault == "recursive") Set(Submount) else Set()
    val objects = s.openFds.union(Set(Project, Runtime)).union(extra)
    val data = if (s.role == Send) objects.union(Set(Scratch)) else objects
    all {
      s.phase == Private or (s.phase == Namespaced and fault == "shared")
        or (s.phase == Detached and fault == "host"),
      s' = { ...s, phase: Mounted, view: data.union(Set(Host)), changedMounts: true,
             openFds: s.openFds.union(Set(Host)), propagated: s.phase != Private,
             flags: Set(NoDev, NoSuid, NoExec, NoFollow).exclude(omitted),
             writable: otherWrites.union(if (s.role == Receive or fault == "write") s.openFds else Set()) },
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
             admin: fault == "privileged", noNewPrivs: fault != "newPrivs" },
    }
  }
  // Only the restricted process may parse the tenant protocol. Actual
  // interruption and reconciliation after assignment are separate.
  action execute(check: bool): bool = all {
    s.phase == Restricted or (not(check) and s.phase == Mounted),
    s' = { ...s, phase: Running },
  }
  action step = any {
    spawn("ok"), bind("ok"), lendRoot("ok"), receive("ok"), detach, unshare,
    privatize(true), attach("ok"), isolate("ok"), execute(true),
    expire, refuse, s' = s,
  }

  val contained = (s.changedMounts implies s.mountNs) and not(s.propagated) and
    ((s.phase != Claimed and s.phase != Refused) implies (s.bounded and s.independentNet))
  val granted = and {
    not(s.invalid), s.loans <= 1,
    s.loans > 0 implies s.binding == Exact,
    (s.phase == Waiting or s.phase == Bound or s.phase == Queued) implies s.openFds == Set(),
    s.phase == Assigned implies s.openFds == Set(volume(s.role)),
  }
  val confined = s.phase == Running implies and {
    not(s.admin), s.openFds == Set(), s.view == Set(Runtime, volume(s.role)),
    s.writable == writes(s.role), s.noNewPrivs,
    s.flags == Set(NoDev, NoSuid, NoExec, NoFollow),
  }
  val safe = and { contained, granted, confined }

  action moveLater = any { step, spawn("moveLater") }
  action hostNetwork = any { step, spawn("network") }
  action inheritedRoot = any { step, spawn("earlyRoot") }
  action otherChild = any { step, bind("child") }
  action otherSession = any { step, bind("session") }
  action otherSocket = any { step, bind("socket") }
  action lateSpawn = any { step, spawn("late") }
  action closedSpawn = any { step, spawn("closed") }
  action lateBind = any { step, bind("late") }
  action closedBind = any { step, bind("closed") }
  action unbound = any { step, lendRoot("skip") }
  action repeatLoan = any { step, lendRoot("again") }
  action closedLoan = any { step, lendRoot("closed") }
  action lateLoan = any { step, lendRoot("late") }
  action reopenPath = any { step, receive("path") }
  action hostPropagation = any { step, privatize(false) }
  action hostMount = any { step, attach("host") }
  action sharedMount = any { step, attach("shared") }
  action recursive = any { step, attach("recursive") }
  action writableSender = any { step, attach("write") }
  action writableRuntime = any { step, attach("runtime") }
  action writableMask = any { step, attach("mask") }
  action useDevices = any { step, attach("devices") }
  action allowSetID = any { step, attach("setid") }
  action execData = any { step, attach("exec") }
  action followLinks = any { step, attach("links") }
  action gainPrivileges = any { step, isolate("newPrivs") }
  action exposeMarker = any { step, isolate("marker") }
  action exposeScratch = any { step, isolate("scratch") }
  action oldRoot = any { step, isolate("root") }
  action inherited = any { step, isolate("inherit") }
  action keepAdmin = any { step, isolate("privileged") }
  action earlyExec = any { step, execute(false) }

  val noSender = not(s.phase == Running and s.role == Send and live)
  val noReceiver = not(s.phase == Running and s.role == Receive and live)
  val noStranded = not(s.phase == Assigned and s.lateReceipt and s.openFds == Set(Stage))
  val noStrandedSource = not(s.phase == Assigned and s.lateReceipt and s.openFds == Set(Origin))
  val noExpiredRun = not(s.phase == Running and not(s.grant) and s.session and s.lateReceipt)
  val noClosedRun = not(s.phase == Running and s.grant and not(s.session) and s.lateReceipt)
  val noLostAck = not(s.phase == Refused and s.loans == 1 and s.openFds == Set(volume(s.role)))
}
