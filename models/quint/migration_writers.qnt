// ENG-2310. One outstanding Docker launch and one existing mount.
// The namespace and physical locks stop new Fred submissions. Docker
// can still finish an earlier request after the inventory returns.
// A live mount can survive a rename of its original bind source.
module migrationWriters {
  type Phase = Free | Locked | Checked | Listed | Busy | Scanned | Reading | Done
  type Request = Clear | ByLease | ByInode | OtherLease
  type Access = Absent | Canonical | Retained | NestedAlias | Parent | Unknown | ReadOnly | ReadOnlyParent | FormerParent | LinkedWriter | Unrelated
  type State = {
    phase: Phase, pending: Request, mount: Access,
    renamed: bool, lateWriter: bool, revoked: bool, staleList: bool,
  }
  var s: State
  action init = s' = {
    phase: Free, pending: Clear, mount: Absent, renamed: false,
    lateWriter: false, revoked: false, staleList: false,
  }
  // These two observations can concern different containers.
  action bindAs(a: Access): bool = all {
    s.phase == Free, s.mount == Absent, not(s.renamed),
    s' = { ...s, mount: a },
  }
  action bind = {
    nondet a = Set(Canonical, Retained, NestedAlias, Parent, Unknown, ReadOnly, ReadOnlyParent, FormerParent, LinkedWriter, Unrelated).oneOf()
    bindAs(a)
  }
  action submit = {
    nondet r = Set(ByLease, ByInode, OtherLease).oneOf()
    all {
      s.phase == Free, s.pending == Clear, not(s.lateWriter),
      s' = { ...s, pending: r },
    }
  }
  val conflicting = s.pending == ByLease or s.pending == ByInode
  action finishRequest = all {
    s.pending != Clear, s.phase != Done,
    s' = { ...s, pending: Clear, lateWriter: s.lateWriter or conflicting },
  }
  action reserve = all {
    s.phase == Free, s' = { ...s, renamed: true, phase: Locked },
  }

  // A matching namespace can now have another inode. An unrelated
  // namespace may still name the reserved inode. Check both in the
  // journal before taking the unfiltered inventory.
  action beforeList(fault: str): bool = all {
    s.phase == Locked,
    not(s.revoked) or fault == "revoked",
    s.pending != ByLease or fault == "lease",
    s.pending != ByInode or fault == "inode",
    s' = { ...s, phase: Checked, staleList: s.revoked },
  }
  // Inventory and journal reads take separate snapshots. A prior launch
  // may finish after the list. The two locks prevent new submissions.
  action scan(fault: str): bool = all {
    s.phase == Checked, not(s.lateWriter),
    s.mount != Canonical or (s.renamed and fault == "current"),
    s.mount != Retained or fault == "managed",
    s.mount != NestedAlias or fault == "path",
    s.mount != Parent or fault == "ancestor",
    // A read-only parent may carry a writable child mount.
    s.mount != ReadOnlyParent or fault == "recursive",
    // A nested mount followed the retained root across rename.
    // A fresh directory at its old path can appear entirely disjoint.
    s.mount != FormerParent or (s.renamed and fault == "replacement"),
    // A link through the former name now resolves outside both roots.
    // The bind still reaches the data it covered before retention.
    s.mount != LinkedWriter or (s.renamed and fault == "final"),
    s.mount != Unknown or fault == "ignore",
    s' = { ...s, phase: Listed },
  }
  // Losing custody does not change the Docker list. The second journal
  // read must still establish a current claim before proceeding.
  action revoke = all {
    s.phase == Locked or s.phase == Checked or s.phase == Listed or s.phase == Scanned,
    not(s.revoked),
    s' = { ...s, revoked: true },
  }
  // Model the second durable read independently. Observing a
  // conflicting row is a refusal, not permission for a new launch
  // to enter the reserved namespace.
  action afterList(extraDebt: bool, fault: str): bool = {
    val busy = conflicting or extraDebt
    all {
      s.phase == Listed, not(s.revoked) or fault == "final",
      if (busy and fault != "debt")
        s' = { ...s, phase: Busy }
      else
        s' = { ...s, phase: Scanned, staleList: s.staleList or s.revoked or busy },
    }
  }
  // measureSource must check the live grant again before the first
  // read. This model ends at that boundary.
  action start(skip: bool): bool = all {
    s.phase == Scanned, skip or not(s.revoked), s' = { ...s, phase: Reading },
  }
  action release = all { s.phase != Done, s' = { ...s, phase: Done } }
  action progress = any {
    reserve, beforeList("ok"), scan("ok"), afterList(false, "ok"), start(false),
  }
  action step = any {
    progress, any { bind, submit, finishRequest, revoke, release, afterList(true, "ok"), s' = s },
  }

  val stable = s.phase != Reading or not(s.lateWriter)
  val excluded = s.phase != Reading or Set(Absent, Unrelated, ReadOnly).contains(s.mount)
  val current = s.phase != Reading or not(s.revoked)
  val guarded = not(s.staleList)
  val safe = stable and excluded and current and guarded
  action staleListRequest = any { step, beforeList("revoked") }
  action trustFinalPath = any { step, scan("final") }
  action trustNewPath = any { step, scan("replacement") }
  action trustParentFlag = any { step, scan("recursive") }
  action skipFinal = any { step, afterList(false, "final") }
  action skipDebt = any { step, afterList(true, "debt") }
  action skipStart = any { step, start(true) }
  val noSecondDebt = s.phase != Busy
  val noRevokedScan = not(s.phase == Scanned and s.revoked)
  // Exercise the pending launch finishing specifically after inventory.
  action finishAfterList = all { s.phase == Listed or s.phase == Scanned, finishRequest }
  action skipLease = any { step, beforeList("lease"), finishAfterList }
  action skipInode = any { step, beforeList("inode"), finishAfterList }
  action currentOnly = any { step, scan("current") }
  action managedOnly = any { step, scan("managed") }
  action pathsOnly = any { step, scan("path") }
  // Exercise the parent bind before its ancestor check is omitted.
  action skipParent = any { step, bindAs(Parent), scan("ancestor") }
  action assumeMissing = any { step, scan("ignore") }

  val noLostBefore = not(s.phase == Locked and s.revoked)
  val noHiddenWriter = not(s.phase == Locked and s.renamed and s.mount == LinkedWriter)
  val noMovedChild = not(s.phase == Locked and s.renamed and s.mount == FormerParent)
  val noReadOnlyParent = not(s.phase == Locked and s.mount == ReadOnlyParent)
  val noDisjointLaunch = not(s.phase == Reading and s.pending == OtherLease)
  val noRevokedList = not(s.phase == Listed and s.revoked)
  val noReadOnly = not(s.phase == Reading and s.mount == ReadOnly)
  val noPreviousBind = not(s.phase == Locked and s.renamed and s.mount == Canonical)
  val noLateWriter = not(s.phase == Locked and s.lateWriter)
}
