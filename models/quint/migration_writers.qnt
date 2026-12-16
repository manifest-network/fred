// ENG-2310. One outstanding Docker launch and one existing mount.
// The namespace and physical locks stop new Fred submissions. Docker
// can still finish an earlier request after the inventory returns.
// A live mount can survive a rename of its original bind source.
module migrationWriters {
  type Phase = Free | Locked | Scanned | Reading | Done
  type Request = Clear | ByLease | ByInode | OtherLease
  type Access = Absent | Canonical | Retained | NestedAlias | Parent | Unknown | ReadOnly | Unrelated
  type State = {
    phase: Phase, pending: Request, mount: Access,
    renamed: bool, lateWriter: bool,
  }
  var s: State
  action init = s' = {
    phase: Free, pending: Clear, mount: Absent, renamed: false,
    lateWriter: false,
  }
  // These two observations can concern different containers.
  action bind = {
    nondet a = Set(Canonical, Retained, NestedAlias, Parent, Unknown, ReadOnly, Unrelated).oneOf()
    all {
      s.phase == Free, s.mount == Absent, not(s.renamed),
      s' = { ...s, mount: a },
    }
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
  action scan(fault: str): bool = all {
    s.phase == Locked,
    s.pending != ByLease or fault == "lease",
    s.pending != ByInode or fault == "inode",
    not(s.lateWriter),
    s.mount != Canonical or (s.renamed and fault == "current"),
    s.mount != Retained or fault == "managed",
    s.mount != NestedAlias or fault == "path",
    s.mount != Parent or fault == "ancestor",
    s.mount != Unknown or fault == "ignore",
    s' = { ...s, phase: Scanned },
  }
  action start = all {
    s.phase == Scanned, s' = { ...s, phase: Reading },
  }
  action release = all { s.phase != Done, s' = { ...s, phase: Done } }
  action step = any { bind, submit, reserve, finishRequest, scan("ok"), start, release, s' = s }

  val stable = s.phase != Reading or not(s.lateWriter)
  val excluded = s.phase != Reading or Set(Absent, Unrelated, ReadOnly).contains(s.mount)
  val safe = stable and excluded
  action skipLease = any { step, scan("lease") }
  action skipInode = any { step, scan("inode") }
  action currentOnly = any { step, scan("current") }
  action managedOnly = any { step, scan("managed") }
  action pathsOnly = any { step, scan("path") }
  action skipParent = any { step, scan("ancestor") }
  action assumeMissing = any { step, scan("ignore") }

  val noDisjointLaunch = not(s.phase == Reading and s.pending == OtherLease)
  val noReadOnly = not(s.phase == Reading and s.mount == ReadOnly)
  val noPreviousBind = not(s.phase == Locked and s.renamed and s.mount == Canonical)
  val noLateWriter = not(s.phase == Locked and s.lateWriter)
}
