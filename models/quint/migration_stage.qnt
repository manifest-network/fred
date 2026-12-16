// ENG-2313. Refine the lifetime of one destination XFS project ID.
// Begin with an exact, charged worker claim. The transfer digest in the
// private name commits to the receiving host, volume and generation.
// The import model supplies whole-set verification and the mutually
// exclusive commit and abort decisions. The launch model supplies drain.
module migrationStage {
  type Name = Missing | Hidden | Final
  type Phase = Claimed | Sealed | Committed | Published | Aborting | Released
  type Check = Marker | Inherit | Blocks | Inodes
  type Recovery = NoneYet | BeforeStamp | WithChild | LostRename | KeptRename | LostUnlink | KeptUnlink
  type State = {
    phase: Phase,
    visible: Name, stable: Name, // directory entry and last parent sync
    registered: bool, // local allocator, rebuilt on supervisor restart
    stamped: bool,    // XFS state installed before a possible unlink
    charged: bool,    // XFS still has usage or a limit for this ID
    competitor: bool, // ordinary creation reused this ID
    checked: Set[Check],
    started: bool, writing: bool, exited: bool, verified: bool,
    wrongEffect: bool, recovered: Recovery,
  }
  var s: State
  pure val required = Set(Marker, Inherit, Blocks, Inodes)
  action init = s' = {
    phase: Claimed, visible: Missing, stable: Missing, registered: false,
    stamped: false, charged: false, competitor: false, checked: Set(),
    started: false, writing: false, exited: false, verified: false,
    wrongEffect: false, recovered: NoneYet,
  }

  // Reserve a vacant ID before exclusive mkdir. No project mutation
  // until the name carrying the allocation is parent-durable.
  action create = all {
    s.phase == Claimed, not(s.competitor), not(s.registered), not(s.charged),
    s.visible == Missing, s.stable == Missing,
    s' = { ...s, visible: Hidden, registered: true },
  }
  action syncParent = s' = { ...s, stable: s.visible }
  // Model separately visible readbacks, including partial setup after
  // restart. Conservatively allow every order. Only a complete set can
  // grant access, regardless of the return values of setup commands.
  action stamp(wait: bool): bool = {
    nondet resource = required.oneOf()
    all {
      s.phase == Claimed, s.visible == Hidden, not(s.started),
      s.stable == Hidden or not(wait),
      s' = { ...s, checked: s.checked.union(Set(resource)),
             stamped: s.stamped or resource != Marker,
             charged: s.charged or resource != Marker },
    }
  }
  // Attempt 2 is current. Attempt 1 has the same project ID.
  // Each check stands for current, exact readback. Values from another
  // attempt cannot be substituted, even if the project ID is identical.
  action receive(needed: Set[Check], checkAttempt: bool): bool = {
    nondet attempt = Set(1, 2).oneOf()
    all {
      attempt == 2 or not(checkAttempt),
      s.phase == Claimed, s.visible == Hidden, s.stable == Hidden, not(s.started),
      needed.subseteq(s.checked),
      s' = { ...s, started: true, writing: true,
             wrongEffect: s.wrongEffect or attempt != 2 },
    }
  }
  action exitChild = all {
    s.writing, s' = { ...s, writing: false, exited: true },
  }
  // A power loss can stop a child without a successful supervised exit.
  // An interrupted import is still charged and can only be aborted.
  action seal(checkExit: bool): bool = all {
    s.phase == Claimed, s.started, not(s.writing), s.checked == required,
    s.exited or not(checkExit),
    // Independent successful check and sync of the whole import.
    s' = { ...s, verified: true, phase: Sealed },
  }
  action commit = all {
    s.phase == Sealed, s' = { ...s, phase: Committed },
  }

  // An ambiguous rename is reconciled by checking both names and the
  // original inode under the same decision. Only this owner can rename.
  action rename(checkDecision: bool): bool = all {
    s.phase == Committed or (not(checkDecision) and s.phase == Sealed),
    s.visible == Hidden,
    s' = { ...s, visible: Final },
  }
  action publish(wait: bool): bool = all {
    s.phase == Committed, s.visible == Final, s.stable == Final or not(wait),
    s' = { ...s, phase: Published },
  }
  action abort = all {
    s.phase == Claimed or s.phase == Sealed,
    s' = { ...s, phase: Aborting },
  }
  action unlink(fault: str): bool = {
    nondet attempt = Set(1, 2).oneOf()
    all {
      attempt == 2 or fault == "stale",
      s.phase == Aborting or (fault == "sweep" and s.phase == Claimed),
      s.visible == Hidden, not(s.writing) or fault == "active",
      s' = { ...s, visible: Missing, checked: Set(),
             wrongEffect: s.wrongEffect or s.phase != Aborting or s.writing or attempt != 2 },
    }
  }

  // Unlinked usage may be pinned by an open descriptor. The kernel
  // exclusion remains independent of the namespace until it drains.
  action settled = all {
    s.visible == Missing, s.charged,
    s' = { ...s, charged: false },
  }
  action release(wait: bool): bool = all {
    s.phase == Aborting, s.visible == Missing, not(s.charged),
    s.stable == Missing or not(wait),
    s' = { ...s, phase: Released, registered: false },
  }
  action ordinary(checkKernel: bool): bool = all {
    not(s.registered), not(s.charged) or not(checkKernel),
    s' = { ...s, competitor: true },
  }

  // Scan before ordinary allocation and make the observed namespace
  // durable. In particular, after an unsynced unlink a process restart
  // sees absence even though a later power loss could revive the name.
  // Power loss can keep either side of a pending directory mutation.
  action restart(power: bool, fault: str): bool = {
    nondet seen = (if (power) Set(s.visible, s.stable) else Set(s.visible)).oneOf()
    // A lost unlink also revives the stamped inode. Even if usage
    // drained during the volatile absence, recheck it after retry.
    val revived = seen == Hidden and s.visible == Missing and s.stamped
    val event =
      if (s.visible == Final and s.stable == Hidden and power)
        (if (seen == Hidden) LostRename else KeptRename)
      else if (s.visible == Missing and s.stable == Hidden and power)
        (if (seen == Hidden) LostUnlink else KeptUnlink)
      else if (s.writing and not(power)) WithChild
      else if (seen == Hidden and s.phase == Claimed and s.checked == Set()) BeforeStamp
      else s.recovered
    s' = { ...s, visible: seen, stable: if (fault == "skipSync") s.stable else seen,
      registered: seen != Missing and (seen != Hidden or fault != "skipHidden"),
      charged: s.charged or (revived and fault != "loseCharge"),
      writing: s.writing and not(power), recovered: event,
    }
  }
  action step = any {
    create, syncParent, stamp(true), receive(required, true), exitChild, seal(true),
    commit, rename(true), publish(true), abort, unlink("normal"), settled,
    release(true), ordinary(true), restart(true, "normal"), restart(false, "normal"),
  }
  val reserved = (s.visible != Missing or s.stable != Missing) implies s.registered
  val exclusive = s.competitor implies and {
    not(s.charged), not(s.registered), s.visible == Missing, s.stable == Missing,
  }
  val anchored = s.checked != Set() implies s.stable != Missing
  val enforced = s.writing implies and {
    s.checked == required, s.charged, s.visible == Hidden, s.stable == Hidden,
  }
  val custody = (s.visible == Final or s.stable == Final) implies and {
    s.verified, not(s.writing), s.phase == Committed or s.phase == Published,
  }
  val durable = s.phase == Published implies s.visible == Final and s.stable == Final
  val reclaimed = s.phase == Released implies and {
    not(s.writing), s.visible == Missing, s.stable == Missing, not(s.charged),
  }
  val authorized = not(s.wrongEffect)
  val chargedWhenPresent = (s.stamped and s.visible != Missing) implies s.charged
  val supervised = s.verified implies s.exited
  val safe = and {
    reserved, exclusive, anchored, enforced, custody, durable, reclaimed,
    authorized, chargedWhenPresent, supervised,
  }

  action forgetCharge = any { step, restart(true, "loseCharge") }
  action acceptCrash = any { step, seal(false) }

  action earlyStamp = any { step, stamp(false) }
  action noMarker = any { step, receive(required.exclude(Set(Marker)), true) }
  action noInherit = any { step, receive(required.exclude(Set(Inherit)), true) }
  action noBlocks = any { step, receive(required.exclude(Set(Blocks)), true) }
  action noInodes = any { step, receive(required.exclude(Set(Inodes)), true) }
  action wrongAttempt = any { step, receive(required, false) }
  action earlyRename = any { step, rename(false) }
  action earlyPublish = any { step, publish(false) }
  action orphanSweep = any { step, unlink("sweep") }
  action staleCleanup = any { step, unlink("stale") }
  action busyCleanup = any { step, unlink("active") }
  action earlyRelease = any { step, release(false) }
  action noScan = any { step, restart(false, "skipHidden") }
  action noBarrier = any { step, restart(false, "skipSync") }
  action reuseCharged = any { step, ordinary(false) }

  // Require complete paths through each recovery case, including ID
  // reuse after a discarded import and both possible rename outcomes.
  val noRestoredStage = not(s.recovered == BeforeStamp and s.phase == Published)
  val noSupervisedExit = not(s.recovered == WithChild and s.exited and s.phase == Published)
  val noRetryRename = not(s.recovered == LostRename and s.phase == Published)
  val noConfirmedRename = not(s.recovered == KeptRename and s.phase == Published)
  val noRetryUnlink = not(s.recovered == LostUnlink and s.started and s.phase == Released and s.competitor)
  val noConfirmedUnlink = not(s.recovered == KeptUnlink and s.started and s.phase == Released and s.competitor)
}
