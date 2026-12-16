// ENG-2313. One private destination volume on one admitted connection.
// Refine the gap between the worker's comparison and a dispatch result.
// The separate prefix model owns drain, durable progress and recovery.
module migrationDurableReceipt {
  type Phase = Receiving | Written | Compared | Applying | Synced | Checked
             | Offered | Returned | Abandoned
  type Barrier = ProjectMarker | RootUpdate | RootSync | ParentSync
  type Damage = Sound | Revoked | ReplacedRoot | ReplacedMarker | Quota
              | Occupant | OtherClaim | Timeout | Writeback | Restart
  type Proof = Exact | OtherAttempt | OtherSetup | OtherProject | WrongLayout
  type State = {
    phase: Phase, damage: Damage, done: Set[Barrier], proof: Proof,
    writerFlushed: bool, measured: bool, metadataStable: bool,
    checked: bool, invalidWrite: bool, outside: bool,
    privateCopy: bool, charged: bool, retired: bool,
  }
  var s: State
  pure val required = Set(ProjectMarker, RootUpdate, RootSync, ParentSync)
  action init = s' = {
    phase: Receiving, damage: Sound, done: Set(), proof: Exact,
    writerFlushed: false, measured: false, metadataStable: false,
    checked: false, invalidWrite: false, outside: false,
    privateCopy: true, charged: true, retired: false,
  }

  // The writer must report its own failures. Reopening and syncing a
  // regular file in the independent reader cannot recover a lost error.
  action finishWriter(flush: bool): bool = all {
    s.phase == Receiving, s.damage == Sound,
    s' = { ...s, phase: Written, writerFlushed: flush },
  }
  // A successful comparison includes an independent, confined flush of
  // regular files and directories, link closure and the tree digest.
  action compare(verified: bool): bool = all {
    s.phase == Written, s.damage == Sound,
    s' = { ...s, phase: Compared, measured: verified },
  }

  // The storage owner checks the same nonzero setup and keeps the
  // original directory and marker open through its last postcheck.
  action enter(proof: Proof): bool = all {
    s.phase == Compared, s.damage == Sound,
    s' = { ...s, phase: Applying, proof: proof },
  }
  // A private directory update orders prior XFS metadata, including
  // symlinks. Its own full sync must follow the update. No shared-mount
  // flush and no traversal of a tenant-controlled link is needed.
  action barrier(fault: str): bool = {
    nondet op = required.exclude(s.done).oneOf()
    all {
      s.phase == Applying, s.damage == Sound or fault == "revoked",
      op != RootSync or s.done.contains(RootUpdate) or fault == "early",
      s' = { ...s, done: s.done.union(Set(op)),
        metadataStable: s.metadataStable or (op == RootSync and s.done.contains(RootUpdate)),
        invalidWrite: s.invalidWrite or s.damage != Sound or s.proof != Exact,
        outside: s.outside or fault == "mount" },
    }
  }
  action finish(omit: Set[Barrier]): bool = all {
    s.phase == Applying, s.damage == Sound,
    required.exclude(omit).subseteq(s.done),
    s' = { ...s, phase: Synced },
  }
  action postcheck(checked: bool): bool = all {
    s.phase == Synced, s.damage == Sound,
    s' = { ...s, phase: Checked, checked: checked },
  }
  // A receipt from an inner callback is never a completed dispatch.
  // The outer check includes the original caller, worker and journal.
  action offer = all {
    s.phase == Checked, s.damage == Sound, s' = { ...s, phase: Offered },
  }
  action accept(ignore: Damage): bool = all {
    s.phase == Offered, s.damage == Sound or s.damage == ignore,
    s' = { ...s, phase: Returned },
  }

  action lose = {
    nondet loss = Set(Revoked, ReplacedRoot, ReplacedMarker, Quota, Occupant,
                      OtherClaim, Timeout, Writeback, Restart).oneOf()
    all {
      s.phase != Returned, s.phase != Abandoned, s.damage == Sound,
      s' = { ...s, damage: loss },
    }
  }
  action abandon = all {
    s.phase != Returned, s.phase != Abandoned, s' = { ...s, phase: Abandoned, retired: true },
  }
  action progress = any {
    finishWriter(true), compare(true), enter(Exact), barrier("ok"), finish(Set()),
    postcheck(true), offer, accept(Sound),
  }
  action step = any { progress, lose, abandon, s' = s }

  val result = s.phase == Returned
  val ordered = result implies (s.writerFlushed and s.measured and s.done == required and s.metadataStable)
  val confined = not(s.outside or s.invalidWrite)
  val exact = result implies (s.proof == Exact and s.checked and s.damage == Sound and not(s.retired))
  val retained = s.privateCopy and s.charged
  val safe = and { ordered, confined, exact, retained }

  action noWriterFlush = any { step, finishWriter(false) }
  action noComparison = any { step, compare(false) }
  action priorAttempt = any { step, enter(OtherAttempt) }
  action copiedSetup = any { step, enter(OtherSetup) }
  action wrongProject = any { step, enter(OtherProject) }
  action wrongLayout = any { step, enter(WrongLayout) }
  action afterLoss = any { step, barrier("revoked") }
  action syncMount = any { step, barrier("mount") }
  action earlySync = any { step, barrier("early") }
  action skipMarker = any { step, finish(Set(ProjectMarker)) }
  action skipUpdate = any {
    step,
    all {
      s.phase == Applying, s.done == Set(ProjectMarker, ParentSync),
      s.damage == Sound, s' = { ...s, phase: Synced, done: s.done.union(Set(RootSync)) },
    },
  }
  action skipRoot = any { step, finish(Set(RootSync)) }
  action skipParent = any { step, finish(Set(ParentSync)) }
  action skipPostcheck = any { step, postcheck(false) }
  action revoked = any { step, accept(Revoked) }
  action foreignRoot = any { step, accept(ReplacedRoot) }
  action foreignMarker = any { step, accept(ReplacedMarker) }
  action limitChanged = any { step, accept(Quota) }
  action occupied = any { step, accept(Occupant) }
  action staleClaim = any { step, accept(OtherClaim) }
  action late = any { step, accept(Timeout) }
  action ioError = any { step, accept(Writeback) }
  action afterCrash = any { step, accept(Restart) }
  action revive = any {
    step, all { s.phase == Abandoned, s.checked, s.damage == Sound, s' = { ...s, phase: Returned } },
  }
  action activate = any { step, all { result, s' = { ...s, privateCopy: false } } }
  action refund = any { step, all { s.phase == Abandoned, s' = { ...s, charged: false } } }

  val noReceipt = not(result)
  val noLateQuotaLoss = not(s.phase == Offered and s.damage == Quota)
  val noPartialAbort = not(s.phase == Abandoned and s.done.size() > 0 and s.done != required)
}
