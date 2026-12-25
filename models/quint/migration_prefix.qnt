// ENG-2313. One authenticated set, two durable volumes, three epochs.
// Keep the entire destination booking through drain and reclamation.
// A member is identified by both its ordinal and its exact attempt.
module migrationPrefix {
  type Member = (int, int)
  type Phase = Open | Writing | Dirty | Orphaned | Drained | Sealed | Committed | Aborting | Released
  type State = {
    phase: Phase, epoch: int, volume: int,
    trees: Set[Member], exact: Set[Member], synced: Set[Member],
    prefix: Set[Member], inspected: Set[Member],
    // A delayed response can still arrive after its authority is lost.
    responses: Set[Member], compared: bool, stale: bool,
    discarded: Set[Member], interrupted: Set[Member],
    rebootedAfterOne: bool, rebootedFull: bool, lostSecond: bool,
    lostSynced: bool, retired: bool,
  }
  var s: State
  pure val volumes = Set(1, 2)
  pure def ordinals(ms: Set[Member]): Set[int] = ms.map(m => m._1)
  val current = (s.volume, s.epoch)
  val pending = s.phase == Writing or s.phase == Dirty
  val quarantined = s.phase == Orphaned or s.phase == Drained
  val nextVolume = s.prefix.size() + 1
  val holdsAll = ordinals(s.prefix) == volumes

  action init = s' = {
    phase: Open, epoch: 0, volume: 0, trees: Set(), exact: Set(),
    synced: Set(), prefix: Set(), inspected: Set(), responses: Set(),
    compared: false, stale: false, discarded: Set(), interrupted: Set(),
    rebootedAfterOne: false, rebootedFull: false, lostSecond: false,
    lostSynced: false, retired: false,
  }
  action retire(keep: bool): bool = all {
    s.phase == Open, s.epoch < 3,
    s' = { ...s, epoch: s.epoch + 1, retired: true, inspected: Set(),
           prefix: if (keep) s.prefix else Set() },
  }
  action startVolume(v: int): bool = all {
    s.phase == Open, s.epoch < 3, volumes.contains(v),
    s' = { ...s, phase: Writing, epoch: s.epoch + 1, volume: v, inspected: Set() },
  }
  action launch = startVolume(nextVolume)
  // A crash can leave an empty directory, a partial file or a finished tree.
  action write(finished: bool): bool = all {
    s.phase == Writing,
    s' = { ...s, trees: s.trees.union(Set(current)),
           exact: if (finished) s.exact.union(Set(current)) else s.exact.exclude(Set(current)) },
  }
  action drain = all {
    s.phase == Writing, s' = { ...s, phase: Dirty },
  }
  action compare = all {
    s.phase == Dirty, s.exact.contains(current),
    s' = { ...s, responses: s.responses.union(Set(current)), compared: true },
  }
  action sync = all {
    s.phase == Dirty, s.compared,
    s' = { ...s, synced: s.synced.union(Set(current)) },
  }
  // Settle the exact drained attempt and record its durable member together.
  action accept(proof: Member, fault: str): bool = all {
    s.phase == Dirty, s.compared, s.responses.contains(proof), proof._1 == s.volume,
    proof == current or fault == "stale",
    s.synced.contains(current) or fault == "volatile",
    s' = { ...s, phase: Open, prefix: s.prefix.union(Set(current)),
           stale: proof != current, compared: false },
  }
  action record = accept(current, "exact")

  // Even a warm restart with all cached bytes intact loses the right
  // to report a receipt. A surviving writer is possible until a fresh
  // group inspection proves drain. A synced tree alone is never a record.
  action crash(power: bool, invalidate: bool): bool = s' = {
    ...s, phase: if (pending or quarantined) Orphaned else s.phase,
    exact: if (power) s.exact.intersect(s.synced) else s.exact,
    interrupted: if (pending) s.interrupted.union(Set(current)) else s.interrupted,
    compared: s.compared and not(invalidate),
    // Before seal the inspection is volatile. A sealed set is durable.
    inspected: if (s.phase == Open) Set() else s.inspected,
    rebootedAfterOne: s.rebootedAfterOne or (s.prefix.size() == 1 and s.phase == Open),
    rebootedFull: s.rebootedFull or (holdsAll and s.phase == Open),
    lostSecond: s.lostSecond or (pending and current == (2, 2) and
                s.compared and not(s.synced.contains(current))),
    lostSynced: s.lostSynced or (pending and current == (2, 2) and s.synced.contains(current)),
  }
  action proveDrain = all {
    s.phase == Orphaned, s' = { ...s, phase: Drained },
  }
  action discard(removed: bool): bool = all {
    s.phase == Dirty or s.phase == Drained,
    s' = { ...s, phase: Open, discarded: s.discarded.union(Set(current)), compared: false,
           trees: if (removed) s.trees.exclude(Set(current)) else s.trees,
           exact: s.exact.exclude(Set(current)), synced: s.synced.exclude(Set(current)) },
  }
  // Reopen only committed members, never a name discovered in a scan.
  action inspect(m: Member): bool = all {
    s.phase == Open, s.prefix.contains(m), s.trees.contains(m),
    s.synced.contains(m), s.exact.contains(m),
    s' = { ...s, inspected: s.inspected.union(Set(m)) },
  }
  action seal(fault: str): bool = all {
    s.phase == Open, holdsAll or (fault == "first" and s.prefix.size() == 1),
    s.prefix == s.trees, s.prefix == s.synced, s.prefix == s.exact,
    s.inspected == s.prefix or fault == "skip",
    s' = { ...s, phase: Sealed },
  }
  action commit = all { s.phase == Sealed, s' = { ...s, phase: Committed } }
  action abort = all {
    s.phase == Open or s.phase == Sealed,
    s' = { ...s, phase: Aborting, inspected: Set() },
  }
  action remove(m: Member): bool = all {
    s.phase == Aborting, s.prefix.contains(m), m._1 == s.prefix.size(),
    s' = { ...s, prefix: s.prefix.exclude(Set(m)), trees: s.trees.exclude(Set(m)),
           exact: s.exact.exclude(Set(m)), synced: s.synced.exclude(Set(m)) },
  }
  action removeLast = { nondet m = s.prefix.oneOf() remove(m) }
  action refund(fault: str): bool = all {
    s.phase == Aborting,
    s.prefix == Set() or fault == "early" or fault == "treesOnly",
    s.trees == Set() or fault == "early" or fault == "prefixOnly",
    s' = { ...s, phase: Released },
  }
  action step = any {
    retire(true), launch, write(true), write(false), drain, compare, sync, record,
    crash(true, true), crash(false, true), proveDrain, discard(true),
    { nondet m = s.prefix.oneOf() inspect(m) },
    seal("whole"), commit, abort, removeLast, refund("normal"), s' = s,
  }
  val ordered = and {
    s.prefix.size() == ordinals(s.prefix).size(),
    s.prefix.forall(m => m._1 <= s.prefix.size() and m._2 <= s.epoch),
    (pending or quarantined) implies s.volume == nextVolume,
  }
  val recoverable = and {
    s.prefix.subseteq(s.exact), s.prefix.subseteq(s.synced), not(s.stale),
    s.prefix.intersect(s.interrupted) == Set(),
    s.compared implies (s.phase == Dirty and s.exact.contains(current)),
    s.interrupted.exclude(s.discarded) == (if (quarantined) Set(current) else Set()),
  }
  val accounted = s.trees.subseteq(if (pending or quarantined) s.prefix.union(Set(current)) else s.prefix)
  val complete = (s.phase == Sealed or s.phase == Committed) implies and {
    holdsAll, s.trees == s.prefix, s.exact == s.prefix, s.synced == s.prefix, s.inspected == s.prefix,
  }
  val funded = s.phase == Released implies s.trees == Set() and s.prefix == Set()
  val safe = and { ordered, recoverable, accounted, complete, funded }

  action overwritePrefix = any { step, retire(false) }
  action outOfOrder = any { step, { nondet v = volumes.oneOf() startVolume(v) } }
  action oldProof = any { step, { nondet proof = s.responses.oneOf() accept(proof, "stale") } }
  action skipSync = any { step, accept(current, "volatile") }
  action reuseVolatileProof = any { step, crash(true, false) }
  action reconstruct = all {
    s.phase == Drained, s.synced.contains(current), s.exact.contains(current),
    s' = { ...s, phase: Open, prefix: s.prefix.union(Set(current)) },
  }
  action trustUnrecorded = any { step, reconstruct }
  action skipDrain = any { step, all { s.phase == Orphaned, s' = { ...s, phase: Open } } }
  action forgetDirty = any { step, discard(false) }
  action firstOnly = any { step, seal("first") }
  action skipInspection = any { step, seal("skip") }
  action refundPrefix = any { step, refund("early") }
  // A missed physical removal must still block refund, even if unrecorded.
  action refundForgotten = any { forgetDirty, refund("prefixOnly") }
  // Physical removal can leave a recorded cleanup obligation on crash.
  action splitCleanup = any {
    step,
    {
      nondet m = s.prefix.oneOf()
      all {
        s.phase == Aborting, m._1 == s.prefix.size(), s.trees.contains(m),
        s' = { ...s, trees: s.trees.exclude(Set(m)),
               exact: s.exact.exclude(Set(m)), synced: s.synced.exclude(Set(m)) },
      }
    },
  }
  action refundUnrecorded = any { splitCleanup, refund("treesOnly") }
  val noDurableRecheck = not(s.phase == Committed and s.rebootedFull and
    s.prefix == Set((1, 1), (2, 2)))
  val noRestartCommit = not(s.phase == Committed and s.rebootedAfterOne and
    s.prefix == Set((1, 1), (2, 2)))
  val retried = s.phase == Committed and s.discarded.contains((2, 2)) and s.prefix == Set((1, 1), (2, 3))
  val noLostSecondRetry = not(retried and s.lostSecond)
  val noLostSyncedRetry = not(retried and s.lostSynced)
  val noRetiredGap = not(s.phase == Committed and s.retired and s.prefix == Set((1, 1), (2, 3)))
  val noAbortAfterPartialRetry = not(s.phase == Released and s.lostSecond and
    s.discarded.contains((2, 2)) and s.epoch == 2)
}
