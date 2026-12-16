// ENG-2313. Refine migrationImport for one-volume grants. A destination
// keeps its full charge until a drained abort is completely reclaimed.
// One authenticated set, two durable instances and up to three epochs.
// The source and destination epoch fences serialize grants. A stage is
// an exact (ordinal, epoch) and all observations refer to that set.
module migrationPrefix {
  type Member = (int, int)
  type Phase = Open | Writing | Dirty | Sealed | Committed | Aborting | Released
  // Witness only. Follow the second member of a specific two-epoch
  // commit through loss and reconstruction of a synced comparison.
  type Recovery = Initial | Compared | Invalidated | Rechecked
  type State = {
    phase: Phase, epoch: int, volume: int,
    trees: Set[Member], exact: Set[Member], synced: Set[Member],
    // The durable prefix is independent of the latest worker phase.
    prefix: Set[Member],
    observed: Set[Member], // completed, authenticated comparisons
    discarded: Set[Member],
    recovery: Recovery, rebootedAfterOne: bool, lostSecond: bool, retired: bool,
  }
  var s: State
  pure val volumes = Set(1, 2)
  pure def ordinals(ms: Set[Member]): Set[int] = ms.map(m => m._1)
  val current = (s.volume, s.epoch)
  val pending = s.phase == Writing or s.phase == Dirty
  val nextVolume = s.prefix.size() + 1
  val holdsAll = ordinals(s.prefix) == volumes

  action init = s' = {
    phase: Open, epoch: 0, volume: 0, trees: Set(), exact: Set(),
    synced: Set(), prefix: Set(), observed: Set(), discarded: Set(),
    recovery: Initial, rebootedAfterOne: false, lostSecond: false, retired: false,
  }

  // Retiring an unused grant can advance the fence without adding
  // a volume. It must never erase the earlier successful prefix.
  action retire(keep: bool): bool = all {
    s.phase == Open, s.epoch < 3,
    s' = { ...s, epoch: s.epoch + 1, retired: true,
           prefix: if (keep) s.prefix else Set() },
  }
  action launch(check: bool): bool = {
    nondet v = volumes.oneOf()
    all {
      s.phase == Open, s.epoch < 3, v == nextVolume or not(check),
      s' = { ...s, phase: Writing, epoch: s.epoch + 1, volume: v },
    }
  }
  // A crashed supervisor can leave an empty directory, a partial file
  // or a finished tree. The independent kernel guard proves writer exit.
  action write = {
    nondet complete = Set(true, false).oneOf()
    all {
      s.phase == Writing,
      s' = { ...s, trees: s.trees.union(Set(current)),
             exact: if (complete) s.exact.union(Set(current)) else s.exact.exclude(Set(current)) },
    }
  }
  action drain = all {
    s.phase == Writing, s' = { ...s, phase: Dirty },
  }
  action compare = all {
    s.phase == Dirty, s.exact.contains(current),
    s' = { ...s, observed: s.observed.union(Set(current)),
           recovery: if (current != (2, 2) or not(s.synced.contains(current))) s.recovery
             else if (s.recovery == Invalidated or s.recovery == Rechecked) Rechecked
             else Compared },
  }
  action sync = all {
    s.phase == Dirty, s.trees.contains(current),
    s' = { ...s, synced: s.synced.union(Set(current)) },
  }
  // Commit progress with settlement of the latest attempt. A prior
  // comparison may still be delivered for the same ordinal after retry.
  action accept(fault: str): bool = {
    nondet proof = s.observed.oneOf()
    all {
      s.phase == Dirty, proof._1 == s.volume,
      proof == current or fault == "stale",
      s.synced.contains(current) or fault == "volatile",
      s' = { ...s, phase: Open, prefix: s.prefix.union(Set(current)) },
    }
  }
  action discard(removed: bool): bool = all {
    s.phase == Dirty,
    s' = { ...s, phase: Open, discarded: s.discarded.union(Set(current)),
           trees: if (removed) s.trees.exclude(Set(current)) else s.trees,
           exact: s.exact.exclude(Set(current)), synced: s.synced.exclude(Set(current)) },
  }
  // Require a fresh, whole-set inspection before sealing. The individual
  // entries were already verified and made durable before acknowledgment.
  action seal(whole: bool): bool = all {
    s.phase == Open, holdsAll or (not(whole) and s.prefix.size() == 1),
    s.prefix == s.trees, s.prefix == s.synced, s.prefix == s.exact,
    s' = { ...s, phase: Sealed },
  }
  action commit = all {
    s.phase == Sealed, s' = { ...s, phase: Committed },
  }
  action abort = all {
    s.phase == Open or s.phase == Sealed,
    s' = { ...s, phase: Aborting },
  }
  action removeLast = {
    nondet m = s.prefix.oneOf()
    all {
      s.phase == Aborting, m._1 == s.prefix.size(),
      s' = { ...s, prefix: s.prefix.exclude(Set(m)), trees: s.trees.exclude(Set(m)),
             exact: s.exact.exclude(Set(m)), synced: s.synced.exclude(Set(m)) },
    }
  }
  action refund(fault: str): bool = all {
    s.phase == Aborting,
    s.prefix == Set() or fault == "early" or fault == "treesOnly",
    s.trees == Set() or fault == "early" or fault == "prefixOnly",
    s' = { ...s, phase: Released },
  }

  // A power loss can leave an unsynced tree present but incomplete.
  // Invalidate its pre-crash check before any new sync. A previously
  // discarded attempt's late proof still illustrates the replay risk.
  action crash(invalidate: bool): bool = s' = {
    ...s, phase: if (s.phase == Writing) Dirty else s.phase,
    exact: s.exact.intersect(s.synced),
    observed: if (invalidate and pending) s.observed.exclude(Set(current)) else s.observed,
    recovery: if (invalidate and pending and current == (2, 2) and
                  s.observed.contains(current) and s.recovery != Initial)
                Invalidated else s.recovery,
    rebootedAfterOne: s.rebootedAfterOne or (s.prefix.size() == 1 and s.phase == Open),
    lostSecond: s.lostSecond or (pending and s.volume == 2 and
                s.observed.contains(current) and not(s.synced.contains(current))),
  }

  action step = any {
    retire(true), launch(true), write, drain, compare, sync, accept("exact"),
    discard(true), seal(true), commit, abort, removeLast, refund("normal"), crash(true),
  }
  val ordered = and {
    s.prefix.size() == ordinals(s.prefix).size(),
    s.prefix.forall(m => m._1 <= s.prefix.size() and m._2 <= s.epoch),
    pending implies s.volume == nextVolume,
  }
  val recoverable = s.prefix.subseteq(s.exact) and s.prefix.subseteq(s.synced)
  val accounted = s.trees.subseteq(if (pending) s.prefix.union(Set(current)) else s.prefix)
  val complete = (s.phase == Sealed or s.phase == Committed) implies and {
    holdsAll, s.trees == s.prefix, s.exact == s.prefix, s.synced == s.prefix,
  }
  val funded = s.phase == Released implies s.trees == Set() and s.prefix == Set()
  val safe = and { ordered, recoverable, accounted, complete, funded }

  action overwritePrefix = any { step, retire(false) }
  action outOfOrder = any { step, launch(false) }
  action oldProof = any { step, accept("stale") }
  action skipSync = any { step, accept("volatile") }
  action reuseVolatileProof = any { step, crash(false) }
  action forgetDirty = any { step, discard(false) }
  action firstOnly = any { step, seal(false) }
  action refundPrefix = any { step, refund("early") }
  // Even if a discard incorrectly leaves its tree behind, the distinct
  // physical emptiness check at refund must still block release.
  action refundForgotten = any { forgetDirty, refund("prefixOnly") }

  // Complementary control. A crash after physical removal can leave a
  // recorded cleanup obligation. Replaying removeLast settles it. Check
  // funding alone here, since this fault intentionally loses a tree.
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

  val noDurableRecheck = not(s.phase == Committed and s.recovery == Rechecked and
    s.prefix == Set((1, 1), (2, 2)))
  val noRestartCommit = not(s.phase == Committed and s.rebootedAfterOne and
    s.prefix == Set((1, 1), (2, 2)))
  val noLostSecondRetry = not(s.phase == Committed and s.lostSecond and
    s.discarded.contains((2, 2)) and s.prefix == Set((1, 1), (2, 3)))
  val noRetiredGap = not(s.phase == Committed and s.retired and
    s.prefix == Set((1, 1), (2, 3)))
  val noAbortAfterPartialRetry = not(s.phase == Released and s.lostSecond and
    s.discarded.contains((2, 2)) and s.epoch == 2)
}
