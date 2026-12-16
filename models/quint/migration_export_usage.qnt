// ENG-2313. Both copies of a held export borrow the same descriptors.
// Counts are relative charges above the mandatory directory and marker.
// The first observation of the selected volume has already passed fit.
module migrationExportUsage {
  type Phase = Ready | Reading | Unavailable | OverLimit
  type Usage = { blocks: int, inodes: int }
  type State = {
    phase: Phase, held: bool, last: Usage, grew: bool, usedAfterClose: bool,
  }
  var s: State
  pure val original = { blocks: 2, inodes: 2 }
  action init = s' = {
    phase: Ready, held: true, last: original, grew: false,
    usedAfterClose: false,
  }

  // Only one observer can read the quota and advance both ceilings.
  // A lost physical reservation is a custody failure even for a demotion.
  action begin = all {
    s.phase == Ready,
    s' = { ...s, phase: if (s.held) Reading else Unavailable },
  }
  action release = all {
    s.held,
    s' = { ...s, held: false },
  }
  action observe(fault: str): bool = {
    nondet b = 1.to(3).oneOf()
    nondet i = 1.to(3).oneOf()
    val blocks = if (fault == "blocks") original.blocks else s.last.blocks
    val inodes = if (fault == "inodes") original.inodes else s.last.inodes
    all {
      s.phase == Reading,
      if (not(s.held) and fault != "late")
        s' = { ...s, phase: if (fault == "fit") OverLimit else Unavailable }
      else if (b > blocks or i > inodes)
        // After a successful fit any increase invalidates the read.
        s' = { ...s, phase: if (fault == "growthFit") OverLimit else Unavailable }
      else
        s' = { ...s, phase: Ready, last: { blocks: b, inodes: i },
          grew: s.grew or b > s.last.blocks or i > s.last.inodes,
          usedAfterClose: s.usedAfterClose or not(s.held) },
    }
  }
  action step = any { begin, release, observe("ok"), s' = s }
  val monotone = not(s.grew)
  val live = not(s.usedAfterClose)
  val classified = s.phase != OverLimit
  val safe = monotone and live and classified
  action originalBlocks = any { step, observe("blocks") }
  action originalInodes = any { step, observe("inodes") }
  action acceptReleased = any { step, observe("late") }
  action misclassifyGrowth = any { step, observe("growthFit") }
  val noGrowth = not(s.phase == Unavailable and s.held)
  action misclassify = any { step, observe("fit") }
  val noReclaim = not(s.phase == Ready and s.held and s.last.blocks == 1 and s.last.inodes == 1)
  val noReleaseDuringRead = not(s.phase == Reading and not(s.held))
  val noOneSidedReclaim = not(s.phase == Ready and s.held and s.last.inodes < s.last.blocks)
}
