// ENG-2312. Refine the close branch of migration_live. The callback,
// retention and release journals commit independently. The execution proof
// is volatile. One other request competes for the last source journal slot.
module migrationClose {
  type Phase = Ready | Guarded | Closing | Closed
  type Slot = Free | Reserved | Occupied | Other
  type Row = Missing | Sealing | Ordinary | Bound
  type State = {
    phase: Phase, slot: Slot, row: Row, release: bool, resolvedBy: int, offered: int, boundTo: int,
    generation: int, receipt: int, stopped: bool, moved: int,
    restarted: bool, lostAnswer: bool, grant: bool,
  }
  var s: State

  action init = all {
    s' = { phase: Ready, slot: Free, row: Missing, release: true, resolvedBy: 0, offered: 0, boundTo: 0,
           generation: 0, receipt: 0, stopped: false, moved: 0,
           restarted: false, lostAnswer: false, grant: false },
  }
  action pin = all {
    s.phase == Ready, s.slot == Free, s' = { ...s, phase: Guarded, slot: Reserved },
  }
  action takeSlot = all { s.slot == Free, s' = { ...s, slot: Other } }
  action begin = all {
    s.phase == Guarded,
    s' = { ...s, phase: Closing, generation: 1 },
  }
  action stop = all { s.phase == Closing, s' = { ...s, stopped: true } }
  // Persist the complete set expected from physical inventory before
  // moving even one member. Neither a retry nor a full ordinary history
  // may turn this into a locally restorable generation.
  action protect = all {
    s.phase == Closing, s.stopped, s.slot == Reserved,
    s' = { ...s, slot: Occupied, row: Sealing },
  }
  action rename = all {
    s.phase == Closing, s.row == Sealing, s.moved < 2,
    s' = { ...s, moved: s.moved + 1 },
  }
  action attest = all {
    s.phase == Closing, s.row == Sealing, s.moved == 2, s.stopped,
    s' = { ...s, receipt: s.generation },
  }
  action retry = all {
    s.phase == Closing, s.generation == 1, s' = { ...s, generation: 2 },
  }
  val current = s.receipt == s.generation and s.generation > 0
  action retireRelease = all {
    s.phase == Closing, current,
    s' = { ...s, release: false },
  }
  // Keep the evidence actually used at settlement. Retrying can leave
  // the prior receipt in flight after release retirement.
  action resolve(check: bool): bool = all {
    s.phase == Closing, not(s.release), s.receipt > 0, not(check) or current,
    s' = { ...s, phase: Closed, resolvedBy: s.receipt, receipt: 0 },
  }
  action restart = all {
    s' = { ...s, receipt: 0, offered: 0,
           restarted: s.restarted or (s.phase == Closing and not(s.release)),
           lostAnswer: s.lostAnswer or (s.phase == Closed and s.row == Sealing) },
  }
  // 1 identifies this close, 2 a valid receipt for another close.
  // Both may arrive and be replayed in either order.
  action offer = all {
    s.phase == Closed, s.row == Sealing,
    nondet id = Set(1, 2).oneOf()
    s' = { ...s, offered: id },
  }
  action seal(check: bool): bool = all {
    s.phase == Closed, s.row == Sealing, s.offered > 0,
    not(check) or s.offered == 1,
    s' = { ...s, row: Bound, boundTo: s.offered },
  }
  // In this model grant means eligibility for the next stage. Host and
  // chain attestations for an actual export are separate obligations.
  action claim = all {
    s.row == Bound, s' = { ...s, grant: true },
  }
  action step = any {
    pin, takeSlot, begin, stop, protect, rename, attest, retry,
    retireRelease, resolve(true), restart, offer, seal(true), claim,
  }
  val funded = s.phase != Ready implies (s.slot == Reserved or s.slot == Occupied)
  val exclusive = s.phase != Ready implies s.row != Ordinary
  val intact = not(s.release) implies and {
    s.stopped, s.moved == 2, s.slot == Occupied, s.row == Sealing or s.row == Bound,
  }
  val terminal = s.phase == Closed implies (not(s.release) and s.resolvedBy == s.generation)
  val settled = (s.row == Bound or s.grant) implies (s.phase == Closed and s.boundTo == 1)
  val safe = and { funded, exclusive, intact, terminal, settled }
  val neverForeign = s.offered != 2
  val neverStale = not(s.phase == Closing and not(s.release) and s.receipt > 0 and not(current))
  val neverResumed = not(s.restarted and s.generation == 2 and s.grant)
  val neverReplayed = not(s.lostAnswer and s.grant)

  action stealSlot = any {
    step, all { s.slot == Reserved, s' = { ...s, slot: Other } },
  }
  action ordinaryRetry = any {
    step, all { s.phase == Closing, s.generation == 2, s' = { ...s, row: Ordinary } },
  }
  action retirePartial = any {
    step, all { s.phase == Closing, s.moved == 1, s' = { ...s, release: false } },
  }
  action trustOldExecution = any { step, resolve(false) }
  action skipRetirement = any {
    step, all { s.phase == Closing, current, s' = { ...s, phase: Closed, resolvedBy: s.receipt } },
  }
  action missingMeansClosed = any {
    step, all { s.restarted, s.row == Sealing, s' = { ...s, row: Bound } },
  }
  action trustOtherClose = any { step, seal(false) }
}
