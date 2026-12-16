// ENG-2312. Refine A's running branch of migration_reservation. One
// prepared intent for release 1, a replacement or maintenance request,
// two durable instances and one independent recovery allowance. The
// callback journal and the retention journal have separate commits.
module migrationLive {
  type Head = Serving | Changing | Closing | Closed
  type Guard = Vacant | Held | Armed | Sealing | Settled | Canceled
  type Retention = Absent | Ordinary | Private | Lost

  type State = {
    head: Head, release: int, guard: Guard, booked: bool, full: bool,
    // A durable permission may still result in a future close.
    maySubmit: bool, cancel: bool, excluded: bool,
    // Once close wins the gate the hold must outlive the entire close.
    promised: bool, row: Retention, recorded: int, moved: int,
    // A volatile reply and a restart during a partial rename.
    reply: bool, resumed: bool, exported: bool,
  }
  var s: State

  action init = all {
    s' = {
      head: Serving, release: 1, guard: Vacant, booked: false, full: false,
      maySubmit: false, cancel: false, excluded: false, promised: false,
      row: Absent, recorded: 0, moved: 0, reply: false,
      resumed: false, exported: false,
    },
  }

  val holding = s.guard == Held or s.guard == Armed
  val protected = holding or s.guard == Sealing or s.guard == Settled
  val closing = s.head == Closing and s.guard == Sealing
  action mutate = all {
    s.head == Serving, not(protected), s' = { ...s, head: Changing },
  }
  action replace = all {
    s.head == Changing, s' = { ...s, head: Serving, release: 2 },
  }
  // A stale read or delayed prepare cannot claim a replacement, a busy
  // head, or the generation for which abort already arrived.
  action pin = all {
    s.guard == Vacant, s.head == Serving, s.release == 1,
    s' = { ...s, guard: Held, booked: true, reply: true },
  }
  action retry = all {
    holding, not(s.cancel), s' = { ...s, reply: true },
  }
  action arm = all {
    s.guard == Held, s.reply,
    s' = { ...s, guard: Armed, maySubmit: true },
  }
  action abort = all {
    val release = s.guard == Held or s.guard == Vacant
    s' = { ...s, cancel: true, guard: if (release) Canceled else s.guard,
           booked: s.booked and not(release), reply: false },
  }
  // Positive definitive exclusion from the integrator is stronger than
  // a fresh ACTIVE observation. It requires a matching prior abort.
  action ruleOutSubmission = all {
    s.guard == Armed, s.cancel,
    s' = { ...s, guard: Canceled, maySubmit: false, booked: false, excluded: true },
  }

  // Expiry can begin even before authorization. Ordinary closes without
  // a migration hold are outside this refinement.
  action close = all {
    s.head == Serving, holding,
    s' = { ...s, head: Closing, guard: Sealing, maySubmit: false,
           promised: true, reply: false },
  }
  action fillHistory = all { s' = { ...s, full: true } }
  action record = all {
    closing, s.recorded < 2,
    s' = { ...s, row: Private, recorded: s.recorded + 1 },
  }
  action rename = all {
    closing, s.moved < s.recorded, s' = { ...s, moved: s.moved + 1 },
  }
  action finish = all {
    closing, s.row == Private, s.moved == 2,
    s' = { ...s, head: Closed, guard: Settled },
  }
  action exportSet = all {
    s.guard == Settled, not(s.cancel),
    s' = { ...s, exported: true },
  }
  action restart = all {
    s' = { ...s, reply: false, resumed: s.resumed or (closing and s.moved == 1) },
  }

  action step = any {
    mutate, replace, pin, retry, arm, abort, ruleOutSubmission, close,
    fillHistory, record, rename, finish, exportSet, restart,
  }
  val exactHead = protected implies (s.release == 1 and s.head != Changing)
  val noResurrection = s.cancel implies s.guard != Held
  val funded = (protected or s.promised or s.maySubmit) implies s.booked
  val stopFenced = s.promised implies (s.guard == Sealing or s.guard == Settled)
  val privateSet = s.promised implies and {
    s.row != Lost, s.row != Ordinary, s.moved <= s.recorded,
    s.recorded > 0 implies s.row == Private,
  }
  val complete = (s.exported or s.guard == Settled) implies and {
    s.head == Closed, s.moved == 2, s.row == Private,
  }
  val safe = and { exactHead, noResurrection, funded, stopFenced, privateSet, complete }
  val neverResumed = not(s.full and s.resumed and s.exported)
  val neverProtectedAbort = not(s.cancel and s.resumed and s.guard == Settled and s.booked)
  val neverExcluded = not(s.excluded and s.guard == Canceled and s.head == Changing and not(s.booked))

  // Each weakening removes a different part of the effect boundary.
  action staleRelease = any {
    step, all { s.guard == Vacant, s.head == Serving, s' = { ...s, guard: Held, booked: true } },
  }
  action checkedBeforePin = any {
    step, all { holding, s' = { ...s, head: Changing } },
  }
  action forgetAbort = any {
    step, all { s.guard == Canceled, s' = { ...s, guard: Vacant } },
  }
  action activeIsEnough = any {
    step, all { s.guard == Armed, s.cancel, s' = { ...s, guard: Canceled, booked: false } },
  }
  action earlyRelease = any {
    step, all { closing, s.cancel, s' = { ...s, guard: Canceled } },
  }
  action refuseOrdinary = any {
    step, all { closing, s.full, s' = { ...s, row: Lost } },
  }
  action ordinaryFirst = any {
    step, all { closing, s' = { ...s, row: Ordinary, recorded: 1 } },
  }
  action renameFirst = any {
    step, all { closing, s.recorded == 0, s' = { ...s, moved: 1 } },
  }
  action partialClose = any {
    step, all { closing, s.moved == 1, s' = { ...s, head: Closed, guard: Settled } },
  }
  action rowIsEnough = any {
    step, all { closing, s.recorded == 2, s' = { ...s, exported: true } },
  }
}
