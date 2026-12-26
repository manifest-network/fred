// ENG-2313. Destination only. Start with an unsealed, charged booking.
// A stamp names the entire owner, its transfer checkpoint and the
// separately advancing reader revision. The ordered reader abstracts
// all per-member comparisons. It runs under one local exclusion scope.
// No database lock spans the pass. A crash loses that scope and answer.
module migrationPrivateSeal {
  type Phase = Lookup | Comparing | Observed | Writing | Readback | Reported | Refused | Unknown
  type Stamp = { owner: int, retired: int, revision: int }
  type Input = Complete | LaterUnused | Partial | Dirty | ReaderHeld | WrongBooking
  type Result = Compared | Mismatch | Missing | Unscoped
  type Change = Stable | Replaced | Retired | ReadAgain | Unfinished | Blocked | LostStorage | Canceled
  type Reply = Exact | Unavailable | Different | Absent
  type State = {
    phase: Phase, input: Input, row: Stamp, checked: Stamp,
    answer: Result, change: Change, live: bool, busy: bool,
    captured: int, stopped: bool,
    seal: Stamp, writes: int, passes: int, restarted: bool, lost: bool,
    unsafeWrite: bool, received: Reply, charged: bool, privateCopy: bool,
  }
  var s: State
  pure val empty = { owner: 0, retired: 0, revision: 0 }
  action start(i: Input): bool = s' = {
    phase: Lookup, input: i, row: { owner: if (i == WrongBooking) 2 else 1,
      retired: if (i == LaterUnused) 2 else 1, revision: if (i == ReaderHeld) 1 else 0 },
    busy: i == Dirty or i == ReaderHeld, captured: 0, stopped: false,
    checked: empty, answer: Missing, change: Stable, live: false,
    seal: empty, writes: 0, passes: 0, restarted: false, lost: false,
    unsafeWrite: false, received: Absent, charged: true, privateCopy: true,
  }
  action init = {
    nondet i = Set(Complete, LaterUnused, Partial, Dirty, ReaderHeld, WrongBooking).oneOf()
    start(i)
  }
  val terminal = Set(Reported, Refused, Unknown).contains(s.phase)
  val durable = s.seal != empty
  val invocation = if (s.restarted) 2 else 1

  // An identical retry can read back an existing seal. Unsealed work
  // always starts a new scoped pass, even after a successful comparison.
  action open(skip: bool): bool = all {
    s.phase == Lookup,
    s' = if (durable) { ...s, phase: Readback }
         else if ((s.input != Partial and s.row.owner == 1 and not(s.busy)) or skip) { ...s, phase: Comparing, live: true }
         else { ...s, phase: Refused },
  }
  action lookup = open(false)
  action scan(a: Result, trust: bool): bool = {
    // Two members, each with its own claim and retirement. Unscoped
    // means an old observation from outside this storage scope.
    val successor = { ...s.row, revision: s.row.revision + 4 }
    all {
      s.phase == Comparing,
      s' = if (a == Compared or trust)
           { ...s, phase: Observed, row: successor, checked: successor, answer: a, captured: invocation, passes: s.passes + 1 }
           else { ...s, phase: Refused, live: false, answer: a },
    }
  }
  action compare = {
    nondet a = Set(Compared, Mismatch, Missing, Unscoped).oneOf()
    scan(a, false)
  }
  // Independent interference after the last reader, before the
  // transaction. An extra retired reader leaves the same owner. An
  // unfinished claim advances once and remains busy. An accounting
  // block needs no change at all to the checkpoint or reader revision.
  action interfere(d: Change): bool = all {
    s.phase == Observed, s.change == Stable, d != Stable,
    s' = { ...s, change: d, live: d != LostStorage, busy: d == Blocked or d == Unfinished,
      row: match d {
        | Replaced => { ...s.row, owner: 2 }
        | Retired => { ...s.row, retired: s.row.retired + 1 }
        | Unfinished => { ...s.row, revision: s.row.revision + 1 }
        | ReadAgain => { ...s.row, revision: s.row.revision + 2 }
        | _ => s.row
      } },
  }
  action change = {
    nondet d = Set(Replaced, Retired, ReadAgain, Unfinished, Blocked, LostStorage, Canceled).oneOf()
    interfere(d)
  }
  // Model the check at write admission, separate from the outcome.
  // After admission the transaction serializes all owner changes.
  action enter(ignore: Change): bool = {
    val allowed = and {
      s.row.owner == s.checked.owner or ignore == Replaced,
      s.row.retired == s.checked.retired or ignore == Retired,
      s.row.revision == s.checked.revision or (ignore == ReadAgain and not(s.busy))
         or (ignore == Unfinished and s.busy),
      not(s.busy) or ignore == Blocked or (ignore == Unfinished and s.row.revision == s.checked.revision + 1),
      s.change != Canceled or ignore == Canceled,
      s.live or ignore == LostStorage,
    }
    val valid = and {
      Set(Complete, LaterUnused).contains(s.input), s.row.owner == 1, not(s.busy),
      s.answer == Compared, s.change == Stable, s.captured == invocation,
      s.checked == s.row, s.live,
    }
    all {
      s.phase == Observed,
      s' = if (allowed) { ...s, phase: Writing, unsafeWrite: not(valid) }
           else { ...s, phase: Refused, live: false },
    }
  }
  action admit = enter(Stable)
  pure def commit(v: State): State =
    { ...v, seal: v.checked, writes: v.writes + 1, phase: Readback, live: false }
  action finish(applied: bool): bool = all {
    s.phase == Writing,
    s' = if (applied) commit(s) else { ...s, phase: Unknown, live: false },
  }
  action write = any { finish(true), finish(false) }

  // A lost acknowledgement and a crash in an ambiguous transaction
  // both require reading the journal. Neither permits a cached reply.
  action restart(applied: bool, reuse: bool): bool = {
    val after = if (applied) commit(s) else s
    all {
      not(s.restarted), not(terminal) or s.phase == Unknown,
      not(applied) or s.phase == Writing,
      not(reuse) or (s.phase == Observed and s.change == Stable),
      s' = { ...after, restarted: true, phase: if (reuse) Observed else Lookup,
        lost: after.seal != empty, checked: if (reuse) s.checked else empty,
        live: reuse, answer: if (reuse) s.answer else Missing, stopped: false, change: Stable },
    }
  }
  action crash = any { restart(false, false), restart(true, false) }
  // Cancellation after admission need not prevent the durable write.
  // A fresh invocation can still recover the exact original result.
  action cancel = all {
    s.phase == Writing or s.phase == Readback, not(s.stopped),
    s' = { ...s, stopped: true },
  }
  action reply(r: Reply, trust: bool): bool = {
    val exact = r == Exact and durable and s.seal == s.row and not(s.stopped)
    all {
      s.phase == Readback,
      s' = if (exact or trust) { ...s, phase: Reported, received: r }
           else { ...s, phase: Unknown },
    }
  }
  action confirm = {
    nondet r = Set(Exact, Unavailable, Different, Absent).oneOf()
    reply(r, false)
  }
  action step = any { lookup, compare, change, admit, write, confirm, crash, cancel, s' = s }

  val scoped = not(s.unsafeWrite) and (s.phase == Comparing implies and {
    Set(Complete, LaterUnused).contains(s.input), not(s.busy), s.row.owner == 1,
  })
  val once = s.writes <= 1 and (durable == (s.writes == 1))
  val frozen = durable implies (s.row == s.seal and not(s.live))
  val honest = s.phase == Reported implies and {
    s.received == Exact, not(s.stopped), s.writes == 1, s.row == s.seal,
  }
  val closed = terminal implies not(s.live)
  val retained = s.charged and s.privateCopy
  val safe = and { scoped, once, frozen, honest, closed, retained }

  action bypass(i: Input): bool = any { step, all { s.input == i, open(true) } }
  action partial = bypass(Partial)
  action dirty = bypass(Dirty)
  action readerHeld = bypass(ReaderHeld)
  action wrongBooking = bypass(WrongBooking)
  action mismatch = any { step, scan(Mismatch, true) }
  action lostResult = any { step, scan(Missing, true) }
  action oldObservation = any { step, scan(Unscoped, true) }
  action differentOwner = any { step, enter(Replaced) }
  action laterGrant = any { step, enter(Retired) }
  action laterReader = any { step, enter(ReadAgain) }
  action unfinished = any { step, enter(Unfinished) }
  action accounting = any { step, enter(Blocked) }
  action lostExclusion = any { step, enter(LostStorage) }
  action expired = any { step, enter(Canceled) }
  action cached = any { step, restart(false, true) }
  action lateReply = any { step, all { s.stopped, reply(Exact, true) } }
  action repeatWrite = all {
    s.phase == Readback, s.lost, s' = { ...s, writes: s.writes + 1 },
  }
  action doubleWrite = any { step, repeatWrite }
  action newRetirement = all { durable, s' = { ...s, row: { ...s.row, retired: s.row.retired + 1 } } }
  action reopen = any { step, newRetirement }
  action replyBeforeWrite = all { s.phase == Writing, s' = { ...s, phase: Reported, live: false } }
  action earlyReply = any { step, replyBeforeWrite }
  action trustUnavailable = any { step, reply(Unavailable, true) }
  action trustOther = any { step, reply(Different, true) }
  action trustAbsent = any { step, reply(Absent, true) }
  action dropCharge = all { durable, s' = { ...s, charged: false } }
  action refund = any { step, dropCharge }
  action exposeCopy = all { durable, s' = { ...s, privateCopy: false } }
  action expose = any { step, exposeCopy }

  val noCanceledCommit = not(s.phase == Unknown and durable and s.stopped)
  val noPendingOwner = not(s.restarted and s.phase == Refused and s.row.owner == 2 and s.passes > 0)
  val noPendingWorker = not(s.restarted and s.phase == Refused and s.busy and s.row.revision == 5)
  val noBlocked = not(s.phase == Refused and s.change == Blocked and s.row == s.checked)
  val noSuccess = not(s.phase == Reported and not(s.restarted))
  val noRetired = not(s.phase == Reported and s.input == LaterUnused)
  val noRecovery = not(s.lost and s.phase == Reported and s.passes == 1)
  val noRetry = not(s.restarted and s.phase == Reported and s.passes == 2)
  val noUnknown = not(s.phase == Unknown and durable)
  val noRollback = not(s.phase == Unknown and not(durable))
  val noLateReader = not(s.phase == Refused and s.change == ReadAgain)

  temporal settles = not(terminal) leadsTo terminal
  temporal progress = (weakFair(lookup,s) and weakFair(compare,s) and weakFair(admit,s)
    and weakFair(write,s) and weakFair(confirm,s)) implies settles
  temporal noLookup = (weakFair(compare,s) and weakFair(admit,s) and weakFair(write,s) and weakFair(confirm,s)) implies settles
  temporal noComparison = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(write,s) and weakFair(confirm,s)) implies settles
  temporal noAdmission = (weakFair(lookup,s) and weakFair(compare,s) and weakFair(write,s) and weakFair(confirm,s)) implies settles
  temporal noCommit = (weakFair(lookup,s) and weakFair(compare,s) and weakFair(admit,s) and weakFair(confirm,s)) implies settles
  temporal noReadback = (weakFair(lookup,s) and weakFair(compare,s) and weakFair(admit,s) and weakFair(write,s)) implies settles

  // A stronger, conditional recovery property. Before restart the same
  // faults can happen. After restart assume clean storage, a responsive
  // owner and no further interference. A current booking either returns
  // its sealed predecessor or performs the whole comparison again.
  action goodComparison = scan(Compared, false)
  action goodWrite = finish(true)
  action goodRead = reply(Exact, false)
  action recover = any {
    all { not(s.restarted), step },
    all { s.restarted, any { lookup, goodComparison, admit, goodWrite, goodRead, s' = s } },
  }
  val recoverable = s.restarted and s.phase == Lookup and s.row.owner == 1 and
    not(s.busy) and Set(Complete, LaterUnused).contains(s.input)
  temporal succeeds = recoverable leadsTo (s.phase == Reported)
  temporal restored = (weakFair(lookup,s) and weakFair(goodComparison,s) and weakFair(admit,s)
    and weakFair(goodWrite,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryLookup = (weakFair(goodComparison,s) and weakFair(admit,s) and weakFair(goodWrite,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryPass = (weakFair(lookup,s) and weakFair(admit,s) and weakFair(goodWrite,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryAdmission = (weakFair(lookup,s) and weakFair(goodComparison,s) and weakFair(goodWrite,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryCommit = (weakFair(lookup,s) and weakFair(goodComparison,s) and weakFair(admit,s) and weakFair(goodRead,s)) implies succeeds
  temporal noRetryRead = (weakFair(lookup,s) and weakFair(goodComparison,s) and weakFair(admit,s) and weakFair(goodWrite,s)) implies succeeds
}
