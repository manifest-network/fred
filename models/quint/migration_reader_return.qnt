// ENG-2313. One child has received the stage under a committed claim.
// The recovery reader model covers creation, orphan exclusion and
// eventual release. This one ends at a volatile local observation.
module migrationReaderReturn {
  type Phase = Running | Waited | Read | Joined | Accepted | Refused
  type Wire = Exact | Paired | OtherLoan | OtherInput | OtherTree | NoEOF | Missing
  type Window = Current | CallerGone | CallerExpired | LeaseGone | LeaseExpired
              | LaterBorrow | Reopened | PinLost | JournalLost
  type Fault = Enforce | IgnoreExit | BusyGroup | BeforeJoin | Reuse | MintReceipt | DropCharge
             | Trust(Wire) | Ignore(Window)
  type State = {
    phase: Phase, ok: bool, empty: bool, packet: Wire, window: Window,
    consumed: bool, reused: bool, joined: bool, local: bool, receipt: bool, charged: bool,
  }

  var s: State
  action init = s' = {
    phase: Running, ok: false, empty: false, packet: Missing, window: Current,
    consumed: false, reused: false, joined: false, local: false, receipt: false, charged: true,
  }
  val done = s.phase == Accepted or s.phase == Refused
  val same = s.window == Current
  val usable = same and s.ok and s.empty and s.packet == Exact

  // One loss suffices for each check. Another exclusive operation
  // under the very same idle lock invalidates a returned comparison.
  // A reopened lock can have the same cgroup stamp too.
  action lose(w: Window): bool = all {
    not(done), same, w != Current,
    (w != LaterBorrow and w != Reopened) or s.phase == Joined,
    s' = { ...s, window: w },
  }
  action interrupt = {
    nondet w = Set(CallerGone, CallerExpired, LeaseGone, LeaseExpired,
                   PinLost, JournalLost, LaterBorrow, Reopened).oneOf()
    lose(w)
  }

  // Exit status, group vacancy observed after the wait, and the
  // bytes buffered by the child are independent. Failure to establish
  // vacancy within the supervisor's finite budget is a refusal.
  action waitFor(clean: bool, vacant: bool, wire: Wire): bool = all {
    s.phase == Running,
    s' = { ...s, phase: Waited, ok: clean, empty: vacant, packet: wire },
  }
  action reap = {
    nondet clean = Bool.oneOf()
    nondet vacant = Bool.oneOf()
    nondet wire = Set(Exact, Paired, OtherLoan, OtherInput, OtherTree, NoEOF, Missing).oneOf()
    waitFor(clean, vacant, wire)
  }
  action consume(f: Fault): bool = all {
    s.phase == Waited or (f == Reuse and s.phase == Read),
    s' = { ...s, phase: Read, consumed: true,
      local: same and (s.ok or f == IgnoreExit) and (s.empty or f == BusyGroup)
         and (s.packet == Exact or f == Trust(s.packet)),
      reused: s.reused or s.consumed },
  }
  action readOnce = consume(Enforce)
  action join = all {
    s.phase == Read,
    s' = { ...s, phase: Joined, joined: true },
  }
  // CheckLocalMatch checks caller, latest borrow and original lock.
  // The journal owner must also confirm the same row and pins.
  action decide(f: Fault): bool = all {
    s.phase == Joined or (s.phase == Read and f == BeforeJoin),
    val pass = s.local and (same or f == Ignore(s.window))
    s' = { ...s, phase: if (pass) Accepted else Refused, receipt: s.receipt or f == MintReceipt, charged: s.charged and f != DropCharge },
  }
  action finish = decide(Enforce)
  action step = any { interrupt, reap, readOnce, join, finish, s' = s }

  val trustworthy = s.phase == Accepted implies (usable and s.joined)
  val available = s.phase == Refused implies not(usable)
  val privateOnly = s.charged and not(s.receipt)
  val complete = not(done) or (s.consumed and s.joined)
  val singleUse = not(s.reused)
  val safe = singleUse and trustworthy and available and privateOnly and complete

  action skipExit = any { step, consume(IgnoreExit) }
  action skipVacancy = any { step, consume(BusyGroup) }
  action early = any { step, decide(BeforeJoin) }
  action spendAgain = any { step, consume(Reuse) }
  action settle = any { step, decide(MintReceipt) }
  action refund = any { step, decide(DropCharge) }
  action peer = any { step, consume(Trust(Paired)) }
  action loan = any { step, consume(Trust(OtherLoan)) }
  action input = any { step, consume(Trust(OtherInput)) }
  action tree = any { step, consume(Trust(OtherTree)) }
  action openWriter = any { step, consume(Trust(NoEOF)) }
  action noPacket = any { step, consume(Trust(Missing)) }
  action lateCaller = any { step, decide(Ignore(CallerGone)) }
  action lateTimer = any { step, decide(Ignore(CallerExpired)) }
  action lateLease = any { step, decide(Ignore(LeaseGone)) }
  action lateLimit = any { step, decide(Ignore(LeaseExpired)) }
  action stale = any { step, decide(Ignore(LaterBorrow)) }
  action reopen = any { step, decide(Ignore(Reopened)) }
  action noPins = any { step, decide(Ignore(PinLost)) }
  action noLedger = any { step, decide(Ignore(JournalLost)) }

  val noMatch = s.phase != Accepted
  val noReborrow = not(s.phase == Refused and s.window == LaterBorrow and s.local)
  val noCanceled = not(s.phase == Refused and s.window == CallerGone and s.local)
  temporal returns = (not(done)) leadsTo done
  temporal progress = (weakFair(reap,s) and weakFair(readOnce,s) and weakFair(join,s) and weakFair(finish,s)) implies returns
  temporal noWait = (weakFair(readOnce,s) and weakFair(join,s) and weakFair(finish,s)) implies returns
  temporal noRead = (weakFair(reap,s) and weakFair(join,s) and weakFair(finish,s)) implies returns
  temporal noJoin = (weakFair(reap,s) and weakFair(readOnce,s) and weakFair(finish,s)) implies returns
  temporal noDecision = (weakFair(reap,s) and weakFair(readOnce,s) and weakFair(join,s)) implies returns
}
