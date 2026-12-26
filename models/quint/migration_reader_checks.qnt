// ENG-2313. One local reader. Begin with the original lock and the
// launch reservation already spent. Each custody call has a distinct
// identity, even though all three name the same invocation. The owner
// must still check its journal and pins independently of this protocol.
module migrationReaderChecks {
  type Point = Creation | Submission | Result
  type Phase = Calling | Offered | Returned | Waiting | Refused | Matched
  type Answer = Exact | Omitted | Previous | Foreign | BadClaim | BadRow
              | BadDevice | BadGroup | Failed | Panicked
  type Loss = Live | Caller | Lease | Pins
  type Fault = Sound | Skip(Point) | Trust(Answer) | Ignore(Loss)
             | KeepOpen | KeepPanic | NoJoin | RefuseValid
  type State = {
    point: Point, phase: Phase, answer: Answer, loss: Loss,
    running: bool, submitted: bool, open: bool, stale: bool, denied: bool,
  }
  var s: State
  action init = s' = {
    point: Creation, phase: Calling, answer: Omitted, loss: Live,
    running: false, submitted: false, open: true, stale: false, denied: false,
  }
  val done = s.phase == Matched or s.phase == Refused
  val exact = s.answer == Exact
  val current = s.loss == Live
  action lose(l: Loss): bool = all {
    not(done), current, l != Live, s' = { ...s, loss: l },
  }
  action interrupt = any { lose(Caller), lose(Lease), lose(Pins) }

  // Failed represents a current proof returned with an error. The
  // other claim, record, device and stamp mean an unsuccessful attempt
  // to construct a proof. A previous answer requires a prior call.
  action offer(a: Answer): bool = all {
    s.phase == Calling, a != Previous or s.point != Creation,
    s' = { ...s, phase: Offered, answer: a },
  }
  action respond = {
    nondet a = Set(Exact, Omitted, Previous, Foreign, BadClaim, BadRow,
                   BadDevice, BadGroup, Failed, Panicked).oneOf()
    offer(a)
  }

  // A refusal with a live child must still join it, including on
  // callback panic. A retired challenge cannot issue another answer.
  action closeCall(f: Fault): bool = all {
    s.phase == Offered,
    val accept = exact or f == Trust(s.answer) or (s.answer == Omitted and f == Skip(s.point))
    val retire = if (s.answer == Panicked) f != KeepPanic else f != KeepOpen
    val refuse = if (s.running and f != NoJoin) Waiting else Refused
    s' = { ...s, phase: if (accept) Returned else refuse,
           stale: accept and not(exact), open: not(retire) },
  }
  action close = closeCall(Sound)

  // The worker can lose a parent or a file between issue and its
  // last local check. Effects denote decisions at those checks. A
  // later cancellation cannot undo a start or a submitted loan.
  action check(f: Fault): bool = all {
    s.phase == Returned,
    val ok = (current or f == Ignore(s.loss)) and f != RefuseValid
    val nextPhase = if (s.point == Creation) Calling else if (s.point == Submission) Waiting else Matched
    val refuse = if (s.running) Waiting else Refused
    val start = ok and s.point == Creation
    s' = { ...s, phase: if (ok) nextPhase else refuse,
           point: if (start) Submission else s.point,
           answer: if (start) Omitted else s.answer, open: start,
           running: s.running or start, submitted: s.submitted or (ok and s.point == Submission),
           stale: s.stale or (ok and not(current)), denied: not(ok) and current },
  }
  action proceed = check(Sound)

  // A successful wait abstracts the clean exit, vacancy and packet
  // checks in migration_reader_return. A failed wait cannot yield a match.
  action reap(clean: bool): bool = all {
    s.phase == Waiting,
    val again = s.submitted and clean and current
    s' = { ...s, phase: if (again) Calling else Refused, running: false, open: again,
           point: if (again) Result else s.point, answer: if (again) Omitted else s.answer },
  }
  action join = any { reap(true), reap(false) }
  action step = any { interrupt, respond, close, proceed, join, s' = s }

  val scoped = not(s.stale)
  val retired = s.open == (s.phase == Calling or s.phase == Offered)
  val joined = done implies not(s.running)
  val possible = not(s.denied)
  val ordered = and {
    s.running == (s.point == Submission and not(done)),
    s.point == Result implies s.submitted,
    s.phase == Matched implies (s.point == Result and current and exact),
  }
  val safe = and { scoped, retired, joined, possible, ordered }

  action skipCreate = any { step, closeCall(Skip(Creation)) }
  action skipSubmit = any { step, closeCall(Skip(Submission)) }
  action skipResult = any { step, closeCall(Skip(Result)) }
  action reuse = any { step, closeCall(Trust(Previous)) }
  action crossCall = any { step, closeCall(Trust(Foreign)) }
  action otherClaim = any { step, closeCall(Trust(BadClaim)) }
  action otherRow = any { step, closeCall(Trust(BadRow)) }
  action otherDevice = any { step, closeCall(Trust(BadDevice)) }
  action otherGroup = any { step, closeCall(Trust(BadGroup)) }
  action ignoreError = any { step, closeCall(Trust(Failed)) }
  action forgetClose = any { step, closeCall(KeepOpen) }
  action panicLeak = any { step, closeCall(KeepPanic) }
  action leaveChild = any { step, closeCall(NoJoin) }
  action staleCaller = any { step, check(Ignore(Caller)) }
  action staleLease = any { step, check(Ignore(Lease)) }
  action stalePins = any { step, check(Ignore(Pins)) }
  action deny = any { step, check(RefuseValid) }

  val noMatch = s.phase != Matched
  val noPanic = not(s.phase == Refused and s.point == Submission and s.answer == Panicked)
  val noReplay = not(s.phase == Refused and s.point == Result and s.answer == Previous)
  val noLate = not(s.phase == Refused and s.point == Result and exact and not(current))
  val noSubmission = not(s.phase == Waiting and s.running and s.submitted)
  temporal settles = not(done) leadsTo done
  temporal progress = (weakFair(respond,s) and weakFair(close,s) and weakFair(proceed,s) and weakFair(join,s)) implies settles
  temporal noOwner = (weakFair(close,s) and weakFair(proceed,s) and weakFair(join,s)) implies settles
  temporal noClose = (weakFair(respond,s) and weakFair(proceed,s) and weakFair(join,s)) implies settles
  temporal noCheck = (weakFair(respond,s) and weakFair(close,s) and weakFair(join,s)) implies settles
  temporal noWait = (weakFair(respond,s) and weakFair(close,s) and weakFair(proceed,s)) implies settles
}
