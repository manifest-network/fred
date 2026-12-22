// ENG-2310. Two attachments can offer fresh sessions for the same loan.
// For the sender they may even refer to the same exec.Cmd. The winner
// writes the pipe fields after leaving the reservation lock.
module migrationWiring {
  type Candidate = First | Second
  type OtherLoan = NotPresented | RejectedEndpoint | RejectedAfterSpend | ReadingFields
  type Shape = Clean | Occupied | Aliased
  type Phase = New | Inspecting | Rejected | Reserved | Wiring | Ready | Failed
  type Loss = None | LoanSpent | ReportSpent
  type State = {
    phases: Candidate -> Phase, shapes: Candidate -> Shape, taken: bool,
    loss: Loss, late: bool, other: OtherLoan,
  }
  var s: State
  pure val peers = Set(First, Second)

  action init = {
    nondet shape = Set(Clean, Occupied, Aliased).oneOf()
    s' = {
      phases: Map(First -> New, Second -> New),
      shapes: Map(First -> shape, Second -> Clean),
      taken: false, loss: None, late: false, other: NotPresented,
    }
  }

  val checking = peers.exists(c => s.phases.get(c) == Inspecting)
  action inspect(c: Candidate, fault: str): bool = all {
    s.phases.get(c) == New, s.loss == None,
    not(s.taken) or fault == "spent",
    not(checking) or fault == "unlocked",
    s' = { ...s, phases: s.phases.put(c, Inspecting) },
  }
  // Under the lock, check the spend before touching mutable fields.
  // Reject a malformed command without spending the loan.
  action reserve(c: Candidate, fault: str): bool = {
    val shape = s.shapes.get(c)
    val valid = shape == Clean or (shape == Occupied and fault == "dirty")
                or (shape == Aliased and fault == "alias")
    val admit = valid and s.loss == None and (not(s.taken) or fault == "duplicate")
    all {
      s.phases.get(c) == Inspecting,
      s' = { ...s, taken: s.taken or admit,
             phases: s.phases.put(c, if (admit) Reserved else Rejected) },
    }
  }
  action spend = {
    nondet loss = Set(LoanSpent, ReportSpent).oneOf()
    all { s.loss == None, s' = { ...s, loss: loss } }
  }
  // prepare denotes the final spend observations under relayMu. With
  // monotone spends, two successful loads witness a joint live instant.
  // Wiring includes the gap after these loads and the unlocked pipe
  // call. Loss there does not refund the slot or authorize launch.
  // Launch and submission enforce their own checks.
  action prepare(c: Candidate, fault: str): bool = {
    val admit = s.loss == None or (s.loss == LoanSpent and fault == "loan")
                or (s.loss == ReportSpent and fault == "report")
    all {
      s.phases.get(c) == Reserved,
      s' = { ...s, phases: s.phases.put(c, if (admit) Wiring else Failed),
             late: s.late or (admit and s.loss != None) },
    }
  }
  action finish(c: Candidate, refund: bool): bool = {
    nondet result = Set(Ready, Failed).oneOf()
    all {
      s.phases.get(c) == Wiring,
      s' = { ...s, phases: s.phases.put(c, result),
             taken: not(refund and result == Failed) },
    }
  }
  // The foreign loan remains live under its own mutex. Spending the
  // winning loan does not protect its command from a foreign probe.
  // Endpoint identity is immutable, so collapse the local short circuit
  // into one step while the winning command's pipe fields are mutable.
  action foreignProbe(early: bool): bool = {
    val rejection = if (s.loss == None) RejectedEndpoint else RejectedAfterSpend
    all {
      s.other == NotPresented,
      peers.exists(c => s.phases.get(c) == Wiring),
      s' = { ...s, other: if (early) ReadingFields else rejection },
    }
  }
  action step = {
    nondet c = peers.oneOf()
    any {
      inspect(c,"ok"), reserve(c,"ok"), prepare(c,"ok"), finish(c,false),
      spend, foreignProbe(false), s' = s,
    }
  }

  val holders = peers.filter(c => Set(Reserved, Wiring, Ready, Failed).contains(s.phases.get(c)))
  val once = holders.size() <= 1
  val spent = holders.size() > 0 implies s.taken
  val exclusive = checking implies holders == Set()
  val owned = s.other != ReadingFields
  val valid = holders.forall(c => s.shapes.get(c) == Clean)
  val current = not(s.late)
  val safe = and { once, spent, exclusive, owned, valid, current }

  action crossLoan = any { step, foreignProbe(true) }
  val noForeignRejection = s.other != RejectedEndpoint
  val noLateRejection = s.other != RejectedAfterSpend
  action unsynchronized = any { step, inspect(Second,"unlocked") }
  action readAfterSpend = any { step, inspect(Second,"spent") }
  action duplicate = any { readAfterSpend, reserve(Second,"duplicate") }
  action dirty = any { step, reserve(First,"dirty") }
  action alias = any { step, reserve(First,"alias") }
  action lostLoan = any { step, prepare(First,"loan") }
  action lostReport = any { step, prepare(First,"report") }
  action retry = any { step, finish(First,true) }
  val noRecovery = not(s.phases.get(First) == Rejected and s.phases.get(Second) == Ready)
  val noSpentRefusal = not(s.loss != None and s.taken and s.phases.get(First) == Failed)
}
