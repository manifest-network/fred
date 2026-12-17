// ENG-2310. Two independent commands race copies of the same pending
// sender loan. A successful CAS reserves a single chance to allocate
// the socket pair. The subsequent loan check admits that allocation.
// migrationReport separately checks the packet and child exit.
module migrationReportAdmission {
  type Loan = Open | Sending | Submitted | Abandoned
  type Phase = New | Probed | Reserved | Admitted | Refused | Failed | Ready
  type Command = A | B
  type Identity = Unpaired | Paired(Command)
  type State = {
    loan: Loan, attempt: Command -> Phase, reserved: bool,
    admittedLate: bool, returnedLate: bool, sender: Identity, collector: Identity,
  }
  var s: State
  pure val commands = Set(A, B)

  action init = s' = {
    loan: Open, attempt: Map(A -> New, B -> New), reserved: false,
    admittedLate: false, returnedLate: false, sender: Unpaired, collector: Unpaired,
  }

  action probe(c: Command): bool = all {
    s.attempt.get(c) == New, s.loan == Open,
    s' = { ...s, attempt: s.attempt.put(c, Probed) },
  }
  action reserve(c: Command, atomic: bool): bool = all {
    s.attempt.get(c) == Probed, not(s.reserved) or not(atomic),
    s' = { ...s, reserved: true, attempt: s.attempt.put(c, Reserved) },
  }
  action admit(c: Command, recheck: bool): bool = {
    val ok = s.loan == Open or not(recheck)
    all {
      s.attempt.get(c) == Reserved,
      s' = { ...s, attempt: s.attempt.put(c, if (ok) Admitted else Refused),
             admittedLate: s.admittedLate or (ok and s.loan != Open) },
    }
  }
  // A concurrent submit can win after admission but before the OS
  // returns the handles. A failed allocation still consumes the slot.
  action allocate(c: Command, retry: bool): bool = all {
    s.attempt.get(c) == Admitted,
    any {
      s' = { ...s, attempt: s.attempt.put(c, Ready),
             returnedLate: s.returnedLate or s.loan != Open },
      s' = { ...s, attempt: s.attempt.put(c, Failed), reserved: not(retry) },
    },
  }

  // The low-level call submits only the loan. It can race allocation
  // in tests. The launcher can submit only for the command which owns
  // the ready inbox. This is the claim check before submission.
  action dispatch(c: Command, check: bool): bool = all {
    s.loan == Open,
    s.attempt.get(c) == Ready or not(check),
    s' = { ...s, loan: Sending, sender: Paired(c) },
  }
  action spend = any {
    all { s.loan == Open, s' = { ...s, loan: Sending } },
    all { s.loan == Sending, s' = { ...s, loan: Submitted } },
    all { s.loan == Open or s.loan == Sending, s' = { ...s, loan: Abandoned } },
  }

  // Inbox owner and command presented at collection are independent.
  // A raw submission identifies the loan alone. For a launched sender
  // the preceding dispatch and the collector must agree on the owner.
  action collect(i: Command, c: Command, fault: str): bool = all {
    s.attempt.get(i) == Ready, s.collector == Unpaired,
    i == c or fault == "command",
    any {
      s.loan == Submitted,
      s.loan == Sending and fault == "sending",
      s.loan == Abandoned and fault == "abandoned",
    },
    s' = { ...s, collector: Paired(c) },
  }
  action receive(fault: str): bool = {
    nondet i = commands.oneOf()
    nondet c = commands.oneOf()
    collect(i, c, fault)
  }
  action step = {
    nondet c = commands.oneOf()
    any {
      probe(c), reserve(c, true), admit(c, true), allocate(c, false),
      spend, dispatch(c, true), receive("none"), s' = s,
    }
  }

  val holders = commands.filter(c => not(Set(New, Probed).contains(s.attempt.get(c))))
  val once = holders.size() <= 1
  val timely = not(s.admittedLate)
  val collected = s.collector != Unpaired
  val submitted = collected implies s.loan == Submitted
  val original = commands.forall(c => s.collector == Paired(c) implies s.attempt.get(c) == Ready)
  // Check at dispatch itself, even if the send fails or the same
  // command later obtains the inbox before collection.
  val readySender = commands.forall(c => s.sender == Paired(c) implies s.attempt.get(c) == Ready)
  val sameLaunch = (collected and s.sender != Unpaired) implies s.sender == s.collector
  val safe = and { once, timely, submitted, original, readySender, sameLaunch }

  action duplicate = {
    nondet c = commands.oneOf()
    any { step, reserve(c, false) }
  }
  action firstCheckOnly = {
    nondet c = commands.oneOf()
    any { step, admit(c, false) }
  }
  action retryFailed = {
    nondet c = commands.oneOf()
    any { step, allocate(c, true) }
  }
  action sendingAsProof = any { step, receive("sending") }
  action abandonedAsProof = any { step, receive("abandoned") }
  action switchCommand = any { step, receive("command") }
  action beforeAllocation = {
    nondet c = commands.oneOf()
    any { step, all { s.attempt.get(c) == Admitted, dispatch(c, false) } }
  }
  action switchSender = {
    nondet c = commands.oneOf()
    any { step, dispatch(c, false) }
  }

  // Witnesses distinguish refusal after winning the CAS from an
  // authorized allocation that finishes after submission begins.
  val noContenders = not(commands.forall(c => s.attempt.get(c) == Probed))
  val noRefusal = not(commands.exists(c => s.attempt.get(c) == Refused))
  val noLateReturn = not(s.returnedLate and s.loan == Submitted)
  val noPairedCollection = not(collected and s.sender != Unpaired)
}
