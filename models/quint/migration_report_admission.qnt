// ENG-2310. Two independent commands race copies of the same pending
// sender loan. A successful CAS reserves a single chance to allocate
// the socket pair. The subsequent loan check admits that allocation.
// migrationReport separately checks the packet and child exit.
module migrationReportAdmission {
  type Loan = Open | Sending | Submitted | Abandoned
  type Phase = New | Probed | Reserved | Admitted | Refused | Failed | Ready
  type Command = A | B
  type State = {
    loan: Loan, attempt: Command -> Phase, reserved: bool,
    admittedLate: bool, returnedLate: bool, collected: bool, switched: bool,
  }
  var s: State
  pure val commands = Set(A, B)

  action init = s' = {
    loan: Open, attempt: Map(A -> New, B -> New), reserved: false,
    admittedLate: false, returnedLate: false, collected: false, switched: false,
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

  // Both abandon and submission spend the loan. Only a successful
  // send produces a submitted root. In-flight sends have no proof yet.
  action spend = any {
    all { s.loan == Open, s' = { ...s, loan: Sending } },
    all { s.loan == Sending, s' = { ...s, loan: Submitted } },
    all { s.loan == Open or s.loan == Sending, s' = { ...s, loan: Abandoned } },
  }
  action collect(c: Command, fault: str): bool = all {
    s.attempt.get(c) == Ready, not(s.collected),
    s.loan == Submitted or (fault == "spent" and s.loan != Open),
    s' = { ...s, collected: true, switched: fault == "command" },
  }
  action step = {
    nondet c = commands.oneOf()
    any {
      probe(c), reserve(c, true), admit(c, true), allocate(c, false),
      spend, collect(c, "none"), s' = s,
    }
  }

  val holders = commands.filter(c => not(Set(New, Probed).contains(s.attempt.get(c))))
  val once = holders.size() <= 1
  val timely = not(s.admittedLate)
  val submitted = s.collected implies s.loan == Submitted
  val original = not(s.switched)
  val safe = and { once, timely, submitted, original }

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
  action spendAsProof = {
    nondet c = commands.oneOf()
    any { step, collect(c, "spent") }
  }
  action switchCommand = {
    nondet c = commands.oneOf()
    any { step, collect(c, "command") }
  }

  // Witnesses distinguish refusal after winning the CAS from an
  // authorized allocation that finishes after submission begins.
  val noContenders = not(commands.forall(c => s.attempt.get(c) == Probed))
  val noRefusal = not(commands.exists(c => s.attempt.get(c) == Refused))
  val noLateReturn = not(s.returnedLate and s.collected)
}
