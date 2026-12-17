// ENG-2310. Two launch claims share one open Idle worker lease. An
// exclusive borrow admits at most one birth and command. Reject an
// already-bound claim before entering withBirth so a fresh borrow stays
// unspent. Wrap the custody callback so after it returns nil, a read-only
// check under claimLease.mu confirms the caller's exact claim bound the
// current command, failing before cmd.Start, lendRoot and publishReport.
module migrationCommandClaim {
  type Claim = ClaimA | ClaimB
  type Command = NoCmd | Cmd1 | Cmd2
  type Owner = BindA | BindB | OmitBind | Reject
  type Stage = Idle | Borrowed | Birth | Attached | Spent | Started | Lent | Published | Returned
  type Refusal = NoRefusal | PreBirth | Competing | Omitted | OwnerDenied | LoanDenied
  type Fault = Enforce | SkipPreBirth | SkipWrapper | WrapperBinds | SkipLoanCheck
             | RebindClaim | ReturnOtherClaim | ReturnBeforeExit

  type State = {
    stage: Stage,
    nextCmd: Command,
    currentCmd: Command,
    borrowClean: bool,
    caller: Claim,
    owner: Owner,
    boundA: Command,
    boundB: Command,
    ownerBoundA: Command,
    ownerBoundB: Command,
    publishedCmd: Command,
    accepted: bool,
    lastRefusal: Refusal,
    reusedCleanBorrow: bool,
    preBoundEntered: bool,
    preBoundAttached: bool,
    mismatchedStart: bool,
    mismatchedLoan: bool,
    mismatchedPublish: bool,
    dualBound: bool,
    rebound: bool,
    invalidReturn: bool,
  }
  var s: State

  action init = s' = {
    stage: Idle,
    nextCmd: Cmd1,
    currentCmd: NoCmd,
    borrowClean: true,
    caller: ClaimA,
    owner: BindA,
    boundA: NoCmd,
    boundB: NoCmd,
    ownerBoundA: NoCmd,
    ownerBoundB: NoCmd,
    publishedCmd: NoCmd,
    accepted: false,
    lastRefusal: NoRefusal,
    reusedCleanBorrow: false,
    preBoundEntered: false,
    preBoundAttached: false,
    mismatchedStart: false,
    mismatchedLoan: false,
    mismatchedPublish: false,
    dualBound: false,
    rebound: false,
    invalidReturn: false,
  }

  def otherClaim(c: Claim): Claim = if (c == ClaimA) ClaimB else ClaimA
  def boundOf(st: State, c: Claim): Command = if (c == ClaimA) st.boundA else st.boundB
  def ownerBoundOf(st: State, c: Claim): Command = if (c == ClaimA) st.ownerBoundA else st.ownerBoundB
  def advanceCmd(cmd: Command): Command = if (cmd == Cmd1) Cmd2 else NoCmd
  def matchesOwner(c: Claim, o: Owner): bool =
    (c == ClaimA and o == BindA) or (c == ClaimB and o == BindB)

  def bindClaim(st: State, c: Claim, cmd: Command, byOwner: bool): State =
    if (c == ClaimA)
      { ...st,
        boundA: cmd,
        ownerBoundA: if (byOwner) cmd else st.ownerBoundA,
        rebound: st.rebound or (st.boundA != NoCmd and st.boundA != cmd),
        dualBound: st.dualBound or (st.boundB == cmd and cmd != NoCmd) }
    else
      { ...st,
        boundB: cmd,
        ownerBoundB: if (byOwner) cmd else st.ownerBoundB,
        rebound: st.rebound or (st.boundB != NoCmd and st.boundB != cmd),
        dualBound: st.dualBound or (st.boundA == cmd and cmd != NoCmd) }

  action openBorrow = all {
    s.stage == Idle,
    s.nextCmd != NoCmd,
    s' = { ...s, stage: Borrowed, borrowClean: true, currentCmd: NoCmd,
           publishedCmd: NoCmd, accepted: false },
  }

  // Reject an already-bound claim under claimLease.mu before x.withBirth.
  // The fresh exclusive borrow stays clean and usable by another claim.
  action rejectPreBirth(caller: Claim): bool = all {
    s.stage == Borrowed,
    s.borrowClean,
    boundOf(s, caller) != NoCmd,
    s' = { ...s, lastRefusal: PreBirth },
  }

  action beginExport(caller: Claim, owner: Owner, fault: Fault): bool = {
    val alreadyBound = boundOf(s, caller) != NoCmd
    all {
      s.stage == Borrowed,
      s.borrowClean,
      s.nextCmd != NoCmd,
      not(alreadyBound) or fault == SkipPreBirth,
      s' = { ...s,
             stage: Birth,
             borrowClean: false,
             currentCmd: s.nextCmd,
             nextCmd: advanceCmd(s.nextCmd),
             caller: caller,
             owner: owner,
             publishedCmd: NoCmd,
             accepted: false,
             preBoundEntered: s.preBoundEntered or alreadyBound },
    }
  }

  action enterSend(fault: Fault): bool = {
    nondet caller = Set(ClaimA, ClaimB).oneOf()
    nondet owner = Set(BindA, BindB, OmitBind, Reject).oneOf()
    any {
      rejectPreBirth(caller),
      beginExport(caller, owner, fault),
    }
  }

  // Model prepareCommand and attachSender inside withBirth.
  action attach = all {
    s.stage == Birth,
    s' = { ...s, stage: Attached,
           preBoundAttached: s.preBoundAttached or s.preBoundEntered },
  }

  action spend = all {
    s.stage == Attached,
    s' = { ...s, stage: Spent },
  }

  // Evaluate owner.CheckExportClaim, then the read-only wrapper check on
  // caller.boundCommand == currentCmd before cmd.Start.
  action checkBeforeStart(fault: Fault): bool = {
    val cmd = s.currentCmd
    val ownerRefuses = s.owner == Reject
      or (s.owner == BindA and s.boundA != NoCmd and s.boundA != cmd and fault != RebindClaim)
      or (s.owner == BindB and s.boundB != NoCmd and s.boundB != cmd and fault != RebindClaim)
    val afterOwner =
      if (ownerRefuses or s.owner == OmitBind) s
      else if (s.owner == BindA) bindClaim(s, ClaimA, cmd, true)
      else bindClaim(s, ClaimB, cmd, true)
    val afterWrapper =
      if (not(ownerRefuses) and fault == WrapperBinds and boundOf(afterOwner, s.caller) == NoCmd)
        bindClaim(afterOwner, s.caller, cmd, false)
      else afterOwner
    val callerBound = boundOf(afterWrapper, s.caller) == cmd
    val allowStart = not(ownerRefuses) and (callerBound or fault == SkipWrapper)
    val trueMatch = not(ownerRefuses) and matchesOwner(s.caller, s.owner)
      and ownerBoundOf(afterWrapper, s.caller) == cmd
      and boundOf(afterWrapper, s.caller) == cmd
    val reason =
      if (ownerRefuses) OwnerDenied
      else if (s.owner == OmitBind) Omitted
      else Competing
    all {
      s.stage == Spent,
      if (allowStart)
        s' = { ...afterWrapper, stage: Started,
               mismatchedStart: afterWrapper.mismatchedStart or not(trueMatch) }
      else
        s' = { ...afterWrapper, stage: Returned, lastRefusal: reason },
    }
  }

  // Recheck custody before lendRoot. The owner can still lose custody
  // between cmd.Start and lendRoot even when Start was valid.
  action checkBeforeLoan(ownerOK: bool, fault: Fault): bool = {
    val cmd = s.currentCmd
    val callerBound = boundOf(s, s.caller) == cmd
    val trueMatch = ownerOK and matchesOwner(s.caller, s.owner)
      and ownerBoundOf(s, s.caller) == cmd and callerBound
    val allowLoan = (ownerOK and callerBound) or fault == SkipLoanCheck
      or (ownerOK and fault == SkipWrapper)
    all {
      s.stage == Started,
      if (allowLoan)
        s' = { ...s, stage: Lent,
               mismatchedLoan: s.mismatchedLoan or not(trueMatch) }
      else
        s' = { ...s, stage: Returned, lastRefusal: LoanDenied },
    }
  }

  action loanStep(fault: Fault): bool = {
    nondet ownerOK = Set(true, false).oneOf()
    checkBeforeLoan(ownerOK, fault)
  }

  action publish = {
    val cmd = s.currentCmd
    val trueMatch = matchesOwner(s.caller, s.owner)
      and ownerBoundOf(s, s.caller) == cmd and boundOf(s, s.caller) == cmd
    all {
      s.stage == Lent,
      s' = { ...s, stage: Published, publishedCmd: cmd,
             mismatchedPublish: s.mismatchedPublish or not(trueMatch) },
    }
  }

  action finishBirth = all {
    s.stage == Published,
    s' = { ...s, stage: Returned },
  }

  // CheckExportReturn runs only after withBirth teardown closes returned.
  action checkReturn(claimedBy: Claim, fault: Fault): bool = {
    val cmd = s.currentCmd
    val validStage = s.stage == Returned or (s.stage == Published and fault == ReturnBeforeExit)
    val validClaim = claimedBy == s.caller or fault == ReturnOtherClaim
    val exact = s.stage == Returned and claimedBy == s.caller
      and s.publishedCmd == cmd and cmd != NoCmd
      and boundOf(s, claimedBy) == cmd and ownerBoundOf(s, claimedBy) == cmd
    all {
      validStage,
      not(s.accepted),
      s.publishedCmd == cmd,
      cmd != NoCmd,
      validClaim,
      boundOf(s, claimedBy) == cmd or fault == ReturnOtherClaim,
      s' = { ...s,
             accepted: true,
             invalidReturn: s.invalidReturn or not(exact),
             reusedCleanBorrow: s.reusedCleanBorrow or (exact and s.lastRefusal == PreBirth) },
    }
  }

  action acceptReturn(fault: Fault): bool = {
    nondet claimedBy = Set(ClaimA, ClaimB).oneOf()
    checkReturn(claimedBy, fault)
  }

  action closeBorrow = all {
    s.stage == Borrowed or s.stage == Returned,
    s' = { ...s, stage: Idle, borrowClean: true, currentCmd: NoCmd,
           publishedCmd: NoCmd, accepted: false },
  }

  action advance = any {
    attach, spend, checkBeforeStart(Enforce), loanStep(Enforce), publish, finishBirth,
  }

  action step = any {
    openBorrow, enterSend(Enforce), advance, acceptReturn(Enforce), closeBorrow, s' = s,
  }

  // Safety invariants.
  val noPreBoundBirth = not(s.preBoundEntered) and not(s.preBoundAttached)
  val noMismatchedStart = not(s.mismatchedStart)
  val noMismatchedLoan = not(s.mismatchedLoan)
  val noMismatchedPublish = not(s.mismatchedPublish)
  val uniqueBinding = not(s.dualBound) and not(s.rebound)
    and ((s.boundA != NoCmd and s.boundB != NoCmd) implies s.boundA != s.boundB)
  val exactReturn = not(s.invalidReturn)
    and (s.accepted implies (s.stage == Returned and s.publishedCmd == s.currentCmd
      and boundOf(s, s.caller) == s.currentCmd and ownerBoundOf(s, s.caller) == s.currentCmd))
  val safe = and {
    noPreBoundBirth, noMismatchedStart, noMismatchedLoan, noMismatchedPublish,
    uniqueBinding, exactReturn,
  }

  // Negative controls: each weakens one rule and must violate its invariant.
  action skipPreBirth = any { step, enterSend(SkipPreBirth) }
  action skipWrapper = any { step, checkBeforeStart(SkipWrapper), loanStep(SkipWrapper) }
  action wrapperBinds = any { step, checkBeforeStart(WrapperBinds) }
  action skipLoanCheck = any { step, loanStep(SkipLoanCheck) }
  action rebindClaim = any { step, checkBeforeStart(RebindClaim) }
  action returnOtherClaim = any { step, acceptReturn(ReturnOtherClaim) }
  action returnBeforeExit = any { step, acceptReturn(ReturnBeforeExit) }

  // Reachability witnesses under the safe step.
  val neverComplete = not(s.accepted)
  val neverRefusePreBirth = s.lastRefusal != PreBirth
  val neverRefuseCompeting = s.lastRefusal != Competing
  val neverRefuseOmitted = s.lastRefusal != Omitted
  val neverRefuseLoan = s.lastRefusal != LoanDenied
  val neverReuseCleanBorrow = not(s.reusedCleanBorrow)

  // Conditional progress and temporal safety:
  // - Once a birth starts, fair progress of advance always settles it to Returned.
  // - Once an exclusive borrow opens, fair advance and closeBorrow always release
  //   it back to Idle, even under repeated pre-birth refusals.
  // - Once either claim binds a command, that binding never clears or changes.
  val inBirth = Set(Birth, Attached, Spent, Started, Lent, Published).contains(s.stage)
  temporal fairBirth = weakFair(advance, s)
  temporal fairBorrow = weakFair(advance, s) and weakFair(closeBorrow, s)
  temporal birthCompletes = fairBirth implies (inBirth leadsTo (s.stage == Returned))
  temporal borrowReleases = fairBorrow implies ((s.stage != Idle) leadsTo (s.stage == Idle))
  temporal bindingSticky = fairBorrow implies always(and {
    (s.boundA == Cmd1) implies always(s.boundA == Cmd1),
    (s.boundA == Cmd2) implies always(s.boundA == Cmd2),
    (s.boundB == Cmd1) implies always(s.boundB == Cmd1),
    (s.boundB == Cmd2) implies always(s.boundB == Cmd2),
  })

  // Temporal negative controls (each preserves safe so TLC must find a temporal counterexample).
  temporal stuckBirth = weakFair(finishBirth, s) implies (inBirth leadsTo (s.stage == Returned))
  action retryRefusedBirth = all {
    s.stage == Returned, not(s.accepted), s.publishedCmd == NoCmd,
    s' = { ...s, stage: Birth },
  }
  action starveBorrow = any { step, retryRefusedBirth }
  action clearBindingOnClose = all {
    s.stage == Returned, s.boundA != NoCmd,
    s' = { ...s, stage: Idle, borrowClean: true, currentCmd: NoCmd,
           publishedCmd: NoCmd, accepted: false, boundA: NoCmd, ownerBoundA: NoCmd },
  }
  action resetOnClose = any { step, clearBindingOnClose }

  // Fair-trace reachability witnesses.
  temporal neverFairComplete = fairBorrow implies always(not(s.accepted))
  temporal neverFairCompetingRefusal = fairBorrow implies always(s.lastRefusal != Competing)
  temporal neverFairOmittedRefusal = fairBorrow implies always(s.lastRefusal != Omitted)
  temporal neverFairCleanReuse = fairBorrow implies always(not(s.reusedCleanBorrow))
}
