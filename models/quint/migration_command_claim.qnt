// ENG-2310. Two launch claims share one open Idle worker lease. An
// exclusive borrow admits at most one birth and command. Reject an
// already-bound claim before entering withBirth so a fresh borrow stays
// unspent. Wrap the custody callback so after it returns nil, a read-only
// check under claimLease.mu confirms the caller's exact claim bound the
// current command, failing before cmd.Start, submitLoan and publishReport.
module migrationCommandClaim {
  type Claim = ClaimA | ClaimB
  type Command = NoCmd | Cmd1 | Cmd2
  type Owner = BindA | BindB | BindAB | BindBA | OmitBind | Reject
  type Binding = Free | HeldA | HeldB
  type Stage = Idle | Borrowed | Birth | Attached | Spent | Started | Lent | Published | Returned
  type Refusal = NoRefusal | PreBirth | Competing | Omitted | OwnerDenied | LoanDenied | EffectFailed | PublishFailed | TeardownFailed
  type Fault = Enforce | SkipPreBirth | SkipWrapper | ForwardOnly | WrapperBinds | WrapperCalls | SkipLoanCheck
             | ShareCommand | RebindClaim | ReturnOtherClaim | ReturnBeforeExit

  type State = {
    stage: Stage,
    nextCmd: Command,
    currentCmd: Command,
    borrowClean: bool,
    caller: Claim,
    owner: Owner,
    commandOwner: Binding,
    firstOwner: Binding,
    boundA: Command,
    boundB: Command,
    ownerBoundA: Command,
    ownerBoundB: Command,
    publishedCmd: Command,
    accepted: bool,
    lastRefusal: Refusal,
    preBirthInBorrow: bool,
    reusedCleanBorrow: bool,
    preBoundEntered: bool,
    mismatchedStart: bool,
    mismatchedLoan: bool,
    mismatchedPublish: bool,
    dualBound: bool,
    rebound: bool,
    invalidReturn: bool,
    wrongClaimant: bool,
  }
  var s: State

  action init = s' = {
    stage: Idle,
    nextCmd: Cmd1,
    currentCmd: NoCmd,
    borrowClean: true,
    caller: ClaimA,
    owner: BindA,
    commandOwner: Free, firstOwner: Free,
    boundA: NoCmd,
    boundB: NoCmd,
    ownerBoundA: NoCmd,
    ownerBoundB: NoCmd,
    publishedCmd: NoCmd,
    accepted: false,
    lastRefusal: NoRefusal,
    preBirthInBorrow: false,
    reusedCleanBorrow: false,
    preBoundEntered: false,
    mismatchedStart: false,
    mismatchedLoan: false,
    mismatchedPublish: false,
    dualBound: false,
    rebound: false,
    invalidReturn: false,
    wrongClaimant: false,
  }

  def boundOf(st: State, c: Claim): Command = if (c == ClaimA) st.boundA else st.boundB
  def ownerBoundOf(st: State, c: Claim): Command = if (c == ClaimA) st.ownerBoundA else st.ownerBoundB
  def advanceCmd(cmd: Command): Command = if (cmd == Cmd1) Cmd2 else NoCmd
  def holder(c: Claim): Binding = if (c == ClaimA) HeldA else HeldB
  def owns(st: State, c: Claim, fault: Fault): bool =
    st.currentCmd != NoCmd and boundOf(st, c) == st.currentCmd
      and (st.commandOwner == holder(c) or fault == ShareCommand)

  // The oracle remembers who first acquired this command even if the
  // faulty implementation subsequently overwrites its reverse pointer.
  def faithful(st: State, c: Claim): bool =
    st.firstOwner == holder(c) and owns(st, c, Enforce)
      and ownerBoundOf(st, c) == st.currentCmd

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

  // Linearize CheckAttempt under lease.mu. Only the active command can
  // be presented. Closed commands are unreachable but each claim keeps
  // its binding. ShareCommand reproduces the old one-way check.
  def attempt(st: State, c: Claim, fault: Fault, byOwner: bool): State = {
    val freshClaim = boundOf(st, c) == NoCmd or fault == RebindClaim
    val freshCommand = st.commandOwner == Free or fault == ShareCommand
    val first = if (st.firstOwner == Free) holder(c) else st.firstOwner
    if (freshClaim and freshCommand)
      bindClaim({ ...st, commandOwner: holder(c), firstOwner: first }, c, st.currentCmd, byOwner)
    else st
  }

  // Both orders cover competing callers under the lock. A callback can
  // propagate the second denial, or ignore it and return nil. The latter
  // is equivalent to checking just the winner (or omitting both if neither binds).
  def custody(st: State, o: Owner, fault: Fault): State =
    match o {
      | BindA => attempt(st, ClaimA, fault, true)
      | BindB => attempt(st, ClaimB, fault, true)
      | BindAB => attempt(attempt(st, ClaimA, fault, true), ClaimB, fault, true)
      | BindBA => attempt(attempt(st, ClaimB, fault, true), ClaimA, fault, true)
      | _ => st
    }

  def ownerOK(st: State, o: Owner, fault: Fault): bool =
    match o {
      | Reject => false
      | OmitBind => true
      | BindA => owns(st, ClaimA, fault)
      | BindB => owns(st, ClaimB, fault)
      | _ => owns(st, ClaimA, fault) and owns(st, ClaimB, fault)
    }

  action openBorrow = all {
    s.stage == Idle,
    s.nextCmd != NoCmd,
    s' = { ...s, stage: Borrowed, borrowClean: true, currentCmd: NoCmd,
           preBirthInBorrow: false, commandOwner: Free, firstOwner: Free,
           publishedCmd: NoCmd, accepted: false },
  }

  // Reject an already-bound claim under claimLease.mu before x.withBirth.
  // The fresh exclusive borrow stays clean and usable by another claim.
  action rejectPreBirth(caller: Claim): bool = all {
    s.stage == Borrowed,
    s.borrowClean,
    boundOf(s, caller) != NoCmd,
    s' = { ...s, lastRefusal: PreBirth, preBirthInBorrow: true },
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
             lastRefusal: NoRefusal,
             owner: owner,
             publishedCmd: NoCmd,
             accepted: false,
             preBoundEntered: s.preBoundEntered or alreadyBound },
    }
  }

  action enterSend(fault: Fault): bool = {
    nondet caller = Set(ClaimA, ClaimB).oneOf()
    nondet owner = Set(BindA, BindB, BindAB, BindBA, OmitBind, Reject).oneOf()
    any {
      rejectPreBirth(caller),
      beginExport(caller, owner, fault),
    }
  }

  // Model prepareCommand and attachSender inside withBirth.
  action attach = all {
    s.stage == Birth,
    s' = { ...s, stage: Attached },
  }

  action spend = all {
    s.stage == Attached,
    s' = { ...s, stage: Spent },
  }

  // A forward write alone can burn a claim even if start is refused.
  // WrapperBinds additionally skips the reciprocal check at start.
  action checkBeforeStart(fault: Fault): bool = {
    val cmd = s.currentCmd
    val afterOwner = custody(s, s.owner, fault)
    val ok = ownerOK(afterOwner, s.owner, fault)
    val forge = ok and (fault == ForwardOnly or fault == WrapperBinds)
      and boundOf(afterOwner, s.caller) == NoCmd
    // Calling CheckAttempt here would create a real pair but still
    // could not establish that the owner checked it.
    val checked =
      if (forge) bindClaim(afterOwner, s.caller, cmd, false)
      else if (ok and fault == WrapperCalls) attempt(afterOwner, s.caller, fault, false)
      else afterOwner
    val allowStart = ok and (owns(checked, s.caller, fault) or (forge and fault == WrapperBinds) or fault == SkipWrapper)
    val trueMatch = faithful(checked, s.caller)
    val reason = if (not(ok)) OwnerDenied else if (s.owner == OmitBind) Omitted else Competing
    all {
      s.stage == Spent,
      if (allowStart)
        s' = { ...checked, stage: Started, mismatchedStart: s.mismatchedStart or not(trueMatch) }
      else
        s' = { ...checked, stage: Returned, lastRefusal: reason },
    }
  }

  // The owner can switch claims or call CheckAttempt twice before loan.
  // An omitted second call does not undo an existing binding.
  action checkBeforeLoan(o: Owner, fault: Fault): bool = {
    val checked = custody(s, o, fault)
    val ok = ownerOK(checked, o, fault)
    val trueMatch = ok and faithful(checked, s.caller)
    val allowLoan = (ok and (owns(checked, s.caller, fault) or fault == SkipWrapper))
      or fault == SkipLoanCheck
    all {
      s.stage == Started,
      if (allowLoan)
        s' = { ...checked, stage: Lent, mismatchedLoan: s.mismatchedLoan or not(trueMatch) }
      else
        s' = { ...checked, stage: Returned, lastRefusal: LoanDenied },
    }
  }

  action loanStep(fault: Fault): bool = {
    nondet o = Set(BindA, BindB, BindAB, BindBA, OmitBind, Reject).oneOf()
    checkBeforeLoan(o, fault)
  }

  action publish = {
    val cmd = s.currentCmd
    val trueMatch = faithful(s, s.caller)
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

  // Preparation, child start, report publication or final teardown can
  // fail. An unsuccessful command never releases its local publication
  // to the caller. CheckAttempt bindings survive the failure.
  // Started includes failures in the checks after binding but before
  // cmd.Start. Lent includes failure to publish after lending the root.
  // A post-birth return refusal can close the borrow without acceptance.
  pure val birthStages = Set(Birth, Attached, Spent, Started, Lent, Published)
  val inBirth = birthStages.contains(s.stage)
  val failedEffect = Set(EffectFailed, PublishFailed, TeardownFailed).contains(s.lastRefusal)
  action abortBirth(leak: bool): bool = all {
    inBirth,
    s' = { ...s, stage: Returned,
           lastRefusal: if (s.stage == Published) TeardownFailed
                        else if (s.stage == Lent) PublishFailed else EffectFailed,
           publishedCmd: if (leak) s.publishedCmd else NoCmd },
  }

  // Sample a particular failure site instead of flipping a coin to
  // abandon the command at every single step. TLC covers every site.
  action failEffect = {
    nondet site = birthStages.oneOf()
    all { s.stage == site, abortBirth(false) }
  }

  // CheckExportReturn runs only after withBirth teardown closes returned.
  action checkReturn(claimedBy: Claim, fault: Fault): bool = {
    val cmd = s.currentCmd
    val validStage = s.stage == Returned or (s.stage == Published and fault == ReturnBeforeExit)
    // Only the independent safety oracle can see the original caller.
    val exact = s.stage == Returned and claimedBy == s.caller
      and s.publishedCmd == cmd and cmd != NoCmd
      and faithful(s, claimedBy)
      and not(failedEffect)
    all {
      validStage,
      not(s.accepted),
      s.publishedCmd == cmd,
      cmd != NoCmd,
      owns(s, claimedBy, fault) or fault == ReturnOtherClaim,
      s' = { ...s,
             accepted: true,
             invalidReturn: s.invalidReturn or not(exact),
             wrongClaimant: s.wrongClaimant or claimedBy != s.caller,
             reusedCleanBorrow: s.reusedCleanBorrow or (exact and s.preBirthInBorrow) },
    }
  }

  action acceptReturn(fault: Fault): bool = {
    nondet claimedBy = Set(ClaimA, ClaimB).oneOf()
    checkReturn(claimedBy, fault)
  }

  val closedBorrow = { ...s, stage: Idle, borrowClean: true, currentCmd: NoCmd,
                       preBirthInBorrow: false, commandOwner: Free, firstOwner: Free,
                       publishedCmd: NoCmd, accepted: false }
  action closeBorrow = all {
    s.stage == Borrowed or s.stage == Returned,
    s' = closedBorrow,
  }

  action advance = any {
    attach, spend, checkBeforeStart(Enforce), loanStep(Enforce), publish, finishBirth, failEffect,
  }

  // Keep the two return controls on the ordinary transition relation,
  // excluding just the normal choice of claimant at return.
  action advanceBorrow(allowReturn: bool): bool = any {
    openBorrow, enterSend(Enforce), advance, all { allowReturn, acceptReturn(Enforce) }, closeBorrow, s' = s,
  }
  action step = advanceBorrow(true)

  // Safety invariants.
  val noPreBoundBirth = not(s.preBoundEntered)
  val noMismatchedStart = not(s.mismatchedStart)
  val noMismatchedLoan = not(s.mismatchedLoan)
  val noMismatchedPublish = not(s.mismatchedPublish)
  val uniqueBinding = not(s.dualBound) and not(s.rebound)
    and ((s.boundA != NoCmd and s.boundB != NoCmd) implies s.boundA != s.boundB)
  val ownerWritesOnly = s.boundA == s.ownerBoundA and s.boundB == s.ownerBoundB
  val noInvalidReturn = not(s.invalidReturn)
  val originalClaimant = not(s.wrongClaimant)
  val failedResultHidden = failedEffect implies s.publishedCmd == NoCmd
  val exactReturn = noInvalidReturn
    and (s.accepted implies (s.stage == Returned and s.publishedCmd == s.currentCmd
      and faithful(s, s.caller)))
  val safe = and {
    noPreBoundBirth, noMismatchedStart, noMismatchedLoan, noMismatchedPublish,
    uniqueBinding, ownerWritesOnly, originalClaimant, exactReturn, failedResultHidden,
  }

  // Negative controls: each weakens one rule and must violate its invariant.
  action skipPreBirth = any { step, enterSend(SkipPreBirth) }
  action skipWrapper = any { step, checkBeforeStart(SkipWrapper), loanStep(SkipWrapper) }
  action forwardOnly = any { step, checkBeforeStart(ForwardOnly) }
  action leakAfterFailure = any { step, abortBirth(true) }
  action wrapperBinds = any { step, checkBeforeStart(WrapperBinds) }
  action wrapperCalls = any { step, checkBeforeStart(WrapperCalls) }
  action skipLoanCheck = any { step, loanStep(SkipLoanCheck) }
  action rebindClaim = any { step, checkBeforeStart(RebindClaim) }
  action shareAtStart = any { step, checkBeforeStart(ShareCommand) }
  action shareAtLoan = any { step, loanStep(ShareCommand) }
  action shareCommand = any { shareAtStart, loanStep(ShareCommand), acceptReturn(ShareCommand) }
  // Isolate a return by the original caller after losing the reverse
  // pointer from a return by a different claimant.
  // Restrict both controls to the original caller. A different claimant
  // would test the identity of the presenter instead of the binding.
  action lostCommand = any {
    advanceBorrow(false), loanStep(ShareCommand), checkReturn(s.caller, ShareCommand),
  }
  // Here the caller has the reverse pointer at return but lost the
  // first race. Require all effects to recognize that original winner.
  action lostFirstOwner = any {
    advanceBorrow(false),
    all {
      (s.owner == BindBA and s.caller == ClaimA) or (s.owner == BindAB and s.caller == ClaimB),
      checkBeforeStart(ShareCommand),
    },
    checkReturn(s.caller, Enforce),
  }
  action returnOtherClaim = any {
    step, checkReturn(if (s.caller == ClaimA) ClaimB else ClaimA, ReturnOtherClaim),
  }
  action returnBeforeExit = any { step, acceptReturn(ReturnBeforeExit) }

  // Reachability witnesses under the safe step.
  val neverComplete = not(s.accepted)
  val neverRefusePreBirth = s.lastRefusal != PreBirth
  val neverRefuseCompeting = s.lastRefusal != Competing
  val neverRefuseOmitted = s.lastRefusal != Omitted
  val neverRefuseLoan = s.lastRefusal != LoanDenied
  // Witness failures both before and after local publication. Each
  // requires an actual command faithfully bound to the original caller.
  val boundFailure = s.stage == Returned and faithful(s, s.caller)
  val neverRefuseEffectFailed = not(boundFailure and s.lastRefusal == EffectFailed)
  val neverFailPublication = not(boundFailure and s.lastRefusal == PublishFailed)
  val neverLosePublication = not(boundFailure and s.lastRefusal == TeardownFailed)
  val neverReuseCleanBorrow = not(s.reusedCleanBorrow)

  // Conditional progress and temporal safety:
  // - Once a birth starts, fair progress of advance always settles it to Returned.
  // - Once an exclusive borrow opens, fair advance and closeBorrow always release
  //   it back to Idle, even under repeated pre-birth refusals.
  // - Once either claim binds a command, that binding never clears or changes.
  temporal fairBirth = weakFair(advance, s)
  temporal fairBorrow = weakFair(advance, s) and weakFair(closeBorrow, s)
  temporal birthCompletes = fairBirth implies (inBirth leadsTo (s.stage == Returned))
  temporal borrowReleases = fairBorrow implies ((s.stage != Idle) leadsTo (s.stage == Idle))
  temporal bindingSticky = always(and {
    (s.boundA == Cmd1) implies always(s.boundA == Cmd1),
    (s.boundA == Cmd2) implies always(s.boundA == Cmd2),
    (s.boundB == Cmd1) implies always(s.boundB == Cmd1),
    (s.boundB == Cmd2) implies always(s.boundB == Cmd2),
  })

  // Temporal negative controls (each preserves safe so TLC must find a temporal counterexample).
  temporal stuckBirth = weakFair(finishBirth, s) implies (inBirth leadsTo (s.stage == Returned))
  action retryRefusedBirth = all {
    s.stage == Returned, not(s.accepted), s.publishedCmd == NoCmd,
    s' = { ...s, stage: Birth, lastRefusal: NoRefusal },
  }
  action starveBorrow = any { step, retryRefusedBirth }
  // Each control must detect loss of one particular claim and command.
  action clearBindingOnClose(c: Claim, cmd: Command): bool = all {
    s.stage == Returned, s.currentCmd == cmd, boundOf(s, c) == cmd,
    s' = if (c == ClaimA) { ...closedBorrow, boundA: NoCmd, ownerBoundA: NoCmd }
         else { ...closedBorrow, boundB: NoCmd, ownerBoundB: NoCmd },
  }
  action resetA1 = any { step, clearBindingOnClose(ClaimA, Cmd1) }
  action resetA2 = any { step, clearBindingOnClose(ClaimA, Cmd2) }
  action resetB1 = any { step, clearBindingOnClose(ClaimB, Cmd1) }
  action resetB2 = any { step, clearBindingOnClose(ClaimB, Cmd2) }

  // Require a fair infinite counterexample for the mutant. TLC can
  // refute unconditional bindingSticky with just a finite prefix.
  temporal stickyOnFairTrace = fairBorrow implies bindingSticky

  // Fair-trace reachability witnesses.
  temporal neverFairComplete = fairBorrow implies always(not(s.accepted))
  temporal neverFairCompetingRefusal = fairBorrow implies always(s.lastRefusal != Competing)
  temporal neverFairOmittedRefusal = fairBorrow implies always(s.lastRefusal != Omitted)
  temporal neverFairCleanReuse = fairBorrow implies always(not(s.reusedCleanBorrow))
}
