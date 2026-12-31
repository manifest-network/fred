// ENG-2304. One registry operation, two callers with copies, and a
// second registry. The pair model covers individual lease acquisition.
module migrationRestoreAdmission {
  type Caller = Nobody | First | Second
  type Presented = Local | Foreign | Zero
  type Ticket = Initial | Admission | Refusal | Dispatch | Provision | Spent
  type Phase = Preparing | Checking | Checked | Written | UndoPending | UndoAttempt | Unwound
    | Joined | Bound | Calling | UndoDispatch | DispatchUnwound | Done
  type Source = Reserved | Claimed | Released | Replacement
  type Target = Absent | Attempt | Confirmed | ConfirmedAfterLoss
  // Record the observation at each boundary. A later release changes
  // neither the original mismatch nor the result of the store write.
  type Substitution = Original | OtherOwner | LaterOwner
  type Write = NotTried | Denied | WithPair | AfterLoss
  type Fault = Correct | SkipTake | SkipJoin | TakeForeign | JoinForeign
    | TakeZero | AcceptZeroPair | AcceptForeignPair | JoinZero | RefuseZero | RefuseForeign | SkipOwnership
    | TakeProvision | CancelProvision | CancelWinner | ReleasePending
    | RetirePending | RetireAttempt | CopyRefusal | DropReplacement | RetireDispatch
    | ReleaseConverted | UndoJoined | UndoRolledBack | UndoRetired | UndoReturned
    | SkipAbort | ForgetClaim | IgnoreLoss | SkipCheck | SkipBind | SkipCall
    | DropPositive | SkipReturn | DuplicateCall
  type State = {
    phase: Phase, ticket: Ticket, provision: bool, held: bool,
    owner: Caller, joiner: Caller, source: Source, target: Target,
    calls: int, agreed: bool, substitution: Substitution, write: Write,
  }
  var s: State
  pure val start = {
    phase: Preparing, ticket: Initial, provision: false, held: true,
    owner: Nobody, joiner: Nobody, source: Reserved, target: Absent,
    calls: 0, agreed: true, substitution: Original, write: NotTried,
  }
  val replaced = s.substitution != Original
  val written = s.write == WithPair or s.write == AfterLoss
  val confirmed = s.target == Confirmed or s.target == ConfirmedAfterLoss
  action init = s' = start
  action stay = s' = s
  action provision(busy: bool): bool = all {
    s == start,
    s' = { ...s, provision: true, ticket: Provision, phase: if (busy) Calling else Preparing },
  }
  action release = all { s.held, not(s.provision), s' = { ...s, held: false } }
  // A caller presents a reservation not issued for this pair. It may
  // belong to a later pair after release, or have no pair owner at all.
  action changeSource = all {
    not(s.provision), s.source == Reserved, s.phase == Preparing or s.phase == Checking,
    s' = { ...s, source: Replacement, substitution: if (s.held) OtherOwner else LaterOwner },
  }
  action substitute = all { s.held, changeSource }
  action replace = all { not(s.held), changeSource }

  action take(who: Caller, p: Presented, f: Fault): bool = {
    val issued = s.ticket == Initial or (s.ticket == Provision and f == TakeProvision)
    val allowed = issued and (p == Local or (p == Foreign and f == TakeForeign)
      or (p == Zero and f == TakeZero))
    val expected = p == Local and not(s.provision) and s.phase == Preparing
    val entered = { ...s, phase: Checking, owner: who,
      ticket: if (f == SkipTake) s.ticket else Admission }
    val cancel = (s.provision and f == CancelProvision) or
      (s.owner != Nobody and f == CancelWinner)
    val refused = { ...s, ticket: if (cancel) Spent else s.ticket,
      source: if (s.source == Reserved and f == ReleasePending) Released else s.source }
    val result = if (allowed) entered else refused
    all {
      who != Nobody,
      s' = { ...result, agreed: s.agreed and (allowed == expected) and (expected or result == s) },
    }
  }

  // Refusal consumes exactly the same admission as join. Pair loss
  // revokes dispatch, but does not revoke the obligation to clean up.
  pure def refuse(before: State, p: Presented, f: Fault): State = {
    val valid = p == Local or (p == Zero and f == RefuseZero) or (p == Foreign and f == RefuseForeign)
    val pending = before.target == Absent
    val early = not(before.held) and (if (pending) f == RetirePending else f == RetireAttempt)
    if (valid and before.ticket == Admission)
      { ...before, phase: if (pending) UndoPending else UndoAttempt,
        ticket: if (early) Spent else if (f == CopyRefusal) Admission else Refusal }
    else before
  }

  // The owner's valid refusals are on the failed check, write and join
  // paths below. A stale copy or invalid input must never run rollback.
  action decline(p: Presented, f: Fault): bool = {
    val result = refuse(s, p, f)
    all {
      p != Local or (s.owner != Nobody and s.ticket != Admission),
      s' = { ...result, agreed: s.agreed and result == s },
    }
  }
  pure def holds(before: State, p: Presented, f: Fault): bool =
    before.ticket == Admission and (p == Local or (p == Zero and f == AcceptZeroPair)
      or (p == Foreign and f == AcceptForeignPair))
      and (before.held or f == SkipCheck)

  action probePair(p: Presented, f: Fault): bool = all {
    p != Local or (s.owner != Nobody and s.ticket != Admission),
    s' = { ...s, agreed: s.agreed and not(holds(s, p, f)) },
  }
  action check(f: Fault): bool = {
    val allowed = holds(s, Local, f) and (s.source == Reserved or f == SkipOwnership)
    val result = if (allowed) { ...s, phase: Checked } else refuse(s, Local, f)
    all {
      s.phase == Checking,
      s' = { ...result, agreed: s.agreed and (allowed == (s.held and not(replaced))) },
    }
  }
  // No cross-store lock. Pair loss can follow the check. A copy of
  // the resulting claim can outlive both rollback and retirement.
  action record(accepted: bool, f: Fault): bool = all {
    s.phase == Checked,
    s' = if (accepted) { ...s, phase: Written, source: Claimed, target: Attempt,
        write: if (s.held) WithPair else AfterLoss }
      else refuse({ ...s, write: Denied }, Local, f),
  }
  action join(who: Caller, p: Presented, f: Fault): bool = {
    val valid = p == Local or (p == Foreign and f == JoinForeign) or (p == Zero and f == JoinZero)
    val allowed = valid and s.ticket == Admission and (s.held or f == IgnoreLoss)
    val expected = p == Local and s.phase == Written and s.held
    val current = { ...s, joiner: who, phase: Joined,
      ticket: if (f == SkipJoin) s.ticket else Dispatch }
    val staleUndo = p == Local and or {
      f == UndoJoined and s.phase == Joined,
      f == UndoRolledBack and s.phase == Unwound,
      f == UndoRetired and s.phase == Done and s.calls == 0,
      f == UndoReturned and s.phase == Done and s.calls == 1 and s.target == Absent,
    }
    val rejected = if (staleUndo) { ...s, phase: UndoAttempt, ticket: Refusal } else refuse(s, p, f)
    val result = if (allowed) current else rejected
    all {
      who != Nobody, written or p == Zero,
      s' = { ...result, agreed: s.agreed and (allowed == expected)
        and ((p == Local and s.phase == Written) or result == s) },
    }
  }
  action deferredRelease(f: Fault): bool = all {
    s.source == Claimed,
    s' = if (f == ReleaseConverted) { ...s, source: Released } else s,
  }

  // Refusal after join keeps the dispatch tracked across the store
  // call. Include a metadata or store mismatch even with a live pair.
  pure def dispose(before: State, f: Fault): State =
    { ...before, phase: UndoDispatch, ticket: if (f == RetireDispatch) Spent else Dispatch }
  action mismatch = all { s.phase == Joined, s' = dispose(s, Correct) }
  action advance(f: Fault): bool = {
    val nextPhase = if (s.phase == Joined) Bound else Calling
    val bypass = (s.phase == Joined and f == SkipBind) or (s.phase == Bound and f == SkipCall)
    val allowed = s.held or bypass
    val result = if (allowed) { ...s, phase: nextPhase,
      calls: if (nextPhase == Calling) s.calls + 1 else s.calls } else dispose(s, f)
    all {
      s.phase == Joined or s.phase == Bound,
      s' = { ...result, agreed: s.agreed and (allowed == s.held) },
    }
  }
  action again(f: Fault): bool = all {
    not(s.provision), s.phase == Calling,
    s' = if (f == DuplicateCall) { ...s, calls: s.calls + 1 } else s,
  }
  // The callback releases the source. The dispatch remains visible
  // until synchronous return, even if the caller reports refusal.
  action confirm = all {
    s.phase == Calling, not(s.provision), s.target == Attempt,
    s' = { ...s, source: Released, target: if (s.held) Confirmed else ConfirmedAfterLoss },
  }
  action finish(f: Fault): bool = {
    val result = if (confirmed)
      { ...s, phase: Done, ticket: Spent, target: if (f == DropPositive) Absent else s.target }
      else dispose(s, f)
    all {
      s.phase == Calling, not(s.provision),
      s' = { ...result, agreed: s.agreed and (not(confirmed) or result.target == s.target) },
    }
  }
  val undoing = Set(UndoPending, UndoAttempt, UndoDispatch).contains(s.phase)
  val unwound = s.phase == Unwound or s.phase == DispatchUnwound
  action rollback(f: Fault): bool = {
    val forget = (s.phase == UndoAttempt and f == ForgetClaim) or (s.calls == 1 and f == SkipReturn)
    all {
      undoing, s.ticket == Refusal or s.ticket == Dispatch,
      s' = { ...s, phase: if (s.ticket == Dispatch) DispatchUnwound else Unwound,
        target: Absent, source: if (s.source == Replacement and f != DropReplacement) Replacement
          else if (s.source == Claimed and forget) Claimed else Released },
    }
  }
  action retire(f: Fault): bool = all {
    unwound,
    s' = { ...s, phase: Done, ticket: if (f == SkipAbort) s.ticket else Spent },
  }
  action zero = any {
    take(Second, Zero, Correct), probePair(Zero, Correct),
    join(Second, Zero, Correct), decline(Zero, Correct),
  }
  action compete = any {
    take(First, Local, Correct), take(Second, Local, Correct),
    take(Second, Foreign, Correct), join(Second, Foreign, Correct),
    join(Second, Local, Correct), join(First, Local, Correct),
    decline(Foreign, Correct), decline(Local, Correct), probePair(Foreign, Correct), probePair(Local, Correct),
    deferredRelease(Correct), again(Correct), zero,
  }
  action claim = take(First, Local, Correct)
  action move = any {
    check(Correct), record(true, Correct), record(false, Correct),
    all { s.phase == Written, join(s.owner, Local, Correct) },
  }
  action dispatch = any { advance(Correct), mismatch }
  action answer = finish(Correct)
  action restorePlacement = rollback(Correct)
  action untrack = retire(Correct)
  action step = any {
    provision(false), provision(true), compete, release, substitute, replace, stay,
    move, dispatch, confirm, answer, restorePlacement, untrack,
  }
  val beforeWrite = Set(Preparing, Checking, Checked).contains(s.phase)
  val completed = s.phase == Done
  val preJoin = beforeWrite or s.phase == Written
  val refusing = Set(UndoPending, UndoAttempt, Unwound).contains(s.phase)
  val tracked = s.ticket != Spent
  val canAdmitTarget = not(s.held) and not(tracked)
  val expectedTicket = if (s.phase == Preparing) Initial
    else if (preJoin) Admission else if (refusing) Refusal
    else if (completed) Spent else Dispatch
  val safe = and {
    s.agreed, s.calls <= 1,
    if (s.provision)
      s.ticket == Provision and s.source == Reserved and s.target == Absent and s.owner == Nobody
    else and {
      s.ticket == expectedTicket,
      (s.owner == Nobody) == (s.phase == Preparing),
      (preJoin or refusing) implies s.joiner == Nobody,
      Set(Joined, Bound, Calling, UndoDispatch, DispatchUnwound).contains(s.phase) implies s.joiner != Nobody,
      replaced == (s.source == Replacement),
      (s.substitution == LaterOwner or s.write == AfterLoss or s.target == ConfirmedAfterLoss) implies not(s.held),
      (beforeWrite or replaced) implies s.write == NotTried,
      s.write == Denied implies (s.phase == UndoPending or s.phase == Unwound or completed),
      replaced implies (not(written) and s.target == Absent and s.calls == 0),
      (s.source == Reserved or s.source == Replacement)
        == (beforeWrite or s.phase == UndoPending or replaced),
      (s.source == Released) == ((completed or unwound or confirmed) and not(replaced)),
      (s.target == Attempt) == (s.source == Claimed),
      written or (s.joiner == Nobody and s.target == Absent),
      not(completed) implies ((s.target == Absent) == (beforeWrite or s.phase == UndoPending or unwound)),
      completed implies s.target != Attempt,
      (undoing or unwound) implies tracked,
      canAdmitTarget implies (completed and s.target != Attempt and s.source != Reserved and s.source != Claimed),
      confirmed implies s.calls == 1,
      s.phase == Calling implies s.calls == 1,
    },
  }
  // Progress starts with the winner. A refused replay cannot discharge
  // fairness at a later boundary. Rollback and untracking are independent.
  temporal settles = (not(s.provision) and s.owner != Nobody) leadsTo completed
  temporal progress = (
    weakFair(move, s) and weakFair(dispatch, s) and weakFair(answer, s)
    and weakFair(restorePlacement, s) and weakFair(untrack, s)) implies settles
  temporal noMove = (
    weakFair(dispatch, s) and weakFair(answer, s) and weakFair(restorePlacement, s)
    and weakFair(untrack, s)) implies settles
  temporal noDispatch = (
    weakFair(move, s) and weakFair(answer, s) and weakFair(restorePlacement, s)
    and weakFair(untrack, s)) implies settles
  temporal noAnswer = (
    weakFair(move, s) and weakFair(dispatch, s) and weakFair(restorePlacement, s)
    and weakFair(untrack, s)) implies settles
  temporal noRollback = (
    weakFair(move, s) and weakFair(dispatch, s) and weakFair(answer, s)
    and weakFair(untrack, s)) implies settles
  temporal noRetire = (
    weakFair(move, s) and weakFair(dispatch, s) and weakFair(answer, s)
    and weakFair(restorePlacement, s)) implies settles

  // Existence is checked by violating each negated witness.
  val neverOtherProvision = not(s.provision and s.phase == Preparing)
  val neverOtherCall = not(s.provision and s.phase == Calling)
  val neverSecondWins = not(s.owner == Second and s.phase == Checking)
  val neverLostAtWrite = not(s.phase == Written and s.write == AfterLoss)
  val neverSecondJoins = not(s.owner == First and s.joiner == Second and s.phase == Joined)
  val neverLostAfterJoin = not(s.phase == Joined and not(s.held))
  val neverLostInCall = not(s.phase == Calling and not(s.held))
  val neverDeniedWrite = not(completed and s.held and s.write == Denied and s.source == Released)
  val neverPendingRollback = not(tracked and not(s.held) and s.phase == UndoPending
    and s.write == NotTried and s.source == Reserved)
  val neverAttemptRollback = not(tracked and not(s.held) and s.phase == UndoAttempt
    and s.write == WithPair and s.target == Attempt)
  val neverRolledBack = not(tracked and written and s.phase == Unwound and s.target == Absent)
  val neverLaterSource = not(completed and s.source == Replacement and s.substitution == LaterOwner)
  val neverLatePositive = not(completed and s.target == ConfirmedAfterLoss)
  val neverOtherOwner = not(completed and s.substitution == OtherOwner and s.held)
  val neverOtherWinner = not(s.owner == Second and s.joiner == Second)
  val neverInline = not(s.phase == Calling and s.source == Released and tracked)
  val neverDisposing = not(s.phase == UndoDispatch and tracked and s.held and s.calls == 0)
  val neverAwaitAbort = not(s.phase == DispatchUnwound and tracked and not(s.held))
  val neverAborted = not(completed and written and s.joiner == Nobody and s.target == Absent)
  val neverReturned = not(completed and s.calls == 1 and s.target == Absent)

  // The unmodified step relation remains available in each control.
  action keepInitial = any { step, take(First, Local, SkipTake) }
  action keepAdmission = any { step, join(First, Local, SkipJoin) }
  action ignoreIssuer = any { step, take(First, Foreign, TakeForeign) }
  action ignoreJoinIssuer = any { step, join(First, Foreign, JoinForeign) }
  action useProvision = any { step, take(First, Local, TakeProvision) }
  action dropProvision = any { step, take(Second, Local, CancelProvision) }
  action dropWinner = any { step, take(Second, Local, CancelWinner) }
  action releaseOwner = any { step, take(Second, Local, ReleasePending) }
  action dropConverted = any { step, deferredRelease(ReleaseConverted) }
  action staleJoin = any { step, join(Second, Local, UndoJoined) }
  action forgetOperation = any { step, retire(SkipAbort) }
  action takeZero = any { step, take(First, Zero, TakeZero) }
  action holdZero = any { step, probePair(Zero, AcceptZeroPair) }
  action holdForeign = any { step, probePair(Foreign, AcceptForeignPair) }
  action joinZero = any { step, join(Second, Zero, JoinZero) }
  action refuseZero = any { step, decline(Zero, RefuseZero) }
  action foreignRefusal = any { step, decline(Foreign, RefuseForeign) }
  action trustSubstitute = any { step, check(SkipOwnership) }
  action reuseOnFailure = any { step, record(false, CopyRefusal) }
  action untrackDispatch = any { step, advance(RetireDispatch) }
  action revisitRollback = any { step, join(Second, Local, UndoRolledBack) }
  action revisitRetired = any { step, join(Second, Local, UndoRetired) }
  action revisitReturned = any { step, join(Second, Local, UndoReturned) }
  action untrackPending = any { step, check(RetirePending) }
  action untrackAttempt = any { step, join(First, Local, RetireAttempt) }
  action keepRefusal = any { step, join(First, Local, CopyRefusal) }
  action revokeReplacement = any { step, rollback(DropReplacement) }
  action leakSource = any { step, rollback(ForgetClaim) }
  action admitWithoutPair = any { step, check(SkipCheck) }
  action joinWithoutPair = any { step, join(First, Local, IgnoreLoss) }
  action bindWithoutPair = any { step, advance(SkipBind) }
  action callWithoutPair = any { step, advance(SkipCall) }
  action eraseCallback = any { step, finish(DropPositive) }
  action keepClaim = any { step, rollback(SkipReturn) }
  action callTwice = any { step, again(DuplicateCall) }
}
