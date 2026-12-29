// ENG-2304. Focus on the gap between registry and placement, one local
// operation ID, two callers with copies, and a second registry. The
// ordinary pair model handles the individual claims and inventory.
module migrationRestoreAdmission {
  type Caller = Nobody | First | Second
  type Ticket = Initial | Admission | Dispatch | Provision | Spent
  type Phase = Preparing | Checking | Checked | Written | Joined | Bound | Calling | Done
  type Source = Reserved | Claimed | Released
  type Target = Absent | Attempt | Confirmed
  type Fault = Correct | SkipTake | SkipJoin | TakeForeign | JoinForeign
    | TakeProvision | CancelProvision | CancelWinner | ReleasePending
    | ReleaseConverted | UndoJoined | SkipAbort | ForgetClaim | IgnoreLoss
    | SkipCheck | SkipBind | SkipCall | DropPositive | SkipReturn | DuplicateCall
  type State = {
    phase: Phase, ticket: Ticket, provision: bool, held: bool,
    owner: Caller, joiner: Caller, source: Source, target: Target,
    calls: int, agreed: bool,
  }
  var s: State
  pure val start = {
    phase: Preparing, ticket: Initial, provision: false, held: true,
    owner: Nobody, joiner: Nobody, source: Reserved, target: Absent,
    calls: 0, agreed: true,
  }
  action init = s' = start

  // A wrong-kind call presents a real provision initiation to the restore
  // boundary. The pending pointer still belongs to the reserving caller.
  action provision(busy: bool): bool = all {
    s == start,
    s' = { ...s, provision: true, ticket: Provision, phase: if (busy) Calling else Preparing },
  }
  action release = all { s.held, not(s.provision), s' = { ...s, held: false } }
  action stay = s' = s
  action take(who: Caller, local: bool, f: Fault): bool = {
    val issued = s.ticket == Initial or (s.ticket == Provision and f == TakeProvision)
    val allowed = issued and (local or f == TakeForeign)
    val expected = local and not(s.provision) and s.phase == Preparing
    val entered = { ...s, phase: Checking, owner: who,
      ticket: if (f == SkipTake) s.ticket else Admission }
    val cancel = (s.provision and f == CancelProvision) or
      (s.owner != Nobody and f == CancelWinner)
    val refused = { ...s, ticket: if (cancel) Spent else s.ticket,
      source: if (s.source == Reserved and f == ReleasePending) Released else s.source }
    val result = if (allowed) entered else refused
    all {
      who != Nobody,
      s' = { ...result, agreed: s.agreed and (allowed == expected) },
    }
  }

  // Failure before join permits cleanup by the exact owner even after
  // losing the leases. Clearing the attempt does not erase a positive.
  pure def clean(before: State, f: Fault): State = {
    { ...before, phase: Done, ticket: if (f == SkipAbort) before.ticket else Spent,
      source: if (f == ForgetClaim) before.source else Released,
      target: if (before.target == Confirmed and f != DropPositive) Confirmed else Absent }
  }
  action check(f: Fault): bool = {
    val allowed = s.held or f == SkipCheck
    val result = if (allowed) { ...s, phase: Checked } else clean(s, f)
    all {
      s.phase == Checking,
      s' = { ...result, agreed: s.agreed and (allowed == s.held) },
    }
  }
  // No cross-store lock: pair loss can follow the check. Placement can
  // still write, so a join must check the pair again or unwind the claim.
  action record(accepted: bool, f: Fault): bool = all {
    s.phase == Checked,
    s' = if (accepted) { ...s, phase: Written, source: Claimed, target: Attempt }
      else clean(s, f),
  }
  action join(who: Caller, local: bool, f: Fault): bool = {
    val owns = (local or f == JoinForeign) and s.ticket == Admission
    val allowed = owns and (s.held or f == IgnoreLoss)
    val expected = local and s.phase == Written and s.held
    val current = { ...s, joiner: who, phase: Joined,
      ticket: if (f == SkipJoin) s.ticket else Dispatch }
    val refused = if (owns or f == UndoJoined) clean(s, f) else s
    val result = if (allowed) current else refused
    all {
      who != Nobody, s.target != Absent,
      s' = { ...result, agreed: s.agreed and (allowed == expected)
        and (local or result == s) and (s.phase == Written or result == s) },
    }
  }
  // Only the old pending pointer reaches deferred release. It must never
  // consume its durable successor, even if the operation ID is the same.
  action deferredRelease(f: Fault): bool = all {
    s.source == Claimed,
    s' = if (f == ReleaseConverted) { ...s, source: Released } else s,
  }
  action advance(f: Fault): bool = {
    val nextPhase = if (s.phase == Joined) Bound else Calling
    val bypass = (s.phase == Joined and f == SkipBind) or (s.phase == Bound and f == SkipCall)
    val allowed = s.held or bypass
    val result = if (allowed) { ...s, phase: nextPhase,
      calls: if (nextPhase == Calling) s.calls + 1 else s.calls } else clean(s, f)
    all {
      s.phase == Joined or s.phase == Bound,
      s' = { ...result, agreed: s.agreed and (allowed == s.held) },
    }
  }
  action again(f: Fault): bool = all {
    not(s.provision), s.phase == Calling,
    s' = if (f == DuplicateCall) { ...s, calls: s.calls + 1 } else s,
  }
  // An exact callback can confirm before the synchronous reply returns.
  action confirm = all {
    s.phase == Calling, not(s.provision), s.target == Attempt,
    s' = { ...s, target: Confirmed },
  }
  action finish(f: Fault): bool = {
    val result = clean(s, f)
    all {
      s.phase == Calling, not(s.provision),
      s' = { ...result, source: if (f == SkipReturn) s.source else result.source,
        agreed: s.agreed and (s.target != Confirmed or result.target == Confirmed) },
    }
  }
  action compete = any {
    take(First, true, Correct), take(Second, true, Correct),
    take(Second, false, Correct), join(Second, false, Correct),
    join(Second, true, Correct), deferredRelease(Correct), again(Correct),
  }
  action claim = take(First, true, Correct)
  action prepare = any { check(Correct), record(true, Correct), record(false, Correct) }
  action dispatch = any { join(First, true, Correct), advance(Correct) }
  action answer = finish(Correct)
  action step = any {
    provision(false), provision(true), compete, claim, release,
    prepare, dispatch, confirm, answer, stay,
  }
  val beforeWrite = Set(Preparing, Checking, Checked).contains(s.phase)
  val completed = s.phase == Done
  val preJoin = beforeWrite or s.phase == Written
  val expectedTicket = if (s.phase == Preparing) Initial
    else if (preJoin) Admission else if (completed) Spent else Dispatch
  val safe = and {
    s.agreed, s.calls <= 1,
    if (s.provision)
      s.ticket == Provision and s.source == Reserved and s.target == Absent and s.owner == Nobody
    else and {
      s.ticket == expectedTicket,
      (s.owner == Nobody) == (s.phase == Preparing),
      preJoin implies s.joiner == Nobody,
      (not(preJoin) and not(completed)) implies s.joiner != Nobody,
      (s.source == Reserved) == beforeWrite,
      (s.source == Released) == completed,
      (s.target == Attempt) implies s.source == Claimed,
      (s.target == Absent) implies (beforeWrite or completed),
      s.target == Confirmed implies s.calls == 1,
      s.phase == Calling implies s.calls == 1,
    },
  }
  // Select actual progress actions. A rejected replay that stutters at
  // join must not meet the fairness assumption for the next boundary.
  action move = any {
    all { s.phase == Preparing, not(s.provision), claim },
    prepare, all { s.phase == Written, join(First, true, Correct) },
    advance(Correct),
  }
  temporal settles = (not(s.provision) and s.owner != Nobody) leadsTo completed
  temporal progress = (weakFair(move, s) and weakFair(answer, s)) implies settles
  temporal noMove = weakFair(answer, s) implies settles
  temporal noAnswer = weakFair(move, s) implies settles

  // Existence is checked by violating each negated witness.
  val neverOtherProvision = not(s.provision and s.phase == Preparing)
  val neverOtherCall = not(s.provision and s.phase == Calling)
  val neverSecondWins = not(s.owner == Second and s.phase == Checking)
  val neverLostAtWrite = not(s.phase == Written and not(s.held))
  val neverSecondJoins = not(s.owner == First and s.joiner == Second and s.phase == Joined)
  val neverLostAfterJoin = not(s.phase == Joined and not(s.held))
  val neverLostInCall = not(s.phase == Calling and not(s.held))
  val neverDeniedWrite = not(completed and s.held and s.joiner == Nobody)
  val neverLatePositive = not(completed and not(s.held) and s.target == Confirmed)
  val neverReturned = not(completed and s.calls == 1 and s.target == Absent)

  // The unmodified step relation remains available in each control.
  action keepInitial = any { step, take(First, true, SkipTake) }
  action keepAdmission = any { step, join(First, true, SkipJoin) }
  action ignoreIssuer = any { step, take(First, false, TakeForeign) }
  action ignoreJoinIssuer = any { step, join(First, false, JoinForeign) }
  action useProvision = any { step, take(First, true, TakeProvision) }
  action dropProvision = any { step, take(Second, true, CancelProvision) }
  action dropWinner = any { step, take(Second, true, CancelWinner) }
  action releaseOwner = any { step, take(Second, true, ReleasePending) }
  action dropConverted = any { step, deferredRelease(ReleaseConverted) }
  action staleJoin = any { step, join(Second, true, UndoJoined) }
  action forgetOperation = any { step, check(SkipAbort) }
  action leakSource = any { step, join(First, true, ForgetClaim) }
  action admitWithoutPair = any { step, check(SkipCheck) }
  action joinWithoutPair = any { step, join(First, true, IgnoreLoss) }
  action bindWithoutPair = any { step, advance(SkipBind) }
  action callWithoutPair = any { step, advance(SkipCall) }
  action eraseCallback = any { step, finish(DropPositive) }
  action keepClaim = any { step, finish(SkipReturn) }
  action callTwice = any { step, again(DuplicateCall) }
}
