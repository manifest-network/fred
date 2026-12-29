// ENG-2304. One process-local operation registry, two UUIDs in lexical
// order and up to two successful pair acquisitions. No durable authority.
// Model the lock as a single step, including both mutation fences.
module migrationLeasePair {
  type Key = A | B
  pure val both = Set(A, B)
  pure def other(k: Key): Key = if (k == A) B else A
  type Claim = { source: Key, generation: int, registry: int }
  pure val empty = { source: A, generation: 0, registry: 0 }
  type Phase = Absent | Preparing | Admitted | Joined | Bound | Calling
  type Answer = Invalid | SourceBusy | TargetBusy | Acquired
  type Fault = Correct | SourceFirst | ClaimOne | FoulSnapshot | MissSourceFence | MissTargetFence
    | StealBusy | ForgetOperation | DuringDrain | IgnoreIssuer | IgnoreGeneration
    | HalfRelease | AllowStale | BeginDuringDrain | WrongTarget | LoneClaim
    | AdmitWrong | JoinWrong | AdmitLost | JoinLost | BindLost | CallLost
    | ClaimTracked | SkipInstall | SkipRemoval
  type State = {
    // Slot 0 is free, -1 is an ordinary claim, positive is a pair generation.
    slots: Key -> int, held: Claim, firstTicket: Claim, issued: int, closing: bool,
    // Since the last inventory. Changes are the reference history.
    fenced: Set[Key], changed: Set[Key],
    phase: Phase, op: Claim,
    // Keep every decision checked at its linearization point, including in multi-step schedules.
    agreed: bool,
  }
  var s: State
  pure val unused = Map(A -> 0, B -> 0)
  action init = s' = {
    slots: unused, held: empty, firstTicket: empty, issued: 0, closing: false,
    fenced: Set(), changed: Set(), phase: Absent, op: empty, agreed: true,
  }
  def tracked(k: Key): bool = s.phase != Absent and other(s.op.source) == k
  def busy(k: Key): bool = s.slots.get(k) != 0 or tracked(k)
  def reason(source: Key): Answer = {
    if (s.closing) Invalid
    else if (busy(A)) (if (source == A) SourceBusy else TargetBusy)
    else if (busy(B)) (if (source == B) SourceBusy else TargetBusy)
    else Acquired
  }
  action acquire(source: Key, f: Fault): bool = {
    val first = if (f == SourceFirst) source else A
    val last = other(first)
    val firstBusy = s.slots.get(first) != 0 or (tracked(first) and f != ForgetOperation)
    val lastBusy = s.slots.get(last) != 0 or (tracked(last) and f != ForgetOperation)
    val answer = if (s.closing and f != DuringDrain) Invalid
      else if (firstBusy) (if (first == source) SourceBusy else TargetBusy)
      else if (lastBusy and f != StealBusy) (if (last == source) SourceBusy else TargetBusy)
      else Acquired
    val gen = s.issued + 1
    val token = { source: source, generation: gen, registry: 1 }
    val partial = not(firstBusy) and lastBusy and not(s.closing)
    val rejected = { ...s,
      slots: if (partial and f == ClaimOne) s.slots.set(first, gen) else s.slots,
      fenced: if (partial and f == FoulSnapshot) s.fenced.union(Set(first)) else s.fenced,
    }
    val accepted = { ...s, held: token, firstTicket: if (gen == 1) token else s.firstTicket, issued: gen, slots: Map(A -> gen, B -> gen),
      fenced: if (f == MissSourceFence) s.fenced.union(Set(other(source))) else both, changed: both,
    }
    val after = if (answer == Acquired) accepted else rejected
    all {
      s.issued < 2,
      s' = { ...after, agreed: s.agreed and (answer == reason(source)) },
    }
  }
  def current(c: Claim, f: Fault): bool = and {
    c.generation > 0, c.registry == 1 or f == IgnoreIssuer,
    s.slots.get(c.source) == c.generation or (f == IgnoreGeneration and s.slots.get(c.source) > 0),
    s.slots.get(other(c.source)) == c.generation or (f == IgnoreGeneration and s.slots.get(other(c.source)) > 0),
  }
  action release(c: Claim, f: Fault): bool = {
    val accepted = current(c, f)
    val freed = { ...s, held: empty,
      slots: if (f == HalfRelease) s.slots.set(c.source, 0) else unused,
      fenced: if (f == MissTargetFence) s.fenced.union(Set(c.source)) else both, changed: both,
    }
    val after = if (accepted) freed else s
    all {
      c != empty,
      s' = { ...after, agreed: s.agreed and (accepted == (c == s.held)) },
    }
  }
  // Origins of capabilities that can be presented again. No caller can
  // construct an unissued role swap from the opaque halves.
  val old = s.firstTicket
  val foreign = { ...s.held, registry: 2 }
  action drop = all { s.held != empty, release(s.held, Correct) }
  action replay(f: Fault): bool = all { old != empty, old != s.held, release(old, f) }
  action alien(f: Fault): bool = all { s.held != empty, release(foreign, f) }
  action stop = all { not(s.closing), s' = { ...s, closing: true } }
  action stay = s' = s
  action take = any { acquire(A, Correct), acquire(B, Correct) }

  // Exercise inventory between any two actions. A stale observation must
  // stay unusable even when a split-second lifecycle action has finished.
  action capture = s' = { ...s, fenced: Set(), changed: Set() }
  action single(k: Key, fromInventory: bool, f: Fault): bool = {
    val allowed = not(s.closing) and s.slots.get(k) == 0 and (not(tracked(k)) or f == ClaimTracked)
      and (not(fromInventory) or not(s.fenced.contains(k)) or f == AllowStale)
    val reference = not(s.closing) and not(busy(k)) and (not(fromInventory) or not(s.changed.contains(k)))
    val mark = if (fromInventory) Set() else Set(k)
    val after = if (allowed) { ...s, slots: s.slots.set(k, -1),
      fenced: s.fenced.union(mark), changed: s.changed.union(mark) } else s
    s' = { ...after, agreed: s.agreed and (allowed == reference) }
  }
  action giveBack(k: Key): bool = all {
    s.slots.get(k) == -1,
    s' = { ...s, slots: s.slots.set(k, 0),
      fenced: s.fenced.union(Set(k)), changed: s.changed.union(Set(k)) },
  }
  action ordinary = {
    nondet k = both.oneOf()
    any { single(k, false, Correct), single(k, true, Correct), giveBack(k) }
  }
  action common = any { take, drop, replay(Correct), alien(Correct), stop, stay }
  action inventory = any { common, capture, ordinary }

  // The admission owner supplies the requested target. Before recording
  // or joining the durable attempt, match its source and target as well.
  action start(c: Claim, target: Key, f: Fault): bool = {
    val accepted = (not(s.closing) or f == BeginDuringDrain) and
      (target == other(c.source) or f == WrongTarget) and (current(c, f) or f == LoneClaim)
    val valid = not(s.closing) and c == s.held and target != c.source
    val after = if (accepted) { ...s, phase: Preparing, op: c,
      changed: s.changed.union(Set(other(c.source))),
      fenced: if (f == SkipInstall) s.fenced else s.fenced.union(Set(target)),
    } else s
    all {
      s.phase == Absent, c != empty,
      s' = { ...after, agreed: s.agreed and (accepted == valid) },
    }
  }
  action register = all { s.held != empty, start(s.held, other(s.held.source), Correct) }
  action advance(matching: bool, f: Fault): bool = {
    val requiresRecord = s.phase == Preparing or s.phase == Admitted
    val bypass = or {
      s.phase == Preparing and f == AdmitLost, s.phase == Admitted and f == JoinLost,
      s.phase == Joined and f == BindLost, s.phase == Bound and f == CallLost,
    }
    val ignoreRecord = (s.phase == Preparing and f == AdmitWrong) or
      (s.phase == Admitted and f == JoinWrong)
    val accepted = (current(s.op, f) or bypass) and (not(requiresRecord) or matching or ignoreRecord)
    val expected = s.held == s.op and (not(requiresRecord) or matching)
    val after = if (s.phase == Preparing) Admitted else if (s.phase == Admitted) Joined
      else if (s.phase == Joined) Bound else Calling
    all {
      s.phase != Absent, s.phase != Calling,
      s' = { ...s, phase: if (accepted) after else s.phase, agreed: s.agreed and (accepted == expected) },
    }
  }
  action proceed = advance(true, Correct)
  action retire(f: Fault): bool = {
    val target = Set(other(s.op.source))
    all {
      s.phase != Absent,
      s' = { ...s, phase: Absent, op: empty, changed: s.changed.union(target),
        fenced: if (f == SkipRemoval) s.fenced else s.fenced.union(target) },
    }
  }
  action abort = all { s.phase != Calling, retire(Correct) }
  // Return here subsumes eventual callback/timeout settlement of a tracked
  // call. It does not require obtaining fresh preparation authority.
  action finish = all { s.phase == Calling, retire(Correct) }
  action dispatch = any {
    common, register, start(old, other(old.source), Correct),
    start(foreign, other(foreign.source), Correct), start(s.held, s.held.source, Correct),
    proceed, advance(false, Correct), abort, finish,
  }

  // Inventory can be taken while a call is outstanding or after the
  // pair is released. The tracked target still excludes ordinary work.
  action together = any { dispatch, capture, ordinary }

  val exclusive = if (s.held == empty) s.slots.get(A) <= 0 and s.slots.get(B) <= 0
    else s.slots.get(A) == s.held.generation and s.slots.get(B) == s.held.generation
  val safe = s.agreed and exclusive and s.changed == s.fenced and
    (s.phase == Absent or s.slots.get(other(s.op.source)) != -1)
  val idle = s.phase == Absent and s.slots == unused
  temporal drained = s.closing leadsTo idle
  temporal progress = (weakFair(drop, s) and weakFair(abort, s) and weakFair(finish, s)) implies drained
  temporal noRelease = (weakFair(abort, s) and weakFair(finish, s)) implies drained
  temporal noAbort = (weakFair(drop, s) and weakFair(finish, s)) implies drained
  temporal noReturn = (weakFair(drop, s) and weakFair(abort, s)) implies drained

  // Independent claims taken before closure also keep the registry
  // nonempty. Each holder must eventually return its own slot.
  temporal jointDrain = (weakFair(drop, s) and weakFair(abort, s) and weakFair(finish, s)
    and weakFair(giveBack(A), s) and weakFair(giveBack(B), s)) implies drained
  temporal noReturnA = (weakFair(drop, s) and weakFair(abort, s) and weakFair(finish, s)
    and weakFair(giveBack(B), s)) implies drained
  temporal noReturnB = (weakFair(drop, s) and weakFair(abort, s) and weakFair(finish, s)
    and weakFair(giveBack(A), s)) implies drained

  // Reachability of useful interleavings under the actual protocol.
  val noBothBusy = not(s.slots.get(A) == -1 and s.slots.get(B) == -1)
  val noSecondBusy = not(s.slots.get(B) == -1 and s.slots.get(A) == 0 and s.fenced == Set(B))
  val noBeforeRelease = not(s.held != empty and s.fenced == Set())
  val noAfterRelease = not(s.issued == 1 and s.held == empty and s.fenced == both)
  val noReversed = not(s.held.generation == 2 and s.held.source != old.source)
  val noLostBeforeAdmission = not(s.phase == Preparing and s.held == empty)
  val noLostBeforeJoin = not(s.phase == Admitted and s.held == empty)
  val noLostBeforeBind = not(s.phase == Joined and s.held == empty)
  val noLostBeforeCall = not(s.phase == Bound and s.held == empty)
  val noLostAfterCall = not(s.phase == Calling and s.held == empty)
  val noClosingCall = not(s.phase == Calling and s.closing)
  val noRestored = not(s.phase == Calling and s.op.generation == 2 and s.op.source == B)
  val noReusedSource = not(s.phase == Calling and s.held == empty and s.slots.get(s.op.source) == -1)
  val noInstallFence = not(s.phase == Preparing and s.held != empty and s.fenced == Set(B))
  val noRemovalFence = not(s.phase == Absent and s.held != empty and s.fenced == Set(A))
  val noDrained = not(s.issued > 0 and s.closing and idle)

  // Each mutation adds one possible broken action to its own scope.
  action preferSource = any { inventory, acquire(B, SourceFirst) }
  action partialClaim = any { inventory, acquire(A, ClaimOne) }
  action failedFence = any { inventory, acquire(A, FoulSnapshot) }
  action skipAcquireFence = any { inventory, acquire(A, MissSourceFence) }
  action skipReleaseFence = any { inventory, release(s.held, MissTargetFence) }
  action steal = any { inventory, acquire(B, StealBusy) }
  action ignoreDrain = any { inventory, acquire(A, DuringDrain) }
  action releaseForeign = any { inventory, alien(IgnoreIssuer) }
  action releaseOlder = any { inventory, all { s.held.generation == 2, replay(IgnoreGeneration) } }
  action splitRelease = any { inventory, release(s.held, HalfRelease) }
  action useStale = any { inventory, single(B, true, AllowStale) }
  action coverOperation = any { dispatch, acquire(A, ForgetOperation) }
  action initAfterDrain = any { dispatch, start(s.held, B, BeginDuringDrain) }
  action swapTarget = any { dispatch, start(s.held, s.held.source, WrongTarget) }
  action reuseTicket = any { dispatch, start(old, other(old.source), LoneClaim) }
  action staleGeneration = any {
    dispatch, all { s.held.generation == 2, start(old, other(old.source), IgnoreGeneration) },
  }
  action foreignStart = any { dispatch, start(foreign, other(foreign.source), IgnoreIssuer) }
  action recordMismatch = any { dispatch, advance(false, AdmitWrong) }
  action joinMismatch = any { dispatch, advance(false, JoinWrong) }
  action admitReleased = any { dispatch, advance(true, AdmitLost) }
  action joinReleased = any { dispatch, advance(true, JoinLost) }
  action bindReleased = any { dispatch, advance(true, BindLost) }
  action callReleased = any { dispatch, advance(true, CallLost) }
  action takeTracked = any { together, single(B, false, ClaimTracked) }
  action skipInstallFence = any { together, start(s.held, B, SkipInstall) }
  action skipRemovalFence = any { together, retire(SkipRemoval) }
}
