// ENG-2313. Read-only recovery of a committed private import.
// The two members have epochs one and three. A grant at epoch two
// was retired without a writer. The latest checkpoint authenticates
// the whole prefix and the serialized owner (phase and stopped cohort),
// but does not supply a replacement member epoch.
module migrationReceiptRecovery {
  type Row = Empty | EmptyRetired | DirtyFirst | SingleOne | Single | Skipped
           | Admitted | Writing | DirtyNext | Drained | Cleared | Complete | RetiredAfter
  type Origin = Retained | Bound
  type Phase = Lookup | Captured | Detached | Checked | Reported | Denied
  type Refusal = NoRefusal | Busy | Conflict | Blocked | Canceled | Corrupt
  type Issue = Healthy | Reopened | OtherFence | WrongOrigin | OtherCohort
             | BrokenJournal | ReservedProject | LedgerDrift | Hold | Expired
  type Mutation = Exact | UseLatest | AliasOrdinal | AlterScopeEpoch | AlterSourceFence
                | AlterLayout | AlterMemberEpoch | AlterProject | AlterRoot
                | AlterMarker | AlterDigest | AlterCount | IgnoreStamp | IgnoreOwnerStamp
  type Stamp = { row: Row, owner: int }
  type Scope = { volume: int, epoch: int, sourceFence: int, layout: int }
  type Member = { epoch: int, project: int, root: int, marker: int, digest: int }
  type Snapshot = { stamp: Stamp, scope: Scope, member: Member, durable: int }
  type State = {
    origin: Origin, row: Row, owner: int, wanted: int, phase: Phase,
    refusal: Refusal, issue: Issue, saved: Snapshot, checkedStamp: Stamp,
    supplied: Mutation, retried: bool, rechecked: bool,
    badLookup: bool, badCheck: bool, badRefusal: bool, leaked: bool,
  }
  var s: State

  pure val first = { epoch: 1, project: 17, root: 41, marker: 42, digest: 81 }
  pure val second = { epoch: 3, project: 18, root: 43, marker: 44, digest: 82 }
  pure val missing = { epoch: 0, project: 0, root: 0, marker: 0, digest: 0 }
  pure val noScope = { volume: 0, epoch: 0, sourceFence: 0, layout: 0 }
  pure val noStamp = { row: Empty, owner: 0 }
  pure val none = { stamp: noStamp, scope: noScope, member: missing, durable: 0 }
  pure val rows = Set(Empty, EmptyRetired, DirtyFirst, SingleOne, Single, Skipped,
                      Admitted, Writing, DirtyNext, Drained, Cleared, Complete, RetiredAfter)
  pure val unstable = Set(DirtyFirst, Admitted, Writing, DirtyNext)
  pure val issues = Set(Reopened, OtherFence, WrongOrigin, OtherCohort, BrokenJournal,
                        ReservedProject, LedgerDrift, Hold, Expired)
  pure val substitutions = Set(AliasOrdinal, AlterScopeEpoch, AlterSourceFence, AlterLayout,
                               AlterMemberEpoch, AlterProject, AlterRoot, AlterMarker,
                               AlterDigest, AlterCount)

  pure def prefix(r: Row): List[Member] =
    if (r == Complete or r == RetiredAfter) [first, second]
    else if (r == Empty or r == EmptyRetired or r == DirtyFirst) []
    else [first]
  pure def durableCount(r: Row): int =
    if (r == Empty or r == EmptyRetired or r == DirtyFirst) 0
    else if (r == SingleOne) 1
    else 2
  pure def latest(r: Row): int =
    if (r == Empty) 0
    else if (r == EmptyRetired or r == DirtyFirst or r == SingleOne or r == Single) 1
    else if (r == Skipped) 2
    else if (r == RetiredAfter) 4
    else 3
  pure def memberAt(r: Row, n: int): Member =
    if (n < 1 or n > prefix(r).length()) missing else prefix(r).nth(n - 1)
  pure def scopeFor(n: int, m: Member): Scope =
    if (m == missing) noScope else { volume: n, epoch: m.epoch, sourceFence: 7, layout: 55 }
  pure def observation(r: Row, owner: int, n: int): Snapshot = {
    val m = memberAt(r, n)
    { stamp: { row: r, owner: owner }, scope: scopeFor(n, m), member: m, durable: durableCount(r) }
  }
  pure def nextRows(r: Row): Set[Row] = match r {
    | Single => Set(Skipped, Admitted, Writing, DirtyNext, Drained, Cleared, Complete)
    | Skipped => Set(Admitted, Writing, DirtyNext, Drained, Cleared, Complete)
    | Admitted => Set(Writing, DirtyNext, Drained, Cleared, Complete)
    | Writing => Set(DirtyNext, Drained, Cleared, Complete)
    | DirtyNext => Set(Drained, Cleared, Complete)
    | Drained => Set(Cleared, Complete)
    | Cleared => Set(Complete)
    | Complete => Set(RetiredAfter)
    | _ => Set()
  }
  pure def issueRefusal(d: Issue): Refusal = match d {
    | Healthy => NoRefusal
    | Expired => Canceled
    | Hold => Blocked
    | Reopened => Conflict
    | OtherFence => Conflict
    | WrongOrigin => Conflict
    | OtherCohort => Conflict
    | BrokenJournal => Corrupt
    | ReservedProject => Corrupt
    | LedgerDrift => Corrupt
  }

  // Independent oracle. Never let a model guard define its own invariant.
  pure def eligible(r: Row, n: int): bool =
    (n == 1 and Set(SingleOne, Single, Skipped, Drained, Cleared, Complete, RetiredAfter).contains(r))
    or (n == 2 and Set(Complete, RetiredAfter).contains(r))
  pure def authentic(v: Snapshot, n: int): bool = {
    val wantMember = if (n == 1) first else second
    val wantDurable = if (v.stamp.row == SingleOne) 1 else 2
    eligible(v.stamp.row, n) and Set(1, 2).contains(v.stamp.owner) and
      v.durable == wantDurable and v.member == wantMember and
      v.scope == { volume: n, epoch: wantMember.epoch, sourceFence: 7, layout: 55 }
  }
  pure def expectedReadRefusal(d: Issue, r: Row, n: int): Refusal =
    if (d != Healthy) issueRefusal(d)
    else if (unstable.contains(r)) Busy
    else if (memberAt(r, n) == missing) Conflict
    else NoRefusal

  action begin(origin: Origin, r: Row, n: int): bool = s' = {
    origin: origin, row: r, owner: 1, wanted: n, phase: Lookup, refusal: NoRefusal,
    issue: Healthy, saved: none, checkedStamp: noStamp, supplied: Exact,
    retried: false, rechecked: false,
    badLookup: false, badCheck: false, badRefusal: false, leaked: false,
  }
  action init = {
    nondet origin = Set(Retained, Bound).oneOf()
    nondet r = rows.oneOf()
    nondet n = Set(0, 1, 2, 3).oneOf()
    begin(origin, r, n)
  }

  // One failed authority check or one corrupted copy per attempt.
  // WrongOrigin and OtherCohort are initial receipt mismatches checked at
  // lookup; after lookup, any phase or cohort change updates the owner checksum.
  action lose(d: Issue): bool = all {
    s.issue == Healthy, s.supplied == Exact, d != Healthy, not(s.retried),
    s.phase != Denied, s.phase != Reported,
    not(Set(WrongOrigin, OtherCohort).contains(d)) or s.phase == Lookup,
    d != OtherCohort or s.origin == Bound,
    d != ReservedProject or prefix(s.row).length() > 0,
    s' = { ...s, issue: d },
  }
  action substitute(m: Mutation): bool = all {
    s.phase == Detached, s.supplied == Exact, s.issue == Healthy, not(s.retried),
    substitutions.contains(m), s' = { ...s, supplied: m },
  }
  // An intervening journal transition changes the checkpoint checksum.
  // Snapshot inspection and confirmation linearize at the locked read,
  // so advances can happen while Captured, Detached, Checked or Reported,
  // and an unstable Denied row can settle before retry.
  action advance(r: Row): bool = all {
    Set(Captured, Detached, Checked, Reported).contains(s.phase) or
      (s.phase == Denied and unstable.contains(s.row)),
    nextRows(s.row).contains(r),
    s.issue == Healthy, s.supplied == Exact, not(s.retried),
    s' = { ...s, row: r },
  }
  // Changing booking phase or stopped cohort alters the serialized owner
  // hashed into epochJournal.checksum without altering the prefix row.
  action changeOwner = all {
    Set(Captured, Detached, Checked, Reported).contains(s.phase),
    s.owner == 1, s.issue == Healthy, s.supplied == Exact, not(s.retried),
    s' = { ...s, owner: 2 },
  }

  pure def altered(v: Snapshot, m: Mutation): Snapshot = {
    val c = v.scope
    val x = v.member
    match m {
      | Exact => v
      | UseLatest => { ...v, scope: { ...c, epoch: latest(v.stamp.row) }, member: { ...x, epoch: latest(v.stamp.row) } }
      | AliasOrdinal => { ...v, scope: { ...c, volume: 3 - c.volume } }
      | AlterScopeEpoch => { ...v, scope: { ...c, epoch: c.epoch + 10 } }
      | AlterSourceFence => { ...v, scope: { ...c, sourceFence: c.sourceFence + 1 } }
      | AlterLayout => { ...v, scope: { ...c, layout: 99 } }
      | AlterMemberEpoch => { ...v, member: { ...x, epoch: x.epoch + 10 } }
      | AlterProject => { ...v, member: { ...x, project: 19 } }
      | AlterRoot => { ...v, member: { ...x, root: 99 } }
      | AlterMarker => { ...v, member: { ...x, marker: 99 } }
      | AlterDigest => { ...v, member: { ...x, digest: 99 } }
      | AlterCount => { ...v, durable: 3 }
      | IgnoreStamp => v
      | IgnoreOwnerStamp => v
    }
  }
  val liveStamp = { row: s.row, owner: s.owner }
  val observed = observation(s.row, s.owner, s.wanted)
  val candidate = altered(s.saved, s.supplied)
  val available = observed.member != missing and not(unstable.contains(s.row))

  action read(ignore: Issue, mutation: Mutation, allowBusy: bool, invent: bool): bool = {
    val issueBlocked = s.issue != Healthy and s.issue != ignore
    val busyBlocked = not(allowBusy) and unstable.contains(s.row)
    val missingBlocked = not(invent) and observed.member == missing
    val valid = not(issueBlocked) and not(busyBlocked) and not(missingBlocked)
    val gotRefusal =
      if (issueBlocked) issueRefusal(s.issue)
      else if (busyBlocked) Busy
      else if (missingBlocked) Conflict
      else NoRefusal
    val wantRefusal = expectedReadRefusal(s.issue, s.row, s.wanted)
    val result = if (observed.member == missing and invent) {
      val m = if (s.wanted == 1) first else second
      { stamp: liveStamp, scope: scopeFor(s.wanted, m), member: m, durable: 2 }
    } else altered(observed, mutation)
    all {
      s.phase == Lookup,
      s' = if (valid) {
        ...s, phase: Captured, refusal: NoRefusal, saved: result,
        badLookup: s.badLookup or s.issue != Healthy or not(authentic(result, s.wanted)),
      } else {
        ...s, phase: Denied, refusal: gotRefusal,
        badRefusal: s.badRefusal or gotRefusal != wantRefusal,
      },
    }
  }

  action checkFrom(fromReported: bool, ignore: Issue, skip: Mutation, allowBusy: bool): bool = {
    val presented = if (s.supplied == skip) s.saved else candidate
    val lookupVolume = if (skip == AliasOrdinal) s.saved.scope.volume else presented.scope.volume
    val liveAt = observation(s.row, s.owner, lookupVolume)
    val same =
      if (skip == IgnoreStamp) { ...presented, stamp: liveAt.stamp } == liveAt
      else if (skip == IgnoreOwnerStamp) { ...presented, stamp: { ...presented.stamp, owner: liveAt.stamp.owner } } == liveAt
      else presented == liveAt
    val issueBlocked = s.issue != Healthy and s.issue != ignore
    val busyBlocked = not(allowBusy) and unstable.contains(s.row)
    val matchBlocked = liveAt.member == missing or not(same)
    val ok = not(issueBlocked) and not(busyBlocked) and not(matchBlocked)
    val gotRefusal =
      if (issueBlocked) issueRefusal(s.issue)
      else if (busyBlocked) Busy
      else if (matchBlocked) Conflict
      else NoRefusal
    val actualLive = observation(s.row, s.owner, candidate.scope.volume)
    val wantRefusal =
      if (s.issue != Healthy) issueRefusal(s.issue)
      else if (unstable.contains(s.row)) Busy
      else if (actualLive.member == missing or candidate != actualLive) Conflict
      else NoRefusal
    all {
      if (fromReported) (s.phase == Reported and not(s.rechecked) and not(s.retried))
      else s.phase == Detached,
      s' = if (ok) {
        ...s, phase: Checked, refusal: NoRefusal, checkedStamp: liveStamp,
        rechecked: s.rechecked or fromReported,
        badCheck: s.badCheck or s.issue != Healthy or unstable.contains(s.row) or
          s.saved.stamp != liveStamp or not(authentic(candidate, s.wanted)) or candidate != s.saved,
      } else {
        ...s, phase: Denied, refusal: gotRefusal,
        rechecked: s.rechecked or fromReported,
        badRefusal: s.badRefusal or gotRefusal != wantRefusal,
      },
    }
  }
  action check(ignore: Issue, skip: Mutation, allowBusy: bool): bool =
    checkFrom(false, ignore, skip, allowBusy)

  action replyLookup(skip: bool): bool = all {
    s.phase == Captured,
    s' = if (s.issue == Expired and not(skip)) { ...s, phase: Denied, refusal: Canceled }
         else { ...s, phase: Detached, refusal: NoRefusal, leaked: s.leaked or s.issue == Expired },
  }
  action replyConfirm(skip: bool): bool = all {
    s.phase == Checked,
    s' = if (s.issue == Expired and not(skip)) { ...s, phase: Denied, refusal: Canceled }
         else { ...s, phase: Reported, refusal: NoRefusal, leaked: s.leaked or s.issue == Expired },
  }

  // Renew a receipt or caller once under stable conditions. The old
  // observation is discarded even after a retirement, owner revision or store reopen.
  val renewable = s.phase == Denied and not(s.retried) and available and
    Set(Healthy, Reopened, Expired, Hold).contains(s.issue)
  action refresh = all {
    renewable,
    s' = {
      ...s, phase: Lookup, refusal: NoRefusal, saved: none, checkedStamp: noStamp,
      supplied: Exact, issue: Healthy, retried: true,
    },
  }

  action lookup = read(Healthy, Exact, false, false)
  action confirm = checkFrom(false, Healthy, Exact, false)
  action reconfirm = checkFrom(true, Healthy, Exact, false)
  action answerLookup = replyLookup(false)
  action answerConfirm = replyConfirm(false)
  action step = any {
    lookup, confirm, reconfirm, answerLookup, answerConfirm, refresh, changeOwner, s' = s,
    { nondet d = issues.oneOf() lose(d) },
    { nondet m = substitutions.oneOf() substitute(m) },
    { nondet r = nextRows(s.row).oneOf() advance(r) },
  }

  val exact = not(s.badLookup) and (s.saved != none implies authentic(s.saved, s.wanted))
  // Confirmation linearizes at the locked journal read (checkedStamp), never
  // at the later return after unlocking the destination pool.
  val current = not(s.badCheck) and
    (Set(Checked, Reported).contains(s.phase) implies
      s.checkedStamp == s.saved.stamp and candidate == s.saved)
  val exactRefusal = not(s.badRefusal) and
    ((s.phase == Denied) == (s.refusal != NoRefusal))
  val liveReply = not(s.leaked)
  val safe = exact and current and exactRefusal and liveReply

  action useLatest = any { step, read(Healthy, UseLatest, false, false) }
  action skipSettlement = any { step, read(Healthy, Exact, true, false) }
  action inventMember = any { step, read(Healthy, Exact, false, true) }
  action restoreDirty = any { step, all { s.row == DirtyFirst, s.wanted == 1, read(Healthy, Exact, true, true) } }
  action ignoreRevision = any { step, check(Healthy, IgnoreStamp, false) }
  action ignoreOwnerRevision = any { step, check(Healthy, IgnoreOwnerStamp, false) }
  action conflateBusy = any { step, check(Healthy, Exact, true) }
  action ignoreWriter = any { step, all { unstable.contains(s.row), check(Healthy, IgnoreStamp, true) } }
  action oldCaller = any { step, replyLookup(true) }
  action lateCaller = any { step, replyConfirm(true) }
  action skipOnRead(d: Issue): bool = any { step, read(d, Exact, false, false) }
  action skipOnCheck(d: Issue): bool = any { step, check(d, Exact, false) }
  action skipField(m: Mutation): bool = any { step, check(Healthy, m, false) }

  action ignoreReopenedAtRead = skipOnRead(Reopened)
  action ignoreReopenedAtCheck = skipOnCheck(Reopened)
  action ignoreOtherFenceAtRead = skipOnRead(OtherFence)
  action ignoreOtherFenceAtCheck = skipOnCheck(OtherFence)
  action ignoreWrongOriginAtRead = skipOnRead(WrongOrigin)
  action ignoreOtherCohortAtRead = skipOnRead(OtherCohort)
  action ignoreBrokenJournalAtRead = skipOnRead(BrokenJournal)
  action ignoreBrokenJournalAtCheck = skipOnCheck(BrokenJournal)
  action ignoreReservedProjectAtRead = skipOnRead(ReservedProject)
  action ignoreReservedProjectAtCheck = skipOnCheck(ReservedProject)
  action ignoreLedgerDriftAtRead = skipOnRead(LedgerDrift)
  action ignoreLedgerDriftAtCheck = skipOnCheck(LedgerDrift)
  action ignoreHoldAtRead = skipOnRead(Hold)
  action ignoreHoldAtCheck = skipOnCheck(Hold)
  action ignoreExpiredAtRead = skipOnRead(Expired)
  action ignoreExpiredAtCheck = skipOnCheck(Expired)
  action allowAliasOrdinal = skipField(AliasOrdinal)
  action allowAlterScopeEpoch = skipField(AlterScopeEpoch)
  action allowAlterSourceFence = skipField(AlterSourceFence)
  action allowAlterLayout = skipField(AlterLayout)
  action allowAlterMemberEpoch = skipField(AlterMemberEpoch)
  action allowAlterProject = skipField(AlterProject)
  action allowAlterRoot = skipField(AlterRoot)
  action allowAlterMarker = skipField(AlterMarker)
  action allowAlterDigest = skipField(AlterDigest)
  action allowAlterCount = skipField(AlterCount)

  val neverFirst = not(s.phase == Reported and s.wanted == 1 and s.row == Complete)
  val neverSecond = not(s.phase == Reported and s.wanted == 2 and s.origin == Bound)
  val neverSingleDurable = not(s.phase == Reported and s.row == SingleOne and s.saved.durable == 1)
  val neverRetired = not(s.phase == Reported and s.row == Skipped)
  val neverRetried = not(s.retried and s.phase == Reported)
  val neverStale = not(s.phase == Denied and s.refusal == Conflict and s.row == Skipped and s.saved.stamp.row == Single and s.issue == Healthy)
  val neverBusy = not(s.phase == Denied and s.refusal == Busy and s.row == Admitted and s.saved.stamp.row == Single and s.issue == Healthy)
  val neverOwnerDrift = not(s.phase == Denied and s.refusal == Conflict and s.owner == 2 and s.saved.stamp.owner == 1 and s.issue == Healthy)
  val neverMemberTwoStale = not(s.phase == Denied and s.refusal == Conflict and s.wanted == 2 and s.row == RetiredAfter and s.saved.stamp.row == Complete and s.issue == Healthy)
  val neverPostCheckAdvance = not(s.phase == Reported and s.checkedStamp.row == Single and s.row == Admitted)
  val neverPostCheckCanceled = not(s.phase == Denied and s.refusal == Canceled and s.checkedStamp.row == Single and s.row == Admitted)
  val neverRechecked = not(s.rechecked and s.phase == Reported)

  val finished = s.phase == Reported or s.phase == Denied
  temporal completes = (not(finished) leadsTo finished)
  temporal renewed = (renewable leadsTo (s.retried and s.phase == Reported))
  temporal progress = (weakFair(lookup, s) and weakFair(confirm, s) and
                       weakFair(answerLookup, s) and weakFair(answerConfirm, s)) implies completes
  temporal retry = (weakFair(lookup, s) and weakFair(confirm, s) and
                    weakFair(answerLookup, s) and weakFair(answerConfirm, s) and
                    weakFair(refresh, s)) implies renewed
  temporal noLookup = (weakFair(confirm, s) and weakFair(answerLookup, s) and weakFair(answerConfirm, s)) implies completes
  temporal noConfirmation = (weakFair(lookup, s) and weakFair(answerLookup, s) and weakFair(answerConfirm, s)) implies completes
  temporal noLookupReply = (weakFair(lookup, s) and weakFair(confirm, s) and weakFair(answerConfirm, s)) implies completes
  temporal noConfirmReply = (weakFair(lookup, s) and weakFair(confirm, s) and weakFair(answerLookup, s)) implies completes
  temporal noRetry = (weakFair(lookup, s) and weakFair(confirm, s) and
                      weakFair(answerLookup, s) and weakFair(answerConfirm, s)) implies renewed
}
