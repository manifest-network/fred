// ENG-2313. Read-only recovery of a committed private import.
// The two members have epochs one and three. A grant at epoch two
// was retired without a writer. The latest checkpoint authenticates
// the whole prefix, but does not supply a replacement member epoch.
module migrationReceiptRecovery {
  type Row = Empty | DirtyFirst | Single | Skipped | Admitted | Writing | DirtyNext
           | Drained | Cleared | Complete
  type Origin = Retained | Bound
  type Phase = Lookup | Captured | Detached | Checked | Reported | Denied
  type Issue = Healthy | Reopened | OtherFence | WrongOrigin | OtherCohort
             | BrokenJournal | ReservedProject | LedgerDrift | Hold | Expired
  type Mutation = Exact | UseLatest | AliasOrdinal | AlterProject | AlterRoot
                | AlterMarker | AlterDigest | AlterCount | IgnoreStamp
  type Member = { ordinal: int, epoch: int, project: int, root: int, marker: int, digest: int }
  type Snapshot = { stamp: Row, member: Member, durable: int }
  type State = {
    origin: Origin, row: Row, wanted: int, phase: Phase, issue: Issue,
    saved: Snapshot, supplied: Mutation, retried: bool,
    badLookup: bool, badCheck: bool, leaked: bool,
  }
  var s: State

  pure val first = { ordinal: 1, epoch: 1, project: 17, root: 41, marker: 42, digest: 81 }
  pure val second = { ordinal: 2, epoch: 3, project: 18, root: 43, marker: 44, digest: 82 }
  pure val missing = { ordinal: 0, epoch: 0, project: 0, root: 0, marker: 0, digest: 0 }
  pure val none = { stamp: Empty, member: missing, durable: 0 }
  pure val rows = Set(Empty, DirtyFirst, Single, Skipped, Admitted, Writing, DirtyNext, Drained, Cleared, Complete)
  pure val unstable = Set(DirtyFirst, Admitted, Writing, DirtyNext)
  pure val issues = Set(Reopened, OtherFence, WrongOrigin, OtherCohort, BrokenJournal,
                        ReservedProject, LedgerDrift, Hold, Expired)
  pure val substitutions = Set(AliasOrdinal, AlterProject, AlterRoot, AlterMarker, AlterDigest, AlterCount)
  pure def prefix(r: Row): List[Member] = if (r == Complete) [first, second]
    else if (r == Empty or r == DirtyFirst) [] else [first]
  pure def latest(r: Row): int = if (r == Single or r == DirtyFirst) 1 else if (r == Skipped) 2 else 3
  pure def memberAt(r: Row, n: int): Member =
    if (n < 1 or n > prefix(r).length()) missing else prefix(r).nth(n - 1)
  pure def observation(r: Row, n: int): Snapshot = { stamp: r, member: memberAt(r, n), durable: 2 }

  // Independent oracle. Never let a model guard define its own invariant.
  pure def eligible(r: Row, n: int): bool =
    (n == 1 and Set(Single, Skipped, Drained, Cleared, Complete).contains(r)) or (n == 2 and r == Complete)
  pure def authentic(v: Snapshot, n: int): bool =
    eligible(v.stamp, n) and v.durable == 2 and v.member == (if (n == 1) first else second)

  action begin(origin: Origin, r: Row, n: int): bool = s' = {
    origin: origin, row: r, wanted: n, issue: Healthy, phase: Lookup,
    saved: none, supplied: Exact, retried: false, badLookup: false, badCheck: false, leaked: false,
  }
  action init = {
    nondet origin = Set(Retained, Bound).oneOf()
    nondet r = rows.oneOf()
    nondet n = Set(1, 2, 3).oneOf()
    begin(origin, r, n)
  }
  // One failed authority check or one corrupted copy per attempt.
  // No recovery assumption for corrupt metadata or an active writer.
  action lose(d: Issue): bool = all {
    s.issue == Healthy, s.supplied == Exact, d != Healthy, not(s.retried),
    s.phase != Denied, s.phase != Reported,
    d != OtherCohort or s.origin == Bound,
    d != ReservedProject or memberAt(s.row, s.wanted) != missing,
    s' = { ...s, issue: d },
  }
  action substitute(m: Mutation): bool = all {
    s.phase == Detached, s.supplied == Exact, s.issue == Healthy, not(s.retried),
    substitutions.contains(m), s' = { ...s, supplied: m },
  }
  // An intervening journal transition changes the checksum. Snapshot
  // inspection linearizes at the locked read, never at a later return.
  action advance(r: Row): bool = all {
    s.phase == Captured or s.phase == Detached,
    s.row == Single, Set(Skipped, Admitted, DirtyNext, Complete).contains(r),
    s.issue == Healthy, s.supplied == Exact, not(s.retried),
    s' = { ...s, row: r },
  }
  pure def altered(v: Snapshot, m: Mutation): Snapshot = {
    val x = v.member
    match m {
      | Exact => v
      | UseLatest => { ...v, member: { ...x, epoch: latest(v.stamp) } }
      | AliasOrdinal => { ...v, member: { ...x, ordinal: 3 - x.ordinal } }
      | AlterProject => { ...v, member: { ...x, project: 19 } }
      | AlterRoot => { ...v, member: { ...x, root: 99 } }
      | AlterMarker => { ...v, member: { ...x, marker: 99 } }
      | AlterDigest => { ...v, member: { ...x, digest: 99 } }
      | AlterCount => { ...v, durable: 3 }
      | IgnoreStamp => v
    }
  }
  val observed = observation(s.row, s.wanted)
  val candidate = altered(s.saved, s.supplied)
  val available = observed.member != missing and not(unstable.contains(s.row))
  action read(ignore: Issue, mutation: Mutation, allowBusy: bool, invent: bool): bool = {
    val valid = (s.issue == Healthy or s.issue == ignore) and
                (allowBusy or not(unstable.contains(s.row))) and (observed.member != missing or invent)
    val result = if (observed.member == missing and invent) { ...observed, member: if (s.wanted == 1) first else second }
                 else altered(observed, mutation)
    all {
      s.phase == Lookup,
      s' = if (valid) { ...s, phase: Captured, saved: result,
              badLookup: s.badLookup or s.issue != Healthy or not(authentic(result, s.wanted)) }
           else { ...s, phase: Denied },
    }
  }
  action check(ignore: Issue, skip: Mutation, allowBusy: bool): bool = {
    val presented = if (s.supplied == skip) s.saved else candidate
    val same = if (skip == IgnoreStamp) { ...presented, stamp: s.row } == observed else presented == observed
    val ok = (s.issue == Healthy or s.issue == ignore) and (available or allowBusy) and same
    all {
      s.phase == Detached,
      s' = if (ok) { ...s, phase: Checked,
              badCheck: s.badCheck or s.issue != Healthy or s.saved.stamp != s.row or
                not(authentic(candidate, s.wanted)) or candidate != s.saved }
           else { ...s, phase: Denied },
    }
  }
  action reply(skip: bool): bool = all {
    s.phase == Captured or s.phase == Checked,
    s' = if (s.issue == Expired and not(skip)) { ...s, phase: Denied }
         else { ...s, phase: if (s.phase == Captured) Detached else Reported,
                leaked: s.leaked or s.issue == Expired },
  }
  // Renew a receipt or caller once under stable conditions. The old
  // observation is discarded even after a retirement or store reopen.
  val renewable = s.phase == Denied and not(s.retried) and available and
    Set(Healthy, Reopened, Expired, Hold).contains(s.issue)
  action refresh = all {
    renewable,
    s' = { ...s, phase: Lookup, saved: none, supplied: Exact, issue: Healthy, retried: true },
  }
  action lookup = read(Healthy, Exact, false, false)
  action confirm = check(Healthy, Exact, false)
  action answer = reply(false)
  action step = any {
    lookup, confirm, answer, refresh, s' = s,
    { nondet d = issues.oneOf() lose(d) },
    { nondet m = substitutions.oneOf() substitute(m) },
    { nondet r = Set(Skipped, Admitted, DirtyNext, Complete).oneOf() advance(r) },
  }

  val exact = not(s.badLookup) and (s.saved != none implies authentic(s.saved, s.wanted))
  val current = not(s.badCheck) and
    (Set(Checked, Reported).contains(s.phase) implies s.saved.stamp == s.row and candidate == s.saved)
  val liveReply = not(s.leaked)
  val safe = exact and current and liveReply

  action useLatest = any { step, read(Healthy, UseLatest, false, false) }
  action skipSettlement = any { step, read(Healthy, Exact, true, false) }
  action inventMember = any { step, read(Healthy, Exact, false, true) }
  action restoreDirty = any { step, all { s.row == DirtyFirst, s.wanted == 1, read(Healthy, Exact, true, true) } }
  action ignoreRevision = any { step, check(Healthy, IgnoreStamp, false) }
  action ignoreWriter = any { step, all { unstable.contains(s.row), check(Healthy, IgnoreStamp, true) } }
  action oldCaller = any { step, all { s.phase == Captured, reply(true) } }
  action lateCaller = any { step, all { s.phase == Checked, reply(true) } }
  action skipOnRead(d: Issue): bool = any { step, read(d, Exact, false, false) }
  action skipOnCheck(d: Issue): bool = any { step, check(d, Exact, false) }
  action skipField(m: Mutation): bool = any { step, check(Healthy, m, false) }

  action ignoreReopenedAtRead = skipOnRead(Reopened)
  action ignoreReopenedAtCheck = skipOnCheck(Reopened)
  action ignoreOtherFenceAtRead = skipOnRead(OtherFence)
  action ignoreOtherFenceAtCheck = skipOnCheck(OtherFence)
  action ignoreWrongOriginAtRead = skipOnRead(WrongOrigin)
  action ignoreWrongOriginAtCheck = skipOnCheck(WrongOrigin)
  action ignoreOtherCohortAtRead = skipOnRead(OtherCohort)
  action ignoreOtherCohortAtCheck = skipOnCheck(OtherCohort)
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
  action allowAlterProject = skipField(AlterProject)
  action allowAlterRoot = skipField(AlterRoot)
  action allowAlterMarker = skipField(AlterMarker)
  action allowAlterDigest = skipField(AlterDigest)
  action allowAlterCount = skipField(AlterCount)

  val neverFirst = not(s.phase == Reported and s.wanted == 1 and s.row == Complete)
  val neverSecond = not(s.phase == Reported and s.wanted == 2 and s.origin == Bound)
  val neverRetired = not(s.phase == Reported and s.row == Skipped)
  val neverRetried = not(s.retried and s.phase == Reported)
  val neverStale = not(s.phase == Denied and s.row == Skipped and s.saved.stamp == Single and s.issue == Healthy)
  val finished = s.phase == Reported or s.phase == Denied
  temporal completes = (not(finished) leadsTo finished)
  temporal renewed = (renewable leadsTo (s.retried and s.phase == Reported))
  temporal progress = (weakFair(lookup, s) and weakFair(confirm, s) and weakFair(answer, s)) implies completes
  temporal retry = (weakFair(lookup, s) and weakFair(confirm, s) and weakFair(answer, s) and weakFair(refresh, s)) implies renewed
  temporal noLookup = (weakFair(confirm, s) and weakFair(answer, s)) implies completes
  temporal noConfirmation = (weakFair(lookup, s) and weakFair(answer, s)) implies completes
  temporal noReply = (weakFair(lookup, s) and weakFair(confirm, s)) implies completes
  temporal noRetry = (weakFair(lookup, s) and weakFair(confirm, s) and weakFair(answer, s)) implies renewed
}
