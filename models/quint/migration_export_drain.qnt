/* ENG-2310. One authenticated export drain, one later epoch and one
 * lost reply. A process restart drops the lock and in-memory identities,
 * but leaves the same boot and the journal. The replacement group is
 * empty. Vacancy there says nothing about the sender's original group.
 */
module migrationExportDrain {
  type Row = Unspent | Claimed | Drained | Revoked | Later
  type Task = Empty | Forking | Running
  type Domain = Original | Replacement
  type Call = Ready | Locked | Written | Lost | Reported | Refused
  type Fault = Sound | TrustEmpty | TrustReplay | InventClaim | WrongEpoch
             | SkipPin | SkipPath | SkipCancel | IgnoreExpiry | ExpiredReply | IgnoreFork | IgnoreTask
             | ReleasePin | UndoWrite | ReportLate | LoseReply

  type State = {
    row: Row, task: Task, phase: Call, group: Domain, live: bool, grant: bool,
    path: bool, owner: bool, retried: bool, rejected: bool,
    pinned: bool, applied: bool, stale: bool,
  }
  var s: State
  action init = s' = {
    row: Unspent, task: Empty, phase: Ready, group: Original,
    live: true, grant: true, path: true, owner: true, retried: false, rejected: false,
    pinned: true, applied: false, stale: false,
  }
  val done = s.phase == Reported or s.phase == Refused
  val available = s.phase == Ready or s.phase == Locked or s.phase == Lost
  // Written includes the interval after the original group and source
  // command lock have been released and before the reply check.
  val holds = s.group == Original and s.phase == Locked

  // The sender can die before creating a child. A fork still owns the
  // birth lock even if cgroup.events currently reports no population.
  action claim = all {
    available, s.row == Unspent, not(holds),
    s' = { ...s, row: Claimed, task: Forking },
  }
  action visible = all { s.task == Forking, s' = { ...s, task: Running } }
  action exit = all { s.task != Empty, s' = { ...s, task: Empty } }
  // The original admission may be revoked without a launch. This
  // distinct settled row has no stamp and cannot prove a claimed drain.
  action revoke = all { available, s.row == Unspent, s' = { ...s, row: Revoked } }
  action peerDrain = all {
    available, s.row == Claimed, s.task == Empty, not(holds),
    s' = { ...s, row: Drained },
  }
  action advance = all {
    available or s.phase == Written or s.phase == Reported, s.row == Drained or s.row == Revoked,
    s' = { ...s, row: Later },
  }
  action cancel = all { not(done), s.live, s' = { ...s, live: false } }
  // The signature lifetime and the caller deadline are independent.
  action expire = all { not(done), s.grant, s' = { ...s, grant: false } }
  action changePath = all { s.phase == Locked, s.path, s' = { ...s, path: false } }
  action invalidate = all { s.phase == Locked, s.owner, s' = { ...s, owner: false } }

  action acquire(d: Domain, f: Fault): bool = all {
    s.phase == Ready,
    val absent = s.task == Empty or (s.task == Forking and f == IgnoreFork)
                   or (s.task == Running and f == IgnoreTask)
    val ok = s.live and s.grant and (d == Replacement or absent)
    s' = { ...s, group: d, phase: if (ok) Locked else Refused },
  }
  action request = acquire(Original, Sound)
  val exact = s.row == Claimed or s.row == Drained
  val authorized = exact and s.group == Original and s.task == Empty and s.path and s.owner and s.live and s.grant
  // Re-read under the command and journal locks. Validate the original
  // group even when the journal already contains this exact drain.
  action write(f: Fault): bool = all {
    s.phase == Locked,
    val same = s.group == Original or (f == TrustEmpty and s.row == Claimed)
                                  or (f == TrustReplay and s.row == Drained)
    val matches = exact or (f == InventClaim and (s.row == Unspent or s.row == Revoked))
                        or (f == WrongEpoch and s.row == Later)
    val ok = same and matches and (s.live or f == SkipCancel) and (s.grant or f == IgnoreExpiry)
             and (s.path or f == SkipPath) and (s.owner or f == SkipPin)
    s' = { ...s, phase: if (ok) Written else Refused,
           row: if (ok) Drained else s.row, rejected: not(ok) and authorized,
           stale: ok and not(authorized), applied: s.applied or ok,
           pinned: not(ok) or f != ReleasePin },
  }
  action transact = write(Sound)
  action answer(f: Fault): bool = all {
    s.phase == Written,
    val ok = (s.live or f == ReportLate) and (s.grant or f == ExpiredReply) and f != LoseReply
    s' = { ...s, phase: if (ok) Reported else Refused, rejected: s.live and s.grant and not(ok) },
  }
  action finish = answer(Sound)
  action crash(f: Fault): bool = all {
    s.phase == Written, not(s.retried),
    s' = { ...s, phase: Lost, row: if (f == UndoWrite) Claimed else s.row },
  }
  // A retry obtains a fresh pin, signature and caller. The original
  // group can still be absent or lose its path before the next read.
  action reopen = all {
    s.phase == Lost,
    s' = { ...s, phase: Ready, retried: true, live: true, grant: true, path: true, owner: true },
  }
  action step = any {
    claim, visible, exit, revoke, peerDrain, advance, cancel, expire, changePath, invalidate,
    request, acquire(Replacement, Sound), transact, crash(Sound), reopen, finish, s' = s,
  }

  val identity = not(s.stale)
  val vacancy = holds implies s.task == Empty
  val protected = s.pinned
  val durable = s.applied implies (s.row == Drained or s.row == Later)
  // The result covers the exact epoch at the journal check. It grants
  // no authority over the row at the time the caller receives it.
  val current = s.phase == Reported implies (s.live and s.grant and s.applied)
  val faithful = not(s.rejected)
  val safe = and { identity, vacancy, protected, durable, current, faithful }

  action wrongGroup = any { step, write(TrustEmpty) }
  action wrongReplay = any { step, write(TrustReplay) }
  action noClaim = any { step, write(InventClaim) }
  action nextEpoch = any { step, write(WrongEpoch) }
  action stalePin = any { step, write(SkipPin) }
  action stalePath = any { step, write(SkipPath) }
  action staleGrant = any { step, write(IgnoreExpiry) }
  action expiredAck = any { step, answer(ExpiredReply) }
  action staleCaller = any { step, write(SkipCancel) }
  action hiddenFork = any { step, acquire(Original, IgnoreFork) }
  action ignoreTask = any { step, acquire(Original, IgnoreTask) }
  action unpin = any { step, write(ReleasePin) }
  action rollback = any { step, crash(UndoWrite) }
  action staleReply = any { step, answer(ReportLate) }
  action denyReply = any { step, answer(LoseReply) }

  val neverDrained = s.phase != Reported
  val neverRetried = not(s.phase == Reported and s.retried)
  val neverAdvanced = not(s.phase == Reported and s.row == Later)
  val neverOvertaken = not(s.phase == Refused and s.retried and s.row == Later)
  val neverExpired = not(s.phase == Refused and not(s.grant) and s.live and s.applied)
  val neverLate = not(s.phase == Refused and not(s.live) and s.applied)
  val neverEmptyReplacement = not(s.phase == Locked and s.group == Replacement and s.task == Running)

  // The caller can always receive a refusal. Progress requires no
  // fairness for worker exit, revocation or return of an old group.
  temporal completes = not(done) leadsTo done
  temporal progress = (weakFair(request,s) and weakFair(transact,s) and weakFair(finish,s) and weakFair(reopen,s)) implies completes
  temporal noRequest = (weakFair(transact,s) and weakFair(finish,s) and weakFair(reopen,s)) implies completes
  temporal noWriter = (weakFair(request,s) and weakFair(finish,s) and weakFair(reopen,s)) implies completes
  temporal noFinish = (weakFair(request,s) and weakFair(transact,s) and weakFair(reopen,s)) implies completes
  temporal noRetry = (weakFair(request,s) and weakFair(transact,s) and weakFair(finish,s)) implies completes
}
