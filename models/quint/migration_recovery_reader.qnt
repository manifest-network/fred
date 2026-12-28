// ENG-2313. Two attempts to read an already recorded, charged prefix.
// The transfer epoch and prefix describe the import. Reader revisions
// fence local custody without consuming another signed transfer epoch.
module migrationRecoveryReader {
  type Owner = Nobody | Supervisor | Lost
  type Obstacle = Clear | Accounting | Unavailable
  type Task = Empty | Reserved | Creating | Running | Stopped
  type Outcome = NoneYet | Compared | Refused | Reconciled
  type Fault = Enforce | StaleEpoch | IgnoreEpoch | IgnoreRevision | Wrap | PublishEarly
             | WrongMember | WrongGroup | WrongDevice | IgnoreHold | OldRelease | SkipBirth | SkipWait
             | LoseCharge | BurnEpoch | LosePrefix | AcceptOrphan | LoseStamp | AllowTransfer | GuessReport | IgnoreExit
  type Stamp = { epoch: int, revision: int }
  type Claim = { stamp: Stamp, group: int, device: int, member: int }
  type State = {
    epoch: int, total: int, prefix: int, charged: bool, revision: int,
    observed: Stamp, claim: Claim, owner: Owner, task: Task,
    canceled: bool, report: bool, cleanExit: bool, last: Outcome, accepted: Claim,
    confirmed: bool, orphanBirth: bool, obstacle: Obstacle, repaired: bool,
    blockedChange: bool, invalidStart: bool, releaseEpoch: int,
  }
  val noStamp = { epoch: 0, revision: 0 }
  val empty = { stamp: noStamp, group: 0, device: 0, member: 0 }
  var s: State
  action init = s' = {
    epoch: 1, total: 1, prefix: 1, charged: true, revision: 0,
    observed: noStamp, claim: empty, owner: Nobody, task: Empty,
    obstacle: Clear, repaired: false, blockedChange: false, invalidStart: false, releaseEpoch: 0,
    canceled: false, report: false, cleanExit: false, last: NoneYet, accepted: empty, confirmed: false, orphanBirth: false,
  }

  val stamp = { epoch: s.epoch, revision: s.revision }
  val active = s.claim != empty
  val quiet = s.owner == Nobody and s.task == Empty and not(active)
  // The upper even value represents MaxUint64 - 1. Reserve space for
  // both changes. No claim can become impossible to retire at overflow.
  val limit = 4
  // At most one interruption. Recovery waits if accounting is
  // incomplete or the original group cannot currently be inspected.
  action interrupt(reason: Obstacle): bool = all {
    reason != Clear, s.obstacle == Clear, not(s.repaired),
    s' = { ...s, obstacle: reason },
  }
  action restore = all {
    s.obstacle != Clear, s' = { ...s, obstacle: Clear, repaired: true },
  }
  action observe = all {
    quiet, s.obstacle != Accounting, s.observed != stamp, s' = { ...s, observed: stamp },
  }
  // Retirement of one unused grant changes the transfer checkpoint,
  // even when the selected member still has its original epoch.
  action advance(f: Fault): bool = all {
    s.epoch == 1, quiet or f == AllowTransfer,
    s' = { ...s, epoch: 2, total: s.total + 1 },
  }
  action claim(f: Fault): bool = all {
    quiet, s.observed != noStamp, s.obstacle == Clear or f == IgnoreHold,
    s.observed.epoch == s.epoch or f == IgnoreEpoch,
    s.observed.revision == s.revision or f == IgnoreRevision,
    s.revision < limit or f == Wrap,
    s' = { ...s, owner: Supervisor, task: Reserved, last: NoneYet, blockedChange: s.blockedChange or s.obstacle != Clear,
      revision: s.revision + 1, accepted: empty, releaseEpoch: 0, confirmed: false, orphanBirth: false,
      claim: if (f == LoseStamp) empty else {
        stamp: { epoch: s.observed.epoch, revision: s.observed.revision + 1 },
        group: 1, device: 1, member: 1,
      },
    },
  }
  action cancel = all {
    s.owner == Supervisor, not(s.canceled), s' = { ...s, canceled: true },
  }
  action launch(skipCaller: bool, skipObstacle: bool): bool = all {
    s.owner == Supervisor, s.task == Reserved, not(s.canceled) or skipCaller,
    s.obstacle == Clear or skipObstacle,
    s' = { ...s, task: Creating, invalidStart: s.invalidStart or s.canceled or s.obstacle != Clear },
  }
  action start = launch(false, false)
  // Treat a kernel creation request as unresolved until creation either
  // fails or produces a task. An empty sample alone cannot close this gap.
  action resolve(ok: bool): bool = all {
    s.task == Creating, s' = { ...s, task: if (ok) Running else Stopped, orphanBirth: ok and s.owner == Lost },
  }
  action compare = all {
    s.owner == Supervisor, s.task == Running, not(s.report or s.canceled),
    s' = { ...s, report: true },
  }
  action exitTask(ok: bool): bool = all {
    s.task == Running, s' = { ...s, task: Stopped, cleanExit: ok and s.owner == Supervisor },
  }
  action loseSupervisor(keep: bool): bool = all {
    s.owner == Supervisor,
    s' = { ...s, owner: Lost, report: keep and s.report, cleanExit: keep and s.cleanExit, canceled: false },
  }
  action crash = loseSupervisor(false)

  val absent = s.task == Reserved or s.task == Stopped
  // The supplied proof combines the caller's observation of the active
  // record with fresh evidence of emptiness under the same group lock.
  def proof(f: Fault): Claim = {
    stamp: if (f == OldRelease) { ...stamp, revision: 1 }
      else if (f == StaleEpoch) { ...stamp, epoch: 1 } else stamp,
    group: if (f == WrongGroup) 2 else 1,
    device: if (f == WrongDevice) 2 else 1,
    member: if (f == WrongMember) 2 else 1,
  }
  action retire(f: Fault): bool = all {
    active, s.obstacle == Clear or f == IgnoreHold,
    absent or (s.task == Creating and f == SkipBirth) or (s.task == Running and f == SkipWait),
    proof(f) == s.claim or Set(OldRelease, StaleEpoch, WrongGroup, WrongMember, WrongDevice).contains(f),
    f != OldRelease or s.revision == 3,
    f != StaleEpoch or s.epoch == 2,
    s' = { ...s, revision: s.revision + 1, claim: empty,
      owner: Nobody, blockedChange: s.blockedChange or s.obstacle != Clear, task: if (absent) Empty else s.task, accepted: proof(f), releaseEpoch: s.epoch,
      charged: s.charged and f != LoseCharge, prefix: if (f == LosePrefix) 0 else s.prefix,
      total: if (f == BurnEpoch) s.total + 1 else s.total,
      confirmed: s.owner == Supervisor and s.task == Stopped and s.report and s.cleanExit and not(s.canceled),
      last: if (s.owner == Lost) {
        if (f == AcceptOrphan) Compared else Reconciled
      } else if (f == GuessReport or (s.report and (s.cleanExit or f == IgnoreExit)
        and (not(s.canceled) or f == PublishEarly))) Compared else Refused,
      canceled: false, report: false, cleanExit: false, orphanBirth: false,
    },
  }
  action reap = all { s.owner == Lost, retire(Enforce) }
  action finish = all { s.owner == Supervisor, retire(Enforce) }
  action creationReply = any { resolve(true), resolve(false) }
  action taskExit = any { exitTask(true), exitTask(false) }
  action step = any {
    interrupt(Accounting), interrupt(Unavailable), restore,
    observe, advance(Enforce), claim(Enforce), start, cancel, creationReply,
    compare, taskExit, crash, reap, finish, s' = s,
  }

  val guarded = (active == (s.owner != Nobody)) and
    (active == (s.revision % 2 == 1)) and (active == (s.task != Empty))
  val current = active implies s.claim == { stamp: stamp, group: 1, device: 1, member: 1 }
  val bounded = s.revision <= limit and s.total == s.epoch
  val conserved = s.charged and s.prefix == 1
  val exact = s.accepted != empty implies and {
    s.accepted.stamp.revision + 1 == s.revision, s.accepted.stamp.epoch == s.releaseEpoch,
    s.accepted.group == 1, s.accepted.device == 1, s.accepted.member == 1,
  }
  val trustworthy = s.last == Compared implies s.confirmed
  val available = not(s.blockedChange)
  val timely = not(s.invalidStart)
  val volatile = s.owner == Lost implies not(s.report or s.cleanExit)
  val safe = timely and volatile and available and guarded and current and bounded and conserved and exact and trustworthy
  action expired = any { step, launch(true, false) }
  action startWithoutLedger = any { step, all { s.obstacle == Accounting, launch(false, true) } }
  action startWithoutGroup = any { step, all { s.obstacle == Unavailable, launch(false, true) } }
  action leak = any { step, loseSupervisor(true) }
  action staleWorker = any { step, retire(StaleEpoch) }
  action staleOwner = any { step, claim(IgnoreEpoch) }
  action staleReader = any { step, claim(IgnoreRevision) }
  action overflow = any { step, claim(Wrap) }
  action unstamped = any { step, claim(LoseStamp) }
  action concurrent = any { step, advance(AllowTransfer) }
  action pendingBirth = any { step, retire(SkipBirth) }
  action liveTask = any { step, retire(SkipWait) }
  action staleClose = any { step, retire(OldRelease) }
  action foreign = any { step, retire(WrongGroup) }
  action alias = any { step, retire(WrongMember) }
  action otherDevice = any { step, retire(WrongDevice) }
  action claimWithoutLedger = any { step, all { s.obstacle == Accounting, claim(IgnoreHold) } }
  action claimWithoutGroup = any { step, all { s.obstacle == Unavailable, claim(IgnoreHold) } }
  action releaseWithoutLedger = any { step, all { s.obstacle == Accounting, retire(IgnoreHold) } }
  action releaseWithoutGroup = any { step, all { s.obstacle == Unavailable, retire(IgnoreHold) } }
  action refund = any { step, retire(LoseCharge) }

  action rewrite = any { step, retire(LosePrefix) }
  action consumeEpoch = any { step, retire(BurnEpoch) }
  action trustReaper = any { step, retire(AcceptOrphan) }
  action ignoreExit = any { step, retire(IgnoreExit) }
  action guess = any { step, retire(GuessReport) }
  action ignoreCancel = any { step, retire(PublishEarly) }

  val noSuccess = s.last != Compared
  val noLost = s.last != Reconciled
  val noLateBirth = not(s.orphanBirth and s.owner == Lost and s.task == Running)
  val noRecheck = not(s.revision == limit and s.last == Compared)
  val noAdvance = not(s.epoch == 2 and s.revision == 2 and quiet and s.accepted.stamp.epoch == 1)
  temporal drains = (s.owner == Lost leadsTo quiet)
  action restoreLedger = all { s.obstacle == Accounting, restore }
  action restoreGroup = all { s.obstacle == Unavailable, restore }
  temporal access = weakFair(restoreLedger, s) and weakFair(restoreGroup, s)
  temporal settle = weakFair(creationReply, s) and weakFair(taskExit, s) and weakFair(reap, s)
  temporal progress = (access and settle) implies drains
  temporal noLedger = (weakFair(restoreGroup, s) and settle) implies drains
  temporal noGroup = (weakFair(restoreLedger, s) and settle) implies drains
  temporal noCreationReply = (access and weakFair(taskExit, s) and weakFair(reap, s)) implies drains
  temporal noTaskExit = (access and weakFair(creationReply, s) and weakFair(reap, s)) implies drains
  temporal noReaper = (access and weakFair(creationReply, s) and weakFair(taskExit, s)) implies drains

  // If the caller cancels without a crash, its surviving supervisor
  // still owes retirement. A crash transfers this obligation to reap.
  temporal canceledDrains = ((s.owner == Supervisor and s.canceled) leadsTo quiet)
  temporal cancelProgress = (access and settle and weakFair(finish, s)) implies canceledDrains
  temporal noFinish = (access and settle) implies canceledDrains
}
