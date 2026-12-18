// ENG-2313. Bridge a successful private dispatch to a durable prefix.
// Instance 1 (epoch 1) already exists. Epoch 2 was unused. Model the
// next instance (epoch 3), including the two distinct journal commits.
// migration_prefix owns multi-instance sequencing and later cleanup.
module migrationReceiptCommit {
  type Checkpoint = Claimed | Dirty | Received
  type Phase = Compared | Drained | Inspecting | Checked | Written | Answered | Gone
  type Damage = Sound | ForeignStore | OtherScope | OtherGroup | Occupied | InvalidGrant
              | ChangedRoot | ChangedProject | ChangedLayout | LostFunding | Superseded | CallerEnded
              | WrongMember | WrongDurable | WrongStamp
  type Holder = Unheld | Original | Replacement
  type Member = First | Second | Impostor
  type State = {
    checkpoint: Checkpoint, phase: Phase, prefix: List[Member], damage: Damage,
    atDrain: Damage, atWrite: Damage, holder: Holder, inspected: bool, recovered: bool,
    lostDrain: bool, lostCommit: bool, retried: bool,
    dirtyWrites: int, appends: int, charged: bool, privateStage: bool,
  }
  var s: State
  val locked = s.holder != Unheld
  val caller = if (s.retried) Replacement else Original
  pure val prior = [First]
  pure val whole = [First, Second]
  pure val storageLoss = Set(ChangedRoot, ChangedProject, ChangedLayout)
  pure val groupLoss = Set(OtherGroup, Occupied, InvalidGrant)
  pure val authorityLoss = Set(ForeignStore, OtherScope, LostFunding, Superseded, CallerEnded)
  // The live cgroup belongs to drain. Both transitions authenticate
  // the worker stamp in the durable predecessor.
  pure val drainLoss = groupLoss.union(authorityLoss).union(Set(WrongStamp))
  pure val recordLoss = Set(WrongMember, WrongDurable, WrongStamp)

  action init = s' = {
    checkpoint: Claimed, phase: Compared, prefix: prior, damage: Sound,
    atDrain: Sound, atWrite: Sound, holder: Unheld, inspected: false, recovered: false,
    lostDrain: false, lostCommit: false, retried: false,
    dirtyWrites: 0, appends: 0, charged: true, privateStage: true,
  }

  // Allow one outstanding fault, one fresh caller after cancellation,
  // and one lost reply at each boundary. The worker lock spans only
  // the drain transaction. Storage stays reserved across the second
  // transaction, but funding, the epoch and the caller can change.
  action damage(d: Damage, bypass: bool): bool = all {
    s.damage == Sound, d != Sound, s.phase != Answered,
    not(groupLoss.contains(d)) or s.phase == Compared,
    not(storageLoss.contains(d)) or not(locked) or bypass,
    not(recordLoss.contains(d)) or s.phase == Drained or (d == WrongStamp and s.phase == Compared),
    d != WrongMember or s.checkpoint == Received,
    s' = { ...s, damage: d },
  }

  // The durable write and its authorization are observable even when
  // no drain token escapes. A retry must check the same live group.
  action drainOnce(ignore: Damage, lose: bool, fault: str): bool = all {
    s.phase == Compared, s.checkpoint != Received, not(lose and s.lostDrain),
    not(drainLoss.contains(s.damage)) or s.damage == ignore,
    s' = { ...s, checkpoint: if (fault == "skip") s.checkpoint else Dirty,
           phase: if (lose) Compared else Drained,
           atDrain: if (drainLoss.contains(s.atDrain)) s.atDrain else s.damage,
           lostDrain: s.lostDrain or lose,
           dirtyWrites: if (fault == "duplicate" or (s.checkpoint == Claimed and fault != "skip"))
                        s.dirtyWrites + 1 else s.dirtyWrites },
  }
  action drain(ignore: Damage, lose: bool): bool = drainOnce(ignore, lose, "exact")
  action takePin(bypass: bool): bool = all {
    s.phase == Drained, not(locked),
    s' = { ...s, phase: Inspecting, holder: if (bypass) Unheld else caller },
  }
  action reserve = takePin(false)
  action inspect(ignore: Damage): bool = all {
    s.phase == Inspecting, locked,
    not(storageLoss.contains(s.damage)) or s.damage == ignore,
    s.damage != CallerEnded,
    s' = { ...s, phase: Checked, inspected: true },
  }
  // Release on both failed inspection and refused transaction. A new
  // caller inherits the drain result but never the inspection.
  action release(keep: bool): bool = all {
    locked, s.damage != Sound,
    s' = { ...s, phase: Drained, holder: Unheld, inspected: keep and s.inspected },
  }
  action retryCaller(skip: bool): bool = all {
    s.damage == CallerEnded, not(s.retried),
    s.phase == Compared or s.phase == Drained or s.phase == Written,
    s' = { ...s, phase: if (s.phase == Written and not(skip)) Drained else s.phase,
           damage: Sound, retried: true, inspected: false },
  }
  action retry = retryCaller(false)
  // Commit the exact dirty predecessor, epoch, ordinal and member in
  // one transaction. A replay after a lost reply is read-only. A fresh
  // process can inspect a received record, never recreate an abandoned
  // comparison from directory names or the dirty checkpoint alone.
  action record(ignore: Damage, fault: str): bool = {
    val appendNew = (s.checkpoint == Dirty and fault != "split" and fault != "pretend") or fault == "duplicate"
    val member = if (fault == "foreign") Impostor else Second
    val before = if (fault == "shrink") [] else s.prefix
    all {
      s.phase == Checked or (s.phase == Inspecting and fault == "unchecked"),
      locked, s.checkpoint != Claimed,
      not(authorityLoss.union(recordLoss).contains(s.damage)) or s.damage == ignore,
      if (s.checkpoint == Dirty) s.prefix == prior else s.prefix == whole,
      s' = { ...s, checkpoint: if (fault == "pretend") s.checkpoint else Received,
             phase: Written, holder: Unheld,
             atWrite: if (s.atWrite == Sound) s.damage else s.atWrite,
             prefix: if (appendNew) before.append(member) else s.prefix,
             charged: s.charged and fault != "refund", privateStage: s.privateStage and fault != "activate",
             appends: if (appendNew) s.appends + 1 else s.appends },
    }
  }
  action acknowledge(ignore: bool): bool = all {
    s.phase == Written, ignore or s.damage != CallerEnded,
    s' = { ...s, phase: Answered },
  }
  action missReply = all {
    s.phase == Written, not(s.lostCommit),
    s' = { ...s, phase: Drained, inspected: false, lostCommit: true },
  }
  action crash = all {
    s.phase != Answered, s.phase != Gone,
    s' = { ...s, phase: Gone, holder: Unheld, inspected: false },
  }
  action recover(unsafe: bool): bool = all {
    s.phase == Gone, s.checkpoint == Received or (unsafe and s.checkpoint == Dirty),
    s' = { ...s, phase: Drained, recovered: true },
  }

  action establish = drain(Sound, false)
  action survey = any { reserve, inspect(Sound) }
  action publish = any { record(Sound, "exact"), acknowledge(false) }
  action unwind = release(false)
  action step = any {
    establish, survey, publish, unwind, retry, crash, recover(false),
    drain(Sound, true), missReply, s' = s,
    { nondet d = groupLoss.union(storageLoss).union(authorityLoss).union(recordLoss).oneOf()
      damage(d, false) },
  }

  // Independent witnesses survive lost replies, cancellation and crash.
  val drained = and {
    s.checkpoint != Claimed implies (s.atDrain == Sound or storageLoss.contains(s.atDrain)),
    s.phase != Compared and s.phase != Gone implies s.checkpoint != Claimed,
  }
  val exclusive = s.holder == (if (s.phase == Inspecting or s.phase == Checked) caller else Unheld)
  val checked = s.phase == Checked implies not(storageLoss.contains(s.damage))
  val linear = if (s.checkpoint == Received) s.prefix == whole and s.appends == 1
               else s.prefix == prior and s.appends == 0
  val singleDrain = s.dirtyWrites == (if (s.checkpoint == Claimed) 0 else 1)
  val exact = and {
    s.inspected == Set(Checked, Written, Answered).contains(s.phase),
    (s.phase == Written or s.phase == Answered) implies s.checkpoint == Received,
  }
  val fresh = s.recovered implies s.checkpoint == Received
  val authorized = s.atWrite == Sound
  val current = s.phase == Answered implies s.damage != CallerEnded
  val funded = s.charged and s.privateStage
  val safe = and { drained, exclusive, checked, linear, singleDrain, exact, fresh, authorized, current, funded }

  action oldStore = any { step, drain(ForeignStore, false) }
  action wrongEpoch = any { step, drain(OtherScope, false) }
  action otherWorker = any { step, drain(OtherGroup, false) }
  action stillWriting = any { step, drain(Occupied, false) }
  action badGrant = any { step, drain(InvalidGrant, false) }
  action unfundedDrain = any { step, drain(LostFunding, false) }
  action supersededDrain = any { step, drain(Superseded, false) }
  action canceledDrain = any { step, drain(CallerEnded, false) }
  action otherStamp = any { step, all { not(s.lostDrain), drain(WrongStamp, false) } }
  action unauthorizedLoss = any { step, drain(OtherGroup, true) }
  action replayIgnoring(d: Damage): bool = any { step, all { s.lostDrain, drain(d, false) } }
  action replayWithoutCheck = replayIgnoring(OtherGroup)
  action replayWrongStamp = replayIgnoring(WrongStamp)
  action replayOldStore = replayIgnoring(ForeignStore)
  action replayWrongScope = replayIgnoring(OtherScope)
  action replayOccupied = replayIgnoring(Occupied)
  action replayBadGrant = replayIgnoring(InvalidGrant)
  action replayLostFunding = replayIgnoring(LostFunding)
  action replaySuperseded = replayIgnoring(Superseded)
  action replayCanceled = replayIgnoring(CallerEnded)
  action unpinned = any { step, takePin(true) }
  action reusedInspection = any { step, release(true) }
  action unlockedReplacement = any { step, damage(ChangedRoot, true) }
  action stalePin = any { step, inspect(ChangedRoot) }
  action staleQuota = any { step, inspect(ChangedProject) }
  action staleLayout = any { step, inspect(ChangedLayout) }
  action lostBudget = any { step, record(LostFunding, "exact") }
  action lostEpoch = any { step, record(Superseded, "exact") }
  action staleCaller = any { step, record(CallerEnded, "exact") }
  action wrongStoreAtWrite = any { step, record(ForeignStore, "exact") }
  action wrongScopeAtWrite = any { step, record(OtherScope, "exact") }
  action replayOtherMember = any { step, record(WrongMember, "exact") }
  action badFirstCount = any { step, all { s.checkpoint == Dirty, record(WrongDurable, "exact") } }
  action badFirstStamp = any { step, all { s.checkpoint == Dirty, record(WrongStamp, "exact") } }
  action replayOtherSet = any { step, all { s.checkpoint == Received, record(WrongDurable, "exact") } }
  action replayOtherStamp = any { step, all { s.checkpoint == Received, record(WrongStamp, "exact") } }
  action skipDrainCheckpoint = any { step, drainOnce(Sound, false, "skip") }
  action skipReceiptCheckpoint = any { step, record(Sound, "pretend") }
  action inheritPin = all {
    s.damage == CallerEnded, not(s.retried), locked,
    s' = { ...s, damage: Sound, retried: true },
  }
  action retryWithoutRelease = any { step, inheritPin }
  action retryWithoutInspection = any { step, retryCaller(true) }
  action staleAnswer = any { step, acknowledge(true) }
  action noSurvey = any { step, record(Sound, "unchecked") }
  action lostPrefix = any { step, record(Sound, "shrink") }
  action wrongMember = any { step, record(Sound, "foreign") }
  action replayAppend = any { step, record(Sound, "duplicate") }
  action reuseAfterCrash = any { step, recover(true) }
  action doubleDrain = any { step, drainOnce(Sound, false, "duplicate") }
  action splitCommit = any { step, record(Sound, "split") }
  action refund = any { step, record(Sound, "refund") }
  action activate = any { step, record(Sound, "activate") }

  val neverAnswered = s.phase != Answered
  val neverReplayed = not(s.lostDrain and s.lostCommit and s.phase == Answered)
  val neverRecovered = not(s.recovered and s.phase == Answered)
  val neverRetried = not(s.retried and s.phase == Answered and not(s.recovered))
  val neverStranded = not(s.phase == Gone and s.checkpoint == Dirty)
  val neverRevoked = not(s.checkpoint == Received and s.damage == CallerEnded and s.phase == Written)

  // Stable work owes progress. No assumption obliges a crashed process
  // to recover or a caller to retry. Even failed calls must let go of
  // storage under fair unwinding, without requiring a crash.
  temporal settles = ((s.phase != Gone and s.damage == Sound) leadsTo
    (s.phase == Answered or s.phase == Gone or s.damage != Sound))
  temporal unlocks = (locked leadsTo not(locked))
  temporal finishes = (weakFair(establish, s) and weakFair(survey, s) and weakFair(publish, s)) implies settles
  temporal releases = (weakFair(survey, s) and weakFair(publish, s) and weakFair(unwind, s)) implies unlocks
  temporal noUnwind = (weakFair(survey, s) and weakFair(publish, s)) implies unlocks
  temporal noEstablish = (weakFair(survey, s) and weakFair(publish, s)) implies settles
  temporal noSurveyFairness = (weakFair(establish, s) and weakFair(publish, s)) implies settles
  temporal noPublish = (weakFair(establish, s) and weakFair(survey, s)) implies settles
}
