// ENG-2313. Bridge a successful private dispatch to a durable prefix.
// Instance 1 (epoch 1) already exists. Epoch 2 was unused. Model the
// next instance (epoch 3), including the two distinct journal commits.
// migration_prefix owns multi-instance sequencing and later cleanup.
module migrationReceiptCommit {
  type Checkpoint = Claimed | Dirty | Received
  type Phase = Compared | Drained | Inspecting | Checked | Written | Answered | Gone
  type Damage = Sound | ForeignStore | OtherScope | OtherGroup | Occupied | InvalidGrant
              | ChangedRoot | ChangedProject | ChangedLayout | LostFunding | Superseded | CallerEnded
  type Member = First | Second | Impostor
  type State = {
    checkpoint: Checkpoint, phase: Phase, prefix: List[Member], damage: Damage, atWrite: Damage,
    locked: bool, inspected: bool, recovered: bool, lostDrain: bool, lostCommit: bool,
    dirtyWrites: int, appends: int, charged: bool, privateStage: bool,
  }
  var s: State
  pure val prior = [First]
  pure val whole = [First, Second]
  pure val storageLoss = Set(ChangedRoot, ChangedProject, ChangedLayout)
  pure val drainLoss = Set(ForeignStore, OtherScope, OtherGroup, Occupied, InvalidGrant)

  action init = s' = {
    checkpoint: Claimed, phase: Compared, prefix: prior, damage: Sound, atWrite: Sound,
    locked: false, inspected: false, recovered: false, lostDrain: false, lostCommit: false,
    dirtyWrites: 0, appends: 0, charged: true, privateStage: true,
  }

  // One adverse event. Worker identity/vacancy and the signed command
  // are inputs at drain. The worker lock spans that transaction only.
  // A separate storage reservation excludes replacement until the
  // progress transaction returns. The ledger can still change.
  action damage(d: Damage, bypass: bool): bool = all {
    s.damage == Sound, d != Sound, s.phase != Answered,
    not(drainLoss.contains(d)) or s.phase == Compared,
    not(storageLoss.contains(d)) or not(s.locked) or bypass,
    s' = { ...s, damage: d },
  }

  // A missing reply leaves the original comparison, not a drain token.
  // Another signed request must check the same live group even on retry.
  action drain(ignore: Damage, lose: bool): bool = all {
    s.phase == Compared, s.checkpoint != Received, not(lose and s.lostDrain),
    s.damage == Sound or storageLoss.contains(s.damage) or s.damage == ignore,
    s' = { ...s, checkpoint: Dirty, phase: if (lose) Compared else Drained,
           dirtyWrites: if (s.checkpoint == Claimed) s.dirtyWrites + 1 else s.dirtyWrites,
           lostDrain: s.lostDrain or lose },
  }
  action reserve = all {
    s.phase == Drained, not(s.locked),
    s' = { ...s, phase: Inspecting, locked: true },
  }
  action inspect(ignore: Damage): bool = all {
    s.phase == Inspecting, s.locked,
    not(storageLoss.contains(s.damage)) or s.damage == ignore,
    s' = { ...s, phase: Checked, inspected: true },
  }
  // Commit the exact dirty predecessor, epoch, ordinal and member in
  // one transaction. A replay after a lost reply is read-only. A fresh
  // process can inspect a received record, never recreate an abandoned
  // comparison from directory names or the dirty checkpoint alone.
  action record(ignore: Damage, fault: str): bool = {
    val appendNew = s.checkpoint == Dirty or fault == "duplicate"
    val member = if (fault == "foreign") Impostor else Second
    val before = if (fault == "shrink") [] else s.prefix
    all {
      s.phase == Checked or (s.phase == Inspecting and fault == "unchecked"),
      s.locked, s.checkpoint != Claimed,
      (s.damage != LostFunding and s.damage != Superseded and s.damage != CallerEnded) or s.damage == ignore,
      if (s.checkpoint == Dirty) s.prefix == prior else s.prefix == whole,
      s' = { ...s, checkpoint: Received, phase: Written, locked: false, atWrite: s.damage,
             prefix: if (appendNew) before.append(member) else s.prefix,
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
    s' = { ...s, phase: Gone, locked: false, inspected: false },
  }
  action recover(unsafe: bool): bool = all {
    s.phase == Gone, s.checkpoint == Received or (unsafe and s.checkpoint == Dirty),
    s' = { ...s, phase: Drained, recovered: true },
  }

  action establish = any { drain(Sound, false), recover(false) }
  action survey = any { reserve, inspect(Sound) }
  action publish = any { record(Sound, "exact"), acknowledge(false) }
  action progress = any { establish, survey, publish }
  action step = any {
    progress, crash, drain(Sound, true), missReply, s' = s,
    { nondet d = drainLoss.union(storageLoss).union(Set(LostFunding, Superseded, CallerEnded)).oneOf()
      damage(d, false) },
  }

  val drained = s.phase != Compared and s.phase != Gone implies
    s.checkpoint != Claimed and not(drainLoss.contains(s.damage))
  val exclusive = s.locked == (s.phase == Inspecting or s.phase == Checked)
  val checked = s.phase == Checked implies not(storageLoss.contains(s.damage))
  val linear = if (s.checkpoint == Received) s.prefix == whole and s.appends == 1
               else s.prefix == prior and s.appends == 0
  val singleDrain = s.dirtyWrites == (if (s.checkpoint == Claimed) 0 else 1)
  val exact = (s.phase == Written or s.phase == Answered) implies
    s.checkpoint == Received and s.inspected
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
  action replayWithoutCheck = any { step, all { s.lostDrain, drain(OtherGroup, false) } }
  action unlockedReplacement = any { step, damage(ChangedRoot, true) }
  action stalePin = any { step, inspect(ChangedRoot) }
  action staleQuota = any { step, inspect(ChangedProject) }
  action staleLayout = any { step, inspect(ChangedLayout) }
  action lostBudget = any { step, record(LostFunding, "exact") }
  action lostEpoch = any { step, record(Superseded, "exact") }
  action staleCaller = any { step, record(CallerEnded, "exact") }
  action staleAnswer = any { step, acknowledge(true) }
  action noSurvey = any { step, record(Sound, "unchecked") }
  action lostPrefix = any { step, record(Sound, "shrink") }
  action wrongMember = any { step, record(Sound, "foreign") }
  action replayAppend = any { step, record(Sound, "duplicate") }
  action reuseAfterCrash = any { step, recover(true) }
  action doubleDrain = any { step, all {
    s.phase == Compared, s.lostDrain, s.dirtyWrites == 1,
    s' = { ...s, dirtyWrites: 2 },
  } }
  action splitCommit = any { step, all {
    s.phase == Checked, s.checkpoint == Dirty, s' = { ...s, checkpoint: Received },
  } }
  action refund = any { step, all {
    s.checkpoint == Received, s' = { ...s, charged: false },
  } }
  action activate = any { step, all {
    s.phase == Answered, s' = { ...s, privateStage: false },
  } }

  val neverAnswered = s.phase != Answered
  val neverReplayed = not(s.lostDrain and s.lostCommit and s.phase == Answered)
  val neverRecovered = not(s.recovered and s.phase == Answered)
  val neverStranded = not(s.phase == Gone and s.checkpoint == Dirty)
  val neverRevoked = not(s.checkpoint == Received and s.damage == CallerEnded and s.phase == Written)

  // Only a stable attempt owes progress. An interruption permits a
  // charged hold. A recovered reader of an already committed member has
  // the same progress obligation once it starts inspecting again.
  temporal settles = ((s.phase != Gone and s.damage == Sound) leadsTo
    (s.phase == Answered or s.phase == Gone or s.damage != Sound))
  temporal finishes = (weakFair(establish, s) and weakFair(survey, s) and weakFair(publish, s)) implies settles
  temporal noEstablish = (weakFair(survey, s) and weakFair(publish, s)) implies settles
  temporal noSurveyFairness = (weakFair(establish, s) and weakFair(publish, s)) implies settles
  temporal noPublish = (weakFair(establish, s) and weakFair(survey, s)) implies settles
}
