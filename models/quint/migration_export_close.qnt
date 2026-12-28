// ENG-2310. End exports for one protected generation after the last
// agreed transfer. A barrier is historical evidence of quiescence.
// It proves nothing about arrival on B, the placement decision or custody.
module migrationExportClose {
  type Phase = Waiting | Answering | Reported | Refused | Unknown
  // Effect belongs to this invocation. A peer may have changed the
  // durable owner before or after the local transaction.
  type Effect = Untouched | RolledBack | Observed | Staged
  type Row = Missing | Unused | Admitted | Claimed | Drained | Closed | Aborted
  type Scope = { generation: int, source: int, destination: int, layout: int, volume: int, epoch: int }
  type Request = Local | Foreign | StaleSource | StaleDestination | ChangedLayout
    | ChangedGeneration | ChangedVolume | ChangedEpoch | WrongRole
  type Status = Live | Expired | Canceled
  type Stamp = NoStamp | FirstGroup | SecondGroup
  type Denial = NoDenial | NoRow | Running | Undrained | Unspent | Superseded | Overtaken | AbortedFirst | Other
  type Fault = Sound | IgnoreScope | IgnoreIssuer | IgnoreRole | IgnoreExpiry
    | IgnoreCaller | SkipDrain | SkipRevoke | AfterAbort | ChangeDomain | StaleEpoch
    | SkipFirst | SkipOccupied | DropDomain | AddDomain
    | BlameReplay | BlameRollback | HideWrite
    | LostWrite | Recommit | ReturnExpired | ReturnCanceled | ReplyWithoutCheck
  type State = {
    phase: Phase, row: Row, scope: Scope, command: Scope, status: Status,
    // issued is launch history for this epoch, independent of the
    // journal's stamp. Closing and rebooting cannot change that history.
    occupied: bool, issued: Stamp, stamp: Stamp, reboot: bool, checked: bool,
    replay: bool, denial: Denial, effect: Effect,
    closedAt: int, commits: int, acknowledged: int, kept: bool, valid: bool,
  }
  var s: State
  pure val first = { generation: 1, source: 1, destination: 1, layout: 1, volume: 1, epoch: 1 }
  pure val second = { ...first, epoch: 2 }
  // Callers may start from an already drained launch. This initial
  // state is also reachable by claim, exit and drain. Revoking an
  // unused admission instead leaves the stamp absent.
  action start(r: Row): bool = s' = {
    phase: Waiting, row: r, scope: first, command: first, status: Live,
    occupied: r == Claimed, reboot: false, checked: false, replay: false, denial: NoDenial, effect: Untouched,
    issued: if (r == Claimed or r == Drained) FirstGroup else NoStamp,
    stamp: if (r == Claimed or r == Drained) FirstGroup else NoStamp,
    closedAt: 0, commits: 0, acknowledged: 0, kept: true, valid: true,
  }
  action init = any { start(Missing), start(Unused), start(Admitted), start(Claimed), start(Drained) }

  val terminal = Set(Reported, Refused, Unknown).contains(s.phase)
  val settled = Set(Unused, Drained).contains(s.row)
  val frozen = s.row == Closed
  val ended = s.closedAt != 0
  val same = s.command == s.scope
  // An admission races revocation under the epoch owner. Killing a
  // process or observing an empty group never revokes its launch ticket.
  action retire = all { s.row == Missing, s' = { ...s, row: Unused } }
  val launchGroup = if (s.scope == first) FirstGroup else SecondGroup
  action launch = all {
    s.row == Admitted,
    s' = { ...s, row: Claimed, occupied: true, issued: launchGroup, stamp: launchGroup },
  }
  action exit = all { s.occupied, s' = { ...s, occupied: false } }
  action drain = all {
    Set(Admitted, Claimed).contains(s.row), not(s.occupied),
    s' = { ...s, row: Drained },
  }
  action nextEpoch(r: Row, force: bool): bool = all {
    s.scope == first, settled or (force and frozen),
    s' = { ...s, scope: second, row: r, stamp: NoStamp, issued: NoStamp },
  }
  action advance = any { nextEpoch(Admitted, false), nextEpoch(Unused, false) }
  // Abort drops the checkpoint, leaves a terminal owner and keeps A
  // protected. It can win after the transaction releases its lock.
  action abort = all {
    settled or frozen,
    s' = { ...s, row: Aborted, stamp: NoStamp },
  }
  action lose(kind: Status): bool = all {
    not(terminal), s.status == Live, s' = { ...s, status: kind },
  }
  pure def supplied(t: Scope, r: Request): Scope = match r {
    | ChangedGeneration => { ...t, generation: 2 }
    | StaleSource => { ...t, source: 2 }
    | StaleDestination => { ...t, destination: 2 }
    | ChangedLayout => { ...t, layout: 2 }
    | ChangedVolume => { ...t, volume: 2 }
    | ChangedEpoch => { ...t, epoch: 3 }
    | _ => t
  }

  // Record the refusal at the locked read. A later exit, launch or
  // owner change must not satisfy a witness about an earlier decision.
  val refusal =
    if (s.status != Live) Other
    else if (s.row == Missing) NoRow
    else if (s.row == Aborted and not(ended)) AbortedFirst
    else if (not(same) and frozen) Overtaken
    else if (not(same)) Superseded
    else if (s.row == Claimed) (if (s.occupied) Running else Undrained)
    else if (s.row == Admitted) Unspent
    else Other

  pure def persisted(original: Stamp, f: Fault): Stamp =
    if (f == DropDomain) NoStamp
    else if (f == AddDomain and original == NoStamp) FirstGroup
    else if (f == ChangeDomain and original != NoStamp)
      (if (original == FirstGroup) SecondGroup else FirstGroup)
    else original

  // The exact signed command names the last local epoch, including
  // a final unused retirement. The transaction rechecks the owner.
  action write(r: Request, f: Fault): bool = {
    val ticket = supplied(s.command, r)
    val live = (s.status != Expired or f == IgnoreExpiry) and (s.status != Canceled or f == IgnoreCaller)
    val permitted = (r != Foreign or f == IgnoreIssuer) and (r != WrongRole or f == IgnoreRole)
    val matches = (ticket == s.scope or f == IgnoreScope or (f == StaleEpoch and not(same)))
    val allowed = or {
      settled, frozen,
      s.row == Missing and f == SkipFirst,
      s.row == Claimed and s.occupied and f == SkipOccupied,
      s.row == Claimed and not(s.occupied) and f == SkipDrain,
      s.row == Admitted and f == SkipRevoke,
      s.row == Aborted and f == AfterAbort,
    }
    val legitimate = r == Local and same and s.status == Live and (settled or frozen)
    val admitted = { ...s, phase: Answering, checked: true, effect: Staged, valid: s.valid and legitimate }
    all {
      s.phase == Waiting,
      s' = if (not(live and permitted and matches and allowed)) { ...s, phase: Refused, denial: refusal }
           else if (f == LostWrite) admitted
           else if (frozen and f != Recommit) { ...admitted, effect: Observed }
           else { ...admitted, row: Closed, commits: s.commits + 1, closedAt: s.scope.epoch,
                  stamp: persisted(s.stamp, f) },
    }
  }
  action transact = write(Local, Sound)
  // A failed journal helper rolls back. A failed readback after the
  // transaction must preserve uncertainty only for our own staged write.
  action rollback(f: Fault): bool = all {
    s.phase == Waiting, same, settled, s.status == Live,
    s' = { ...s, phase: if (f == BlameRollback) Unknown else Refused, effect: RolledBack },
  }
  pure def failed(e: Effect, f: Fault): Phase =
    if ((e == Staged and f != HideWrite) or (e == Observed and f == BlameReplay)) Unknown
    else Refused
  action readbackFailure = all {
    s.phase == Answering, s.status == Live, s' = { ...s, phase: failed(s.effect, Sound) },
  }
  // A later abort need not prevent the historical reply. No reply
  // itself can perform work or reactivate an earlier checkpoint.
  action respond(f: Fault): bool = all {
    s.phase == Answering or (s.phase == Waiting and f == ReplyWithoutCheck),
    s' = if ((s.status == Expired and f != ReturnExpired) or (s.status == Canceled and f != ReturnCanceled))
           { ...s, phase: failed(s.effect, f) }
         else { ...s, phase: Reported, acknowledged: s.command.epoch },
  }
  action answer = respond(Sound)
  // At most one process restart. Recover the same request with a new
  // live command, never a cached local pin. Row and stamp are durable.
  action restart(forget: bool, f: Fault): bool = all {
    not(s.reboot), not(terminal) or s.phase == Unknown,
    s' = { ...s, phase: Waiting, reboot: true, status: Live, checked: false,
           replay: frozen and same, effect: Untouched, stamp: persisted(s.stamp, f),
           row: if (forget and frozen) Drained else s.row },
  }
  action crash = restart(false, Sound)
  action uncertain = all { s.phase == Waiting, same, settled, s.status == Live, s' = { ...s, phase: Unknown, effect: Staged } }
  action peer(f: Fault): bool = all {
    settled, s' = { ...s, row: Closed, commits: s.commits + 1,
                    closedAt: s.scope.epoch, stamp: persisted(s.stamp, f) },
  }
  action competing = peer(Sound)
  action step = any {
    retire, launch, exit, drain, advance, abort, crash, uncertain, competing, lose(Expired), lose(Canceled),
    rollback(Sound), readbackFailure, transact, answer, s' = s,
  }
  val scoped = s.valid
  val preserved = s.stamp == (if (s.row == Aborted) NoStamp else s.issued)
  val stopped = ended implies (s.scope.epoch == s.closedAt and not(s.occupied) and (frozen or s.row == Aborted))
  val once = s.commits <= 1
  val durable = s.checked implies ended
  val honest = s.phase == Reported implies (s.checked and s.status == Live and s.acknowledged == s.closedAt)
  val protected = s.kept and (s.row == Aborted implies not(s.occupied))
  val classified = and {
    s.phase == Unknown implies s.effect == Staged,
    s.phase == Refused implies s.effect != Staged,
  }
  val safe = and { classified, scoped, preserved, stopped, once, durable, honest, protected }

  // Each fault can augment the real protocol at any reachable state.
  action uncertainReplay = any { step, respond(BlameReplay) }
  action uncertainRollback = any { step, rollback(BlameRollback) }
  action deniedWrite = any { step, respond(HideWrite) }
  action wrongIssuer = any { step, write(Foreign, IgnoreIssuer) }
  action wrongRole = any { step, write(WrongRole, IgnoreRole) }
  action generation = any { step, write(ChangedGeneration, IgnoreScope) }
  action sourceFence = any { step, write(StaleSource, IgnoreScope) }
  action destFence = any { step, write(StaleDestination, IgnoreScope) }
  action layout = any { step, write(ChangedLayout, IgnoreScope) }
  action volume = any { step, write(ChangedVolume, IgnoreScope) }
  action epoch = any { step, write(ChangedEpoch, IgnoreScope) }
  action expired = any { step, write(Local, IgnoreExpiry) }
  action canceled = any { step, write(Local, IgnoreCaller) }
  action empty = any { step, write(Local, SkipDrain) }
  action unspent = any { step, write(Local, SkipRevoke) }
  action ownerGone = any { step, write(Local, AfterAbort) }
  action beforeFirst = any { step, write(Local, SkipFirst) }
  action occupiedClaim = any { step, write(Local, SkipOccupied) }
  action wrongStamp = any { step, write(Local, ChangeDomain) }
  action missingStamp = any { step, write(Local, DropDomain) }
  action fabricatedStamp = any { step, write(Local, AddDomain) }
  action revokedStamp = any { step, all { s.row == Drained, write(Local, AddDomain) } }
  action peerStamp = any { step, peer(ChangeDomain) }
  action rebootStamp = any { step, all { frozen, restart(false, DropDomain) } }
  action late = any { step, write(Local, StaleEpoch) }
  action lost = any { step, write(Local, LostWrite) }
  action double = any { step, write(Local, Recommit) }
  action ignoreLateCancel = any { step, respond(ReturnCanceled) }
  action ignoreLateExpiry = any { step, respond(ReturnExpired) }
  action early = any { step, respond(ReplyWithoutCheck) }
  action forgot = any { step, restart(true, Sound) }
  action admitAfter = any { step, nextEpoch(Admitted, true) }
  action retireAfter = any { step, nextEpoch(Unused, true) }
  action copiedLaunch = any { step, all { frozen, s' = { ...s, occupied: true } } }
  action release = any { step, all { frozen, s' = { ...s, kept: false, row: Aborted } } }

  // Reachability witnesses run against the unmodified protocol.
  val neverReplayLost = not(s.phase == Refused and s.effect == Observed and s.status == Canceled)
  val neverRolledBack = not(s.phase == Refused and s.effect == RolledBack and not(ended))
  val neverPeerAfterRollback = not(s.phase == Refused and s.effect == RolledBack and frozen)
  val neverReadFailure = not(s.phase == Unknown and s.effect == Staged and s.checked and s.status == Live)
  val neverBeforeFirst = not(s.phase == Refused and s.status == Live and s.denial == NoRow)
  val neverRetired = not(s.phase == Reported and frozen and s.stamp == NoStamp)
  val neverRevoked = not(s.row == Drained and s.stamp == NoStamp)
  val neverOccupied = not(s.phase == Refused and s.status == Live and s.denial == Running)
  val neverEmptyClaim = not(s.phase == Refused and s.status == Live and s.denial == Undrained)
  val neverDrained = not(s.phase == Reported and frozen and s.stamp == FirstGroup)
  val neverStale = not(s.phase == Refused and s.status == Live and s.denial == Superseded and s.row == Unused)
  val neverPeer = not(s.phase == Waiting and frozen and not(s.reboot))
  val neverOvertaken = not(s.phase == Refused and s.status == Live and s.denial == Overtaken)
  val neverCommittedAbort = not(s.phase == Reported and s.row == Aborted)
  val neverAbortFirst = not(s.phase == Refused and s.status == Live and s.denial == AbortedFirst)
  val neverLate = not(s.phase == Unknown and ended and s.status == Canceled)
  val neverExpired = not(s.phase == Unknown and ended and s.status == Expired)
  val neverAmbiguous = not(s.phase == Unknown and not(ended))
  val neverReplay = not(s.reboot and s.replay and s.phase == Reported and frozen and s.stamp == FirstGroup)

  // One restart can discard a reply. A fair scheduler settles each
  // attempt, possibly by refusing it. Successful replay assumes a
  // stable, matching closed owner and a renewed command and caller
  // that stay live through a successful readback and the reply. The general step allows either
  // lifetime to end during retry and guarantees only a terminal result.
  action recover = any {
    all { not(s.reboot), step },
    all { s.reboot, any { transact, answer, s' = s } },
  }
  temporal completes = not(terminal) leadsTo terminal
  temporal resumes = (s.reboot and frozen and same and s.phase == Waiting) leadsTo (s.phase == Reported)
  temporal progress = (weakFair(transact,s) and weakFair(answer,s)) implies completes
  temporal noFairWrite = weakFair(answer,s) implies completes
  temporal noFairAnswer = weakFair(transact,s) implies completes
  temporal recovery = (weakFair(transact,s) and weakFair(answer,s)) implies resumes
  temporal noRetryWrite = weakFair(answer,s) implies resumes
  temporal noRetryAnswer = weakFair(transact,s) implies resumes
}
