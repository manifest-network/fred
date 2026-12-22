// ENG-2308 / ENG-2312. Protect a source from before an external close
// through transfer, or until a safe cancellation. One exact source generation,
// a second generation after a competing local restore, one retention slot,
// one destination reservation. The two hosts acknowledge independently.
module migrationReservation {
  const FAULT: str

  type Phase = Seeking | Reserved | Authorized | Aborting | Canceled | Transferred
  type Lease = Running | Closing | Retained | Removed
  type Pin = Unpinned | Held | Recovery | Released
  type Slot = Free | Ours | Other
  type Close = Unissued | MaySubmit | InFlight | Resolved
  type Booking = Vacant | Booked | Revoked

  type State = {
    phase: Phase,
    lease: Lease,
    generation: int,
    pin: Pin,
    slot: Slot,
    dest: Booking,
    client: Close,
    // History. A later unrelated close after a safe release owes no pin.
    closedUnderPin: bool,
    // Volatile receipts and a reaper's selection made outside the lock.
    pinSeen: bool,
    holdSeen: bool,
    selected: bool,
  }
  var s: State

  val promised = Set(Reserved, Authorized, Transferred).contains(s.phase)
  val outstanding = s.client == MaySubmit or s.client == InFlight
  val protected = s.pin == Held or s.pin == Recovery

  action init = {
    nondet initial = Set(Running, Retained).oneOf()
    s' = {
      phase: Seeking, lease: initial, generation: 1, pin: Unpinned,
      slot: if (initial == Retained) Ours else Free,
      dest: Vacant, client: Unissued, closedUnderPin: false,
      selected: false, pinSeen: false, holdSeen: false,
    }
  }

  // These commands can be delivered even after cancellation. Seeing abort
  // first writes a terminal record at that host, including for absent work.
  action protectSource = all {
    s.pin == Unpinned, s.generation == 1 or FAULT == "sameLease",
    s.lease == Running or s.lease == Retained,
    s.slot != Other or FAULT == "ignoreBudget",
    s' = { ...s, pin: Held, slot: if (s.slot == Other) Other else Ours },
  }
  action book = all {
    s.dest == Vacant,
    s' = { ...s, dest: Booked },
  }

  action fillBudget = all {
    s.slot == Free,
    s' = { ...s, slot: Other },
  }
  action readPin = all {
    s.pin == Held,
    s' = { ...s, pinSeen: true },
  }
  action readHold = all {
    s.dest == Booked or FAULT == "quoteOnly",
    s' = { ...s, holdSeen: true },
  }
  action offer = all {
    s.phase == Seeking, s.pinSeen, s.holdSeen,
    s' = { ...s, phase: Reserved },
  }

  // The integrator must get this durable transition before it can submit
  // close. A delayed transaction can execute after a later ACTIVE read.
  action authorize = all {
    s.phase == Reserved, s.lease == Running,
    s' = { ...s, phase: Authorized, client: MaySubmit },
  }
  action submit = all {
    s.client == MaySubmit,
    s' = { ...s, client: InFlight },
  }
  action proveNoSubmission = all {
    s.phase == Aborting, s.client == MaySubmit,
    s' = { ...s, client: Resolved },
  }

  // Expiry or a separate close can also win before authorization. A
  // partial close must keep the pin until every volume has been retained.
  action beginClose = all {
    s.lease == Running,
    s' = { ...s, lease: Closing, client: Resolved, closedUnderPin: s.pin == Held },
  }
  action finishClose = all {
    s.lease == Closing,
    s' = { ...s, lease: if (s.slot == Other) Removed else Retained,
           slot: if (s.slot == Other) Other else Ours },
  }

  action selectForEviction = all {
    s.lease == Retained, not(protected),
    s' = { ...s, selected: true },
  }
  action evict = all {
    s.selected, s.lease == Retained,
    not(protected) or FAULT == "staleSweep",
    s' = { ...s, lease: Removed, slot: Free },
  }
  // An ordinary restore claimed the source and handed it back to the same
  // lease UUID. Old work cannot acquire this new generation.
  action localRestore = all {
    s.lease == Retained, s.generation == 1, not(protected),
    s' = { ...s, generation: 2, selected: false },
  }

  action cancelOrExpire = all {
    s.phase == Seeking or s.phase == Reserved or s.phase == Authorized,
    s' = { ...s, phase: Aborting },
  }

  // Abort delivery is independent. If close has begun, return the protected
  // set directly to recovery. If the customer can still submit, wait.
  action releaseSource = all {
    s.phase == Aborting, s.pin == Held or s.pin == Unpinned,
    not(outstanding) or (FAULT == "activeMeansCanceled" and s.client == InFlight),
    s.lease != Closing or s.pin == Unpinned or FAULT == "closeGap",
    val recover = s.pin == Held and s.lease == Retained
    s' = { ...s, pin: if (recover) Recovery else Released,
           slot: if (s.pin == Held and not(recover)) Free else s.slot },
  }
  action revokeDestination = all {
    s.phase == Aborting, s.dest != Revoked,
    s' = { ...s, dest: Revoked },
  }
  action settleAbort = all {
    s.phase == Aborting, s.dest == Revoked,
    s.pin == Released or s.pin == Recovery,
    s' = { ...s, phase: Canceled },
  }

  // Composition boundary with cross_node_restore. That model takes over
  // responsibility for the outcome and both holds.
  action transfer = all {
    s.phase == Authorized or s.phase == Reserved,
    s.lease == Retained,
    s' = { ...s, phase: Transferred },
  }

  action restart = s' = {
    ...s, pinSeen: false, holdSeen: false, selected: false,
    pin: if (FAULT == "forgetPin" and s.pin == Held) Unpinned else s.pin,
  }

  action step = any {
    protectSource, book, fillBudget, readPin, readHold, offer, authorize,
    submit, proveNoSubmission, beginClose, finishClose,
    selectForEviction, evict, localRestore, cancelOrExpire, releaseSource,
    revokeDestination, settleAbort, transfer, restart,
  }

  val twoHolds = promised implies (s.pin == Held and s.dest == Booked)
  val funded = protected implies (s.slot == Ours and s.lease != Removed)
  val exact = protected implies s.generation == 1
  val closeCovered = outstanding implies s.pin == Held
  val noGap = s.closedUnderPin implies protected
  val canceled = s.phase == Canceled implies
    (s.dest == Revoked and (s.pin == Released or s.pin == Recovery))
  val safe = and { twoHolds, funded, exact, closeCovered, noGap, canceled }

  val neverProtectedCancel = not(s.phase == Canceled and s.pin == Recovery)
  val neverTransferred = s.phase != Transferred
}

module reservation {
  import migrationReservation(FAULT = "none").*
}

module sameLease {
  import migrationReservation(FAULT = "sameLease").*
}

module ignoreBudget {
  import migrationReservation(FAULT = "ignoreBudget").*
}

module quoteOnly {
  import migrationReservation(FAULT = "quoteOnly").*
}

module staleSweep {
  import migrationReservation(FAULT = "staleSweep").*
}

module activeMeansCanceled {
  import migrationReservation(FAULT = "activeMeansCanceled").*
}

module closeGap {
  import migrationReservation(FAULT = "closeGap").*
}

module forgetPin {
  import migrationReservation(FAULT = "forgetPin").*
}

// ENG-2308 / ENG-2312. B can revoke its booking independently of A.
// Cancellation on A requires resolving any authorized client submission
// and retaining the entire closing generation before releasing its pin.
module reservationProgress {
  import migrationReservation(FAULT = "none").*

  val aborting = s.phase == Aborting
  val settled = s.phase == Canceled and s.dest == Revoked and (s.pin == Released or s.pin == Recovery)
  // Only an already submitted close needs this chain assumption. Do not
  // force a running lease to close in order to make cancellation succeed.
  action resolveSubmitted = all { aborting, s.client == InFlight, beginClose }
  action retainClosing = all { aborting, s.pin == Held, finishClose }
  temporal revoke = weakFair(revokeDestination, s)
  temporal settle = and {
    weakFair(releaseSource, s),
    weakFair(settleAbort, s),
  }
  temporal releaseAndSettle = settle and weakFair(retainClosing, s)
  temporal reconcile = releaseAndSettle and revoke
  temporal clientResponds = weakFair(proveNoSubmission, s)
  temporal chainResponds = weakFair(resolveSubmitted, s)
  temporal cooperative = reconcile and clientResponds and chainResponds

  temporal freeBooking = revoke implies (aborting leadsTo (s.dest == Revoked))
  temporal finishCancellation = cooperative implies (aborting leadsTo settled)

  // While a close is still possible or its outcome unknown, A must
  // stay pinned even after B is free. Silence must not grant authority.
  temporal silentClient = (reconcile and chainResponds) implies (aborting leadsTo settled)
  temporal unknownClose = (reconcile and clientResponds) implies (aborting leadsTo settled)
  temporal missingRevocation = (releaseAndSettle and clientResponds and chainResponds)
    implies ((aborting and s.dest == Booked) leadsTo (s.dest == Revoked))
  temporal missingRetention = (settle and revoke and clientResponds and chainResponds)
    implies ((aborting and s.pin == Held and s.lease == Closing) leadsTo settled)
  temporal neverFairRelease = cooperative implies always(not(settled and s.pin == Released))
  temporal neverFairRecovery = cooperative implies always(not(settled and s.pin == Recovery))
}
