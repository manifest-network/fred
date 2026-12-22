// ENG-2310. One callback owns a matched source pin. Any number of copies
// can call the same serialized storage check. A failing caller can catch a
// panic or ignore a refusal. It cannot make the shared observation live again.
module migrationExportInspection {
  type Owner = Using | Returning | Unwinding | Gap | Succeeded | Refused
  type Slot = Available | Checking | FinalRead | Retired
  type Failure = NoneSeen | Context | Backend | Storage | Files | Panic | Pin | Closing
  type Rule = Enforce | TrustPin | IgnoreFailure | OmitGate
  type Probe = Fresh | Rejected | Rechecked
  type State = {
    owner: Owner, slot: Slot, failure: Failure, probe: Probe,
    wrongPin: bool, revived: bool, enteredGap: bool, finalChecked: bool,
  }
  var s: State

  action init = s' = {
    owner: Using, slot: Available, failure: NoneSeen, probe: Fresh,
    wrongPin: false, revived: false, enteredGap: false, finalChecked: false,
  }

  // Refuse a missing or foreign pin before taking the shared view. Only
  // the history variable records this refusal. The matching holder can
  // still enter. Once matched, any failure consumes the view.
  action rejectPin(consume: bool): bool = all {
    s.owner == Using, s.slot == Available,
    s' = { ...s, probe: Rejected, slot: if (consume) Retired else s.slot,
           failure: if (consume) Pin else s.failure },
  }

  // Once return starts, new copies cannot displace the final reader.
  action enter(rule: Rule): bool = all {
    s.slot == Available,
    s.owner == Using or s.owner == Gap or (rule == OmitGate and s.owner == Returning),
    s' = { ...s, slot: Checking, wrongPin: s.wrongPin or rule == TrustPin,
           enteredGap: s.enteredGap or s.owner == Gap },
  }
  action leave(result: Failure, rule: Rule): bool = all {
    s.slot == Checking,
    // A copy that observes closing cannot report success. Once it
    // commits its result, unlocking is abstracted into that step.
    val closing = s.owner != Using and rule != OmitGate
    val loss = if (closing and result == NoneSeen) Closing else result
    val publish = loss == NoneSeen or rule == IgnoreFailure
    s' = { ...s, slot: if (publish) Available else Retired,
           failure: if (s.failure == NoneSeen) loss else s.failure,
           probe: if (s.probe == Rejected and loss == NoneSeen) Rechecked else s.probe,
           revived: s.revived or (s.failure != NoneSeen and loss == NoneSeen) },
  }
  action finishCopy = {
    nondet result = Set(NoneSeen, Context, Backend, Storage, Files, Panic).oneOf()
    leave(result, Enforce)
  }

  // The callback can return or unwind while a copy is inside storage.
  action endAs(target: Owner): bool = all {
    s.owner == Using,
    target == Returning or target == Unwinding,
    s' = { ...s, owner: target },
  }
  action endUse = any { endAs(Returning), endAs(Unwinding) }
  // Successful drain takes the shared view away from every copy.
  // Only the owner can inspect the same handles again in private.
  action takeFinal = all {
    s.owner == Returning, s.slot == Available,
    s' = { ...s, slot: FinalRead },
  }
  action failClosed = all {
    (s.owner == Unwinding and s.slot != Checking)
      or (s.owner == Returning and s.slot == Retired),
    s' = { ...s, slot: Retired, owner: Refused },
  }
  action checkFinal(ok: bool): bool = all {
    s.slot == FinalRead,
    s' = { ...s, owner: if (ok) Succeeded else Refused, slot: Retired, finalChecked: true },
  }
  action finishReturn = any { checkFinal(true), checkFinal(false) }
  action retire = any { takeFinal, failClosed, finishReturn }
  action step = any {
    rejectPin(false), enter(Enforce), finishCopy, endUse, retire, s' = s,
  }

  val bound = not(s.wrongPin) and s.failure != Pin
  val terminal = not(s.revived) and (s.owner == Succeeded implies s.failure == NoneSeen)
  val drained = (s.owner == Succeeded or s.owner == Refused) implies s.slot == Retired
  val atomicReturn = not(s.enteredGap)
  val attested = s.owner == Succeeded implies s.finalChecked
  val safe = bound and terminal and drained and atomicReturn and attested

  // Weaken one boundary per control. Failure is sticky across copies even
  // if the next backend, identity or descriptor check would succeed.
  action foreignPin = any { step, enter(TrustPin) }
  action consumeForeign = any { step, rejectPin(true) }
  action retryContext = any { step, leave(Context, IgnoreFailure) }
  action retryBackend = any { step, leave(Backend, IgnoreFailure) }
  action retryStorage = any { step, leave(Storage, IgnoreFailure) }
  action retryFiles = any { step, leave(Files, IgnoreFailure) }
  action recoverPanic = any { step, leave(Panic, IgnoreFailure) }
  action ignoreOverlap = any {
    step,
    all { s.owner == Returning, leave(NoneSeen, IgnoreFailure) },
  }
  action skipFinal = any {
    step,
    all { s.owner == Returning, s.slot == Available, s' = { ...s, owner: Succeeded, slot: Retired } },
  }
  action skipDrain = any {
    step,
    all { s.owner == Unwinding, s.slot == Checking, s' = { ...s, owner: Refused } },
  }
  action splitReturn = any {
    step,
    all { s.slot == FinalRead, s' = { ...s, slot: Available, owner: Gap } },
  }

  val ended = s.owner == Succeeded or s.owner == Refused
  val requested = s.owner == Returning or s.owner == Unwinding
  // Weakly fair access to the free slot suffices only after closing the
  // gate. Starvation needs both a new entry after return and a release
  // that restores the slot despite closure. Either check breaks that cycle.
  temporal fair = weakFair(finishCopy, s) and weakFair(retire, s)
  temporal drains = fair implies (requested leadsTo ended)
  action noGate = any { step, enter(OmitGate), leave(NoneSeen, OmitGate) }
  temporal stuckReader = weakFair(retire, s) implies (requested leadsTo ended)
  temporal neverDrained = fair implies always(not(s.owner == Succeeded))
  temporal neverDrainedPanic = fair implies always(not(s.owner == Refused and s.failure == Panic))
  temporal neverOverlapped = fair implies always(not(s.owner == Refused and s.failure == Closing))
  val neverResumed = not(s.probe == Rechecked and s.owner == Succeeded)
  val neverConcurrent = not(s.owner == Returning and s.slot == Checking)
}
