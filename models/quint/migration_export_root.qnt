// ENG-2310 / ENG-2313. A locally derived retained set of two instances.
// The first is selected. The other must also fit before any data is lent.
// migration_source and migration_attempt supply the pin and launch checks.
// A manager operation must take the namespace and physical reservations.
// Outside interference is a refusal at a check, not a cooperative lock.
module migrationExportRoot {
  type Phase = Idle | Reserved | Quiescent | Selected | Complete | Loader | Lent | Refused | Returned
  type Writer = None | Managed | Alias
  // A parent bind can preserve the identities of both selected files.
  type Damage = Sound | Directory | Marker | Project | Store | Expired | ParentMounted
  type State = {
    phase: Phase, writer: Writer, damage: Damage,
    namespace: bool, physical: bool, checked: int,
    pinned: bool, authorized: bool, unsafeRead: bool, unsafeLoan: bool,
  }
  var s: State
  action init = s' = {
    phase: Idle, writer: None, damage: Sound,
    namespace: false, physical: false, checked: 0,
    pinned: false, authorized: false, unsafeRead: false, unsafeLoan: false,
  }

  // A writer could already be live even after its launch reservations
  // were released. Taking both locks never proves the stopped premise.
  action write(w: Writer): bool = all {
    s.writer == None,
    if (w == Managed) not(s.namespace) else not(s.physical),
    s' = { ...s, writer: w },
  }
  action take(names: bool, roots: bool): bool = all {
    s.phase == Idle,
    s' = { ...s, phase: Reserved, namespace: names, physical: roots },
  }
  val clean = s.damage == Sound
  action inventory(skip: bool, stale: bool): bool = all {
    s.phase == Reserved, clean or stale, skip or s.writer == None,
    s' = { ...s, phase: Quiescent, unsafeRead: s.unsafeRead or not(clean) },
  }
  // Fit covers a positive, enforced quota, a matching allocation and
  // observations within both target dimensions. Unknown does not fit.
  action measure(fits: bool, allowUnknown: bool, stale: bool): bool = all {
    s.phase == Quiescent or s.phase == Selected,
    clean or stale,
    s' = { ...s, phase: if (not(fits) and not(allowUnknown)) Refused
        else if (s.phase == Quiescent) Selected else Complete,
      checked: if (fits) s.checked + 1 else s.checked,
      pinned: true, unsafeRead: s.unsafeRead or s.writer != None or not(clean) },
  }
  action change = {
    nondet loss = Set(Directory, Marker, Project, Store, Expired, ParentMounted).oneOf()
    all {
      // The owner and the grant can change even before a file is open.
      clean,
      s.pinned or ((s.phase == Reserved or s.phase == Quiescent)
        and (loss == Store or loss == Expired)),
      s' = { ...s, damage: loss },
    }
  }
  // One retained pair spans the postcheck, process birth and actual
  // descriptor submission. A copied observation dies before unlock.
  val ready = clean and s.pinned and s.checked == 2 and s.writer == None
  action start(fault: str): bool = all {
    s.phase == Complete or (fault == "early" and s.phase == Selected),
    clean or fault == "unchecked",
    s' = { ...s, phase: Loader, authorized: true, unsafeLoan: s.unsafeLoan or not(ready) },
  }
  action lend(fault: str): bool = all {
    s.phase == Loader or (fault == "escape" and s.phase == Returned and s.authorized),
    clean or (fault == "directory" and s.damage == Directory)
          or (fault == "parent" and s.damage == ParentMounted)
          or (fault == "marker" and s.damage == Marker)
          or (fault == "project" and s.damage == Project)
          or (fault == "store" and s.damage == Store)
          or (fault == "expiry" and s.damage == Expired),
    s' = { ...s, phase: Lent, unsafeLoan: s.unsafeLoan or not(ready) },
  }
  action release = all {
    s.phase != Returned,
    s' = { ...s, phase: Returned, namespace: false, physical: false, pinned: false },
  }
  // Sample normal progress separately from refusal and external
  // interference. All three choices remain enabled in the full relation.
  action progress = any {
    take(true, true), inventory(false, false), measure(true, false, false),
    start("ok"), lend("ok"),
  }
  action disruption = any {
    write(Managed), write(Alias), measure(false, false, false), change, release,
  }
  action step = any { progress, disruption, s' = s }
  val stopped = not(s.unsafeRead)
  val admitted = not(s.unsafeLoan)
  val safe = stopped and admitted

  action readAfterLoss(at: Phase, loss: Damage): bool = all {
    s.phase == at, s.damage == loss, measure(true, false, true),
  }
  action lostBeforeFirst = any { step, readAfterLoss(Quiescent, Store) }
  action expiredBeforeFirst = any { step, readAfterLoss(Quiescent, Expired) }
  action lostBeforeNext = any { step, readAfterLoss(Selected, Store) }
  action expiredBeforeNext = any { step, readAfterLoss(Selected, Expired) }
  action omitNamespace = any { step, take(false, true) }
  action omitPhysical = any { step, take(true, false) }
  action staleInventory = any { step, inventory(false, true) }
  action omitInventory = any { step, inventory(true, false) }
  action incomplete = any { step, start("early") }
  action guessFit = any { step, measure(false, true, false) }
  action staleStart = any { step, start("unchecked") }
  action bindParent = any { step, lend("parent") }
  action swapRoot = any { step, lend("directory") }
  action swapMarker = any { step, lend("marker") }
  action replaceProject = any { step, lend("project") }
  action loseStore = any { step, lend("store") }
  action expirePin = any { step, lend("expiry") }
  action escape = any { step, lend("escape") }

  val noLoan = s.phase != Lent
  val noLateLoss = not(s.phase == Loader and s.damage == Project)
  val noLastRefusal = not(s.phase == Refused and s.checked == 1)
  val noPriorWriter = not(s.phase == Reserved and s.writer == Alias)
}
