// ENG-2310 / ENG-2313. A locally derived retained set of two instances.
// Either instance may be selected. Both must fit before any data is lent.
// migration_source and migration_attempt supply the pin and launch checks.
// A manager operation must take the namespace and physical reservations.
// Outside interference is a refusal at a check, not a cooperative lock.
module migrationExportRoot {
  type Phase = Idle | Reserved | Quiescent | FirstMeasured | Complete | Loader | Lent | Refused | Returned
  type Writer = None | Managed | Alias
  // A parent bind can preserve the identities of both selected files.
  type Damage = Sound | Directory | Marker | Project | Store | Expired | ParentMounted | NoMountID
  type State = {
    phase: Phase, writer: Writer, damage: Damage, ordinal: int,
    namespace: bool, physical: bool, checked: int,
    pinned: bool, authorized: bool, unsafeRead: bool, unsafeLoan: bool,
  }
  var s: State
  action initial(ordinal: int, mount: Damage): bool = s' = {
    phase: Idle, writer: None, damage: mount, ordinal: ordinal,
    namespace: false, physical: false, checked: 0,
    pinned: false, authorized: false, unsafeRead: false, unsafeLoan: false,
  }

  // A missing ID still allows an ordinary allocator scan. A transfer
  // may never substitute the two matching zeroes for a real mount.
  action init = {
    nondet ordinal = Set(1, 2).oneOf()
    nondet mount = Set(Sound, NoMountID).oneOf()
    initial(ordinal, mount)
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
    s.phase == Quiescent or s.phase == FirstMeasured,
    clean or stale,
    s' = { ...s, phase: if (not(fits) and not(allowUnknown)) Refused
        else if (s.phase == Quiescent) FirstMeasured else Complete,
      checked: if (fits) s.checked + 1 else s.checked,
      // A parent descriptor spans both measurements. The chosen pair
      // takes over only after the last grant and parent checks.
      pinned: s.pinned or (if (s.phase == Quiescent) s.ordinal == 1 else s.ordinal == 2),
      unsafeRead: s.unsafeRead or s.writer != None or not(clean) },
  }
  // Mount drift is possible before inventory, before the first pin
  // and between measurements, even when the second volume is selected.
  action lose(loss: Damage): bool = all {
    clean, s.phase != Idle, s.phase != Returned,
    s.pinned or Set(Store, Expired, ParentMounted).contains(loss),
    s' = { ...s, damage: loss },
  }
  action change = {
    nondet loss = Set(Directory, Marker, Project, Store, Expired, ParentMounted).oneOf()
    lose(loss)
  }
  // One retained pair spans the postcheck, process birth and actual
  // descriptor submission. A copied observation dies before unlock.
  val ready = clean and s.pinned and s.checked == 2 and s.writer == None
  action start(fault: str): bool = all {
    s.phase == Complete or (fault == "early" and s.phase == FirstMeasured),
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
  action lostBeforeNext = any { step, readAfterLoss(FirstMeasured, Store) }
  action expiredBeforeNext = any { step, readAfterLoss(FirstMeasured, Expired) }
  action omitNamespace = any { step, take(false, true) }
  action omitPhysical = any { step, take(true, false) }
  action inventoryOnBind = any { step, all { s.damage == ParentMounted, inventory(false, true) } }
  action inventoryWithoutID = any { step, all { s.damage == NoMountID, inventory(false, true) } }
  action bindBeforeFirst = any { step, readAfterLoss(Quiescent, ParentMounted) }
  action bindBetweenFirst = any { step, all { s.ordinal == 1, readAfterLoss(FirstMeasured, ParentMounted) } }
  action bindBetweenSecond = any { step, all { s.ordinal == 2, readAfterLoss(FirstMeasured, ParentMounted) } }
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

  val noBeforePin = not(s.phase == FirstMeasured and s.ordinal == 2 and not(s.pinned) and s.damage == ParentMounted)
  val noAfterPin = not(s.phase == FirstMeasured and s.ordinal == 1 and s.pinned and s.damage == ParentMounted)
  val noSecondLoan = not(s.phase == Lent and s.ordinal == 2)
  val noLoan = s.phase != Lent
  val noLateLoss = not(s.phase == Loader and s.damage == Project)
  val noLastRefusal = not(s.phase == Refused and s.checked == 1)
  // Conditional on the caller unwinding. No bound on a storage wait.
  temporal retired = (s.phase == Reserved leadsTo (s.phase == Returned))
  temporal cleanup = weakFair(release, s) implies retired
  val noPriorWriter = not(s.phase == Reserved and s.writer == Alias)
}
