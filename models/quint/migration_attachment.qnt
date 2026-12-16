// ENG-2313. Tie the storage owner's pinned pair to the one preparation,
// one command and one declared target set. The attempt and verification
// models supply command exclusion, transport authentication and joining.
module migrationAttachment {
  type Phase = Preparing | Sealed | Bound | Loader | Writing | Delivered | Reader | Reading | Compared | Closed
  type Damage = Sound | NewRoot | NewMarker | NewTargets | LostAllocation | NewQuota | LostStore
  type State = {
    phase: Phase, damage: Damage, pins: int, hasReceipt: bool,
    sameSetup: bool, delivered: bool, populated: bool, wrong: bool,
  }
  var s: State

  action init = s' = {
    phase: Preparing, damage: Sound, pins: 0, hasReceipt: false,
    sameSetup: false, delivered: false, populated: false, wrong: false,
  }
  // The guard and the setup receipt are distinct proofs. Bind at
  // most once under the guard, then check successful storage attestation.
  action pin(repeat: bool): bool = all {
    s.phase == Preparing or (repeat and s.phase == Sealed and s.pins == 1),
    s' = { ...s, phase: Sealed, pins: s.pins + 1 },
  }
  action finish(fault: str): bool = all {
    s.phase == Sealed,
    s' = { ...s, phase: Bound, hasReceipt: fault != "skip", sameSetup: fault != "alias" },
  }
  // Interpose an independent change between any two effects. Once
  // authenticated, the stage may contain data. It still needs the exact
  // store, project, quota, marker, root and bindings.
  action change = {
    nondet issue = Set(NewRoot, NewMarker, NewTargets, LostAllocation, NewQuota, LostStore).oneOf()
    all {
      s.phase != Preparing, s.phase != Sealed, s.phase != Compared, s.phase != Closed,
      s.damage == Sound, s' = { ...s, damage: issue },
    }
  }
  val beforeCopy = s.phase == Bound or s.phase == Loader
  val afterCopy = s.phase == Delivered or s.phase == Reader or s.phase == Reading
  val common = s.hasReceipt and s.sameSetup and s.pins == 1
  // Directory contents can appear or disappear independently of
  // authentication, quota drift, or loss of either pinned object.
  action changeContents = all {
    beforeCopy or s.phase == Writing or afterCopy,
    s' = { ...s, populated: not(s.populated) },
  }
  val fit = (beforeCopy and not(s.populated) and not(s.delivered)) or
            (afterCopy and s.populated and s.delivered)
  val ready = common and s.damage == Sound and fit

  // Five distinct checks. A spent socket is not delivery evidence.
  action effect(fault: str): bool = {
    val nextPhase = match s.phase {
      | Bound => Loader
      | Loader => Writing
      | Delivered => Reader
      | Reader => Reading
      | Reading => Compared
      | _ => Closed
    }
    val missed = or {
      fault == "start" and s.phase == Bound, fault == "loan" and s.phase == Loader,
      fault == "reader" and s.phase == Delivered, fault == "submit" and s.phase == Reader,
      fault == "result" and s.phase == Reading,
    }
    all {
      beforeCopy or afterCopy,
      ready or missed or (fault == "alias" and not(s.sameSetup))
        or (fault == "skip" and not(s.hasReceipt))
        or (fault == "spent" and afterCopy and not(s.delivered))
        or (fault == "dirty" and beforeCopy and s.populated)
        or (fault == "empty" and afterCopy and not(s.populated))
        or (fault == "pins" and (s.damage == NewRoot or s.damage == NewMarker))
        or (fault == "targets" and s.damage == NewTargets)
        or (fault == "quota" and s.damage == NewQuota)
        or (fault == "allocation" and s.damage == LostAllocation)
        or (fault == "store" and s.damage == LostStore),
      s' = { ...s, phase: nextPhase, wrong: s.wrong or not(ready) },
    }
  }
  action deliver(authenticated: bool): bool = all {
    s.phase == Writing, s' = { ...s, phase: Delivered, delivered: authenticated },
  }
  action release = all { s.phase != Closed, s' = { ...s, phase: Closed } }
  action step = any { pin(false), finish("ok"), change, changeContents, effect("ok"), deliver(true), release, s' = s }
  val one = s.pins <= 1
  val checked = not(s.wrong)
  val safe = one and checked

  action doublePin = any { step, pin(true) }
  action foreignSetup = any { step, finish("alias"), effect("alias") }
  action noPostcheck = any { step, finish("skip"), effect("skip") }
  action abandoned = any { step, deliver(false), effect("spent") }
  action emptyDelivery = any { step, effect("empty") }
  action dirtyStage = any { step, effect("dirty") }
  action swappedFiles = any { step, effect("pins") }
  action swappedTargets = any { step, effect("targets") }
  action changedQuota = any { step, effect("quota") }
  action lostProject = any { step, effect("allocation") }
  action switchedStore = any { step, effect("store") }
  action staleStart = any { step, effect("start") }
  action staleLoan = any { step, effect("loan") }
  action staleReader = any { step, effect("reader") }
  action staleSubmission = any { step, effect("submit") }
  action staleResult = any { step, effect("result") }

  val noResult = s.phase != Compared
  val noEmptyDelivery = not(s.phase == Delivered and s.delivered and not(s.populated))
  val noLateLoss = not(s.phase == Reading and s.populated and s.damage == NewQuota)
}
