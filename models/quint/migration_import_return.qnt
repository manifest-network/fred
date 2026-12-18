// ENG-2310. After migrationVerification collects a comparison there
// is still a live borrow, a bounded caller and an unsettled claim. A
// matching digest or a later opening of the same stage proves neither
// command ownership nor that the original borrow survived the waits.
module migrationImportReturn {
  type Phase = Reading | Compared | Returned | Storage | Journal | Accepted
  type Receipt = Original | DetachedFacts | Reopened | Reborrowed
               | DifferentWriter | DifferentReader | DifferentLink | Recaptured
  type Loss = None | Closed | Expired | Busy | Unbound | RootChanged
            | MarkerChanged | QuotaChanged | JournalChanged
  type State = {
    phase: Phase, receipt: Receipt, loss: Loss,
    compared: bool, returned: bool, grantExpired: bool, charged: bool, deferredJournal: bool,
  }
  var s: State

  action init = s' = {
    phase: Reading, receipt: Original, loss: None,
    compared: false, returned: false, grantExpired: false, charged: true, deferredJournal: false,
  }

  // One change per execution suffices. A changed claim must be
  // resolved by independent drain, never by a new worker or new grant.
  pure def fileLoss(loss: Loss): bool = Set(RootChanged, MarkerChanged, QuotaChanged).contains(loss)
  action invalidate = {
    nondet loss = Set(Closed, Expired, Busy, Unbound, RootChanged,
                      MarkerChanged, QuotaChanged, JournalChanged).oneOf()
    all {
      s.phase != Accepted, s.loss == None,
      s.phase != Journal or not(fileLoss(loss)),
      s' = { ...s, loss: loss },
    }
  }
  action expireGrant = all {
    s.phase != Accepted, s' = { ...s, grantExpired: true },
  }
  action compare = all {
    s.phase == Reading, s.loss == None,
    s' = { ...s, phase: Compared, compared: true },
  }
  action finish(early: bool): bool = all {
    s.phase == Compared or (early and s.phase == Reading),
    s' = { ...s, phase: Returned, returned: true },
  }
  // The worker domain and session check cannot detect a changed pin or
  // quota. Defer those to the file and storage checks even if the loss
  // preceded entry. Only confirm reads the journal. An earlier change
  // can therefore survive both the domain and storage inspections.
  action inspect(proof: Receipt, inside: bool): bool = all {
    s.phase == Returned or (inside and s.phase == Compared),
    s.loss == None or fileLoss(s.loss) or s.loss == JournalChanged,
    s' = { ...s, phase: Storage, receipt: proof, deferredJournal: s.loss == JournalChanged },
  }
  // Quota and file observations are outside the journal. Hold the
  // same storage exclusion through the final transaction. The protocol
  // assumes writers cannot modify the checked files under that lock.
  action inspectFiles(ignore: Loss): bool = all {
    s.phase == Storage, s.loss == None or s.loss == JournalChanged or s.loss == ignore,
    s' = { ...s, phase: Journal },
  }
  action confirm(ignore: Loss): bool = all {
    s.phase == Journal, s.loss == None or fileLoss(s.loss) or s.loss == ignore,
    s' = { ...s, phase: Accepted },
  }
  action step = any {
    compare, finish(false), inspect(Original, false), inspectFiles(None),
    confirm(None), expireGrant, invalidate, s' = s,
  }

  val completed = s.phase == Accepted
  val original = completed implies s.receipt == Original
  val successful = completed implies s.compared
  val outside = completed implies s.returned
  val current = completed implies s.loss == None
  val charged = s.charged
  val safe = and { original, successful, outside, current, charged }

  action onlyFacts = any { step, inspect(DetachedFacts, false) }
  action sameGroup = any { step, inspect(Reopened, false) }
  action nextBorrow = any { step, inspect(Reborrowed, false) }
  action swapWriter = any { step, inspect(DifferentWriter, false) }
  action swapReader = any { step, inspect(DifferentReader, false) }
  action reconnect = any { step, inspect(DifferentLink, false) }
  action sameInodes = any { step, inspect(Recaptured, false) }
  action onlyWait = any { step, finish(true) }
  action stillInside = any { step, inspect(Original, true) }
  action closed = any { step, confirm(Closed) }
  action late = any { step, confirm(Expired) }
  action occupied = any { step, confirm(Busy) }
  action lostBorrow = any { step, confirm(Unbound) }
  action forgottenOwner = any { step, confirm(JournalChanged) }
  action replaceRoot = any { step, inspectFiles(RootChanged) }
  action replaceMarker = any { step, inspectFiles(MarkerChanged) }
  action changeQuota = any { step, inspectFiles(QuotaChanged) }
  action settle = any { step, all { completed, s' = { ...s, charged: false } } }
  val noLateSuccess = not(completed and s.grantExpired)
  val noDeferredJournal = not(s.phase == Journal and s.deferredJournal)
  val noStaleJournal = not(s.phase == Journal and s.loss == Closed)
}
