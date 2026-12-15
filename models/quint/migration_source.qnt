// ENG-2312. Refine the stopped branch of migration_reservation. A close
// writes its first Active row, may merge names without changing Generation,
// then settles a permanent close receipt. An abort can race a delayed pin.
// The successor uses a fresh operation and acquires the old slot atomically.
module migrationSource {
  type Owner = Ordinary | First | Protected | Second
  type State = {
    names: int, inspected: int, sealed: int, closed: bool,
    selected: bool, deleted: bool, charged: bool,
    owner: Owner, canceled: bool, previousAbort: bool,
    heldOnce: bool, secondOnce: bool, receipt: int, reopened: bool,
  }
  var s: State

  action init = all {
    s' = {
      names: 1, inspected: 0, sealed: 0, closed: false,
      selected: false, deleted: false, charged: true,
      owner: Ordinary, canceled: false, previousAbort: false,
      heldOnce: false, secondOnce: false, receipt: 0, reopened: false,
    },
  }

  action observe = all {
    not(s.deleted), s.owner == Ordinary,
    s' = { ...s, inspected: s.names },
  }
  action merge = all {
    not(s.closed), s.names == 1, s' = { ...s, names: 2 },
  }
  action settle = all {
    not(s.closed), s' = { ...s, closed: true },
  }
  action selectOld = all {
    s.owner == Ordinary, not(s.deleted), s' = { ...s, selected: true },
  }
  action reap = all {
    s.selected, s.owner == Ordinary, s.closed,
    s' = { ...s, deleted: true, charged: false, selected: false },
  }

  val pending = and {
    s.owner == Ordinary, not(s.deleted), not(s.canceled), s.inspected > 0,
  }
  action takeFirst = all {
    pending, s.closed, s.inspected == s.names,
    s' = { ...s, owner: First, sealed: s.inspected, heldOnce: true, receipt: 1 },
  }
  action abortFirst = all {
    s' = {
      ...s, canceled: true, previousAbort: true,
      owner: if (s.owner == First) Protected else s.owner,
    },
  }
  action retry = all {
    s.owner == Protected,
    s' = { ...s, owner: Second, receipt: 2, secondOnce: true },
  }
  action restart = all {
    s' = { ...s, receipt: 0, selected: false, reopened: s.secondOnce },
  }
  action recover = all {
    s.owner == First or s.owner == Second,
    s' = { ...s, receipt: if (s.owner == First) 1 else 2 },
  }

  action step = any {
    observe, merge, settle, selectOld, reap, takeFirst, abortFirst,
    retry, restart, recover,
  }

  val settledExact = s.heldOnce implies (s.closed and s.sealed == s.names)
  val fenced = s.heldOnce implies (s.owner != Ordinary and s.charged and not(s.deleted))
  val irrevocable = s.previousAbort implies s.owner != First
  val successor = s.secondOnce implies s.owner == Second
  val safe = and { settledExact, fenced, irrevocable, successor }
  val neverReclaimed = not(s.secondOnce and s.names == 2 and s.receipt == 2)
  val neverRecovered = not(s.reopened and s.receipt == 2)

  // Deliberately weakened variants.
  action activeEnough = any {
    step,
    all {
      pending, s.inspected == s.names,
      s' = { ...s, owner: First, sealed: s.inspected, heldOnce: true },
    },
  }
  action onlyGeneration = any {
    step,
    all {
      pending, s.closed,
      s' = { ...s, owner: First, sealed: s.inspected, heldOnce: true },
    },
  }
  action lostAbort = any {
    step,
    all {
      s.canceled, s.owner == Ordinary,
      s' = { ...s, canceled: false, receipt: 0, selected: false },
    },
  }
  action staleSelection = any {
    step,
    all { s.selected, s' = { ...s, deleted: true, charged: false } },
  }
  action unprotectedAbort = any {
    step,
    all { s.owner == First, s' = { ...s, owner: Ordinary, canceled: true } },
  }
  action lateAbort = any {
    step,
    all { s.previousAbort, s.owner == Second, s' = { ...s, owner: Protected } },
  }
}
