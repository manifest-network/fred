// ENG-2310. Refine the launch claim across two borrows of the same
// domain. Even a new lock on the same inode has the same journal stamp.
// A process-local receipt must distinguish those lifetimes.
module migrationAttempt {
  type Lock = Original | Closing | Reopened
  type Command = NoneIssued | First | Second
  type Phase = Idle | Reserved | Spent | Admitted | Lent | Inspected
  type State = {
    lock: Lock, current: Command, phase: Phase, claimed: bool,
    bound: Set[Command], failed: bool, stale: bool, forged: bool, lost: bool,
  }
  var s: State
  action init = s' = {
    lock: Original, current: NoneIssued, phase: Idle, claimed: true,
    bound: Set(), failed: false, stale: false, forged: false, lost: false,
  }

  // A caller holding a copy can obtain another exclusive borrow once
  // the first one returns. Only the original launch may gain custody.
  action reserve = all {
    s.phase == Idle, s.lock != Closing, s.current != Second,
    s' = { ...s, phase: Reserved, current: if (s.current == NoneIssued) First else Second },
  }
  action spend = all {
    s.phase == Reserved, s' = { ...s, phase: Spent },
  }
  action finish = all {
    s.phase != Idle, s' = { ...s, phase: Idle, failed: s.failed or s.phase == Admitted },
  }
  action close = all { s.lock == Original, s' = { ...s, lock: Closing } }
  action reopen = all {
    s.lock == Closing, s.phase == Idle, s' = { ...s, lock: Reopened },
  }
  // An unavailable pin or charge is fatal even if the local command
  // has already passed a check. The other models cover retirement.
  action lose = s' = { ...s, claimed: false }

  // Check for creation, submission and reader custody. Admitted means
  // the claim has been bound, even if the subsequent fork fails.
  action check(fault: str): bool = {
    nondet presented = Set(First, Second).oneOf()
    val exact = presented == s.current
    val active = s.phase == Spent or s.phase == Admitted or s.phase == Lent
    val afterCheck = if (s.phase == Spent) Admitted else if (s.phase == Admitted) Lent else Inspected
    all {
      active or (fault == "unspent" and s.phase == Reserved)
        or (fault == "returned" and s.phase == Idle and s.current != NoneIssued),
      s.lock == Original or (fault == "closing" and s.lock == Closing)
        or (fault == "stamp" and s.lock == Reopened),
      exact or fault == "similar",
      s.bound == Set() or s.bound.contains(presented) or fault == "copy",
      s.claimed or (fault == "stale" and s.phase == Spent)
        or (fault == "loan" and s.phase == Admitted)
        or (fault == "reader" and s.phase == Lent),
      s' = { ...s, phase: afterCheck, bound: s.bound.union(Set(presented)),
             stale: s.stale or s.lock != Original or not(active),
             forged: s.forged or not(exact), lost: s.lost or not(s.claimed) },
    }
  }
  action step = any { reserve, spend, check("normal"), finish, close, reopen, lose, s' = s }

  val live = not(s.stale)
  val exactCommand = not(s.forged)
  val charged = not(s.lost)
  val once = s.bound.size() <= 1
  val safe = and { live, exactCommand, charged, once }

  action beforeSpend = any { step, check("unspent") }
  action afterReturn = any { step, check("returned") }
  action whileClosing = any { step, check("closing") }
  action sameStamp = any { step, check("stamp") }
  action similarCommand = any { step, check("similar") }
  action copiedClaim = any { step, check("copy") }
  action staleStart = any { step, check("stale") }
  action staleLoan = any { step, check("loan") }
  action staleReader = any { step, check("reader") }

  val noInspection = s.phase != Inspected
  val noFailedAttempt = not(s.failed)
  // The similar-command fault can also replay First after a failed
  // creation. A lookup keyed on current would mask this second check.
  val noPriorReplay = not(s.failed and s.phase == Admitted and s.current == Second and s.bound == Set(First))
  val noSecondBorrow = not(s.phase == Spent and s.current == Second and s.failed and s.lock == Original and s.claimed)
}
