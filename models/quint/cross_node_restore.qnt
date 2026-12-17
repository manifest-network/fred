// ENG-2308. One stopped, pinned generation at A. The reservation and
// import models refine the two prerequisites to this decision. B's first
// workload write may exceed A's quota. From then on only B has current data.
//
// A durable promise is stable until a matching decision. Thus an arbitrary
// number of identical messages can be represented by re-reading a promise
// at any later step. A missing reply takes no step. A delayed prepare can
// arrive after abort, until that participant has recorded abort locally.
module crossNodeRestore {
  const FAULT: str

  type Source = Pinned | Fenced | Returned | Rival | Deleted
  type Destination = Copying | Sealed | Prepared | Owned | Starting | Ready | Kept | Discarded
  type Decision = Undecided | Commit | Abort
  type Target = Absent | Pending | Active | Terminal

  type State = {
    // Durable, respectively in placement, on A, on B and on chain.
    decision: Decision,
    source: Source,
    dest: Destination,
    target: Target,
    // Volatile observations. A controller crash loses all five.
    known: Decision,
    pendingSeen: bool,
    fenceSeen: bool,
    prepareSeen: bool,
    custodySeen: bool,
    // Backend admission is unavailable until its journal has been read.
    aUp: bool,
    bUp: bool,
    // History independent of the current phase.
    wrote: bool,
    starts: int,
  }
  var s: State

  val aCanRestore = s.source == Returned or s.source == Rival
  val bCanWrite = s.dest == Starting or s.dest == Ready
  val bOwns = bCanWrite or s.dest == Owned or s.dest == Kept
  val aHasData = s.source != Deleted and not(s.wrote)
  val bHasData = bOwns or s.dest == Prepared or s.dest == Sealed

  action init = s' = {
    decision: Undecided, source: Pinned, dest: Copying, target: Absent,
    known: Undecided, pendingSeen: false, fenceSeen: false, prepareSeen: false,
    custodySeen: false, aUp: true, bUp: true, wrote: false, starts: 0,
  }

  action verifyCopy = all {
    s.bUp, s.dest == Copying,
    s' = { ...s, dest: Sealed },
  }

  // Binding the target also installs the durable exclusion of ordinary
  // provision and payload admission. The chain can expire it independently.
  action bind = all {
    s.decision == Undecided, s.dest == Sealed, s.target == Absent,
    s' = { ...s, target: Pending },
  }

  action observePending = all {
    s.target == Pending,
    s' = { ...s, pendingSeen: true },
  }

  action closeTarget = all {
    s.target == Pending or s.target == Active,
    s' = { ...s, target: Terminal },
  }

  action fence = all {
    s.aUp, s.source == Pinned, s.target != Absent,
    s' = { ...s, source: Fenced },
  }

  action prepare = all {
    s.bUp, s.dest == Sealed, s.target != Absent,
    s' = { ...s, dest: Prepared },
  }

  // A stale receipt from a previous operation on this pair of machines
  // cannot satisfy preparation. A current promise survives restarts.
  action receiveFence = all {
    s.aUp, s.source == Fenced,
    s' = { ...s, fenceSeen: true },
  }

  action receivePrepare = all {
    s.bUp, s.dest == Prepared or FAULT == "oldReceipt",
    s' = { ...s, prepareSeen: true },
  }

  // One compare-and-set in placement. The last PENDING observation may
  // already be stale. No participant can infer the decision from that read.
  action commit = all {
    s.decision == Undecided, s.pendingSeen, s.fenceSeen, s.prepareSeen,
    s' = { ...s, decision: Commit },
  }

  action cancel = all {
    s.decision == Undecided,
    s' = { ...s, decision: Abort },
  }

  action readDecision = all {
    s.decision != Undecided,
    s' = { ...s, known: s.decision },
  }

  // A lost commit response, an old inventory page and a timeout all lack
  // positive abort evidence. The mutant treats uncertainty as a release.
  action returnSource = all {
    s.aUp, s.source == Pinned or s.source == Fenced,
    s.known == Abort or (FAULT == "lostReply" and s.decision == Commit and s.known == Undecided),
    s' = { ...s, source: Returned },
  }

  action competingRestore = all {
    s.aUp,
    s.source == Returned or (FAULT == "staleInventory" and s.source == Fenced),
    s' = { ...s, source: Rival },
  }

  action discard = all {
    s.bUp, not(bOwns), s.dest != Discarded,
    s.known == Abort or (FAULT == "localTimeout" and s.dest == Prepared),
    s' = { ...s, dest: Discarded },
  }

  action adopt = all {
    s.bUp, s.dest == Prepared,
    s.known == Commit or FAULT == "prepareIsCommit",
    s' = { ...s, dest: Owned },
  }

  action acknowledgeCustody = all {
    s.bUp, bOwns, s.known == Commit,
    s' = { ...s, custodySeen: true },
  }

  action cleanup = all {
    s.aUp, s.source == Fenced,
    (s.known == Commit and (s.custodySeen or FAULT == "cleanupOnDecision"))
      or FAULT == "cleanupOnFence",
    s' = { ...s, source: Deleted },
  }

  // A start claim is consumed durably, even if the start reply is lost.
  action activate = all {
    s.bUp, s.pendingSeen, s.known == Commit,
    s.dest == Owned or (FAULT == "replayStart" and s.dest == Kept and s.starts < 2),
    s' = { ...s, dest: Starting, starts: s.starts + 1 },
  }

  action write = all {
    bCanWrite,
    s' = { ...s, wrote: true },
  }

  action healthy = all {
    s.bUp, s.dest == Starting,
    s' = { ...s, dest: Ready },
  }

  action acknowledgeLease = all {
    s.dest == Ready, s.target == Pending,
    s' = { ...s, target: Active },
  }

  // The target may have expired before start, failed after writing, or
  // closed after Ready. Quiesce, then retain the destination on B.
  action keepLatest = all {
    s.bUp, bOwns, s.dest != Kept,
    s.target == Terminal or s.dest == Starting,
    s' = { ...s, dest: if (FAULT == "rollbackOnFailure" and s.wrote) Discarded else Kept },
  }

  action controllerRestart = s' = {
    ...s, known: Undecided, pendingSeen: false, fenceSeen: false,
    prepareSeen: false, custodySeen: false,
  }

  // A workload may run while its backend is down. Journaled authority
  // survives, and recovery cannot treat an old source as ordinary retention.
  action restartA = s' = {
    ...s, aUp: not(s.aUp),
    source: if (FAULT == "volatileFence" and not(s.aUp) and s.source == Fenced)
            Returned else s.source,
  }
  action restartB = s' = { ...s, bUp: not(s.bUp) }

  action step = any {
    verifyCopy, bind, observePending, closeTarget, fence, prepare,
    receiveFence, receivePrepare, commit, cancel, readDecision,
    returnSource, competingRestore, discard, adopt, acknowledgeCustody, cleanup,
    activate, write, healthy, acknowledgeLease, keepLatest,
    controllerRestart, restartA, restartB,
  }

  val oneOwner = not(aCanRestore and bOwns)
  val noRevival = aCanRestore implies s.decision == Abort
  val decidedBeforeAdoption = bOwns implies s.decision == Commit
  val bindingSurvives = s.decision == Commit implies and {
    s.source == Fenced or s.source == Deleted,
    s.dest == Prepared or bOwns,
  }
  val currentCopy = aHasData or bHasData
  val protectedCleanup = s.source == Deleted implies bOwns
  val startOnce = s.starts <= 1
  val safe = and {
    oneOwner, noRevival, decidedBeforeAdoption, bindingSurvives,
    currentCopy, protectedCleanup, startOnce,
  }
  // Veil quantifies over module constants. Prove the same conjunction TLC
  // checks in protocol, for the setting with fault injection disabled.
  val protocolSafety = FAULT == "none" implies safe

  // Reachability checks. These are expected to fail in the safe variant.
  val neverServed = not(s.target == Active and s.dest == Ready and s.source == Deleted)
  val neverFailedAfterWrite = not(s.wrote and s.dest == Kept and s.target == Pending)
  val neverRetried = not(s.source == Rival and s.dest == Discarded)
}

module protocol {
  import crossNodeRestore(FAULT = "none").*
}

module lostReply {
  import crossNodeRestore(FAULT = "lostReply").*
}

module staleInventory {
  import crossNodeRestore(FAULT = "staleInventory").*
}

module volatileFence {
  import crossNodeRestore(FAULT = "volatileFence").*
}

module oldReceipt {
  import crossNodeRestore(FAULT = "oldReceipt").*
}

module prepareIsCommit {
  import crossNodeRestore(FAULT = "prepareIsCommit").*
}

module localTimeout {
  import crossNodeRestore(FAULT = "localTimeout").*
}

module cleanupOnFence {
  import crossNodeRestore(FAULT = "cleanupOnFence").*
}

module cleanupOnDecision {
  import crossNodeRestore(FAULT = "cleanupOnDecision").*
}

module replayStart {
  import crossNodeRestore(FAULT = "replayStart").*
}

module rollbackOnFailure {
  import crossNodeRestore(FAULT = "rollbackOnFailure").*
}

// ENG-2308. Reuse the protocol's full step relation, including crashes,
// stale observations and competing restores. No assumption forces a
// decision, or forces a client to bind, activate or accept a target.
module migrationProgress {
  import crossNodeRestore(FAULT = "none").*

  val committed = s.decision == Commit
  val aborted = s.decision == Abort
  val handedOff = bOwns and s.source == Deleted
  val handedBack = aCanRestore and s.dest == Discarded

  // A restart which erases no observations is a stutter. Permit arbitrarily
  // many losses before a suffix on which reconciliation can retain evidence.
  temporal stableController = eventually(always(not(controllerRestart).orKeep(s)))
  temporal available = eventually(always(s.aUp and s.bUp))
  // A fair action eventually makes a change if continuously enabled.
  // In particular, scheduling a loop that only polls is insufficient.
  temporal replay = weakFair(readDecision, s)
  temporal adoptAndClean = weakFair(adopt, s) and weakFair(cleanup, s)
  temporal finishCustody = adoptAndClean and weakFair(acknowledgeCustody, s)
  temporal unwind = weakFair(returnSource, s) and weakFair(discard, s)
  temporal recovering = stableController and available and replay

  temporal finishCommit = (recovering and finishCustody) implies (committed leadsTo handedOff)
  temporal finishAbort = (recovering and unwind) implies (aborted leadsTo handedBack)

  // A durable decision can be delivered to either host independently.
  // Losing A after its fence receipt cannot prevent adoption on B.
  temporal recoverA = stableController and replay and eventually(always(s.aUp))
  temporal recoverB = stableController and replay and eventually(always(s.bUp))
  temporal retryA = recoverA and weakFair(returnSource, s)
  temporal retryB = recoverB and weakFair(discard, s)
  temporal retryAdopt = recoverB and weakFair(adopt, s)
  temporal abortAtA = retryA implies (aborted leadsTo aCanRestore)
  temporal abortAtB = retryB implies (aborted leadsTo (s.dest == Discarded))
  temporal adoptAtB = retryAdopt implies (committed leadsTo bOwns)

  // Remove one obligation at a time. TLC must produce an infinite
  // counterexample even though all seven ownership invariants still hold.
  temporal missingCustody = (recovering and adoptAndClean) implies (committed leadsTo handedOff)
  temporal unavailableSource =
    (stableController and eventually(always(s.bUp)) and replay and finishCustody)
      implies (committed leadsTo handedOff)
  temporal controllerChurn = (available and replay and unwind) implies (aborted leadsTo handedBack)
  temporal missingDecisionRead = (stableController and available and unwind)
    implies (aborted leadsTo handedBack)

  // Negated witnesses guard against inconsistent fairness conditions or
  // an unreachable trigger silently satisfying the implications above.
  temporal neverFairCommit = (recovering and finishCustody) implies always(not(committed and handedOff))
  temporal neverFairAbort = (recovering and unwind) implies always(not(aborted and handedBack))
  temporal neverFairAOnly = (retryA and always(aborted implies not(s.bUp)))
    implies always(not(aborted and aCanRestore))
  temporal neverFairBOnly = (retryB and always(aborted implies not(s.aUp)))
    implies always(not(aborted and s.dest == Discarded))
  temporal neverFairAdoption = (retryAdopt and always(committed implies not(s.aUp)))
    implies always(not(committed and bOwns))
}
