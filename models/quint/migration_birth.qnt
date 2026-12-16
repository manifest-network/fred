// ENG-2310. Refine one claimed, paired launch. The observable cut
// between Start and root submission has a live but rootless process.
// A successful exec of the trusted loader does not yet grant any data.
module migrationBirth {
  type Phase = Preparing | Pinned | Started | Bound | Queued | Delivered
  // One losing condition suffices to invalidate this attempt. Do not
  // allow a later repair, rebooking or grant to renew its authority.
  type Validity = Live | Expired | Closing | Rebooked | Unbounded | Replaced
  // "Other" and "Both" are distinguishable from the expected PID in
  // cgroup.procs. "Reused" has the right number but a dead pidfd.
  type Members = Empty | Child | Other | Both | Reused
  type State = {
    phase: Phase, valid: Validity, group: Members,
    sourceChanged: bool, writer: bool,
    fromCopy: bool, untrusted: bool, stale: bool, outside: bool, crowded: bool,
    foreign: bool, duplicate: bool, wrongRecipient: bool,
    childGone: bool, boundAfterExit: bool, late: bool,
  }
  var s: State
  action init = s' = {
    phase: Preparing, valid: Live, group: Empty,
    sourceChanged: false, writer: false,
    fromCopy: false, untrusted: false, stale: false, outside: false, crowded: false,
    foreign: false, duplicate: false, wrongRecipient: false,
    childGone: false, boundAfterExit: false, late: false,
  }

  // A sealed copy with the local release digest remains usable after
  // its input file is replaced. Leaving a writer invalidates that rule.
  action pin(seal: bool): bool = all {
    s.phase == Preparing, not(s.sourceChanged),
    s' = { ...s, phase: Pinned, writer: not(seal) },
  }
  action replaceFile = all {
    not(s.sourceChanged), s' = { ...s, sourceChanged: true },
  }
  action invalidate = {
    nondet cause = Set(Expired, Closing, Rebooked, Unbounded, Replaced).oneOf()
    all { s.valid == Live, s' = { ...s, valid: cause } }
  }
  action intrude = all {
    s.group == Empty or s.group == Child,
    s' = { ...s, group: if (s.group == Empty) Other else Both },
  }
  action start(fault: str): bool = all {
    s.phase == Pinned, s.valid == Live or (s.valid == Replaced and fault == "group") or
      (s.valid != Replaced and fault == "stale"),
    s.group == Empty or fault == "busy",
    s' = { ...s, phase: Started, stale: s.valid != Live and s.valid != Replaced,
           fromCopy: s.sourceChanged, untrusted: s.writer or (s.sourceChanged and fault == "path"),
           outside: fault == "move" or s.valid == Replaced, crowded: s.group != Empty,
           group: if (s.group == Empty) Child else Both },
  }

  // Binding checks the command, pipes and live session. An exited but
  // unreaped command can still bind. Model an invalidated domain or
  // custody here too. Only lend checks the pidfd, group and custody.
  action bind(fault: str): bool = all {
    s.phase == Started, s.valid != Expired or fault == "expired",
    s' = { ...s, phase: Bound, foreign: fault == "pair",
           stale: s.stale or s.valid == Expired, boundAfterExit: s.childGone },
  }
  action exitChild = all {
    s.group == Child or s.group == Both,
    s' = { ...s, group: if (s.group == Child) Empty else Other, childGone: true },
  }
  // Stress an early reap or a reused observation. The correct parent
  // retains the pidfd, the private socket and sole ownership of Wait.
  action reusePID = all {
    s.childGone, s.group == Empty, s' = { ...s, group: Reused },
  }

  action lend(fault: str): bool = all {
    s.phase == Bound or (s.phase == Started and fault == "unbound")
      or (s.phase == Queued and fault == "repeat"),
    any {
      s.valid == Live,
      s.valid == Expired and fault == "expired",
      s.valid == Closing and fault == "closing",
      s.valid == Rebooked and fault == "owner",
      s.valid == Unbounded and fault == "limits",
      s.valid == Replaced and fault == "group",
    },
    any {
      s.group == Child,
      s.group == Both and fault == "share",
      s.group == Other and fault == "populated",
      s.group == Reused and fault == "pid",
    },
    s' = { ...s, phase: Queued, duplicate: s.phase == Queued,
           foreign: s.foreign or s.phase == Started or s.group == Reused,
           stale: s.stale or (s.valid != Live and s.valid != Replaced),
           outside: s.outside or s.valid == Replaced,
           crowded: s.crowded or (s.group != Child and s.group != Reused) },
  }
  // A kernel-accepted loan is irrevocable. Late delivery to the same
  // loader is possible, but no other process may receive the root.
  action take(original: bool): bool = all {
    s.phase == Queued, if (original) not(s.childGone) else s.group == Reused,
    s' = { ...s, phase: Delivered, wrongRecipient: not(original),
           late: s.valid == Expired },
  }
  action step = any {
    pin(true), replaceFile, invalidate, intrude, start("normal"),
    bind("normal"), exitChild, reusePID, lend("normal"), take(true), s' = s,
  }

  val qualified = not(s.untrusted)
  val authorized = not(s.stale)
  val exclusive = not(s.crowded)
  val confined = not(s.outside)
  val attached = not(s.foreign)
  val once = not(s.duplicate)
  val sameChild = not(s.wrongRecipient)
  val safe = and { qualified, authorized, exclusive, confined, attached, once, sameChild }

  action executePath = any { step, start("path") }
  action keepWriter = any { step, pin(false) }
  action replacedStart = any { step, start("group") }
  action staleStart = any { step, start("stale") }
  action busyStart = any { step, start("busy") }
  action moveLater = any { step, start("move") }
  action unboundLoan = any { step, lend("unbound") }
  action substitutePair = any { step, bind("pair") }
  action expiredBind = any { step, bind("expired") }
  action expiredLoan = any { step, lend("expired") }
  action changedOwner = any { step, lend("owner") }
  action loosenedLimits = any { step, lend("limits") }
  action closingBorrow = any { step, lend("closing") }
  action replacedGroup = any { step, lend("group") }
  action shareGroup = any { step, lend("share") }
  action onlyPopulation = any { step, lend("populated") }
  action numericPID = any { step, lend("pid") }
  action secondLoan = any { step, lend("repeat") }
  action swapSocket = any { step, take(false) }

  val noLateDelivery = not(s.late)
  val noReplacement = not(s.phase == Delivered and s.fromCopy)
  val noBindAfterExit = not(s.boundAfterExit)
  val noDeadBeforeLoan = not(s.phase == Bound and s.group == Reused)
}
