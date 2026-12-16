// ENG-2310. One retained instance, one issued command, two
// successive exclusive borrows of the same idle lease. A copied pin
// must distinguish them, even with identical domain digests.
module migrationSourcePin {
  type Phase = Inspect | Pinned | Attached | Created | Submitted | Left
  type Loss = None | Borrow | Directory | Marker | Targets | Role | Scope | Quota | Journal
  type State = {
    phase: Phase, loss: Loss, inspecting: bool, captures: int,
    attachments: int, invalidRead: bool, staleEffect: bool,
  }
  var s: State
  action init = s' = {
    phase: Inspect, loss: None, inspecting: false, captures: 0,
    attachments: 0, invalidRead: false, staleEffect: false,
  }

  action capture(repeat: bool): bool = all {
    s.phase == Inspect or (repeat and s.phase == Pinned and s.captures == 1),
    s.loss == None,
    s' = { ...s, phase: Pinned, captures: s.captures + 1 },
  }
  action attach(repeat: bool): bool = all {
    s.phase == Pinned or (repeat and s.phase == Attached and s.attachments == 1),
    s.loss == None, not(s.inspecting),
    s' = { ...s, phase: Attached, attachments: s.attachments + 1 },
  }
  // A single substitution or revocation. Handle and target swaps
  // describe the command offered to the storage owner. An alias of
  // the same inode cannot substitute for the original open file.
  action substitute = {
    nondet loss = Set(Borrow, Directory, Marker, Targets, Role, Scope, Quota, Journal).oneOf()
    all {
      s.loss == None, s.phase == Attached or s.phase == Created,
      not(s.inspecting) or loss == Journal or loss == Quota,
      s' = { ...s, loss: loss },
    }
  }
  val commandMatches = s.loss == None or s.loss == Quota
  action inspect(ignore: Loss): bool = all {
    s.phase == Attached or s.phase == Created, not(s.inspecting),
    commandMatches or s.loss == ignore,
    s' = { ...s, inspecting: true, invalidRead: s.invalidRead or not(commandMatches) },
  }
  // A potentially blocking storage check runs outside journal locks.
  // Revalidate the original journal after it, at each effect.
  action effect(skip: Loss): bool = all {
    s.inspecting, s.loss == None or s.loss == skip,
    s' = { ...s, inspecting: false,
           phase: if (s.phase == Attached) Created else Submitted,
           staleEffect: s.staleEffect or s.loss != None },
  }
  action skipSubmission = all {
    s.phase == Created, not(s.inspecting),
    s' = { ...s, phase: Submitted, staleEffect: s.staleEffect or s.loss != None },
  }
  action leave = all {
    s.phase != Left, not(s.inspecting), s' = { ...s, phase: Left },
  }
  action step = any {
    capture(false), attach(false), substitute, inspect(None), effect(None), leave, s' = s,
  }
  val unique = s.captures <= 1 and s.attachments <= 1
  val scoped = not(s.invalidRead)
  val fresh = not(s.staleEffect)
  val safe = unique and scoped and fresh
  action repin = any { step, capture(true) }
  action reattach = any { step, attach(true) }
  action sameLease = any { step, inspect(Borrow) }
  action sameInode = any { step, inspect(Directory) }
  action swapMarker = any { step, inspect(Marker) }
  action swapTargets = any { step, inspect(Targets) }
  action wrongRole = any { step, inspect(Role) }
  action wrongScope = any { step, inspect(Scope) }
  action trustQuota = any { step, effect(Quota) }
  action trustEarlierRead = any { step, effect(Journal) }
  action checkOnce = any { step, skipSubmission }
  // Focus this witness on revocation during the second check.
  action duringSubmission = any {
    capture(false), attach(false), inspect(None), effect(None),
    all { s.phase == Created, s.inspecting, substitute }, s' = s,
  }
  val noSuccess = s.phase != Submitted
  val noLateLoss = not(s.phase == Created and s.inspecting and s.loss == Journal)
  val noReuse = not(s.phase == Attached and s.loss == Borrow)
}
