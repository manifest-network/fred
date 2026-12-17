// ENG-2310. One retained instance, one issued command, two
// successive exclusive borrows of the same idle lease. A copied pin
// must distinguish them, even with identical domain digests.
module migrationSourcePin {
  type Phase = Inspect | CaptureFailed | Pinned | Attaching | AttachFailed | Attached | Created | Submitted | Left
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

  action capture(repeat: bool, pass: bool): bool = all {
    s.phase == Inspect or (repeat and (s.phase == Pinned or s.phase == CaptureFailed) and s.captures == 1),
    s.loss == None,
    s' = { ...s, phase: if (pass) Pinned else CaptureFailed, captures: s.captures + 1 },
  }
  action attach(repeat: bool): bool = all {
    s.phase == Pinned or (repeat and (s.phase == Attached or s.phase == AttachFailed) and s.attachments == 1),
    s.loss == None, not(s.inspecting),
    s' = { ...s, phase: Attaching, attachments: s.attachments + 1 },
  }
  // The storage check can block. A failed capture or attach consumes
  // its own slot. Only a fresh borrow and journal can publish a pin.
  action finishAttach(pass: bool, skip: bool): bool = all {
    s.phase == Attaching,
    s' = { ...s, phase: if (pass and (skip or s.loss == None)) Attached else AttachFailed,
      staleEffect: s.staleEffect or (pass and skip and s.loss != None) },
  }
  // A single substitution or revocation. Handle and target swaps
  // describe the command offered to the storage owner. An alias of
  // the same inode cannot substitute for the original open file.
  action substitute = {
    nondet loss = Set(Borrow, Directory, Marker, Targets, Role, Scope, Quota, Journal).oneOf()
    all {
      s.loss == None,
      (s.phase == Attaching and (loss == Journal or loss == Borrow)) or
        s.phase == Attached or s.phase == Created,
      not(s.inspecting) or Set(Journal, Borrow, Quota, Directory, Marker).contains(loss),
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
  action progress = any {
    capture(false, true), attach(false), finishAttach(true, false),
    inspect(None), effect(None),
  }
  action step = any {
    progress, any { capture(false, false), finishAttach(false, false), leave },
    substitute, s' = s,
  }
  val unique = s.captures <= 1 and s.attachments <= 1
  val scoped = not(s.invalidRead)
  val fresh = not(s.staleEffect)
  val safe = unique and scoped and fresh
  action repin = any { step, capture(true, true) }
  action reattach = any { step, attach(true) }
  action retryFailedCapture = any { step, all { s.phase == CaptureFailed, capture(true, true) } }
  action retryFailedAttach = any { step, all { s.phase == AttachFailed, attach(true) } }
  action staleAttach = any { step, finishAttach(true, true) }
  action lostBorrow = any { step, effect(Borrow) }
  action lostDirectory = any { step, effect(Directory) }
  action lostMarker = any { step, effect(Marker) }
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
    progress,
    all { s.phase == Created, s.inspecting, substitute }, s' = s,
  }
  val noAttachmentRevocation = not(s.phase == Attaching and s.loss == Journal)
  val noFailedCapture = s.phase != CaptureFailed
  val noFailedAttach = s.phase != AttachFailed
  val noSuccess = s.phase != Submitted
  val noLateLoss = not(s.phase == Created and s.inspecting and s.loss == Journal)
  val noReuse = not(s.phase == Attached and s.loss == Borrow)
}
