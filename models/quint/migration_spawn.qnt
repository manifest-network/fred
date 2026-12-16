// ENG-2310. Process creation uses a numeric cgroup descriptor. The
// descriptor table can recycle that number when an escaped callback
// races its owner. Model a single launch, including the second launch
// used for the destination reader. Occupancy and drain are separate.
module migrationSpawn {
  type Program = Loader | Reader
  type Phase = Prepared | Admitted | Created | Failed
  type Group = Original | Closed | Reused
  type Plan = Exact | OtherCommand | OtherNumber | Unconfined
  type State = {
    program: Program, phase: Phase, group: Group, plan: Plan,
    returned: bool, late: bool, misplaced: bool,
  }
  var s: State

  action init = {
    nondet program = Set(Loader, Reader).oneOf()
    nondet plan = Set(Exact, OtherCommand, OtherNumber, Unconfined).oneOf()
    s' = {
      program: program, phase: Prepared, group: Original, plan: plan,
      returned: false, late: false, misplaced: false,
    }
  }

  // The lock covers the last check through the kernel's use of the
  // descriptor. A copy may still reach the gate after the owner leaves.
  action admit(allow: Plan, ignoreReturn: bool): bool = all {
    s.phase == Prepared, not(s.returned) or ignoreReturn,
    s.plan == Exact or s.plan == allow,
    s' = { ...s, phase: Admitted },
  }
  action leave(allow: Set[Program]): bool = all {
    not(s.returned), s.phase != Admitted or allow.contains(s.program),
    s' = { ...s, returned: true },
  }
  action close = all {
    s.returned, s.group == Original, s' = { ...s, group: Closed },
  }
  action reuse = all {
    s.group == Closed, s' = { ...s, group: Reused },
  }

  // A closed number can fail creation. A reused one may work in the
  // wrong group. Record placement at creation, never from a later read.
  action spawn = all {
    s.phase == Admitted, s.group != Closed,
    s' = { ...s, phase: Created, late: s.returned,
           misplaced: s.group == Reused or s.plan == OtherNumber or s.plan == Unconfined },
  }
  action refuse = all {
    s.phase == Admitted, s' = { ...s, phase: Failed },
  }
  action step = any {
    admit(Exact, false), leave(Set()), close, reuse, spawn, refuse, s' = s,
  }
  val assigned = not(s.misplaced)
  val ordered = not(s.late)
  val intended = s.phase == Created implies s.plan == Exact
  val protected = s.phase == Admitted implies (not(s.returned) and s.group == Original)
  val safe = and { assigned, ordered, intended, protected }

  action unlockLoader = any { step, leave(Set(Loader)) }
  action unlockReader = any { step, leave(Set(Reader)) }
  action staleCopy = any { step, admit(Exact, true) }
  action switched = any { step, admit(OtherCommand, false) }
  action otherDescriptor = any { step, admit(OtherNumber, false) }
  action noPlacement = any { step, admit(Unconfined, false) }
  val noCompletedLoader = not(s.program == Loader and s.phase == Created and s.group == Reused)
  val noCompletedReader = not(s.program == Reader and s.phase == Created and s.group == Reused)
  val noFailure = not(s.phase == Failed and s.group == Closed)
}
