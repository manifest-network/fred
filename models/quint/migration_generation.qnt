// ENG-2308. A successful A -> B move followed by B -> A can reuse A's
// physical slot. Any earlier retirement command may still be delivered.
// Each move abstracts the entire successful handoff through custody on B
// or A. A slot contains generation zero only after exact retirement.
//
// The bound is a TLC parameter. The Lean claim quantifies over all bounds.
module migrationGeneration {
  const limit: int
  var generation: int
  var slotA: int
  var slotB: int
  var retireA: Set[int]
  var retireB: Set[int]

  action init = all {
    generation' = 1, slotA' = 1, slotB' = 0,
    retireA' = Set(), retireB' = Set(),
  }

  action moveToB = all {
    generation < limit, slotA == generation, slotB == 0,
    generation' = generation + 1, slotB' = generation + 1, slotA' = slotA,
    retireA' = retireA.union(Set(generation)), retireB' = retireB,
  }
  action moveToA = all {
    generation < limit, slotB == generation, slotA == 0,
    generation' = generation + 1, slotA' = generation + 1, slotB' = slotB,
    retireB' = retireB.union(Set(generation)), retireA' = retireA,
  }

  // Records are retained for replay. The local check and admission of
  // deletion must be serialized against reassignment of the slot.
  action cleanupA = {
    nondet old = retireA.oneOf()
    all {
      slotA == old,
      slotA' = 0, slotB' = slotB, generation' = generation,
      retireA' = retireA, retireB' = retireB,
    }
  }
  action cleanupB = {
    nondet old = retireB.oneOf()
    all {
      slotB == old,
      slotB' = 0, slotA' = slotA, generation' = generation,
      retireA' = retireA, retireB' = retireB,
    }
  }
  action idle = all {
    slotA' = slotA, slotB' = slotB, generation' = generation,
    retireA' = retireA, retireB' = retireB,
  }
  action step = any { moveToB, moveToA, cleanupA, cleanupB, idle }
  val latest = (slotA == generation) != (slotB == generation)
}

module roundTrip {
  import migrationGeneration(limit = 4).*

  val neverBack = not(generation == 3 and slotA == 3 and slotB == 0)

  // Mutant. An authentic old command is treated as authority over the slot
  // itself. The original copy is gone, and the returning data now lives there.
  action bySlot = any {
    step,
    all {
      retireA != Set(), slotA' = 0, slotB' = slotB, generation' = generation,
      retireA' = retireA, retireB' = retireB,
    },
  }
}
