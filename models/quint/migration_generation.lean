module
public import Quint

quint_module "migration_generation.qnt" (main := migrationGeneration) (invariants := [latest])

#gen_steps

-- A receipt is about an older generation, including after a round trip.
-- Empty slots have generation zero and can never be the newest copy.
structure Preserved (bound : Int) (s : State (FieldAbstractType bound)) : Prop where
  positive : s.generation > 0
  left : ∀ i ∈ s.retireA, i < s.generation
  right : ∀ i ∈ s.retireB, i < s.generation
  owner : decide (s.slotA = s.generation) ≠ decide (s.slotB = s.generation)

theorem latest_holds : holds% latest := by
  intro bound th s reachable
  have h : Preserved bound s := by
    apply reachable_induction (P := fun _ state => Preserved bound state) _ _ th s reachable
    · intro _ _ _ initial
      cases initial
      constructor <;> grind
    · intro _ _ _ _ previous step
      rcases previous with ⟨positive, left, right, owner⟩
      cases step <;> constructor <;> grind
  exact h.owner
