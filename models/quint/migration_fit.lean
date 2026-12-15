module
public import Quint

quint_module "migration_fit.qnt" (main := migrationFit) (invariants := [allFit])

#gen_steps

-- A check is useful even before seal. Every member of the partial set has
-- passed, and the only seal consumes the entire nonempty set.
structure Progress (vs : Std.ExtTreeSet Volume compare) (s : State (FieldAbstractType vs)) : Prop where
  valid : ∀ v ∈ s.checked, fits v
  complete : s.sealed → vs ≠ Quint.Set.ofList [] ∧ s.checked = vs

theorem allFit_holds : holds% allFit := by
  intro vs th s reachable
  have h : Progress vs s := by
    apply reachable_induction (P := fun _ state => Progress vs state) _ _ th s reachable
    · intro _ _ _ initial
      cases initial
      constructor <;> grind
    · intro _ _ _ _ previous step
      rcases previous with ⟨valid, complete⟩
      cases step <;> constructor <;> grind
  intro sealed
  obtain ⟨nonempty, allChecked⟩ := h.complete sealed
  exact ⟨nonempty, allChecked ▸ h.valid⟩
