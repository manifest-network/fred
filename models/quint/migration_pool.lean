module
public import Quint

quint_module "migration_pool.qnt" (main := migrationPool) (invariants := [safe])

#gen_steps

-- A request has exactly one local phase while it needs resources. In
-- particular, retiring a retained set cannot leave a second live claim.
def obligations (ws : Std.ExtTreeSet Work compare) (st : State (FieldAbstractType ws)) : Prop :=
  let s := st.s
  s.lastAdmission = Gate.Open ∧
  (∀ w ∈ s.held, w ∉ s.live ∧ w ∉ s.retained) ∧
  (∀ w ∈ s.live, w ∉ s.retained) ∧
  (∀ w : Work, w ∈ s.held ∨ w ∈ s.live ∨ w ∈ s.retained →
    w.paid = s.paidPool ∧ w.paid ∈ s.profiles ∧ w ∉ s.retired)

-- The conversion guard refers to the union. A single member of any
-- component would also belong to that union.
theorem drained {a b c : Std.ExtTreeSet Work compare}
    (empty : Quint.Set.union (Quint.Set.union a b) c = Quint.Set.ofList []) :
    ∀ w : Work, w ∉ a ∧ w ∉ b ∧ w ∉ c := by
  intro w
  have absent : w ∉ Quint.Set.union (Quint.Set.union a b) c := by
    rw [empty]
    simp
  simp at absent
  grind

theorem safe_holds : holds% safe := by
  intro ws th s reachable
  have h : obligations ws s := by
    apply reachable_induction (P := fun _ state => obligations ws state) _ _ th s reachable
    · intro _ _ _ initial
      cases initial
      simp [obligations]
    · intro _ _ _ _ ih step
      clear reachable
      cases step <;> simp [obligations, owed, FieldRepresentation.get] at *
      case convert _ empty =>
        have := drained empty
        grind
      all_goals grind
  clear reachable
  simp [obligations, safe, owed, FieldRepresentation.get, getFrom] at h ⊢
  grind
