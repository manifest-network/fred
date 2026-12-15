module
public import Quint

quint_module "cross_node_restore.qnt" (main := crossNodeRestore) (invariants := [protocolSafety])

#gen_steps

open Source Destination Decision

-- Strengthen the seven public guarantees with the information needed
-- to survive the next command. No receipt has authority on its own.
def durable (st : State (FieldAbstractType "none")) : Prop :=
  let s := st.s
  let owns := s.dest = Starting ∨ s.dest = Ready ∨ s.dest = Owned ∨ s.dest = Kept
  (s.known = Undecided ∨ s.known = s.decision) ∧
  (s.decision = Undecided → s.fenceSeen → s.source = Fenced) ∧
  (s.decision = Undecided → s.prepareSeen → s.dest = Prepared) ∧
  (s.custodySeen → owns) ∧
  (s.source = Returned ∨ s.source = Rival → s.decision = Abort) ∧
  (s.decision = Commit → (s.source = Fenced ∨ s.source = Deleted) ∧
    (s.dest = Prepared ∨ owns)) ∧
  (owns → s.decision = Commit) ∧
  (s.source = Deleted ∨ s.wrote → owns) ∧
  (s.starts ≠ 0 → s.dest = Starting ∨ s.dest = Ready ∨ s.dest = Kept) ∧
  s.starts ≤ 1

theorem durable_init {th : Theory "none"} {s} (hi : Initial th s) : durable s := by
  cases hi
  simp [durable]

theorem durable_step {th : Theory "none"} {s s'} (ih : durable s) (step : Step th s s') :
    durable s' := by
  unfold durable at ih
  cases step <;> simp [durable] at * <;> grind

theorem protocolSafety_holds : holds% protocolSafety := by
  intro fault th s reachable noFault
  subst fault
  have h : durable s :=
    reachable_induction (P := fun _ state => durable state)
      (fun _ _ _ hi => durable_init hi)
      (fun _ _ _ _ ih hs => durable_step ih hs) th s reachable
  clear reachable
  simp [durable, FieldRepresentation.get] at h ⊢
  grind
