import GQ.Spec.Eval

/-!
Observation: what it means for two evaluations to give the same answer.

A caller observes a relation one of three ways, and every law in `GQ.Proof`
names which. The three are defined here once, so no theorem carries its own
notion of sameness.

* `list`: the same rows in the same order. The observation of an ordered
  relation (`Term.ordered`).
* `bag`: the same rows with the same multiplicities, in any order. The
  observation of every other relation: a row has no identity, and an
  unordered operator promises no order.
* `set`: the same rows, multiplicity ignored. What `exists`, `distinct` and a
  semi-join observe.

Two evaluations agree when both answer rows the observation finds the same,
or both refuse. Which refusal a read reports when its rows fail in different
ways is not specified (the RFC, section 5), so agreement does not compare
codes; where a law preserves the code it says so as an equation.
-/

namespace GQ

inductive Observation where
  | list | bag | set
  deriving DecidableEq, Repr

/-- The same rows under an observation. -/
def Observation.Same {α : Type} : Observation → List α → List α → Prop
  | .list, a, b => a = b
  | .bag, a, b => a.Perm b
  | .set, a, b => ∀ r, r ∈ a ↔ r ∈ b

/-- The observation a term's rows are compared under. -/
def Term.observation (t : Term) : Observation :=
  if t.ordered then .list else .bag

/-- Two evaluations give the same answer: rows the observation finds the
same, or a refusal each. -/
def Agree {α : Type} (obs : Observation) : Except Error (List α) → Except Error (List α) → Prop
  | .ok a, .ok b => obs.Same a b
  | .error _, .error _ => True
  | _, _ => False

namespace Observation

variable {α : Type}

theorem Same.refl (obs : Observation) (a : List α) : obs.Same a a := by
  cases obs
  · rfl
  · exact List.Perm.refl a
  · intro r; exact Iff.rfl

theorem Same.symm {obs : Observation} {a b : List α} (h : obs.Same a b) : obs.Same b a := by
  cases obs
  · exact Eq.symm h
  · exact List.Perm.symm h
  · intro r; exact (h r).symm

theorem Same.trans {obs : Observation} {a b c : List α} (h₁ : obs.Same a b)
    (h₂ : obs.Same b c) : obs.Same a c := by
  cases obs
  · exact Eq.trans h₁ h₂
  · exact List.Perm.trans h₁ h₂
  · intro r; exact (h₁ r).trans (h₂ r)

/-- The same list is the same bag. -/
theorem Same.bag_of_list {a b : List α} (h : Observation.list.Same a b) :
    Observation.bag.Same a b := by
  cases h
  exact List.Perm.refl a

/-- The same bag is the same set. -/
theorem Same.set_of_bag {a b : List α} (h : Observation.bag.Same a b) :
    Observation.set.Same a b :=
  fun _ => List.Perm.mem_iff h

/-- The same bag has the same number of rows. -/
theorem Same.length_eq {a b : List α} (h : Observation.bag.Same a b) : a.length = b.length :=
  List.Perm.length_eq h

end Observation

/-! ### Deciding an observation -/

/-- Whether two lists are the same under an observation, computed. -/
def Observation.same {α : Type} [DecidableEq α] : Observation → List α → List α → Bool
  | .list, a, b => a == b
  | .bag, a, b => decide (a.Perm b)
  | .set, a, b => a.all (· ∈ b) && b.all (· ∈ a)

/-- The computed check decides the relation. -/
theorem Observation.same_iff {α : Type} [DecidableEq α] (obs : Observation) (a b : List α) :
    obs.same a b = true ↔ obs.Same a b := by
  cases obs
  · simp [Observation.same, Observation.Same]
  · simp [Observation.same, Observation.Same]
  · simp only [Observation.same, Observation.Same, Bool.and_eq_true, List.all_eq_true,
      decide_eq_true_eq]
    exact ⟨fun h r => ⟨h.1 r, h.2 r⟩, fun h => ⟨fun r => (h r).mp, fun r => (h r).mpr⟩⟩

/-- Whether two evaluations agree under an observation, computed. -/
def agrees {α : Type} [DecidableEq α] (obs : Observation) :
    Except Error (List α) → Except Error (List α) → Bool
  | .ok a, .ok b => obs.same a b
  | .error _, .error _ => true
  | _, _ => false

theorem agrees_iff {α : Type} [DecidableEq α] (obs : Observation)
    (a b : Except Error (List α)) : agrees obs a b = true ↔ Agree obs a b := by
  cases a <;> cases b <;> simp [agrees, Agree, Observation.same_iff]

namespace Agree

variable {α : Type}

theorem refl (obs : Observation) (a : Except Error (List α)) : Agree obs a a := by
  cases a
  · trivial
  · exact Observation.Same.refl obs _

theorem symm {obs : Observation} {a b : Except Error (List α)} (h : Agree obs a b) :
    Agree obs b a := by
  cases a <;> cases b <;> first | trivial | exact h.elim | exact Observation.Same.symm h

theorem trans {obs : Observation} {a b c : Except Error (List α)} (h₁ : Agree obs a b)
    (h₂ : Agree obs b c) : Agree obs a c := by
  cases a <;> cases b <;> cases c <;>
    first
    | trivial
    | exact h₁.elim
    | exact h₂.elim
    | exact Observation.Same.trans h₁ h₂

end Agree

end GQ
