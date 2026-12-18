import GQ.Spec.Eval

/-!
The fixed value order is a total order (the query language RFC, section 2, "Values";
section 4, law 6: every cut is total, over one total order).

`Value.cmp` compares injective keys in a product of ordered types, so its
laws are the product's: it is reflexive, antisymmetric up to equality, and
transitive, and null follows every value. The tie rule is the same
construction over a row, so two rows tie only when they are one row.
-/

namespace GQ

open Std

instance : OrientedCmp Value.cmp where
  eq_swap := OrientedCmp.eq_swap (cmp := compare)

instance : TransCmp Value.cmp where
  isLE_trans h₁ h₂ := TransCmp.isLE_trans (cmp := compare) h₁ h₂

instance : LawfulEqCmp Value.cmp where
  eq_of_compare h := Value.key_injective (LawfulEqCmp.eq_of_compare (cmp := compare) h)

/-- A value is not before itself. -/
theorem Value.cmp_self (a : Value) : Value.cmp a a = .eq :=
  ReflCmp.compare_self

/-- Two values at one place in the order are one value: the order is the
identity `Group`, `distinct` and the tie rule read. -/
theorem Value.cmp_eq_iff {a b : Value} : Value.cmp a b = .eq ↔ a = b :=
  LawfulEqCmp.compare_eq_iff_eq

/-- Reversing the operands reverses the answer. -/
theorem Value.cmp_swap (a b : Value) : Value.cmp b a = (Value.cmp a b).swap :=
  OrientedCmp.eq_swap

theorem Value.cmp_trans {a b c : Value} (h₁ : (Value.cmp a b).isLE)
    (h₂ : (Value.cmp b c).isLE) : (Value.cmp a c).isLE :=
  TransCmp.isLE_trans h₁ h₂

/-- Any two values are ordered one way or the other. -/
theorem Value.cmp_total (a b : Value) : (Value.cmp a b).isLE ∨ (Value.cmp b a).isLE := by
  rw [Value.cmp_swap a b]
  cases Value.cmp a b <;> simp

/-- Null follows every value (section 2: "ascending with null after every
value"). -/
theorem Value.null_last (a : Value) : (Value.cmp a .null).isLE := by
  by_cases h : a = .null
  · rw [h, Value.cmp_self]
    rfl
  · cases a with
    | atom x =>
      cases x <;>
        first
        | exact absurd rfl h
        | simp [Value.cmp, Value.key, Atom.key, compare, compareLex, compareOn,
            compareOfLessAndEq]
    | list items =>
      simp [Value.cmp, Value.key, Atom.key, compare, compareLex, compareOn, compareOfLessAndEq]

/-- Only null is at null's place. -/
theorem Value.null_last_strict {a : Value} (h : a ≠ .null) : Value.cmp a .null = .lt := by
  have hle := Value.null_last a
  cases hcmp : Value.cmp a .null
  · rfl
  · exact absurd (Value.cmp_eq_iff.mp hcmp) h
  · rw [hcmp] at hle
    cases hle

/-! ### The tie rule -/

instance : OrientedCmp tie where
  eq_swap := OrientedCmp.eq_swap (cmp := compare)

instance : TransCmp tie where
  isLE_trans h₁ h₂ := TransCmp.isLE_trans (cmp := compare) h₁ h₂

/-- A row is its names beside its values. -/
private theorem row_ext {a b : Row} (hn : a.names = b.names) (hv : a.values = b.values) :
    a = b := by
  induction a generalizing b with
  | nil =>
    cases b with
    | nil => rfl
    | cons _ _ => simp [Row.names] at hn
  | cons x xs ih =>
    cases b with
    | nil => simp [Row.names] at hn
    | cons y ys =>
      simp only [Row.names, Row.values, List.map_cons, List.cons.injEq] at hn hv
      have : x = y := Prod.ext hn.1 hv.1
      rw [this, ih hn.2 hv.2]

/-- Rows that tie are equal in every column (section 2, `Order`): "rows that
still tie are equal in every column and a bag cannot tell them apart". -/
theorem tie_eq_iff {a b : Row} : tie a b = .eq ↔ a = b := by
  constructor
  · intro h
    have key : tieKey a = tieKey b := LawfulEqCmp.eq_of_compare (cmp := compare) h
    simp only [tieKey, Prod.mk.injEq] at key
    exact row_ext key.2.2
      (List.map_inj_right (fun _ _ => Value.key_injective) |>.mp key.2.1)
  · rintro rfl
    exact ReflCmp.compare_self (cmp := compare)

instance : LawfulEqCmp tie where
  eq_of_compare := tie_eq_iff.mp

end GQ
