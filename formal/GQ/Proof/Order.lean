import GQ.Spec.Observe
import GQ.Proof.ValueOrder

/-!
`Order` and `Cut` (the query language RFC, section 2; section 4, laws 2 and 6).

* Every cut is total, over one total order: `Order` sorts by a total order
  whose ties are equal rows, so its output is a function of the bag it is
  given, not of the order the rows arrive in (`opOrder_perm`). A `Cut` over
  an unordered relation orders by the tie rule first, so `limit` without
  `order` is deterministic too (`opCut_perm`).
* Cuts are semantic: a filter does not cross a cut in general. Filtering
  before the first `k` rows are taken equals filtering after exactly when
  the kept prefix already holds `k` rows or no later row qualifies
  (`filter_cut_iff`). A filter that succeeds on every row succeeds on the
  prefix, but not the other way round (`opFilter_cut_ok`), which is why a
  conjunct that can fail keeps its place.
-/

namespace GQ

open Std

/-! ### Comparators -/

/-- A comparator read through a function keeps its laws. -/
theorem orientedCmp_on {α β : Type} (cmp : β → β → Ordering) [OrientedCmp cmp] (f : α → β) :
    OrientedCmp fun a b => cmp (f a) (f b) where
  eq_swap := OrientedCmp.eq_swap

theorem transCmp_on {α β : Type} (cmp : β → β → Ordering) [TransCmp cmp] (f : α → β) :
    TransCmp fun a b => cmp (f a) (f b) :=
  { orientedCmp_on cmp f with isLE_trans := fun h₁ h₂ => TransCmp.isLE_trans h₁ h₂ }

theorem Value.isNull_iff {a : Value} : a.isNull = true ↔ a = .null := by
  cases a with
  | atom x => cases x <;> simp [Value.isNull]
  | list _ => simp [Value.isNull]

/-- A comparison under a direction and a null placement is a total preorder,
whatever the two are. -/
instance (nullsFirst descending : Bool) : OrientedCmp (cmpPlaced nullsFirst descending) where
  eq_swap {a b} := by
    unfold cmpPlaced
    cases a.isNull <;> cases b.isNull <;> cases nullsFirst <;> cases descending <;>
      simp [Value.cmp_swap a b]

instance (nullsFirst descending : Bool) : TransCmp (cmpPlaced nullsFirst descending) where
  isLE_trans {a b c} h₁ h₂ := by
    unfold cmpPlaced at *
    cases ha : a.isNull <;> cases hb : b.isNull <;> cases hc : c.isNull <;>
      cases nullsFirst <;> cases descending <;>
      simp only [ha, hb, hc] at h₁ h₂ ⊢ <;>
      first
      | rfl
      | exact absurd h₁ (by decide)
      | exact absurd h₂ (by decide)
      | exact Value.cmp_trans h₁ h₂
      | exact Value.cmp_trans h₂ h₁

instance (key : OrderKey) : TransCmp key.cmp :=
  inferInstanceAs (TransCmp (cmpPlaced _ _))

instance cmpKeys_oriented (keys : List OrderKey) (i : Nat) : OrientedCmp (cmpKeys keys i) := by
  induction keys generalizing i with
  | nil => exact ⟨rfl⟩
  | cons key keys ih =>
    have := orientedCmp_on key.cmp fun (vs : List Value) => vs.getD i .null
    have := ih (i + 1)
    unfold cmpKeys
    infer_instance

instance cmpKeys_trans (keys : List OrderKey) (i : Nat) : TransCmp (cmpKeys keys i) := by
  induction keys generalizing i with
  | nil => exact { cmpKeys_oriented [] i with isLE_trans := fun _ _ => rfl }
  | cons key keys ih =>
    have := transCmp_on key.cmp fun (vs : List Value) => vs.getD i .null
    have := ih (i + 1)
    unfold cmpKeys
    infer_instance

instance orderCmp_trans (keys : List OrderKey) : TransCmp (orderCmp keys) := by
  have := transCmp_on (cmpKeys keys 0) fun (a : List Value × Row) => a.1
  have := transCmp_on tie fun (a : List Value × Row) => a.2
  unfold orderCmp
  infer_instance

/-- Rows that `Order` cannot separate tie under the tie rule, so they are
one row. -/
theorem orderCmp_eq {keys : List OrderKey} {a b : List Value × Row}
    (h : orderCmp keys a b = .eq) : a.2 = b.2 := by
  unfold orderCmp compareLex at h
  exact tie_eq_iff.mp (Ordering.then_eq_eq.mp h).2

/-! ### Sorting is a function of the bag -/

/-- Two permutations of one list, sorted by a total order that separates its
elements, are one list. -/
theorem mergeSort_eq_of_perm {α : Type} (cmp : α → α → Ordering) [TransCmp cmp]
    {l₁ l₂ : List α} (h : l₁.Perm l₂)
    (separates : ∀ a ∈ l₁, ∀ b ∈ l₁, cmp a b = .eq → a = b) :
    l₁.mergeSort (fun a b => (cmp a b).isLE) = l₂.mergeSort (fun a b => (cmp a b).isLE) := by
  have trans : ∀ a b c : α, (cmp a b).isLE = true → (cmp b c).isLE = true →
      (cmp a c).isLE = true := fun _ _ _ h₁ h₂ => TransCmp.isLE_trans h₁ h₂
  have total : ∀ a b : α, ((cmp a b).isLE || (cmp b a).isLE) = true := by
    intro a b
    rw [OrientedCmp.eq_swap (cmp := cmp) (a := b) (b := a)]
    cases cmp a b <;> rfl
  apply List.Perm.eq_of_pairwise (le := fun a b => (cmp a b).isLE = true)
  · intro a b ha hb hab hba
    exact separates a (List.mem_mergeSort.mp ha) b
      (h.symm.mem_iff.mp (List.mem_mergeSort.mp hb)) (OrientedCmp.isLE_antisymm hab hba)
  · exact List.pairwise_mergeSort trans total l₁
  · exact List.pairwise_mergeSort trans total l₂
  · exact (List.mergeSort_perm l₁ _).trans (h.trans (List.mergeSort_perm l₂ _).symm)

/-- A sort returns the rows it was given. -/
theorem tieSort_perm (rows : List Row) : (tieSort rows).Perm rows :=
  List.mergeSort_perm rows _

/-- The tie rule's order of a relation does not depend on the order its rows
arrive in. -/
theorem tieSort_eq_of_perm {rows₁ rows₂ : List Row} (h : rows₁.Perm rows₂) :
    tieSort rows₁ = tieSort rows₂ :=
  mergeSort_eq_of_perm tie h fun _ _ _ _ => tie_eq_iff.mp

/-! ### Order -/

private theorem zip_map_left {α β : Type} (f : α → β) (l : List α) :
    (l.map f).zip l = l.map fun a => (f a, a) := by
  induction l with
  | nil => rfl
  | cons a l ih => simp [ih]

/-- The key values `Order` sorts a row by, where every key evaluates. -/
def keyValues (key : Row → Expr → Except Error Value) (keys : List OrderKey) (row : Row) :
    List Value :=
  okOr [] (mapExcept (fun k => key row k.expr) keys)

/-- `Order`, where it answers, is the sort of its rows by their key values
then the tie rule; it answers exactly when every key evaluates on every
row. -/
theorem opOrder_ok {key : Row → Expr → Except Error Value} {keys : List OrderKey}
    {rows out : List Row} (h : opOrder key keys rows = .ok out) :
    out = ((rows.map fun row => (keyValues key keys row, row)).mergeSort
      fun a b => (orderCmp keys a b).isLE).map (·.2) := by
  unfold opOrder at h
  split at h
  · cases h
  · rename_i keyed hkeyed
    cases h
    rw [(mapExcept_ok hkeyed).2 [], zip_map_left]
    rfl

/-- `Order` returns the rows it was given: it adds none and drops none. -/
theorem opOrder_perm_input {key : Row → Expr → Except Error Value} {keys : List OrderKey}
    {rows out : List Row} (h : opOrder key keys rows = .ok out) : out.Perm rows := by
  rw [opOrder_ok h]
  have := (List.mergeSort_perm (rows.map fun row => (keyValues key keys row, row))
    (fun a b => (orderCmp keys a b).isLE)).map (·.2)
  simpa [List.map_map, Function.comp_def] using this

/-- **Every cut is total, over one total order.** `Order`'s output is a
function of the bag of its input: two inputs with the same rows, in any
order, sort to the same list. -/
theorem opOrder_perm {key : Row → Expr → Except Error Value} {keys : List OrderKey}
    {rows₁ rows₂ out₁ out₂ : List Row} (h : rows₁.Perm rows₂)
    (h₁ : opOrder key keys rows₁ = .ok out₁) (h₂ : opOrder key keys rows₂ = .ok out₂) :
    out₁ = out₂ := by
  rw [opOrder_ok h₁, opOrder_ok h₂]
  congr 1
  apply mergeSort_eq_of_perm (orderCmp keys) (h.map _)
  intro a ha b hb hab
  obtain ⟨ra, _, rfl⟩ := List.mem_map.mp ha
  obtain ⟨rb, _, rfl⟩ := List.mem_map.mp hb
  have : ra = rb := orderCmp_eq hab
  rw [this]

/-- Whether `Order` answers does not depend on the order its rows arrive
in. -/
theorem opOrder_isOk_of_perm {key : Row → Expr → Except Error Value} {keys : List OrderKey}
    {rows₁ rows₂ out₁ : List Row} (h : rows₁.Perm rows₂)
    (h₁ : opOrder key keys rows₁ = .ok out₁) : ∃ out₂, opOrder key keys rows₂ = .ok out₂ := by
  unfold opOrder at h₁ ⊢
  split at h₁
  · cases h₁
  · rename_i keyed hkeyed
    obtain ⟨keyed₂, hkeyed₂⟩ := mapExcept_isOk_iff.mpr fun row hrow =>
      (mapExcept_ok hkeyed).1 row (h.mem_iff.mpr hrow)
    exact ⟨_, by rw [hkeyed₂]⟩

/-- `Order` respects the bag observation: the same bag in, the same list
out, or a refusal each. -/
theorem opOrder_agree {key : Row → Expr → Except Error Value} {keys : List OrderKey}
    {rows₁ rows₂ : List Row} (h : rows₁.Perm rows₂) :
    Agree .list (opOrder key keys rows₁) (opOrder key keys rows₂) := by
  cases h₁ : opOrder key keys rows₁ with
  | ok out₁ =>
    obtain ⟨out₂, h₂⟩ := opOrder_isOk_of_perm h h₁
    rw [h₂]
    exact opOrder_perm h h₁ h₂
  | error e₁ =>
    cases h₂ : opOrder key keys rows₂ with
    | ok out₂ =>
      obtain ⟨out₁, h₁'⟩ := opOrder_isOk_of_perm h.symm h₂
      rw [h₁] at h₁'
      cases h₁'
    | error e₂ => trivial

/-! ### Cut -/

/-- `Cut` returns `min(k, |R|)` rows. -/
theorem opCut_length (ordered : Bool) (k : Nat) (rows : List Row) :
    (opCut ordered k rows).length = min k rows.length := by
  unfold opCut
  cases ordered <;> simp [tieSort]

/-- `limit` without `order` is deterministic: a `Cut` over an unordered
relation returns the same rows whatever order they arrive in. -/
theorem opCut_perm {rows₁ rows₂ : List Row} (k : Nat) (h : rows₁.Perm rows₂) :
    opCut false k rows₁ = opCut false k rows₂ := by
  unfold opCut
  simp [tieSort_eq_of_perm h]

/-- A `Cut` keeps a prefix of an ordered relation: the cut rows, in order,
then nothing else. -/
theorem opCut_ordered_prefix (k : Nat) (rows : List Row) :
    opCut true k rows ++ rows.drop k = rows := by
  simp [opCut]

/-- A projection crosses a cut over an ordered relation: one output row per
input row, in the same order. -/
theorem map_cut_comm {β : Type} (f : Row → β) (k : Nat) (rows : List Row) :
    (opCut true k rows).map f = (rows.map f).take k := by
  simp [opCut, List.map_take]

/-! ### A filter and a cut -/

/-- Whether a row passes a predicate: true only where the predicate is. -/
def passes (pred : Row → Except Error Value) (row : Row) : Bool :=
  (okOr Value.null (pred row)).truthy

private theorem zip_filter_map {α β : Type} (f : α → β) (p : β → Bool) (l : List α) :
    ((l.zip (l.map f)).filter (fun x => p x.2)).map (·.1) = l.filter fun a => p (f a) := by
  induction l with
  | nil => rfl
  | cons a l ih =>
    simp only [List.map_cons, List.zip_cons_cons, List.filter_cons]
    split <;> simp [ih]

/-- `Filter`, where it answers, keeps the rows that pass, in order; it
answers exactly when the predicate evaluates on every row. -/
theorem opFilter_ok {pred : Row → Except Error Value} {rows out : List Row}
    (h : opFilter pred rows = .ok out) :
    out = rows.filter (passes pred) ∧ ∀ row ∈ rows, ∃ v, pred row = .ok v := by
  unfold opFilter at h
  split at h
  · cases h
  · rename_i values hvalues
    cases h
    refine ⟨?_, (mapExcept_ok hvalues).1⟩
    rw [(mapExcept_ok hvalues).2 Value.null]
    exact zip_filter_map _ _ rows

theorem opFilter_isOk {pred : Row → Except Error Value} {rows : List Row}
    (h : ∀ row ∈ rows, ∃ v, pred row = .ok v) : ∃ out, opFilter pred rows = .ok out := by
  obtain ⟨values, hvalues⟩ := mapExcept_isOk_iff.mpr h
  exact ⟨_, by unfold opFilter; rw [hvalues]⟩

/-- A prefix with room for more rows is unchanged by a refill only when
nothing is left to refill it with. -/
private theorem take_append_eq_front {α : Type} (front back : List α) (k : Nat)
    (bound : front.length ≤ k) :
    (front ++ back).take k = front ↔ front.length = k ∨ back = [] := by
  rw [List.take_append, List.take_of_length_le bound]
  have noRoom : k - front.length = 0 ↔ front.length = k := by omega
  simp [List.take_eq_nil_iff, noRoom]

/-- **Filter against an ordered limit.** Filtering before the first `k` rows
are taken gives the same rows as filtering after exactly when the kept
prefix already holds `k` rows, or no later row passes. Otherwise the limit
refills from rows the other order never returns. -/
theorem filter_take_iff {α : Type} (p : α → Bool) (rows : List α) (k : Nat) :
    (rows.filter p).take k = (rows.take k).filter p ↔
      ((rows.take k).filter p).length = k ∨ (rows.drop k).filter p = [] := by
  have split : rows.filter p = (rows.take k).filter p ++ (rows.drop k).filter p := by
    rw [← List.filter_append, List.take_append_drop]
  rw [split]
  exact take_append_eq_front _ _ _ <|
    Nat.le_trans (List.length_filter_le _ _) (List.length_take_le _ _)

/-- A filter that answers on a whole ordered relation answers on its cut:
evaluating a predicate on fewer rows cannot make it fail. The converse does
not hold, since a row past the cut may be the one it fails on; a conjunct
that can fail therefore never moves above a cut it was written below. -/
theorem opFilter_cut_ok {pred : Row → Except Error Value} {rows kept : List Row} (k : Nat)
    (h : opFilter pred rows = .ok kept) :
    opFilter pred (opCut true k rows) = .ok ((opCut true k rows).filter (passes pred)) := by
  obtain ⟨out, hout⟩ := opFilter_isOk (rows := opCut true k rows) fun row hrow =>
    (opFilter_ok h).2 row (List.mem_of_mem_take (by simpa [opCut] using hrow))
  rw [hout, (opFilter_ok hout).1]

/-- **A filter crosses an ordered cut only under a condition.** Over an
ordered relation on which the filter answers, cutting the filtered rows
equals filtering the cut rows exactly when the cut rows that pass already
number `k`, or no row past the cut passes. -/
theorem filter_cut_iff {pred : Row → Except Error Value} {rows kept : List Row} (k : Nat)
    (h : opFilter pred rows = .ok kept) :
    opCut true k kept = (opCut true k rows).filter (passes pred) ↔
      ((opCut true k rows).filter (passes pred)).length = k
        ∨ (rows.drop k).filter (passes pred) = [] := by
  rw [(opFilter_ok h).1]
  simpa [opCut] using filter_take_iff (passes pred) rows k

end GQ
