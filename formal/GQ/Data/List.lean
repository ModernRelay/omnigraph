/-!
List helpers the specification is written with, each with the lemmas the
theorems read. Lean core carries permutations, sorting and `Pairwise`; what is
here is the rest: a duplicate-free listing, and `Except`-valued traversals
characterized by the pure function they compute.
-/

namespace GQ

/-- The elements of `l`, each once, in order of first occurrence. -/
def distinct {α : Type} [DecidableEq α] : List α → List α
  | [] => []
  | a :: l => a :: (distinct l).filter (· ≠ a)

section distinct

variable {α : Type} [DecidableEq α]

@[simp] theorem distinct_nil : distinct ([] : List α) = [] := rfl

theorem mem_distinct {a : α} {l : List α} : a ∈ distinct l ↔ a ∈ l := by
  induction l with
  | nil => simp [distinct]
  | cons b l ih =>
    by_cases h : a = b
    · simp [distinct, h]
    · simp [distinct, h, ih]

theorem nodup_distinct (l : List α) : (distinct l).Nodup := by
  induction l with
  | nil => simp [distinct]
  | cons a l ih =>
    simp only [distinct, List.nodup_cons, List.mem_filter, ne_eq, not_true_eq_false,
      decide_false, Bool.false_eq_true, and_false, not_false_eq_true, true_and]
    exact ih.sublist List.filter_sublist

theorem length_distinct_le (l : List α) : (distinct l).length ≤ l.length := by
  induction l with
  | nil => simp [distinct]
  | cons a l ih =>
    simp only [distinct, List.length_cons]
    exact Nat.succ_le_succ (Nat.le_trans (List.length_filter_le _ _) ih)

/-- A list with no duplicate is its own distinct listing. -/
theorem distinct_of_nodup {l : List α} (h : l.Nodup) : distinct l = l := by
  induction l with
  | nil => rfl
  | cons a l ih =>
    rw [List.nodup_cons] at h
    simp only [distinct, ih h.2, List.cons.injEq, true_and]
    exact List.filter_eq_self.mpr fun b hb => by
      have : b ≠ a := fun hab => h.1 (hab ▸ hb)
      simpa using this

/-- Two listings of one set are the same bag once each is made distinct. -/
theorem distinct_perm_of_mem_iff {l₁ l₂ : List α} (h : ∀ a, a ∈ l₁ ↔ a ∈ l₂) :
    (distinct l₁).Perm (distinct l₂) :=
  (List.perm_ext_iff_of_nodup (nodup_distinct l₁) (nodup_distinct l₂)).mpr fun a => by
    rw [mem_distinct, mem_distinct]
    exact h a

theorem count_distinct (a : α) (l : List α) :
    (distinct l).count a = if a ∈ l then 1 else 0 := by
  rw [(nodup_distinct l).count]
  simp only [mem_distinct]

end distinct

/-- `flatMap` over functions that agree on the list's elements. -/
theorem flatMap_congr {α β : Type} {l : List α} {f g : α → List β} (h : ∀ a ∈ l, f a = g a) :
    l.flatMap f = l.flatMap g := by
  induction l with
  | nil => rfl
  | cons a l ih =>
    rw [List.flatMap_cons, List.flatMap_cons, h a List.mem_cons_self,
      ih fun b hb => h b (List.mem_cons_of_mem a hb)]

/-- A sum of terms each no larger is no larger. -/
theorem sum_map_le {α : Type} {l : List α} {f g : α → Nat} (h : ∀ a ∈ l, f a ≤ g a) :
    (l.map f).sum ≤ (l.map g).sum := by
  induction l with
  | nil => exact Nat.le_refl _
  | cons a l ih =>
    simp only [List.map_cons, List.sum_cons]
    exact Nat.add_le_add (h a List.mem_cons_self) (ih fun b hb => h b (List.mem_cons_of_mem a hb))

/-- `l.mapM f` in `Except`: every element in order, the first error returned. -/
def mapExcept {ε α β : Type} (f : α → Except ε β) : List α → Except ε (List β)
  | [] => .ok []
  | a :: l =>
    match f a with
    | .error e => .error e
    | .ok b =>
      match mapExcept f l with
      | .error e => .error e
      | .ok bs => .ok (b :: bs)

section mapExcept

variable {ε α β : Type}

/-- The value of an `Except`, the default where it failed. -/
def okOr (d : β) : Except ε β → β
  | .ok b => b
  | .error _ => d

theorem mapExcept_ok {f : α → Except ε β} {l : List α} {out : List β}
    (h : mapExcept f l = .ok out) :
    (∀ a ∈ l, ∃ b, f a = .ok b) ∧ ∀ d, out = l.map fun a => okOr d (f a) := by
  induction l generalizing out with
  | nil =>
    simp only [mapExcept, Except.ok.injEq] at h
    subst h
    simp
  | cons a l ih =>
    simp only [mapExcept] at h
    split at h
    · cases h
    · rename_i b hb
      split at h
      · cases h
      · rename_i bs hbs
        simp only [Except.ok.injEq] at h
        subst h
        obtain ⟨hall, hmap⟩ := ih hbs
        refine ⟨?_, fun d => ?_⟩
        · intro x hx
          rcases List.mem_cons.mp hx with rfl | hx
          · exact ⟨b, hb⟩
          · exact hall x hx
        · rw [List.map_cons, hb, ← hmap d]
          rfl

theorem mapExcept_length {f : α → Except ε β} {l : List α} {out : List β}
    (h : mapExcept f l = .ok out) : out.length = l.length := by
  induction l generalizing out with
  | nil =>
    simp only [mapExcept, Except.ok.injEq] at h
    subst h
    rfl
  | cons a l ih =>
    simp only [mapExcept] at h
    split at h
    · cases h
    · split at h
      · cases h
      · rename_i bs hbs
        simp only [Except.ok.injEq] at h
        subst h
        simp [ih hbs]

/-- A traversal succeeds exactly when every element does. -/
theorem mapExcept_isOk_iff {f : α → Except ε β} {l : List α} :
    (∃ out, mapExcept f l = .ok out) ↔ ∀ a ∈ l, ∃ b, f a = .ok b := by
  induction l with
  | nil => simp [mapExcept]
  | cons a l ih =>
    constructor
    · rintro ⟨out, h⟩
      exact (mapExcept_ok h).1
    · intro h
      obtain ⟨b, hb⟩ := h a List.mem_cons_self
      obtain ⟨bs, hbs⟩ := ih.mpr fun x hx => h x (List.mem_cons_of_mem a hx)
      exact ⟨b :: bs, by simp [mapExcept, hb, hbs]⟩

end mapExcept

end GQ
