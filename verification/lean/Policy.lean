import Model

/-! Correctness of rule expansion, decision properties and access reporting. -/
namespace Omnigraph

theorem actions_complete (a : Action) : a ∈ actions.map Prod.fst := by
  cases a <;> decide

theorem allows_iff (p : Policy) (who : Actor) (a : Action) (s t : Slot) :
    allows p who a s t ↔ ∃ g ∈ p, who ∈ g.members ∧ a = g.action ∧
      g.scope.admits (a.axis.select s t) := by
  simp [allows, List.any_eq_true, and_assoc]

private theorem valid_grant {r : Rule} {k : Kind} {a : Action}
    (hr : r.valid k) (ha : a ∈ r.actions) : r.validFor k a := by
  unfold Rule.valid at hr
  split at hr
  · simp_all
  · exact (List.all_eq_true.mp (Bool.and_eq_true_iff.mp hr).2 a ha |> Bool.and_eq_true_iff.mp).2

private theorem scope_correct {r : Rule} {k : Kind} {a : Action} (s t : Slot)
    (h : r.validFor k a) :
    (r.expand a).scope.admits (a.axis.select s t) =
      ((r.source.getD .any).admits s && (r.target.getD .any).admits t) := by
  unfold Rule.validFor at h
  unfold Rule.expand
  cases hs : r.source <;> cases ht : r.target <;> cases ha : a.axis <;>
    simp [hs, ht, ha, Axis.select, Scope.admits] at h ⊢

/-- Both directions matter. Every permit has a rule witness and every applicable
rule survives grouping, expansion and projection onto one branch slot. -/
theorem compile_correct (rules : List Rule) (k : Kind)
    (valid : ∀ r ∈ rules, r.valid k) (who : Actor) (a : Action) (s t : Slot) :
    allows (compile rules) who a s t ↔ ∃ r ∈ rules, r.grants who a s t := by
  rw [allows_iff]
  constructor
  · rintro ⟨g, hg, member, eq, admitted⟩
    obtain ⟨r, hr, mapped⟩ := List.mem_flatMap.mp hg
    obtain ⟨b, hb, rfl⟩ := List.mem_map.mp mapped
    change a = b at eq
    subst b
    rw [scope_correct s t (valid_grant (valid r hr) hb)] at admitted
    exact ⟨r, hr, member, hb, Bool.and_eq_true_iff.mp admitted⟩
  · rintro ⟨r, hr, member, ha, hs, ht⟩
    refine ⟨r.expand a, List.mem_flatMap.mpr ⟨r, hr, List.mem_map.mpr ⟨a, ha, rfl⟩⟩,
      member, rfl, ?_⟩
    rw [scope_correct s t (valid_grant (valid r hr) ha)]
    exact Bool.and_eq_true_iff.mpr ⟨hs, ht⟩

/-- A refusal has no declarative witness, even across overlapping groups.
Together with compile_correct this partitions valid requests exactly. -/
theorem deny_iff (rules : List Rule) (k : Kind)
    (valid : ∀ r ∈ rules, r.valid k) (who : Actor) (a : Action) (s t : Slot) :
    allows (compile rules) who a s t = false ↔ ∀ r ∈ rules, ¬ r.grants who a s t := by
  rw [Bool.eq_false_iff, ne_eq, compile_correct rules k valid]
  simp

/-- Every returned reason names a granting rule, and no smaller ID grants
the request. IDs are compared before any single-action expansion. -/
theorem matched_minimum {rules : List NamedRule} {who a s t id}
    (found : matched rules who a s t = some id) :
    (∃ r, (id, r) ∈ rules ∧ r.grants who a s t) ∧
    ∀ name r, (name, r) ∈ rules → r.grants who a s t → id ≤ name := by
  obtain ⟨mem, least⟩ := List.min?_eq_some_iff.mp found
  constructor
  · obtain ⟨⟨name, r⟩, hr, h⟩ := List.mem_filterMap.mp mem
    by_cases grant : r.grants who a s t
    · have eq : name = id := by simpa [grant] using h
      exact ⟨r, eq ▸ hr, grant⟩
    · simp [grant] at h
  · intro name r hr grant
    exact least name (List.mem_filterMap.mpr ⟨(name, r), hr, by simp [grant]⟩)

/-- The compiled Boolean and the independently computed diagnostic agree. -/
theorem no_match_iff_denied (rules : List NamedRule) (k : Kind)
    (valid : ∀ r ∈ rules.map Prod.snd, r.valid k) (who a s t) :
    matched rules who a s t = none ↔
      allows (compile (rules.map Prod.snd)) who a s t = false := by
  rw [deny_iff _ k valid, matched, List.min?_eq_none_iff, List.filterMap_eq_nil_iff]
  simp [List.mem_map]
  exact ⟨fun h r id => h id r, fun h id r => h r id⟩

theorem bundle_isolation (rules : List Rule) (k : Kind)
    (valid : ∀ r ∈ rules, r.valid k) {who a s t}
    (h : allows (compile rules) who a s t) : k.accepts a.resource := by
  obtain ⟨r, hr, _, ha, _⟩ := (compile_correct rules k valid who a s t).mp h
  exact (Bool.and_eq_true_iff.mp (Bool.and_eq_true_iff.mp (valid_grant (valid r hr) ha)).1).1

/-- Even an actor known through another group needs a permit for this action. -/
theorem default_deny {p : Policy} {who : Actor} {a : Action}
    (h : ∀ g ∈ p, who ∈ g.members → a ≠ g.action) (s t : Slot) :
    allows p who a s t = false := by
  apply Bool.eq_false_iff.mpr
  intro allowed
  obtain ⟨g, hg, member, eq, _⟩ := (allows_iff ..).mp allowed
  exact h g hg member eq

/-- Adding permits preserves grants at fixed branch classifications.
This fragment has no forbids. -/
theorem monotone {p q : Policy} (sub : p ⊆ q) {who a s t}
    (h : allows p who a s t) : allows q who a s t := by
  obtain ⟨g, hg, rest⟩ := (allows_iff ..).mp h
  exact (allows_iff ..).mpr ⟨g, sub hg, rest⟩

theorem order_independent {p q : Policy} (perm : p.Perm q) (who a s t) :
    allows p who a s t = allows q who a s t := by
  rw [Bool.eq_iff_iff]
  simp only [allows_iff, perm.mem_iff]

/-- Repeating an existing permit preserves the decision. The smallest
matching rule ID may change if another rule supplied that permit. -/
theorem duplicate_independent {p : Policy} {g : Permit} (present : g ∈ p) (who a s t) :
    allows (g :: p) who a s t = allows p who a s t := by
  rw [Bool.eq_iff_iff]
  exact ⟨monotone (List.cons_subset.mpr ⟨present, List.Subset.refl _⟩),
    monotone (List.subset_cons_self g p)⟩

/-- Unscoped permission is sufficient for every named request. -/
theorem unscoped_covers_named {p : Policy} {who a}
    (h : allows p who a none none) (s t : Slot) : allows p who a s t := by
  obtain ⟨g, hg, member, eq, ok⟩ := (allows_iff ..).mp h
  refine (allows_iff ..).mpr ⟨g, hg, member, eq, ?_⟩
  cases hs : g.scope <;> cases ha : a.axis <;>
    simp [hs, ha, Axis.select, Scope.admits] at ok ⊢

/-- Covering every named branch through separate grants does not confer
scope-free access (for example, to a simple branch listing). -/
theorem split_grants :
    let p : Policy := [⟨["reader"], .read, .only .protected⟩,
                       ⟨["reader"], .read, .only .unprotected⟩]
    (∀ b, allows p "reader" .read (some b) none) ∧
      allows p "reader" .read none none = false := by
  constructor
  · intro b
    cases b <;> decide
  · decide

def possible (hasProtected : Bool) (slot : Slot) : Prop :=
  ∀ b, slot = some b → b ∈ classes hasProtected

/-- The finite test is exact even for requests that name neither or both
branches. It does not ask whether a branch currently exists. -/
theorem mayAct_iff (p : Policy) (who : Actor) (hasProtected : Bool) :
    mayAct p who hasProtected ↔
    ∃ a s t, a.resource = Kind.graph ∧ possible hasProtected s ∧
      possible hasProtected t ∧ allows p who a s t := by
  simp only [mayAct, List.any_eq_true, Bool.and_eq_true, beq_iff_eq]
  constructor
  · rintro ⟨⟨a, _⟩, _, graph, b, hb, allowed⟩
    have ok : possible hasProtected (some b) := by simp [possible, hb]
    exact ⟨a, some b, some b, graph, ok, ok, allowed⟩
  · rintro ⟨a, s, t, graph, hs, ht, allowed⟩
    obtain ⟨entry, he, eq⟩ := List.mem_map.mp (actions_complete a)
    let b := (a.axis.select s t).getD .unprotected
    have hb : b ∈ classes hasProtected := by
      have fallback : Branch.unprotected ∈ classes hasProtected := by
        cases hasProtected <;> decide
      unfold b
      cases ha : a.axis <;> simp only [Axis.select]
      · cases s with
        | none => exact fallback
        | some c => exact hs c rfl
      · cases t with
        | none => exact fallback
        | some c => exact ht c rfl
      · exact fallback
    refine ⟨entry, he, ?_⟩
    simp only [eq, graph, true_and]
    refine ⟨b, hb, ?_⟩
    obtain ⟨g, hg, member, ga, ok⟩ := (allows_iff ..).mp allowed
    refine (allows_iff ..).mpr ⟨g, hg, member, ga, ?_⟩
    unfold b
    cases ha : a.axis <;> cases hg : g.scope <;>
      simp [ha, hg, Axis.select, Scope.admits] at ok ⊢
    all_goals simp [ok]

end Omnigraph
