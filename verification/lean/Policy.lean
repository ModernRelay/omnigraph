import Model

/-! Correctness of rule expansion, decision properties and access reporting. -/
namespace Omnigraph

theorem actions_complete (a : Action) : a ∈ actions.map Prod.fst := by
  cases a <;> decide

theorem allows_iff (p : Policy) (who : Actor) (a : Action) (s t : Slot) :
    allows p who a s t ↔ ∃ g ∈ p, who ∈ g.members ∧ a = g.action ∧
      g.source.admits s ∧ g.target.admits t := by
  simp [allows, List.any_eq_true, and_assoc]

/-- A permit-only policy is the union of its group and action partitions.
Any member can represent a group when evaluating just its permits. -/
theorem audit_partition (parts : List Policy) (who : Actor) (a : Action) (s t : Slot) :
    allows parts.flatten who a s t = parts.any (fun p => allows p who a s t) := by
  apply Bool.eq_iff_iff.mpr
  simp only [allows_iff, List.any_eq_true, List.mem_flatten]
  grind

theorem audit_representative (p : Policy) (who member : Actor) (a : Action) (s t : Slot)
    (same : ∀ g ∈ p, who ∈ g.members ↔ member ∈ g.members) :
    allows p who a s t = allows p member a s t := by
  apply Bool.eq_iff_iff.mpr
  rw [allows_iff, allows_iff]
  grind

private theorem valid_grant {r : Rule} {k : Kind} {a : Action}
    (hr : r.valid k) (ha : a ∈ r.actions) : r.validFor k a := by
  unfold Rule.valid at hr
  split at hr
  · simp_all
  · exact (List.all_eq_true.mp (Bool.and_eq_true_iff.mp hr).2 a ha |> Bool.and_eq_true_iff.mp).2

/-- Every action in a rule specifying both scopes supports both slots. -/
theorem combined_actions {r : Rule} {k : Kind} {a : Action}
    (valid : r.valid k) (source : r.source ≠ none) (target : r.target ≠ none)
    (member : a ∈ r.actions) : a = .branchCreate ∨ a = .branchMerge := by
  have ok := valid_grant valid member
  cases a <;> simp [Rule.validFor, source, target,
    Axis.usesSource, Axis.usesTarget, Action.axis] at ok ⊢

/-- Expansion keeps both predicates in the same permit. A source match
in one rule and a target match in another cannot authorize a request. -/
theorem compile_correct (rules : List Rule) (who : Actor) (a : Action) (s t : Slot) :
    allows (compile rules) who a s t ↔ ∃ r ∈ rules, r.grants who a s t := by
  rw [allows_iff]
  constructor
  · rintro ⟨g, hg, member, eq, source, target⟩
    obtain ⟨r, hr, mapped⟩ := List.mem_flatMap.mp hg
    obtain ⟨b, hb, rfl⟩ := List.mem_map.mp mapped
    change a = b at eq
    subst b
    exact ⟨r, hr, member, hb, source, target⟩
  · rintro ⟨r, hr, member, ha, hs, ht⟩
    exact ⟨r.expand a, List.mem_flatMap.mpr ⟨r, hr, List.mem_map.mpr ⟨a, ha, rfl⟩⟩,
      member, rfl, hs, ht⟩

/-- A refusal has no declarative witness, even across overlapping groups.
Together with compile_correct this partitions valid requests exactly. -/
theorem deny_iff (rules : List Rule) (who : Actor) (a : Action) (s t : Slot) :
    allows (compile rules) who a s t = false ↔ ∀ r ∈ rules, ¬ r.grants who a s t := by
  rw [Bool.eq_false_iff, ne_eq, compile_correct rules]
  simp

/-- Each reported rule really grants the request and none are missing. -/
theorem grantingIds_iff {α : Type} {rules : List (α × Rule)} {who a s t id} :
    id ∈ grantingIds rules who a s t ↔ ∃ r, (id, r) ∈ rules ∧ r.grants who a s t := by
  rw [grantingIds, List.mem_filterMap]
  constructor
  · rintro ⟨⟨name, r⟩, hr, h⟩
    by_cases grant : r.grants who a s t
    · have eq : name = id := by simpa [grant] using h
      exact ⟨r, eq ▸ hr, grant⟩
    · simp [grant] at h
  · rintro ⟨r, hr, grant⟩
    exact ⟨(id, r), hr, by simp [grant]⟩

/-- Every returned reason names a granting rule, and no smaller ID grants
the request. IDs are compared before any single-action expansion. -/
theorem matched_minimum {rules : List NamedRule} {who a s t id}
    (found : matched rules who a s t = some id) :
    (∃ r, (id, r) ∈ rules ∧ r.grants who a s t) ∧
    ∀ name r, (name, r) ∈ rules → r.grants who a s t → id ≤ name := by
  obtain ⟨mem, least⟩ := List.min?_eq_some_iff.mp found
  exact ⟨grantingIds_iff.mp mem, fun name r hr grant =>
    least name (grantingIds_iff.mpr ⟨r, hr, grant⟩)⟩

/-- The compiled Boolean and the independently computed diagnostic agree. -/
theorem no_match_iff_denied (rules : List NamedRule) (who a s t) :
    matched rules who a s t = none ↔
      allows (compile (rules.map Prod.snd)) who a s t = false := by
  rw [deny_iff, matched, grantingIds, List.min?_eq_none_iff, List.filterMap_eq_nil_iff]
  simp [List.mem_map]
  exact ⟨fun h r id => h id r, fun h id r => h r id⟩

theorem bundle_isolation (rules : List Rule) (k : Kind)
    (valid : ∀ r ∈ rules, r.valid k) {who a s t}
    (h : allows (compile rules) who a s t) : k.accepts a.resource := by
  obtain ⟨r, hr, _, ha, _⟩ := (compile_correct rules who a s t).mp h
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
  obtain ⟨g, hg, member, eq, hs, ht⟩ := (allows_iff ..).mp h
  refine (allows_iff ..).mpr ⟨g, hg, member, eq, ?_, ?_⟩
  · cases scope : g.source <;> simp [scope, Scope.admits] at hs ⊢
  · cases scope : g.target <;> simp [scope, Scope.admits] at ht ⊢

/-- Covering every named branch through separate grants does not confer
scope-free access (for example, to a simple branch listing). -/
theorem split_grants :
    let p : Policy := [⟨["reader"], .read, .only .protected, .any⟩,
                       ⟨["reader"], .read, .only .unprotected, .any⟩]
    (∀ b, allows p "reader" .read (some b) none) ∧
      allows p "reader" .read none none = false := by
  constructor
  · intro b
    cases b <;> decide
  · decide

def possible (hasProtected : Bool) (slot : Slot) : Prop :=
  ∀ b, slot = some b → b ∈ classes hasProtected

private theorem fill_possible {hp : Bool} {slot : Slot} (ok : possible hp slot) :
    slot.getD .unprotected ∈ classes hp := by
  cases slot with
  | none => cases hp <;> decide
  | some b => exact ok b rfl

private theorem fill_grant {scope : Scope} {slot : Slot} (ok : scope.admits slot) :
    scope.admits (some (slot.getD .unprotected)) := by
  cases slot with
  | none => cases scope <;> simp [Scope.admits] at ok ⊢
  | some _ => exact ok

/-- The finite test is exact even for requests that name neither or both
branches. Source and target classes can differ. Branch existence is separate. -/
theorem mayAct_iff (p : Policy) (who : Actor) (hasProtected : Bool) :
    mayAct p who hasProtected ↔
    ∃ a s t, a.resource = Kind.graph ∧ possible hasProtected s ∧
      possible hasProtected t ∧ allows p who a s t := by
  simp only [mayAct, List.any_eq_true, Bool.and_eq_true, beq_iff_eq]
  constructor
  · rintro ⟨⟨a, _⟩, _, graph, s, hs, t, ht, allowed⟩
    exact ⟨a, some s, some t, graph, by simp [possible, hs], by simp [possible, ht], allowed⟩
  · rintro ⟨a, s, t, graph, hs, ht, allowed⟩
    obtain ⟨entry, he, eq⟩ := List.mem_map.mp (actions_complete a)
    refine ⟨entry, he, ?_⟩
    simp only [eq, graph, true_and]
    refine ⟨_, fill_possible hs, _, fill_possible ht, ?_⟩
    obtain ⟨g, hg, member, ga, source, target⟩ := (allows_iff ..).mp allowed
    exact (allows_iff ..).mpr ⟨g, hg, member, ga, fill_grant source, fill_grant target⟩

end Omnigraph
