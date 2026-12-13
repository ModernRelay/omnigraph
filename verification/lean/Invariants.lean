import Transitions

/-! Optional deployment invariants. Compare matching resources after
authorization, counting an absent policy as an empty bundle. Cluster
invariants apply to each graph, even when the graph itself did not change. -/
namespace Omnigraph.Invariants
open Transitions

inductive Constraint where
  | noIndirectReads | noNewGraphPermissions | noNewClusterPermissions
  deriving DecidableEq

def noIndirectReads (b : Bundle) : Bool :=
  let p := b.view.grants
  checkCaller p (seesRows p)
    (advisoryDomain (!b.protectedNames.isEmpty) (b.protectedNames.any (· != "main")))

/-- The static constraint requires exactly the existing caller guarantee. -/
theorem noIndirectReads_iff (b : Bundle) :
    noIndirectReads b ↔ ∀ who e,
      feasible (!b.protectedNames.isEmpty) (b.protectedNames.any (· != "main")) e →
      transfer b.view.grants who e →
      seesRows b.view.grants who e.target → seesRows b.view.grants who e.source := by
  rw [noIndirectReads, ← no_witness_iff, advisory_exact]
  cases b.protectedNames <;> simp

/-- Compare every supported cell. Cluster scope includes graph_list. -/
def noGains (old new : Bundle) (k : Kind) : Bool :=
  (participants new.view.grants).all fun who =>
    actions.all fun (a, _) =>
      !k.accepts a.resource ||
        (slots old new a.axis.usesSource).all fun s =>
          (slots old new a.axis.usesTarget).all fun t =>
            permission old new who a s t != some .gained

private theorem not_gained (old new : Bundle) (who : Actor) (a : Action) (s t : Class) :
    permission old new who a s t ≠ some .gained ↔
      (allows new.view.grants who a (s.map Prod.snd) (t.map Prod.snd) →
       allows old.view.grants who a (s.map Prod.fst) (t.map Prod.fst)) := by
  simp only [permission, support_decision]
  split <;> simp_all <;> split <;> simp

/-- The no-gain check admits exactly unchanged and narrowing permissions.
An existing grant can change rule or group without widening access. -/
theorem noGains_iff (old new : Bundle) (k : Kind) :
    noGains old new k ↔ ∀ who a, k.accepts a.resource →
      ∀ s ∈ slots old new a.axis.usesSource, ∀ t ∈ slots old new a.axis.usesTarget,
        allows new.view.grants who a (s.map Prod.snd) (t.map Prod.snd) →
        allows old.view.grants who a (s.map Prod.fst) (t.map Prod.fst) := by
  simp only [noGains, List.all_eq_true, Bool.or_eq_true, Bool.not_eq_true',
    bne_iff_ne, not_gained]
  constructor
  · intro all who a used s hs t ht now
    obtain ⟨⟨_, name⟩, mem, rfl⟩ := List.mem_map.mp (actions_complete a)
    exact (all who (allows_participant now) (_, name) mem).resolve_left (by simp [used])
      s hs t ht now
  · intro narrow who _ entry _
    by_cases used : k.accepts entry.1.resource
    · exact .inr (narrow who _ used)
    · exact .inl (by simpa using used)

theorem unchanged (b : Bundle) (k : Kind) : noGains b b k := by
  have same (used : Bool) (c : Class) (h : c ∈ slots b b used) :
      c.map Prod.fst = c.map Prod.snd := by
    cases used <;> simp [slots, Transitions.classes, classifyName] at h
    · subst c; rfl
    · rcases h with rfl | rfl | ⟨name, _, rfl⟩ <;> rfl
  apply (noGains_iff ..).mpr
  intro who a _ s hs t ht
  rw [same _ _ hs, same _ _ ht]
  exact id

def failed (old new : Bundle) (k : Kind) (bootstrap : Bool) : Constraint → Bool
  | .noIndirectReads => k == .graph && !noIndirectReads new
  | .noNewGraphPermissions => !bootstrap && k == .graph && !noGains old new .graph
  | .noNewClusterPermissions => !bootstrap && k == .cluster && !noGains old new .cluster

def violations (old new : Bundle) (applied proposed : List Constraint)
    (k : Kind) (bootstrap : Bool) : List Constraint :=
  [Constraint.noIndirectReads, .noNewGraphPermissions, .noNewClusterPermissions].filter fun c =>
    (applied.contains c || proposed.contains c) && failed old new k bootstrap c

theorem violations_iff {old new applied proposed k bootstrap c} :
    c ∈ violations old new applied proposed k bootstrap ↔
      (c ∈ applied ∨ c ∈ proposed) ∧ failed old new k bootstrap c := by
  cases c <;> simp [violations]

/-- Removing an invariant cannot bypass it in that deployment. -/
theorem removal {old new applied proposed k c} (active : c ∈ applied) :
    c ∈ violations old new applied proposed k false ↔ failed old new k false c := by
  simp [violations_iff, active]

/-- Bootstrap creates the initial permission baseline. It must still
satisfy any enabled static constraint on the candidate. -/
theorem bootstrap_iff {old new proposed k c} :
    c ∈ violations old new [] proposed k true ↔
      c = .noIndirectReads ∧ c ∈ proposed ∧ k = .graph ∧ noIndirectReads new = false := by
  cases c <;> simp [violations_iff, failed]

/-- Losses or changed reasons alone never violate a permission constraint.
An unchanged graph must still pass any required static check. -/
theorem narrowing {old new k} (safe : k = .graph → noIndirectReads new)
    (narrow : noGains old new k) (applied proposed : List Constraint) :
    violations old new applied proposed k false = [] := by
  rw [List.eq_nil_iff_forall_not_mem]
  intro c
  cases k <;> cases c <;> simp_all [violations_iff, failed]

def aliceRead : Rule :=
  { members := ["alice"], actions := [.read], source := some (.only .unprotected) }

def split : Bundle := ⟨[
  (("see", "readers"), aliceRead),
  (("copy", "creators"),
    { members := ["alice"], actions := [.branchCreate], target := some (.only .unprotected) })], ["main"]⟩

/-- Alice's two grants are in separate groups. Even at bootstrap the
combined policy violates the static constraint. -/
theorem split_rejected :
    ("alice", fromMain .create) ∈ Omnigraph.violations split.view.grants
      (seesRows split.view.grants) (advisoryDomain true false) ∧
    violations ⟨[], []⟩ split [] [.noIndirectReads] .graph true = [.noIndirectReads] := by
  constructor
  · exact violation_iff.mpr (by decide)
  · decide

end Omnigraph.Invariants
