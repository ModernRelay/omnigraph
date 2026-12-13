import Temporal

/-! Effective permission changes (E6). Both policies are resolved. A branch
name is evaluated in both policies, even when its class changes.
The fork analysis takes the recorded origin of a known live branch. -/
namespace Omnigraph.Transitions
open Temporal

/-- For a fixed action, the original rule and group identify a grant. -/
abbrev Key := String × String

structure Bundle where
  rules : List (Key × Rule)
  protectedNames : List String

def Bundle.view (b : Bundle) : View :=
  ⟨compile (b.rules.map Prod.snd), b.protectedNames⟩

/-- A comparison based on the original granting rules agrees with the
effective decision even when several groups permit the same request. -/
theorem support_decision (b : Bundle) (who : Actor) (a : Action) (s t : Slot) :
    (!(grantingIds b.rules who a s t).isEmpty) = allows b.view.grants who a s t := by
  rw [Bool.eq_iff_iff, Bool.not_eq_true', Bool.eq_false_iff, ne_eq, List.isEmpty_iff,
    List.eq_nil_iff_forall_not_mem, Bundle.view, compile_correct]
  simp only [grantingIds_iff, List.mem_map]
  grind

/-- An absent slot is separate from a name unprotected in both policies. -/
abbrev Class := Option (Branch × Branch)

def classifyName (old new : Bundle) (name : Option String) : Class :=
  name.map fun n => (classify old.protectedNames n, classify new.protectedNames n)

def classes (old new : Bundle) : List Class :=
  (none :: some (.unprotected, .unprotected) ::
    (old.protectedNames ++ new.protectedNames).map
      (fun name => classifyName old new (some name))).eraseDups

/-- Only slots used by the action need to vary in the comparison. -/
def slots (old new : Bundle) (used : Bool) : List Class :=
  if used then Transitions.classes old new else [none]

/-- Every named slot has one class determined by the two policies. Names
outside both lists share the unprotected pair. -/
theorem exhaustive (old new : Bundle) (slot : Option String) :
    classifyName old new slot ∈ classes old new := by
  apply List.mem_eraseDups.mpr
  cases slot with
  | none => exact .head _
  | some n =>
    by_cases present : n ∈ old.protectedNames ++ new.protectedNames
    · exact .tail _ (.tail _ (List.mem_map.mpr ⟨n, present, rfl⟩))
    · simp only [List.mem_append, not_or] at present
      simp [classifyName, classify, present.1, present.2]

inductive Change where
  | gained | lost | retained
  deriving DecidableEq

def permission (old new : Bundle) (who : Actor) (a : Action) (s t : Class) :
    Option Change :=
  let prior := grantingIds old.rules who a (s.map Prod.fst) (t.map Prod.fst)
  let next := grantingIds new.rules who a (s.map Prod.snd) (t.map Prod.snd)
  match !prior.isEmpty, !next.isEmpty with
  | false, true => some .gained
  | true, false => some .lost
  | true, true => if prior.any (fun key => !next.contains key) then some .retained else none
  | false, false => none

/-- Compare concrete requests against the corresponding class pair. A
surviving grant is reported only when at least one old reason was removed. -/
theorem permission_iff (old new : Bundle) (who : Actor) (a : Action) (src dst : Option String) :
    let result := permission old new who a (classifyName old new src) (classifyName old new dst)
    let s := fun (v : Bundle) => src.map (classify v.protectedNames)
    let t := fun (v : Bundle) => dst.map (classify v.protectedNames)
    let ok := fun v => allows v.view.grants who a (s v) (t v)
    let grants := fun v => grantingIds v.rules who a (s v) (t v)
    (result = some .gained ↔ ok old = false ∧ ok new) ∧
    (result = some .lost ↔ ok old ∧ ok new = false) ∧
    (result = some .retained ↔ ok old ∧ ok new ∧ ∃ k ∈ grants old, k ∉ grants new) := by
  have before (n : Option String) : (classifyName old new n).map Prod.fst =
      n.map (classify old.protectedNames) := by cases n <;> rfl
  have after (n : Option String) : (classifyName old new n).map Prod.snd =
      n.map (classify new.protectedNames) := by cases n <;> rfl
  simp only [permission, before, after, support_decision]
  cases allows old.view.grants who a (src.map (classify old.protectedNames))
    (dst.map (classify old.protectedNames)) <;>
    cases allows new.view.grants who a (src.map (classify new.protectedNames))
      (dst.map (classify new.protectedNames)) <;>
    simp [List.any_eq_true] <;> split <;> simp_all

theorem overlapping_groups :
    let rule := { members := ["member"], actions := [.read] : Rule }
    let old : Bundle := ⟨[(("a", "first"), rule), (("b", "second"), rule)], []⟩
    let new : Bundle := ⟨[(("b", "second"), rule)], []⟩
    let branch := classifyName old new (some "scratch")
    permission old new "member" .read branch none = some .retained ∧
      new.view.visible "member" "scratch" := by decide

/-- Existing transfers can have effects beyond the creation permission.
A publication on the fork may have changed its head since startCommit. -/
structure Fork where
  name : String
  birth : Nat
  origin : String
  startCommit : Nat

def Fork.canCreate (f : Fork) (v : View) (who : Actor) : Bool :=
  transfer v.grants who
    ⟨.create, classify v.protectedNames f.origin, classify v.protectedNames f.name⟩

inductive ForkChange where
  | exposed | retained
  deriving DecidableEq

def Fork.change (f : Fork) (old new : View) (who : Actor) : Option ForkChange :=
  if !new.visible who f.name then none
  else if !old.visible who f.name then
    if !new.visible who f.origin then some .exposed else none
  else if (f.canCreate old who && !f.canCreate new who) ||
      (old.visible who f.origin && !new.visible who f.origin) then some .retained
  else none

/-- Resolve a particular recorded fork, never a replacement using its name. -/
def observe (s : State) (new : View) (who : Actor) (f : Fork) : Option ForkChange :=
  if (s.tips f.name).map Tip.birth == some f.birth then f.change s.view new who else none

theorem fork_iff (s : State) (new : View) (who : Actor) (f : Fork) :
    let live := (s.tips f.name).map Tip.birth = some f.birth
    (observe s new who f = some .exposed ↔ live ∧ s.view.visible who f.name = false ∧
      new.visible who f.name ∧ new.visible who f.origin = false) ∧
    (observe s new who f = some .retained ↔ live ∧ s.view.visible who f.name ∧
      new.visible who f.name ∧ ((f.canCreate s.view who ∧ f.canCreate new who = false) ∨
        (s.view.visible who f.origin ∧ new.visible who f.origin = false))) := by
  simp only [observe, Fork.change, beq_iff_eq, Bool.not_eq_true', Bool.and_eq_true, Bool.or_eq_true]
  split <;> simp_all <;> split <;> simp_all <;> grind

theorem stale_fork {s : State} {f : Fork} {live : Tip}
    (head : s.tips f.name = some live) (different : live.birth ≠ f.birth)
    (v : View) (who : Actor) : observe s v who f = none := by
  simp [observe, head, different]

/-- If the fork still points at the start commit, either observation
means the caller can query or export that exact inherited snapshot. -/
theorem visible_snapshot {s : State} {v : View} {who : Actor} {f : Fork} {change}
    (unchanged : s.tips f.name = some ⟨f.birth, f.startCommit⟩)
    (hit : observe s v who f = some change) :
    let after := step s (.install v)
    after.query who f.name = some f.startCommit ∨
      after.exportRows who f.name = some f.startCommit := by
  have head : (step s (.install v)).heads f.name = some f.startCommit := by
    simp [step, State.heads, unchanged]
  apply (observable_iff head who).mp
  cases change with
  | exposed => exact ((fork_iff ..).1.mp hit).2.2.1
  | retained => exact ((fork_iff ..).2.mp hit).2.2.1

end Omnigraph.Transitions
