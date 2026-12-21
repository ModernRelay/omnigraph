import Operations

/-! New admissions after an acknowledged policy change (E6). Policy installation,
publication and retirement are successful external events. The caller's own
fork uses the same admission check as the fixed-policy model. -/
namespace Omnigraph.Temporal

structure View where
  grants : Policy
  protectedNames : List String

def View.visible (v : View) (who : Actor) (name : String) : Bool :=
  seesRows v.grants who (classify v.protectedNames name)

/-- Distinguish two lifetimes of the same name, even at the same commit.
The serial is a logical birth order, independent of the protection list. -/
structure Tip where
  birth : Nat
  commit : Nat
  deriving DecidableEq

structure State where
  view : View
  tips : String → Option Tip
  next : Nat

def start (v : View) : State :=
  ⟨v, fun n => (initial n).map (Tip.mk 0), 1⟩

def State.heads (s : State) : Heads := fun n => (s.tips n).map Tip.commit

def State.query (s : State) (who : Actor) : Heads :=
  queryHead s.view.grants s.view.protectedNames who s.heads

def State.exportRows (s : State) (who : Actor) (name : String) : Option Nat :=
  if allows s.view.grants who .exportData (some (classify s.view.protectedNames name)) none
  then s.heads name else none

private def State.inheritHead (s : State) (dst : String) (commit : Nat) : State :=
  { s with
    next := s.next + 1
    tips := fun n => if n == dst then some ⟨s.next, commit⟩ else s.tips n }

def State.create (s : State) (who : Actor) (src dst : String) : Option State := do
  let after ← fork (transfer s.view.grants) s.view.protectedNames who s.heads src dst
  let commit ← after dst
  return s.inheritHead dst commit

inductive Event where
  | install (view : View)
  | publish (name : String) (commit : Nat)
  | retire (name : String)
  | create (who : Actor) (src dst : String)

def step (s : State) : Event → State
  | .install v => { s with view := v }
  | .publish name id => { s with tips := fun n =>
      if n == name then (s.tips n).map fun tip => { tip with commit := id } else s.tips n }
  | .retire name => { s with tips := fun n => if n == name then none else s.tips n }
  | .create who src dst => (s.create who src dst).getD s

def run (s : State) (events : List Event) : State := events.foldl step s

/-- A policy may change any grants, memberships or protected names. Only
a publication, deletion or creation at this very name is excluded. -/
def Event.leaves (name : String) : Event → Prop
  | .install _ => True
  | .publish n _ | .retire n | .create _ _ n => name ≠ n

private theorem creation {s t : State} {who src dst} (ok : s.create who src dst = some t) :
    dst ≠ "main" ∧
    transfer s.view.grants who
      ⟨.create, classify s.view.protectedNames src, classify s.view.protectedNames dst⟩ ∧
    ∃ id, s.heads src = some id ∧ t = s.inheritHead dst id := by
  unfold State.create fork at ok
  split at ok
  · rename_i h
    simp only [Bool.and_eq_true, bne_iff_ne] at h
    obtain ⟨id, head⟩ := Option.isSome_iff_exists.mp h.1.1.1
    exact ⟨h.1.2, h.2, id, head, by simpa [head] using ok.symm⟩
  · contradiction

theorem revoked_create {s : State} {who src dst}
    (denied : allows s.view.grants who .branchCreate
      (some (classify s.view.protectedNames src))
      (some (classify s.view.protectedNames dst)) = false) :
    s.create who src dst = none ∧ step s (.create who src dst) = s := by
  cases h : s.create who src dst with
  | none => simp [step, h]
  | some t =>
    have grant := (creation h).2.1
    exact absurd grant (by simpa [transfer] using denied)

private theorem unchanged {s : State} {name : String} {e : Event} (away : e.leaves name) :
    (step s e).tips name = s.tips name := by
  cases e with
  | install => rfl
  | publish | retire => simp [step, show name ≠ _ from away]
  | create who src dst =>
    cases h : s.create who src dst with
    | none => simp [step, h]
    | some t =>
      obtain ⟨_, _, _, _, rfl⟩ := creation h
      simp [step, h, State.inheritHead, show name ≠ dst from away]

theorem retained {name : String} (s : State) (events : List Event)
    (away : ∀ e ∈ events, e.leaves name) : (run s events).tips name = s.tips name := by
  induction events generalizing s with
  | nil => rfl
  | cons e es ih =>
    rw [show run s (e :: es) = run (step s e) es from rfl,
      ih _ (fun a h => away a (by simp [h])), unchanged (away e (by simp))]

/-- The original fork stays at its inherited commit under any number of
unrelated writes and policy changes. A fresh query or export uses the last
applied view, even if the creator has since lost the right to fork. -/
theorem inherited_access {s t : State} {who src dst} (ok : s.create who src dst = some t)
    (events : List Event) (away : ∀ e ∈ events, e.leaves dst) (reader : Actor) :
    let last := run t events
    let b := classify last.view.protectedNames dst
    ∃ id, s.heads src = some id ∧ last.tips dst = some ⟨s.next, id⟩ ∧
      (last.query reader dst = some id ↔ reads last.view.grants reader b) ∧
      (last.exportRows reader dst = some id ↔ allows last.view.grants reader .exportData (some b) none) := by
  obtain ⟨_, _, id, head, rfl⟩ := creation ok
  have tip : (run (s.inheritHead dst id) events).tips dst = some ⟨s.next, id⟩ := by
    rw [retained _ _ away]
    simp [State.inheritHead]
  exact ⟨id, head, tip, by simp [State.query, queryHead, State.heads, tip],
    by simp [State.exportRows, State.heads, tip]⟩

private theorem next_mono (s : State) (events : List Event) : s.next ≤ (run s events).next := by
  induction events generalizing s with
  | nil => exact Nat.le_refl _
  | cons e es ih =>
    apply Nat.le_trans _ (ih (step s e))
    cases e with
    | create who src dst =>
      cases ok : s.create who src dst with
      | none => simp [step, ok]
      | some t =>
        obtain ⟨_, _, _, _, rfl⟩ := creation ok
        simp [step, ok, State.inheritHead]
    | _ => exact Nat.le_refl _

/-- A later successful fork using the same name necessarily has a different
lifetime, including when its commit and protection class match. -/
theorem fresh_lifetime {s t u : State} {who src dst other fromName}
    (ok : s.create who src dst = some t) (events : List Event)
    (again : (run t events).create other fromName dst = some u) :
    ∃ first last, t.tips dst = some first ∧ u.tips dst = some last ∧ first.birth < last.birth := by
  have bound := next_mono t events
  obtain ⟨_, _, _, _, rfl⟩ := creation again
  obtain ⟨_, _, _, _, rfl⟩ := creation ok
  simp [State.inheritHead] at bound ⊢
  exact bound

def View.clean (v : View) : Prop :=
  findViolation v.grants (seesRows v.grants)
    (advisoryDomain (!v.protectedNames.isEmpty) (v.protectedNames.any (· != "main"))) = none

private theorem feasible_create (names : List String) (src dst : String) (fresh : dst ≠ "main") :
    feasible (!names.isEmpty) (names.any (· != "main"))
      ⟨.create, classify names src, classify names dst⟩ := by
  have unprotected (b : Bool) : (classes b).contains .unprotected := by cases b <;> decide
  have create : (Operation.create == .merge) = false := by decide
  simp only [feasible, Bool.and_eq_true, classify, create, Bool.false_eq_true, ite_false]
  constructor
  · split
    · rename_i h
      cases names with
      | nil => contradiction
      | cons => rfl
    · exact unprotected _
  · split
    · rename_i h
      have present : names.any (· != "main") := List.any_eq_true.mpr ⟨dst, h, by simp [fresh]⟩
      rw [present]
      rfl
    · exact unprotected _

private theorem fork_safe {s t : State} {who src dst}
    (clean : s.view.clean) (ok : s.create who src dst = some t) :
    t.view.visible who dst → s.view.visible who src := by
  have consistent : s.view.protectedNames.any (· != "main") → (!s.view.protectedNames.isEmpty) = true := by
    cases s.view.protectedNames <;> simp
  obtain ⟨fresh, grant, _, _, rfl⟩ := creation ok
  exact (advisory_exact _ _ _ consistent).mp clean who _ (feasible_create _ src dst fresh) grant

/-- On each step either the tracked head stays in place, or the same
caller successfully forks it. A reused name cannot bridge a retirement. -/
inductive Carries (who : Actor) : State → String → List Event → String → Prop
  | here {s name} : Carries who s name [] name
  | stay {s name e es dst} : Event.leaves name e →
      Carries who (step s e) name es dst → Carries who s name (e :: es) dst
  | fork {s t src name es dst} : s.create who src name = some t →
      Carries who t name es dst → Carries who s src (.create who src name :: es) dst

/-- Sufficient conditions for a temporal guarantee. The second condition
(on installations) is deliberately stronger than today's advisory. -/
def SafeStep (s : State) : Event → Prop
  | .create .. => s.view.clean
  | .install v => ∀ who name, (s.tips name).isSome → v.visible who name → s.view.visible who name
  | _ => True

def SafeHistory (s : State) : List Event → Prop
  | [] => True
  | e :: es => SafeStep s e ∧ SafeHistory (step s e) es

private theorem stay_safe {s : State} {e : Event} {who name}
    (safe : SafeStep s e) (live : (s.tips name).isSome) :
    (step s e).view.visible who name → s.view.visible who name := by
  cases e with
  | install v => exact safe who name live
  | create actor src dst =>
    cases ok : s.create actor src dst with
    | none => simp [step, ok]
    | some t =>
      obtain ⟨_, _, _, _, rfl⟩ := creation ok
      simp [step, ok, State.inheritHead]
  | _ => exact id

/-- Extend the fixed-policy caller implication to an arbitrary sequence
of forks and installations. The implication runs backwards along the
carried snapshot. It says nothing about later commits at the source. -/
theorem temporal_paths {who s src events dst commit}
    (path : Carries who s src events dst) (head : s.heads src = some commit)
    (safe : SafeHistory s events) :
    let last := run s events
    last.heads dst = some commit ∧ (last.view.visible who dst → s.view.visible who src) := by
  induction path with
  | here => exact ⟨head, id⟩
  | @stay s name e es dst away _ ih =>
    obtain ⟨ok, rest⟩ := safe
    have live : (s.tips name).isSome := by
      simpa [State.heads] using congrArg Option.isSome head
    have same : (step s e).heads name = some commit := by
      rwa [State.heads, unchanged away]
    obtain ⟨last, prior⟩ := ih same rest
    exact ⟨last, fun h => stay_safe ok live (prior h)⟩
  | @fork s t src name es dst ok _ ih =>
    obtain ⟨clean, rest⟩ := safe
    have next : step s (.create who src name) = t := by simp [step, ok]
    rw [next] at rest
    have copied : t.heads name = some commit := by
      obtain ⟨_, _, _, prior, rfl⟩ := creation ok
      simp [State.heads, State.inheritHead, Option.some.inj (prior.symm.trans head)]
    obtain ⟨last, prior⟩ := ih copied rest
    rw [show run s (.create who src name :: es) = run t es by
      unfold run
      rw [List.foldl_cons, next]]
    exact ⟨last, fun h => fork_safe clean ok (prior h)⟩

theorem observable_iff {s : State} {name commit} (head : s.heads name = some commit) (who : Actor) :
    s.view.visible who name ↔
    s.query who name = some commit ∨ s.exportRows who name = some commit := by
  simp [View.visible, seesRows, State.query, queryHead, State.exportRows, head]

/-- The live deployment fixture has a fixed operator and four groups.
Only the member's assignments and the protected names vary. -/
def deployment (groups : List String) (names : List String := ["main"]) : View :=
  let members := fun g => if g ∈ groups then ["operator", "member"] else ["operator"]
  let scope := some (Scope.only .unprotected)
  let rules : List Rule := [
    { members := ["operator"]
      actions := [.schemaApply, .read, .change, .exportData, .branchCreate, .branchDelete] },
    { members := members "readers", actions := [.read], source := scope },
    { members := members "creators", actions := [.branchCreate], target := scope },
    { members := members "exporters", actions := [.exportData], source := scope },
    { members := members "alternate", actions := [.exportData], source := scope }]
  ⟨compile rules, names⟩

/-- Losing creation prevents a new fork. A read of the old fork still
returns commit 1 until its class or effective grants change. -/
theorem creation_revoked :
    let before := start (deployment ["creators", "readers"])
    let after := run before [.create "member" "main" "scratch", .publish "main" 2,
                            .install (deployment ["readers"])]
    let restricted := step after (.install (deployment ["readers"] ["main", "scratch"]))
    before.query "member" "main" = none ∧
    after.heads "main" = some 2 ∧ after.query "member" "main" = none ∧
    (after.create "member" "main" "again").isNone ∧ after.query "member" "scratch" = some 1 ∧
    restricted.tips "scratch" = after.tips "scratch" ∧
    restricted.query "member" "scratch" = none := by decide

/-- Two individually clean views can expose a snapshot across a cutover.
The installation widens the audience of the already-live destination. -/
theorem clean_views_can_expose :
    let before := start (deployment ["creators"])
    let copied := step before (.create "member" "main" "sealed")
    let grant := deployment ["readers"]
    let after := step copied (.install grant)
    before.view.clean ∧ grant.clean ∧
    before.view.visible "member" "main" = false ∧
    copied.view.visible "member" "sealed" = false ∧
    after.view.visible "member" "main" = false ∧
    after.query "member" "sealed" = some 1 ∧
    ¬ SafeStep copied (.install grant) := by
  dsimp only
  rw [View.clean, View.clean, no_witness_iff, no_witness_iff]
  refine ⟨by decide, by decide, by decide, by decide, by decide, by decide, ?_⟩
  intro safe
  exact absurd (safe "member" "sealed" (by decide) (by decide)) (by decide)

/-- A live name may be reused by another publisher. The member's grants
are unchanged while the observable snapshot changes. -/
theorem reused_name :
    let before := run (start (deployment ["readers"]))
      [.create "operator" "main" "scratch", .publish "main" 2]
    let gone := step before (.retire "scratch")
    let after := step gone (.create "operator" "main" "scratch")
    before.query "member" "scratch" = some 1 ∧
    gone.query "member" "scratch" = none ∧
    after.query "member" "scratch" = some 2 ∧
    after.query "member" "main" = none ∧
    (after.create "member" "main" "again").isNone := by decide

end Omnigraph.Temporal
