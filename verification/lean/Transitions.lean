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

def namesIn (old new : Bundle) (c : Class) : List String :=
  (old.protectedNames ++ new.protectedNames).filter fun n =>
    classifyName old new (some n) == c

/-- Operations supply every scoped name except for graph-wide read.
The unlisted class contains arbitrarily many names. -/
def eligible (old new : Bundle) (a : Action) (s t : Class) : Bool :=
  let ordinary := some (Branch.unprotected, Branch.unprotected)
  (a == .read || s.isSome == a.axis.usesSource) && t.isSome == a.axis.usesTarget &&
    match a with
    | .branchCreate | .branchDelete => t == ordinary || (namesIn old new t).any (· != "main")
    | .branchMerge => s != t || t == ordinary ||
        (namesIn old new t).any fun x => (namesIn old new t).any (· != x)
    | _ => true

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

private theorem slot_mem (old new : Bundle) (slot : Option String) (used : Bool)
    (h : slot.isSome → used) : classifyName old new slot ∈ slots old new used := by
  cases used with
  | true => exact exhaustive old new slot
  | false => cases slot <;> simp_all [slots, classifyName]

private theorem ordinary_or_listed (old new : Bundle) (n : String) :
    let c := classifyName old new (some n)
    c = some (.unprotected, .unprotected) ∨ n ∈ namesIn old new c := by
  by_cases h : n ∈ old.protectedNames ++ new.protectedNames
  · exact .inr (List.mem_filter.mpr ⟨h, by simp⟩)
  · simp only [List.mem_append, not_or] at h
    simp [classifyName, classify, h.1, h.2]

/-- The comparison includes every operation with its resolved names.
The branch constraints apply even before considering the live graph. -/
theorem covers (old new : Bundle) (a : Action) (src dst : Option String)
    (source : a = .read ∨ src.isSome = a.axis.usesSource)
    (target : dst.isSome = a.axis.usesTarget)
    (nonMain : a = .branchCreate ∨ a = .branchDelete → dst ≠ some "main")
    (distinct : a = .branchMerge → src ≠ dst) :
    let s := classifyName old new src
    let t := classifyName old new dst
    s ∈ slots old new a.axis.usesSource ∧ t ∈ slots old new a.axis.usesTarget ∧
      eligible old new a s t := by
  refine ⟨slot_mem old new src _ ?_, slot_mem old new dst _ (by simp [target]), ?_⟩
  · rcases source with rfl | h <;> simp_all [Action.axis, Axis.usesSource]
  have isSome (slot : Option String) :
      (classifyName old new slot).isSome = slot.isSome := by cases slot <;> rfl
  simp only [eligible, Bool.and_eq_true, Bool.or_eq_true, beq_iff_eq, isSome]
  refine ⟨⟨source, target⟩, ?_⟩
  split
  case h_1 | h_2 =>
    cases dst with
    | none => simp_all [Action.axis, Axis.usesTarget]
    | some n =>
      rcases ordinary_or_listed old new n with h | h
      · simp [h]
      · rw [Bool.or_eq_true]
        exact .inr (List.any_eq_true.mpr ⟨n, h, by simp_all⟩)
  · cases src <;> cases dst <;> simp_all [Action.axis, Axis.usesSource, Axis.usesTarget]
    rename_i x y
    have hx := ordinary_or_listed old new x
    have hy := ordinary_or_listed old new y
    grind
  · rfl

inductive Change where
  | gained | lost | retained
  deriving DecidableEq

def requiresReview (a : Action) (s : Class) (change : Change) : Bool :=
  match a with
  | .read | .exportData => s.isSome && change != .retained
  | .branchCreate => change == .lost
  | _ => false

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

/-- The plan can skip listing forks only if no eligible delta triggers review. -/
def reviewTriggered (old new : Bundle) (who : Actor) : Prop :=
  who ∈ participants old.view.grants ++ participants new.view.grants ∧
  ∃ a s t change, a.resource = .graph ∧
    s ∈ slots old new a.axis.usesSource ∧ t ∈ slots old new a.axis.usesTarget ∧
    eligible old new a s t ∧ permission old new who a s t = some change ∧
    requiresReview a s change

private theorem visibility_triggers (old new : Bundle) (who : Actor) (name : String)
    (changed : old.view.visible who name ≠ new.view.visible who name) :
    reviewTriggered old new who := by
  let has := fun b : Bundle => fun a =>
    allows b.view.grants who a (some (classify b.protectedNames name)) none
  have trigger (a : Action) (kind : a = .read ∨ a = .exportData)
      (diff : has old a ≠ has new a) : reviewTriggered old new who := by
    have cells := covers old new a (some name) none
      (by rcases kind with rfl | rfl <;> exact .inr rfl)
      (by rcases kind with rfl | rfl <;> rfl)
      (by simp) (by simp)
    have result := permission_iff old new who a (some name) none
    refine ⟨List.mem_append.mpr ?_, a, _, _, if has new a then .gained else .lost, ?_,
      cells.1, cells.2.1, cells.2.2, ?_, ?_⟩
    · by_cases before : has old a
      · exact .inl (allows_participant before)
      · have after : has new a := by grind
        exact .inr (allows_participant after)
    · rcases kind with rfl | rfl <;> rfl
    · split
      · apply result.1.mpr
        change has old a = false ∧ has new a
        grind
      · apply result.2.1.mpr
        change has old a ∧ has new a = false
        grind
    · rcases kind with rfl | rfl <;> split <;> rfl
  change (has old .read || has old .exportData) ≠ (has new .read || has new .exportData) at changed
  by_cases same : has old .read = has new .read
  · exact trigger .exportData (.inr rfl) (by grind)
  · exact trigger .read (.inl rfl) same

/-- Every reportable fork has a triggering permission delta, including
when the only change is loss of visibility on its source. -/
theorem fork_triggers_review {old new : Bundle} {s : State} {who : Actor} {f : Fork} {change}
    (applied : s.view = old.view) (named : f.name ≠ "main")
    (hit : observe s new.view who f = some change) :
    reviewTriggered old new who := by
  cases change with
  | exposed =>
    have h := (fork_iff ..).1.mp hit
    rw [applied] at h
    exact visibility_triggers old new who f.name (by grind)
  | retained =>
    have h := (fork_iff ..).2.mp hit
    rw [applied] at h
    rcases h.2.2.2 with lost | hidden
    · have cells := covers old new .branchCreate (some f.origin) (some f.name)
        (.inr rfl) rfl (by simp [named]) (by simp)
      exact ⟨List.mem_append.mpr (.inl (transfer_participant lost.1)),
        .branchCreate, _, _, .lost, rfl, cells.1, cells.2.1, cells.2.2,
        (permission_iff old new who .branchCreate (some f.origin) (some f.name)).2.1.mpr lost, rfl⟩
    · exact visibility_triggers old new who f.origin (by grind)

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
