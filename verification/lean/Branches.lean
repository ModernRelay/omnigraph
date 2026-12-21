import Policy

/-! Transfer implications, witness correctness and policy counterexamples. -/
namespace Omnigraph

/-- All previously valid transfer rules allowed every source class. -/
def UnrestrictedSources (p : Policy) : Prop :=
  ∀ g ∈ p, g.action = .branchCreate ∨ g.action = .branchMerge → g.source = .any

private theorem change_source {p : Policy} (all : UnrestrictedSources p)
    {who a s t} (op : a = Action.branchCreate ∨ a = .branchMerge)
    (ok : allows p who a s t) (other : Slot) : allows p who a other t := by
  obtain ⟨g, hg, member, eq, _, target⟩ := (allows_iff ..).mp ok
  refine (allows_iff ..).mpr ⟨g, hg, member, eq, ?_, target⟩
  rw [all g hg (eq ▸ op)]
  rfl

theorem source_irrelevant {p : Policy} (all : UnrestrictedSources p)
    (actor : Actor) (e : Edge) (s : Branch) :
    transfer p actor { e with source := s } = transfer p actor e := by
  have same (a : Action) (op : a = .branchCreate ∨ a = .branchMerge) :
      allows p actor a (some s) (some e.target) =
        allows p actor a (some e.source) (some e.target) :=
    Bool.eq_iff_iff.mpr ⟨fun h => change_source all op h _, fun h => change_source all op h _⟩
  simp [transfer, same .branchCreate (.inl rfl), same .branchMerge (.inr rfl)]

def CallerSafe (visible : Access) (allow : Admission) (domain : List Edge) : Prop :=
  ∀ actor e, e ∈ domain → allow actor e → visible actor e.target → visible actor e.source

theorem guard_suffices (p : Policy) (domain : List Edge) :
    CallerSafe (reads p) (guarded p) domain := by
  intro actor e _ h _
  exact (Bool.and_eq_true_iff.mp h).2

theorem guard_covers_export (p : Policy) (domain : List Edge) :
    CallerSafe (seesRows p) (guarded p) domain := by
  intro actor e _ h _
  exact Bool.or_eq_true_iff.mpr (.inl (Bool.and_eq_true_iff.mp h).2)

/-- Restricting the destination alone leaves all possible sources in play. -/
theorem requires_every_source {p : Policy} {domain : List Edge} {actor : Actor} {e : Edge}
    (all : UnrestrictedSources p) (safe : CallerSafe (reads p) (transfer p) domain)
    (may : transfer p actor e) (canSee : reads p actor e.target)
    (s : Branch) (feasible : { e with source := s } ∈ domain) : reads p actor s := by
  apply safe actor _ feasible _ canSee
  rwa [source_irrelevant all]

theorem allows_participant {p : Policy} {who a s t} (h : allows p who a s t) :
    who ∈ participants p := by
  obtain ⟨g, hg, member, _⟩ := (allows_iff ..).mp h
  exact List.mem_eraseDups.mpr (List.mem_flatMap.mpr ⟨g, hg, member⟩)

theorem transfer_participant {p : Policy} {who e} (h : transfer p who e) :
    who ∈ participants p := by
  unfold transfer at h
  split at h
  · exact allows_participant h
  · exact allows_participant h
  · exact allows_participant (Bool.and_eq_true_iff.mp h).2

theorem checkCaller_iff (p : Policy) (visible : Access) (domain : List Edge) :
    checkCaller p visible domain ↔ CallerSafe visible (transfer p) domain := by
  simp only [checkCaller, List.all_eq_true]
  constructor
  · intro passed actor e he can see
    have h := passed actor (transfer_participant can) e he
    simpa [can, see] using h
  · intro safe actor _ e he
    cases can : transfer p actor e <;> cases see : visible actor e.target <;> simp
    exact safe actor e he can see

/-- The full report contains exactly the caller implication failures. -/
theorem violation_iff {p visible domain who e} :
    (who, e) ∈ violations p visible domain ↔
      e ∈ domain ∧ transfer p who e ∧ visible who e.target ∧ visible who e.source = false := by
  simp only [violations, List.mem_filter, List.mem_flatMap, List.mem_mergeSort, List.mem_map,
    Prod.mk.injEq, Bool.and_eq_true, Bool.not_eq_true']
  constructor
  · rintro ⟨⟨_, _, _, he, rfl, rfl⟩, ⟨⟨ok, seen⟩, denied⟩⟩
    exact ⟨he, ok, seen, denied⟩
  · rintro ⟨he, ok, seen, denied⟩
    exact ⟨⟨who, transfer_participant ok, e, he, rfl, rfl⟩, ⟨ok, seen⟩, denied⟩

/-- A rule contributes to an advisory for its precise action. A rule
granting both read and export contributes to both. -/
theorem supportingGrants_iff {rules : List NamedRule} {who : Actor} {e : Edge}
    {a : Action} {id : String} :
    (a, id) ∈ supportingGrants rules who e ↔
      (a = e.op.transferAction ∧ ∃ r, (id, r) ∈ rules ∧
        r.grants who a (some e.source) (some e.target)) ∨
      ((a = .read ∨ a = .exportData) ∧ ∃ r, (id, r) ∈ rules ∧
        r.grants who a (some e.target) none) := by
  simp only [supportingGrants, List.mem_append, List.mem_map, Prod.mk.injEq, grantingIds_iff]
  grind

theorem witness_sound {p visible domain who e}
    (found : findViolation p visible domain = some (who, e)) :
    e ∈ domain ∧ transfer p who e ∧ visible who e.target ∧ visible who e.source = false := by
  obtain ⟨_, h⟩ := List.head?_eq_some_iff.mp found
  exact violation_iff.mp (by rw [h]; simp)

theorem no_witness_iff (p : Policy) (visible : Access) (domain : List Edge) :
    findViolation p visible domain = none ↔ checkCaller p visible domain := by
  rw [checkCaller_iff, findViolation, List.head?_eq_none_iff, List.eq_nil_iff_forall_not_mem]
  constructor
  · intro empty who e he admitted seen
    cases h : visible who e.source
    · exact False.elim (empty (who, e) (violation_iff.mpr ⟨he, admitted, seen, h⟩))
    · rfl
  · rintro safe ⟨who, e⟩ present
    obtain ⟨he, ok, seen, denied⟩ := violation_iff.mp present
    exact absurd (safe who e he ok seen) (by simp [denied])

/-- Potential transfers between branch classes. A merge may target an existing
protected main. Creation and a load that forks require a fresh name. -/
def feasible (hasProtected hasNamedProtected : Bool) (e : Edge) : Bool :=
  let target := if e.op == .merge then hasProtected else hasNamedProtected
  (classes hasProtected).contains e.source && (classes target).contains e.target

private theorem domain_membership (hp hn : Bool) (e : Edge) :
    (hn → hp) → (e ∈ advisoryDomain hp hn ↔
      feasible hp hn e ∧ e.source ≠ e.target ∧ e.op ≠ .forkLoad) := by
  obtain ⟨op, s, t⟩ := e
  cases hp <;> cases hn <;> cases op <;> cases s <;> cases t <;> decide

/-- The reduced search used for the advisory preserves the caller guarantee
over all feasible classes, including same-class transfers and forked loads. -/
theorem advisory_exact (p : Policy) (hp hn : Bool) (consistent : hn → hp) :
    findViolation p (seesRows p) (advisoryDomain hp hn) = none ↔
      ∀ who e, feasible hp hn e → transfer p who e →
        seesRows p who e.target → seesRows p who e.source := by
  rw [no_witness_iff, checkCaller_iff]
  constructor
  · intro safe who e possible allowed observed
    by_cases same : e.source = e.target
    · exact same.symm ▸ observed
    by_cases load : e.op = .forkLoad
    · obtain ⟨op, s, t⟩ := e
      change op = .forkLoad at load
      subst op
      have create : ⟨.create, s, t⟩ ∈ advisoryDomain hp hn :=
        (domain_membership hp hn _ consistent).mpr ⟨possible, same, by simp⟩
      exact safe who ⟨.create, s, t⟩ create (Bool.and_eq_true_iff.mp allowed).2 observed
    · exact safe who e ((domain_membership hp hn e consistent).mpr
        ⟨possible, same, load⟩) allowed observed
  · intro allEdges who e he
    exact allEdges who e ((domain_membership hp hn e consistent).mp he).1

/-- A different promise if an authorized publisher must never widen the
audience. A caller-only restriction permits deliberate sharing. -/
def AudienceSafe (visible : Access) (allow : Admission) (domain : List Edge) : Prop :=
  ∀ actor e, e ∈ domain → allow actor e →
    ∀ reader, visible reader e.target → visible reader e.source

/-- The contents in question survive each edge. The actors may differ. -/
inductive Path (allow : Admission) (domain : List Edge) : Branch → Branch → Prop
  | here (b : Branch) : Path allow domain b b
  | step {start : Branch} {actor e} : Path allow domain start e.source →
      e ∈ domain → allow actor e → Path allow domain start e.target

theorem audience_iff_paths (visible : Access) (allow : Admission) (domain : List Edge) :
    AudienceSafe visible allow domain ↔
      ∀ s t, Path allow domain s t → ∀ reader, visible reader t → visible reader s := by
  constructor
  · intro safe s t path
    induction path with
    | here => exact fun _ h => h
    | step _ he admitted earlier =>
      exact fun reader h => earlier reader (safe _ _ he admitted reader h)
  · intro closed actor e he admitted
    exact closed _ _ (.step (.here e.source) he admitted)

/-- Checking a finite policy once decides the same-actor implication even
for unbounded sequences. Every edge in this path uses that actor's grants. -/
theorem checkCaller_paths (p : Policy) (visible : Access) (domain : List Edge) :
    checkCaller p visible domain ↔
      ∀ who s t, Path (fun _ => transfer p who) domain s t →
        visible who t → visible who s := by
  rw [checkCaller_iff]
  constructor
  · intro safe who s t path
    induction path with
    | here => exact id
    | step _ he admitted earlier =>
      exact fun h => earlier (safe who _ he admitted h)
  · intro closed who e he admitted
    exact closed who _ _ (.step (actor := who) (.here e.source) he admitted)

theorem fork_rules_valid : forkRules.all (·.valid .graph) = true := by decide

/-- A valid policy can permit the transfer and let its caller observe the
result while denying both read and export of the source. -/
theorem transfer_without_source_read (op : Operation) :
    transfer forkPolicy "member" (fromMain op) = true ∧
    reads forkPolicy "member" .unprotected = true ∧
    seesRows forkPolicy "member" .protected = false ∧
    guarded forkPolicy "member" (fromMain op) = false := by
  cases op <;> decide

theorem validator_rejects (op : Operation) :
    checkCaller forkPolicy (reads forkPolicy) [fromMain op] = false := by
  cases op <;> decide

theorem current_not_caller_safe (op : Operation) :
    ¬ CallerSafe (reads forkPolicy) (transfer forkPolicy) [fromMain op] := by
  rw [← checkCaller_iff, validator_rejects]
  decide

/-- The same policy admits a readable unprotected-to-unprotected fork under
the proposed runtime check, even though a policy-wide refusal would block it. -/
theorem same_class_fork :
    guarded forkPolicy "member" ⟨.create, .unprotected, .unprotected⟩ = true := by decide

/-- Restrict transfers to unprotected pairs. An actor can work there
without seeing main. A writer with no read can still create a branch. -/
theorem scoped_transfers (op : Operation) :
    let scratch := some (Scope.only .unprotected)
    let rules : List Rule := [
      { members := ["member", "writer"], actions := [.branchCreate, .branchMerge],
        source := scratch, target := scratch },
      { members := ["member", "writer"], actions := [.change], source := scratch },
      { members := ["member"], actions := [.read], source := scratch }]
    let p := compile rules
    let localEdge : Edge := ⟨op, .unprotected, .unprotected⟩
    rules.all (·.valid .graph) ∧
    checkCaller p (seesRows p) (advisoryDomain true true) ∧
    transfer p "member" localEdge ∧ reads p "member" .unprotected ∧
    seesRows p "member" .protected = false ∧
    transfer p "member" (fromMain op) = false ∧
    transfer p "member" { localEdge with target := .protected } = false ∧
    transfer p "writer" localEdge ∧ guarded p "writer" localEdge = false := by
  cases op <;> decide

/-- The literal read condition misses a destination observable only by export. -/
theorem export_only :
    checkCaller exportOnly (reads exportOnly) [fromMain .create] = true ∧
    checkCaller exportOnly (seesRows exportOnly) [fromMain .create] = false := by decide

theorem guard_allows_sharing :
    ¬ AudienceSafe (seesRows forkPolicy) (guarded forkPolicy) [fromMain .create] := by
  intro safe
  have h := safe "other" (fromMain .create) (by simp) (by decide) "member" (by decide)
  exact absurd h (by decide)

theorem blind_creation :
    CallerSafe (reads blind) (transfer blind) [fromMain .create] ∧
    transfer blind "writer" (fromMain .create) = true ∧
    guarded blind "writer" (fromMain .create) = false := by
  rw [← checkCaller_iff]
  decide

theorem safe_groups_can_conflict :
    let check := fun rs =>
      checkCaller (compile rs) (reads (compile rs)) [fromMain .create]
    overlapping.all (·.valid .graph) = true ∧
    overlapping.all (fun r => check [r]) = true ∧ check overlapping = false := by decide

end Omnigraph
