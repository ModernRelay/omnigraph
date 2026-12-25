import Branches

/-! Selected operation checks using the same permits. The server has resolved
the actor and loaded a policy. Storage and admission can still refuse an
authorized operation. -/
namespace Omnigraph

/-- A branch name maps to its current snapshot ID, or none if absent.
Only identity matters, so the result applies for arbitrary snapshot contents. -/
abbrev Heads := String → Option Nat

def queryHead (p : Policy) (names : List String) (who : Actor)
    (heads : Heads) (name : String) : Option Nat :=
  if reads p who (classify names name) then heads name else none

/-- Model the inherited head of a successful named fork (branch:1).
Only the target is new. Policy checks are parameterized for comparison. -/
def fork (allow : Admission) (names : List String) (who : Actor)
    (heads : Heads) (src dst : String) : Option Heads :=
  if (heads src).isSome && (heads dst).isNone && dst != "main" &&
      allow who ⟨.create, classify names src, classify names dst⟩ then
    some fun name => if name == dst then heads src else heads name
  else none

/-- Any observer of a successful fork sees exactly the source's head at
fork time. If source access is denied, that observer gains an indirect read. -/
theorem inherited_snapshot {allow names who heads src dst after reader}
    (done : fork allow names who heads src dst = some after)
    {p : Policy} (visible : reads p reader (classify names dst)) :
    queryHead p names reader after dst = heads src := by
  unfold fork at done
  split at done
  · cases done
    simp [queryHead, visible]
  · contradiction

/-- Relate the policy implication to the result of a query. With a safe edge,
the creator could already query the inherited snapshot at the source. -/
theorem no_new_snapshot {allow names who heads src dst after p domain id}
    (safe : CallerSafe (reads p) allow domain)
    (feasible : ⟨.create, classify names src, classify names dst⟩ ∈ domain)
    (done : fork allow names who heads src dst = some after)
    (observed : queryHead p names who after dst = some id) :
    queryHead p names who heads src = some id := by
  have visible : reads p who (classify names dst) := by
    apply Classical.byContradiction
    intro h
    simp [queryHead, h] at observed
  rw [inherited_snapshot done visible] at observed
  unfold fork at done
  split at done
  · rename_i h
    have prior := safe who _ feasible (Bool.and_eq_true_iff.mp h).2 visible
    simp [queryHead, prior, observed]
  · contradiction

def initial : Heads := fun name => if name == "main" then some 1 else none

/-- The conflicting observations concern the original snapshot. A later
publication on main leaves the scratch branch at its old head. -/
theorem fork_observation :
    let query := queryHead forkPolicy ["main"] "member"
    let result := fork (transfer forkPolicy) ["main"] "member" initial "main" "scratch"
    query initial "main" = none ∧
    (result.bind fun heads => query heads "scratch") = some 1 ∧
    (result.bind fun heads =>
      query (fun name => if name == "main" then some 2 else heads name) "scratch") = some 1 ∧
    (fork (guarded forkPolicy) ["main"] "member" initial "main" "scratch").isNone := by
  decide

/-- A stored query checks the additional invocation grant. -/
def invoke (p : Policy) (who : Actor) (b : Branch) (mutation : Bool) : Bool :=
  allows p who .invokeQuery none none &&
    if mutation then changes p who b else reads p who b

theorem invoke_requires_both {p : Policy} {who b mutation} (h : invoke p who b mutation) :
    allows p who .invokeQuery none none ∧
      (if mutation then changes p who b else reads p who b) = true :=
  Bool.and_eq_true_iff.mp h

/-- The preview is a read of both branches. A real merge takes a separate
grant. Each can succeed without the other. -/
def preview (p : Policy) (who : Actor) (src dst : Branch) : Bool :=
  reads p who src && reads p who dst

theorem preview_independent :
    preview forkPolicy "member" .protected .unprotected = false ∧
    transfer forkPolicy "member" (fromMain .merge) = true ∧
    preview forkPolicy "other" .protected .unprotected = true ∧
    transfer forkPolicy "other" (fromMain .merge) = false := by decide

/-- Identity-authorized deployments after initialization. Bootstrap
requires a separate capability. Every permission comes from current policy. -/
structure Installed where
  cluster : Policy
  graph : Policy

def Installed.has (p : Installed) (who : Actor) (a : Action) : Bool :=
  allows p.cluster who a none none

/-- A deployment with no extra requirements still needs deploy or
config_manage. Additional effects compose. -/
inductive Extra where
  | graphPolicy | infrastructure | owner
  deriving DecidableEq

def Extra.required : Extra → Action
  | .graphPolicy => .policyManage
  | .infrastructure => .infrastructureManage
  | .owner => .configManage

def authorized (p : Installed) (who : Actor) (extras : List Extra) (graphChecks : Bool) : Bool :=
  graphChecks && (p.has who .configManage ||
    (p.has who .deploy && extras.all fun e => p.has who e.required))

/-- Even a cluster owner must pass the independent graph checks. A
delegate needs every extra, including on a mixed deployment. -/
theorem authorized_iff (p : Installed) (who : Actor) (extras : List Extra) (checks : Bool) :
    authorized p who extras checks ↔ checks ∧
      (p.has who .configManage ∨ (p.has who .deploy ∧ .owner ∉ extras ∧
        (.graphPolicy ∈ extras → p.has who .policyManage) ∧
        (.infrastructure ∈ extras → p.has who .infrastructureManage))) := by
  simp only [authorized, Bool.and_eq_true, Bool.or_eq_true, List.all_eq_true]
  constructor
  · rintro ⟨ok, manager | ⟨deploy, all⟩⟩
    · exact ⟨ok, .inl manager⟩
    by_cases owner : Extra.owner ∈ extras
    · exact ⟨ok, .inl (all _ owner)⟩
    exact ⟨ok, .inr ⟨deploy, owner, all .graphPolicy, all .infrastructure⟩⟩
  · rintro ⟨ok, manager | ⟨deploy, owner, policy, infra⟩⟩
    · exact ⟨ok, .inl manager⟩
    refine ⟨ok, .inr ⟨deploy, ?_⟩⟩
    intro e mem
    cases e with
    | graphPolicy => exact policy mem
    | infrastructure => exact infra mem
    | owner => exact (owner mem).elim

/-- Aggregate status requires a current deployment grant. An exact poll
can additionally use a retained, authenticated initiating identity. -/
inductive Receipt where
  | noPayload
  | recorded (initiator : Option Actor)

def mayPoll (p : Installed) (who : Actor) : Receipt → Bool
  | .noPayload => p.has who .configManage || p.has who .deploy
  | .recorded initiator => initiator == some who || p.has who .configManage

/-- A poll racing acceptance or observing an expired or mismatched ID
requires the same authority as planning an ordinary deployment. -/
theorem poll_no_payload_iff (p : Installed) (who : Actor) :
    mayPoll p who .noPayload ↔ authorized p who [] true := by
  simp [mayPoll, authorized]

/-- Revocation preserves only an exact authenticated initiator's receipt.
Storage attribution and missing evidence correspond to none. -/
theorem poll_recorded_iff (p : Installed) (who : Actor) (initiator : Option Actor) :
    mayPoll p who (.recorded initiator) ↔
      initiator = some who ∨ authorized p who [.owner] true := by
  simp [mayPoll, authorized, Extra.required] <;> grind

theorem infrastructure_trust_iff (p : Installed) (who : Actor) :
    who ∈ infrastructureTrust p.cluster ↔ authorized p who [.infrastructure] true := by
  have participant (a) (ok : p.has who a) : who ∈ participants p.cluster :=
    allows_participant ok
  unfold Installed.has at participant
  simp [infrastructureTrust, authorized, Extra.required, Installed.has] <;> grind

/-- The diagnostic reports each actor's broadest policy authority. -/
theorem escalation_iff (p : Installed) (who : Actor) (scope : Escalation) :
    (who, scope) ∈ escalations p.cluster ↔
      match scope with
      | .cluster => authorized p who [.owner] true
      | .graph => authorized p who [.graphPolicy] true ∧
          authorized p who [.owner] true = false := by
  have participant (a) (ok : p.has who a) : who ∈ participants p.cluster :=
    allows_participant ok
  unfold Installed.has at participant
  cases scope <;>
    simp [escalations, Escalation.actions, authorized, Extra.required, Installed.has] <;> grind

theorem escalationGrants_iff {rules : List NamedRule} {who : Actor} {scope : Escalation}
    {a : Action} {id : String} :
    (a, id) ∈ escalationGrants rules who scope ↔
      a ∈ scope.actions ∧ ∃ r, (id, r) ∈ rules ∧ r.grants who a none none := by
  simp [escalationGrants, grantingIds_iff, List.mem_flatMap]

/-- A policy-only change. Changing any cluster rule requires the owner.
The candidate cannot supply its own authority. -/
def edit (current candidate : Installed) (who : Actor) : Installed :=
  let extra := if candidate.cluster = current.cluster then Extra.graphPolicy else .owner
  if authorized current who [extra] true then candidate else current

/-- Repeated proposals by an unprivileged caller cannot bootstrap authority,
even when a candidate would grant it. Another manager can change the policy. -/
theorem no_self_install {current : Installed} {who : Actor}
    (denied : authorized current who [.graphPolicy] true = false) (edits : List Installed) :
    edits.foldl (fun state proposal => edit state proposal who) current = current := by
  have noOwner : authorized current who [.owner] true = false := by
    simp [authorized, Extra.required] at denied ⊢
    grind
  induction edits with
  | nil => rfl
  | cons proposal _ ih =>
    by_cases same : proposal.cluster = current.cluster <;>
      simpa [edit, same, denied, noOwner] using ih

/-- Even a graph policy delegate cannot change cluster grants by any
sequence of their own policy proposals. -/
theorem cluster_unchanged {current : Installed} {who : Actor}
    (denied : authorized current who [.owner] true = false) (edits : List Installed) :
    (edits.foldl (fun state proposal => edit state proposal who) current).cluster =
      current.cluster := by
  induction edits generalizing current with
  | nil => rfl
  | cons proposal rest ih =>
    have same : (edit current proposal who).cluster = current.cluster := by
      unfold edit
      split <;> simp_all <;> split <;> simp_all
    rw [List.foldl_cons, ih, same]
    simpa [authorized, Installed.has, same] using denied

/-- An actor denied a graph read can install that read exactly when
the diagnostic flags them. Assume an otherwise valid policy change. -/
theorem escalation_read_iff {current : Installed} {who : Actor} {b : Branch}
    (denied : reads current.graph who b = false) :
    (∃ scope, (who, scope) ∈ escalations current.cluster) ↔
      ∃ candidate, reads (edit current candidate who).graph who b := by
  have iff : (∃ scope, (who, scope) ∈ escalations current.cluster) ↔
      authorized current who [.graphPolicy] true := by
    simp only [escalation_iff current]
    constructor
    · rintro ⟨scope, h⟩
      cases scope <;> simp [authorized_iff] at h ⊢ <;> grind
    · intro ok
      cases authorized current who [.owner] true
      · exact ⟨.graph, ok, rfl⟩
      · exact ⟨.cluster, rfl⟩
  rw [iff]
  constructor
  · intro ok
    refine ⟨{ current with graph := [⟨[who], .read, .any, .any⟩] }, ?_⟩
    simp [edit, ok, reads, allows, Scope.admits]
  · rintro ⟨candidate, seen⟩
    cases no : authorized current who [.graphPolicy] true with
    | true => rfl
    | false =>
      have eq := no_self_install no [candidate]
      simp only [List.foldl_cons, List.foldl_nil] at eq
      simp [eq, denied] at seen

/-- The graph admin action is reserved. Cluster management can change a
subsequent graph decision even without a direct read in the old policy. -/
theorem policy_authority :
    let old : Installed := ⟨[⟨["manager"], .configManage, .any, .any⟩], [⟨["owner"], .admin, .any, .any⟩]⟩
    let next := { old with graph := [⟨["manager"], .read, .any, .any⟩] }
    old.has "owner" .configManage = false ∧
    reads old.graph "manager" .protected = false ∧
    reads (edit old next "manager").graph "manager" .protected = true := by decide

end Omnigraph
