import Std

/-! Executable policy model. Name validation and group resolution precede
this model. Each policy governs one graph or management bundle. Keeping the
executable definitions separate lets us test the decision table against
deliberately altered copies without changing or disabling any proofs. -/
namespace Omnigraph

inductive Action where
  | read | exportData | change | schemaApply | branchCreate | branchDelete
  | branchMerge | branchClaim | commitPublish | commitDrop | maintain
  | reclaim | admin | graphList | invokeQuery | configManage
  | deploy | policyManage | infrastructureManage
  deriving DecidableEq, Repr

def actions : List (Action × String) := [
  (.read, "read"), (.exportData, "export"), (.change, "change"),
  (.schemaApply, "schema_apply"), (.branchCreate, "branch_create"),
  (.branchDelete, "branch_delete"), (.branchMerge, "branch_merge"),
  (.branchClaim, "branch_claim"), (.commitPublish, "commit_publish"),
  (.commitDrop, "commit_drop"), (.maintain, "maintain"), (.reclaim, "reclaim"),
  (.admin, "admin"), (.graphList, "graph_list"), (.invokeQuery, "invoke_query"),
  (.configManage, "config_manage"), (.deploy, "deploy"),
  (.policyManage, "policy_manage"), (.infrastructureManage, "infrastructure_manage")]

inductive Kind where
  | graph | server | cluster
  deriving DecidableEq, Repr

def Action.resource : Action → Kind
  | .graphList => .server
  | .configManage | .deploy | .policyManage | .infrastructureManage => .cluster
  | _ => .graph

def Kind.accepts (bundle resource : Kind) : Bool :=
  bundle == resource || (bundle == .cluster && resource == .server)

inductive Axis where
  | source | target | both | neither
  deriving DecidableEq, Repr

def Action.axis : Action → Axis
  | .read | .exportData | .change | .maintain => .source
  | .branchCreate | .branchMerge => .both
  | .branchDelete | .branchClaim
  | .schemaApply | .commitPublish | .commitDrop => .target
  | .admin | .reclaim | .invokeQuery | .graphList | .configManage
  | .deploy | .policyManage | .infrastructureManage => .neither

inductive Branch where
  | «protected» | unprotected
  deriving DecidableEq, Repr

def classify (protectedNames : List String) (name : String) : Branch :=
  if name ∈ protectedNames then .protected else .unprotected

/-- none denotes an omitted slot. Defaulting to main happens in particular routes. -/
abbrev Slot := Option Branch

def Axis.usesSource (axis : Axis) : Bool := axis == .source || axis == .both

def Axis.usesTarget (axis : Axis) : Bool := axis == .target || axis == .both

inductive Scope where
  | any
  | only (branch : Branch)
  deriving DecidableEq, Repr

def Scope.admits (scope : Scope) (slot : Slot) : Bool :=
  match scope with
  | .any => true
  | .only b => slot == some b

abbrev Actor := String

/-- One resolved group per rule. An actor may occur in many groups. -/
structure Rule where
  members : List Actor
  actions : List Action
  source : Option Scope := none
  target : Option Scope := none
  deriving Repr

def Rule.validFor (r : Rule) (k : Kind) (a : Action) : Bool :=
  k.accepts a.resource &&
  (r.source.isNone || a.axis.usesSource) &&
  (r.target.isNone || a.axis.usesTarget)

/-- The action, resource and scope checks of the typed loaders. -/
def Rule.valid (r : Rule) (k : Kind) : Bool :=
  match r.actions with
  | [] => false
  | first :: _ => !r.members.isEmpty && decide r.actions.Nodup && r.actions.all fun a =>
      a.resource == first.resource && r.validFor k a

/-- Declarative meaning before expansion into single-action permits. -/
def Rule.grants (r : Rule) (who : Actor) (a : Action) (s t : Slot) : Prop :=
  who ∈ r.members ∧ a ∈ r.actions ∧
  (r.source.getD .any).admits s ∧ (r.target.getD .any).admits t

abbrev NamedRule := String × Rule

/-- Keep the original grant key. A single request names a rule, and
deployment comparisons also track the group behind that rule. -/
def grantingIds {α : Type} (rules : List (α × Rule)) (who : Actor) (a : Action) (s t : Slot) :
    List α :=
  rules.filterMap fun (id, r) =>
    letI : Decidable (r.grants who a s t) := by unfold Rule.grants; infer_instance
    if r.grants who a s t then some id else none

/-- The single-request diagnostic names the lexicographically first grant. -/
def matched (rules : List NamedRule) (who : Actor) (a : Action) (s t : Slot) :
    Option String :=
  (grantingIds rules who a s t).min?

structure Permit where
  members : List Actor
  action : Action
  source : Scope
  target : Scope
  deriving DecidableEq, Repr

abbrev Policy := List Permit

def Rule.expand (r : Rule) (a : Action) : Permit :=
  ⟨r.members, a, r.source.getD .any, r.target.getD .any⟩

def compile (rules : List Rule) : Policy :=
  rules.flatMap fun r => r.actions.map r.expand

def allows (p : Policy) (who : Actor) (a : Action) (s t : Slot) : Bool :=
  p.any fun g => decide (who ∈ g.members) && a == g.action &&
    g.source.admits s && g.target.admits t

/-- A syntactic graph grant, including reserved and direct-only actions.
The protected class is possible only if the policy names a protected branch. -/
def classes (hasProtected : Bool) : List Branch :=
  if hasProtected then [.protected, .unprotected] else [.unprotected]

def mayAct (p : Policy) (who : Actor) (hasProtected : Bool) : Bool :=
  actions.any fun (a, _) => a.resource == .graph &&
    (classes hasProtected).any fun s =>
      (classes hasProtected).any fun t => allows p who a (some s) (some t)

/-! Branch data visibility for a fixed policy. An edge is a possible
transfer conditional on success. It abstracts away storage, branch lifetimes,
merge conflicts and row selection. -/

/-- A fork begins at a branch head or a commit attributed to its authoring
branch. An existing-target load is a change and has no transfer edge. -/
inductive Operation where
  | create | merge | forkLoad
  deriving DecidableEq, Repr

structure Edge where
  op : Operation
  source : Branch
  target : Branch
  deriving DecidableEq, Repr

def reads (p : Policy) (actor : Actor) (b : Branch) : Bool :=
  allows p actor .read (some b) none

/-- Export also grants snapshot access. This models these two observations only. -/
def seesRows (p : Policy) (actor : Actor) (b : Branch) : Bool :=
  reads p actor b || allows p actor .exportData (some b) none

def changes (p : Policy) (actor : Actor) (b : Branch) : Bool :=
  allows p actor .change (some b) none

/-- Current served checks after resolving the source and destination. -/
def transfer (p : Policy) (actor : Actor) (e : Edge) : Bool :=
  let grant := fun a => allows p actor a (some e.source) (some e.target)
  match e.op with
  | .create => grant .branchCreate
  | .merge => grant .branchMerge
  | .forkLoad => changes p actor e.target && grant .branchCreate

/-- A candidate authorization rule, as in #1586. -/
def guarded (p : Policy) (actor : Actor) (e : Edge) : Bool :=
  transfer p actor e && reads p actor e.source

/-- Policy consistency for a single caller who can observe the destination.
The domain is explicit so a deployment can restrict feasible transitions. -/
abbrev Access := Actor → Branch → Bool
abbrev Admission := Actor → Edge → Bool

/-- The only actors who can get a positive decision occur in a permit. -/
def participants (p : Policy) : List Actor := (p.flatMap Permit.members).eraseDups

/-- The broadest policy an actor can replace. These are combinations
of explicit permissions, with no implication between Cedar actions. -/
inductive Escalation where
  | cluster | graph
  deriving DecidableEq

def Escalation.actions : Escalation → List Action
  | .cluster => [.configManage]
  | .graph => [.deploy, .policyManage]

def escalations (p : Policy) : List (Actor × Escalation) :=
  ((participants p).mergeSort).filterMap fun who =>
    let scopes := [Escalation.cluster, .graph]
    (scopes.find? fun scope => scope.actions.all fun a => allows p who a none none).map (who, ·)

def escalationGrants (rules : List NamedRule) (who : Actor) (scope : Escalation) :
    List (Action × String) :=
  scope.actions.flatMap fun a => (grantingIds rules who a none none).map (a, ·)

/-- Actors trusted to change provider credentials and Blob access. -/
def infrastructureTrust (p : Policy) : List Actor :=
  ((participants p).mergeSort).filter fun who =>
    allows p who .configManage none none ||
      (allows p who .deploy none none && allows p who .infrastructureManage none none)

def infrastructureGrants (p : Policy) (rules : List NamedRule) (who : Actor) :
    List (Action × String) :=
  let required : List Action := if allows p who .configManage none none
    then [.configManage] else [.deploy, .infrastructureManage]
  required.flatMap fun a => (grantingIds rules who a none none).map (a, ·)

/-- Static check of the caller implication, without changing any permissions. -/
def checkCaller (p : Policy) (visible : Access) (domain : List Edge) : Bool :=
  (participants p).all fun actor => domain.all fun e =>
    !(transfer p actor e && visible actor e.target) || visible actor e.source

/-- All witnesses in actor ID order, then the supplied edge order. -/
def violations (p : Policy) (visible : Access) (domain : List Edge) : List (Actor × Edge) :=
  let cases := ((participants p).mergeSort).flatMap fun who =>
    domain.map fun e => (who, e)
  cases.filter fun (who, e) =>
    transfer p who e && visible who e.target && !visible who e.source

def findViolation (p : Policy) (visible : Access) (domain : List Edge) : Option (Actor × Edge) :=
  (violations p visible domain).head?

def Operation.transferAction : Operation → Action
  | .create | .forkLoad => .branchCreate
  | .merge => .branchMerge

/-- For a creation or merge witness, collect the transfer grants on the
pair and both kinds of observation grant on its destination. -/
def supportingGrants (rules : List NamedRule) (who : Actor) (e : Edge) : List (Action × String) :=
  let grants := fun a s t => (grantingIds rules who a s t).map (a, ·)
  grants e.op.transferAction (some e.source) (some e.target) ++
    grants .read (some e.target) none ++ grants .exportData (some e.target) none

/-- Same-class edges preserve access automatically. Assume future branch
names are possible. A fresh protected destination cannot be main. -/
def advisoryDomain (hasProtected hasNamedProtected : Bool) : List Edge :=
  if !hasProtected then [] else
    [⟨.create, .protected, .unprotected⟩] ++
    (if hasNamedProtected then [⟨.create, .unprotected, .protected⟩] else []) ++
    [⟨.merge, .protected, .unprotected⟩, ⟨.merge, .unprotected, .protected⟩]

/-- The graph policy used by the Cedar comparison. main is protected and
scratch is unprotected. Both groups may create a scratch branch. -/
def forkRules : List Rule := [
  { members := ["member"], actions := [.read, .change], source := some (.only .unprotected) },
  { members := ["member"], actions := [.branchCreate, .branchMerge],
    target := some (.only .unprotected) },
  { members := ["other"], actions := [.read], source := some .any },
  { members := ["other"], actions := [.branchCreate], target := some (.only .unprotected) }]

def forkPolicy := compile forkRules

def fromMain (op : Operation) : Edge := ⟨op, .protected, .unprotected⟩

def blind : Policy := [⟨["writer"], .branchCreate, .any, .any⟩]

def exportOnly : Policy := [⟨["writer"], .branchCreate, .any, .only .unprotected⟩,
                             ⟨["writer"], .exportData, .only .unprotected, .any⟩]

/-- A static check must consider all of an actor's groups together. -/
def overlapping : List Rule := [
  { members := ["member"], actions := [.branchCreate], target := some (.only .unprotected) },
  { members := ["member", "other"], actions := [.read], source := some (.only .unprotected) }]

end Omnigraph
