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

/-- Already initialized cluster, ordinary identity-authorized policy edits.
Schema changes, bootstrap and storage-owner entry points are separate. -/
structure Installed where
  cluster : Policy
  graph : Policy

def manages (p : Installed) (who : Actor) : Bool :=
  allows p.cluster who .configManage none none

def edit (current candidate : Installed) (who : Actor) : Installed :=
  if manages current who then candidate else current

/-- Repeated proposals by an unprivileged caller cannot bootstrap authority,
even when a candidate would grant it. Another manager can change the policy. -/
theorem no_self_install {current : Installed} {who : Actor}
    (denied : manages current who = false) (edits : List Installed) :
    edits.foldl (fun state proposal => edit state proposal who) current = current := by
  induction edits with
  | nil => rfl
  | cons _ _ ih => simpa [edit, denied] using ih

/-- The graph admin action is reserved. Cluster management can change a
subsequent graph decision even without a direct read in the old policy. -/
theorem policy_authority :
    let old : Installed := ⟨[⟨["manager"], .configManage, .any, .any⟩], [⟨["owner"], .admin, .any, .any⟩]⟩
    let next := { old with graph := [⟨["manager"], .read, .any, .any⟩] }
    manages old "owner" = false ∧
    reads old.graph "manager" .protected = false ∧
    reads (edit old next "manager").graph "manager" .protected = true := by decide

end Omnigraph
