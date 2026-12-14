import Invariants

/-! Compare the applied and proposed cluster constraints for both
resources in the same deployment. An empty graph bundle means unbound. -/
open Omnigraph Omnigraph.Transitions Omnigraph.Invariants

private def label : Constraint → String
  | .noIndirectReads => "no_indirect_reads"
  | .noNewGraphPermissions => "no_new_graph_permissions"
  | .noNewClusterPermissions => "no_new_cluster_permissions"

private def cluster (extra : List Action) : Bundle :=
  let rule := fun a => (((actions.lookup a).get!, "owners"), { members := ["alice"], actions := [a] : Rule })
  ⟨(.configManage :: extra).map rule, []⟩

private structure State where
  limits : List Constraint
  graph : Bundle
  policy : Bundle

def main : IO Unit := do
  let all := [Constraint.noIndirectReads, .noNewGraphPermissions, .noNewClusterPermissions]
  let read : Bundle := ⟨[(("see", "readers"), aliceRead)], ["main"]⟩
  let wider : Bundle := { read with rules := read.rules ++ [
    (("also", "creators"), aliceRead),
    (("clean", "creators"), { members := ["alice"], actions := [.reclaim] })] }
  let base : State := ⟨all, read, cluster []⟩
  let free := { base with limits := [] }
  let both : State := ⟨all, split, cluster [.graphList]⟩
  let openBoth := { both with limits := [] }
  let more : State := ⟨all, wider, cluster [.deploy]⟩
  let empty : State := { base with graph := ⟨[], []⟩ }
  let cases : List (String × Option State × State) := [
    ("bootstrap", none, both),
    ("off", some free, openBoth),
    ("enable", some free, both),
    ("remove", some base, openBoth),
    ("replace", some { base with limits := [.noNewGraphPermissions] },
      { both with limits := [.noNewClusterPermissions] }),
    ("existing", some openBoth, both),
    ("same", some base, base),
    ("narrow", some more, base),
    ("widen", some base, more),
    ("reclassify", some base, { base with graph := { read with protectedNames := [] } }),
    ("bind", some empty, base),
    ("unbind", some base, empty)]
  for (name, before, after) in cases do
    let old := before.getD ⟨[], ⟨[], []⟩, ⟨[], []⟩⟩
    for (k, resource, prior, next) in [(Kind.graph, "graph", old.graph, after.graph),
        (.cluster, "cluster", old.policy, after.policy)] do
      let bad := Invariants.violations prior next old.limits after.limits k before.isNone
      let result := if bad.isEmpty then "-" else String.intercalate "," (bad.map label)
      IO.println s!"{name} {resource} {result}"
  -- Even a graph policy permitting a transfer has no such operation on the
  -- catalogue. Only the branchless read of the second case widens access.
  let visible := { read with rules := read.rules ++ [(("catalogue", "readers"), { aliceRead with source := none })] }
  for (name, next) in [("scoped", split), ("visible", visible)] do
    let result := if noCatalogueGains empty.graph next then "-" else label .noNewGraphPermissions
    IO.println s!"{name} catalogue {result}"
