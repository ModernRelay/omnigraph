import Decisions

/-! Compare the executable model with the typed Rust loaders and their Cedar decisions. -/
open Omnigraph

private def scopes : List (String × Option Scope) := [
  ("none", none), ("any", some .any),
  ("protected", some (.only .protected)), ("unprotected", some (.only .unprotected))]

def main : IO Unit := do
  for (loader, k) in [("graph", Kind.graph), ("server", .server), ("cluster", .cluster)] do
    for (a, name) in actions do
      for (source, s) in scopes do
        for (target, t) in scopes do
          let rule : Rule := ⟨["member"], [a], s, t⟩
          let row := decisions k [("grant", rule)]
          IO.println s!"{loader} {name} {source}/{target} {row}"
  let ids := ["team-data", "team-branches", "others-data", "others-branches"]
  unless ids.length == forkRules.length && overlapping.length == 2 do
    throw (IO.userError "each fixture rule needs its original ID")
  IO.println s!"graph fork witness {decisions .graph (ids.zip forkRules)}"
  let shared := ["create", "read"].zip overlapping
  IO.println s!"graph overlapping groups {decisions .graph shared}"
  let rule := fun acts => ({ members := ["member"], actions := acts } : Rule)
  let duplicate := [("duplicate", rule [.read, .read])]
  IO.println s!"graph duplicate actions {decisions .graph duplicate}"
  let mixed := [("mixed", rule [.graphList, .configManage])]
  IO.println s!"cluster mixed actions {decisions .cluster mixed}"
  let separate := [("list", rule [.graphList]), ("manage", rule [.configManage])]
  IO.println s!"cluster separate rules {decisions .cluster separate}"
  -- Keep the empty subset valid with an unrelated inventory grant.
  let controls := [Action.configManage, .deploy, .policyManage, .infrastructureManage]
  for mask in [:2 ^ controls.length] do
    let grants := controls.zipIdx.filterMap fun (a, i) =>
      if mask.testBit i then some (s!"grant{i}", rule [a]) else none
    let bundle := ("list", rule [.graphList]) :: grants
    IO.println s!"cluster authority {mask} {decisions .cluster bundle}"
  let restricted := { rule [.read] with source := some (.only .protected) }
  IO.println s!"graph protected empty {decisions .graph [("read", restricted)] []}"
  -- Two rules match a protected read. The first one is lexically last.
  let reverse := [("z", restricted), ("a", rule [.read])]
  IO.println s!"graph reverse grants {decisions .graph reverse}"
  -- Export is the only observation. A protected merge target can be main,
  -- but a protected fork target needs another possible protected name.
  let exporter := { rule [.exportData] with source := some (.only .protected) }
  let publish := [("export", exporter), ("publish", rule [.branchCreate, .branchMerge])]
  IO.println s!"graph export merge {decisions .graph publish}"
  IO.println s!"graph export create {decisions .graph publish ["main", "release"]}"
  -- Neither same-class rule permits a cross-class transfer. Taking one
  -- condition from each would incorrectly produce an indirect read.
  let within := fun b => { rule [.branchCreate, .branchMerge] with
    source := some (.only b), target := some (.only b) }
  let diagonal := [("export", exporter), ("inside", within .protected),
                   ("outside", within .unprotected)]
  IO.println s!"graph transfer diagonal {decisions .graph diagonal ["main", "release"]}"
  -- Both directions, overlapping transfer and visibility grants, and a
  -- single rule granting two different ways to observe the same target.
  let both := { rule [.branchCreate, .branchMerge] with members := ["other", "member"] }
  let seen := { restricted with actions := [.read, .exportData] }
  let outside := { exporter with members := ["other"], source := some (.only .unprotected) }
  let allGrants := [("z", both), ("a", rule [.branchCreate]), ("seen", seen),
                    ("read", restricted), ("outside", outside)]
  IO.println s!"graph transfer reasons {decisions .graph allGrants ["main", "release"]}"
