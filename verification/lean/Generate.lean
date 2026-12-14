import Decisions
import Lean.Data.Json

/-! Generate policies in Lean and send them through the actual Rust loaders.
Each row contains the loader name, compact JSON (a YAML subset) and expected
decisions. The seed and requested number of distinct valid policies head the file. -/
open Omnigraph Lean

private def groups := [("first", ["member"]), ("second", ["other"]), ("both", ["member", "other"])]

private def pick {α : Type} (xs : List α) : IO α := do
  let some choice := xs[← IO.rand 0 (xs.length - 1)]?
    | throw (IO.userError "empty generator domain")
  return choice

private def generateRule (k : Kind) (i : Nat) : IO NamedRule := do
  let (_, members) ← pick groups
  -- Cluster and server actions belong in separate rules.
  let a ← match k, i with
    | .cluster, 0 => pick ((actions.map Prod.fst).filter fun a => a.resource == .cluster)
    | .cluster, 1 => pure Action.graphList
    | _, _ => pick ((actions.map Prod.fst).filter fun a => k.accepts a.resource)
  let pickScope := fun (used : Bool) =>
    if used then pick [none, some Scope.any, some (.only .protected), some (.only .unprotected)]
    else pure none
  let source ← pickScope a.axis.usesSource
  let target ← pickScope a.axis.usesTarget
  let rule : Rule := { members, actions := [a], source, target }
  let mut chosen := [a]
  for (b, _) in actions do
    if a != b && a.resource == b.resource && rule.validFor k b then
      if (← IO.rand 0 3) == 0 then chosen := b :: chosen
  -- Cedar escapes quotes when displaying IDs. The raw reason must survive.
  let id := if i == 0 then "team's-rule" else s!"r{i}"
  return (id, { rule with actions := chosen })

private def encodeScope (field : String) (scope : Option Scope) : List (String × Json) :=
  match scope with
  | none => []
  | some .any => [(field, toJson "any")]
  | some (.only .protected) => [(field, toJson "protected")]
  | some (.only .unprotected) => [(field, toJson "unprotected")]

private def encodeRule (named : NamedRule) : Json :=
  let (id, r) := named
  let group := (groups.find? (·.2 == r.members)).get!.1
  let names := r.actions.map fun a => (actions.lookup a).get!
  let fields := [("actors", Json.mkObj [("group", toJson group)]), ("actions", toJson names)]
  let allow := fields ++ encodeScope "branch_scope" r.source ++
    encodeScope "target_branch_scope" r.target
  Json.mkObj [("id", toJson id), ("allow", Json.mkObj allow)]

private def encode (rules : List NamedRule) (names : List String) : String :=
  let members := Json.mkObj (groups.map fun (g, actors) => (g, toJson actors))
  (Json.mkObj [("version", toJson 1), ("groups", members), ("protected_branches", toJson names),
    ("rules", toJson (rules.map encodeRule))]).compress

private def generate (seed count : Nat) : IO Unit := do
  IO.setRandSeed seed
  IO.println s!"{seed} {count}"
  let mut seen : Std.HashSet String := {}
  -- Give the small management domains room for repetitions. Bound retries.
  for i in [:3 * count] do
    if seen.size == count then break
    let (loader, k) := match i % 10 with
      | 1 => ("server", Kind.server)
      | 2 => ("cluster", Kind.cluster)
      | _ => ("graph", Kind.graph)
    let names ← pick [[], ["main"], ["main", "release"]]
    -- Reverse the input so choosing the first matching rule disagrees with
    -- choosing the lowest ID whenever multiple rules match.
    let rules := (← (List.range (← IO.rand 2 6)).mapM (generateRule k)).reverse
    let input := encode rules names
    if seen.contains input then continue
    seen := seen.insert input
    let expected := decisions k rules names
    if expected == "rejected" then
      throw (IO.userError s!"seed {seed}, case {i}, invalid {loader} input {input}")
    IO.println s!"{loader}\t{input}\t{expected}"
    -- Add invalid cases without counting them toward the accepted sample.
    if seen.size % 5 == 1 then
      let bad : Rule := { members := ["member"], actions := match seen.size % 3 with
        | 0 => [.graphList, .configManage]
        | 1 => [.read, .read]
        | _ => [] }
      let invalid := ("invalid", bad) :: rules
      IO.println s!"{loader}\t{encode invalid names}\t{decisions k invalid names}"
  if seen.size != count then
    throw (IO.userError s!"seed {seed}, generated only {seen.size} distinct policies")

def main (args : List String) : IO Unit := do
  let [some seed, some count] := args.map String.toNat?
    | throw (IO.userError "expected SEED COUNT as natural numbers")
  if count == 0 then throw (IO.userError "COUNT must be positive")
  generate seed count
