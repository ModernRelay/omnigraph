import Model

/-! Check the sensitivity of the fixed table. Each temporary program contains
the real executable model and table, with one function overridden on one input.
Proofs run on the unmodified model only. Compilation errors fail the test. -/
open Omnigraph

private def overrideFact (model name replacement : String) : IO String := do
  let [before, body] := model.splitOn s!"def {name} "
    | throw <| IO.userError s!"expected one definition of {name}"
  let definition :: rest := body.splitOn "\n\n"
    | throw <| IO.userError s!"missing body of {name}"
  return before ++ "private def original " ++ definition ++ "\n\n" ++
    "def " ++ name ++ " " ++ replacement ++ "\n\n" ++ String.intercalate "\n\n" rest

private def variants (model : String) : IO (Array (String × String)) := do
  let mut cases := #[]
  for (a, name) in actions do
    for axis in [Axis.source, .target, .both, .neither] do
      if axis != a.axis then
        let body := s!"(a : Action) : Axis := if a == {repr a} then {repr axis} else original a"
        cases := cases.push (s!"{name} → {repr axis}", ← overrideFact model "Action.axis" body)
    for k in [Kind.graph, .server, .cluster] do
      if k != a.resource then
        let body := s!"(a : Action) : Kind := if a == {repr a} then {repr k} else original a"
        cases := cases.push (s!"{name} → {repr k}", ← overrideFact model "Action.resource" body)
  for scope in [Scope.any, .only .protected, .only .unprotected] do
    for slot in [none, some Branch.protected, some .unprotected] do
      let body := s!"(s : Scope) (b : Slot) : Bool :=\n  " ++
        s!"if s == {repr scope} && b == {repr slot} then !(original s b) else original s b"
      cases := cases.push (s!"flip {repr scope} / {repr slot}",
        ← overrideFact model "Scope.admits" body)
  return cases

private def withoutImport (file header : String) : IO String := do
  let some body := (← IO.FS.readFile file).dropPrefix? header
    | throw <| IO.userError s!"unexpected import in {file}"
  return body.toString

def main (args : List String) : IO Unit := do
  let [out] := args | throw <| IO.userError "expected temporary output directory"
  let expected := (← IO.FS.readFile (out ++ "/rust.txt")).lines.toList.map (·.toString)
  let model ← IO.FS.readFile "Model.lean"
  let table := (← withoutImport "Decisions.lean" "import Model") ++
    (← withoutImport "DecisionTable.lean" "import Decisions")
  let program := out ++ "/Variant.lean"
  let mut survivors := #[]
  let cases ← variants model
  for (label, source) in #[("baseline", model)] ++ cases do
    IO.FS.writeFile program (source ++ table)
    let result ← IO.Process.output {
      cmd := "lean", args := #["-DwarningAsError=true", "--run", program] }
    unless result.exitCode == 0 do
      throw <| IO.userError s!"{label} failed to run\n{result.stderr}{result.stdout}"
    let actual := result.stdout.lines.toList.map (·.toString)
    unless actual.length == expected.length && !expected.isEmpty do
      throw <| IO.userError s!"{label} produced {actual.length} rows, expected {expected.length}"
    let changed := (expected.zip actual).find? fun (old, new) => old != new
    match changed with
    | some (row, _) =>
      let id := String.intercalate " " ((row.splitOn " ").take 3)
      if label == "baseline" then throw <| IO.userError s!"baseline differs at {id}"
      IO.println s!"{label} detected at {id}"
    | none =>
      if label != "baseline" then survivors := survivors.push label
  unless survivors.isEmpty do
    throw <| IO.userError s!"undetected mutations: {survivors}"
  IO.println s!"All {cases.size} mutations changed the decision table."
