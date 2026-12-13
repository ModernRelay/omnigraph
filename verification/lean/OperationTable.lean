import Operations

/-! Expected observations for the HTTP policy suite's lean_operation_table.
The caller always addresses a live source and a fresh fork name. A merge or
load compares admission only. The server test checks the resulting rows. -/
open Omnigraph

private def emit (name who op : String) (allowed : Bool) (snapshot : Option Nat := none) :
    IO Unit := do
  let decision := if allowed then "allow" else "deny"
  let label := match snapshot with
    | none => "-"
    | some 1 => "initial"
    | some _ => "advanced"
  IO.println s!"{name} {who} {op} {decision} {label}"

private def query (name : String) (p : Policy) (who : Actor) (heads : Heads) (branch : String) :
    IO Unit := do
  unless (heads branch).isSome do throw (IO.userError s!"missing fixture branch {branch}")
  let observed := queryHead p ["main"] who heads branch
  emit name who s!"query-{branch}" observed.isSome observed

private def exportRows (name : String) (p : Policy) (who : Actor) (branch : String) : IO Unit :=
  emit name who s!"export-{branch}" (allows p who .exportData (some (classify ["main"] branch)) none)

private def create (name : String) (p : Policy) (who : Actor) : IO Heads := do
  let after := fork (transfer p) ["main"] who initial "main" "scratch"
  emit name who "create" after.isSome (after.bind (· "scratch"))
  return after.getD initial

private def transfers : IO Unit := do
  let queryFork := query "fork" forkPolicy
  queryFork "other" initial "main"
  queryFork "member" initial "main"
  exportRows "fork" forkPolicy "member" "main"
  let after ← create "fork" forkPolicy "member"
  queryFork "member" after "scratch"
  let later : Heads := fun b => if b == "main" then some 2 else after b
  queryFork "other" later "main"
  queryFork "member" later "scratch"
  queryFork "member" later "main"
  exportRows "fork" forkPolicy "member" "main"
  for actor in ["other", "member"] do
    emit "fork" actor "preview" (preview forkPolicy actor .protected .unprotected)
    emit "fork" actor "merge" (transfer forkPolicy actor (fromMain .merge))
  emit "fork" "member" "query-scratch" (reads forkPolicy "member" .unprotected)
  for actor in ["other", "member"] do
    emit "fork" actor "fork-load" (transfer forkPolicy actor (fromMain .forkLoad))
  emit "fork" "member" "query-loaded" (reads forkPolicy "member" .unprotected)

  -- The grants of act-bruno in the existing POLICY_YAML fixture.
  let change : Policy := [⟨["act-bruno"], .read, .any⟩,
                          ⟨["act-bruno"], .change, .only .unprotected⟩]
  emit "change" "act-bruno" "fork-load" (transfer change "act-bruno" (fromMain .forkLoad))
  emit "change" "act-bruno" "existing-load" (changes change "act-bruno" .unprotected)
  emit "change" "act-bruno" "query-loaded" (reads change "act-bruno" .unprotected)

private def groups : IO Unit := do
  let overlap := compile overlapping
  query "overlap" overlap "member" initial "main"
  let _ ← create "overlap" overlap "other"
  let after ← create "overlap" overlap "member"
  for actor in ["member", "other"] do
    query "overlap" overlap actor after "scratch"
  let creator : Policy := [⟨["act-bruno"], .branchCreate, .only .unprotected⟩]
  for (name, p, who) in [("creator", creator, "act-bruno"), ("blind", blind, "writer"),
                         ("export", exportOnly, "writer")] do
    query name p who initial "main"
    exportRows name p who "main"
    let heads ← create name p who
    query name p who heads "scratch"
    exportRows name p who "scratch"

private def invocations : IO Unit := do
  -- INVOKE_POLICY_YAML in the shared server fixtures.
  let p : Policy := [
    ⟨["act-full", "act-invoke", "act-invokeonly"], .invokeQuery, .any⟩,
    ⟨["act-full", "act-invoke", "act-noinvoke"], .read, .any⟩,
    ⟨["act-full"], .change, .any⟩]
  for actor in ["act-full", "act-invoke", "act-invokeonly", "act-noinvoke"] do
    emit "stored" actor "read" (invoke p actor .protected false)
    emit "stored" actor "change" (invoke p actor .protected true)

def main : IO Unit := do
  transfers
  groups
  invocations
