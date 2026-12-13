import Feed

/-! Expected HTTP observations for operations, live policy changes and feed replay.
The caller always addresses a live source and a fresh fork name. A merge or
load compares admission only. The server test checks the resulting rows. -/
open Omnigraph

private def emit (name who op : String) (allowed : Bool) (snapshot : Option Nat := none) :
    IO Unit := do
  let decision := if allowed then "allow" else "deny"
  let label ← match snapshot with
    | none => pure "-"
    | some 1 => pure "initial"
    | some 2 => pure "advanced"
    | some id => throw (IO.userError s!"unexpected fixture snapshot {id}")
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
  let change : Policy := [⟨["act-bruno"], .read, .any, .any⟩,
                          ⟨["act-bruno"], .change, .only .unprotected, .any⟩]
  emit "change" "act-bruno" "fork-load" (transfer change "act-bruno" (fromMain .forkLoad))
  emit "change" "act-bruno" "existing-load" (changes change "act-bruno" .unprotected)
  emit "change" "act-bruno" "query-loaded" (reads change "act-bruno" .unprotected)

  -- The main and release names are protected. The operator created team
  -- at the initial head before this reader begins.
  let scratch := some (Scope.only .unprotected)
  let p := compile [
    { members := ["member"], actions := [.branchCreate, .branchMerge],
      source := scratch, target := scratch },
    { members := ["member"], actions := [.change], source := scratch },
    { members := ["member"], actions := [.read] }]
  let names := ["main", "release"]
  let heads : Heads := fun n => if n == "team" then some 1 else initial n
  let observe := emit "scoped" "member"
  let admit := transfer p "member"
  for (op, src, dst) in [("create-default", "main", "scratch"),
                          ("create-protected", "team", "release"), ("create", "team", "scratch")] do
    let result := fork (transfer p) names "member" heads src dst
    emit "scoped" "member" op result.isSome (result.bind (· dst))
  observe "fork-main" (admit (fromMain .forkLoad))
  observe "fork-team" (admit ⟨.forkLoad, .unprotected, .unprotected⟩)
  let recorded : Heads := fun n => if n == "loaded" then some 2 else heads n
  let copy := fork (transfer p) names "member" recorded "loaded" "copy"
  emit "scoped" "member" "commit-start" copy.isSome (copy.bind (· "copy"))
  observe "preview" (preview p "member" .protected .unprotected)
  observe "merge-main" (admit (fromMain .merge))
  observe "merge-loaded" (admit ⟨.merge, .unprotected, .unprotected⟩)

private def groups : IO Unit := do
  let overlap := compile overlapping
  query "overlap" overlap "member" initial "main"
  let _ ← create "overlap" overlap "other"
  let after ← create "overlap" overlap "member"
  for actor in ["member", "other"] do
    query "overlap" overlap actor after "scratch"
  let creator : Policy := [⟨["act-bruno"], .branchCreate, .any, .only .unprotected⟩]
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
    ⟨["act-full", "act-invoke", "act-invokeonly"], .invokeQuery, .any, .any⟩,
    ⟨["act-full", "act-invoke", "act-noinvoke"], .read, .any, .any⟩,
    ⟨["act-full"], .change, .any, .any⟩]
  for actor in ["act-full", "act-invoke", "act-invokeonly", "act-noinvoke"] do
    emit "stored" actor "read" (invoke p actor .protected false)
    emit "stored" actor "change" (invoke p actor .protected true)

open Omnigraph.Temporal in
private def changesOverTime : IO Unit := do
  let observe := fun (s : State) (stage who op branch : String) => do
    unless (s.heads branch).isSome do throw (IO.userError s!"missing fixture branch {branch}")
    let result := if op == "export" then s.exportRows who branch else s.query who branch
    emit stage who s!"{op}-{branch}" result.isSome result
  let createBranch := fun (s : State) (stage who branch : String) => do
    let after := s.create who "main" branch
    emit stage who s!"create-{branch}" after.isSome (after.bind (·.heads branch))
    return after.getD s
  let mut s := start (deployment ["readers", "creators"])
  observe s "initial" "member" "query" "main"
  s ← createBranch s "initial" "member" "scratch"
  observe s "initial" "member" "query" "scratch"
  s := step s (.publish "main" 2)
  observe s "advanced" "operator" "query" "main"
  observe s "advanced" "member" "query" "scratch"
  s := step s (.install (deployment ["readers"]))
  s ← createBranch s "revoked" "member" "again"
  observe s "revoked" "member" "query" "main"
  observe s "revoked" "member" "query" "scratch"
  s := step s (.install (deployment ["readers"] ["main", "scratch"]))
  observe s "reclassified" "member" "query" "scratch"
  s := step s (.install (deployment ["readers"]))
  observe s "restored" "member" "query" "scratch"
  s := step s (.install (deployment ["exporters"]))
  observe s "export-only" "member" "query" "scratch"
  observe s "export-only" "member" "export" "scratch"
  s := step s (.install (deployment ["alternate"]))
  observe s "alternate" "member" "export" "scratch"
  s := step s (.install (deployment []))
  observe s "removed" "member" "query" "scratch"
  observe s "removed" "member" "export" "scratch"
  s := step s (.install (deployment ["creators"]))
  s ← createBranch s "blind" "member" "sealed"
  observe s "blind" "member" "query" "sealed"
  s := step s (.install (deployment ["readers"]))
  observe s "later" "member" "query" "main"
  observe s "later" "member" "query" "sealed"
  observe s "retained" "member" "query" "scratch"
  s := step s (.retire "scratch")
  s ← createBranch s "reused" "operator" "scratch"
  observe s "reused" "member" "query" "scratch"

open Omnigraph.Feed Omnigraph.Temporal in
private def feedOverTime : IO Unit := do
  let observe := fun (v : View) (stage : String) (history : List Block) => do
    let page := poll v "member" "scratch" 1 history
    emit stage "member" "feed-scratch" page.isSome (page.bind (·.blocks.head?.map Block.id))
    return page.map Page.pending
  let readable := deployment ["readers"] []
  let some rest ← observe readable "feed-open" [⟨1, "main", 1⟩, ⟨2, "main", 1⟩]
    | throw (IO.userError "missing feed cursor")
  let _ ← observe (deployment ["readers"]) "feed-revoked" rest
  let _ ← observe readable "feed-restored" rest

open Omnigraph.Feed in
private def feedReplay : IO Unit := do
  let view : Temporal.View := ⟨[⟨["act-agent"], .read, .only .unprotected, .any⟩,
                               ⟨["act-ada"], .read, .any, .any⟩], ["main", "review"]⟩
  let observe := fun (who stage branch : String) (budget : Nat) (history : List Block) => do
    let result := poll view who branch budget history
    let state := match result with
      | none => "deny"
      | some (.midBlock ..) => "partial"
      | some (.boundary _ []) => "caught-up"
      | some (.boundary ..) => "boundary"
    let rows := result.map fun p =>
      String.intercalate "," (p.blocks.map fun b => s!"{b.author}:{b.rows}")
    IO.println s!"feed {who} {stage} {state} {rows.getD "-"}"
    return result.map Page.pending
  let tail : List Block := [⟨4, "scratch", 1⟩]
  let afterMain : List Block := ⟨2, "public", 3⟩ :: ⟨3, "review", 1⟩ :: tail
  let history := ⟨1, "main", 1⟩ :: afterMain
  for who in ["act-agent", "act-ada"] do
    let _ ← observe who "beginning" "scratch" 100 history
  let agent := observe "act-agent"
  let some token ← agent "after-main" "scratch" 2 afterMain
    | throw (IO.userError "missing page token")
  let some cursor ← agent "resume-2" "scratch" 2 token
    | throw (IO.userError "missing feed cursor")
  let _ ← agent "resume-1" "scratch" 1 token
  let _ ← agent "cursor" "scratch" 100 cursor
  let _ ← agent "after-fork" "scratch" 100 tail
  let _ ← agent "requested-denied" "review" 100 []

def main : IO Unit := do
  transfers
  groups
  invocations
  changesOverTime
  feedOverTime
  feedReplay
