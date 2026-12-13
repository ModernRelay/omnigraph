import Transitions

/-! Same cutover as the Rust policy comparison. Every class occurs.
The member keeps read through a second group. The viewer never had
creation rights and loses sight of draft when it becomes protected.
Only export makes the inherited snapshot newly visible to the other actor.
The operator loses graph-wide read and cannot create or delete main. -/
open Omnigraph Omnigraph.Temporal Omnigraph.Transitions

private def pair : Class → String
  | none => "-"
  | some (old, new) =>
    let mark := fun b => if b == Branch.protected then "p" else "u"
    mark old ++ mark new

def main : IO Unit := do
  let ordinary := some (Scope.only .unprotected)
  let read : Rule := { members := ["member"], actions := [.read], source := ordinary }
  let common : List (Key × Rule) := [
    (("read", "readers"), { read with members := ["member", "viewer"] }),
    (("merge", "team"), { read with actions := [.branchMerge], target := ordinary })]
  let old : Bundle := ⟨common ++ [
    (("also", "team"), read),
    (("fork", "team"), { members := ["member"], actions := [.branchCreate], target := ordinary }),
    (("inspect", "ops"), { members := ["operator"], actions := [.read, .exportData] })],
    ["main", "old"]⟩
  let new : Bundle := ⟨common ++ [
    (("export", "others"), { members := ["other"], actions := [.exportData], source := ordinary }),
    (("manage", "ops"), { members := ["operator"], actions := [.branchCreate, .branchDelete] })],
    ["main", "draft"]⟩
  let before := run (start old.view) [
    .create "member" "main" "scratch",
    .create "member" "main" "draft",
    .create "member" "draft" "copy"]
  let forks : List Fork := [⟨"scratch", 1, "main", 1⟩, ⟨"draft", 2, "main", 1⟩, ⟨"copy", 3, "draft", 1⟩]
  let mut rows := []
  for who in (participants old.view.grants ++ participants new.view.grants).eraseDups do
    for (a, name) in actions do
      if a.resource != .graph then continue
      for s in slots old new a.axis.usesSource do
        for t in slots old new a.axis.usesTarget do
          if !eligible old new a s t then continue
          let some change := permission old new who a s t | continue
          let result := match change with
            | .gained => "gained"
            | .lost => "lost"
            | .retained => "retained"
          rows := s!"{who} {name} {pair s} {pair t} {result} review={requiresReview a s change}" :: rows
    for fork in forks do
      let some change := observe before new.view who fork | continue
      let result := if change == .exposed then "exposed" else "retained"
      rows := s!"{who} fork {fork.origin} {fork.name} {result}" :: rows
  for row in rows.mergeSort do IO.println row
