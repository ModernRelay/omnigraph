import Lean
import GQ.Spec.Run
import GQ.Proof.Bind
import GQ.Proof.Bounds
import GQ.Wire.Schema

/-!
The audit: what the build checks about the library as a whole, beyond each
proof.

* **No assumption.** Every declaration of the library depends on Lean's three
  standard axioms at most (`propext`, `Quot.sound`, `Classical.choice`). A
  `sorry` is the axiom `sorryAx`, an `axiom` is itself, and `native_decide`
  asserts an axiom per use, so each one fails this check wherever in the
  library it is written.
* **Nothing left out.** Every `.lean` file under `GQ/` is a module this file
  imports, so a proof file dropped from the build is a failure and not a
  proof that silently stopped being checked.

Both are properties of every declaration and every file, read from the
environment and the directory, so neither needs a list kept by hand.
-/

namespace GQ.Audit

open Lean Elab Command

/-- The axioms a declaration of this library may depend on. -/
def standardAxioms : List Name := [``propext, ``Quot.sound, ``Classical.choice]

/-- The modules of this library the environment holds. -/
private def libraryModules (env : Environment) : Array Name :=
  env.header.moduleNames.filter (`GQ).isPrefixOf

/-- Every `.lean` file under `dir`, as the module it declares. -/
private partial def modulesUnder (dir : System.FilePath) (module : Name) : IO (Array Name) := do
  let mut found := #[]
  for entry in ← dir.readDir do
    if ← entry.path.isDir then
      found := found ++ (← modulesUnder entry.path (module.str entry.fileName))
    else if entry.path.extension == some "lean" then
      found := found.push (module.str (entry.path.fileStem.getD entry.fileName))
  pure found

/-- `#audit_library`: fails unless every declaration of the library depends on
the standard axioms alone and every file under `GQ/` is imported here. -/
elab "#audit_library" : command => do
  let env ← getEnv
  let modules := libraryModules env
  -- Nothing left out.
  let here ← getMainModule
  let files ← modulesUnder "GQ" `GQ
  let missing := files.filter fun file => file != here && !modules.contains file
  unless missing.isEmpty do
    throwError "these files under GQ/ are not imported by {here}, so nothing checks them: {missing}"
  -- No assumption.
  let mut audited : Nat := 0
  let mut used : NameSet := {}
  let mut offenders : Array (Name × Array Name) := #[]
  for (name, _) in env.constants.map₁.toList do
    let some index := env.getModuleIdxFor? name | continue
    unless (`GQ).isPrefixOf env.header.moduleNames[index.toNat]! do continue
    audited := audited + 1
    let axioms ← liftCoreM (collectAxioms name)
    used := axioms.foldl (init := used) fun set ax => set.insert ax
    let foreign := axioms.filter fun ax => !standardAxioms.contains ax
    unless foreign.isEmpty do
      offenders := offenders.push (name, foreign)
  unless offenders.isEmpty do
    throwError "these declarations depend on more than the standard axioms \
      (a `sorry`, an `axiom` or a `native_decide`): {offenders.toList.take 20}"
  logInfo m!"audited {audited} declarations of {modules.size} modules: \
    no `sorry`, no `axiom`, no `native_decide`; axioms used: {used.toList}"

#audit_library

end GQ.Audit
