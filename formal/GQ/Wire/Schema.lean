import Lean
import GQ.Oracle.Protocol

/-!
The wire schema: every wire type's constructors and their fields' names, read
from the type declarations themselves, so it cannot drift from them.

The types are the ones a `Request` or an `Answer` reaches. `wire-schema.json`
holds this value; the compiler's export and the bridge are tested against
that file, and so is this module's value, which the oracle also prints
(`gq-oracle --wire-schema`). A constructor or a field added on either side
fails that side's pin until the other follows.
-/

namespace GQ.Wire

open Lean Elab Meta

/-- The constructors of the inductive `type`, each with its fields' names and
types. A structure's one constructor is `mk`. -/
private def constructors (type : Name) :
    MetaM (List (String × List (String × Lean.Expr))) := do
  let info ← getConstInfoInduct type
  info.ctors.mapM fun ctor => do
    let ctorInfo ← getConstInfoCtor ctor
    forallTelescope ctorInfo.type fun args _ => do
      let fields ← (args.toList.drop ctorInfo.numParams).mapM fun arg => do
        let decl ← arg.fvarId!.getDecl
        pure (decl.userName.toString, decl.type)
      pure (ctor.getString!, fields)

/-- The wire types a value of `roots` holds: every inductive of the `GQ`
namespace a field's type names, transitively. -/
private partial def reach (pending : List Name) (seen : List Name) : MetaM (List Name) := do
  match pending with
  | [] => pure seen
  | type :: rest =>
    if seen.contains type then reach rest seen
    else
      let mut found : List Name := []
      for (_, fields) in ← constructors type do
        for (_, fieldType) in fields do
          for name in fieldType.getUsedConstants do
            if (`GQ).isPrefixOf name && (← getEnv).find? name matches some (.inductInfo _) then
              found := name :: found
      reach (found ++ rest) (type :: seen)

/-- `wire_schema% [T, …]`: the schema of everything the listed types hold, as
JSON text: `{type: {constructor: [field, …]}}`. -/
elab "wire_schema% " "[" roots:ident,* "]" : term => do
  let roots ← roots.getElems.toList.mapM fun id =>
    realizeGlobalConstNoOverloadWithInfo id.raw
  let types ← reach roots []
  let mut entries : List (String × Json) := []
  for type in types do
    let ctors ← constructors type
    entries := (type.getString!,
      Json.mkObj (ctors.map fun (name, fields) => (name, toJson (fields.map (·.1))))) :: entries
  pure (mkStrLit (Json.mkObj entries).pretty)

/-- Every wire type's constructors and fields. -/
def schema : String := wire_schema% [GQ.Oracle.Request, GQ.Oracle.Answer]

end GQ.Wire
