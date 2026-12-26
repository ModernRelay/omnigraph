import Lean.Data.Json
import GQ.Spec.Eval

/-!
The wire codec: each wire type's JSON decoder and encoder, derived from its
declaration in `GQ.Spec`, so the Lean type is the format. A nullary
constructor is its name; a constructor with fields is `{"name": {field: …}}`;
a structure is an object; a pair is a two-element array.

A derived decoder refuses a constructor it does not know and a field that is
missing. It ignores a field it does not know, which is why the constructor and
field sets are pinned against `wire-schema.json` (`GQ.Wire.Schema`).
-/

namespace GQ

open Lean (FromJson ToJson)

deriving instance FromJson, ToJson for Atom, Value
deriving instance FromJson, ToJson for ScalarType, PropType, ExprType, Ty, Col, RelTy
deriving instance FromJson, ToJson for Literal
deriving instance FromJson, ToJson for CompOp, ArithOp, BinaryOp, AggFunc, AggSignature
deriving instance FromJson, ToJson for TermsMode, ScalarFunc
deriving instance FromJson, ToJson for Expr
deriving instance FromJson, ToJson for Direction, EdgeMember, EdgeSelection
deriving instance FromJson, ToJson for Agg, Count, OrderKey, ScoreKind, LexicalQuery, ScoreQuery
deriving instance FromJson, ToJson for Term
deriving instance FromJson, ToJson for Read
deriving instance FromJson, ToJson for Node, Edge, NodeTable, EdgeTable, SystemColumns, Snapshot

end GQ
