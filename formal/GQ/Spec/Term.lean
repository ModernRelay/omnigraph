import GQ.Spec.Value

/-!
The core IR (the query language RFC, section 2): the Lean mirror of
`crates/omnigraph-compiler/src/ir/core.rs` and of the bound expression it
holds (`ir/expr.rs`).

Every type here is a wire type: the compiler's `ir::wire` module writes it and
`GQ.Wire.Codec` derives its decoder from the declaration below, so a
constructor's name and its fields' names are the wire's. `formal/wire-schema.json`
lists them, and each side is tested against that file: a constructor or a field
added on one side fails that side's pin until the other follows.

A float (a literal, a declared recall, a fusion weight) is its binary64 bit
pattern, as in `GQ.Spec.Value`.
-/

namespace GQ

inductive ScalarType where
  | string | bool | i32 | i64 | u32 | u64 | f32 | f64 | date | dateTime
  | vector (dim : Nat)
  | blob
  deriving DecidableEq, Repr, Inhabited

/-- A float's width: binary32 or binary64. -/
inductive FloatWidth where
  | single | double
  deriving DecidableEq, Repr, Inhabited

namespace ScalarType

/-- The width of a float scalar, `F32` or `F64`. No other scalar is a float
scalar: a vector holds floats and is not one. -/
def floatWidth? : ScalarType → Option FloatWidth
  | .f32 => some .single
  | .f64 => some .double
  | _ => none

/-- The width of the floats a list of this scalar holds as elements, or a
vector holds as components: a float scalar's own, and binary32 for a vector. -/
def elementFloatWidth? : ScalarType → Option FloatWidth
  | .vector _ => some .single
  | scalar => scalar.floatWidth?

/-- The values an integer scalar holds, first to last. No other scalar is an
integer scalar. -/
def integerRange? : ScalarType → Option (Int × Int)
  | .i32 => some (-(2 ^ 31), 2 ^ 31 - 1)
  | .i64 => some (-(2 ^ 63), 2 ^ 63 - 1)
  | .u32 => some (0, 2 ^ 32 - 1)
  | .u64 => some (0, 2 ^ 64 - 1)
  | _ => none

end ScalarType

/-- A property's or a parameter's declared type. -/
structure PropType where
  scalar : ScalarType
  nullable : Bool
  list : Bool
  enumValues : Option (List String)
  deriving DecidableEq, Repr, Inhabited

/-- An expression's value type and nullability. -/
inductive ExprType where
  | value (scalar : ScalarType) (list : Bool) (nullable : Bool)
  | node (typeName : String) (nullable : Bool)
  | edge (typeName : String) (nullable : Bool)
  /-- The internal exact comparison carrier. -/
  | exactInteger (list : Bool) (nullable : Bool)
  deriving DecidableEq, Repr, Inhabited

/-- A column's type: a value, a node reference or an edge reference. -/
inductive Ty where
  | value (prop : PropType)
  | node (typeName : String) (nullable : Bool)
  | edge (typeName : String) (nullable : Bool)
  deriving DecidableEq, Repr, Inhabited

/-- One named column of a relation. -/
structure Col where
  name : String
  ty : Ty
  deriving DecidableEq, Repr, Inhabited

/-- `R[c1: t1, …, cn: tn]`. -/
structure RelTy where
  cols : List Col
  deriving DecidableEq, Repr, Inhabited

/-- A written constant. A `Date` and a `DateTime` are the instant the
compiler's one parse reads from the spelling, so two spellings of one instant
are one literal; one whose spelling that parse refuses holds no instant. The
type checker admits no such literal in a term, so only a caller's argument
can be one. -/
inductive Literal where
  | null
  | string (value : String)
  | integer (value : Int)
  | float (bits : UInt64)
  | bool (value : Bool)
  | date (days : Option Int)
  | dateTime (millis : Option Int)
  | list (items : List Literal)
  deriving Repr, Inhabited

inductive CompOp where
  | eq | ne | gt | lt | ge | le
  /-- Membership in a list. -/
  | contains
  | startsWith
  /-- Substring of a `String`. -/
  | stringContains
  deriving DecidableEq, Repr, Inhabited

inductive ArithOp where
  | add | sub | mul | div | rem
  deriving DecidableEq, Repr, Inhabited

inductive BinaryOp where
  | compare (op : CompOp)
  | and
  | or
  | arith (op : ArithOp)
  deriving DecidableEq, Repr, Inhabited

inductive AggFunc where
  | count | sum | avg | min | max | collect | stddev | percentile
  deriving DecidableEq, Repr, Inhabited

structure AggSignature where
  arg : ExprType
  result : ExprType
  deriving DecidableEq, Repr, Inhabited

inductive TermsMode where
  | all | any
  deriving DecidableEq, Repr, Inhabited

/-- The scalar registry's rows. `ifElse` and `coalesce` are the two lazy rows. -/
inductive ScalarFunc where
  | ifElse | coalesce | concat
  | matchTerms (mode : TermsMode)
  | list
  | lower | upper | trim | ltrim | rtrim | length | left | right | substring
  | abs | floor | ceil | round | sqrt | exp | ln | log10 | power
  | size | cast
  deriving DecidableEq, Repr, Inhabited

/-- The bound expression: the operand language of `Filter`, `Project`, `Group`
and `Order`. -/
inductive Expr where
  | propAccess (var : String) (property : String) (ty : ExprType)
  | nearest (var : String) (property : String) (query : Expr) (ty : ExprType)
  /-- A reference column of the row. -/
  | varRef (name : String) (ty : ExprType)
  | param (name : String) (ty : ExprType)
  | literal (value : Literal) (ty : ExprType)
  | aggregate (func : AggFunc) (distinct : Bool) (arg : Expr) (fraction : Option Expr)
      (signature : AggSignature)
  /-- A value column of the row. -/
  | aliasRef (name : String) (ty : ExprType)
  | binary (left : Expr) (op : BinaryOp) (right : Expr) (ty : ExprType)
  | not (expr : Expr) (ty : ExprType)
  | cast (expr : Expr) (ty : ExprType)
  | isNull (expr : Expr) (negated : Bool) (ty : ExprType)
  | neg (expr : Expr) (ty : ExprType)
  | call (func : ScalarFunc) (args : List Expr) (ty : ExprType)
  deriving Repr, Inhabited

/-- The type the compiler gave the expression. -/
def Expr.ty : Expr → ExprType
  | .propAccess _ _ ty | .nearest _ _ _ ty | .varRef _ ty | .param _ ty | .literal _ ty
  | .aliasRef _ ty | .binary _ _ _ ty | .not _ ty | .cast _ ty | .isNull _ _ ty | .neg _ ty
  | .call _ _ ty => ty
  | .aggregate _ _ _ _ signature => signature.result

/-- An edge's direction from the row's source column. -/
inductive Direction where
  | outward | inward | both
  deriving DecidableEq, Repr, Inhabited

structure EdgeMember where
  edgeType : String
  direction : Direction
  deriving DecidableEq, Repr, Inhabited

/-- An edge selector: a set of (edge type, direction) pairs. -/
inductive EdgeSelection where
  | named (member : EdgeMember)
  | alternation (members : List EdgeMember)
  | wildcard (members : List EdgeMember)
  deriving DecidableEq, Repr, Inhabited

def EdgeSelection.members : EdgeSelection → List EdgeMember
  | .named member => [member]
  | .alternation members | .wildcard members => members

/-- One aggregate of a `Group`; no `arg` counts rows. -/
structure Agg where
  func : AggFunc
  distinct : Bool
  arg : Option Expr
  fraction : Option Expr
  ty : Ty
  deriving Repr, Inhabited

/-- A `Cut`'s or a window's row count. -/
inductive Count where
  | literal (n : Nat)
  | param (name : String)
  deriving DecidableEq, Repr, Inhabited

/-- One order key: its direction and its written null placement. -/
structure OrderKey where
  expr : Expr
  descending : Bool
  nullsFirst : Option Bool
  deriving Repr, Inhabited

inductive ScoreKind where
  | distance | bm25
  deriving DecidableEq, Repr, Inhabited

structure LexicalQuery where
  text : Expr
  modeAll : Bool
  maxEdits : Expr
  deriving Repr, Inhabited

inductive ScoreQuery where
  | vector (query : Expr)
  | lexical (query : LexicalQuery)
  deriving Repr, Inhabited

/-- The thirteen operators, the term former `Call`, and the leaves `Unit`,
`Env` and `RecRef`. -/
inductive Term where
  | unit
  | env (cols : List Col)
  | scan (var : String) (ty : Ty)
  | expand (input : Term) (src : String) (dst : String) (srcType : String) (dstType : String)
      (edges : EdgeSelection) (minHops : Nat) (maxHops : Option Nat) (edgeVar : Option String)
  | filter (input : Term) (pred : Expr) (fails : Bool)
  | project (input : Term) (items : List (String × Expr)) (keep : Bool) (fails : Bool)
  | group (input : Term) (keys : List (String × Expr)) (aggs : List (String × Agg))
  | correlate (outer : Term) (inner : Term) (fails : Bool)
  | union (left : Term) (right : Term)
  | order (input : Term) (keys : List OrderKey)
  | cut (input : Term) (k : Count)
  | score (input : Term) (column : String) (property : String) (kind : ScoreKind)
      (query : ScoreQuery) (out : String)
  | approxTopK (input : Term) (column : String) (property : String) (query : Expr) (k : Count)
      (declaredRecall : Option UInt64) (out : String)
  | fuse (arms : List Term) (target : String) (k : Count) (weights : List UInt64) (out : String)
  | fix (name : String) (body : Term) (rounds : Option Nat) (lattice : List String)
  | recRef (name : String) (ty : RelTy)
  | call (name : String) (bindings : List (String × Expr)) (body : Term)
  deriving Repr, Inhabited

/-- A checked read: its parameters with their declared defaults, its term and
its result columns. -/
structure Read where
  name : String
  params : List (String × PropType)
  defaults : List (String × Literal)
  term : Term
  result : RelTy
  deriving Repr, Inhabited

namespace Term

/-- A term's column names, in column order. -/
def columns : Term → List String
  | .unit => []
  | .env cols => cols.map (·.name)
  | .scan var _ => [var]
  | .expand input _ dst _ _ _ _ _ edgeVar => columns input ++ [dst] ++ edgeVar.toList
  | .filter input _ _ | .order input _ | .cut input _ => columns input
  | .project input items keep _ =>
    items.foldl (fun out item => if item.1 ∈ out then out else out ++ [item.1])
      (if keep then columns input else [])
  | .group _ keys aggs => keys.map (·.1) ++ aggs.map (·.1)
  | .correlate outer inner _ =>
    (columns inner).foldl (fun out name => if name ∈ out then out else out ++ [name])
      (columns outer)
  | .union left _ => columns left
  | .score input _ _ _ _ out | .approxTopK input _ _ _ _ _ out => columns input ++ [out]
  | .fuse _ target _ _ out => [target, out]
  | .fix _ body _ _ | .call _ _ body => columns body
  | .recRef _ ty => ty.cols.map (·.name)

/-- Whether the term's rows are in a meaningful order: only `Order`, and
`Filter`, `Project` and `Cut` over an ordered input, produce an ordered
relation (section 2, `Order`); a `Call` is its inlined body. -/
def ordered : Term → Bool
  | .order _ _ | .cut _ _ => true
  | .filter input _ _ | .project input _ _ _ => ordered input
  | .call _ _ body => ordered body
  | _ => false

end Term

end GQ
