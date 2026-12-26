import GQ.Data.List
import GQ.Spec.Snapshot

/-!
Scalar expressions (the query language RFC, section 2, "Scalar expressions" and
"Arithmetic"): three-valued logic, the guards `and`, `or`, `if` and `coalesce`,
comparison, and arithmetic whose failures are typed errors that keep their
place.

Two things are parameters, collected in `Kernels`, so that no theorem depends
on them: IEEE arithmetic over bit patterns, and the registry's scalar rows
(`lower`, `round`, `sqrt`, …). The RFC assigns each row a kernel; the
evaluator asks only that a kernel is a function of its arguments.
-/

namespace GQ

/-- The run-time refusals of the RFC's `E` namespace. -/
inductive RuntimeCode where
  /-- `E1`: integer arithmetic left its type. -/
  | overflow
  /-- `E2`: a zero divisor. -/
  | zeroDivisor
  /-- `E3`: a float result that is not finite. -/
  | nonFinite
  /-- `E5`: an argument outside a function's domain. -/
  | domain
  /-- `E6`: a value a `cast` does not convert. -/
  | cast
  /-- `E7`: a recursion whose declared round budget ran out before its
  fixpoint. -/
  | rounds
  deriving DecidableEq, Repr, Inhabited

def RuntimeCode.code : RuntimeCode → String
  | .overflow => "E1"
  | .zeroDivisor => "E2"
  | .nonFinite => "E3"
  | .domain => "E5"
  | .cast => "E6"
  | .rounds => "E7"

/-- Why an evaluation returned no rows. -/
inductive Error where
  /-- A run-time refusal the read's text can raise. -/
  | runtime (code : RuntimeCode) (what : String)
  /-- A parameter the read cannot bind. -/
  | input (what : String)
  /-- A form this specification does not evaluate yet. Never an answer: the
  differential law counts it apart from agreement. -/
  | unsupported (what : String)
  deriving DecidableEq, Repr, Inhabited

/-- What the semantics is parameterized over. A kernel is a function of its
arguments and may refuse them (a kernel an executable does not carry answers
`Error.unsupported`). -/
structure Kernels where
  /-- An IEEE 754 operation on two binary64 bit patterns, computed and
  rounded in binary32 when `single`. -/
  floatArith : (single : Bool) → ArithOp → UInt64 → UInt64 → Except Error UInt64
  /-- The float nearest an integer, in binary32 when `single`. -/
  floatOfInt : (single : Bool) → Int → Except Error UInt64
  /-- A binary64 rounded to binary32. -/
  floatToSingle : UInt64 → Except Error UInt64
  /-- A registry row over evaluated arguments, their types and the call's. -/
  scalar : ScalarFunc → List Value → List ExprType → ExprType → Except Error Value

/-- What an expression is evaluated against: one snapshot, the bound
parameters, and the kernels. -/
structure Scope where
  snap : Snapshot
  kernels : Kernels
  params : List (String × Value)
  /-- The reserved parameter `now()` reads. Its value is one clock reading
  for the whole read, which comes from outside the snapshot. -/
  clock : String

def unsupported {α : Type} (what : String) : Except Error α := .error (.unsupported what)

namespace Scope

/-- A parameter's bound value, null for one the read does not bind. The
clock is refused unless a caller of the evaluator bound it. -/
def param (scope : Scope) (name : String) : Except Error Value :=
  match scope.params.find? (·.1 == name) with
  | some (_, v) => pure v
  | none =>
    if name == scope.clock then unsupported "`now()`, which reads a clock outside the snapshot"
    else pure .null

end Scope

/-- The float width of a scalar expression's type: an `F32` or an `F64`
scalar's. A list and a vector are no float scalar. -/
def ExprType.floatScalar? : ExprType → Option FloatWidth
  | .value scalar false _ => scalar.floatWidth?
  | _ => none

/-- The width of the floats a value of this type is made of: its own when it
is a float scalar, its elements' when it is a list of floats or a vector. -/
def ExprType.floatElements? : ExprType → Option FloatWidth
  | .value scalar _ _ => scalar.elementFloatWidth?
  | _ => none

/-- The integer range of an arithmetic result's type: its own when it is an
integer scalar, `I64`'s otherwise. -/
def ExprType.intRange : ExprType → Int × Int
  | .value scalar _ _ => scalar.integerRange?.getD (-(2 ^ 63), 2 ^ 63 - 1)
  | _ => (-(2 ^ 63), 2 ^ 63 - 1)

/-! ### Literals -/

/-- A literal's atom. `floats` is the width of the floats held where the
literal is written (a float scalar, a list of floats, a vector), none
elsewhere: an integer written there is that float and a float is held at that
width, each rounded once from its written value. -/
def Literal.atom (kernels : Kernels) (floats : Option FloatWidth) : Literal → Except Error Atom
  | .null => pure .null
  | .string s => pure (.str s)
  | .integer i =>
    match floats with
    | some width => do pure (.float (← kernels.floatOfInt (width == .single) i))
    | none => pure (.int i)
  | .float bits =>
    if floats == some .single then do pure (.float (← kernels.floatToSingle bits))
    else pure (.float bits)
  | .bool b => pure (.bool b)
  | .date (some days) => pure (.date days)
  | .dateTime (some millis) => pure (.dateTime millis)
  | .date none | .dateTime none =>
    unsupported "a Date or DateTime literal whose spelling is no instant"
  | .list _ => unsupported "a list literal that holds a list"

def literalValue (kernels : Kernels) (lit : Literal) (ty : ExprType) : Except Error Value :=
  let floats := ty.floatElements?
  match lit with
  | .list items => do pure (.list (← mapExcept (Literal.atom kernels floats) items))
  | other => do pure (.atom (← other.atom kernels floats))

/-! ### Property access -/

/-- `$x.property`: identity and endpoints through the system columns, a
declared property through the entity's stored row; null for a null reference,
an entity the snapshot does not hold, or a property it does not carry. -/
def propertyOf (snap : Snapshot) (v : Value) (property : String) : Value :=
  match v with
  | .ref edge _ type id =>
    if property == snap.system.id then .str id
    else if property == snap.system.edgeType then .str type
    else if edge then
      match snap.edge? type id with
      | none => .null
      | some e =>
        if property == snap.system.src then .str e.src
        else if property == snap.system.dst then .str e.dst
        else ((e.props.find? (·.1 == property)).map (·.2)).getD .null
    else
      match snap.node? type id with
      | none => .null
      | some n => ((n.props.find? (·.1 == property)).map (·.2)).getD .null
  | _ => .null

/-! ### Comparison -/

/-- The order a comparison reads: the value order, except that two floats
compare as IEEE 754 does, `-0.0` equal to `0.0`. An integer beside a float is
refused: the compiler makes that conversion an explicit `Cast` (invariant 9),
so a term that reaches it is not one the type checker lowers. -/
def compareAtoms (a b : Atom) : Except Error Ordering :=
  match a, b with
  | .float x, .float y =>
    if Bits.isNaN x || Bits.isNaN y then pure .eq
    else pure (compare (Bits.numericKey x) (Bits.numericKey y))
  | .int _, .float _ | .float _, .int _ =>
    unsupported "a comparison of an integer with a float without a Cast"
  | _, _ => pure (Value.cmp (.atom a) (.atom b))

def compareValues (a b : Value) : Except Error Ordering :=
  match a, b with
  | .atom x, .atom y => compareAtoms x y
  | _, _ => pure (Value.cmp a b)

/-- Whether `needle` occurs in `hay`, as a contiguous run of characters. -/
def isInfix (needle hay : List Char) : Bool :=
  match hay with
  | [] => needle.isEmpty
  | _ :: rest => needle.isPrefixOf hay || isInfix needle rest

def compareOp (op : CompOp) (l r : Value) : Except Error Value :=
  match op with
  | .contains =>
    match l, r with
    | .list _, .null => pure .null
    | .list items, .atom x => do
      let hits ← mapExcept (fun i => do
        pure (i != Atom.null && (← compareAtoms i x) == .eq)) items
      pure (.bool (hits.any id))
    | .str s, .str n => pure (.bool (isInfix n.toList s.toList))
    | _, _ => pure .null
  | .stringContains =>
    match l, r with
    | .str s, .str n => pure (.bool (isInfix n.toList s.toList))
    | _, _ => pure .null
  | .startsWith =>
    match l, r with
    | .str s, .str n => pure (.bool (n.toList.isPrefixOf s.toList))
    | _, _ => pure .null
  | .eq | .ne | .gt | .lt | .ge | .le =>
    if l.isNull || r.isNull then pure .null
    else do
      let o ← compareValues l r
      pure (.bool (match op with
        | .eq => o == .eq
        | .ne => o != .eq
        | .gt => o == .gt
        | .lt => o == .lt
        | .ge => o != .lt
        | .le => o != .gt
        | _ => false))

/-! ### Arithmetic -/

/-- A number as a float: an integer the nearest binary64. -/
def Kernels.asFloat (kernels : Kernels) : Value → Except Error (Option UInt64)
  | .int i => do pure (some (← kernels.floatOfInt false i))
  | .float bits => pure (some bits)
  | _ => pure none

/-- `+ - * / %` at the result type `ty`: null when an operand is; over
integers exact, with a zero divisor `E2` and a result outside the type `E1`,
division truncating toward zero; over floats IEEE, with a zero divisor `E2`
and a result that is not finite `E3`. -/
def arith (kernels : Kernels) (op : ArithOp) (l r : Value) (ty : ExprType) :
    Except Error Value :=
  if l.isNull || r.isNull then pure .null
  else
    match l, r, ty.floatScalar?.isSome with
    | .int a, .int b, false =>
      if (op == .div || op == .rem) && b == 0 then
        .error (.runtime .zeroDivisor "a divisor is zero")
      else
        let out : Int := match op with
          | .add => a + b
          | .sub => a - b
          | .mul => a * b
          | .div => a.tdiv b
          | .rem => a.tmod b
        let (lo, hi) := ty.intRange
        if lo ≤ out ∧ out ≤ hi then pure (.int out)
        else .error (.runtime .overflow "integer arithmetic overflowed its type")
    | _, _, _ => do
      match ← kernels.asFloat l, ← kernels.asFloat r with
      | some a, some b =>
        if (op == .div || op == .rem) && Bits.isZero b then
          .error (.runtime .zeroDivisor "a divisor is zero")
        else
          let out ← kernels.floatArith (ty.floatScalar? == some .single) op a b
          if Bits.isFinite out then pure (.float out)
          else .error (.runtime .nonFinite "a float result is not finite")
      | _, _ => pure .null

/-- A `Cast`: an integer to a float type, a float to `F32`; every other value
unchanged. -/
def castAtom (kernels : Kernels) (scalar : ScalarType) : Atom → Except Error Atom
  | .int i =>
    match scalar with
    | .f64 => do pure (.float (← kernels.floatOfInt false i))
    | .f32 => do pure (.float (← kernels.floatOfInt true i))
    | _ => pure (.int i)
  | .float bits =>
    match scalar with
    | .f32 => do pure (.float (← kernels.floatToSingle bits))
    | .i32 | .i64 | .u32 | .u64 => unsupported "a cast of a float to an integer"
    | _ => pure (.float bits)
  | other => pure other

def castValue (kernels : Kernels) (v : Value) (ty : ExprType) : Except Error Value :=
  match ty with
  | .value scalar list _ =>
    match v with
    | .list items =>
      if list then do pure (.list (← mapExcept (castAtom kernels scalar) items))
      else pure v
    | .atom a => do pure (.atom (← castAtom kernels scalar a))
  | _ => pure v

/-- The value a list builder holds at its element type: a float element of an
`F32` list at single precision. -/
def listElement (kernels : Kernels) (ty : ExprType) : Value → Except Error Atom
  | .atom (.int i) =>
    match ty.floatElements? with
    | some width => do pure (.float (← kernels.floatOfInt (width == .single) i))
    | none => pure (.int i)
  | .atom (.float bits) =>
    if ty.floatElements? == some .single then do pure (.float (← kernels.floatToSingle bits))
    else pure (.float bits)
  | .atom a => pure a
  | .list _ => unsupported "a list that holds a list"

/-! ### Evaluation -/

/-- The cell `name` of the row, or of the enclosing row where the row does
not bind it; null where neither does. -/
def column (row env : Row) (name : String) : Value :=
  ((row.get? name).orElse fun _ => env.get? name).getD .null

mutual

/-- An expression's value on `row`, inside the enclosing row `env`. -/
def evalExpr (scope : Scope) (row env : Row) : Expr → Except Error Value
  | .literal value ty => literalValue scope.kernels value ty
  | .param name _ => scope.param name
  | .varRef name _ | .aliasRef name _ => pure (column row env name)
  | .propAccess var property _ =>
    pure (propertyOf scope.snap (column row env var) property)
  | .not expr _ => do
    match ← evalExpr scope row env expr with
    | .bool b => pure (.bool !b)
    | _ => pure .null
  | .isNull expr negated _ => do
    let v ← evalExpr scope row env expr
    pure (.bool (v.isNull != negated))
  | .cast expr ty => do
    castValue scope.kernels (← evalExpr scope row env expr) ty
  | .neg expr ty => do
    match ← evalExpr scope row env expr with
    | .int i => arith scope.kernels .sub (.int 0) (.int i) ty
    | .float bits => pure (.float (Bits.neg bits))
    | _ => pure .null
  | .binary left op right ty => do
    let l ← evalExpr scope row env left
    match op with
    -- `and` and `or` are guards, left to right: the right side runs only
    -- where the left has not decided the answer, so it never fails there.
    | .and =>
      if l == .bool false then pure (.bool false)
      else
        match l, ← evalExpr scope row env right with
        | _, .bool false => pure (.bool false)
        | .bool true, .bool true => pure (.bool true)
        | _, _ => pure .null
    | .or =>
      if l == .bool true then pure (.bool true)
      else
        match l, ← evalExpr scope row env right with
        | _, .bool true => pure (.bool true)
        | .bool false, .bool false => pure (.bool false)
        | _, _ => pure .null
    | .compare op => do compareOp op l (← evalExpr scope row env right)
    | .arith op => do arith scope.kernels op l (← evalExpr scope row env right) ty
  | .call func args ty =>
    match func with
    -- The two lazy rows: `if` evaluates its condition and then only the
    -- branch it selects, `coalesce` its arguments up to the first non-null.
    | .ifElse =>
      match args with
      | [c, a, b] => do
        if (← evalExpr scope row env c).truthy then evalExpr scope row env a
        else evalExpr scope row env b
      | _ => unsupported "an `if` without three arguments"
    | .coalesce => evalFirst scope row env args
    | .concat => do
      let vals ← evalExprs scope row env args
      if vals.any Value.isNull then pure .null
      else
        match vals.mapM (fun v => match v with | .str s => some s | _ => none) with
        | some parts => pure (.str (String.join parts))
        | none => unsupported "a `concat` of a value that is not a String"
    | .list => do
      let vals ← evalExprs scope row env args
      pure (.list (← mapExcept (listElement scope.kernels ty) vals))
    | .matchTerms _ => unsupported "`match_terms`, which the search stage evaluates"
    | other => do
      let vals ← evalExprs scope row env args
      scope.kernels.scalar other vals (args.map Expr.ty) ty
  | .nearest .. => unsupported "a ranking as a scalar"
  | .aggregate .. => unsupported "an aggregate outside a group"

/-- Every argument, left to right, the first failure returned. -/
def evalExprs (scope : Scope) (row env : Row) : List Expr → Except Error (List Value)
  | [] => pure []
  | e :: rest => do
    let v ← evalExpr scope row env e
    let vs ← evalExprs scope row env rest
    pure (v :: vs)

/-- The first argument that is not null, null when none is; an argument
after it is not evaluated. -/
def evalFirst (scope : Scope) (row env : Row) : List Expr → Except Error Value
  | [] => pure .null
  | e :: rest => do
    let v ← evalExpr scope row env e
    if v.isNull then evalFirst scope row env rest else pure v

end

end GQ
