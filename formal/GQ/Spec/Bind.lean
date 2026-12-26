import GQ.Spec.Expr

/-!
Binding: which written value a declared parameter accepts, and the value it
then holds (invariant 9: binding validates every declared parameter,
including an unused one; the query language RFC and the user guide state the rule for
a missing argument, a default and null).

This file is the rule, stated once. It has three parts, and nothing outside
it decides whether an argument binds.

**1. What a scalar kind accepts** (`ScalarType.accepts`, the table):

| Declared | A written value that is |
|---|---|
| `String` | a String |
| `Bool` | a Bool |
| `I32`, `I64`, `U32`, `U64` | an integer in the type's range, or a finite float with no fractional part in that range |
| `F32` | an integer or a finite float whose nearest binary32 is finite; it binds as that binary32, rounded once from the written value |
| `F64` | an integer or a finite float |
| `Date` | a Date literal whose spelling is a date |
| `DateTime` | a DateTime literal whose spelling is an instant, to the millisecond |
| `Blob` | a String, the object's URI |

**2. What a declared form accepts** (`bindValue`):

| Declared | A written value that is |
|---|---|
| `T` | one value `T`'s row accepts; never a list |
| `[T]` | a list whose every element `T`'s row accepts, or is null (`ScalarType.nullElement`); never a value that is no list |
| `Vector(n)` | a list of exactly `n` numbers, each accepted as `F32`; no null element |
| any of them with `?` | also null |
| any of them without `?` | never null |

**3. Which value a declaration takes** (`bindParams`): the caller's argument,
an explicit null included; else the declared default; else null where the
declaration is nullable; a declaration with none of the three is refused. An
argument no declaration names binds nothing and is not judged. The reserved
name `now()` reads cannot be bound.

A `Date` or `DateTime` argument reaches this file as the instant the
compiler's one parse reads from its spelling, or as a literal holding none
where that parse refuses the spelling (`Literal.date none`).

Three rows are the engine's behaviour today where the RFC says nothing:
a whole float for an integer parameter, a null element in a list, and the two
exceptions to it for `[Date]` and `[DateTime]`.
-/

namespace GQ

/-- One shape of written value a scalar kind accepts. -/
inductive Shape where
  /-- A String. -/
  | string
  /-- A Bool. -/
  | bool
  /-- An integer from `lo` to `hi`. -/
  | integer (lo hi : Int)
  /-- A finite float with no fractional part, from `lo` to `hi`. -/
  | wholeFloat (lo hi : Int)
  /-- An integer or a finite float that is finite at `width`. -/
  | number (width : FloatWidth)
  /-- A Date literal whose spelling is a date. -/
  | date
  /-- A DateTime literal whose spelling is an instant. -/
  | dateTime
  deriving DecidableEq, Repr

/-- **The binding table**: the shapes of written value each scalar kind
accepts. A vector is a declared form with a row of its own in `bindValue`,
not a kind an element can have, so its row here is empty. -/
def ScalarType.accepts : ScalarType → List Shape
  | .string => [.string]
  | .bool => [.bool]
  | .f32 => [.number .single]
  | .f64 => [.number .double]
  | .date => [.date]
  | .dateTime => [.dateTime]
  | .blob => [.string]
  | .vector _ => []
  | integer =>
    match integer.integerRange? with
    | some (lo, hi) => [.integer lo hi, .wholeFloat lo hi]
    | none => []

/-- Whether a list of this kind accepts a null element. Every list does but
two: a `[DateTime]` never, and a `[Date]` only where the list itself is
nullable. -/
def ScalarType.nullElement (kind : ScalarType) (listNullable : Bool) : Bool :=
  match kind with
  | .dateTime => false
  | .date => listNullable
  | _ => true

/-- A float at a width, when it is finite there. -/
def finiteAt (kernels : Kernels) (width : FloatWidth) (bits : UInt64) :
    Except Error (Option Atom) := do
  let bits ← if width == .single then kernels.floatToSingle bits else pure bits
  pure (if Bits.isFinite bits then some (.float bits) else none)

/-- The atom a written value binds as under one shape; none where it has not
that shape. -/
def Shape.bind (kernels : Kernels) : Shape → Literal → Except Error (Option Atom)
  | .string, .string s => pure (some (.str s))
  | .bool, .bool b => pure (some (.bool b))
  | .integer lo hi, .integer i => pure (if lo ≤ i ∧ i ≤ hi then some (.int i) else none)
  | .wholeFloat lo hi, .float bits =>
    pure ((Bits.whole? bits).bind fun i => if lo ≤ i ∧ i ≤ hi then some (.int i) else none)
  | .number width, .integer i => do
    finiteAt kernels width (← kernels.floatOfInt (width == .single) i)
  | .number width, .float bits =>
    if Bits.isFinite bits then finiteAt kernels width bits else pure none
  | .date, .date (some days) => pure (some (.date days))
  | .dateTime, .dateTime (some millis) => pure (some (.dateTime millis))
  | _, _ => pure none

/-- A written value under a list of shapes: the first that accepts it. -/
def bindShapes (kernels : Kernels) : List Shape → Literal → Except Error (Option Atom)
  | [], _ => pure none
  | shape :: rest, written => do
    match ← shape.bind kernels written with
    | some atom => pure (some atom)
    | none => bindShapes kernels rest written

/-- A written value at a scalar kind: the atom the kind's row binds it as. -/
def bindScalar (kernels : Kernels) (kind : ScalarType) (written : Literal) :
    Except Error (Option Atom) :=
  bindShapes kernels kind.accepts written

/-- Every element bound, or none where one is refused. -/
def bindElements (element : Literal → Except Error (Option Atom)) :
    List Literal → Except Error (Option (List Atom))
  | [] => pure (some [])
  | item :: rest => do
    match ← element item with
    | none => pure none
    | some atom =>
      match ← bindElements element rest with
      | none => pure none
      | some atoms => pure (some (atom :: atoms))

/-- A parameter's declared form: one value, any number of values, or a
vector. The three are apart by construction: no predicate decides between
"a float" and "a vector". -/
inductive Declared where
  | one (kind : ScalarType)
  | many (kind : ScalarType)
  | vector (dim : Nat)
  deriving DecidableEq, Repr

/-- The form a declared type has. A list of Blobs can be declared, and no
written value is a Blob in a list; the grammar declares no list of vectors.
The rule gives neither a row. -/
def PropType.declared (ty : PropType) : Except Error Declared :=
  match ty.scalar, ty.list with
  | .vector dim, false => pure (.vector dim)
  | .vector _, true => unsupported "a parameter declared as a list of vectors"
  | .blob, true => unsupported "a parameter declared as a list of Blobs"
  | kind, false => pure (.one kind)
  | kind, true => pure (.many kind)

/-- A written value at a declared form: the value it binds, none where the
form does not accept it. -/
def Declared.bind (kernels : Kernels) (listNullable : Bool) :
    Declared → Literal → Except Error (Option Value)
  | .one kind, written => do pure ((← bindScalar kernels kind written).map Value.atom)
  | .many kind, .list items => do
    let element (item : Literal) : Except Error (Option Atom) :=
      match item with
      | .null => pure (if kind.nullElement listNullable then some .null else none)
      | written => bindScalar kernels kind written
    pure ((← bindElements element items).map Value.list)
  | .vector dim, .list items =>
    if items.length = dim then do
      pure ((← bindElements (Shape.bind kernels (.number .single)) items).map Value.list)
    else pure none
  | .many _, _ | .vector _, _ => pure none

/-- A written value at a parameter's declared type: the value it binds, or
none where the type does not accept it. -/
def bindValue (kernels : Kernels) (ty : PropType) (written : Literal) :
    Except Error (Option Value) :=
  match written with
  | .null => pure (if ty.nullable then some .null else none)
  | written => do (← ty.declared).bind kernels ty.nullable written

/-- One declaration's value: the caller's argument, else the declared
default, else null where the declaration is nullable. A declaration with none
of the three is refused, and so is a value its declared type does not
accept. -/
def bindDeclaration (kernels : Kernels) (defaults args : List (String × Literal))
    (declaration : String × PropType) : Except Error (String × Value) :=
  let (name, ty) := declaration
  match (args.find? (·.1 == name)).orElse fun _ => defaults.find? (·.1 == name) with
  | some (_, written) =>
    match bindValue kernels ty written with
    | .error e => .error e
    | .ok (some bound) => .ok (name, bound)
    | .ok none => .error (.input s!"param '{name}': its declared type does not accept the value")
  | none =>
    if ty.nullable then .ok (name, Value.null)
    else .error (.input s!"parameter '{name}' not provided")

/-- Every declared parameter's value, used by the read or not
(`bindDeclaration`). An argument no declaration names is not judged. The
clock's reserved name cannot be bound. -/
def bindParams (kernels : Kernels) (clock : String) (params : List (String × PropType))
    (defaults : List (String × Literal)) (args : List (String × Literal)) :
    Except Error (List (String × Value)) :=
  if args.any (·.1 == clock) then
    .error (.input s!"param '{clock}': reserved for now() and cannot be bound")
  else mapExcept (bindDeclaration kernels defaults args) params

end GQ
