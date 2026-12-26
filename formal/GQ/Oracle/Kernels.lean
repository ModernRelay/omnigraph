import GQ.Spec.Expr

/-!
The kernels the oracle executable runs: IEEE arithmetic through Lean's native
`Float` and `Float32`, and the registry rows whose answer is exact in Lean.
A row that is not here answers `Error.unsupported`, which the differential law
counts apart from agreement: it never guesses.

Nothing in `GQ.Spec` or `GQ.Proof` imports this file. The theorems hold for
every `Kernels`, these among them.
-/

namespace GQ.Oracle

/-- A natural number as at most 64 significant bits and a binary exponent,
the dropped bits folded into the lowest kept one, so that one rounding of the
result to binary64 or binary32 is the correct rounding of the number. -/
def significand (n : Nat) : UInt64 × Nat :=
  let excess := n.log2 + 1 - 64
  if excess = 0 then (n.toUInt64, 0)
  else
    let kept := n >>> excess
    let sticky := if n % 2 ^ excess = 0 then 0 else 1
    ((kept ||| sticky).toUInt64, excess)

def floatOfInt (single : Bool) (i : Int) : UInt64 :=
  let (m, e) := significand i.natAbs
  let magnitude : Float :=
    if single then (m.toFloat32.scaleB e).toFloat else m.toFloat.scaleB e
  (if i < 0 then -magnitude else magnitude).toBits

def floatToSingle (bits : UInt64) : UInt64 :=
  (Float.ofBits bits).toFloat32.toFloat.toBits

def floatArith (single : Bool) (op : ArithOp) (a b : UInt64) : Except Error UInt64 :=
  if single then
    let x := (Float.ofBits a).toFloat32
    let y := (Float.ofBits b).toFloat32
    match op with
    | .add => pure (x + y).toFloat.toBits
    | .sub => pure (x - y).toFloat.toBits
    | .mul => pure (x * y).toFloat.toBits
    | .div => pure (x / y).toFloat.toBits
    | .rem => unsupported "`%` over floats, which this executable has no kernel for"
  else
    let x := Float.ofBits a
    let y := Float.ofBits b
    match op with
    | .add => pure (x + y).toBits
    | .sub => pure (x - y).toBits
    | .mul => pure (x * y).toBits
    | .div => pure (x / y).toBits
    | .rem => unsupported "`%` over floats, which this executable has no kernel for"

/-- The registry rows this executable answers: `length` (Unicode scalar
values), `size`, and `abs` over an integer or a float. -/
def scalar (func : ScalarFunc) (args : List Value) (_argTypes : List ExprType)
    (ty : ExprType) : Except Error Value :=
  match func, args with
  | .length, [.str s] => pure (.int s.length)
  | .length, [.null] => pure .null
  | .size, [.list items] => pure (.int items.length)
  | .size, [.null] => pure .null
  | .abs, [.int i] =>
    let out : Int := i.natAbs
    let (lo, hi) := ty.intRange
    if lo ≤ out ∧ out ≤ hi then pure (.int out)
    else .error (.runtime .overflow "integer arithmetic overflowed its type")
  | .abs, [.float bits] => pure (.float (bits &&& ~~~Bits.signBit))
  | .abs, [.null] => pure .null
  | other, _ => unsupported s!"the registry row `{repr other}`, which this executable has no kernel for"

def kernels : Kernels where
  floatArith := floatArith
  floatOfInt single i := pure (floatOfInt single i)
  floatToSingle bits := pure (floatToSingle bits)
  scalar := scalar

end GQ.Oracle
