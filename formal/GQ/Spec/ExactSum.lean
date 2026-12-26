import GQ.Spec.Value

/-!
The exact total of `sum` and `avg` (the query language RFC, section 2): a float sum is
the exact sum of its values rounded once to `F64`, ties to even, and a float
mean that exact sum divided by the count, rounded once. Either is a function
of the bag of values alone.

A finite binary64 is `m · 2^e` with `e ≥ -1074`, so every value, and every
sum of them, is an integer multiple of `2^-1074`: the total is held as that
integer. A zero total is `-0.0` only where every value is `-0.0`, and a
nonzero total that rounds to zero keeps its sign, as IEEE 754 rounds.
-/

namespace GQ

/-- `2^1074`: the weight of one unit of an exact total is its inverse, the
least subnormal. -/
def unitScale : Nat := 2 ^ 1074

/-- A finite binary64 as a multiple of `2^-1074`; none for an infinity or a
NaN. -/
def Bits.units (bits : UInt64) : Option Int :=
  let exponent := ((bits &&& Bits.exponentMask) >>> 52).toNat
  let fraction := (bits &&& Bits.fractionMask).toNat
  if exponent = 2047 then none
  else
    let magnitude : Nat :=
      if exponent = 0 then fraction else (2 ^ 52 + fraction) * 2 ^ (exponent - 1)
    some (if bits &&& Bits.signBit != 0 then -(magnitude : Int) else magnitude)

/-- An exact rounding's outcome. -/
inductive Rounded where
  /-- A finite binary64. -/
  | finite (bits : UInt64)
  /-- A magnitude past the largest finite binary64. -/
  | overflow
  deriving DecidableEq, Repr

/-- The binary64 exponent `e` at which `num / den` has a significand
`⌊num / den / 2^e⌋` below `2^53`, from a first guess one or two too low. -/
def roundingExponent (num den : Nat) : Nat → Int → Int
  | 0, e => e
  | fuel + 1, e =>
    let q := if e ≥ 0 then num / (den * 2 ^ e.toNat) else num * 2 ^ (-e).toNat / den
    if q ≥ 2 ^ 53 then roundingExponent num den fuel (e + 1) else e

/-- `num / den`, a positive rational, rounded once to the nearest binary64,
ties to even; `0` where it is below half the least subnormal. -/
def roundPositive (num den : Nat) : Rounded :=
  let guess : Int := (Nat.log2 num : Int) - (Nat.log2 den : Int) - 53
  let e := roundingExponent num den 4 (max (-1074) guess)
  let (n, d) := if e ≥ 0 then (num, den * 2 ^ e.toNat) else (num * 2 ^ (-e).toNat, den)
  let q := n / d
  let r := n % d
  let up := 2 * r > d || (2 * r = d && q % 2 = 1)
  let q := if up then q + 1 else q
  let (q, e) := if q = 2 ^ 53 then (2 ^ 52, e + 1) else (q, e)
  if e > 971 then .overflow
  else if q < 2 ^ 52 then .finite (UInt64.ofNat q)
  else .finite (UInt64.ofNat (((e + 1075).toNat <<< 52) ||| (q - 2 ^ 52)))

/-- An exact total of `units` (multiples of `2^-1074`) divided by `count`,
rounded once. `negativeZerosOnly` says every value was `-0.0`. -/
def roundTotal (units : Int) (count : Nat) (negativeZerosOnly : Bool) : Rounded :=
  if units = 0 then .finite (if negativeZerosOnly then Bits.signBit else 0)
  else
    match roundPositive units.natAbs (unitScale * count) with
    | .finite bits => .finite (if units < 0 then bits ||| Bits.signBit else bits)
    | .overflow => .overflow

end GQ
