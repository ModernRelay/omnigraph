/-!
Values (the query language RFC, section 2, "Values").

A cell of a relation holds a scalar, a node or edge reference, a list of
scalars, or null. A list holds no list: the RFC's `List<scalar>` and its
refusal of relation-valued columns keep the algebra first-order, and the type
below cannot spell a nested one.

A float is its IEEE 754 binary64 bit pattern. Everything this file says about
floats (the total order, the comparison order, finiteness, negation) is a
function of the bits, so no theorem depends on a floating-point primitive;
arithmetic over them is a parameter of the evaluator (`Kernels`).

The fixed value order is one total order over every value, ascending with null
after every value. It is defined by an injective key into a product of ordered
types, so reflexivity, antisymmetry and transitivity are the laws of the
product.
-/

namespace GQ

/-- What a list may hold: a scalar, a reference, or null. -/
inductive Atom where
  | bool (b : Bool)
  | int (i : Int)
  /-- A binary64 by its bit pattern; an `F32` value is the binary64 equal to it. -/
  | float (bits : UInt64)
  | str (s : String)
  /-- A `Date`: days since 1970-01-01. -/
  | date (days : Int)
  /-- A `DateTime`: milliseconds since 1970-01-01T00:00:00 UTC. -/
  | dateTime (millis : Int)
  /-- A node (`edge = false`) or edge reference: its type, by stable type id
  and by name, and its id. Equality is identity. -/
  | ref (edge : Bool) (typeId : Nat) (type : String) (id : String)
  | null
  deriving DecidableEq, Repr, Inhabited

/-- One cell of a relation. -/
inductive Value where
  | atom (a : Atom)
  | list (items : List Atom)
  deriving DecidableEq, Repr, Inhabited

namespace Value

@[match_pattern] abbrev null : Value := .atom .null
@[match_pattern] abbrev bool (b : Bool) : Value := .atom (.bool b)
@[match_pattern] abbrev int (i : Int) : Value := .atom (.int i)
@[match_pattern] abbrev float (bits : UInt64) : Value := .atom (.float bits)
@[match_pattern] abbrev str (s : String) : Value := .atom (.str s)
@[match_pattern] abbrev date (days : Int) : Value := .atom (.date days)
@[match_pattern] abbrev dateTime (millis : Int) : Value := .atom (.dateTime millis)
@[match_pattern] abbrev ref (edge : Bool) (typeId : Nat) (type id : String) : Value :=
  .atom (.ref edge typeId type id)

/-- Only `true` is true: null is not (`Filter`, three-valued logic). -/
def truthy : Value → Bool
  | .bool true => true
  | _ => false

def isNull : Value → Bool
  | .null => true
  | _ => false

def isRef : Value → Bool
  | .ref .. => true
  | _ => false

end Value

/-! ### Floats as bit patterns -/

namespace Bits

def signBit : UInt64 := 0x8000000000000000
def exponentMask : UInt64 := 0x7FF0000000000000
def fractionMask : UInt64 := 0x000FFFFFFFFFFFFF

/-- Neither an infinity nor a NaN. -/
def isFinite (bits : UInt64) : Bool := bits &&& exponentMask != exponentMask

def isNaN (bits : UInt64) : Bool :=
  bits &&& exponentMask == exponentMask && bits &&& fractionMask != 0

/-- `0.0` or `-0.0`. -/
def isZero (bits : UInt64) : Bool := bits &&& ~~~signBit == 0

/-- IEEE negation: the sign bit flipped. -/
def neg (bits : UInt64) : UInt64 := bits ^^^ signBit

/-- The position of a binary64 in IEEE 754's `totalOrder`: negative values
below positive ones, `-0.0` directly below `0.0`. Injective. -/
def totalKey (bits : UInt64) : Int :=
  if bits.toNat < 2 ^ 63 then (bits.toNat : Int) else -((bits.toNat : Int) - 2 ^ 63) - 1

/-- The position of a number among the numbers: `totalKey`, the two zeros at
one position. A comparison reads this order (`-0.0 = 0.0`); the fixed value
order reads `totalKey`. -/
def numericKey (bits : UInt64) : Int :=
  if isZero bits then 0 else totalKey bits

/-- The integer a binary64 is, when it is finite and has no fractional
part; both zeros are 0. -/
def whole? (bits : UInt64) : Option Int :=
  let exponent := ((bits &&& exponentMask) >>> 52).toNat
  let fraction := (bits &&& fractionMask).toNat
  let magnitude : Option Nat :=
    if exponent = 2047 then none
    else if exponent = 0 then (if fraction = 0 then some 0 else none)
    else
      -- The value is `(2^52 + fraction) · 2^(exponent - 1075)`.
      let significand := 2 ^ 52 + fraction
      if exponent ≥ 1075 then some (significand * 2 ^ (exponent - 1075))
      else if significand % 2 ^ (1075 - exponent) = 0 then
        some (significand / 2 ^ (1075 - exponent))
      else none
  magnitude.map fun m => if bits &&& signBit = 0 then (m : Int) else -(m : Int)

theorem totalKey_injective {a b : UInt64} (h : totalKey a = totalKey b) : a = b := by
  have ha := a.toNat_lt
  have hb := b.toNat_lt
  apply UInt64.toNat_inj.mp
  unfold totalKey at h
  split at h <;> split at h <;> omega

end Bits

/-! ### The fixed value order -/

/-- Lexicographic order on pairs, as the keys below read it. -/
scoped instance instOrdProd {α β : Type} [Ord α] [Ord β] : Ord (α × β) := lexOrd

/-- An atom's place in the fixed value order: its kind, then its value. -/
abbrev AtomKey := Nat × Int × Int × String × String

/-- Kinds in order: `Bool`, integers, floats, `String`, `Date`, `DateTime`,
(lists,) references, null. A typed column holds one kind and null, so only
null's place after every value is observable; the rest makes the order total. -/
def Atom.key : Atom → AtomKey
  | .bool b => (0, if b then 1 else 0, 0, "", "")
  | .int i => (1, i, 0, "", "")
  | .float bits => (2, Bits.totalKey bits, 0, "", "")
  | .str s => (3, 0, 0, s, "")
  | .date days => (4, days, 0, "", "")
  | .dateTime millis => (5, millis, 0, "", "")
  -- An identity orders by kind, then by its type's stable type id (never its
  -- name, so a rename reorders nothing), then by its id. The name follows
  -- the id it is one-to-one with, which makes the key injective.
  | .ref edge typeId type id => (7, if edge then 1 else 0, typeId, type, id)
  | .null => (8, 0, 0, "", "")

/-- A list orders element by element, a prefix before its extensions. -/
def Value.key : Value → AtomKey × List AtomKey
  | .atom a => (a.key, [])
  | .list items => ((6, 0, 0, "", ""), items.map Atom.key)

/-- The fixed value order (section 2): ascending, null after every value. -/
def Value.cmp (a b : Value) : Ordering := compare a.key b.key

theorem Atom.key_injective {a b : Atom} (h : a.key = b.key) : a = b := by
  cases a <;> cases b <;> simp only [Atom.key, Prod.mk.injEq] at h <;>
    first
    | (exfalso; omega)
    | skip
  · rename_i x y
    cases x <;> cases y <;> simp_all
  · simp_all
  · rename_i x y
    exact congrArg _ (Bits.totalKey_injective h.2.1)
  · simp_all
  · simp_all
  · simp_all
  · rename_i e₁ t₁ n₁ i₁ e₂ t₂ n₂ i₂
    obtain ⟨_, he, ht, hn, hi⟩ := h
    have : e₁ = e₂ := by cases e₁ <;> cases e₂ <;> simp_all
    subst this; subst hn; subst hi
    have : t₁ = t₂ := by omega
    subst this
    rfl
  · rfl

theorem Value.key_injective {a b : Value} (h : a.key = b.key) : a = b := by
  cases a with
  | atom x =>
    cases b with
    | atom y =>
      simp only [Value.key, Prod.mk.injEq, and_true] at h
      rw [Atom.key_injective h]
    | list ys =>
      simp only [Value.key, Prod.mk.injEq] at h
      cases x <;> simp [Atom.key] at h
  | list xs =>
    cases b with
    | atom y =>
      simp only [Value.key, Prod.mk.injEq] at h
      cases y <;> simp [Atom.key] at h
    | list ys =>
      simp only [Value.key, Prod.mk.injEq, true_and] at h
      rw [List.map_inj_right (fun _ _ => Atom.key_injective) |>.mp h]

end GQ
