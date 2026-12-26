import GQ.Spec.Bind

/-!
The binding rule (`GQ.Spec.Bind`; invariant 9), for every kernel.

* A parameter declared as one value never binds a list, whatever its kind:
  a float scalar is not a vector (`bindValue_one_list`,
  `bindValue_float_scalar_list`).
* A list parameter never binds a value that is no list, and a vector never
  binds a list of another length (`bindValue_many_not_list`,
  `bindValue_vector_length`).
* Null binds exactly where the declaration is nullable (`bindValue_null`).
* Binding judges every declaration, used by the read or not: where it
  answers, it holds one value per declaration, in declaration order
  (`bindParams_names`); the reserved clock name is never bound
  (`bindParams_clock`).
-/

namespace GQ

/-- No shape of the table is a list. -/
theorem Shape.bind_list (kernels : Kernels) (shape : Shape) (items : List Literal) :
    shape.bind kernels (.list items) = .ok none := by
  cases shape <;> rfl

theorem bindShapes_list (kernels : Kernels) (shapes : List Shape) (items : List Literal) :
    bindShapes kernels shapes (.list items) = .ok none := by
  induction shapes with
  | nil => rfl
  | cons shape rest ih =>
    simp only [bindShapes, Shape.bind_list, bind, Except.bind]
    exact ih

/-- No scalar kind's row accepts a list. -/
theorem bindScalar_list (kernels : Kernels) (kind : ScalarType) (items : List Literal) :
    bindScalar kernels kind (.list items) = .ok none :=
  bindShapes_list kernels _ items

/-- **A parameter declared as one value never binds a list.** -/
theorem bindValue_one_list {kernels : Kernels} {ty : PropType} {kind : ScalarType}
    (items : List Literal) (h : ty.declared = .ok (.one kind)) :
    bindValue kernels ty (.list items) = .ok none := by
  simp [bindValue, h, bind, Except.bind, Declared.bind, bindScalar_list, pure, Except.pure]

/-- An `F32` or an `F64` parameter refuses a list: only a parameter declared
`Vector(n)` takes one in place of a scalar. -/
theorem bindValue_float_scalar_list (kernels : Kernels) (width : FloatWidth) (nullable : Bool)
    (items : List Literal) :
    bindValue kernels
      ⟨match width with | .single => .f32 | .double => .f64, nullable, false, none⟩
      (.list items) = .ok none := by
  cases width <;> exact bindValue_one_list items rfl

/-- Null binds exactly where the declaration is nullable. -/
theorem bindValue_null (kernels : Kernels) (ty : PropType) :
    bindValue kernels ty .null = .ok (if ty.nullable then some .null else none) :=
  rfl

/-- A list parameter never binds a value that is no list. -/
theorem bindValue_many_not_list {kernels : Kernels} {ty : PropType} {kind : ScalarType}
    {written : Literal} (h : ty.declared = .ok (.many kind)) (notNull : written ≠ .null)
    (notList : ∀ items, written ≠ .list items) :
    bindValue kernels ty written = .ok none := by
  cases written <;>
    first
    | exact absurd rfl notNull
    | exact absurd rfl (notList _)
    | simp [bindValue, h, bind, Except.bind, Declared.bind, pure, Except.pure]

/-- A vector parameter never binds a list of another length. -/
theorem bindValue_vector_length {kernels : Kernels} {ty : PropType} {dim : Nat}
    {items : List Literal} (h : ty.declared = .ok (.vector dim)) (wrong : items.length ≠ dim) :
    bindValue kernels ty (.list items) = .ok none := by
  simp [bindValue, h, bind, Except.bind, Declared.bind, wrong, pure, Except.pure]

/-- A declaration's value is bound under the declaration's own name. -/
theorem bindDeclaration_name {kernels : Kernels} {defaults args : List (String × Literal)}
    {declaration : String × PropType} {bound : String × Value}
    (h : bindDeclaration kernels defaults args declaration = .ok bound) :
    bound.1 = declaration.1 := by
  obtain ⟨name, ty⟩ := declaration
  simp only [bindDeclaration] at h
  split at h
  · split at h
    · cases h
    · cases h; rfl
    · cases h
  · split at h
    · cases h; rfl
    · cases h

/-- **Binding judges every declaration**, used or not: where it answers, it
holds one value for each declared parameter, in declaration order. -/
theorem bindParams_names {kernels : Kernels} {clock : String}
    {params : List (String × PropType)} {defaults args : List (String × Literal)}
    {bound : List (String × Value)}
    (h : bindParams kernels clock params defaults args = .ok bound) :
    bound.map (·.1) = params.map (·.1) := by
  unfold bindParams at h
  split at h
  · cases h
  · obtain ⟨answers, shape⟩ := mapExcept_ok h
    rw [shape ("", Value.null), List.map_map]
    apply List.map_congr_left
    intro declaration member
    obtain ⟨value, hvalue⟩ := answers declaration member
    simp only [Function.comp_apply, hvalue, okOr]
    exact bindDeclaration_name hvalue

/-- The reserved clock name is never bound. -/
theorem bindParams_clock {kernels : Kernels} {clock : String}
    {params : List (String × PropType)} {defaults args : List (String × Literal)}
    (h : args.any (·.1 == clock) = true) :
    ∃ why, bindParams kernels clock params defaults args = .error (.input why) := by
  unfold bindParams
  simp only [h, ite_true]
  exact ⟨_, rfl⟩

end GQ
