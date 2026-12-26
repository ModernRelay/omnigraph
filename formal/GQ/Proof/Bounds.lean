import GQ.Proof.Order
import GQ.Proof.Expand

/-!
Row bounds (the query language RFC, section 2, the operator table's "Cardinality"
column; axiom A1): every operator's output is bounded by its input, which is
what makes a read's cost a function of its plan and the snapshot.

Each bound is stated on `eval`: where a term answers, its input answered, and
the two row counts stand in the table's relation. `Cut`'s bound and the
`Expand` bounds are in `GQ.Proof.Order` and `GQ.Proof.Expand`.
-/

namespace GQ

/-- Where a bind answers, both of its steps did. -/
theorem bind_eq_ok {α β : Type} {x : Except Error α} {f : α → Except Error β} {b : β} :
    (x >>= f) = .ok b ↔ ∃ a, x = .ok a ∧ f a = .ok b := by
  cases x <;> simp [bind, Except.bind]

/-! ### The leaves -/

/-- `Unit` is the one empty row. -/
theorem eval_unit (ctx : Ctx) (env : Row) : eval ctx env .unit = .ok [[]] := by
  simp [eval, pure, Except.pure]

/-- `Env` is one row: the enclosing row's cells for the columns it names. -/
theorem eval_env_length (ctx : Ctx) (env : Row) (cols : List Col) :
    ∃ row, eval ctx env (.env cols) = .ok [row] := by
  simp [eval, pure, Except.pure]

/-- A scan of one stored node type returns every node of it: `|T|` rows. -/
theorem scanType_node_length {snap : Snapshot} {var type : String} {table : NodeTable}
    (h : snap.nodeTable? type = some table) :
    ∃ rows, scanType snap var false type = .ok rows ∧ rows.length = table.rows.length := by
  simp [scanType, h, pure, Except.pure]

/-- A scan of one stored edge type returns every edge of it. -/
theorem scanType_edge_length {snap : Snapshot} {var type : String} {table : EdgeTable}
    (h : snap.edgeTable? type = some table) :
    ∃ rows, scanType snap var true type = .ok rows ∧ rows.length = table.rows.length := by
  simp [scanType, h, pure, Except.pure]

/-! ### The operators -/

/-- `Filter` returns at most its input: `≤ |R|`. -/
theorem opFilter_length_le {pred : Row → Except Error Value} {rows out : List Row}
    (h : opFilter pred rows = .ok out) : out.length ≤ rows.length := by
  rw [(opFilter_ok h).1]
  exact List.length_filter_le _ _

/-- `Project` returns one row per input row: `|R|`. -/
theorem opProject_length {item : Row → Expr → Except Error Value}
    {items : List (String × Expr)} {keep : Bool} {rows out : List Row}
    (h : opProject item items keep rows = .ok out) : out.length = rows.length :=
  mapExcept_length h

/-- `Order` returns its input: `|R|`. -/
theorem opOrder_length {key : Row → Expr → Except Error Value} {keys : List OrderKey}
    {rows out : List Row} (h : opOrder key keys rows = .ok out) : out.length = rows.length :=
  (opOrder_perm_input h).length_eq

/-- A relation has at most as many groups as rows, and one where it has
none and no keys. -/
theorem groupKeys_length_le (keyless : Bool) (keyValues : List (List Value)) :
    (groupKeys keyless keyValues).length ≤ max keyValues.length 1 := by
  have := length_distinct_le keyValues
  simp only [groupKeys]
  split <;> simp <;> omega

/-- With no keys there is exactly one group. -/
theorem groupKeys_keyless {keyValues : List (List Value)} (h : ∀ key ∈ keyValues, key = []) :
    (groupKeys true keyValues).length = 1 := by
  simp only [groupKeys]
  cases keyValues with
  | nil => simp [distinct]
  | cons key rest =>
    have hkey : key = [] := h key List.mem_cons_self
    subst hkey
    have hrest : (distinct rest).filter (fun k => decide (k ≠ [])) = [] :=
      List.filter_eq_nil_iff.mpr fun k hk => by
        have := h k (List.mem_cons_of_mem _ (mem_distinct.mp hk))
        simp [this]
    simp only [distinct, hrest]
    rfl

/-- `Group` returns at most one row per input row, `≤ |R|`, and one row over
empty input when it has no keys. -/
theorem opGroup_length_le {expr : Row → Expr → Except Error Value}
    {keys : List (String × Expr)} {aggs : List (String × Agg)} {rows out : List Row}
    (h : opGroup expr keys aggs rows = .ok out) : out.length ≤ max rows.length 1 := by
  unfold opGroup at h
  split at h
  · cases h
  · rename_i keyValues hkeys
    rw [mapExcept_length h, ← mapExcept_length hkeys]
    exact groupKeys_length_le _ _

/-- `Group` with no keys returns exactly one row. -/
theorem opGroup_keyless_length {expr : Row → Expr → Except Error Value}
    {aggs : List (String × Agg)} {rows out : List Row}
    (h : opGroup expr [] aggs rows = .ok out) : out.length = 1 := by
  unfold opGroup at h
  split at h
  · cases h
  · rename_i keyValues hkeys
    rw [mapExcept_length h]
    apply groupKeys_keyless
    intro key hkey
    rw [(mapExcept_ok hkeys).2 []] at hkey
    obtain ⟨row, _, rfl⟩ := List.mem_map.mp hkey
    rfl

/-! ### The bounds on `eval` -/

/-- `Filter(R, φ)`: `≤ |R|`. -/
theorem eval_filter_length {ctx : Ctx} {env : Row} {input : Term} {pred : Expr} {fails : Bool}
    {out : List Row} (h : eval ctx env (.filter input pred fails) = .ok out) :
    ∃ rows, eval ctx env input = .ok rows ∧ out.length ≤ rows.length := by
  rw [eval, bind_eq_ok] at h
  obtain ⟨rows, hrows, hout⟩ := h
  exact ⟨rows, hrows, opFilter_length_le hout⟩

/-- `Project(R, items)`: `|R|`. -/
theorem eval_project_length {ctx : Ctx} {env : Row} {input : Term}
    {items : List (String × Expr)} {keep fails : Bool} {out : List Row}
    (h : eval ctx env (.project input items keep fails) = .ok out) :
    ∃ rows, eval ctx env input = .ok rows ∧ out.length = rows.length := by
  rw [eval, bind_eq_ok] at h
  obtain ⟨rows, hrows, hout⟩ := h
  exact ⟨rows, hrows, opProject_length hout⟩

/-- `Group(R, keys, aggs)`: `≤ |R|`, and one row over empty input. -/
theorem eval_group_length {ctx : Ctx} {env : Row} {input : Term} {keys : List (String × Expr)}
    {aggs : List (String × Agg)} {out : List Row}
    (h : eval ctx env (.group input keys aggs) = .ok out) :
    ∃ rows, eval ctx env input = .ok rows ∧ out.length ≤ max rows.length 1 := by
  rw [eval, bind_eq_ok] at h
  obtain ⟨rows, hrows, hout⟩ := h
  exact ⟨rows, hrows, opGroup_length_le hout⟩

/-- `Group(R, [], aggs)`: exactly one row. -/
theorem eval_group_keyless_length {ctx : Ctx} {env : Row} {input : Term}
    {aggs : List (String × Agg)} {out : List Row}
    (h : eval ctx env (.group input [] aggs) = .ok out) : out.length = 1 := by
  rw [eval, bind_eq_ok] at h
  obtain ⟨rows, _, hout⟩ := h
  exact opGroup_keyless_length hout

/-- `Union(R1, R2)`: `|R1| + |R2|`. -/
theorem eval_union_length {ctx : Ctx} {env : Row} {left right : Term} {out : List Row}
    (h : eval ctx env (.union left right) = .ok out) :
    ∃ l r, eval ctx env left = .ok l ∧ eval ctx env right = .ok r
      ∧ out.length = l.length + r.length := by
  rw [eval, bind_eq_ok] at h
  obtain ⟨l, hl, h⟩ := h
  rw [bind_eq_ok] at h
  obtain ⟨r, hr, h⟩ := h
  rw [bind_eq_ok] at h
  obtain ⟨aligned, haligned, h⟩ := h
  cases h
  exact ⟨l, r, hl, hr, by rw [List.length_append, mapExcept_length haligned]⟩

/-- `Order(R, keys)`: `|R|`. -/
theorem eval_order_length {ctx : Ctx} {env : Row} {input : Term} {keys : List OrderKey}
    {out : List Row} (h : eval ctx env (.order input keys) = .ok out) :
    ∃ rows, eval ctx env input = .ok rows ∧ out.length = rows.length := by
  rw [eval, bind_eq_ok] at h
  obtain ⟨rows, hrows, hout⟩ := h
  exact ⟨rows, hrows, opOrder_length hout⟩

/-- `Cut(R, k)`: `min(k, |R|)`, `k` the literal or the bound parameter. -/
theorem eval_cut_length {ctx : Ctx} {env : Row} {input : Term} {k : Count} {out : List Row}
    (h : eval ctx env (.cut input k) = .ok out) :
    ∃ rows n, eval ctx env input = .ok rows ∧ countOf ctx.scope 0 k = .ok n
      ∧ out.length = min n rows.length := by
  rw [eval, bind_eq_ok] at h
  obtain ⟨rows, hrows, h⟩ := h
  rw [bind_eq_ok] at h
  obtain ⟨n, hn, h⟩ := h
  cases h
  exact ⟨rows, n, hrows, hn, opCut_length _ _ _⟩

/-- `Correlate(R, f)`: `Σ_r |f(r)|`, the inner term's rows summed over the
outer rows. -/
theorem eval_correlate_length {ctx : Ctx} {env : Row} {outer inner : Term} {fails : Bool}
    {out : List Row} (h : eval ctx env (.correlate outer inner fails) = .ok out) :
    ∃ (rows : List Row) (parts : List (List Row)), eval ctx env outer = .ok rows
      ∧ parts.length = rows.length ∧ out.length = (parts.map List.length).sum := by
  rw [eval, bind_eq_ok] at h
  obtain ⟨rows, hrows, h⟩ := h
  rw [bind_eq_ok] at h
  obtain ⟨parts, hparts, h⟩ := h
  cases h
  exact ⟨rows, parts, hrows, mapExcept_length hparts, List.length_flatten⟩

/-- `Expand(R, …)` with its edge bound: one row per step of each input row. -/
theorem eval_expand_edge_length {ctx : Ctx} {env : Row} {input : Term}
    {src dst srcType dstType k : String} {edges : EdgeSelection} {minHops : Nat}
    {maxHops : Option Nat} {out : List Row}
    (h : eval ctx env (.expand input src dst srcType dstType edges minHops maxHops (some k))
      = .ok out) :
    ∃ rows, eval ctx env input = .ok rows
      ∧ out.length = (rows.map fun row =>
          (stepsOf ctx.scope.snap edges ((Row.get? row src).getD .null)).length).sum := by
  rw [eval, bind_eq_ok] at h
  obtain ⟨rows, hrows, h⟩ := h
  cases h
  exact ⟨rows, hrows, opExpand_edge_length _ _ _ _ _ _ _ _⟩

end GQ
