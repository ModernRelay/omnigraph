import GQ.Spec.Observe

/-!
The single hop, with and without its edge (the query language RFC, section 2,
`Expand`): `$a $k:e $b` gives one row per edge, `$a e $b` one row per
endpoint pair.

Replacing the first by the second ("edge collapse") is a planner rewrite with
two preconditions, both stated here rather than assumed:

* the edge column is **fresh**: it is no column of the input and is not the
  destination column, which the type checker guarantees (`T68`);
* the edge column is **dead**: what consumes the rows reads them only with
  that column removed (`eraseColumn`).

Under both, the two forms have the same set of rows (`edge_collapse_set`), so
they agree under `exists` (`edge_collapse_exists`). They have the same bag of
rows exactly when no source row has two selector edges to one neighbour
(`edge_collapse_bag_iff`): parallel edges are what the collapse loses, and a
`count` or a `limit` over the rows can tell.
-/

namespace GQ

/-- A row without the column `k`. -/
def eraseColumn (k : String) (row : Row) : Row :=
  row.filter (·.1 ≠ k)

/-- The single hop: at most one hop, the first included. -/
def singleHop (minHops : Nat) (maxHops : Option Nat) : Prop :=
  minHops ≤ 1 ∧ maxHops = some 1

/-- Removing a fresh edge column from an edge row leaves the endpoint row. -/
theorem eraseColumn_edge_row {row : Row} {dst k : String} (node edge : Value)
    (fresh : ∀ cell ∈ row, cell.1 ≠ k) (distinct : dst ≠ k) :
    eraseColumn k (row ++ [(dst, node), (k, edge)]) = row ++ [(dst, node)] := by
  have keep : row.filter (fun cell => decide (cell.1 ≠ k)) = row :=
    List.filter_eq_self.mpr fun cell h => by simpa using fresh cell h
  unfold eraseColumn
  rw [List.filter_append, keep]
  simp [distinct]

/-- A single hop without its edge lists each neighbour once. -/
theorem reachable_single (snap : Snapshot) (selection : EdgeSelection) (start : Value)
    {minHops : Nat} {maxHops : Option Nat} (single : singleHop minHops maxHops) :
    reachable snap selection start minHops maxHops = distinct (neighbours snap selection start) := by
  simp [reachable, single.1, single.2]

/-- One row's edge rows with the edge column removed: one endpoint row per
step. -/
theorem expandRow_edge_erased (snap : Snapshot) {dst k : String} (selection : EdgeSelection)
    (minHops : Nat) (maxHops : Option Nat) {row : Row} (start : Value)
    (fresh : ∀ cell ∈ row, cell.1 ≠ k) (distinct : dst ≠ k) :
    (expandRow snap dst selection minHops maxHops (some k) row start).map (eraseColumn k)
      = (neighbours snap selection start).map fun node => row ++ [(dst, node)] := by
  simp only [expandRow, neighbours, List.map_map]
  apply List.map_congr_left
  intro s _
  exact eraseColumn_edge_row s.node s.edge fresh distinct

/-- The edge rows of a relation with the edge column removed. -/
theorem opExpand_edge_erased (snap : Snapshot) {src dst k : String} (selection : EdgeSelection)
    (minHops : Nat) (maxHops : Option Nat) {rows : List Row}
    (fresh : ∀ row ∈ rows, ∀ cell ∈ row, cell.1 ≠ k) (distinct : dst ≠ k) :
    (opExpand snap src dst selection minHops maxHops (some k) rows).map (eraseColumn k)
      = rows.flatMap fun row =>
          (neighbours snap selection ((Row.get? row src).getD .null)).map fun node =>
            row ++ [(dst, node)] := by
  simp only [opExpand, List.map_flatMap]
  apply flatMap_congr
  intro row hrow
  exact expandRow_edge_erased snap selection minHops maxHops _ (fresh row hrow) distinct

/-- The endpoint rows of a single hop. -/
theorem opExpand_single (snap : Snapshot) (src dst : String) (selection : EdgeSelection)
    {minHops : Nat} {maxHops : Option Nat} (rows : List Row)
    (single : singleHop minHops maxHops) :
    opExpand snap src dst selection minHops maxHops none rows
      = rows.flatMap fun row =>
          (distinct (neighbours snap selection ((Row.get? row src).getD .null))).map fun node =>
            row ++ [(dst, node)] := by
  simp only [opExpand, expandRow, reachable_single snap selection _ single]

/-- **Edge collapse, as sets.** Over a single hop whose edge column is fresh,
the edge form with that column removed and the endpoint form hold the same
rows. -/
theorem edge_collapse_set (snap : Snapshot) {src dst k : String} (selection : EdgeSelection)
    {minHops : Nat} {maxHops : Option Nat} {rows : List Row}
    (single : singleHop minHops maxHops)
    (fresh : ∀ row ∈ rows, ∀ cell ∈ row, cell.1 ≠ k) (distinct : dst ≠ k) :
    Observation.set.Same
      ((opExpand snap src dst selection minHops maxHops (some k) rows).map (eraseColumn k))
      (opExpand snap src dst selection minHops maxHops none rows) := by
  intro r
  rw [opExpand_edge_erased snap selection minHops maxHops fresh distinct,
    opExpand_single snap src dst selection rows single]
  simp only [List.mem_flatMap, List.mem_map, mem_distinct]

/-- **Edge collapse under `exists`.** A test that never reads the edge column
(`dead`) holds on some edge row exactly when it holds on some endpoint row:
`exists { $a $k:e $b … }` and `exists { $a e $b … }` agree when `$k` is
fresh and dead. -/
theorem edge_collapse_exists (snap : Snapshot) {src dst k : String} (selection : EdgeSelection)
    {minHops : Nat} {maxHops : Option Nat} {rows : List Row}
    (single : singleHop minHops maxHops)
    (fresh : ∀ row ∈ rows, ∀ cell ∈ row, cell.1 ≠ k) (distinct : dst ≠ k)
    (test : Row → Bool) (dead : ∀ row, test row = test (eraseColumn k row)) :
    (opExpand snap src dst selection minHops maxHops (some k) rows).any test
      = (opExpand snap src dst selection minHops maxHops none rows).any test := by
  have same := edge_collapse_set snap (src := src) selection single fresh distinct
  rw [Bool.eq_iff_iff, List.any_eq_true, List.any_eq_true]
  constructor
  · rintro ⟨r, hr, ht⟩
    exact ⟨eraseColumn k r, (same _).mp (List.mem_map.mpr ⟨r, hr, rfl⟩), dead r ▸ ht⟩
  · rintro ⟨r, hr, ht⟩
    obtain ⟨r', hr', rfl⟩ := List.mem_map.mp ((same r).mpr hr)
    exact ⟨r', hr', (dead r').symm ▸ ht⟩

private theorem nodup_of_length_distinct {α : Type} [DecidableEq α] {l : List α}
    (h : (distinct l).length = l.length) : l.Nodup := by
  induction l with
  | nil => exact List.nodup_nil
  | cons a l ih =>
    simp only [distinct, List.length_cons, Nat.add_right_cancel_iff] at h
    have hfilter := List.length_filter_le (fun x => decide (x ≠ a)) (distinct l)
    have hdistinct := length_distinct_le l
    have hall : (distinct l).filter (fun x => decide (x ≠ a)) = distinct l :=
      List.length_filter_eq_length_iff.mp (by omega) |> List.filter_eq_self.mpr
    refine List.nodup_cons.mpr ⟨fun hmem => ?_, ih (by omega)⟩
    have := List.filter_eq_self.mp hall a (mem_distinct.mpr hmem)
    simp at this

private theorem eq_of_sum_eq {α : Type} {l : List α} {f g : α → Nat} (hle : ∀ a ∈ l, f a ≤ g a)
    (hsum : (l.map f).sum = (l.map g).sum) : ∀ a ∈ l, f a = g a := by
  induction l with
  | nil => intro a ha; cases ha
  | cons x l ih =>
    simp only [List.map_cons, List.sum_cons] at hsum
    have hx := hle x List.mem_cons_self
    have hrest : (l.map f).sum ≤ (l.map g).sum :=
      sum_map_le fun a ha => hle a (List.mem_cons_of_mem x ha)
    intro a ha
    rcases List.mem_cons.mp ha with rfl | ha
    · omega
    · exact ih (fun a ha => hle a (List.mem_cons_of_mem x ha)) (by omega) a ha

/-- **Edge collapse, as bags: the exact precondition.** Over a single hop
whose edge column is fresh, the edge form with that column removed and the
endpoint form are the same bag exactly when no row's source has two selector
edges to one neighbour. -/
theorem edge_collapse_bag_iff (snap : Snapshot) {src dst k : String} (selection : EdgeSelection)
    {minHops : Nat} {maxHops : Option Nat} {rows : List Row}
    (single : singleHop minHops maxHops)
    (fresh : ∀ row ∈ rows, ∀ cell ∈ row, cell.1 ≠ k) (distinct : dst ≠ k) :
    Observation.bag.Same
      ((opExpand snap src dst selection minHops maxHops (some k) rows).map (eraseColumn k))
      (opExpand snap src dst selection minHops maxHops none rows)
    ↔ ∀ row ∈ rows, (neighbours snap selection ((Row.get? row src).getD .null)).Nodup := by
  rw [opExpand_edge_erased snap selection minHops maxHops fresh distinct,
    opExpand_single snap src dst selection rows single]
  constructor
  · intro same row hrow
    have hlen := List.Perm.length_eq same
    simp only [List.length_flatMap, List.length_map] at hlen
    exact nodup_of_length_distinct
      (eq_of_sum_eq (fun r _ => length_distinct_le _) hlen.symm row hrow)
  · intro nodup
    have : (rows.flatMap fun row =>
          (neighbours snap selection ((Row.get? row src).getD .null)).map fun node =>
            row ++ [(dst, node)])
        = rows.flatMap fun row =>
          (GQ.distinct (neighbours snap selection ((Row.get? row src).getD .null))).map fun node =>
            row ++ [(dst, node)] :=
      flatMap_congr fun row hrow => by rw [distinct_of_nodup (nodup row hrow)]
    rw [this]
    exact List.Perm.refl _

/-- The endpoint form never holds more rows than the edge form: one row per
endpoint pair against one per edge. -/
theorem opExpand_single_length_le (snap : Snapshot) (src dst k : String)
    (selection : EdgeSelection) {minHops : Nat} {maxHops : Option Nat} (rows : List Row)
    (single : singleHop minHops maxHops) :
    (opExpand snap src dst selection minHops maxHops none rows).length
      ≤ (opExpand snap src dst selection minHops maxHops (some k) rows).length := by
  rw [opExpand_single snap src dst selection rows single]
  simp only [opExpand, expandRow, List.length_flatMap, List.length_map]
  exact sum_map_le fun row _ => by
    simpa [neighbours] using
      length_distinct_le (neighbours snap selection ((Row.get? row src).getD .null))

/-- With its edge bound, `Expand` returns one row per step: `|R| · deg` at
most, `deg` the most selector edges at one node. -/
theorem opExpand_edge_length (snap : Snapshot) (src dst k : String) (selection : EdgeSelection)
    (minHops : Nat) (maxHops : Option Nat) (rows : List Row) :
    (opExpand snap src dst selection minHops maxHops (some k) rows).length
      = (rows.map fun row =>
          (stepsOf snap selection ((Row.get? row src).getD .null)).length).sum := by
  simp [opExpand, expandRow, List.length_flatMap]

/-- A row whose source is null yields none: `optional` pads with nulls and
the traversal stops there. -/
theorem expandRow_null (snap : Snapshot) (dst : String) (selection : EdgeSelection)
    {minHops : Nat} {maxHops : Option Nat} (edgeVar : Option String) (row : Row)
    (single : singleHop minHops maxHops) :
    expandRow snap dst selection minHops maxHops edgeVar row .null = [] := by
  cases edgeVar with
  | some k => simp [expandRow, stepsOf]
  | none => simp [expandRow, reachable_single snap selection _ single, neighbours, stepsOf]

end GQ
