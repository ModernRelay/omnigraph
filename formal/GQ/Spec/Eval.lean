import GQ.Spec.Expr
import GQ.Spec.ExactSum

/-!
The operators (the query language RFC, section 2, "Operators"): `eval` computes a term's
rows on one snapshot, row by row from the operator table, with no index,
planner or optimizer.

A relation is the list of its rows. The list's order means something only
where `Term.ordered` says so; everywhere else two lists that are permutations
of each other are one relation (`GQ.Spec.Observe`).

Each operator is a function of rows, defined apart from the recursion over the
term, so that a law about an operator is a lemma about a list function.
`Score`, `ApproxTopK`, `Fuse` and a `Fix` over a lattice column are refused as
unsupported: the search and recursion stages add them.
-/

namespace GQ

/-! ### Scan -/

/-- Every node, or every edge, of one stored type. -/
def scanType (snap : Snapshot) (var : String) (edge : Bool) (type : String) :
    Except Error (List Row) :=
  if edge then
    match snap.edgeTable? type with
    | some table => pure (table.rows.map fun e => [(var, .ref true table.typeId type e.id)])
    | none => unsupported s!"a scan of `{type}`, which the snapshot does not carry"
  else
    match snap.nodeTable? type with
    | some table => pure (table.rows.map fun n => [(var, .ref false table.typeId type n.id)])
    | none => unsupported s!"a scan of `{type}`, which the snapshot does not carry"

def opScan (snap : Snapshot) (var : String) (ty : Ty) : Except Error (List Row) :=
  match ty with
  | .node typeName _ => do
    pure (← mapExcept (scanType snap var false) (typeName.splitOn "|")).flatten
  | .edge typeName _ => do
    pure (← mapExcept (scanType snap var true) (typeName.splitOn "|")).flatten
  | .value _ => unsupported "a scan of a value column"

/-! ### Expand -/

/-- One selector edge leaving a node: the edge and the node it reaches. -/
structure Step where
  edge : Value
  node : Value
  deriving DecidableEq, Repr

/-- The selector's edges at the node `(type, id)`, each oriented away from it:
an `outward` member's edges that start there, an `inward` member's that end
there, both for `both`, a self-loop once. One step per edge. -/
def steps (snap : Snapshot) (selection : EdgeSelection) (type id : String) : List Step :=
  selection.members.flatMap fun m =>
    match snap.edgeTable? m.edgeType with
    | none => []
    | some table =>
      table.rows.flatMap fun e =>
        let out := (m.direction == .outward || m.direction == .both)
          && table.srcType == type && e.src == id
        let inn := (m.direction == .inward || m.direction == .both)
          && table.dstType == type && e.dst == id
        let edge := Value.ref true table.typeId table.name e.id
        (if out then [⟨edge, snap.nodeRef table.dstType e.dst⟩] else [])
          ++ (if inn && !(out && e.src == e.dst) then [⟨edge, snap.nodeRef table.srcType e.src⟩]
              else [])

/-- The selector's edges at a cell: a node reference's steps, none for
null or any other value. -/
def stepsOf (snap : Snapshot) (selection : EdgeSelection) : Value → List Step
  | .ref false _ type id => steps snap selection type id
  | _ => []

/-- The selector's neighbours of a cell, one per step: a neighbour two edges
reach is listed twice. -/
def neighbours (snap : Snapshot) (selection : EdgeSelection) (start : Value) : List Value :=
  (stepsOf snap selection start).map (·.node)

/-- Breadth-first layers: `layers[h]` holds the nodes at least distance
`h + 1`, each once. `seen` holds every node at a smaller distance, the start
among them, so no node is returned at two distances and the start at none. -/
def layers (next : Value → List Value) : Nat → List Value → List Value → List (List Value)
  | 0, _, _ => []
  | fuel + 1, seen, frontier =>
    let found := distinct ((frontier.flatMap next).filter (· ∉ seen))
    if found.isEmpty then [] else found :: layers next fuel (seen ++ found) found

/-- The nodes whose least distance `d` from `start` satisfies `m ≤ d ≤ n`,
each once. The single hop (`n = 1`) is the edge relation itself, so a
self-loop returns its start; any other range never returns the start. -/
def reachable (snap : Snapshot) (selection : EdgeSelection) (start : Value)
    (minHops : Nat) (maxHops : Option Nat) : List Value :=
  if maxHops = some 1 then
    if minHops ≤ 1 then distinct (neighbours snap selection start) else []
  else
    -- Every layer holds a node no earlier layer does, so a traversal has at
    -- most as many layers as the snapshot has edge endpoints.
    let depth := maxHops.getD (2 * snap.edgeCount)
    let found := layers (neighbours snap selection) depth [start] [start]
    (found.drop (minHops - 1)).flatten

/-- One row's expansion from the cell `start`: with an edge variable, one
row per edge of the single hop; otherwise one row per node within the hop
range. -/
def expandRow (snap : Snapshot) (dst : String) (selection : EdgeSelection)
    (minHops : Nat) (maxHops : Option Nat) (edgeVar : Option String) (row : Row)
    (start : Value) : List Row :=
  match edgeVar with
  | some k => (stepsOf snap selection start).map fun s => row ++ [(dst, s.node), (k, s.edge)]
  | none =>
    (reachable snap selection start minHops maxHops).map fun node => row ++ [(dst, node)]

/-- `Expand`: for each row, every node the selector reaches from the row's
`src` within the hop range, one row per endpoint pair; with an edge variable,
one row per edge of the single hop. A row whose `src` is null has no step, so
it yields none. -/
def opExpand (snap : Snapshot) (src dst : String) (selection : EdgeSelection)
    (minHops : Nat) (maxHops : Option Nat) (edgeVar : Option String) (rows : List Row) :
    List Row :=
  rows.flatMap fun row =>
    expandRow snap dst selection minHops maxHops edgeVar row ((row.get? src).getD .null)

/-! ### Filter and Project -/

/-- `Filter`: the rows where the predicate is true; null is not true. The
predicate is evaluated on every row, and one that fails on a row fails the
read. -/
def opFilter (pred : Row → Except Error Value) (rows : List Row) : Except Error (List Row) :=
  match mapExcept pred rows with
  | .error e => .error e
  | .ok values => .ok (((rows.zip values).filter (·.2.truthy)).map (·.1))

/-- One projected row: each item computed on the input row, placed under its
name. -/
def projectRow (item : Expr → Except Error Value) :
    List (String × Expr) → Row → Except Error Row
  | [], out => pure out
  | (name, e) :: rest, out => do
    let v ← item e
    projectRow item rest (out.set name v)

/-- `Project`: one output row per input row. -/
def opProject (item : Row → Expr → Except Error Value) (items : List (String × Expr))
    (keep : Bool) (rows : List Row) : Except Error (List Row) :=
  mapExcept (fun row => projectRow (item row) items (if keep then row else [])) rows

/-! ### Group -/

/-- The exact sum of an aggregate's values divided by `count`, rounded once
to `F64` (`GQ.Spec.ExactSum`): the sum with `count = 1`, the mean with the
number of values. A total past the `F64` range is `E3`. -/
def roundedTotal (values : List Value) (count : Nat) : Except Error UInt64 := do
  let units ← values.mapM fun v => match v with
    | .int i => pure (i * unitScale)
    | .float bits => match Bits.units bits with
      | some u => pure u
      | none => unsupported "a sum of a float that is not finite"
    | _ => unsupported "a sum of a value that is not a number"
  let negativeZerosOnly := values.all fun v => v == .float Bits.signBit
  match roundTotal units.sum count negativeZerosOnly with
  | .finite bits => pure bits
  | .overflow => .error (.runtime .nonFinite "a float total is not finite")

/-- One aggregate over a group's rows: `count` with no argument counts rows;
every other aggregate reads the argument's non-null values, each once under
`distinct`. -/
def aggregate (arg : Row → Expr → Except Error Value) (agg : Agg)
    (rows : List Row) : Except Error Value :=
  match agg.arg with
  | none => pure (.int rows.length)
  | some e => do
    let all ← mapExcept (fun row => arg row e) rows
    let present := all.filter (!·.isNull)
    let values := if agg.distinct then distinct present else present
    match agg.func with
    | .count => pure (.int values.length)
    | .collect =>
      match (values.mergeSort fun a b => (Value.cmp a b).isLE).mapM
          (fun v => match v with | .atom a => some a | .list _ => none) with
      | some atoms => pure (.list atoms)
      | none => unsupported "a `collect` of a list"
    | .sum =>
      if values.isEmpty then pure .null else do pure (.float (← roundedTotal values 1))
    | .avg =>
      if values.isEmpty then pure .null
      else do pure (.float (← roundedTotal values values.length))
    | .min =>
      pure ((values.mergeSort fun a b => (Value.cmp a b).isLE).head?.getD .null)
    | .max =>
      pure ((values.mergeSort fun a b => (Value.cmp b a).isLE).head?.getD .null)
    | .stddev | .percentile =>
      unsupported "`stddev` and `percentile`, whose float kernels the registry stage adds"

/-- The rows of one group: those whose key values are the group's. -/
def groupMembers (keyValues : List (List Value)) (rows : List Row) (key : List Value) :
    List Row :=
  ((keyValues.zip rows).filter (·.1 = key)).map (·.2)

/-- The groups of a relation by its rows' key values: one per distinct key
tuple; with no keys exactly one, over empty input too. -/
def groupKeys (keyless : Bool) (keyValues : List (List Value)) : List (List Value) :=
  let found := distinct keyValues
  if keyless && found.isEmpty then [[]] else found

/-- `Group`: one row per distinct key tuple, null a key value like any other;
with no keys exactly one row, over empty input too. Each row holds the key
values, then the aggregates over the group's rows. -/
def opGroup (expr : Row → Expr → Except Error Value)
    (keys : List (String × Expr)) (aggs : List (String × Agg)) (rows : List Row) :
    Except Error (List Row) :=
  match mapExcept (fun row => mapExcept (fun key => expr row key.2) keys) rows with
  | .error e => .error e
  | .ok keyValues =>
    mapExcept (fun key =>
      match mapExcept (fun agg =>
          aggregate expr agg.2 (groupMembers keyValues rows key)) aggs with
      | .error e => .error e
      | .ok cells => .ok ((keys.map (·.1)).zip key ++ (aggs.map (·.1)).zip cells))
      (groupKeys keys.isEmpty keyValues)

/-! ### Order and Cut -/

/-- Two cells under a direction and a null placement: a null is placed by
`nullsFirst` whatever the direction; two values by the fixed value order,
reversed when descending. -/
def cmpPlaced (nullsFirst descending : Bool) (a b : Value) : Ordering :=
  match a.isNull, b.isNull with
  | true, true => .eq
  | true, false => if nullsFirst then .lt else .gt
  | false, true => if nullsFirst then .gt else .lt
  | false, false => if descending then Value.cmp b a else Value.cmp a b

/-- One order key's comparison: its written null placement, the fixed
order's when none is written (nulls last ascending, first descending). -/
def OrderKey.cmp (key : OrderKey) : Value → Value → Ordering :=
  cmpPlaced (key.nullsFirst.getD key.descending) key.descending

/-- The order keys, first to last, over each row's key values: the `i`th
key compares the `i`th value. -/
def cmpKeys : List OrderKey → Nat → List Value → List Value → Ordering
  | [], _ => fun _ _ => .eq
  | key :: keys, i =>
    compareLex (fun as bs => key.cmp (as.getD i .null) (bs.getD i .null)) (cmpKeys keys (i + 1))

/-- The tie rule's key: the identity of every reference column in column
order, then every column's value in column order, then the column names. A
column that holds no reference contributes null to the first part, so in a
typed relation the first part orders exactly the reference columns. -/
def tieKey (row : Row) :
    List (AtomKey × List AtomKey) × List (AtomKey × List AtomKey) × List String :=
  (row.values.map fun v => (if v.isRef then v else Value.null).key,
   row.values.map Value.key,
   row.names)

/-- The tie rule (section 2, `Order`): rows that tie are equal in every
column. -/
def tie (a b : Row) : Ordering := compare (tieKey a) (tieKey b)

/-- `Order`'s total order on rows carrying their key values: the keys, then
the tie rule. -/
def orderCmp (keys : List OrderKey) : List Value × Row → List Value × Row → Ordering :=
  compareLex (fun a b => cmpKeys keys 0 a.1 b.1) (fun a b => tie a.2 b.2)

/-- `Order`: the rows in the total order. Every key is evaluated on every
row first, and one that fails on a row fails the read. -/
def opOrder (key : Row → Expr → Except Error Value) (keys : List OrderKey) (rows : List Row) :
    Except Error (List Row) :=
  match mapExcept (fun row => mapExcept (fun k => key row k.expr) keys) rows with
  | .error e => .error e
  | .ok keyValues =>
    .ok (((keyValues.zip rows).mergeSort fun a b => (orderCmp keys a b).isLE).map (·.2))

/-- An unordered relation in the tie rule's order. -/
def tieSort (rows : List Row) : List Row :=
  rows.mergeSort fun a b => (tie a b).isLE

/-- `Cut`: the first `k` rows of an ordered relation; an unordered one is
ordered by the tie rule alone first. -/
def opCut (ordered : Bool) (k : Nat) (rows : List Row) : List Row :=
  (if ordered then rows else tieSort rows).take k

/-- A `Cut`'s row count: a literal, or an integer parameter of at least
`least`. -/
def countOf (scope : Scope) (least : Nat) : Count → Except Error Nat
  | .literal n => pure n
  | .param name => do
    match ← scope.param name with
    | .int n =>
      if (least : Int) ≤ n ∧ n < 2 ^ 64 then pure n.toNat
      else .error (.input s!"`${name}` is no count of at least {least}")
    | _ => .error (.input s!"`${name}` is no count of at least {least}")

/-! ### Correlate and Union -/

/-- The enclosing row a correlated term sees: the outer row's cells over the
environment's. -/
def innerEnv (env row : Row) : Row :=
  row.foldl (fun e cell => e.set cell.1 cell.2) env

/-- One outer row beside each inner row: the outer columns, then the inner
term's new ones. -/
def correlateRow (row : Row) (inner : List Row) : List Row :=
  inner.map fun r => row ++ r.filter fun cell => (row.get? cell.1).isNone

/-- `Union`'s right arm in the left arm's column names and order. -/
def alignRow (names : List String) (row : Row) : Except Error Row :=
  mapExcept (fun name =>
    match row.get? name with
    | some v => pure (name, v)
    | none => unsupported s!"a union arm with no column `{name}`") names

/-! ### Fix -/

/-- Naive iteration to a fixpoint over sets: each round adds the rows the
body derives that the relation does not hold, until a round adds none. A
round past the declared budget is `E7`; past the evaluator's own bound on an
undeclared one, `unsupported`. -/
def fixLoop (step : List Row → Except Error (List Row)) (overrun : Error) :
    Nat → List Row → Except Error (List Row)
  | 0, _ => .error overrun
  | fuel + 1, current => do
    let next ← step current
    let merged := next.foldl (fun acc r => if r ∈ acc then acc else acc ++ [r]) current
    if merged.length = current.length then pure current else fixLoop step overrun fuel merged

/-- The rounds a recursion with no declared budget may take. -/
def defaultRounds : Nat := 1000

/-! ### The evaluator -/

/-- What a term is evaluated against: an expression's scope, and the current
value of each recursive read inside its `Fix`. -/
structure Ctx where
  scope : Scope
  recs : List (String × List Row)

/-- A term's rows on one snapshot, inside the enclosing row `env`. -/
def eval (ctx : Ctx) (env : Row) : Term → Except Error (List Row)
  | .unit => pure [[]]
  | .env cols => pure [cols.map fun c => (c.name, (env.get? c.name).getD .null)]
  | .scan var ty => opScan ctx.scope.snap var ty
  | .expand input src dst _ _ edges minHops maxHops edgeVar => do
    pure (opExpand ctx.scope.snap src dst edges minHops maxHops edgeVar (← eval ctx env input))
  | .filter input pred _ => do
    opFilter (fun row => evalExpr ctx.scope row env pred) (← eval ctx env input)
  | .project input items keep _ => do
    opProject (fun row e => evalExpr ctx.scope row env e) items keep (← eval ctx env input)
  | .group input keys aggs => do
    opGroup (fun row e => evalExpr ctx.scope row env e) keys aggs
      (← eval ctx env input)
  | .correlate outer inner _ => do
    let rows ← eval ctx env outer
    let parts ← mapExcept (fun row => do
      pure (correlateRow row (← eval ctx (innerEnv env row) inner))) rows
    pure parts.flatten
  | .union left right => do
    let l ← eval ctx env left
    let r ← eval ctx env right
    pure (l ++ (← mapExcept (alignRow left.columns) r))
  | .order input keys => do
    opOrder (fun row e => evalExpr ctx.scope row env e) keys (← eval ctx env input)
  | .cut input k => do
    let rows ← eval ctx env input
    pure (opCut input.ordered (← countOf ctx.scope 0 k) rows)
  | .fix name body rounds lattice =>
    if lattice.isEmpty then
      fixLoop (fun current => eval { ctx with recs := (name, current) :: ctx.recs } env body)
        (match rounds with
          | some _ => .runtime .rounds "a recursion did not reach its fixpoint within its round budget"
          | none => .unsupported "a fixpoint that needs more rounds than the evaluator's bound")
        (rounds.getD defaultRounds) []
    else unsupported "a recursion over a `min` or `max` column, which stage Rec adds"
  | .recRef name _ => pure (((ctx.recs.find? (·.1 == name)).map (·.2)).getD [])
  | .call _ bindings body => do
    -- Every argument is evaluated in the caller's scope before any is bound:
    -- binding, never substitution. The body is closed.
    let args ← mapExcept (fun b => do pure (b.1, ← evalExpr ctx.scope [] env b.2)) bindings
    eval { ctx with scope := { ctx.scope with params := args ++ ctx.scope.params } } [] body
  | .score .. => unsupported "`Score`, which the search stage adds"
  | .approxTopK .. => unsupported "`ApproxTopK`, which the search stage adds"
  | .fuse .. => unsupported "`Fuse`, which the search stage adds"

end GQ
