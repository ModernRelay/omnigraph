# Explain

`explain` before a read declaration returns the query's v2 plan instead of
its rows; before a `load csv`
statement it returns the load's plan ([explaining a load statement](explain-load.md)).
It is a statement, one per file, after any declarations: the read it
explains may call the reads declared before it, and nothing follows it. The query is compiled and planned
against the target's schema and snapshot without executing it. Planning
may read metadata for byte estimates and index planning, including row-ID
and deletion metadata for overlays or index-detail discovery on legacy tables;
it does not execute query rows
or invoke the embedding client.

```gq
explain query adults() {
  match { $p: Person, $p.age > 30 }
  return { $p.name }
}
```

```bash
omnigraph query --query explain.gq --target ./graph.omni --format kv
```

The result is a table with one row per plan node, in the order an `EXPLAIN`
listing prints them:

| Column | Type | Meaning |
|---|---|---|
| `tree` | `String` | `logical_initial`, `logical`, `physical` or `datafusion` for a plan node; `plan` for the rows after the trees |
| `depth` | `I64` | the node's depth from its tree's root; absent on `plan` rows |
| `node` | `String` | the node kind (`TableScan`, `Filter`, `Expand`, `Projection`, …) or the operator (`ScanExec`, `FilterExec`, …); on `plan` rows the field name (`pass`, `route`, `logical_hash`, …) |
| `detail` | `String` | the node's own fields as JSON, without its children; an operator's own text; on `plan` rows the field's value, a string bare and anything else as JSON |

Every fresh physical `Scan` records `access`. `sequential` disables scalar
indexing. `index_probe` includes `index` (sorted names), `index_query` (a
Boolean tree with index name, family (`btree`, `bitmap`, `label_list` or
`ngram`), physical column and Lance-rendered search at each leaf), and `residual` (the indexed branch's remaining predicate, or
null). Uncovered fragments still apply the full filter. `runtime` records a
`reason`: ranking, search membership, join-generated filters or a dynamic
expression can add inputs unavailable during planning. Those reads retain
Lance's default. A dependent `id_lookup` adds `index`, its usable identity
BTREE name or null. Regenerate saved plans when switching builds. Replay refuses retired
system column spellings and costed expansions without `pinned_index_facts` coverage provenance.

A bare equality on a single String key can gain an identity predicate when
its ID index is usable. The written equality remains. Other key types are
not narrowed because supported historical IDs may use different spellings.

The `logical_initial` tree comes first (the logical plan as resolved, before
rewrite passes ran; the document's `logical_plan_initial`), then the rewritten
logical tree, then the physical tree, then the `datafusion`
tree, each in pre-order, so a node's children are the rows one level deeper
that follow it and the tree is rebuilt from the rows without loss. Every
physical row's `detail` carries `id`, the node's integer id in the physical
plan: unique within one plan, not stable across plans, and absent on
`logical` and `datafusion` rows. The explain document
(`Session::explain_query`) carries the same `id` on every node of its
`physical_plan`. A physical
`Expand` row's `detail` carries `mode` (`indexed_scan` or `csr`, the
traversal path the planner chose), `alternatives` (the modes the run may
switch to: the other mode when the cost model chose and may re-decide from
the observed frontier or a warm CSR; empty when
the mode was pinned or chosen without statistics), `frontier_estimate`
(the row-count estimate of the Expand's input, the frontier its first hop
starts from, which the mode was chosen from; `null` when the snapshot holds
no statistics or the hop starts from a `correlated` block's outer rows; the hop's own output estimate, which the destination's access
path is chosen from, is not a field).
It records `edges` as an object with `kind` (`named`, `alternation`, or `wildcard`)
and `members`, an array of `{ "edge_type": "Knows", "direction": "out" }`
objects. Directions are `out`, `in`, or `both`; names are canonical schema names.
`src_type` and `dst_type` are the endpoint types. `versions` maps every member name to its pinned dataset version or `null`
when absent. Budgeted selections have no CSR alternative. A traversal's destination is reached one of two ways. A
physical `Scan` row with `id_restriction` `input` reads the destination once
per slice of at most 256 traversal rows and carries `access` `id_lookup`. A
physical `HashJoin` row reads the destination table once (its second input,
a table `Scan` of it) and joins the traversal (its first input) to it; it
carries `binding`, the joined binding, and `fallback`, the access path the
run may take instead: `id_lookup` when the build refuses memory before the
traversal is consumed, `null` when the plan declares none. A run takes no
switch the plan does not declare; which side ran is in the
[`profile`](#profile) rows, never in explain. A physical `Scan` row of a
binding a `nearest` ranking ranks carries `ranked`: an object with `kind`
(`nearest`), `property`, `query` (the argument as the query wrote it, a
parameter name such as `$q` or a literal, never its bound value), `fetch`
(the candidates the index is asked for, the query's limit or the window's
`k`), `nprobes` (the `ann_nprobes` setting when the plan was built, the IVF
partitions probed per index delta; `null` is no cap) and `scope` (`order`
for the query's own ranking, `window` for a ranking drawn as a pattern step,
a fusion's `nearest` arm included).
A `nearest` scan's `policy` declares what the run may do when an attempt
leaves it short: `probe_factor` (each rescan multiplies the probe cap),
`flat_rescan_on_unreached`, `uncapped_on_missing_counters` and
`flat_when_eligible_within_fetch`. A `bm25` ranks no scan: it is an exact
`Score` row, which reads no full-text index. A physical `Score` row carries
`binding`, `type_name`, `property`, `kind` (`distance` or `bm25`) and
`fallback`, the side the run may take instead of its first: `two_pass` on a
`bm25`, whose one-pass side keeps a table of the matching documents, taken
when that table would pass the row's `retained_limit` (a quarter of the
plan's memory limit), and then reads the population's text again by
identity; `null` on a `distance`. A
physical
`Fuse` row has one input per `rrf` arm, each the subtree the arm's ranking
runs standing alone (a `nearest` window's ranked `Scan`, `Sort` and
`TargetCut`, an exact score's `Score` and the `Sort` by it, an ordered
read's `Correlate`); it carries `target`, `arms` (how each arm ranks:
`nearest`, `distance`, `bm25`, `ordered` or `rrf`), `k` and `weights`. The
fused rows are ordered by the `Sort` above it and cut by the `Page` row (the
logical tree's `Limit`). A physical `AntiJoin`
row (a correlated block: `not`, `exists`, `count` and the column aggregates)
carries `strategy`: `correlated` when its second input starts from the outer
rows through an `OuterReference`, `key_set` when the block's pattern runs once
from its own most bounded binding (an equality or a list membership on one of
its properties) and ends on the correlation binding, whose identity keeps or drops
each outer row. The planner chooses `key_set` only for a block that reads
nothing of the outer rows but that identity, and only when its row estimate is
lower; it then records the pass `anti_join_strategy` and the statistic
`anti_join_rows($x)` with both estimates. Either strategy returns the same
rows. The row also carries `fallback`, the path the run may take to the kept
rows instead of its first input: `id_lookup` on an `exists` block (`count {…}
> 0` and its equivalents included) under `key_set` whose first input is the
unranked table scan of the block's binding with no full-text filter (every
key the block's pattern reaches names a row that scan keeps), over a table
whose id index covers all of it (`index build` or `optimize` builds it; a
load alone does not), `null` on every other block. Which side ran is in the [`profile`](#profile) rows. A
physical `CrossJoin` row carries `filters`, the conjuncts over both bindings
it keeps pairs by, when it has any. A physical `ContainsJoin` row is the
planner's join for one `contains($r.x, $l.y)` conjunct: it carries `haystack`
(`$r.x`, the text searched) and `needle` (`$l.y`, the text searched for) as
GQ spells them, and `residual`, the other conjuncts of the same filter as
text; its second input is the table `Scan` of `$r`, whose `runtime_filter`
object names the `column` the join filters at run time (`x`), the `needle`
as `[binding, property]` and the `kind` (`text_contains_any`). A `Scan` row
carries no `runtime_filter` key unless a `ContainsJoin` marked it. A physical
`HydrateColumns` row at the root of a query plan (pass
`late_materialization`) carries `bindings`: per binding its `binding`,
`table` and the `columns` the output alone reads, which the scans below no
longer project (they read the row address instead) and which are fetched by
row address for the rows the root `limit` kept. Its `properties` carry
`retained_limit`, hydration's chunk budget: a quarter for what the storage
layer may read ahead, the rest for one chunk's fetched rows and their copies.
It is a budget, not a cap on all memory: the row that crosses it, up to eight
decoded rows waiting to be charged and the storage layer's soft read-ahead,
which can pass its share by one coalesced read, all come on top, as
[execution.md](../../dev/execution.md#v2-plan-lowering-one-node-one-operator)
states. Then one
`plan` row per optimizer pass that fired (`node` `pass`), and one per
remaining field of the explain document: `route` (the engine route the plan
describes), `logical_hash` (the structural hash of the logical plan),
`explain_version`, `operation`, the statistics used by planning and
`decisions`, its [cost decisions](cost-decisions.md) when it made any; then
`validation`, what plan acceptance checked: `{"scope": "exact_subset"}` when
the query is a member of the exact fragment (one binding, Boolean, integer and
String filters, an optional `bm25` ranking, property sort keys, a limit and a
projection of properties and the score) and every rewrite from its canonical
form was checked, `{"scope": "invariants_only"}` when the plan was checked
against the query's requirements alone. A plan that fails acceptance is never
explained: the query fails as it would fail to run. The
last `plan` row is `assumptions`, what the planner read to build the plan,
as one JSON object: `params`, the names of the parameters it read (never a
value); `settings`, each setting it read with its spelling (`ann_nprobes`;
`traversal` and `pin.<pass>.<bindings>` are test pins no public setting sets,
so `traversal` reads `auto`); `env`, each environment variable it read with the value it
resolved (`OMNIGRAPH_EXPAND_INDEXED_MAX_FRONTIER`,
`OMNIGRAPH_EXPAND_INDEXED_MAX_HOPS`, when the query traverses); `gate_policy`,
the `rrf_plan` mode and the prefilter gate's admission thresholds;
`memory_limit`, the query pool in bytes; `datasets`, each read table's pinned
version; `read_work_limit`, captured for every read; `plan_work`, the read's
plan budget and the work its compile and plan charged to it, which a replay
must charge again exactly; and `catalogue`, the fingerprint of each catalogue
table the plan read. Selector statements also capture
`traversal_work_limit`, shared across the execution, and `has_wildcard_traversal`,
retained through rewrites so historical replay can enforce the target rule. Every
planned document carries `pipelines`, the physical plan cut at each node whose
operator emits nothing before it has seen its whole input (`Sort`, `Aggregate`,
`AntiJoin`, `OptionalJoin`, `Correlate`, `Union`, `Fuse`, a load's `Validate` while a check reads the whole delta, a costed multi-hop `Expand`) and at each side input a node drains first (a
hash join's build, the collected left side of a cross join or a contains join, an anti-join's, an `optional`'s or a correlated read's inner tree, a union's
right arm, every fusion arm after the first): each entry names its `source`, its
`partitions` (the streams its source runs: a `load csv` source's
`max_partitions`, 1 for every other source), its streaming `operators` in run
order, the `sink` it drains into (the breaker node, a join's build side, or
the `consumer`) and `depends_on`, the pipelines drained before it starts. The pipelines describe the plan: a correlated block the
engine answers from the bulk CSR degree (a single-hop, filter-free existence
or row-count test) prints its inner pipeline without running it. Query plans
omit node `properties.schema`: complete pipeline
schemas are derived when lowering. Result nodes declare their output through `columns`. Every query scan records its pinned `version`, or
`null` when that type has no dataset in the requested snapshot.
The explain document's `statistics` includes one `index_facts(<table>)`
entry per read table, with index names, columns, kinds and fragment coverage.
Its origin identifies the pinned dataset version. Unknown coverage is `null`.
Traversal costing uses these facts; absent, unusable or incomplete endpoint
indexes receive scan cost. Saved plans retain this coverage. Older accepted
plans without coverage provenance continue to check coverage during execution.

Sort keys and ordering use GQ text such as `$p.name desc`, with a written
null placement after the direction (`$p.rank desc nulls last`); a ranked scan's
ordering names `$p._distance asc` or `$p._score desc`, and the physical
`Sort` above a search order leads its `keys` with that score key, followed by
the query's plain keys; a fusion's rows leave unordered, and the read's own
`order` sorts them by the fused score like any other column. A `Sort` row's `tiebreak` lists the metadata keys it appends after
`keys` (`$p.@id`, and `$e.@type` plus `$e.@id` for selected bound edges, the
bindings the query declares in the order its pattern binds them, then a
`from`'s value columns and any binding the query does not name), empty where
equal rows are indistinguishable; a `limit` with no `order` plans a `Sort` of
these keys alone; its `ordering` property
is its whole comparator, those keys included as `$p.@id asc`, and a `Filter`
keeps its input's ordering.

The `datafusion` tree is the plan the query executes: the
physical tree lowered to operators, every read operator omnigraph's own
(`ScanExec`, `ExpandExec`, `HashJoinExec`, `FilterExec`, `ProjectionExec`,
`SortExec`, `LimitExec`, `HydrateExec`, `CrossJoinExec`, `ContainsJoinExec`,
`AntiJoinMaskExec`, `FuseExec`, `ScoreExec`, `TargetCutExec`, `LetExec`,
`CorrelateExec`, `OptionalJoinExec`, `UnionExec`, `OuterReferenceExec`,
`CatalogueExec`, `MetadataCountExec`) except the aggregate, DataFusion's `AggregateExec`, one
row per operator with `depth` from
its nesting and `detail` the operator's own text (a filter's predicate, a
sort's keys, a scan's columns; `AntiJoinMaskExec` serves every correlated
block, `not`, `exists`, `count` and the column aggregates, and prints its
predicate, then `key_set` under that strategy). It is the tree of the query's first pass; a
search that widens its scan after a short answer lowers it again. An
`explain` runs nothing, so when the lowering would need the embedding client
(a `nearest` whose query is a string), the tree is left out and one `plan`
row `datafusion` reads `unavailable: …` with the reason.

## Row estimates

Every physical row's `properties` carries `estimate`, the node's
[row estimate](cost-decisions.md#row-estimates), the number every cost decision
below it read, except inside a `correlated` block, whose rules are asked without its outer rows; `properties.rows` is that number, known above the scans too.

## Profile

The run's `profile` describes each plan node in the explain row schema
(`tree`, `depth`, `node`, `detail`). Rows use `tree` `profile`, no `depth`,
the plan node's kind in `node` (`Scan`, `HashJoin`, `ContainsJoin`, …),
and its operator's JSON report in `detail`:

| Key | Meaning |
|---|---|
| `id` | the node's `id`, the same integer the physical explain row carries |
| `operator` | the operator's name (`ScanExec`, `HashJoinExec`, `SortExec`, …) |
| `status` | `executed` (a stream of the operator was polled) or `skipped` (in the tree, never polled) |
| `attempts` | one entry per pass: `rung` (0 the first pass, then the overfetch rung taken), `ran`, `actual_rows` (the operator's output rows) and `drained` (whether `actual_rows` is complete, defined in [execution.md](../../dev/execution.md#v2-plan-lowering-one-node-one-operator)) |
| `estimate` | the node's [row estimate](#row-estimates) as the plan's `properties` hold it (`rows`, `kind`, `rule`, `inputs`), beside the `actual_rows` of its attempts; `null` on a node that carries none. Nothing is computed: the quotient and the first departing node are the reader's |

`ran` is `true` or `false` on an operator without a choice, and on the
operator of a declared switch it is the side that ran: `hash_join` or
`id_lookup` on the `HashJoinExec` of a `HashJoin`, `csr` or `indexed_scan`
on the `ExpandExec` of an `Expand`, the mode the traversal ended on,
`one_pass` or `two_pass` on the `ScoreExec` of a `bm25` `Score`, and
`sequential` or `id_lookup` on the `AntiJoinMaskExec` of an `AntiJoin` whose
`fallback` is `id_lookup`: whether the block read its outer scan whole or
fetched the rows of its pattern's distinct keys by id. After
the node rows, one row per search decision the run took within its plan's
declared policy: `node` `gate` (a pre-pass gate's `plan`, `prefilter`,
`postfilter` or `proven_empty`, with its `fallback`, `forced`, `eligible` and
`corpus`) or `probes` (a `nearest` scan's `attempts`, each with its
`maximum_nprobes`, `flat` and `rows`), each with the node's `id` and the
overfetch `rung`. Explain itself runs nothing and carries no `profile` row; the
profile comes from the same run as the rows (`Session::query_inspected`, `Executed::profile`).
The row schema is `explain_version` 10. It replaces `RankFuse` with `Fuse`, removes `TextSearch`,
and adds `TargetCut`, `Score`, `Let`, `Union`, `OptionalJoin` and `Correlate`.
Each entry in `pipelines` has an `id` and `depends_on`. Its `source`, `operators` and `sink`
refer to `physical_plan` nodes by `id`. The pipelines describe what the engine executes.
Version 9 updated [expand estimates](cost-decisions.md#row-estimates) for repeated sources and undirected edges.
Saved plans use `bound_plan_version: 21`. The `body` contains the `plan` with row estimates and its bound `values`.
Replay envelopes use `replay_version: 2`. Rerun the query to replace older or unversioned artifacts.

A nearest scan also reports `node` `ann_metrics` for each measured attempt:

| `detail` key | Meaning |
|---|---|
| `id`, `rung`, `attempt` | the scan node, overfetch pass and zero-based position in that pass's `probes.attempts` list |
| `counts` | available `partitions_searched`, `partitions_ranked`, and prefilter loads, input rows, input batches and row IDs |
| `cumulative_times_ns` | available index-open, partition-load/preparation, prefilter-wait, CPU-queue-wait, search, query-preparation, distance/top-k and result-materialization timings, plus prefilter load/input/build timings, in nanoseconds |

`partitions_ranked` sums the total IVF partitions in each opened index delta;
`partitions_searched` counts the partitions actually searched. Their ratio is
not a recall measurement. This is a curated subset of native diagnostics;
index cache hits, misses and comparison counts are not exposed here.

Missing metrics are absent, not zero; an attempt without metrics has no row.
Timings include waits, overlap and accumulate across concurrent partitions;
their sum is not query latency. Diagnostics may vary on replay and do not
change probe decisions, result ordering or replay policy.

An operator that wrote scratch files reports `node` `spill`, one row per
pass that spilled:

| `detail` key | Meaning |
|---|---|
| `id`, `rung` | the plan node and overfetch pass |
| `spill_count` | the spill files the node's operator wrote, including a sort it ran itself, such as the pair sort of a bound-edge `Expand` |
| `spilled_bytes` | the bytes of those files as written; spill files are zstd-compressed, and the query's scratch quota counts these bytes |
| `spilled_rows` | the rows written to them |

A pass with no spill has no row. Whether an operator spills depends on the
query's memory budget, so these rows can differ between runs of one plan.

Then come one `node` `switch` row per [run-time choice](cost-decisions.md#run-time-choices)
at a declared switch, with the number the run had counted when it chose, and last one `node` `decision`
row per [cost decision](cost-decisions.md#in-the-profile) the run made again from the rows it counted.

An `Aggregate` node's `aggregates` array aligns with `exprs`, with `null` for
group keys. Each aggregate records its result `column`, `func`, declared `input`
and `result` types, `accumulator`, and `overflow` conversion. A type's `?` marks
declared nullability. Integer `sum` and `avg` use `exact_integer` and
`round_to_nearest`; floating-point `sum` and `avg` use `float64`, an exact total of
their `F64` values that `round_to_nearest` rounds once.

Aggregate, Projection and MetadataCount also print `columns`, an ordered list
such as `["total: F64?", "person: Person"]`. Names match executed result columns;
`?` records declared nullability, so `count` is `I64?` even when execution
returns no nulls. A node type names its complete projected object, excluding
Blob and Vector properties.

Expression-bearing plan fields have additive `typed_*` counterparts. Each
expression tree records `op`, the existing GQ text in `gq`, its stored `type`,
and ordered child trees in `args`. For example, `typed_exprs`, `typed_filters`,
`typed_filter`, `typed_keys`, `typed_left`, `typed_right`, `typed_residual` and
`typed_k` cover results, filters, sorts, block operands, join residuals and
rank constants. Ranked scans also expose `typed_query` and `typed_score`;
ContainsJoin exposes its retained `typed_conjunct`. A scan's `typed_filter`
contains its GQ conjunct trees; storage-only restrictions have no GQ tree.
An AntiJoin exposes its complete left block tree in `typed_left` and bound in
`typed_right`. Its `aggregate` records the aggregate leaf's `gq`, `func`, input
and result types, accumulator and overflow rule; bare row count has `null`.
Comparison casts wrap the finalized aggregate result. Integer block sum
therefore accumulates exactly, rounds once to F64, and then compares in the
stored domain. Row count is I64 non-null; column aggregates remain nullable.

A `cast` tree stores the converted type and one child carrying the source
type. Its `gq` text is identical to that child's, so existing text keys remain
stable. Types come from compiler declarations, including `?` nullability;
explain does not infer them. Mixed signed and U64 comparisons can use internal
`exact_integer` values (Decimal128), including list elements. This internal
type never appears as a public result column.

An `explain` statement is served by `omnigraph query` and `POST /query`. It
takes the same `--branch`/`--snapshot` target and `--params` as the query
itself and needs the same `read` policy decision. `mutate` refuses it, as does a
mutation declaration under `explain`. A load statement under `explain` takes
the same doors with a `--branch` target only: a historical `--snapshot` is
refused, since a load targets a branch head. Served load explain requests
require the load's `change` permission on that branch before source access.

Every read executes from its plan, so explain describes the route the query
runs.
