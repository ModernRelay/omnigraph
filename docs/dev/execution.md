# Query, mutation, and load execution

**Audience:** compiler and engine contributors
**Authority:** current execution pipeline; public language syntax belongs in
[the user query guide](../user/queries/index.md)

## Read pipeline

A query runs against one resolved `ReadTarget`:

1. Resolve the branch or graph snapshot once.
2. Parse and type-check `.gq` source against that snapshot's accepted catalog.
3. Lower the checked query to typed IR, keeping the declaration and its
   checked query beside it (`CheckedRead`).
4. Gather the planning inputs once: bound parameters (`now()` among them),
   constants folded to their values, statistics, settings and the index
   facts the full-text coverage of every ranked property is derived from.
   The statistics and index facts of a table are functions of its pinned
   version alone, so a live branch read derives them once per pin and keeps
   them with the held table handle (`TableHandleCache::derived`): a write,
   a branch or an index build names another pin and starts from none, and
   evicting the handle drops them. On a location with no e_tag (a local
   filesystem) the pin cannot tell a table deleted and recreated at a reused
   version from the old one; the facts inherit the handle's answer, the
   `invalidate_all` of a refresh that reloads rows. The cache's byte budget
   weighs manifests only, so a derived type must stay small.
5. Plan the query and accept the plan (see [Plan acceptance](#plan-acceptance)).
   To see which index a node scan reads, planning builds that scan's Lance
   plan, as the run will configure it. The query keeps the plan
   (`PlannedScans`, one per query) and the scan takes it once instead of
   building it again. It takes it only under an identical key: the table
   version the query pinned, the filter, the projection, the index choice,
   the batch size and any limit Lance applies. A scan with another key, a
   full-text read, a ranked read and a replayed plan build their own.
6. Bind the accepted plan's values and execute it against the same snapshot.
7. Serialize result batches at the calling boundary.

Type checking constructs a complete `CheckedReadQuery` or
`CheckedMutationQuery`. Its private fields retain typed expressions, scopes,
parameter declarations and operation metadata. Each input expression and
literal payload is resolved once per successful checking invocation, including
null members of literal lists. Equal expressions at different source locations
are separate occurrences.

Lowering and result-schema inference consume the checked value and read its
retained types. Callers use the same accepted catalog for checking, lowering
and schema inference. Lowering still inserts comparison casts, folds constants
and substitutes search scores; validation of the resulting IR remains fallible.
The compiler's occurrence tests check resolution counts independently and
assert that lowering and schema inference perform no further resolution.

The executor never refreshes a mutable branch head midway through a query.
Historical reads build from the requested immutable table versions; current
branch reads may reuse version-keyed derived state.

A historical read plans against the current accepted catalog. Its tables bind
by table identity (`Snapshot::bind_catalog_aliases`) and its properties by the
stable property id each physical column persists as
`omnigraph.stable_property_id` (`stored_field` in `engine/typed_value.rs`,
behind every scan, hydration and edge read). The binding records each table
whose pinned version differs from the live one (`Snapshot::contract_covers`);
only there can the column of a property's name hold another lifetime. On such
a table a property refuses when that column carries another id (a same-name
re-add), when the id sits under an earlier name (a rename since) or nowhere
(an addition since), and when the column carries no id (written before 0.10),
as Blob reads do. Crossing a rename is not supported.

Stable code owners:

| Concern | Owner |
|---|---|
| Parser, type checker, lowering | `crates/omnigraph-compiler/src/query/`, `src/ir/` |
| Read doors | `crates/omnigraph/src/exec/query_doors.rs` |
| Plan acceptance | `crates/omnigraph-planner/src/validate/` |
| Plan lowering, operators and context (engine v2) | `crates/omnigraph/src/engine/` |
| Lance scan boundary | `crates/omnigraph/src/table_store.rs` |
| Topology build/cache | `crates/omnigraph/src/graph_index/`, `runtime_cache.rs` |
| Mutation orchestration | `crates/omnigraph/src/exec/mutation.rs` |
| Pending read-your-writes state | `crates/omnigraph/src/exec/staging.rs` |
| Loader | `crates/omnigraph/src/loader/mod.rs` |

Avoid line-number links in documentation; these modules are the stable owners.

## Traversal and joins

Ordinary unbound named traversal and eligible bulk `AntiJoin` probes can use a
CSR/CSC `GraphIndex` scoped to the edge types actually referenced by the query. The cache key includes each
covered edge table's physical identity and version, so unrelated edge types do
not force a graph-wide scan and a lazy branch may reuse an identical inherited
table view.

The key also carries each table's detached pin (`staged_version`), native ref
and e_tag. Every write makes a new version or a new random detached pin, so a
later snapshot never matches a stale key. Eviction drops the cache's reference. A
write (mutation, merge) evicts the cached indexes that cover an edge table it
changed, on any branch; a publish of an unpublished commit evicts those of
every edge table its commit lists, which is every edge type. A branch create
or delete clears nothing, because it changes no key: graph tables never carry
a branch's own ref (a branch write stages detached on the inherited ref; see
"Table forks" in [Lance compatibility fences](lance-fences.md#table-forks)), so a recreated branch's tables
share `main`'s ref and can repeat a dead branch's version numbers. The new
random pin keeps them apart on every store, by construction. Where the store
gives an e_tag (S3, and local files on Linux), the e_tag also differs, and a
write to the edge table also evicts the old index, but neither is needed. A
deleted branch's indexes and held table handles stay until the LRUs drop them (8 indexes; 64 handles or 64 MiB). A
refresh, schema apply, optimize and the system-column upgrade clear the whole
cache.

The shelf, the last full-catalog decode of the persisted artifact, is cleared
only by those four and replaced only by a newer decode. It checks each
requested table's stamp on every serve, so it stops serving a written edge
table, but on a handle that writes edges after one artifact load it keeps that
stale full-catalog topology for the handle's life (at most one).

One artifact load or scan build runs at a time per handle
(`RuntimeCache::build_gate`). Queries that miss the cache together wait for
the gate and are then served the index its holder produced, so a scope's edge
tables are scanned once and not once per query; a miss on one scope also
waits for a build of another. A build that fails caches nothing and the next
waiter builds. A historical read (`run_query_at`) takes its index from the
same cache as a live read. Its key includes every requested edge name, even
when the table is absent at that snapshot. Successive historical reads can
leave eight distinct scan-built indexes resident after their queries finish,
alongside the full-catalog shelf. The entry count bounds neither retained
bytes nor peak build memory. Evicted indexes also stay live while readers
hold them. See G15 in the [engine contract](contract.md).

An explicitly bound edge must scan its edge table because topology alone does
not contain edge properties. Every edge probe (`graph.rs::scan_edges_stream`:
the bound-edge producer, an indexed hop) pushes its `key IN (keys)` list into
Lance when the key column has usable BTREE coverage, which turns it into
index lookups, or when the list holds at most 1,024 keys; a longer list over
an unindexed column is not pushed, because Lance 13 clones the pushed list
for every fragment it reads (it builds the physical expression once per
distinct expression), so that scan reads unfiltered and the engine keeps the
rows whose key is in one set of the keys (one more column read per fragment
no key is in, which only a long list pays for). It preserves incoming row/rank order and carries a
deterministic edge tie-break. An indexed hop (`graph.rs::scan_neighbor_map`)
holds each probe batch under its own `expand probe batch` charge only while it
interns that batch's endpoints. A probe batch can be a slice of a larger decode
buffer, and the pool charges the buffer by capacity. A correlated block (`not { ... }`,
`exists { ... }`, `count { ... } > 2`, `sum($d.size) { ... } > 100`) is one
anti-join over its typed inner pipeline, keeping each outer row by a
`SubqueryPredicate` on the aggregate of its matches.

Do not replace these shapes with eager cross-products. Rows between operators
are flat Arrow batches, not a factorized representation: an `Expand` copies
an input row's columns into every output row that row produces. What bounds
multi-hop fan-out is:

- deferred bindings: the compiler's IR lowering gives at most one binding of
  each connected pattern a `NodeScan`: the binding the leading search order
  ranks, else the first declared (`scan_root`). `Expand` introduces the rest,
  in either direction, so connected bindings never become a cross join closed
  by a filter;
- bounded streaming: every `Expand` emits chunks of at most
  `EXPAND_OUTPUT_ROWS` (256) rows through a two-batch producer channel, and a
  downstream `Limit` that stops reading cancels the producer (the `Expand` row
  of [the operator table](#v2-plan-lowering-one-node-one-operator));
- narrow rows: `projection_pushdown` reads only the columns the tree uses
  before destination rows are repeated per edge, and drops a traversal end's
  dependent scan when nothing reads more of that binding than its id
  ([reading a traversal's destination](#reading-a-traversals-destination));
  `late_materialization`
  moves return-only columns to a `HydrateColumns` node above a root `Limit` in
  a plan without an `Aggregate` ([filters and pushdown](#filters-and-pushdown));
- set semantics: an unbound traversal returns each endpoint pair once, and
  `{min,max}` hops are shortest distances from a BFS that keeps one visited
  set per source ([selected edge traversal](#selected-edge-traversal),
  [the traversal guide](../user/queries/traversal.md)).

### Selected edge traversal

Alternatives and wildcard lower to one `EdgeSelection` with canonical member
names, per-member directions and fixed endpoint types. Wildcard resolution uses
the captured `Catalog` once. Every member contributes a dataset pin, including
an explicit absent entry. Shared frontier and visited state preserve shortest
distance across mixed-type paths. Bound selections normalize common properties
and synthesize `~edge_type`; Lance never projects that query-only column.
Ordinary named bindings omit this payload because their `@type` expressions
are canonical String constants after compilation.

Statements with a selection declare `ExpandPolicy::Budgeted` and `IndexedScan`
for every expansion, including named and nested ones. They declare no CSR
alternative, and omit topology prefilters and bulk adjacency shortcuts. Forced
CSR is refused because the shared graph-index artifact can cover more than the
selected types. The ordinary cost model below applies to unbudgeted named
traversals. Unbound selections and named multi-hop traversals share the BFS
core; ordinary unbudgeted named single-hop traversals use `single_hop`.
Budgeted execution disables transitions to CSR. A budgeted producer prepares
its pinned member datasets once and consumes source windows of at most 8,192
rows. These windows are independent of upstream batch boundaries.

`QueryResources` owns one checked atomic traversal-work counter, captured in the
plan and shared across operators and overfetch retries. The plan validator
supplies a nonzero limit; a second generic settings entry is refused. Source
rows are charged when admitted to a window; each edge scan admits its pinned fragments' trusted physical
row total before execution, including deleted positions. Missing trustworthy
counts and physical-row sum overflow produce distinct admission errors. The
full selected-table count is charged for each nonempty frontier probe, even if
an index returns only a few neighbors. Examined adjacency entries and bound-source replication
also consume work. This bounds declared traversal row work, not source filtering,
destination scans, bytes or elapsed time. Memory, scratch and cancellation remain
separate. Neither fallback nor released memory refunds work.

Replay validates complete member pins, finite bounds, budget policy and counter
presence. It also checks each RankFuse arm against the complete canonical
downstream identity-key list; missing, reordered or duplicate saved keys refuse
before execution. Historical wildcard refusal checks both captured provenance and live
wildcard expansions. A selected dataset absent from the captured snapshot fails
when opened; empty input need not open it. Bound plans use a versioned envelope
and require regeneration when the stored version is unsupported.
The current envelope version is `BOUND_PLAN_VERSION` (`omnigraph-planner`
`bound.rs`, which lists what each version added); a plan saved under any other
version must be regenerated before replay. The replay envelope around a plan
carries its own version, `REPLAY_VERSION` (`validate/replay.rs`). It moves
when a field of the envelope changes meaning, a field of the plan it nests
under an unchanged `BOUND_PLAN_VERSION` among them, and an envelope of another
version asks for the query again. The envelope also records `RULES_VERSION`,
the catalogue of checks and rewrite rules its plan was accepted under. It
moves when a rewrite or a check changes which plans acceptance takes for one
query, with no change to the envelope's fields: a reader of another version
then asks for the query again before it decodes the plan, instead of calling
a plan it cannot judge invalid evidence. `SEMANTICS_VERSION` moves when one
recorded plan would evaluate to other rows.

### Expand path selection

For an unbound `Expand`, the mode (per-hop BTREE scans, `indexed_scan`, or
the in-memory CSR, `csr`) is a plan decision. The planner's
cost model (`omnigraph_planner::cost`: `choose_expand_mode`,
`CSR_BUILD_FACTOR`) decides at plan time from the row-count estimate of the
Expand's input (`estimate_rows`: the node type's `entity_count`, reduced
to one for equality on an `@key` or unique property and to one part in
`EQUALITY_SELECTIVITY_DIVISOR` (100) per equality on any other property, or
one part in the property's distinct count when the source holds one, then
multiplied per hop by the edge type's average fanout, an undirected hop
counting each edge at both of its ends, and capped at the larger of its
destination count and its edge count, the edges counted once for every row a
source has in an input of more rows than the source type, and at the input's
rows times that destination count, a dependent scan
keeping its input's rows scaled by its own bound; this is an estimate, not
an upper bound; one `Estimator` per plan makes each number once and keeps it
as an `EstimateRecord`, the rule, its inputs and the kind of the number,
which `derive_properties` prints on the physical node as
`properties.estimate`),
the manifest-resident edge and endpoint node counts the engine serves through
`PlanSource::expand_statistics`, pinned endpoint index coverage, the effective hop count and whether an
earlier `Expand` or `AntiJoin` of the same plan realized the CSR. The
decision is recorded on `PhysicalNode::Expand { mode, frontier_estimate,
policy }`, printed by `explain` and asserted by the GQT line `expand $s Knows
$d: mode …`; the pass `expand_mode` names it. `policy` (`ExpandPolicy`) is
the declared switch: `Costed { inputs }` when the cost model chose, so the
run may take the other mode by the same model and inputs; `Pinned` when the
session's traversal pin chose, and `Uncosted` when no statistics existed (the
plan records `csr` and no estimate); under both the run takes no other mode.
Under `Costed` the engine can reconsider a CSR choice when the observed first
frontier is smaller than the estimate and re-runs the cost model (a degraded BTREE is priced as a
full edge scan per hop; a CSR warmed by an earlier operator is free), and at
every indexed hop after the first re-decides with the observed frontier
(`should_switch_to_csr`). Every input of those re-decisions is on the node
(`inputs`, the two ceilings included) or is data of the run (the observed
frontier, the CSR this run built); the report row's
`ran` names the mode the traversal ended on, and the report's `switches` hold
each re-decision with that data ([run-time choice records](#run-time-choice-records)).

`coverage_provenance: pinned_index_facts` means coverage was derived from the
pinned catalog and is never probed again. A costed expansion that omits
this field or claims assumed coverage fails replay. Regenerate the plan
from the original query. The [index-facts
contract](architecture.md#index-facts-in-read-planning) owns catalog normalization.

| Setting | Default | Effect |
|---|---:|---|
| `OMNIGRAPH_EXPAND_INDEXED_MAX_FRONTIER` | `1024` | A larger estimated input frontier always selects CSR before the cost comparison. It is read once by `QuerySource::gather`, carried on every `Expand`'s cost inputs and recorded in the plan's `assumptions.env`; the run reads the plan's value. |
| `OMNIGRAPH_EXPAND_INDEXED_MAX_HOPS` | `6` | A larger effective maximum hop count always selects CSR before the cost comparison. Read and carried like the frontier ceiling. |
| the expand path | cost model | No session setting names it: the cost model chooses, and only the harness forces one through `SessionSettings::with_traversal` (`Traversal::Indexed` for per-hop BTREE scans, `Traversal::Csr` for the in-memory path), as the GQT `# traversal:` header pin does; the pin is read at plan time (`PlanSource::traversal`) and the engine runs a forced mode without the runtime corrections. |
| one cost decision | cost model | No session setting names it either: only the harness fixes one, through `SessionSettings::with_pins`, as a GQT `--- pin` section does. Each of the four recording passes asks `PlanSource::pinned_choice` before its rule; a pin it takes replaces the rule, leaves no decision record, and is listed in the plan's `assumptions.settings` as `pin.<pass>.<bindings>`. The planner never fails a query over a pin: one that names no decision site of the plan is not taken, and the harness reads that from the list. A pinned `Expand` runs as under the traversal pin; a pinned hash join keeps its declared fall to id lookups. |

The hop cap is a plan-time cap (the hop count is fully known when the plan is
built). A missing or nonnumeric value uses its default; a zero hop cap also
uses the default.

The frontier ceiling additionally binds execution: the cost decision reruns at
every indexed hop with the observed frontier, and a traversal that outgrows
the ceiling or the projected cost switches to CSR mid-flight, carrying its
visited state. `optimize` persists the built CSR/CSC to
`__graph_index/csr-current.bin` (format v3: detached-pin identity stamps and
self-describing sections inside a
digested payload); loads verify per-edge identity stamps and fall open to the
in-memory scan build, and the runtime cache shares one decoded artifact across
scoped requests with per-request freshness checks. Both execution paths have
identical query semantics, so the
mode override is an operational escape hatch and test seam only.

### Correlated block strategy

A correlated block's logical inner tree starts from the outer rows: its leaf is
an `OuterReference` and its first `Expand` leaves the correlation binding. That
`correlated` tree runs once over the whole outer batch, so its work is the
outer rows times the correlation binding's fanout, and every destination it
reaches is looked up once per slice of those rows. When the block's pattern
touches the outer rows only through the correlation binding's identity, the
planner also builds a `key_set` tree (`omnigraph_planner` `key_set.rs`): the
same pattern rooted at the block's most bounded binding (a key, unique or
plain equality or a list membership on its own scan, below the table's row count),
each `Expand` written toward that root reversed, ending on the correlation
binding's identity column with no scan of it. An unbound `Expand` emits one row
per distinct endpoint pair and a bound one one row per edge row, in either
direction, so every key meets the same matches. Pass `anti_join_strategy`
prices both from the summed row estimates of each chain (`chain_rows`, the
correlated one from the outer input's estimate), records `anti_join_rows($x)`,
and lowers the `key_set` tree only when it produces fewer rows; an unknown
estimate keeps `correlated`. Each hop is priced at its edge type's average
degree, so a hub root is under-priced: with a tiny outer side, `key_set` can
read every edge of the hub, bounded by that root's neighbourhood and never by
the outer rows. The recorded estimates make such a choice visible, and the
tree that is lowered prints them node by node: the `correlated` tree's records
are made under the outer input's rows (`Estimator::record_under`, the
`OuterReference` leaf under the rule `outer_rows`), the `key_set` tree's by
its own estimator. The `expand_mode`, `access_path` and `anti_join_strategy`
rules of a correlated tree are still asked with no outer rows: a hop that
starts from them is priced with no frontier estimate, its destination keeps
`id_lookup`, and a block nested in it stays `correlated` with no record. The
logical plan keeps the correlated tree as the block's meaning; the strategy is
the physical `AntiJoin`'s `strategy` and the GQT line `anti join $x: key_set`.
Plan acceptance refuses a strategy its inner tree does not have (check `block
strategy`), so an edited saved plan fails before it runs.

An `exists` block under `key_set` whose input is the unranked table scan of
its binding (`outer_scan_of`: bound to the binding, no ranking, no runtime
filter) declares `fallback: id_lookup` on the `AntiJoin` node
(`exists_lookup_fallback`): every key the block's tree yields names a row that
scan would keep, so the kept rows are the rows of the tree's distinct keys. The
operator runs the inner tree first and asks the access-path rule of the
observed keys, as `decide_expand_start` asks it of a traversal's frontier:
under `distinct keys × HASH_JOIN_RATIO < table rows` it fetches those rows by
id through the scan's own filters and projection (`lookup_rows`, one Lance read
of `id IN (keys)`) and never reads the table (`ran id_lookup`, the outer
`ScanExec` row `skipped`); otherwise it drains the scan and keeps its rows by
the key set (`ran sequential`). Plan acceptance refuses the fallback on any
other block (check `block fallback`): a `not` block keeps the complement, a
count or aggregate block whose comparison is not an existence test needs every
match (`count {…} > 0`, `>= 1` and `!= 0` are `exists` blocks, as the
compiler reads them), and an outer that is not that scan has columns one id
read does not yield; a scan whose filter holds a `search` or `match_text`
conjunct is not that scan, since it declares a score column. The planner declares the fallback only
when a BTREE covers every fragment of the table's id column in the plan's
pinned index facts (`btree_covers_column`, the test `expand_mode` makes of an
edge's endpoint column): without one Lance answers `id IN (keys)` by a scan of
its own, so a table that never ran `index build` or `optimize` keeps reading
the outer scan. The declaration is made when the block is lowered, and a
search order or late materialization can change that scan afterwards; a
fallback whose scan no longer qualifies comes off before plan acceptance
(`settle_block_fallbacks`), so a block on a ranked binding reads its scan.

A block stays `correlated` when its inner tree holds anything but `Expand`,
dependent `TableScan` and `Filter` nodes (a nested block, a second
component), when an `Expand` leaves a binding the pattern has not reached or
closes a cycle, when any filter or the block aggregate's argument reads an
outer binding (the correlation binding included: its identity is the key,
never a read column), when no binding is bounded, and under a
`traversal_work_limit`. The bulk CSR degree check needs a filter-free
destination, so its shapes never have a bounded binding and stay correlated.

## Filters and pushdown

Every read uses the v2 plan runner. The `engine` setting accepts only
`v2`. `Session::query`, `query_with_head` and `run_query_at` in
`exec/query_doors.rs` plan each read through `engine::execute_query`.
A query shape the planner refuses (`UnsupportedQuery`) produces the same
`BadRequest` on execution and on `explain_query`.

Filter placement is a planner decision, the `predicate_pushdown` pass
on a query plan (`place_query_filters`, per scope: the top-level tree and
each correlated block's inner tree on its own): a search filter that reads
only its field's binding moves to that binding's scan, the dependent scan of an
expansion destination included; a scalar filter on exactly one binding that
`QuerySource::filter_pushable` accepts moves to that binding's scan
(`ScanSpec.filter`, a `Predicate::Gq` carrying the `IRFilter`), including
the dependent scan that hydrates an expansion destination; a
filter on two bindings, one the scanner cannot lower, or one on an outer
binding inside a negation stays an in-memory `Filter` node where the query
wrote it. A scan with a
SQL-string filter inspects its planned filter for full-text demand (a
`contains_tokens` call or the `fuzzy` predicate); full-text index coverage
(`FullTextIndexRebuildRequired`) is checked only when a full-text query or a
full-text demand in a filter is present. A scan with no full-text query, no
SQL-string filter and no such call in its typed filters skips both.

A scan answers its search conjuncts in two ways (`SearchFilter`). `search` and
`match_text` are one Lance full-text query. `fuzzy` is a predicate on the
row's own value (`omnigraph_core::fts_fuzzy`), joined to the scalar filter: it
analyzes the query and the value with the parameters every full-text index is
built with (`fts_compat::index_params`) and compares terms by bounded edit
distance. It adds no score column and never reads postings, so its matches do
not depend on index coverage, and beside a `bm25` order it only decides
eligibility. Lowering answers each scan's search conjuncts once per scan node
per run (`ScanFilters::resolve`), before any row reaches the scan. A call its
predicate refuses, such as a `fuzzy` call with more than 256 distinct terms, is
refused whichever access path reads the scan and whether or not a row reaches
it. The table read, each id slice of a dependent scan or a hash join's
fallback, an anti join's kept rows and every probe rung reuse the answers.

String-built SQL is retained only at explicitly documented compatibility
seams. The camel-case regression and its two-parser boundary are recorded in
[the case study](case-studies/camel-case-filtering.md).

Column projection is the second pushdown dimension, the
`projection_pushdown` pass described below.

Join order is a planner decision too, the `join_order` pass, the first
rewrite after `resolve` on a query plan (`join_order.rs`). The top-level
chain of one `match` component (`TableScan`, `Expand`, dependent `TableScan`,
`Filter`) is started at one of the bindings whose scan `scan_row_estimate`
bounds below its table's row count, counting the conjuncts that read that
binding alone (a chain with no such binding keeps its written order: the
rows of an unbounded table are cheaper scanned in sequence at the root than
reached one by one through an `Expand`). For each candidate root the other
bindings are reached by the pattern's edges in greedy order of the
estimated frontier after each hop. A hop is priced by the estimator's own
two steps: the pairs the `Expand` emits (`expand_rows` under
`expand_ceiling`, a bag of endpoint pairs, so a many-to-one hop keeps its
input's rows) and the rows the destination's scan keeps of them
(`dependent_scan_rows` with that scan's bound); the frontier is the rows
kept. The root whose order costs the fewest rows in all (its own rows and,
per hop, the pairs emitted and the rows kept) wins; an edge the query
wrote toward the start is reversed (`EdgeSelection::reversed`: the reversed
traversal emits the same endpoint pairs, and acceptance matches a written
traversal in either orientation). The rebuilt chain emits the same bag of
rows in another sequence, so a `Limit` with no `Sort` under it can keep other
rows (`docs/dev/contract.md`, gap `G14`). A tie keeps what the chain `resolve`
folded does first: the root is, among the bindings whose order costs the
fewest rows, the one that chain reaches first (its own root, the
first-declared binding, when that is one of them), and a step takes, among
the edges with the smallest frontier, the one that chain runs first. A cycle's closing traversal, the one
`resolve` wrote into a temp binding with an identity filter, waits until the
binding it closes on is reached, and which traversal closes a cycle is still
the written order's choice. Only a chain whose root and every hop match the
written order is left as it is. The pass leaves alone a ranked plan (the ranking starts the
traversal), a plan with an alternation or wildcard traversal
(`has_edge_selections`: the traversal-work budget admits the orientation
the query wrote), a correlated block's inner tree and the expansions above
a `Join { kind: Cross }`.

Before a query runs, `accept_query`
(`engine/plan_source.rs`) hands the compiled `QueryIR` to the planner as
`Operation::Query`: `resolve_query` folds the `IROp` pipeline into a logical
tree (one `TableScan` per `match` binding, `CrossJoin` for a second binding with no edge, `Expand`, `Filter`, `AntiJoin` with its inner
tree over an `OuterReference` leaf standing for the enclosing rows, a leading
search function as `Nearest`, `TextSearch` or `RankFuse`, then `Projection`
or `Aggregate`, with a `Projection` above `Aggregate` for Boolean expressions
over aggregates, followed by `Sort` and `Limit`); the logical passes rewrite it
(`join_order` and `predicate_pushdown` above, `aggregate_pushdown`,
`projection_pushdown`); the
planner lowers it into a `PhysicalPlan` without consulting the registry. The
lowering is one-to-one except for ranking: a logical `Nearest` or
`TextSearch` becomes the `ranked` access path of its binding's physical
`Scan` (no node of its own) and the score key the physical `Sort` leads with,
and a logical `RankFuse` becomes a physical `RankFuse` over two copies of the
pipeline subtree, one per arm, each with its own ranked `Scan`; the fusion
appends the fused score as `<primary binding>._rrf` (`F64`) and the physical
`Sort` above leads with it, then the remaining keys, then the binding ids,
so `Limit` cuts rows and never fused entities (ADR 0047 §Total order). Before planning, the engine reads destination dataset file sizes
from pinned Lance manifests for the hash-join byte estimate. If the row ratio
allows a hash join but whole-table bytes reject it, the engine reads per-column
compressed sizes from Lance metadata and plans with those statistics. Sparse
frontiers and builds that already fit need no column-statistics I/O. Lance
caches file metadata; a cold candidate can fetch it. Planning
never scans query data. Ordinary execution builds no explain JSON or structural hash.
`explain_query` shares the run's path (the planner's `plan_and_accept`): plan,
await scan-access finalization, accept; it additionally renders the explain
document from that planning run. Finalization
first narrows safe single-String-key predicates, then records Lance's static
probe or sequential choice. A
lowering error is a planner defect surfaced as an error, never a fallback to
a hand-written sequence. `projection_pushdown` writes each scan and expansion destination projection
from what the whole tree reads through its binding: the key always, and `id`
only when something keys rows by it (a whole entity, `@id`, a traversal end, a
dependent scan, an anti-join's outer binding, a ranked scan, a declared
tie-break);
the projected node object's members (never a `Blob` or `Vector` column) for
a bare `$var` or a binding nothing references, the fail-open of #564 and
#704; every property an expression or a pushed filter names, a `Vector`
column included when one names it; `count($var)` demands the identity alone. An expansion destination
read for a property keeps identity, key and the named columns, and hydration passes this projection to Lance
before duplicating destination rows per edge. One read for nothing but its
id has no scan ([reading a traversal's destination](#reading-a-traversals-destination)).
Limits remain above destination hydration and filtering; no expansion cap
can discard candidates before those operators decide which rows survive.

Pass 6 (`late_materialization`) also runs on a query plan
(`optimizer::materialize_returns_late`). A return column that nothing but the
output reads (a bare `$b.property` item: not a key, the identity, a `Blob`, a
sort key, a column a filter, join, traversal or aggregate reads, or a return
the sort orders by alias) leaves its binding's physical scan, which reads
`_rowaddr` in its place; a `HydrateColumns` node above the root `Limit` names
each such binding's table and columns, and the return projection below carries
the binding's row address as `^binding` (`ROW_ADDRESS_PREFIX`) instead of the
column. The pass fires when the root is a `Limit` of `K > 0` rows, the plan
has no `Aggregate`, and the binding's scan is unique and unranked, or is one
of the two ranked arm scans of a `RankFuse`, which the pass rewrites together
so the arms carry ids, scores and the row address into the fusion (a lone
ranked scan keeps its columns); a binding
whose scan row estimate (`scan_row_estimate`: the manifest row count, one
row per bound value of a key or unique property, one in 100 per bound value
of any other) is at most
`HYDRATE_ROW_RATIO` (4) times `K` keeps its columns. A scan below a limit reads more rows than the limit keeps whenever a
sort, a filter or a traversal sits between them, and even a bare scan reads
ahead of a consumer that stops early: Lance schedules I/O up to the scan's
I/O buffer before the first batch is consumed. The logical plan keeps the full projection; the physical scan's is
the narrow one. Row addresses are safe to fetch by because one query reads
one pinned snapshot: the address read by the scan is the row's physical
location in that same table version.

`aggregate_pushdown` replaces a direct unfiltered `count($var)` over one
scan with a `MetadataCount` leaf. Every item in the `Aggregate` must count
that same binding; a Boolean `Projection` above it remains in place.
Property counts, grouping, filters, traversal, joins and search keep the
ordinary aggregate. The operator calls Lance's `count_rows(None)`
on the query's pinned snapshot, returning one nonnullable `I64` per count
alias, including zero for an empty table. Deletions are excluded and output
sorting and limits are preserved. It reads no identity or property columns;
older Lance metadata may require file metadata or deletion-vector reads.
Planning and explain do not read the count. The pass runs on every query plan; no `PlanSource`
method or setting disables it.

`engine/lower.rs` lowers the physical tree to one DataFusion physical plan
(`Arc<dyn ExecutionPlan>`) that `engine/run.rs` executes under the query's
own `SessionContext` (`engine/context.rs`: `TrackConsumersPool` over
`FairSpillPool`, one partition, 8,192-row batches) and collects. Every read
node lowers to exactly one operator, so the lowered tree has the plan's shape
node for node; every operator is omnigraph's own (`engine/operators/`, backed
by `engine/scan.rs`, `engine/graph.rs`, `engine/expr.rs` and
`engine/search.rs`) except the aggregate, which is DataFusion's
`AggregateExec` over GQ expressions:

| `PhysicalNode` | Operator | Provider |
|---|---|---|
| `MetadataCount` | `MetadataCountExec`: exact live-row count from the pinned dataset, with the single output row charged to the query pool | omnigraph |
| `Scan` | `ScanExec`: `execute_node_scan` with the projection and pushed filters read off the `ScanSpec`, the schema declared before running. A `ranked` scan runs under a `SearchMode` built from its `RankedAccess` (the index, the ranked property, the query argument), the bound plan's value table (the query vector by node id, the parameters) and the pass's `Pass` (the overfetch rung, the gate's eligible set), so Lance ranks while scanning and appends `_distance` or `_score`. A scan whose `ScanSpec` carries a `runtime_filter` marker holds a `RuntimeFilterSlot` its `ContainsJoin` fills before the scan executes, and takes the closed `RuntimeFilter` enum from it (`TextContainsAny` its one variant). Every unranked table read (no `ranked` access, so no search mode), marked or not, is a pipeline operator (`operators/scan/pipelined.rs`): it reads Lance batches of at most `lance_batch_rows(batch_bytes)` rows under the byte target `batch_bytes` (Lance 13 decodes whichever bound is smaller; the explicit row bound takes precedence over the `LANCE_DEFAULT_BATCH_SIZE` fallback), `PIPELINED_READAHEAD` (2) batches decoded ahead and at most `PIPELINED_IO_BUFFER_BYTES` (64 MiB) fetched ahead, both outside the pool; it holds each batch as `v2 scan input`, sieves it when a join left a filter (a batch kept whole or emptied is a slice of itself; a mixed selection is copied only once the batch's `v2 scan batch` charge admits the copy) and releases the input, and kept batches gather under one `v2 scan batch` charge until they reach the session's batch rows (the rows of a `Limit` directly over the scan's projection, when one is there) or the byte target, then leave as one batch held until the consumer takes it: Lance reads a batch per fragment, and a per-batch consumer (an indexed hop's lookup) would otherwise pay once per fragment. The table is never held whole, and a consumer that stops (a `Limit`) stops the read. When that `Limit` sits directly over the projection of a read with no pushed filter, no full-text query and no runtime-filter marker, its rows also reach Lance as `Scanner::limit`: with no filter and no ordering Lance plans only the fragments that hold the first live rows, from the manifest's row and deletion counts (`Scanner::plan_scan_range`), instead of opening up to `fragment_readahead` fragments before the stream is dropped. A filtered read keeps the early stop alone, since Lance pushes no limit through a filter; only a marked scan records `runtime_filter_rows_read` (every row it reads, an inert scan's too), `runtime_filter_rows_dropped` and `runtime_filter_inert`. A ranked scan and its ANN ladder is a breaker through `execute_node_scan`, which collects its batches; a dependent scan reads one slice of its input at a time; all of them build the Lance scanner through one `NodeRead`, and read `_rowaddr` when the plan defers a return column of their binding | omnigraph |
| `HashJoin` | `HashJoinExec`: the build (a table `ScanExec` of the destination with the pushed filters and projection) drained under the query pool and hashed on `<binding>.<id>`, the traversal (`probe`) joined in its own order, one `take` per side per probe batch, output charged as `hash join output`; the declared `id_lookup` fallback is a branch of the same operator (below); the first probe batch is read before the build, so an empty probe executes nothing on the build | omnigraph |
| `RankFuse` | `RankFuseExec` over its two arm subtrees, each lowered once with its own ranked `Scan`; the operator ranks each arm by its score column, the fused binding's id and planner-declared downstream row keys before fusing. Selected edge keys place concrete type before id. Fusion identifies and scores the fused node by its id, emits every arm row with the fused sum in `<binding>._rrf` (`F64`) and neither sorts nor cuts: the `Sort fetch N` above orders and the `Limit` cuts rows; body `fuse_arms` | omnigraph |
| `CrossJoin` | `CrossJoinExec`: the left input collected under the query pool, every left row paired with each right batch, output charged as `cross join output`; an empty left executes nothing on the right. The node's `filters` (conjuncts over both bindings) run in the join; every pair goes through one `PairBuffer`, which charges each right batch's row-size scratch before it grows it, filters the held pairs into a kept batch when it holds the session's batch size of pairs, when their estimated bytes reach the producer's batch bytes, and at each right batch's end, and sends the kept batches as one output once their rows reach the batch size or their bytes the batch bytes (the rest once the right input has ended, sent by the shape through `Streamed::pairs`), so an output exceeds the batch size by at most one kept batch | omnigraph |
| `ContainsJoin` | `ContainsJoinExec`: the planner's join for a `Filter` over a `CrossJoin` holding a `$r.x contains $l.y` conjunct whose `$r` is the unranked table `Scan` on the right and whose two properties are text (`optimizer.rs` `filtered_cross_join`, reported as the `join_algorithm` pass; a search order that later ranks that scan takes the marker off again and turns the join back into the `CrossJoin` of its conjuncts, `Lowering::unmark`, since a ranked scan runs under a search mode and no runtime filter); the filter's other conjuncts are the node's `residual`, and the right scan's `ScanSpec` carries `runtime_filter` (`column`, `needle`, `kind` `text_contains_any`), which the engine's lowering turns into the `RuntimeFilterSlot` both operators share; the lowering refuses a plan (a replayed or edited one) whose marked scan's column or needle differs from its `ContainsJoin`'s, or whose marked plain table scan no `ContainsJoin` fills (a marker on any other scan is not read, and that scan reads unfiltered). The left input is collected under the query pool (`contains join left`); the join admits its `PairBuffer`, then fills that slot (a fill first clears any earlier execution's filter) with one Aho-Corasick automaton over the distinct non-empty `y` values, charged once as `runtime filter needles` and shared with the join (the scan is left unfiltered when a value is empty, since that value is in every text, though the join still pairs through the automaton; none, and the join tests every pair, when the pool refuses it; no right execution when every value is null); both operators print `runtime_filter=$r.x contains any($l.y)`, and `ScanExec` sieves each Lance batch through it as the `Scan` row describes (`runtime_filter_rows_read`, `runtime_filter_rows_dropped`, `runtime_filter_inert`; the join's `runtime_filter_needles`). At its first right batch the join builds its needle rows over that same automaton, which the streaming scan may still be sieving through (`contains_join=aho_corasick`; only the row tables are charged, as `contains join needles`): each non-null text pairs only with the left rows of the needles it holds, the pass over a text stopping once every needle is found and checking for cancellation every 4,096 occurrences, and each empty needle's row pairs with each non-null text; when the pool refuses the needle rows it pairs every row. Every pair goes through the same `PairBuffer` as `CrossJoinExec`, which tests only the `residual` conjuncts on the needle-rows path, whose every pair holds the `contains` conjunct by construction, and the `contains` conjunct with them on the every-row path; with the right scan streaming, the join's memory is the left side plus the shared automaton, the needle rows, one right batch and one output batch, beside the producer queue's two batches in flight. `contains_join_matcher` is 1 when the run paired through the needle rows, 0 when the pool refused them, and absent when no right row reached the join; `contains_join_pairs` counts the pairs found for the non-empty needles before the residual conjuncts, beside a matcher of 1 | omnigraph |
| `Filter` | `FilterExec`: every `IRFilter` of the node as one conjunction over the wide batch (`evaluate_filter`), so a filter over two bindings reads two columns. A later conjunct, and the right side of `and`/`or`, needs only the rows still undecided (`evaluate_filter_where`): with none it does not run, with at most 20% of the batch it runs on those rows alone, gathered over the columns it reads, and above that share it runs on every row. The result equals evaluation on the undecided rows alone, but whether a decided row is evaluated depends on that share, so an operand that can fail on a row's value must take the gathered path at every share | omnigraph |
| `Expand` | `ExpandExec`: an unbudgeted named unbound single hop uses one vectorized walk per input batch (`operators/single_hop.rs`); unbudgeted named multi-hop drains its input into the BFS breaker `execute_expand`. Budgeted expansions, including selected multi-hop, consume fixed source windows through `SourceWindows`, which the shape cuts from the input and hands to the body one at a time (`Streamed::windows`). Bound edges use the bounded pair producer, spillable pair ordering and incremental hydration within each input batch or budgeted source window. Output chunks contain at most 256 rows (`expand_pairs` counts pairs handed on); dropping the stream at a downstream `Limit` cancels the producer | omnigraph |
| `AntiJoin` | `AntiJoinMaskExec` over the outer plan and the lowered inner plan. `correlated`: the bulk CSR degree mask when the predicate counts rows and the inner is one single-hop, filter-free, unbound expand over the `OuterReference`; else the outer rows are tagged, the inner plan runs over `OuterReferenceExec` under the same `TaskContext`, each inner batch folds into `SubqueryAggregate` per outer row as it streams, without being held, and the predicate applies to the folded rows. `key_set`: the outer rows are drained, each distinct `<outer_var>.<id>` gets one `SubqueryAggregate` group, the inner plan (no outer leaf) streams and each batch folds into its key's group (an inner key no outer row holds into a discarded group) without being held, and each outer row takes its key's verdict, a null key that of no matches. With `fallback: id_lookup` (an `exists` block over the unranked table scan of its binding) the inner plan runs first and its distinct keys decide the side: few against the table (`HASH_JOIN_RATIO`), the kept rows are fetched by id and the outer scan never runs (`ran id_lookup`); else the scan is drained and kept by the key set (`ran sequential`) | omnigraph |
| `OuterReference` | `OuterReferenceExec`: the leaf of an `AntiJoin`'s inner tree, standing for the enclosing rows; lowering refuses one outside an `AntiJoin` inner tree. | omnigraph |
| `Projection` | `ProjectionExec` over `GqProjectionExpr` per return expression, output charged as `projection output`; above an aggregate it evaluates Boolean expressions over aggregate leaves and group keys, resolving each `AliasRef` by its input column name and emitting the public return columns in written order; when a `Sort` consumes it, every column the sort reads and every declared tie-break metadata column follow the return columns under the hidden prefix `~`, which the sort drops; under a `HydrateColumns` it skips the deferred return items and carries each deferred binding's `_rowaddr` as `^binding` | omnigraph |
| `HydrateColumns` | `HydrateExec` (`operators/hydrate.rs`): per input batch, in chunks planned from the costliest output row seen (its decoded row and its copy; four rows first), the distinct `^binding` addresses of each binding, sorted and grouped by fragment, read from its pinned table through `FileFragment::open` and `FragmentReader::take` with the deferred columns' projection and one row per decode task. Each decoded row is copied at its own size through `WorkMemory::take_once` (charged as `hydrate fetch`; Lance's row can slice a buffer of the whole read) before the fetch waits for the next, at most `ROWS_IN_FLIGHT` (8) rows decoding at once and `FRAGMENTS_AHEAD` (4) fragments' reads scheduled ahead. A fragment whose data files are in the table's own base is read in one coalesced request through an engine `ScanScheduler`, whose I/O buffer, a quarter of the bound, is reserved for the operator's life as `hydrate read-ahead`; a fragment holding a file Lance reaches through a `base_id`, for which Lance 13 opens its own scheduler unless a per-base cache is supplied, is read one row per request and counted as `single_row_reads` (only a table fork created before v11 holds one; a graph branch's writes stay in the table's own base). An address the table does not hold is an integrity error. The rows are copied to every output row that names them through `WorkMemory::interleave_once`, which admits each copy (one per output row, so a row a join repeats is copied per repetition; a null address costs a null row) as `hydrate output` before Arrow builds it. The bound is `hydrate_chunk_bytes(pool)` (an eighth of the query pool, the node's declared `retained_limit`): the read-ahead reservation, then the decoded rows and their copies within the rest. A fetch stops once its decoded rows pass half of that rest, and the window is planned again from the widest row decoded; a chunk whose copies would exceed it keeps a prefix halved until they fit, the rest starting the next chunk. So the operator holds at most the bound and the row that crosses it, with at most `ROWS_IN_FLIGHT` rows decoded and not yet charged, and Lance's read-ahead past its buffer is at most the request at the head of its queue, which Lance may coalesce from many rows' ranges (up to its maximum I/O size, 16 MiB by default), so the read-ahead share is soft. A chunk is charged as `hydrate chunk`, keeps only its output once built, and is sent as it is built; `hydrated_rows` counts the rows and the `peak_chunk_bytes` gauge records the most one chunk held, every decoded row included | omnigraph |
| `Sort` | `SortExec`: with a `fetch`, a streaming top-k (every input batch merged into the retained best `fetch` rows and released, so the pool holds one batch and `fetch` rows at a time); without one, the whole input held under the query pool (no spill) and sorted once. Keys are `lexsort_to_indices` over the node's `order_by`, `nulls_first = !descending`, then the metadata columns of the node's declared `tiebreak`, ascending; the `~` columns are dropped on the way out. The planner (`optimizer::sort_tiebreak`) declares identity columns in binding-name order, with selected bound-edge type before its ID. Each metadata key already explicitly ordered is omitted independently; group rows and a `return` whose every expression is an order key need no hidden ties; `projection_pushdown` reads an id only for a declared tie-break, a traversal, a dependent scan, an anti-join, a ranked scan or an expression naming `@id`. The planner writes a search order's score key (`$d._score desc`, `$d._distance asc`) first and the query's plain keys after it, with the limit as `fetch`; a fusion plans one `Sort` above it, led by `<binding>._rrf desc`, and none inside an arm; an aggregate under a search order plans a `Sort` only when the query writes further order keys (those keys, then the group keys) | omnigraph |
| `Limit` (`Page` in explain JSON) | `LimitExec`: passes batches and cuts the last one at the bound; a limit of zero executes nothing below it | omnigraph |
| `Aggregate` | `AggregateExec` (`Single`) with the group keys and aggregate arguments as `GqProjectionExpr`s over the wide batch (the compiler stores `AggSignature`, the planner selects `AggregateSpec`, and lowering executes it; integer `sum` uses a `Decimal128(38,0)` accumulator and converts the total once to `Float64`; `avg` and floating-point `sum` use `Float64`); `count($v)` counts the identity column; DataFusion emits group keys before aggregate leaves. An upper `Projection` computes the public results from those columns; without one, `run_plan` restores return order through `lower::in_order` | DataFusion |

### Reading a traversal's destination

`projection_pushdown` drops the dependent scan of an `Expand`'s destination
(`elide_endpoint_scans`) when the tree reads no column of that binding but
its id (`count($m)`, `$m.@id`, a sort or tie-break on it, a further hop from
it, a block's key) and the scan carries no pushed filter, fragment scope or
access path. The `Expand` already emits `<binding>.<id>`, the column the scan
would have produced. The scan is an inner join on that id, and it would keep
every row once: every edge's end exists at the snapshot the edge is read
from, under an id its table holds once, and is of the end's type (contract
`E3`, `write:6`, `merge:3`; every write route derives its endpoint and
retained-edge checks from the schema in `omnigraph_compiler::ir::checks_for`,
and a write prepared before another moved the head prepares again). So the
rows, their multiplicity and their order are the `Expand`'s. The rule reads
the plan's own demand and no statistic, so it holds for either direction, a
selection, a hop range and a block's inner tree alike. A property, a whole
node, or a pushed filter of the end keeps its scan: a filter on the end's id
that `predicate_pushdown` placed on the scan keeps it too. With no scan the
read asks for no property of the end, so at an earlier commit it answers
across a rename of the end's type or key since (`read:3`); a scan that stays
projects the key and refuses there when the key was renamed.

What follows from a plan with no scan of a binding: plan acceptance takes
the `Expand` as that binding's read when its `dst` and `dst_type` are the
binding's and no expression of the query, in any scope, reads more of the
binding than its id (`Requirements::read_beyond_identity`, derived from the
lowering, never from the plan), so a saved or edited plan that drops the scan
of an end the query reads is still refused (`binding identity`); a block's
key-set tree is built without the
scan and never roots at such a binding (`key_set.rs`); the bulk CSR degree
check reads the `Expand` directly (`bulk_row_count`); and no `access_path`
decision is made or recorded for the binding, so a pin naming it is not
taken. Nothing here answers a projected count from the CSR degree: the
`Expand` still reads the edge rows.

The rewrite and the changed check are rules version 5 (`RULES_VERSION`). A
version 2 reader takes only a scan as a node binding's read, so it would call
a plan without the scan invalid evidence; a version 5 reader would take a
version 2 plan under checks it was not accepted by. Each therefore refuses
the other's envelope as replan-required. The envelope's fields, the bound
plan's shape and what a given plan evaluates to are unchanged, so
`REPLAY_VERSION`, `BOUND_PLAN_VERSION` and `SEMANTICS_VERSION` stay.

A traversal's destination that keeps its scan is reached one of two ways, chosen when the
planner lowers a `TableScan` with an input (pass `access_path`). `id_lookup`
is a dependent `Scan` (`id_restriction=input`; explain prints `access:
id_lookup`): `ScanExec` over its input, one Lance read per slice of at most
256 rows, `id IN (slice ids)` with the pushed filters, aligned to that slice;
work scales with the frontier. `hash_join` is a `HashJoin` node over the
traversal (`probe`) and a table `Scan` of the destination (`build`) with the
same pushed filters (search predicates included) and projection, so the table
is read once: `HashJoinExec` drains the build under the query pool, hashes it
on `<binding>.<id>`, and probes it with the traversal's rows in their order,
so nothing materializes the traversal and the output order is the probe
order; its output has the schema the dependent scan declares (the probe's
columns without the destination id, then the destination's). The rule:
`hash_join` when the table's row count is at most `HASH_JOIN_RATIO` (16) times
the input's row-count estimate (the traversal's output, not the Expand's
`frontier_estimate`, which is its input) and its estimated projected bytes fit one
quarter of the query pool. Unknown row or byte estimates select `id_lookup`.
The byte allowance leaves room for the build-side copy and hash table; it is
an admission estimate, not a bound on all allocations inside the join. For
projected variable-width columns, the estimate adds their compressed bytes
and per-column offsets to the projected fixed widths. Missing column
statistics fall back to whole-table file bytes. Unread columns do not inflate
the estimate when column statistics are available. Compression can still
make this heuristic underestimate decoded storage. The fallback is plan data:
`HashJoin.fallback` declares `id_lookup` (explain prints `fallback`), and a
memory refusal while the build is drained releases the build and runs the
per-slice id lookup over the whole probe inside the same operator; a join
whose plan declares no fallback lets the refusal propagate. Once the build
holds, memory failures propagate; output, probe, scratch and non-resource
failures never trigger this retry. The runtime metric `hash_build_fallbacks`
records the switch, and the `HashJoinExec` row of the execution report names
the side that ran (`ran: "hash_join"` or `"id_lookup"`). The operator reads
the first probe batch before it executes the build, so a traversal with no
rows (a source the gate proved empty) never reads the destination and the
build scan's report row reads `skipped`; an empty build stops the probe after
that first batch.
Every omnigraph operator charges what it allocates to the query's
`WorkMemory` before it leaves: the hash join its build and its output (`hash
join output`), the cross join its left side and its output (`cross join
output`), the projection its output (`projection output`), the sort its
retained rows and the batch it merges (its whole input when it has no
`fetch`), the streamed scan the batch in flight (`v2 scan input`, `v2 scan
batch`), the hydration its taken rows and its output (`hydrate chunk`).
Shared Arrow buffers keep their existing charge.
New output that exceeds the pool is refused with the typed
`query_memory_bytes` error before downstream consumption. `AggregateExec`
reserves its own state through DataFusion's pool and may spill.

A ranked `ScanExec`, `AntiJoinMaskExec` and `RankFuseExec` build a complete
output batch before emitting it in `batch_size` slices; multi-hop `ExpandExec`
retains its frontier and visited sets but emits its pairs in chunks of at
most 256 as the walk finds them. Their `WorkMemory` reservations use the
query's pool. Graph work admits
frontier, index, mask, rank-map and string storage before growing those
structures; Arrow take and concatenation outputs have admission reservations
before materialization.

A single unbound hop (`max_hops == 1`; `ExpandExec`'s display prints `streaming=true` for it and for a budgeted expansion) never retains its frontier. Per
input batch it translates the source ids to dense ids through the CSR's
source dictionary and walks each source's adjacency slice (the CSC too for an
undirected step) into two `u32` vectors, source ordinal and dense
destination; the only per-edge work is the push and a generation stamp that
emits each distinct destination of a source once, in first-occurrence order.
At most 256 pairs are emitted per slice. Destination ids are copied from
the CSR dictionary only for that slice; source columns use one Arrow `take`
of the input batch, with both allocations charged per slice. An indexed start (`mode=indexed_scan`) runs one
`key IN (batch ids)` scan per input batch into a per-batch interner and
neighbour map, and the #533 policy is evaluated between input batches over
the rows seen so far, switching the remaining batches to the CSR. The
multi-hop BFS in `graph.rs` drains the frontier, walks every hop with
`visited`/`seen_dst` sets, and emits each chunk of at most 256 pairs as it
fills, charged to its own `expand emissions` reservation and released once the
chunk is hydrated. The first chunk is what lets a `Limit` finish early; its
stream drop cancels the producer, which the walk sees at its next per-neighbor
`check()`.

Bound-edge `ExpandExec` runs per input batch: the batch is held, its matched
edge pairs are produced through a two-batch queue, each queued batch owning a
separate memory lease. DataFusion sorts those pairs by source-row ordinal,
edge identity and destination identity under the same memory and scratch
budgets; a source row's pairs never cross an input batch, so batches in
input order keep the order of one global sort. This ordering remains a
blocking stage per batch and may spill. Destination hydration then runs
incrementally and sends batches through a second bounded queue into the
ordinary DataFusion consumer. The complete expanded result is never
collected inside this operator.

The bound-edge pipeline uses at most 256 rows per batch and targets at most
one thirty-second of the query memory budget, capped at 1 MiB. Wide batches
are compacted into independent buffers; an indivisible wider row remains
subject to the query pool. Queue length alone is not the memory bound:
producer-held chunks, queued buffers and consumer handoffs are all charged.
`RecordBatchReceiverStreamBuilder` owns producer cancellation and propagates
failures; blocked CPU work also checks cooperative cancellation. This is a
producer/stream bridge, not a parallel graph-partition scheduler.

Whether an operator holds its input is one planner fact,
`PhysicalNode::shape()` (`PipelineShape::Streaming` or `Breaker`), and the
inputs a node drains whole before its streamed input runs are
`PhysicalNode::collected_sides()`; explain's `pipelines` reads both. The
engine's lowering checks the fact at `built`,
where every node meets its operator: a node whose operator's emission
(`EmissionType::Final` for a `Breaker`, `Incremental` for `Streaming`)
disagrees with its cut is refused, so the cut explain's `pipelines` prints
is the one each operator declares; a source and the `FragmentWrite` sink, whose
`DataSinkExec` inherits its input's emission, declare no cut and are
compared against nothing. The engine makes the shape a consequence of
construction (`engine/operators/shape.rs`): every operator holds one shape
value and builds its output stream only through it. `Breaker` owns the
materialization (`stream`: one batch sliced out after the body returns;
`held`: a producer whose collect stage has no sender and whose emit stage has
no input), `Streaming` drives the operator one input batch at a time
(`map`: an inline adapter; `produce`: a producer calling the `Streamed`
body's `open`, then `batch` per input batch, then `finish`, and executing the
streamed input only after `open`, so a collected side or a filled runtime
filter is in place first; `batch` is the one call of a body that holds the
sender and `finish` holds none, so a body cannot keep its input back and send
it at the end, and what leaves after the input has ended is what the shape
flushes itself, each bounded by its own threshold: the last short source
window of `Streamed::windows`, handed to `batch` like any other, and the kept
rows of `Streamed::pairs`, fewer than one batch), and `Source` is a leaf's
free producer. A join
drains a side only through `CollectedSide`. The producer channel, the
breaker's slicer and the poll counter are private to that module, so no
operator declares an emission beside the stream it builds. DataFusion's own
`AggregateExec` is built through no shape and meets the same check.

`QueryResources` tracks retained Arrow buffers by allocation identity. Child
arrays and null buffers participate, and shared views or slices reuse one
charge while any operator lease retains that allocation. This avoids charging
an unchanged buffer again at every graph-operator boundary. When a breaker
finishes, its output leases replace its input/work leases; stream teardown
releases the leases it owns. This accounting covers query-owned operator
state, not a process-wide RSS cap or concurrent-query admission. Shared graph
indexes and storage/runtime caches have separate lifetimes.

Node scans, indexed traversal scans, edge-property reads and destination
hydration build Lance plans through `TableStore::scan_plan_with` and execute
them with the query's `TaskContext`. `WorkMemory::stream` preserves a declared
ordering when combining partitions and caps each scan-plan `SortExec` input at one quarter of the
query memory budget and at most 37.5 MiB. Lance splits and deep-copies oversized
batches. If a single copied row exceeds the cap, the scan reports its measured bytes.
The outer plan's `SortExec` is omnigraph's and holds its whole input under the
pool instead. Retained scan batches are admitted through the shared Arrow
accounting.

Each spill-capable reservation is limited to half the query memory budget.
This makes an accumulating sort spill before it takes the space needed by its
batch producer. Each reservation of a sort's merge consumer
(`ExternalSorterMerge[n]`) has the same limit, although DataFusion registers it
as unable to spill. The merge holds `sort_spill_reservation_bytes` from the
sort's first input batch on, idle until the merge runs, and DataFusion frees
it at every spill as the headroom its in-memory sort grows into: a sixteenth
of the budget, at least a third of the budget up to 512 KiB, at most
DataFusion's default of 10 MiB, so from 8 MiB up the sort holds at most nine
sixteenths while its batches accumulate and the producer of its input has the
rest at every budget. Under 1.5 MiB a sixteenth left the in-memory sort
too little headroom at spill time beside a second spilling consumer (a
grouped return's aggregate), so the third stays there. Above the two spill files a merge
must read together, the merge grows its reservation one spill-file read
buffer at a time for as long as the pool admits the growth, and reads fewer
files per pass when refused, so without the limit it could take nearly the
whole budget from the graph work consuming its output. The limit also applies
to that two-file minimum and to the merge's in-memory batch building, where a
refusal fails the query. The limit is per reservation, not per consumer.
Other reservations that cannot spill, such as `SortPreservingMergeExec[n]`,
have no half-budget limit and can still grow when combined usage is high. All
fallible growth also checks total usage against the full query cap. Every reservation uses the same tracked pool;
there is no separate pool or dummy reservation. This policy does not guarantee
space for arbitrary wide graph allocations, which can still be refused.

DataFusion operators that support spilling, including sorts, may use the
query's scratch directory under its 100 GiB quota. Spill files are
zstd-compressed Arrow IPC (`SPILL_COMPRESSION` in `table_store.rs`, which
ordered scans use as well), and the quota counts them at their compressed
size. The custom graph breakers
do not spill: a refused reservation returns `OmniError::ResourceLimitExceeded`
with `query_memory_bytes`. Exhausted DataFusion memory and scratch quotas are
classified as `query_memory_bytes` and `query_scratch_bytes`, respectively.
The pool is the session's `query_memory_bytes` (default 150 MiB,
`OMNIGRAPH_QUERY_MEMORY_BYTES`), captured on the plan; a test can install a
smaller task-local limit (`instrumentation::with_query_memory_limit`). These quotas do not bound every allocation
inside Lance or Arrow.

`ExpandExec` runs traversal work on `spawn_blocking` with cooperative
cancellation checks. Dropping its consumer signals that work to stop;
reservations held by the worker remain alive until it exits. A query-owned
registration precedes each graph producer and blocking job. The registration
outlives its captured future, resources and abandoned result, including on
panic or cancellation. `QueryContext::run_owned` drops the completed execution
future, closes new root registrations and joins these children before returning
success, an error or the original panic payload. This includes a panic when
dropping the completed execution future; successive search passes share the
same scope. Dropping an embedded caller closes registration while surviving
children retain their leases. HTTP/MCP read execution stays owned after caller
disconnect or response timeout, allowing this join to finish.
After closure a root registration (`QueryWorkScope::register`, which
`WorkMemory::blocking` takes) is refused; a live child adds workers only through
its own lease (`QueryWorkLease::child`, `WorkMemory::blocking_owned`).
This covers Omnigraph's graph workers, not opaque DataFusion tasks or native
Lance/storage I/O, and cannot authorize engine reuse.

The wait in `run_owned` has no deadline. It ends when every registered worker
has dropped its lease: a running blocking poll drops it when the poll returns,
and a cancelled worker stops at its next cooperative `memory.check()`.
`GraphIndex::build`, the whole-input `lexsort_to_indices` call in the sort
operator and the hash-join build loop run without a check, so a cancelled
worker inside one of them finishes that stretch first. An aborted blocking job
that is still queued holds its lease until the blocking pool dequeues it.
The `/query` route has no route timeout. No benchmark or timing test
measures the latency this wait adds to a query that errors or stops early.

Custom operators
publish output-row and elapsed-compute metrics, with `output_batches` for
every `ExpandExec` and scan metrics for ANN
probe/search outcomes. `engine::execute` keeps the nearest prefilter gate and ANN overfetch ladder, so a
replay runs them too; each attempt lowers and
runs a new plan under the same query context.

The plan is observable without running: the GQ statement `explain query …`
(`FileBody::Explain`) reaches `query_with_head` like every read, and the
engine answers the gate's document, the rewritten logical
plan, the physical plan, the lowered DataFusion plan and the passes that
fired, as rows (`tree`, `depth`, `node`, `detail`: one row per node of each
tree in pre-order, the `datafusion` tree rendered by DataFusion's
`displayable(root).indent(true)`, then `plan` rows for the passes and the
other fields). An explain lowers the plan but runs nothing, so a `nearest()`
over a string query, whose embedding needs the embedding client, gets a
`plan` row `datafusion` naming the reason in place of that tree.
`Session::explain_query` returns the planner's document
itself, without the lowered DataFusion tree. A `.gqt` case's
`--- expect plan` compares it; case settings and query prefixes apply.
A load statement's explain (`explain load csv …`) answers the same document
under the same `explain_version`, its `datafusion` row saying the operators
are lowered only at execution ([explain-load.md](../user/queries/explain-load.md)).
Destination hydration uses the planned projection; edge-property attach
retains its complete property projection.

## V2 plan lowering: one node, one operator

The planner owns the walk from a `PhysicalPlan` to operators.
`PhysicalPlan::lower` (`crates/omnigraph-planner/src/lower.rs`) refuses a plan
in which a node is the input of two consumers or a live node is unreachable
from the root, then visits the tree from its root, inputs before their
consumer. For each node it calls one method of the `Lower` trait with the
node's `NodeId`, its fields and its already lowered inputs. The trait has one
method per `PhysicalNode` variant and no default body, and the walk's match
has no catch-all arm, so a new variant does not compile until the walk and
every `impl Lower` handle it. `Lower::Op` is an associated type; the planner
crate does not depend on DataFusion.

A new variant is one line of the `physical_nodes!` declaration
(`crates/omnigraph-planner/src/physical.rs`): its fields, its explain name,
its child fields, and four classification tokens, `shape:` (its
`PipelineShape` over the streamed input), `sides:` (the inputs its operator
drains whole), `cut:` (the most rows it keeps) and `order:` (the order its
output leaves in, `order_of(input)` for an order-preserving operator). The
macro generates `shape`, `collected_sides`, `row_cut` and `order` as matches
with one arm per kind, so a line without a token does not compile, at that
line, and a constant per kind is never an arm elsewhere. The matches that read
fields stay hand-written and are named in
`crates/omnigraph-planner/tests/physical_node_matches.rs`, which parses the
crate and refuses a default arm beside named kinds and a match over kinds at
any other site; the `Lower` walk, the engine's lowering and the catalogue
golden (`@Operator`) then report the behaviour the new kind still owes. Two calls are not one per node:
`anti_join_outer` runs between the outer and the inner tree of an `AntiJoin`,
and `finish` runs once with the lowered root. A `RankFuse` has two input
subtrees, one per arm, and the walk lowers each once; a subtree reached
twice is refused before any method runs. The `hash_join` method receives the
probe and the build lowered, with the build scan's `ScanSpec` in its
`HashJoinFields`, so the fallback lookup reads the same filters and projection.
The `contains_join` method receives the collected side and the marked right
scan lowered, with the node's `haystack`, `needle` and `residual` in its
`ContainsJoinFields`; the engine builds the scan's `RuntimeFilterSlot` from
the scan's own `runtime_filter` marker when it lowers the scan and hands it to
the join by the scan's node id, so nothing is re-derived from the join's
conjuncts.

A scan's `TableRef` carries a `TableSource`: `Dataset`, the pinned Lance
dataset and branch, or `Catalogue`, a built-in `@` type whose rows the
binary derives from its registries (`crates/omnigraph/src/engine/catalogue.rs`).
`Lower::scan` dispatches on the source before any dataset lookup: a
catalogue scan lowers to `CatalogueExec`, a leaf over the registry rows
projected and prefixed like a stored scan, with no storage handle and no
fallback. The planner's storage-dependent passes (metadata counts, late
hydration, contains joins, filter pushdown, index access) check the source
and leave catalogue scans alone; acceptance refuses a catalogue-bound storage
node before lowering; a plan records each catalogue table's fingerprint in
its assumptions, and a replay on a binary with another fingerprint is
refused. The `og_catalog` scope (`crates/omnigraph/src/catalogue.rs`) runs
the same path with no snapshot: `EngineContext`, `QuerySource` and
`Lowering` hold the snapshot as an option, and a node that asks for it fails
its lowering by name.

The values a run needs ride beside the plan in a `BoundPlan`
(`omnigraph-planner/src/bound.rs`): the resolved parameters (`now()` among
them) and, per `nearest` scan, its query vector keyed by node id. `bind`
(`engine/bind.rs`) fills that table and is the only place the embedding
client is used; explain binds with a resolver that refuses the client, which
is how a `nearest()` over a string query reads `unavailable`. A bound plan
serializes through planner-owned mirror types (`mirror.rs`) and reads back
equal (`omnigraph-planner/tests/integration/bound_plan.rs`); the `SearchMode` of a
ranked scan is built from the plan node, the value table and the pass, never
from the `QueryIR`.

Nothing reads the `QueryIR` after acceptance returns, and the types say so:
`execute(accepted: AcceptedBoundPlan, context: &EngineContext)` (`engine/mod.rs`)
is the run, and `EngineContext` holds the snapshot, the catalog, the graph-index
handle and a load plan's facts, each data and not a decision: no session setting and no environment
variable reaches execution. `execute_query` is gather, plan, bind, execute,
with the IR and the `SessionSettings` used by the first two only. Every
run-time choice the run makes is data the planner wrote:

- Compiler return items store their executed column name and declared type.
  Aggregate, Projection and MetadataCount own exact output schemas; Sort,
  Limit and HydrateColumns preserve those schemas. Under HydrateColumns the
  projection's operator carries every declared column but the deferred ones,
  plus a hidden row address per hydrated binding, and HydrateExec emits the
  deferred columns with their declared fields, so the root again matches the
  projection's declared schema. Projection and Aggregate capture named node
  object declarations from catalog members, including logical `@id`, member
  types and nullability. Fresh and replayed plans validate their result schemas
  using these stored declarations. Pipeline-node schemas remain conservative.
  GQT compares declared results with inference and execution. Production
  projection, aggregate and final-root checks compare declared Arrow types,
  result order and observed non-null guarantees.

- Every expression stores its declared type; explicit `Cast` nodes carry the
  compiler's numeric comparison conversions. Execution and scan pushdown apply
  those conversions, including declared F32 rounding and the Decimal128 carrier
  for mixed signed/U64 comparisons. A narrowing literal cast builds the
  array directly from the members proved exact at the target type. For a
  64-bit integer tested against a numeric literal list, lowering keeps exact
  members together and puts any required floating-point comparisons in a
  separate membership test. Parameter values cannot select another
  comparison domain. Fresh and replayed plans validate local expression rules
  before empty paths can skip evaluation. The separate final block comparator
  remains the next stage's boundary; its ordinary child expressions are typed.

- Each `Aggregate` stores an aligned `AggregateSpec` for every aggregate return
  expression, with no spec on group keys. Its `AggSignature` records input and
  result types including nullability. Fresh and replayed plans validate these
  contracts before execution; lowering checks property input and result types.
  Decimal integer-sum state stays exact through grouping and spilling.

- `plan.assumptions()` (`Assumptions` in `omnigraph-planner/src/physical.rs`)
  records what the planner read: the parameter names it asked
  `filter_pushable` about, every setting it read by name and spelling
  (`traversal`, `ann_nprobes`), every environment variable it read by name
  and resolved value (`OMNIGRAPH_EXPAND_INDEXED_MAX_FRONTIER`,
  `OMNIGRAPH_EXPAND_INDEXED_MAX_HOPS`, through `expand_statistics`), the gate
  policy, and the memory limit. The planner (`plan_traced`) reads the source through a recording wrapper
during synchronous optimization. Async scan
  finalization uses the original source's same gathered dataset pins and
  resolved parameters; it reads no additional settings.
  `bind` refuses a binding that lacks an assumed name, `QueryContext` is sized
  from the assumed limit, and the run reads no ambient limit and no
  environment variable.
- The gate policy (`GatePolicy`: the `rrf_plan` setting as `PrefilterMode`,
  `OMNIGRAPH_RRF_GATE_RATIO`, `OMNIGRAPH_RRF_GATE_MAX_IDS`) and the two
  indexed-path ceilings are read once in `QuerySource::gather`
  (`engine/plan_source.rs`, the one pre-planning reader of configuration,
  and the one file under `engine/` that may call `std::env`) and reach the
  run through the plan.
- `ann_nprobes` is `RankedAccess.nprobes` on a `nearest` scan, written by
  the planner from `PlanSource::ann_nprobes`; the traversal pin is
  `ExpandPolicy::Pinned` on the `Expand`. The lowering reads both off the
  node.
- Every switch the run may take is declared on the node whose operator
  takes it, as the planned choice plus the allowed alternative: `fallback:
  id_lookup` on a `HashJoin` (a join whose plan declares none lets a build
  refusal propagate), `mode` plus `ExpandPolicy` on an `Expand`
  (`Costed { inputs }` may take the other mode, `Pinned`, `Budgeted` and `Uncosted` may not; explain prints `alternatives`), and `fallback:
  id_lookup` on an `exists` `AntiJoin` over the table scan of its binding
  (a block whose plan declares none always reads that scan). The operator sets its `switch` gauge
  metric to the side it took, and the report says which side ran:
  `Attempt.ran` is `true` / `false` (polled or not) on an operator without a
  choice, and on `HashJoinExec`, `ExpandExec` and an `AntiJoinMaskExec` with
  a declared fallback the side taken (`hash_join` / `id_lookup`, `csr` /
  `indexed_scan`, the mode the traversal ended on, `sequential` / `id_lookup`);
  an operator with a declared switch that polled but took no side (an empty
  probe) reports `true`. The GQT lines `hash join $d ran id_lookup`, `expand … : mode csr ran
  csr` and `anti join $p: key_set ran id_lookup` read it from the report of the same run, joined by node `id`;
  the tail of a `ran` clause reads the node's [run-time choice records](#run-time-choice-records).
- A pre-pass is a `Prefilter` on the node it serves: `RankFuse.prefilter`
  feeds the `bm25` arms' scans, `RankedAccess.prefilter` on a standalone
  `nearest` scan feeds that scan. It names the ranked type, the required
  first hops (the top-level `Expand`s leaving the ranked binding with
  `min_hops > 0`; the planner computes the shape fence) and the scan ids it feeds. `rrf_prefilter_gate` and
  `nearest_prefilter_gate` (`engine/search.rs`) take the descriptor and the
  policy, read the store (FTS coverage, adjacency, corpus size) and write the
  eligible set into the `Pass` keyed by node id; a descriptor with no
  admissible hop records the shape fallback. A scan the gate
  proved empty yields no rows itself, so the tree above it runs over nothing.
- The overfetch ladder is `RankedAccess.overfetch`, a list of `OverfetchRung`
  (`Wider { factor, k }` steps up to the ceiling, then `Exact`) the planner
  writes for a standalone `nearest` with a limit. `execute` takes only rungs
  from that list, in order, skipping a `Wider` rung whose `k` already covers
  the type; a rerun's report `rung` is the index of the declared rung it took
  (1 is the first rerun), so a report names only declared choices. Whether
  the return aggregates (no ladder) is the `Aggregate` node, and the limit is
  the `Limit` at the root.

`Session::replay_bound_plan` (`exec/query_doors.rs`) executes a bound plan
through the same `execute` with a context built from the target, and nothing
else about the query: no settings argument exists, and
`engine::plan_pins_snapshot` refuses a snapshot that does not hold every
dataset the planner read at the identity it recorded in
`Assumptions.datasets` (path, Lance branch and version per table key, or its
absence); `Expand.versions` records every selected member's version, while the
`version` on a `Scan` or `MetadataCount` row is the
same fact printed for the reader.
It is `pub` and `#[doc(hidden)]` for the replay tests
([test ownership](test-ownership.md#plan-replay)): with the settings gone from the
context, the memory limit on the plan and the snapshot pinned, result rows,
operator choices and adaptive search decisions are a function of the
serialized bound plan and the snapshot, and a replay repeats those choices.
Optional ANN diagnostics are observations of that run: elapsed timings and
cache-dependent work can vary between replays and do not participate in
plan decisions or deterministic trace comparisons.

The report is also the `profile` surface
([explain.md](../user/queries/explain.md#profile)): `Executed::profile`
writes each report row back as one row in the explain row schema, `tree`
`profile`, `node` the plan node's kind, `detail` the row's own fields.
Nearest scans additionally copy a bounded set of native counters and timers
from the completed scan's execution summary into separate `ann_metrics`
rows. Each row identifies its scan, overfetch rung and probe attempt; absent
metrics stay absent. Timings are cumulative nanoseconds and may overlap,
including across concurrent partitions. They are not additive query latency.

The read engine's implementation is `Walk` in `engine/lower.rs`, with
`Op = Arc<dyn ExecutionPlan>`. `sort_merge_join`, `hydrate_by_address`,
`row_compare`, `classify_three_way` and `page` return an error, since no
engine operator executes those change-feed and merge variants, and so does
`delta_source`, the executor's staged delta; each refusal is an explicit method.
Every other node method builds exactly one operator and records it against the
node's id; `finish` builds nothing. The lowered tree therefore has the plan's
shape node for node: an operator's children are its node's inputs' operators,
in the node's input order, and no operator stands in the tree without a node.
What connects nodes is inside the operators:
memory charges live in the operator that allocates (`WorkMemory` in the hash
join, the cross join, the projection and the sort), the id-lookup fallback is
a branch of `HashJoinExec`, the arm sorts of `rrf()` are inside
`RankFuseExec`, and the columns a `Sort` reads travel from the `Projection`
below it under the hidden prefix `~` and leave in the sort. A return node
inside an `AntiJoin` inner tree is refused. The one DataFusion operator left
in a read tree is `AggregateExec`; it emits its group keys before its
aggregate leaves. For Boolean expressions over aggregates, an upper
`Projection` evaluates the public results through `AliasRef` input columns
and already emits them in return order. `lower::return_order` walks through
root `Sort`, `Limit` and `Page` nodes; only when it reaches `Aggregate` does
`run_plan` reorder the collected result through `lower::in_order`.

After each pass `pass_rows` (`engine/run.rs`) walks `plan.post_order()` in
lockstep with the built operators, refuses a tree whose shape is not the
plan's, and writes one report row per node from the node's operator's own
`metrics()`. A row carries the operator's name, `status` and `attempts`:

| Field | Value | Meaning |
|---|---|---|
| `operator` | `ScanExec`, `HashJoinExec`, … | The one operator the node built. |
| `status` | `executed` | A stream of the operator was polled. |
| `status` | `skipped` | The operator is in the tree and no stream of it was polled: the build scan of a hash join behind an empty probe, the right subtree of a cross join behind an empty left, everything under a `Limit` of zero rows or a `Sort` with a fetch of zero, an `AntiJoin` inner tree the bulk check answered without. |
| `attempts` | `rung`, `ran`, `actual_rows`, `drained` | One entry per pass: `rung` 0 is the first pass and each rerun of the overfetch ladder appends one whose `rung` names the declared rung it took (`RankedAccess.overfetch[rung - 1]`); `ran` is `true` / `false` (polled or not), or on the operator of a declared switch the side that ran (`hash_join`, `id_lookup`, `csr`, `indexed_scan`); `actual_rows` is the operator's `output_rows` metric; `drained` is `true` or `false` for an omnigraph operator (its stream reached its end or not) and `null` for a DataFusion operator (`AggregateExec`), whose end no counter observes; `actual_rows` is complete only when `drained` is `true`, a lower bound otherwise. |

An operator pass that spilled also adds one entry to the report's `spill`
list, kept apart from the rows so that replays, which compare the rows, do
not depend on the memory a run had: the node's `id`, the pass's `rung`, and
the operator's `spill_count`, `spilled_bytes` (bytes written, after
compression) and `spilled_rows`. A DataFusion plan an operator runs itself,
outside the tree, reaches it through that operator: `WorkMemory::stream`,
which executes every such plan, registers the plan's own spill counters on the
operator's metrics. The counters are shared, not copied, so the row reads what
the plan has spilled whenever the report is built, including when a `Limit`
cut the run short and the operator's cancelled worker has not yet wound down.
DataFusion's spilling operators create these counters in `execute`, before
they are polled, so only operators that the plan's own `execute` reaches at
once are seen: a spilling operator below a multi-partition
`CoalescePartitionsExec`, whose spawned tasks execute its input later, is not.

Polled is read off the operator's metrics: omnigraph's operators count a
`polls` metric on every poll of the streams they hand out (`operators::polled`),
and `AggregateExec`, which counts none, is read through its `output_rows` and
its end timestamp, since its stream skips empty batches and records its end.
`Executed` (`engine/report.rs`) holds the result, the `BoundPlan` that
ran (the plan and its values), the `Explain` rendered from that same plan, the
report, and the acceptance evidence and schema digest a replay envelope needs.
`Session::query_inspected` (`exec/query_doors.rs`) returns it; the door is
`pub` and `#[doc(hidden)]` because its callers, the GQT runner and the engine's
integration tests, are other crates, and it refuses an `explain` statement. `Session::query` returns the same rows and discards the
report. Every node of the physical explain JSON carries its `id`, the key the
report rows use, and the key the `ran` lines of a case's `--- expect plan`
read ([test ownership](test-ownership.md#plan-replay)).

### Cost decision records

A query's cost pass decides through a function of named inputs in
`omnigraph_planner::cost` (`choose_access_path`, `choose_expand_mode`,
`choose_materialization`, `choose_anti_join_strategy`) and pushes a
`CostDecision` (`decision.rs`) where it decides: the pass, the choice, the
inputs, and `rows_of`, the physical node whose output rows its row estimate
stands for. A rule that was not asked, or that did not decide, leaves none.
The records are `Optimized::decisions` and the explain document's
`decisions`; the bound plan does not carry them, so a replay has none.
`Executed::profile` asks each record's function again
(`CostDecision::chosen_from`) with the rows the last pass counted for its
`rows_of` node (`ExecutionReport::again`) and appends one `decision` row per
record whose node that pass polled. Nothing is stored in the report, so
replays compare what they compared. The
join rule of a diff or merge plan (`late_materialization_wins`) and a load's
`choose_validate_access` record nothing. The GQT runner holds the records of
every inspected query to the document's own physical plan
(`validate_decisions`), so a lowering arm that builds a `HashJoin`, a costed
`Expand`, a `HydrateColumns` binding or a `key_set` block without its record
fails every case that reaches it. The second arm of an `rrf` plan is a copy
of the first (`PhysicalPlan::duplicate`), so its nodes stand on the first
arm's records. A new cost pass takes the same steps: a
`choose_*` function with no input beside its arguments, a record at the
decision, a row in the
[cost decisions guide](../user/queries/cost-decisions.md), and its node in
that check.

### Run-time choice records

A run takes the other side of a declared switch in the engine, and the rule
that says so is a function in `omnigraph_planner::cost`: `choose_expand_mode`
over `ExpandCostInputs::at_start` before an `Expand`'s first hop
(`decide_expand_start`), `should_switch_to_csr` at the top of each later
indexed hop, its form before each input batch of one hop
(`switch_margin_between_batches`), and `outer_read_margin` for an `exists`
block's outer read. Where an operator asks one, it records what it had counted
as a `RunChoice` (`engine/operators/mod.rs`) through its `SwitchSite`, the
handle that also sets the node's `switch` gauge: integers and sides only. A hash join whose build the pool
refuses records the refusal's demand and limit, and asks no rule. One ask is
one record where the plan bounds the asks (a start, a hop, a block); the ask
before an input batch records at the switch alone. A start that asks twice,
once to leave a planned CSR and once before it opens the indexed scan, leaves
one record with the readiness of the CSR at the second ask.

`ExecutionReport::choose` folds each pass's list into the report's `switches`,
beside the search decisions: by node, each node's records in the order it made
them, so operators that ran side by side leave one list whatever their
interleaving. `Executed::profile` prints each record as a
`switch` row and asks the planner's margin function again
(`expand_mode_margin`, `switch_margin`) with the record's numbers and the cost
inputs on the node's `ExpandPolicy`, as it asks a cost decision's again; the
report holds no cost. A costed start never probes index coverage
(`ModeOrigin::runtime_coverage`), so those inputs are the ones the start asked
with. A later hop or batch asks with the start's corrected inputs, which
differ from the node's in `frontier_rows` and `csr_cached` alone, and the hop
rule reads neither (a `cost.rs` unit test holds that). `csr_ready` reads the
query's own `GraphIndexHandle`, which every run and every replay starts empty
and which turns ready when any operator of the query builds the CSR. A query
with one traversal repeats its choices in a replay. Where one traversal builds
the CSR while another runs, the readiness the second reads, and the batch at
which it leaves its indexed scan, follow the schedule: a DST seed repeats
them, two runs on real threads need not. The bytes of a refused build follow
what else the query held at that instant and need not repeat, under a seed
either. An operator a consumer stopped early may have asked fewer times, as
its `actual_rows` is then a lower bound. A new
run-time ask takes the same steps: a margin function in `cost.rs` with no
input beside its arguments, a `RunChoice` variant recorded where the engine
asks, a row in the
[cost decisions guide](../user/queries/cost-decisions.md#run-time-choices),
and a tail on its node's `ran` clause.



## Plan acceptance

Every read reaches execution through one door: `accept_query` plans the query
and the planner's validator checks the plan against what the checked
declaration requires; only that check constructs an `AcceptedPlan`, whose
fields are private, and `bind` and `execute` take nothing else. The ordinary
run, `Session::explain_query`, the `explain` statement and the inspected run
share the path, so explain validates exactly what a run validates and reports
the outcome as `validation.scope`.

Acceptance first checks that the plan is well formed: aggregate
specifications against their typed signatures
(`aggregate::validate_aggregate_specs`), every node's output schema against
what its operator derives (`output::validate_output_schemas`), a fusion's
row keys (`optimizer::validate_rank_fuse_row_tiebreaks`), and each table's
catalogue source (`source::validate_catalogue_sources`). Execution keeps
only the checks that need the snapshot or the bound values
(`validate_traversal_admission`, `typed_value::validate_plan_values`).

The requirements come from the compiler's typed lowering of the checked
declaration (`AcceptInput.ir`), checked first against the declaration's
counts of traversals, blocks, return items, order keys and limit. Every
`QueryIR` expression carries its type and every conversion is an explicit
`Cast`, so acceptance compares expressions with their types. For a split
aggregate return, `validate/returns.rs` checks a `Projection` directly above
`Aggregate` or `MetadataCount`: group keys, return-item names, order and
types, and each aggregate operand reached through an `AliasRef` must match
the typed lowering. Ambiguous or unused intermediate columns are refused.
The declaration supplies only which return items and order key are the
written score calls. The checks: binding identity (a node by its scan, or by
the traversal that ends on it when the query reads only its id,
[reading a traversal's destination](#reading-a-traversals-destination)) and traversal
identity (endpoints, edge selection, direction, endpoint types, hop bounds),
search identity and its declared approximation, eligibility in both
directions (every lowered conjunct is tested, checked per `rrf` arm since
each arm copies the match, and every tested conjunct is a lowered one, a
constant `true`, or the identity equality key narrowing derives through
`AcceptInput.keys`), correlated blocks, the exact projection and the origin
of every projected score, order and cut, late materialization
(`HydrateColumns`), and the policies the plan declares for its search.
Every node declares its count cut (`PhysicalNode::row_cut`, a match over
every variant: a `Limit`'s or `Page`'s rows, a `Sort`'s `fetch`, a ranked
scan's candidate cap; a fusion and a hydration cut nothing), and the
validator justifies each one by its position: the root `Limit` and the final
`Sort` (below the root `Limit`, its projections and a hydration) at the
query's `limit`, and a ranked scan's cap as its declared policy sets it. Any
other cut, a capped sort below the final one or a cut in a correlated
block's tree, is refused as `row cut`. The order check recomputes the root's
order from the operators (`optimizer::derived_order`, typed `OrderKey`s):
a fusion's sort leads with `<binding>._rrf` descending, a search-ordered
aggregate's or a `return distinct`'s with its remaining keys and then every
group key it did not write (group rows take no identity tie-break), and the planner's tie-break omissions that are comparator
equivalences are accepted: a key already in the comparator, every key when
the query returns only order keys or constants, and identities of bindings
the query does not name (anonymous endpoints, cycle temps) after every named
one.

A query of one binding, Boolean/integer/String eligibility, an optional
leading `bm25()` over a String property, direct property sort keys, a limit
and a projection of properties and the selected score is a member of the
exact fragment (`validate/subset.rs`). For a member the optimizer records the
rules it applies (`AbsorbScanFilter`, `PruneScanColumns`, `Lower`,
`RankBm25Scan`, `HydrateReturnColumns`, `NarrowKey`) over arena references;
the validator rebuilds the canonical chain
`Limit(Sort(Project([Search](Filter(Scan)))))` from the typed lowering,
re-applies every rule against its precondition and requires the result to
equal the plan. The
checker's arena keeps only each role's current node, releasing a replaced one
before storing its successor, so its memory is linear in the query. A member
is accepted as `exact_subset`; every other plan as `invariants_only`.

A fresh plan that fails a check is a planner defect (an internal error). A
check that exhausts a `ValidationLimits` budget (evidence bytes, derivation
nodes, rule applications, visits) is `ResourceLimitExceeded`; a refusal by
design keeps its diagnostic and is a bad request. The replay door
(`Session::replay_bound_plan`) takes a serialized `ReplayEnvelope`: the query
source and name, the scope, the schema digest, the bound plan and a member's
derivation. It checks the byte limit and the envelope's versions before
decoding the plan, refuses another schema and a dataset the plan did not pin
as conflicts, re-establishes every full-text coverage fact the plan records
from the pinned snapshot, recompiles the query, and accepts the plan again; a
recorded fact the snapshot contradicts, or a plan that fails a check
(well-formedness included), is invalid evidence, a bad request.

Full-text coverage is derived from the index facts the planner reads for the
pinned dataset (`FullTextCoverage::of_table`): `absent` without an inverted
index on the column, `full` only when every inverted segment there reports a
known coverage of every fragment, `partial` otherwise; a table version with no
fragment, and a type the snapshot does not hold, are `full`. Resolution reads
the coverage of every property a full-text call names
(`optimizer::full_text_targets`: `search`, `fuzzy` and `match_text` in any
filter, `bm25` in the leading order key or an `rrf()` arm) and refuses
`absent` with `FullTextIndexRequired`, the typed 409; an untrained segment is
`partial`, since it carries the analyzer. Acceptance refuses a plan that
records no coverage, or `absent`, for a call it makes, and replay derives
every recorded coverage again from the pinned dataset.

## Search and rank

`nearest`, text search/BM25, and reciprocal-rank fusion are first-class
execution concepts. Rank and score remain columns through downstream
operations; traversal or projection must not silently discard them. RRF
executes its sources independently against the same graph snapshot and fuses
their ordered results.

A ranking is always a root scan. Lowering roots the traversal component that
holds the ranked binding (both arms' binding for an `rrf()`) at that binding,
whatever the declaration order; a ranked binding only a traversal introduces
gets a `NodeScan` of its checked type. The type checker refuses an `rrf()`
whose arms rank two bindings one traversal connects (`T59`). The planner's
`rank` therefore treats a ranked dependent scan, a hash join's build side, or
fusion arms one traversal connects as a lowering defect, an internal error.

BM25 scans have no candidate cap. The final ordering applies the score,
secondary keys and every binding's identity before the query limit; a full
candidate window cannot prove that it contains the leading tied identities.
For a scalar text property, BM25 counts live texts that yield at least
one term, including texts without a query term (`engine/live_statistics.rs`).
Lance selects the row index for the column. Only segments of that logical
index contribute. When each segment covers every allocated fragment
and none has lost a row, Lance uses its stored statistics directly.
Otherwise the scan derives the indexed contribution from each segment's
document lengths, row ids and term frequencies. Lance adds the contribution
of uncovered fragments during flat search. A plan that cannot accept the
corrected statistics fails the query.

For each masked segment the scan chooses the smaller of its live id set
and the complement among all ids the table has assigned. For the complement
it builds the assigned range first, then removes the live ids. Lance
subtracts the selected set from the segment totals. If the scan selected
the live set, it subtracts that result from the totals to recover the live
contribution. The runtime metric `bm25_rows_checked` sums the sizes of the
selected sets, zero on the proven path. Each partition probes the selected
set. On a cold V2 index, computing the statistics can also read document
metadata, posting lengths and postings for query terms needed to remove
stale contributions. Neither bytes read nor peak memory follow from the
metric alone.

A BM25 scan declares where it applies its eligibility (its pushed filter, a
gate's eligible set and the members of its search predicates):
`before_scoring`, Lance's prefilter, only when the property's full-text index
covers every fragment at the pinned version, a fact the plan records in
`Assumptions.full_text`; `after_scoring`, Lance's postfilter, otherwise.
For ordinary term queries Lance 15 includes all live uncovered documents
in the corpus before applying candidate eligibility. Either placement
preserves scores (see [the compatibility fence](lance-fences.md#full-text-eligibility-placement)).

A `nearest` scan carries a probe cap per index delta (the `ann_nprobes`
session setting, `request` scope, default 20, `0` searches every partition; the process
default is `OMNIGRAPH_ANN_NPROBES`) and the adaptive policy the plan declares
(`RankedAccess.policy`, `NearestPolicy`). `execute_node_scan` runs a probe
ladder within it: a capped scan short of `k` with partitions unread reruns at
the cap times `probe_factor` (4), repeatedly (20, 80, 320), and uncapped once
the next cap would cover the ranked partitions. An uncapped scan searches
every partition, and one that does not prove it scored every admitted row
reruns once flat, a full window included. The stop rules
(`ladder_step`) end the ladder on every other cause of a short scan, read
from Lance's execution summary (`partitions_searched` / `partitions_ranked`)
and from the `_distance = +inf` marker Lance emits when a prefilter admits
fewer rows than `k`, which triggers one flat exact rescan; a missing summary
fails closed into one uncapped rescan; a scan whose eligible set fits within
`k` scores flat from its first attempt. Lance decides a tie at the last
fetched distance by storage order, so an attempt fetches one row past the
window; while the farthest fetched row still ties the window's last place, the
scan reruns with the fetch times 4, up to the type's live rows. The scan then
cuts the tie by id where the id is the next sort key, or where a fusion or an
aggregate takes the window whole (`BoundaryTies::CutById`), and otherwise
returns every tied row for the `Sort` above to choose from
(`BoundaryTies::Keep`). A count of rows strictly closer than the farthest
fetched distance decides whether to widen. The attempt reserves the row
ordering against the query pool and releases it between attempts. Even a flat
scan can leave rows outside the window. A short flat fetch proves exhaustion
only if the window retained every fetched row. Acceptance refuses a policy whose
ladder cannot terminate or that drops either fallback. Above the scan,
`execute` runs the overfetch ladder the plan declares
(`RankedAccess.overfetch`): a full scan whose result is short of `limit`
after later operators reruns with `k` times 4, then times 16, seeded with the
probe cap that filled the previous pass, then once more exact (`k` = the
type's row count, no probe cap), so a short answer is never served while
survivors exist; aggregate returns never overfetch. Before either, `nearest_prefilter_gate` runs the pre-pass the plan declares
(`RankedAccess.prefilter`) for a standalone `nearest` constrained by a traversal and
pushes the eligible ids into the scan as an `id IN (...)` prefilter; an empty
eligible set proves the answer empty and runs no scan (`Prefilter.on_empty`).
The `rrf` gate is answer-preserving (its set over-approximates the
survivors) and prefilters its bm25 arms only under the recorded full
coverage (`Prefilter.coverage_admits`); the nearest gate is answer-changing
by design (it ranks the eligible entities exactly instead of the global
window's survivors). Acceptance checks that every hop of a pre-pass is a
required first hop of the query. The execution report records each gate's
verdict with the counts it read and each probe attempt per overfetch rung
(`search` decisions), and a replay must record the same.

A ranked read reports its ranking (`QueryResult::ranking`). The planner
derives what the accepted plan says of it (`omnigraph_planner::planned_ranking`):
the search function of the one ranked `Scan` in the query's order or of the
`RankFuse`, the return columns of the root's return list (a `return
distinct`'s `Aggregate`) that read the ranking's `_distance`, `_score` or
`_rrf` column on the ranked binding, and the ranked `nearest` scans; a stored
property of a score column's name on a schema older than the reservation is
no score column. The run supplies `exhaustive`: each `nearest` scan's
`ScanReport::exact` says whether its last attempt in the pass whose rows the
read returns ranked exactly (proven empty, flat, every partition of the
IVF_FLAT index searched, or every admitted row returned, none at `+inf`).
`engine::execute` attaches the ranking after the run from that pass's reports,
so every door, replay included, reports the same ranking for one run, and
`read_output` renders it as the envelope's `ranking`. Every vector index the
engine builds is IVF_FLAT (`forbidden_apis.rs::vector_indexes_are_ivf_flat`),
which is what makes a search of every partition exact.

Lance V2 row-stream payload hydration preserves input order and the valid
prefixes of its ordering metadata. `WorkMemory` uses that metadata for the final
sorted merge, so nearest keeps parallel output. Graph writers use V2_2 data files.
`lance_surface_guards.rs::flat_knn_v2_late_payload_preserves_order` pins native
ordering through payload hydration, and `search.rs` owns the engine's complete
ranked-result check.

## Mutations

A named mutation is parsed, checked, and lowered against one captured
`WriteTxn`. Each lowered statement retains the compiler-selected node or edge
`MutationTarget`; execution reads that namespace directly. Binding completes
and validates every stored parameter declaration before any statement runs,
including unused declarations and mutations matching no rows. Missing required
parameters are refused; omitted nullable parameters bind to null. Expected-head
checks run before parameter validation, and the request clock is sampled once
across retries.

Statement execution accumulates logical changes in `MutationStaging`:

- Insert, upsert, replace and update stage pending changes.
- Upsert and update read the committed snapshot plus prior pending changes.
- Delete records predicates and stages one deletion transaction at finalize.
- The D2 rule rejects a query that mixes a delete with any of the
  constructive statements above.

No statement advances a production table HEAD. After every statement and
cross-table validation succeeds, finalize stages one bounded transaction per
touched table and enters the shared write protocol. See
[writes.md](writes.md).

## Loads and graph batches

All load modes share the mutation publisher and recovery protocol:

| Mode | Current physical intent |
|---|---|
| `Overwrite` | One staged replacement per touched table. |
| `Append` | Strict insert by exact physical `id`; an existing ID is a typed conflict. The public mode name does not mean a bare Lance Append transaction. |
| `Replace` | Write the complete row by exact physical `id`. |
| `Upsert` | Resolve omitted properties by key against the pinned base before judging and staging complete rows. |

A `load csv` overwrite runs as a write plan: the planner routes
`Operation::Load` to the engine, which lowers `CsvSource → Validate →
FragmentWrite` to `CsvSourceExec` (up to `max_partitions` readers over the
captured source, each claiming the next record-aligned 8 MiB slice and tagging
its batches with the slice index), `ValidateExec` (every input partition
drained at once; a streaming operator when the planner's `validate_streams`
says no check reads the whole delta after the rows are in, each batch sent on
to the sink right after its sweep with its slice tag, the judgment after the
drain the stream's last word and the refusal the statement reports even when
the sink's keyed-write check met the same repeated key in a fragment first
(the sink follows its input to that verdict before deleting what it wrote);
otherwise a pipeline breaker that holds the batches and
sorts them back into slice order: one pass over the delta extracts what
the value, uniqueness and cardinality checks need; the endpoint checks probe
the batches' endpoint columns against each endpoint table's committed key set,
on the parse partitions as the batches arrive when the plan marks them
`swept` (both endpoints `scan` over node types keyed by one `I32`, `I64` or
`U32` `@key`; the sets
load on a worker beside the parse, once per table, and the merge keeps the
earliest miss), in place over the held delta after the drain when it marks
them `judged`; then the checks are judged in refusal order against the
committed image under each check's access) and DataFusion's `DataSinkExec`
over `LanceFragmentSink`, which stages the fragments through the mutation
staging and never commits. The attempt then commits the staged transaction
detached and publishes once, the epilogue every write shares. Only the
source runs in parallel. Validation and the sink each run one stream.
Append, replace and upsert use the keyed path for both CSV and JSONL.

Integer endpoint sets admit their input capacity, directory, retained keys,
build offsets and parsed probe buffer to `query_memory_bytes` before allocation.
The pinned dataset's row count bounds the scan input; each set stays charged
while the other endpoint is built and both are probed. Empty edge input skips
these sets. Optional statement read caches are released before integer endpoint
checks so their reservation cannot crowd out mandatory set allocations.
Buckets larger than 32 keys are sorted and searched by binary
search, bounding lookup work even when integer keys share a hash prefix.

Once the sets are admitted, `ValidateExec` carves the run's load budget
(`operators/load_budget.rs`) from the room `query_memory_bytes` leaves past
the pool's total: one share per parse partition (52 of 64 parts between
them), one for the unique holders (8, the partitions' when the plan sizes
none), four uncharged for lease bookkeeping and the fragment sink's open
chunks, a copy of rows each partition's reader already charged. A `WorkMemory`
in a share (`in_share`) charges the share and then grows the pool infallibly,
so the pool keeps counting beside the shares; the sink's `WorkMemory` is in the
`Sink` class, which the pool counts and never refuses. A partition's share is
charged only by its reader thread, which, once the slice's decode scratch is
released, charges each decoded batch's bytes a second time (`batch_bytes`, the
copy the sink's chunker will hold of it, since the breaker's re-materialized
output is new buffers the registry cannot dedup) and each batch's validation
facts ahead of the sweeper (`admit_facts_ahead`), so neither stacks on that
transient, and the holders' share only by
partition 0's sweeper, so a refusal and its `actual` (`LoadBudget::admitting_limit`,
the smallest limit whose share admits the demand with the pool as it was at
the carve) follow one thread's own sequence. A share under the admission floor (the partition's source admission
plus one slice) refuses at the carve, before any partition is polled; a share
refusal in a run of several partitions marks the source refused so the loader
reruns it single-partitioned. Lease metadata and registry growth under a share
are counted on the pool and never refused.

Constructive mutations and keyed loads retain the per-table limit of 8,192 rows.
An immutable `WriteBudget` captures the session's `write_max_bytes` (default
32 MiB) once, including retries. Retained row data has one allowance per table
and one across tables; logical Blob payloads have a separate allowance.
The row account uses Arrow memory size minus typed logical Blob payload buffer
capacity, retaining descriptor and shared-buffer accounting. Keyed parsing
checks row estimates and decoded payload bytes independently. Inline and
copied external payloads are admitted together before payload reads, then
materialized batches are checked again before staging.

Mutation delete, cascading delete and Overwrite replacement removal scan IDs
incrementally under their own `write_max_bytes` allowance per operation,
charging UTF-8 bytes plus one `String` slot before copying. An Overwrite scans
for removed IDs only when its plan's `removal` is `scan`, a populated node
target an edge type references; under `none` (an edge target, an unreferenced
node target, an empty table) nothing is scanned or charged. These checks precede
the operation's data fragments and publication. They do not bound JSON
containers, simultaneous conversion copies, predicate/validation state or
native scan buffers. Overwrite's bulk input retains its separate checks and is
not subject to keyed aggregate row limits. See [writes.md](writes.md#keyed-writes).

`load_graph_batch_as` reads one JSON object per nonblank line. `load_as`
reads a stream of objects that can span lines. Both use the same record
validator and batch builder for all modes. See [ingestion](ingestion.md).

## Validation

Mutation, Load, and branch merge use the catalog-derived validation owner in
`crates/omnigraph/src/validate.rs`. It covers value constraints, uniqueness,
edge referential integrity, and cardinality against the operation's pinned base
plus its complete delta. A physical index may accelerate a probe but may never
be a validation prerequisite.

Cardinality counts the sources the delta can move out of bounds: the new
source of every delta edge, the old committed source of every removed or moved
edge, and, under a non-zero minimum, every source node row the delta writes. A
source node row is recounted whether it is new or updated, as uniqueness and
referential integrity recheck every row a delta writes. Committed edges are
counted per source in sorted filtered scans of at most 8,192 sources each,
streamed and kept as one count per source, as the uniqueness probe chunks its
keys, since a merge delta is not row-capped. An overwritten edge
table's committed view is empty, so under a minimum every source of its
replaced image holds only its delta edges: one bounded scan of the replaced
image's source column keeps the smallest source the delta leaves without an
edge (`evaluate_replaced_cardinality`), and memory stays with the delta. A
`load csv` plan names that scan as the `cardinality` check's `scan` access and
the node-side count as the typed `source_cardinality` check; the overwrite
judge (`validate/load.rs`) refuses a plan whose minimum lacks the scan, and
append, upsert and replace reach the evaluator.

Validation completes before recovery arm and table effects. For selected
external Blob inputs, policy and retained-metadata accounting complete before
target I/O; source probing, any required materialization, and payload-size
admission complete before durable graph movement. See [blob.md](blob.md).

## Embeddings

The provider-independent engine client handles query-string embedding and the
offline `omnigraph embed` workflow. Both pass their text to the provider
unchanged: the offline workflow a record's `@embed` source value, the query
path the query string. Only the provider's retrieval role differs between them,
so a document whose source equals the query text is the query's own input; a
template on either side would put stored and query vectors in different text
spaces. Ordinary Load does not execute `@embed`
at ingestion time; callers supply vectors or precompute them. The annotation
records and validates embedding identity. Any future ingest-time reconciler is
a separate design, not a hidden loader behavior.

## Derived indexes

Schema apply, mutation, and Load publish logical data and index intent only.
`ensure_indices` materializes declared missing indexes and rebuilds BTREE and
vector indexes whose coverage lags, on any branch, through the shared recovery
protocol; `optimize` does the same on `main` after compaction. Reads
remain correct through Lance's indexed-plus-unindexed scan behavior while
coverage converges.
