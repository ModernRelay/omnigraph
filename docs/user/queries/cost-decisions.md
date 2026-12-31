# Cost decisions

A cost rule chooses between two ways to run one part of a query, from row
estimates. The explain document records each decision with the numbers it
was made from, and names the plan node whose rows its estimate stands for.
The run's profile makes each again from the rows it counted for that node, so
one run shows which decisions rest on a wrong estimate.

## In the explain document

The document's `decisions` holds one record per decision a cost rule of a
query made. The row form of [explain](explain.md) carries the same list as
the `plan` row `decisions`. A record carries `pass` (the pass whose rule
decided), `chosen`, every number the rule read (`null` where the snapshot
holds none), `rows_of`: the `id` of the physical node whose output rows
the rule's row estimate stands for, and `margin`: the comparison the rule
made, both sides as it computed them. That node's row of the run's
[profile](explain.md#profile) holds the rows that flowed, its `actual_rows`.
The second arm of an `rrf` plan is a copy of the first: a decision made
under the fusion has one record, which names the first arm's node.

| `pass` | `chosen` | Decided for | Row estimate | Other inputs |
|---|---|---|---|---|
| `access_path` | `hash_join` or `id_lookup` | `binding` and `table`, a traversal's destination | `input_rows`, the rows of the scan's input | `table_rows`, `build_bytes`, `build_bytes_budget`, `hash_join_ratio` |
| `expand_mode` | `csr` or `indexed_scan` | `src`, `dst`, `edge_type`, `direction` | `frontier_rows`, the rows of the Expand's input (`18446744073709551615` without an estimate) | `edge_count`, `src_node_count`, `effective_max_hops`, `max_hops_cap`, `max_frontier_cap`, `coverage`, `coverage_provenance`, `csr_cached`, `probe_factor`, `csr_build_factor` |
| `late_materialization` | `late` (the binding's return-only columns are fetched by row address above the root `limit`) or `early` (its scan reads them) | `binding` | `rows`, the rows of the binding's scan | `limit`, `hydrate_row_ratio` |
| `anti_join_strategy` | `key_set` or `correlated` | `outer_var` | none, and no `rows_of`: `correlated_rows` and `key_set_rows` estimate the block's two inner trees | |

`pass` names the pass whose rule decided, whether or not it changed the plan.
`passes` lists a pass only when it did, so an `early` record names a pass
that list may not hold.

`margin` holds the two sides of the rule's comparison, so a reader sees
whether the choice was close without running the alternative: a choice won
by one percent flips on a small estimate error, one won a hundredfold does
not. The constant between the sides is the record's own (`hash_join_ratio`,
`csr_build_factor`, `hydrate_row_ratio`).

| `pass` | `margin` |
|---|---|
| `access_path` | `table_rows` against `row_bound` (`input_rows` times `hash_join_ratio`), and `build_bytes` against `build_bytes_budget`; `hash_join` needs both to hold |
| `expand_mode` | `indexed_cost` against `csr_cost` as the rule computed them, and `capped` when a hard ceiling (`max_hops_cap`, `max_frontier_cap`) chose `csr` before the comparison |
| `late_materialization` | `rows` against `threshold` (`limit` times `hydrate_row_ratio`); `early` when the rows are known and within it |
| `anti_join_strategy` | none beside the record's own `correlated_rows` and `key_set_rows`, the two sides |

A choice no cost rule made has no record: a decision a test harness pinned
(the plan's `assumptions` list it under `settings`: one decision as
`pin.<pass>.<bindings>`, the mode of every traversal as `traversal`), a
traversal mode a work budget admitted, one chosen without edge statistics; an
access path whose input or table has no row estimate (the scan keeps
`id_lookup`), or whose destination the query reads only for its identity
(it has [no scan](explain.md)); a block with no `key_set` form, with no estimate for one of its
trees, or nested in a `correlated` block, whose rules are asked without its
outer rows ([row estimates](#row-estimates)). The records cover a query's four
cost rules. The cost rules of a branch diff, a merge and a load record nothing.

## Row estimates

Every cost decision reads row estimates, and the explain document prints the
one each node was costed with: every physical row's `properties.estimate`, an
object with `rows`, `kind`, `rule` and `inputs` (`properties.rows` is the same
number where the record exists, so it is known on every node a rule reaches,
where earlier documents printed `"unknown"` above the scans). `kind` says how
much the number claims:
`exact` is a count the manifest holds, `at_most` a bound the rows never
exceed, `estimate` a number a rule derived from statistics. `rule` names the
arm of the estimator that made it, and `inputs` holds what that arm read, so
the number is redone from the document alone:

| `rule` | `inputs` | `kind` |
|---|---|---|
| `scan` | `table_rows`, the manifest count; `key_bound` and `unique_bound`, the bound a whole-key or unique equality or list membership gives (`null` without one; the server's plan source reports no unique properties yet, so `unique_bound` is `null` and a `@unique` equality is priced as a factor); `factors`, one per other bounded property: `property`, `values`, `distinct` (the source's distinct count, or 100 when `defaulted`); `unbounded_filters`, the pushed conjuncts none of them reads (a range, a comparison of two columns) | `exact` with no bound, no factor and no unbounded filter; `at_most` under a bound or an unbounded filter, which only removes rows; `estimate` under factors |
| `dependent_fraction` | `input_rows`, `bound`, `table_rows`: a traversal's destination keeps its input scaled by its own bound over the table | `estimate` |
| `fanout` | `input_rows`, `edge_count`, `src_node_count`, `dst_node_count`, `fanout`, `hops`, `ceiling`: each hop multiplies its rows by `fanout`, the edges per source (at least one; an undirected hop counts every edge at both of its ends, and the hop's direction is read from the node's `edges`, not from these inputs), and stops at `ceiling`, the larger of `dst_node_count` and the edges counted the same way times the input's rows per source (`input_rows` over `src_node_count`, rounded up), never above `input_rows` times `dst_node_count`. An edge type that stores both directions of a pair is counted twice on an undirected hop, which returns each neighbour once. A document before `explain_version` 9 counts an undirected hop's edges once in both keys, and its `ceiling` has no rows-per-source factor | `estimate` |
| `pass_through` | `input_rows`, `input_kind`: a filter, projection, sort, diff, text search, rank fusion, anti join, aggregate, validation or column hydration keeps its input's estimate; `narrows` is true for the ones that only remove rows (filter, diff, text search, anti join, aggregate) | the input's; `at_most` when a narrowing node has an `exact` input |
| `limit_cap`, `nearest_k` | `input_rows`, `input_kind`, `cap` or `k` | `at_most` when the cap is below the input's rows, else the input's (a cap equal to an exact input leaves the rows exact) |
| `join_product` | `left_rows`, `right_rows` | `estimate` |
| `outer_rows` | `rows`, the rows of a correlated block's input | `estimate` |
| `constant` | `rows`: a metadata count, a fragment write | `exact` |
| `source_bound` | `source_bytes`: a CSV source's bound, every field at least one byte | `at_most` |
| `delta_rows` | `rows`: a staged delta, already in memory | `exact` |

Lowering adds some nodes beside the one a logical node became, and each
carries the record its rows follow from: a hash join's build scan the `scan`
record of its own table read (the `HashJoin` above it keeps the destination's
estimate), a `HydrateColumns` the `pass_through` of its input. The second
input of a `correlated` block is estimated under the rows of the block's
input: its `OuterReference` carries them as `outer_rows`, and the nodes above
it carry the estimates made from them, the numbers an `anti_join_strategy`
decision sums into `correlated_rows`. The `expand_mode`, `access_path` and
`anti_join_strategy` rules inside such a block are not asked with those rows:
the `expand_mode` record of a hop that starts from them holds `frontier_rows`
`18446744073709551615`, its destination keeps `id_lookup`, and a block nested
in it stays `correlated` with no record. `null` is left where no rule gives a
number: a type the snapshot holds no count for, an `Expand` over an edge
selection and every node estimated from its rows, the second arm of an `rrf`
(a copy of the first), and every node of a branch diff or a merge. A `.gqt`
run holds every inspected query's plan to that list. A saved plan keeps each
record with its node's properties, so a replay prints the same document. The
[profile](explain.md#profile) prints the same `estimate` on each node row
beside the rows that flowed, and a `.gqt` case claims it with `scan <Type>[ as
$var]: rows <n> <kind>` and `expand $src <Edge> $dst: rows <n> <kind>`.

## Join order

The planner also decides where a `match` chain starts and in which order it
takes its traversals, the `join_order` pass. The chain starts at the binding,
bounded by its `scan` estimate below its table's row count, whose order costs
the fewest estimated rows in all: its own rows and, for each traversal, the
pairs the traversal emits and the rows its destination keeps of them. The
pairs are the `fanout` rule's estimate from the rows before the traversal, and
the rows kept are the `dependent_fraction` rule's share of those pairs under
the destination's own `scan` estimate. From there the pass takes, step by
step, the traversal that keeps the fewest rows. A traversal the query wrote
toward the start runs reversed and emits
the same endpoint pairs, so the result is the same bag of rows. The rows leave
in another sequence: a `limit` with no `order` keeps the first of them, so it
can keep other rows than before, and a query that needs particular rows gives
an `order`.

The order a query is written in still decides three things. A tie keeps what
the written order does first: the start is the tied binding it reaches first
(the first-declared binding when that is one of them), and each step is the
tied traversal it runs first. The traversal that closes a cycle is the one the
written order closes it with, and it runs only after both of its ends are
bound. A chain with no bounded binding keeps its written order: an unbounded
table is cheaper scanned at the start than reached row by row through a
traversal.

The decision has no record in `decisions`. `passes` names `join_order` when
the planner started a chain at a binding other than the first declared or
took its traversals in another order. A ranked query, a query with an edge
alternation or a wildcard, a `match` whose pattern falls into unconnected
parts, and the pattern inside a `not { }`, `exists { }` or aggregate block
keep their written order.

## In the profile

The run's [profile](explain.md#profile) ends with one `node` `decision` row
per recorded decision whose `rows_of` node the last pass polled. Its `detail`
is the record's own keys, then:

| `detail` key | Meaning |
|---|---|
| `actual_rows` | the rows the last pass counted for node `rows_of`, that node's own `actual_rows` |
| `drained` | whether that count is complete, as on the node's row |
| `chosen_from_actual_rows` | what the pass's rule chooses with `actual_rows` in place of its row estimate, every other input as recorded |

```json
{"pass":"expand_mode","rows_of":0,"src":"a","dst":"b","edge_type":"Cites","direction":"out","chosen":"csr","frontier_rows":20,"edge_count":3,"src_node_count":20,"effective_max_hops":2,"max_hops_cap":6,"max_frontier_cap":1024,"coverage":"Indexed","coverage_provenance":"pinned_index_facts","csr_cached":false,"probe_factor":1.0,"csr_build_factor":1.5,"margin":{"indexed_cost":6.0,"csr_cost":4.5,"capped":false},"actual_rows":1,"drained":true,"chosen_from_actual_rows":"indexed_scan"}
```

Here the planner chose `csr` from an estimate of 20 input rows (an indexed
cost of 6 against a CSR build of 4.5), one row flowed, and from one row the
same rule chooses `indexed_scan`.

A row whose `chosen_from_actual_rows` differs from `chosen` names a decision
that rests on a wrong estimate. It does not say the other choice would have
cost less, and each decision is made again alone: a different choice upstream
does not reach the rows after it. When `drained` is not `true` the count is a
lower bound, and so is what the rule chooses from it. An `anti_join_strategy`
decision has no row, since a run executes one of the block's two inner trees.
A decision under an `rrf` fusion is made again from its first arm's rows.

## Run-time choices

A plan declares where a run may leave the planned side: an `Expand`'s
`alternatives`, the `fallback` of a `HashJoin` or of an `exists` block. The
run takes the other side when a cost rule, asked again with a number the run
counted, says so, or when the memory pool refuses a hash join's build. Each
such ask or refusal is one `node` `switch` row of the
[profile](explain.md#profile), after the node rows and before the `decision`
rows. Its `detail` holds the node's `id`, the pass's `rung`, the place under
`switch`, and what the run had counted there:

| `switch` | The run asks | Rows | Other `detail` keys |
|---|---|---|---|
| `expand_start` | the `expand_mode` rule before the first hop, with the first frontier in place of `frontier_rows` where it is smaller, and a CSR the query already built as cached | one when the rule is asked: the plan chose `indexed_scan`, or it chose `csr` and the first frontier is below its estimate | `planned`, `started`, `observed_frontier`, `csr_ready`, `margin` (`indexed_cost`, `csr_cost`, `capped`) |
| `expand_hop` | whether to leave the indexed scan, at the top of each hop after the first while the traversal is on it | one per ask | `hop`, `observed_frontier`, `prev_frontier`, `remaining_hops`, `csr_ready`, `switched`, `margin` (`remaining_cost`, `csr_cost`, `capped`) |
| `expand_batch` | the same, before a one-hop traversal walks an input batch, the first included, of the input rows read so far | one at the switch; an ask that stays leaves none, since the plan does not bound the batches | `observed_rows`, `csr_ready`, `margin` |
| `outer_read` | whether an `exists` block fetches its kept rows by id: `keys` times `hash_join_ratio` under `table_rows` | one per run of the block | `keys`, `table_rows`, `hash_join_ratio`, `chosen` (`id_lookup` or `sequential`) |
| `build_refused` | nothing: the pool refused the join's build, and the join looked ids up | one | `refused_bytes`, the demand the pool could not admit (what it held plus the request), and `limit_bytes`, the pool |

The first frontier is the first input batch of a one-hop traversal and the
whole input of a longer one. `csr_ready` says whether the query had built the
CSR when the rule was asked.
`margin` is the rule's comparison, made from the row's own numbers and the
cost inputs of the node's `expand_mode` decision, both sides as the rule
computes them; a start's is made from the smaller of `frontier_rows` and
`observed_frontier`:

```json
{"id":1,"rung":0,"switch":"expand_hop","hop":2,"observed_frontier":12,"prev_frontier":1,"remaining_hops":2,"csr_ready":false,"switched":true,"margin":{"remaining_cost":22.4,"csr_cost":21.0,"capped":false}}
```

Here a traversal planned on the indexed scan reached twelve nodes at its
second hop with two hops left; staying was priced at 22.4 against a CSR build
of 21, and it switched.

Two of these numbers can differ between runs of one plan, as a `spill` row
can. `refused_bytes` follows what else the query held when the pool refused.
Where one traversal builds the CSR while another runs, the second one's
`csr_ready` and the batch at which it leaves its indexed scan follow the
schedule.

A traversal whose mode was pinned, chosen without statistics or admitted by a
work budget asks no rule and has no row, as it has no decision record. Neither
does a `csr` plan whose first frontier is at least its estimate. A `.gqt` case
claims a row with the tail of a `ran` clause: `expand $src <Edge> $dst: mode
<m> ran <m>, at <start|hop <n>|batch> from <n> rows`, `anti join $var:
<strategy> ran <side>, from <n> keys` and `hash join $var ran id_lookup,
refused under <n> bytes`, which names the pool.
