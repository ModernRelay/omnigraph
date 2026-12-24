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
Each arm of an `rrf` plan has its own nodes and estimates.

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
`id_lookup`); a block with no `key_set` form, with no estimate for one of its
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
| `pass_through` | `input_rows`, `input_kind`: a filter, projection, sort, diff, scoring, target cut, let, anti join, aggregate, validation or column hydration keeps its input's estimate; `narrows` is true for the ones that only remove rows (filter, diff, scoring, target cut, anti join, aggregate) | the input's; `at_most` when a narrowing node has an `exact` input |
| `limit_cap`, `nearest_k` | `input_rows`, `input_kind`, `cap` or `k` | `at_most` when the cap is below the input's rows, else the input's (a cap equal to an exact input leaves the rows exact) |
| `input_sum` | `inputs` lists each arm’s row count and kind. A union adds the counts. Fusion can collapse duplicate targets (`deduplicate`). | `estimate` if any arm is estimated, otherwise `at_most` for fusion or a bounded arm, otherwise `exact` |
| `join_product` | `left_rows`, `right_rows` | `estimate` |
| `outer_rows` | `rows`, the input count for a correlated block or optional join | `estimate` |
| `constant` | `rows`: a scalar read’s starting row, a metadata count, a fragment write | `exact` |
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
selection and nodes estimated from its rows, a `Correlate` result whose inline
read can group or limit rows per input, and the nodes of a branch diff or a
merge. The inner plans of optional matches and correlated inline reads use
the immediately enclosing input count, just like correlated anti joins. A `.gqt`
run holds every inspected query's plan to that list. A saved plan keeps each
record with its node's properties, so a replay prints the same document. The
[profile](explain.md#profile) prints the same `estimate` on each node row
beside the rows that flowed, and a `.gqt` case claims it with `scan <Type>[ as
$var]: rows <n> <kind>` and `expand $src <Edge> $dst: rows <n> <kind>`.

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
