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
holds none) and `rows_of`: the `id` of the physical node whose output rows
the rule's row estimate stands for. That node's row of the run's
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

A choice no cost rule made has no record: a traversal mode the harness
pinned, one a work budget admitted, one chosen without edge statistics; an
access path whose input or table has no row estimate (the scan keeps
`id_lookup`); a block with no `key_set` form, or with no estimate for one of
its trees. The records cover a query's four cost rules. The cost rules of a
branch diff, a merge and a load record nothing.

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
{"pass":"expand_mode","rows_of":0,"src":"a","dst":"b","edge_type":"Cites","direction":"out","chosen":"csr","frontier_rows":20,"edge_count":3,"src_node_count":20,"effective_max_hops":2,"max_hops_cap":6,"max_frontier_cap":1024,"coverage":"Indexed","coverage_provenance":"pinned_index_facts","csr_cached":false,"probe_factor":1.0,"csr_build_factor":1.5,"actual_rows":1,"drained":true,"chosen_from_actual_rows":"indexed_scan"}
```

Here the planner chose `csr` from an estimate of 20 input rows, one row
flowed, and from one row the same rule chooses `indexed_scan`.

A row whose `chosen_from_actual_rows` differs from `chosen` names a decision
that rests on a wrong estimate. It does not say the other choice would have
cost less, and each decision is made again alone: a different choice upstream
does not reach the rows after it. When `drained` is not `true` the count is a
lower bound, and so is what the rule chooses from it. An `anti_join_strategy`
decision has no row, since a run executes one of the block's two inner trees.
A decision under an `rrf` fusion is made again from its first arm's rows.
