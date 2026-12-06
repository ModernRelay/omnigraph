# Cost decisions

Use `explain` to see which row estimates shaped a read query’s plan. If
you run the query in an embedded host, its [profile](explain.md#profile)
shows whether the planner would have chosen differently using observed counts.

## In the explain document

Find the `decisions` list in the [explain output](explain.md). Each entry
names the rule (`pass`), its choice (`chosen`), and the inputs available
at planning time. An unavailable input is `null` unless the rule below
specifies another value. When present, `rows_of` identifies the physical
node whose output provides the observed count in the profile.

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

If `chosen_from_actual_rows` differs from `chosen`, the estimate affected
the choice. Compare actual runtimes separately to see which plan is faster.
Each rule is evaluated with all its other inputs held fixed. When `drained`
is false the count is a lower bound, so the choice can still change.

An `anti_join_strategy` decision has no profile row because the run executes
only one of the alternatives. An `rrf` fusion records a shared decision once
and uses the first arm’s rows.
