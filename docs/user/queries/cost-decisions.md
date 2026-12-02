# Cost decisions

A cost rule chooses between two ways to run one part of a query, from row
estimates. The explain document records each decision with the numbers it
was made from, and names the plan node whose rows its estimate stands for.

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
