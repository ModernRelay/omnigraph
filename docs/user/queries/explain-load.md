# Explaining a load statement

`explain` before a `load csv` statement returns the load's accepted plan
instead of running the load:

```gq
explain load csv "s3://imports/knows.csv" into edge:Knows mode overwrite delimiter "|" header
```

Use the same options as for the load. Omnigraph checks source metadata, including
size, without reading the CSV records or publishing a commit. HTTP and MCP
require `change` on the target branch. A source over `load_source_max_bytes`
raises `csv_source_bytes`.

Read the three nodes in the `physical` tree from the root down. The result
also includes the `logical_initial`, `logical` and `plan` rows described
in [Explain](explain.md).

| `node` | `detail` fields |
|---|---|
| `FragmentWrite` | `table`, `version`, `mode`, `adapter`; the physical row adds `max_input_bytes`, `max_workers` |
| `Validate` | `table` and `checks` in the order in which errors are reported. The physical row adds `removal` and `max_workers`. A check that needs the complete batch creates a separate pipeline. |
| `CsvSource` | `format`, `source`, `source_bytes`, `estimated_rows`, `delimiter`, `header`, `columns`, `table`, `version`; the physical row adds `max_partitions` (the streams that parse the source: one per 8 MiB of it, at most `stage_write_concurrency`), `max_workers`, `fallback` |

Each entry of `checks` carries `check` (`value`, `unique`, `edge_ri`,
`cardinality`, `retained_edges` or `source_cardinality`), its identity fields,
`consults` (the committed table it reads, or `null`) and, on the physical
node, `access`:

- `unique` carries `columns` and `role` (`key` or `unique`).
- `edge_ri` and `cardinality` carry `endpoint` (`from` or `to`) and
  `node_type`.
- `retained_edges`, on a node overwrite, carries `edge_table` and `endpoint`.
- `source_cardinality`, on a node load whose type is the source of an edge
  type with a non-zero `@card` minimum, carries `edge_table`, `min` and an
  optional `max`: each loaded node's committed edges of that type are counted.

`access` is the path the check reads committed state by:

| `access` | Meaning |
|---|---|
| `delta` | the check reads no committed state: a `@key` group, or a non-key `@unique` group under overwrite, whose committed view is empty |
| `probe` | a filtered key lookup; uniqueness uses chunks of 8,192 keys |
| `scan` | one projected scan of the key columns, matched in memory |

For an overwrite, use the endpoint check's `statistics` to compare the estimated
cost of a probe with a scan. The choice takes input size, committed table size
and B-tree coverage into account. For append and merge, endpoint and non-key
uniqueness checks use `probe` only when the index covers every fragment of
each column being looked up. Otherwise they scan. String full-text indexes
cannot serve a key lookup. [Check index coverage](../operations/index-status.md)

An endpoint check's `probe` field tells you when it checks the keys. With
`swept`, both endpoint scans use single-column `I32`, `I64` or `U32` keys
and check endpoints as the rows arrive. With `judged`, the check runs after
the batch is in. A load reports the first missing endpoint in source row
order, checking `from` before `to` within each row.

If a node overwrite could strand edges, `removal: scan` finds the IDs it
removes and `retained_edges` checks those IDs against the edge table.
`removal: none` means no removed-ID scan or allowance is needed.

The `FragmentWrite` row's `mode` pairs with its `adapter`: an overwrite writes
`fragments`, an append uses `strict_insert`, and a merge uses `upsert`.

The `plan` rows are the query explain's, with these values for a load:

| `node` | `detail` |
|---|---|
| `datafusion` | `unavailable`: a load's operators are lowered at execution, under the statement's transaction |
| `route` | `engine` for overwrite, which runs the plan; `executor` for append and merge, which the plan describes while the keyed adapters run them (`reason` then says `mode_on_executor`) |
| `explain_version` | format version of the explain document |
| `operation` | `kind` (`load`), `mode`, and `tables`: the target and each consulted committed table with its `type_key` and `version` |

## A staged write's document

A JSONL load, a GQ mutation, a Blob cell write or a branch merge can report a
validation plan for each table it stages. A CSV append or merge uses the
statement plan above. A per-table plan has two nodes.

| `node` | `detail` fields |
|---|---|
| `Validate` | as above: `table`, `checks` with each check's `access`, `removal` |
| `DeltaSource` | `table`, `version` (the committed version the write pins, or `null` for a table new in the base), `rows` (the staged rows, exact), `delta` and `deletes` |

`delta` is what the write does to the table's rows: `insert` (a strict
insert, an append), `upsert` (a keyed upsert, a merge load, a staged
mutation, a branch merge's effects), `replace` (an overwrite's whole new
image) or `removal` (no rows: the write only removes ids). `deletes` says
whether the write removes ids from the table (a `delete`, a branch merge's
deletions); a removed node may strand committed edges, so a node table with
`deletes` carries the `retained_edges` checks an overwrite carries, and an
edge table with `deletes` under a non-zero `@card` minimum carries the
`cardinality` recount of the sources it empties.

The `plan` rows differ from a `load csv` statement's in two values:

| `node` | `detail` |
|---|---|
| `route` | `executor`, always; `reason` says `write_on_executor` with the write's kind |
| `operation` | `kind` (`write`), `write` (`load`, `mutation`, `blob_cell` or `branch_merge`), `committed` and `tables` |

`committed` is the committed image the checks read: `base`, the
transaction's pinned base (a load); `live`, the base for existence and
uniqueness with `@card` counted on the live branch (a mutation and a Blob
cell write); `merge_target`, the merge target's pinned base (a branch
merge). The same endpoint and uniqueness lookup rules apply. A load or mutation
reports the first missing endpoint. A merge lists every missing endpoint among
its conflicts.

After a CSV overwrite, the receipt also includes an `executed` object with `partitions` (the widest operator's), `rows`, `source_bytes` and
`operators`: one entry per node of the plan in post-order (the source
first), each with the node's `id` and `node` kind, the `operator` it built,
the `rows` it emitted (the sink counts the rows it staged),
`elapsed_compute_ns`, the time its stream and its workers were polled,
`wall_ns`, the span from its first poll to its end with every wait included,
and `partitions`, the streams it ran (1 for every operator but the source).
The source's entry also lists `slices`, one per record-aligned 8 MiB slice of
the source in source order: `slice`, the `partition` whose byte range held it,
its `rows`, `read_ns`, the wait for the slice's bytes, `elapsed_compute_ns`, and
`start_ns` and `end_ns` from the source's first poll. The statement's answer, the `ChangeOutput` of
`omnigraph mutate --json` and of `POST /mutate`, carries the object as
`executed` beside the counts and the commit. The compute, wait and wall numbers
are measurements of one run and vary between runs; the rows and partitions do not.
