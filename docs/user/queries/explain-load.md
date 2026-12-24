# Explaining a load statement

`explain` before a `load csv` statement returns the load's accepted plan
instead of running the load:

```gq
explain load csv "s3://imports/knows.csv" into edge:Knows mode overwrite delimiter "|" header
```

The statement accepts every load option. It reads metadata, but no payload,
and publishes nothing. HTTP and MCP require `change` on the target branch
before the external Blob policy check or metadata probe. A source over
`load_source_max_bytes` refuses as `csv_source_bytes`, as a load would.

The answer is the planner's document, in the same rows a query's
[explain](explain.md) uses: trees `logical_initial`, `logical` and `physical`
in pre-order, then the `plan` rows. A load plan has three nodes, from the
root down:

| `node` | `detail` fields |
|---|---|
| `FragmentWrite` | `table`, `version`, `mode`, `adapter`; the physical row adds `max_input_bytes`, `max_workers` |
| `Validate` | `table` and `checks`, every check of the load in the order it runs, which is the refusal precedence; the physical row adds `removal` and `max_workers`. The node is a pipeline breaker only while a check reads the whole delta after the rows are in (`retained_edges`, a `judged` `edge_ri`, a `scan` removal); otherwise every check is swept as the rows pass and settled in the judgment after the drain, the node streams, and `pipelines` holds one pipeline from the source through the write instead of two |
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

Overwrite endpoint checks cost probes and scans using estimated input rows,
the consulted table's row count, and usable BTREE coverage at the accepted
version. A probe first pays its key list, one entry per input row, so an
unindexed endpoint check scans, and a partially or fully indexed table keeps
`probe` only while the key list is small against it. Unknown counts and equal
costs keep `probe`; statistics record `index_coverage` and both costs.
`retained_edges` and `source_cardinality` always use `probe`, and so does
`cardinality` except on an overwrite under a non-zero minimum: there it uses
`scan`, one projected scan of the replaced table's source column for a source
the new edges leave without one. An `edge_ri` check
also carries `probe`, where it reads the committed ids: `swept` when both
endpoint checks of the edge use `scan` and both node types carry one
`I32`, `I64` or `U32` `@key`, so the committed sets load while the source
parses and each parse partition probes its own rows; `judged` otherwise,
after every row is in. Either way the first missing endpoint in row order, `from` before `to`
within a row, is the refusal. The node's `removal`
says whether the committed ids an overwrite removes are found at all: `scan`,
one projected scan of the committed id column, when a `retained_edges` check
reads them; `none` when no planned check does. A node target whose committed
table holds no rows removes nothing, so its plan carries neither the
`retained_edges` checks nor the scan; a node target no edge type references,
an edge overwrite, an `insert`, an `upsert` and a `replace` carry `none` as well. Under `none`
no removed id is found, so the removed-id allowance of `write_max_bytes`
charges nothing. Retained-edge access describes the lookup in the incident
edge table. Its plan always says `probe`, because the removed ids are known
only when the overwrite runs. At run time the engine pushes them, 8,192 per
endpoint per filter, to the edge fragments that a BTREE on each probed
endpoint covers, and reads each other fragment once, whole, matching its rows
in memory. When such a BTREE covers every fragment, or when one filter with
every removed id, copied to each uncovered fragment, holds at most 8,192 ids
per endpoint, every fragment gets the filter. `insert`, `upsert` and
`replace` keep the consulted table, so their `edge_ri` and non-key `@unique` checks use `probe` only when every
looked-up column carries a BTREE covering every fragment of that table (the
`@key` column's own index, or an `@index` on an orderable scalar or a String,
whose BTREE counts; a full-text index does not) and `scan` otherwise, a
partly covered index included: an unindexed probe hands the store one filter
of every key, copied per fragment for the whole read.

The `FragmentWrite` row's `mode` pairs with its `adapter`: an overwrite writes
`fragments`, an `insert` uses `strict_insert`, and an `upsert` or a `replace`
uses `upsert`.

The `plan` rows are the query explain's, with these values for a load:

| `node` | `detail` |
|---|---|
| `datafusion` | `unavailable`: a load's operators are lowered at execution, under the statement's transaction |
| `route` | `engine` for overwrite, which runs the plan; `executor` for `insert`, `upsert` and `replace`, which the plan describes while the keyed adapters run them (`reason` then says `mode_on_executor`) |
| `explain_version` | the shared counter, `10` since Omnigraph 0.19.0's node kinds (`Fuse`, `TargetCut`, `Score`, `Let`, `Union`, `OptionalJoin`, `Correlate`; `TextSearch` removed) (`9` changed [expand row estimates](cost-decisions.md#row-estimates), `8` added a write's `DeltaSource` leaf) |
| `operation` | `kind` (`load`), `mode`, and `tables`: the target and each consulted committed table with its `type_key` and `version` |

## A staged write's document

Every other write the engine validates is planned the same way, one plan
per table it stages: a JSONL load (`POST /load`, `omnigraph load`), a
`load csv` `insert`, `upsert` or `replace` (whose one plan is the statement's own, above),
a GQ `insert`, `update` or `delete`, a Blob cell write and a `branch
merge`. The write's receipt carries one document per table it validated,
and the engine's judge executes exactly the `Validate` node each document
shows while the keyed adapters write. Such a document has two nodes:

| `node` | `detail` fields |
|---|---|
| `Validate` | as above: `table`, `checks` with each check's `access`, `removal` |
| `DeltaSource` | `table`, `version` (the committed version the write pins, or `null` for a table new in the base), `rows` (the staged rows, exact), `delta` and `deletes` |

`delta` is what the write does to the table's rows: `insert` (an `insert`
statement or load), `upsert` (an `upsert` or `replace` statement or load,
whose rows reach the keyed upsert adapter whole, a staged mutation, a branch
merge's effects), `replace` (an overwrite's whole new image) or `removal` (no rows: the write only removes ids). `deletes` says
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
merge). The access rule is the one above: a kept table's `edge_ri` and
non-key `@unique` lookups `probe` only under full BTREE coverage of the
consulted table and `scan` otherwise, so a mutation inserting edges into a
Person table whose key index does not cover every fragment scans the
table's id column once, and probes it again once the table is optimized.
An `edge_ri` check's `probe` follows the same rule as a load's: under
`swept` the judge loads the committed key sets, one per endpoint node type,
before it sweeps the staged rows, and under `judged` it looks the endpoints
up after the sweep. A load and a mutation refuse on the first missing
endpoint; a branch merge lists every one among its conflicts.

An executed load's receipt carries the same document and an `executed`
object with `partitions` (the widest operator's), `rows`, `source_bytes` and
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
