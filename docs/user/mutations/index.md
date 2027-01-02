# Mutations and Loads

Run named `.gq` mutations with `omnigraph mutate`.

```gq
query hire($person_id: String, $company_id: String, $role: String) {
  insert WorksAt { from: $person_id, to: $company_id, role: $role }
}
```

Supply the logical ids of existing endpoint nodes in `from` and `to`.

## Statements

```gq
insert Person { email: $email, display_name: $name }
update Person set { display_name: $name } where email = $email
delete Person where email = $email
```

A `where` on `update` or `delete` takes the same expressions as a read filter
(see [Boolean expressions and nulls](../queries/index.md#boolean-expressions-and-nulls)):
`and`, `or`, `not`, parentheses, the six comparisons, `starts_with`,
`contains`, `in`, `is null` and `is not null`. Its operands are the target type's
properties, named bare, the system fields `@id`, `@src` and `@dst`, literals,
parameters, and `now()`; `from` and `to` stay accepted for `@src` and `@dst`.
It keeps only the rows whose expression is true. On four `Knows` edges, `ab1`
and `ab2` from `a` to `b`, `ac`, and `db`:

```gq
query exact() { delete Knows where @src = "a" and @dst = "b" }
```

removes `ab1` and `ab2` and nothing else: `affected: nodes=0 edges=2`. A binding
variable in a `where` is refused at compile time (`T14`); an aggregate, search,
or ranking call is `T44`, for example ``T44: `count` cannot appear in a mutation
where; a where compares the row's own properties, parameters and now()``. A
compound `where` runs under either `engine` setting. A `where` that tests over
four properties twice each with `=`, `!=` or `in` is refused.

Assignment values are constants: literals (`pk: -1` included), parameters, `now()`, and comparisons or Boolean
operators over them, such as `adult: true or $flag`; `[]` takes a list property's element type.
A constant's value is fixed per invocation: parameters and `now()` are bound once before any
retry, so a retried mutation computes the same value. It follows the read rules
for null: with `$flag` null, `true or $flag` is `true` and `false and $flag` is
`false`, and `$age > 30` with `$age` null is null. A null result assigned to a
nullable property writes null; on a `Blob` property it clears the cell. `null`
is a reserved word, so clear a Blob through a nullable parameter such as
`$content: Blob?`. Assigned to a non-nullable property a null result is refused
with a typed error that names the property, never written as a default. A
property or system field in a value is refused, for example ``T45: `age` cannot
appear in an assignment value; assignments and binding matches are constants per
invocation``.

Group inserts, upserts, replacements and updates in one mutation. Run deletes separately. When a node type and an edge type share a name, [name the kind](shared-type-names.md): `insert edge:Link { … }`.

## Atomicity

All statements in a mutation publish together as one graph commit. A successful
write returns its exact `graph_commit_id` and metadata in `commit` with `--json`.
A successful mutation that matches nothing, or whose updates assign only values their rows already hold, publishes nothing and returns `"commit": null`. An `update` that assigns a Blob, an `upsert`, a `replace` or a load publishes a commit even if it changes no value. The receipt keeps four facts apart. The affected counts are the rows the statements wrote, matched or removed, and an update counts every row it matched. `commit` is the content commit the mutation made, or `null`. The commit's `kind` says whether it is on the branch: a write [`as commit` or `as unattached branch`](../branching/index.md#unpublished-commits) makes a commit on no branch. `branch_created` says whether `--from` created the branch, which it can do beside `"commit": null`. Without `--json`, the CLI prints `<query> on <branch>: affected nodes=N, edges=M` and then `commit: none` or `commit: <id>`, with `(unpublished)` or `(unattached)` after the id of a commit on no branch.
Loads use the same receipt.

Separate commands publish separately. For an atomic rollout, stage commands on
a [branch](../branching/index.md) and merge the finished changes into the target.

## Insert and update identity

Choose the operation by what should happen if the key already exists.

| Operation | Existing key | Missing key |
|---|---|---|
| `insert` | Refuses the write with `key_conflict` | Creates a row |
| `upsert` | Changes supplied properties only | Creates a row |
| `replace` | Replaces the whole row and clears omitted nullable properties | Creates a row |
| `update` | Changes assigned properties on selected nodes | Changes nothing |

For a `Doc` keyed by `slug` with a required `title` and optional `body`, `retitle` keeps the body and `replace_doc` clears it.

```gq
query retitle() { upsert Doc { slug: "guide", title: "Hello" } }
query replace_doc() { replace Doc { slug: "guide", title: "Hello" } }
```

This also applies to lists, vectors and Blobs. To clear a nullable field, bind a nullable parameter to null or supply null in JSONL.
**To keep a field in GQ, leave its assignment out.** If you write `body: $body`, omitting the nullable parameter `$body` binds null and clears the field.
A supplied list replaces the entire list. If a value cannot be stored as the declared element type, the mutation fails.
Creating or replacing a row requires every required property. An upsert on an existing key may omit required properties.

`upsert` and `replace` require `@key` (`T60`). Supply the key and both endpoints for edges.
An unkeyed insert generates a new id. An `update` cannot change a key or target an edge.
Use `upsert` to edit a keyed edge and delete then reinsert an unkeyed edge.

A narrow node upsert can patch columns without reading an omitted Blob. If an upsert cannot keep a stored external reference, it fails.
Use a targeted node `update` where a column patch is possible or supply a complete replacement.

Value, uniqueness, endpoint and [cardinality](../schema/index.md#edge-cardinality) constraints apply before publication.
Include the edges a node needs to satisfy a `@card` minimum in the same query or load.

## Bulk loading

`omnigraph load` accepts newline-delimited JSON. One file can contain nodes and
edges of several types:

```jsonl
{"type":"Person","data":{"email":"ada@example.com","display_name":"Ada"}}
{"type":"Company","data":{"slug":"acme","name":"Acme"}}
{"edge":"WorksAt","from":"ada@example.com","to":"acme","data":{"role":"Engineer"}}
```

The single-property String keys `Person.email` and `Company.slug` give the edge its endpoint ids `ada@example.com` and `acme`.

A `Date` accepts an integer day count since 1970-01-01 or a `YYYY-MM-DD` string.
A `DateTime` accepts integer Unix milliseconds or an ISO 8601 string. Other JSON types, including floats,
fail with `invalid Date value` or `invalid DateTime value` naming the property.
Times in a `Date` (`"2024-01-01T02:00:00+05:00"`) and submillisecond `DateTime` values
(`"2024-01-01T00:00:00.123456Z"`) are invalid in loads, parameters, literals and filters.
Trailing zeros as in `.123000` are accepted.

Every load and validation request requires a mode, including over HTTP.

| Mode | Existing id | Use |
|---|---|---|
| `append` | Fails with `key_conflict` | Add entities without replacing anything. |
| `upsert` | Keeps omitted properties and applies supplied values, including explicit nulls | Update part of a keyed record or create it. |
| `replace` | Clears omitted nullable properties | Replay complete records by id, including exports that omit nulls. |
| `overwrite` | Replaces every node or edge type represented in the batch; types absent from the batch remain unchanged | Rebuild from a complete export or seed. |

For keyed nodes and edges, omit the top-level `id` or supply the exact string derived from the complete key.
For example, the numeric key `42` gives `"42"`. An id of `"00042"` fails. Use the exact ids in `from` and `to`.
All JSON loads reject duplicate members, unknown fields and mistyped values, even for nullable properties.

```bash
omnigraph load --data batch.jsonl --mode replace --target ./graph.omni
```

To migrate a `merge` load or old keyed `insert`, use `replace` for the previous whole-row behavior or `upsert` for partial edits.
Review stored mutations too. JSONL determines omissions per record. CSV treats an absent column as omitted and an empty field as null.
A load rejects duplicate declared keys. Use successive statements in a mutation to edit a key twice. For repeated explicit IDs of unkeyed edges, `replace` keeps the last record.

One load publishes at most one commit. `--branch <name> --from <base>` [creates a missing branch first](conditional.md#create-the-branch-with-the-first-write).
Upgrade the CLI and server before using [`--check` remotely](load-check-and-report.md#check-a-load-without-writing).
The 0.18.0 and 0.18.1 CLIs can publish the batch on servers older than 0.18.0.

Loads preserve supplied [embeddings](../search/embeddings.md) and generate none.
`embedding_generation` is `"unsupported"` for loaded node types with `@embed`, otherwise `null`.

### CSV loading

The GQ statement `load csv` reads one CSV object into one declared node or edge type.
The `.pg` declaration types each cell. Use `omnigraph mutate -e`, a `.gq` file or
`POST /mutate` with the target `branch` (default `main`). `omnigraph load` reads JSONL only.

```gq
load csv "s3://imports/person.csv" into node:Person mode append delimiter "|" header
load csv "s3://imports/knows.csv" into edge:Knows mode append delimiter "|" header columns (from, to, creationDate)
```

- Choose `overwrite`, `append`, `upsert` or `replace` as in the table above.
- `delimiter "<c>"` is one printable ASCII character; `,` when unspelled.
- `header` makes the first record name the columns: each name is the property
  it feeds, and an edge file's first two columns are its endpoints whatever
  the header calls them (`Person.id|Person.id` in an LDBC file). In mode
  `overwrite` the first record is read from the source's first 8 MiB, with or
  without `header`; a first record longer than that is refused.
- `columns (a, b, …)` names the property each column feeds, by position. It
  is required without `header` and overrides a header's names. `from` and
  `to` name an edge file's endpoint columns and are refused on a node file.
- An empty field and `""` are null (there is no empty-string spelling); an empty line is not a
  record, so a one-column file skips its null rows. A null for a non-nullable property, a column
  the type does not declare, a count of `columns` that differs from the source, a malformed
  number, a repeated name, and an edge file without `from` or `to` are refused before anything is staged.

Numbers are typed by the reader. `Bool` takes exactly `true` or `false`.
`Date` and `DateTime` cells are read as text and pass the checks above
before conversion: `2024-01-01T02:00:00+05:00` in a `Date` column and
`2024-01-01T00:00:00.123456Z` in a `DateTime` column fail the load exactly
as they fail a JSONL load, and a numeric offset without a colon, as LDBC
writes it (`2010-02-14T15:32:10.447+0000`), stores the instant. List, Vector
and Blob properties have no CSV encoding: a column mapped to one is refused
with the kind named. An omitted column keeps its value on an upsert match.

Float values must be finite and representable by their declared `F32` or
`F64` type; NaN, infinity and overflow refuse the load. Each decoded batch
is held against the statement's `query_memory_bytes` allowance before it
is retained, and each staged-write input against `write_max_bytes`.

Node ids derive from the `@key` as in a JSONL load; an edge's `from` and `to`
are the canonical ids of its endpoints, so a single-property integer key is
written as its decimal value. The statement never forks a branch.

The source is a URI the engine reads under the graph's external Blob policy
([External Blob references](../clusters/config.md#external-blob-references)):
`s3://` objects beneath a configured base, and for an embedded run `file://`
paths beneath an `embedded_only` base. A graph with no policy denies every
source; a URI outside every base, an unsupported scheme, and an object over the
[`load_source_max_bytes`](../queries/settings.md) setting (default 32 MiB) are
refused before any byte is read, and every read of the object (each range an
overwrite's partition reads, or the one read of an incremental load) is bounded
by a 120-second deadline. A bucket with versioning enabled or suspended needs
`s3:GetObjectVersion` beside `s3:GetObject` on the key, since the read is pinned
to the object version the probe saw; a credential without it fails the first
read with a `403`. A refused source names `csv_source_bytes`; raising the
setting in the statement's `set` prefix (or the request's `settings` field)
admits a larger object. A direct `omnigraph mutate` run installs an
embedded-only base over a `file://` source's directory for that statement, so
the file is admitted by the same rule, unless it overlaps the cluster's storage
root (by default its config directory; a standalone graph's own root); a served
run refuses a `file://` source. A refusal has `effects: none`, `action: fix`. The CLI,
the HTTP load and check routes, and MCP `load` apply the same setting to a
JSONL source before reading or parsing it (`resource_limit`, resource `load_source_bytes`).

`explain` before a `load csv` statement prints the load's plan, the same
document a query's explain prints: the source, the one validation with each
check and its access path, and the write. An overwrite runs that plan; append,
upsert and replace run the keyed adapters. It reads the source's metadata and no payload
byte. See [Explaining a load statement](../queries/explain-load.md).

#### CLI and HTTP requests

```bash
omnigraph mutate --target ./graph.omni -e 'load csv "file:///data/person_0_0.csv" into node:Person mode append delimiter "|" header'
omnigraph mutate --target dev -e 'load csv "s3://imports/knows.csv" into edge:Knows mode append delimiter "|" header'
```

The CLI uses `--branch`; HTTP uses the request `branch`, with `main` as the
omitted default. The statement accepts no `name`, `params`, base (`--from` or `from`) or commit
precondition (`--if-commit` or `Omnigraph-If-Graph-Commit`). It requires
`change` on the branch. A source that holds no records is refused. The
response is a mutation's `ChangeOutput`: the
branch, `load csv` as `query_name`, loaded node and edge counts, the commit,
and for `mode overwrite` an `executed` object, what the load's plan measured
as it ran ([explaining a load statement](../queries/explain-load.md)).

```bash
curl -sS http://localhost:8080/graphs/knowledge/mutate \
  -H 'Omnigraph-Http-Api: 1' \
  -H 'authorization: Bearer secret-a' \
  -H 'content-type: application/json' \
  -d '{"query":"load csv \"s3://imports/person.csv\" into node:Person mode append delimiter \"|\" header","branch":"main"}'
```

The HTTP body carries the statement; the server reads its source under the
graph's `external_blobs.allow` policy, with server-safe bases only. Before
fetching, workload admission reserves the request's `load_source_max_bytes`
(default 32 MiB) plus the statement bytes against both global and per-actor
budgets, so a raised setting must still fit the server's own limits. This reservation lasts until the write
settles, including when the HTTP caller disconnects.

## Limits and conflicts

Constructive mutations and incremental keyed loads are bounded to 8,192
entities per touched type. The [`write_max_bytes`](../queries/settings.md)
setting (default 32 MiB) bounds retained row data per type and across all
touched types. Blob payloads have a separate allowance of the same size,
including inline bytes, copied external bytes and carried update values.
A later write of an entity in one mutation replaces its pending version, so it
counts once; an update's scan holds both, so rewriting N of them needs 2 × N.
Keyed loads bound their parser estimate independently. Every NDJSON load and every incremental
JSON load also bounds projected Arrow bytes per type (`strict_input_arrow_bytes`).
Every JSON load bounds each vector column by `write_max_bytes`, including streamed overwrites.
A null vector still uses dimension × 4 bytes (12 KiB for `Vector(3072)`).
A CSV load has no whole-statement input check; it applies `write_max_bytes` to each staged-write input instead.
An overwrite stages the reader's 8,192-row batches, and a batch over the
allowance refuses as `staged_write_input_bytes`.
An overwrite writes a fragment per parse partition, up to 1 Mi rows each, as
the rows drain; nothing commits before the publish, a refusal deletes them all.
An incremental load keeps the keyed adapter's ceilings
(`retained keyed batch bytes per operation`, `keyed entities for <table>`,
`keyed entity bytes for <table>`).
The [`query_memory_bytes`](../queries/settings.md) setting bounds one
`load csv` statement's tracked memory as a whole: the retained source, every
decoded batch, validation state and the staging working set; a streaming
overwrite's working set is its open fragments and the writers in flight.
An overwrite admits that memory once, before any partition reads, one share per
parse partition that only its own reader charges, so a refusal and its `actual`
(the smallest admitting limit) are the same on every run (the shares: the
settings reference); a statement it cannot hold refuses before any fragment write.
An overwrite probes the object's metadata once, then each parse partition reads
its own byte range in 8 MiB pieces, every read conditional on the etag and size
the probe captured; a refusal of the partitioned run reads the ranges once more
as one partition. An incremental load reads the object once per statement under
the same validators, and every reprepare attempt reuses those bytes.
An object replaced between the probe and the read refuses as an
external-source error, and nothing is staged.
Raising `write_max_bytes` lifts `strict_input_arrow_bytes` and
`staged_write_input_bytes`; raising `query_memory_bytes` admits a larger
statement; raising `load_source_max_bytes` lifts `csv_source_bytes`. No setting
lifts a merge's [validation limit](../branching/merge.md#validation-limit),
which counts a branch's commits together. See [Blob limits](../blobs.md#limits).

Deletes, including cascades, and overwrite loads collecting replaced IDs have
a separate `write_max_bytes` allowance per operation for those IDs, summed over all
touched types. Each removed ID is charged its UTF-8 length plus 24 bytes, so
the default allowance holds 671,088 IDs of 26 bytes, the length of a generated ID. A
delete and the edges it cascades to draw on the same allowance. An overwrite of
entities loaded without a `@key` and without an explicit `id` removes every
committed ID of that type, because those IDs are generated again on each load.
An overwrite collects replaced IDs only when its plan's `removal` is `scan`, a
node target with committed rows that an edge type references; an edge target,
a node target no edge type references and an empty table collect none and draw
nothing from this allowance.

Oversized work returns a resource-limit error before its data is staged or
published. These checks do not bound total engine memory. The setting can
change each allowance from its 32 MiB default; a CSV overwrite stages its
input as a vector of reader batches, each bounded by the allowance, under
the statement's `query_memory_bytes`. Split larger inserts, updates, keyed
loads and deletes into explicit commits. An overwrite replaces each
represented type as one image and cannot be split: it keeps its bulk-input
behavior and remains subject to its removed-ID check.

Independent existing constructive datasets stage concurrently. The
`stage_write_concurrency` [session setting](../queries/index.md#session-settings)
controls that width for both Load and constructive mutations (default 8,
range `1..=64`); it is `process` scope, so the server takes it from
`OMNIGRAPH_LOAD_CONCURRENCY` and a direct CLI run from that variable or from
`--set` on `load` or `mutate` (a JSONL input carries no `set` line),
and an invalid or `0` value refuses startup instead of running the default.
The same width is the number of Lance writers a `load csv` overwrite runs at
once: its batches are cut into runs of at most one Lance file (1 M rows), each
run written by its own writer, and the files are published in input order, so
the table's files are the ones a single writer would have produced. It is also
the most streams that parse the overwrite's source: each parse partition owns
an equal byte range of the source, reads it in 8 MiB pieces and cuts its
records on record ends, neighbouring partitions meet at one record end, and
the validation puts the slices back in source order, so the rows and their
order are those of a single parser. A boundary the neighbours cannot agree on
(inside a quoted field, or after an empty line) refuses that run, and the
same plan reruns as one partition. Delete staging remains serial. This affects
preparation only—one request still publishes exactly one graph commit.

A write overtaken before it takes effect, an update or delete included, reruns on the new head; it returns
`read_set_conflict` only if the branch was recreated, the schema changed, or another process kept overtaking
it. A `key_conflict` means an append or strict insert found an existing id; it never silently becomes an upsert.

If a write returns `recovery_required`, do not immediately resubmit it. Reopen
the graph read-write or restart the server, then retry from a fresh branch head.

## Blobs

Blob assignments accept managed `base64:` data and, when allowed by graph
policy, external URI references. Ownership differs by load mode, and Blob bytes
count toward write limits. See the canonical [Blob guide](../blobs.md) before
loading them, and its [limits](../blobs.md#limits) for the bounds that apply.

## Conditional mutations

A mutation can be made to apply only to the graph state the caller read, with
`--if-commit`; see [conditional mutations](conditional.md). With `--from <base>` it creates a missing branch before it writes; see [create the branch with the first write](conditional.md#create-the-branch-with-the-first-write).
