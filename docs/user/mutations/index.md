# Mutations and Loads

Mutation statements live inside a named `.gq` query. Run them with
`omnigraph mutate`.

```gq
query hire($person_id: String, $company_id: String, $role: String) {
  insert WorksAt {
    from: $person_id,
    to: $company_id,
    role: $role
  }
}
```

Edge endpoints use the reserved assignments `from` and `to`; their values are
the logical ids of existing endpoint nodes.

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

A mutation query may contain several inserts and updates, or several deletes,
but it cannot mix inserts or updates with deletes. Split that workflow into two
queries, or run the queries on a branch and merge when the combined result is
ready.

## Atomicity

An effectful mutation query publishes one graph commit. All of its statements
become visible together, or none do. Separate mutation commands are separate
commits, even when they run consecutively.

With `--json`, a successful effectful mutation returns `commit` with the
exact `graph_commit_id` and commit metadata published by that attempt. A
successful mutation that matches no entities publishes no commit and returns
`"commit": null`. Load JSON responses use the same exact receipt.

For a multi-command workflow, use a branch as isolated staging. Earlier changes
remain committed on that branch; merging makes the resulting branch state
visible on the target in one atomic step. See
[Branches, Commits, and History](../branching/index.md).

## Insert and update identity

- Inserting a node or edge with `@key` is an upsert by its derived id.
  Inserting the same key again updates the existing row.
- Inserting a node without a key is a strict insert with a generated or supplied
  id.
- Inserting an edge without a key is a strict insert with a generated or
  supplied id; the same pair inserted twice is two edges.
- Key properties cannot be changed by an update. Edge types do not support
  update at all: change a keyed edge by inserting its key again with the new
  values (an upsert), and an unkeyed edge by delete and re-insert.

All declared value, uniqueness, endpoint, and cardinality constraints are
checked before publication; a node a `@card` minimum needs edges for arrives with them in one query or load ([edge cardinality](../schema/index.md#edge-cardinality)).

## Bulk loading

`omnigraph load` accepts newline-delimited JSON. One file can contain nodes and
edges of several types:

```jsonl
{"type":"Person","data":{"email":"ada@example.com","display_name":"Ada"}}
{"type":"Company","data":{"slug":"acme","name":"Acme"}}
{"edge":"WorksAt","from":"ada@example.com","to":"acme","data":{"role":"Engineer"}}
```

Here, `Person.email` and `Company.slug` are single-property String keys, so their
derived ids are exactly `ada@example.com` and `acme`. The edge uses those ids in
`from` and `to`.

A `Date` value is an integer day count since 1970-01-01 or a `YYYY-MM-DD`
string; a `DateTime` value is an integer millisecond count since the Unix epoch
or an ISO 8601 string. Any other JSON type (a float such as `19723.0`, a
boolean, an object) fails the load with `invalid Date value` or `invalid
DateTime value` naming the property. A `Date` string carries no time of day:
`"2024-01-01T02:00:00+05:00"` fails the load with `invalid Date literal`, as it
does in a mutation param, a `date(...)` literal, or a read filter; an instant
belongs in a `DateTime` property. A `DateTime` holds milliseconds: a string with
a non-zero digit past the third fractional digit, such as
`"2024-01-01T00:00:00.123456Z"`, fails the load with `invalid DateTime literal`,
as it does in a mutation param, a `datetime(...)` literal, or a read filter.
Trailing zeros, as in `.123000`, are accepted.

Choose the mode explicitly:

| Mode | Existing id | Use |
|---|---|---|
| `append` | Fails with `key_conflict` | Add entities without replacing anything. |
| `merge` | Updates the existing entity | Upsert a batch. |
| `overwrite` | Replaces every node or edge type represented in the batch; types absent from the batch remain unchanged | Rebuild from a complete export or seed. |

For a keyed edge the existing-id column applies to its derived id: `append`
reports `key_conflict` on an already-committed pair, `merge` upserts it, and
a supplied top-level `id` must equal the derivation exactly.

```bash
omnigraph load --data batch.jsonl --mode merge --target ./graph.omni
```

One load request is one graph commit. Use `--branch <name> --from <base>` to
create a missing review branch and load onto it in the same workflow.

Loads preserve supplied embeddings and do not generate them. Results report
`embedding_generation: "unsupported"` when a loaded node type declares
`@embed`, or `null` otherwise; see [Embeddings](../search/embeddings.md).

### CSV loading

The `load csv` statement reads one CSV object into one declared node or edge
type, with every cell typed by the `.pg` declaration. It is a GQ statement, so
it runs wherever a `branch create` statement runs: `omnigraph mutate -e`, a
`.gq` file, or `POST /mutate` with the request `branch` as its target (`main`
when omitted). It is the one CSV surface: `omnigraph load` reads JSONL only.

```gq
load csv "s3://imports/person.csv" into node:Person mode append delimiter "|" header
load csv "s3://imports/knows.csv" into edge:Knows mode append delimiter "|" header columns (from, to, creationDate)
```

- `mode` is required: `overwrite`, `append`, or `merge`, with the meanings of
  the table above.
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
with the kind named; an unmapped one stores null when nullable.

Float values must be finite and representable by their declared `F32` or
`F64` type; NaN, infinity and overflow refuse the load. Each decoded batch
is held against the statement's `query_memory_bytes` allowance before it
is retained, and each staged-write input against `write_max_bytes`.

Node ids derive from the `@key` as in a JSONL load; an edge's `from` and `to`
are the canonical ids of its endpoints, so a single-property integer key is
written as its decimal value. The statement never forks a branch.

Allow the source URI in the graph's [external Blob policy](../clusters/config.md#external-blob-references).
For S3, use an object under an allowed base. A versioned or versioning-suspended
bucket requires both `s3:GetObject` and `s3:GetObjectVersion`. A missing
version grant causes HTTP 403 on the first read.

A direct CLI run accepts a local `file://` source and allows its directory for
that statement. The directory must be separate from graph or cluster storage.
An embedded host can configure an `embedded_only` base. A server accepts only
server-safe bases and refuses local files.

The `load_source_max_bytes` setting bounds CSV and JSONL sources (default
32 MiB). A size refusal names `csv_source_bytes` for CSV or `load_source_bytes`
for JSONL. Each CSV object read has a 120-second deadline. To inspect the source
metadata and planned checks before reading CSV records, use
[`explain load csv`](../queries/explain-load.md).

#### CLI and HTTP requests

```bash
omnigraph mutate --target ./graph.omni -e 'load csv "file:///data/person_0_0.csv" into node:Person mode append delimiter "|" header'
omnigraph mutate --target dev -e 'load csv "s3://imports/knows.csv" into edge:Knows mode append delimiter "|" header'
```

The CLI uses `--branch`; HTTP uses the request `branch`, with `main` as the
omitted default. The statement accepts no `name`, `params` or commit
precondition (`--if-commit` or `Omnigraph-If-Graph-Commit`). It requires
`change` on the branch. A source that holds no records is refused. The
response is a mutation's `ChangeOutput`: the
branch, `load csv` as `query_name`, loaded node and edge counts, the commit,
and for `mode overwrite` an `executed` object, what the load's plan measured
as it ran ([explaining a load statement](../queries/explain-load.md)).

```bash
curl -sS http://localhost:8080/graphs/knowledge/mutate \
  -H 'Omnigraph-Http-Api: 0.14' \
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

Insert and update mutations and incremental keyed loads accept up to 8,192
entities per touched type. A repeated write to an entity counts once in the
pending data, but an update also needs room for the scanned rows. Each vector
uses its full width, even when null (12 KiB for `Vector(3072)`).

| If the error names | What to adjust |
|---|---|
| `strict_input_arrow_bytes` or `staged_write_input_bytes` | `write_max_bytes` (default 32 MiB) bounds projected JSONL input and each staged batch of a CSV load. |
| `retained keyed batch bytes per operation` or `keyed entity bytes for <table>` | Reduce the append or merge batch, or increase `write_max_bytes`. This allowance applies per type and across the touched types. Blob payloads have a separate allowance of the same size. |
| `keyed entities for <table>` | Split the keyed load into smaller commits. |
| `query_memory_bytes` | Raise the memory budget for the CSV statement's parsing, validation and staging. |
| `csv_source_bytes` or `load_source_bytes` | Raise `load_source_max_bytes` for the source file. |

During a CSV load, Omnigraph checks that the object version and size still
match the source it opened. If the object changes, the load fails. Retry
with a stable source. See [load limits](load-check-and-report.md#limits-and-refusals)
for reading limit errors and the [settings table](../queries/settings.md) for
server ceilings.

Deletes, cascading edge deletes and overwrites that must check incident edges
also use a separate `write_max_bytes` allowance for removed IDs across all
touched types. Each ID uses its UTF-8 length plus 24 bytes. For an overwrite,
[`removal: scan`](../queries/explain-load.md) identifies the plans that need
this allowance. Generated IDs change on overwrite unless the entity has a key
or an explicit ID.

Split large inserts, updates, keyed loads and deletes into separate commits
when the application can accept them independently. Splitting an overwrite
changes its meaning, since each batch replaces the represented types.
Branch merges have a separate [validation limit](../branching/merge.md#validation-limit)
that settings cannot raise. [Blob limits](../blobs.md#limits) apply to Blob writes.

For concurrent staging, set the process setting `stage_write_concurrency`
(default 8, range 1–64). A server reads `OMNIGRAPH_LOAD_CONCURRENCY`. A
direct CLI `load` or `mutate` can also use `--set`. This setting bounds
parallel writes to independent tables and parallel CSV overwrite workers.
Deletes stage serially. Changing the setting preserves source order and atomic
publication.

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
`--if-commit`; see [conditional mutations](conditional.md).
