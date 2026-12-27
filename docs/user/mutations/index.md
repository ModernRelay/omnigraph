# Mutations and Loads

Mutation statements live inside a named `.gq` query; run it with `omnigraph mutate`.

```gq
query hire($person_id: String, $company_id: String, $role: String) {
  insert WorksAt {
    @src: $person_id,
    @dst: $company_id,
    role: $role
  }
}
```

An edge write assigns its endpoints as `@src` and `@dst`, the logical ids of existing nodes or bound references; the earlier `from:` and `to:` are refused (`T11`) with that fix. When node and edge types [share a name](shared-type-names.md), qualify it in `insert`, `upsert` and `replace` with `node:` or `edge:`. Endpoint assignments do not select the type.

## Statements

Five statements write, one per intent:

| Statement | Key absent | Key present | Names its target by |
|---|---|---|---|
| `insert T { ... }` | creates | fails with `key_conflict`; nothing publishes | key |
| `upsert T { ... }` | creates | sets the named properties; the others, Blob and vector included, keep their values | key |
| `replace T { ... }` | creates | the row becomes exactly the assignments: an omitted nullable property becomes null, Blob and vector included | key |
| `update $x set { ... }` | selects nothing | sets the named properties of every selected node or edge | selection |
| `delete $x` | selects nothing | removes every selected node or edge, and a node's incident edges | selection |

```gq fragment
insert Person { email: $email, display_name: $name }
upsert Person { email: $email, display_name: $name }
replace Person { email: $email, display_name: $name }

match { $x: Person, $x.email = $email }
update $x set { display_name: $name }

match { $x: Person, $x.email = $email }
delete $x
```

Each `match { ... }` starts a group on the original snapshot. Statements run once per
selected row. An empty match skips every statement, including constant inserts.
`update $x set { ... }` and `delete $x` require a bound node or edge (`T77`).
`insert`, `upsert` and `replace` run once without a match.
A group that reads a type an earlier group changed is refused (`T91`).
A second write can read new values but commits separately. Its failure leaves the first committed.

Statements sharing a `match` apply in order. An edge can use a newly inserted
node, and updates keep earlier changes to properties they leave alone. Expressions
read the original selected row. If `$c.n` was 7, two updates setting `n: $c.n + 1`
both write 8. Use `n: $c.n + 2` to get 9.

A statement takes no `where`. `delete T where ...` is refused (`Q008`) with the group
form as the fix. Elements written without `match { }` are refused (`Q013`).

The selection takes everything a [read's match](../queries/index.md#match-patterns)
does: traversals and edge bindings (`$p $k:worksAt $c` then `delete $k`),
`exists`, `not exists` and `count { ... }` blocks, `let`, `from` and
`optional`, and runs once, before its group's first statement. An unbound variable is `T6` and an aggregate `T8`; a filter on one
binding testing over four properties twice each with `=`, `!=` or `in` fails.

Assignment values are literals (`pk: -1` included), parameters, `now()`, expressions over them,
and values read from the row (`city: $c.city`, `@dst: $c` for an endpoint);
`[]` takes a list property's element type. Constants are bound once before any retry. They follow the read rules for
null: a null result, or `null` written as the value, clears a nullable
property, and on a non-nullable property is refused with a typed error naming
it. A `Blob` read from the row [copies that cell](../blobs.md#copying-a-blob-from-a-row).
Rows of one statement that give one entity's property two values are refused (`E4`); a
keyed insert whose rows repeat a key with equal values writes it once. A
write whose selection matches nothing publishes no commit. A write mixes no
`delete` with the other four (`T76`): split it into two queries, or run them on
a branch and merge the result.

## Atomicity

An effectful mutation query publishes one graph commit: all of its statements
become visible together, or none do. With `--json` it returns `commit`, the exact
`graph_commit_id` and metadata that attempt published, or `"commit": null` when
nothing changed; loads return the same receipt. For a multi-command workflow,
stage the commits on a branch and merge them in one atomic step ([Branches,
Commits, and History](../branching/index.md)).

## Keys and identity

- Supply all required properties when creating a row, including `@embed` vectors. Missing values fail with `T12` for `insert` and `replace`, or at runtime for `upsert` on a new key.
- `insert` fails with `key_conflict` on a committed key or one staged earlier in the write.
- Without `@key`, `insert` creates a new entity each time. `upsert` and `replace` require a key (`T92`).
- Supply both endpoints for an edge. Assigning keys or endpoints in an `update` fails with `T93`. To move an edge, delete and insert it in separate writes.
- On a match, `upsert` preserves omitted values. `replace` clears omitted nullable properties. An explicit null clears a nullable property, including when you omit a nullable parameter assigned to it.
- A supplied list replaces the whole list. Incompatible elements fail the mutation.
- An upsert that rewrites the row reads omitted properties and fails if it would copy a stored external Blob reference. A narrow node patch can leave an omitted Blob or vector unread.
- An unchanged `update` reports selected rows and publishes no commit unless it assigns a Blob. Repeating an `upsert` or `replace` can publish another commit.
- `upsert` and `replace` are keywords only at the start of a statement.
- Value, uniqueness, endpoint and [cardinality](../schema/index.md#edge-cardinality) constraints apply before publication. Include edges needed for a `@card` minimum in the same query or load.

## Bulk loading

`omnigraph load` accepts newline-delimited JSON. One file can contain nodes and
edges of several types:

```jsonl
{"type":"Person","data":{"email":"ada@example.com","display_name":"Ada"}}
{"type":"Company","data":{"slug":"acme","name":"Acme"}}
{"edge":"WorksAt","from":"ada@example.com","to":"acme","data":{"role":"Engineer"}}
```

An edge record names its endpoints' derived ids as `from` and `to`: here the
String keys `ada@example.com` and `acme` themselves.

A `Date` is an integer day count since 1970-01-01 or a `YYYY-MM-DD` string; a
`DateTime` an integer millisecond count since the Unix epoch or an ISO 8601
string. Any other JSON type fails with `invalid Date value` or `invalid DateTime
value`; a `Date` string with a time of day and a `DateTime` with more than
millisecond precision fail as their literals do in a mutation param or filter.

Choose the mode explicitly; each is the statement of its name:

| Mode | Existing id | Use |
|---|---|---|
| `insert` | Fails with `key_conflict`; nothing publishes | Add entities without replacing anything. |
| `upsert` | Sets the properties the record names; the others keep their values | Patch existing entities from partial records. |
| `replace` | Writes the whole entity; a property the record omits becomes null | Reload complete records. |
| `overwrite` | Replaces every node or edge type represented in the batch; types absent from the batch remain unchanged | Rebuild from a complete export or seed. |

A load in `upsert` mode requires `@key`. An absent property keeps the stored
value and an explicit `null` clears it. For `replace` and `overwrite`, provide
stable ids on unkeyed types when retrying. A generated id changes on every
submission, so a repeated `replace` can add a second edge. The old modes
`append` and `merge` are refused with `insert` and `replace` as fixes.
For keyed nodes and edges, omit `id` or supply the exact id derived from the full key.
Use those same ids for edge endpoints. JSON loads reject duplicate field names,
unknown properties and values of the wrong type, including on nullable properties.

```bash
omnigraph load --data batch.jsonl --mode replace --target ./graph.omni
```

To migrate a `merge` load or old keyed `insert`, use `replace` for the previous whole-row behavior or `upsert` for partial edits.
Review stored mutations too. JSONL determines omissions per record. CSV treats an absent column as omitted and an empty field as null.
A load rejects duplicate declared keys. Use successive statements in a mutation to edit a key twice. For repeated explicit IDs of unkeyed edges, `replace` keeps the last record.

One load publishes at most one commit. `--branch <name> --from <base>` creates a missing review branch first.
Upgrade the CLI and server before using [`--check` remotely](load-check-and-report.md#check-a-load-without-writing). The 0.18.0 and 0.18.1 CLIs can publish the batch on servers older than 0.18.0.

Loads preserve supplied [embeddings](../search/embeddings.md) and generate none.
`embedding_generation` is `"unsupported"` for loaded node types with `@embed`, otherwise `null`.

### CSV loading

The GQ statement `load csv` reads one CSV object into one declared node or edge type.
The `.pg` declaration types each cell. Use `omnigraph mutate -e`, a `.gq` file or
`POST /mutate` with the target `branch` (default `main`). `omnigraph load` reads JSONL only.

```gq
load csv "s3://imports/person.csv" into node:Person mode insert delimiter "|" header
```

```gq
load csv "s3://imports/knows.csv" into edge:Knows mode insert delimiter "|" header columns (from, to, creationDate)
```

- `mode` is required: `insert`, `upsert`, `replace` or `overwrite`, with the
  meanings of the table above (`append` and `merge` are `Q004`, with the new
  word as the fix). Under `upsert` a property with no column keeps its stored
  value and an empty field clears it.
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
overwrite's partition reads, or the one read of a keyed mode) is bounded by a
120-second deadline. A bucket with versioning enabled or suspended needs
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
check and its access path, and the write. An overwrite runs that plan; the
keyed modes run the keyed adapters. It reads the source's metadata and no payload
byte. See [Explaining a load statement](../queries/explain-load.md).

#### CLI and HTTP requests

```bash
omnigraph mutate --target ./graph.omni -e 'load csv "file:///data/person_0_0.csv" into node:Person mode insert delimiter "|" header'
omnigraph mutate --target dev -e 'load csv "s3://imports/knows.csv" into edge:Knows mode insert delimiter "|" header'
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
  -d '{"query":"load csv \"s3://imports/person.csv\" into node:Person mode insert delimiter \"|\" header","branch":"main"}'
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
including inline bytes, copied external bytes and carried update values. A later
statement's write of an entity replaces its pending version, so the 8,192
entities, the retained bytes and the Blob allowance count it once; an update's
scan holds the pending version and its matched copy, so rewriting N needs 2 × N.
Keyed loads also bound their parser estimate independently. A strict JSONL load
retains its projected input check, `strict_input_arrow_bytes`. A vector counts
its full width (dimension × 4 bytes), present or null: 12 KiB for
`Vector(3072)`. A CSV load has no whole-statement input check; it applies
`write_max_bytes` to each staged-write input instead. An overwrite stages the
reader's 8,192-row batches, and a batch over the allowance refuses as
`staged_write_input_bytes`. An overwrite writes a fragment per parse partition,
up to 1 Mi rows each, as the rows drain; nothing commits before the publish, a
refusal deletes them all. A keyed mode keeps the keyed adapter's ceilings
(`retained keyed batch bytes per operation`, `keyed entities for <table>`,
`keyed entity bytes for <table>`). The
[`query_memory_bytes`](../queries/settings.md) setting bounds one `load csv`
statement's tracked memory as a whole: the retained source, every decoded batch,
validation state and the staging working set; a streaming overwrite's working
set is its open fragments and the writers in flight. An overwrite admits that
memory once, before any partition reads, one share per parse partition that only
its own reader charges, so a refusal and its `actual` (the smallest admitting
limit) are the same on every run (the shares: the settings reference); a
statement it cannot hold refuses before any fragment write. An overwrite probes
the object's metadata once, then each parse partition reads its own byte range
in 8 MiB pieces, every read conditional on the etag and size the probe captured;
a refusal of the partitioned run reads the ranges once more as one partition. A keyed mode reads the object once per
statement under the same validators, and every reprepare attempt reuses those
bytes. An object replaced between the probe and the read refuses as an
external-source error, and nothing is staged. Raising `write_max_bytes` lifts
`strict_input_arrow_bytes` and `staged_write_input_bytes`; raising
`query_memory_bytes` admits a larger statement; raising `load_source_max_bytes`
lifts `csv_source_bytes`. No setting lifts a merge's [validation
limit](../branching/merge.md#validation-limit), which counts a branch's commits
together. See [Blob limits](../blobs.md#limits).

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
controls that width for loads and write statements (default 8, range `1..=64`);
it is `process` scope, so the server takes it from `OMNIGRAPH_LOAD_CONCURRENCY`
and a direct CLI run from that variable or from `--set` on `load` or `mutate`, and an invalid or `0` value refuses startup. The same width bounds
the Lance writers a `load csv` overwrite runs at once (each writes runs of at
most one Lance file, published in input order) and the streams that parse its
source: each parse partition owns an equal byte range, read in 8 MiB pieces and
cut on record ends, and the slices are validated back in source order, so rows
and their order are those of a single parser. A boundary neighbors cannot agree
on (inside a quoted field, or after an empty line) reruns the plan as one
partition. Delete staging remains serial. One request still publishes exactly
one graph commit.

A write overtaken before it takes effect, an update or delete included, reruns on the new head; it returns
`read_set_conflict` only if the branch was recreated, the schema changed, or another process kept overtaking
it. A `key_conflict` means an `insert` statement or load found an existing id; it never silently becomes an `upsert` or `replace`.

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
