# Ingestion

Omnigraph has one durable ingestion model: a bounded batch becomes visible through the ordinary `Load` writer and one graph commit. There is no separate streaming database, WAL, token ledger, lane lifecycle, or acknowledgement tier.

The rejected designs are retained in [ADR 0018](../adr/0018-ingest-wal.md) and [ADR 0026](../adr/0026-memwal-streaming-ingest.md). They are history, not implementation guidance.

## Current surfaces

### Strict graph batch

New HTTP integrations should send raw `application/x-ndjson` to:

```text
POST /graphs/{graph_id}/load/ndjson
```

The engine equivalent is `load_graph_batch_as`. Each nonblank line is exactly one logical envelope:

```json
{"type":"Person","id":"p1","data":{"name":"Ada"}}
{"edge":"Knows","from":"p1","to":"p2","data":{"since":2026}}
```

Only the top-level `id` supplies entity identity. `data.id` is a user property
when the schema declares it. A keyed node or edge derives its id from the
complete stored key. An explicit id must be that exact string. The loader
uses endpoints as supplied. See the [rebuild procedure](../user/operations/upgrade.md#rebuild)
for preparing older exports.

The HTTP handler authorizes both change and any requested branch creation before polling the body. It verifies `Content-Type`, rejects an oversized `Content-Length` early, and otherwise collects at most 32 MiB. The parser also bounds individual lines and per-table retained rows/Arrow bytes before durable effects. Keyed modes bound parser estimates and retained row data across tables with the session's `write_max_bytes` (default 32 MiB). Logical Blob payloads have their own allowance of the same size.

### JSON stream

`POST /graphs/{graph_id}/load` takes a JSON envelope whose `data` string
contains a stream of JSON objects. The engine method `load_as` takes the
string directly. Objects may span lines. Only NDJSON has a line boundary
where a `skip` load can resume after a parse error.

Both formats use the same record validator, Arrow conversion and transaction
in every mode. They reject duplicate members, unknown fields, physical columns,
noncanonical ids and mistyped values, including nullable scalars and list
items. An explicit null still clears a nullable property. CSV and JSON
derive ids from the same typed key columns in the accepted schema.

### Load checks

`POST /graphs/{graph_id}/load/ndjson/check` takes the strict batch and
`POST /graphs/{graph_id}/load/check` the JSON envelope. Both
select validation by path. A `check` field or query parameter is refused. They enforce the corresponding load's permissions,
input limits and parsing rules. They validate against the base when a fork
would be needed, without creating the branch, and stop before staging
([`write:8`](contract.md#write)). Keep the remote CLI on the strict check
route even if the server refuses it. The [load guide](../user/mutations/load-check-and-report.md#check-a-load-without-writing)
describes the older clients and servers.

## Transaction contract

A third input, the `load csv` statement, reads an external object under the Blob policy ([blob.md](blob.md)), bounded by `load_source_max_bytes`, and never forks a branch. The JSONL inputs are bounded by the same setting through `omnigraph::loader::check_load_source_len`, called with a length before any read or parse (`read_load_source_file` from file metadata for the CLI, the server from `Content-Length` and the collected total or the `data` string's length); the embedded `load_as` and `load_graph_batch_as` apply no source bound; `OmniError::load_source_over_budget` is the one refusal, and `resource_limit_origin` in `omnigraph-core` is the one table that says where a limit comes from. All surfaces converge on the same writer:

1. Resolve the target branch and optionally fork it from an explicit base.
2. Capture one accepted catalog and branch snapshot.
3. Parse, canonicalize, coalesce, validate, and enforce referential/cardinality constraints.
4. Stage at most one exact Lance transaction per touched table.
5. Acquire the write gates, revalidate the captured authority and commit the staged work as detached table versions.
6. Publish all table pins and graph lineage in one manifest CAS.
7. Return success only after the graph commit is durable and visible.

For `load`, a missing target branch is created only when the caller explicitly supplies a base (`from` over HTTP/CLI). Without a base, a missing branch is an error; a typo never forks implicitly.

Load modes are shared across the surfaces:

- `insert` strictly inserts absent IDs; an existing ID is `key_conflict`;
- `upsert` creates an absent ID and sets the named properties of an existing one;
- `replace` creates an absent ID and writes an existing one whole;
- `overwrite` replaces each named table's contents.

GQ 2's `append` and `merge` are refused with `insert` and `replace` as fixes.

One batch may touch several logical declarations. Cross-table visibility is atomic: readers see all published table versions or none. A failure before the manifest request does not publish the batch's rows; detached table effects remain unreachable staging. The publisher distinguishes a definite refusal from an uncertain manifest outcome; callers must resolve the latter before repeating the load. No ordinary load arms a recovery record. See [writes.md](writes.md#the-protocol) and [recovery.md](recovery.md).

The write envelope is bounded before staging. Keyed work is limited to 8,192 retained rows per table. The session's `write_max_bytes` (default 32 MiB) independently bounds retained row data, logical Blob payloads and parsing estimates, preserving the existing table and operation scopes. An Overwrite load collects committed IDs absent from its replacement only when its plan's `removal` is `scan`, a populated node target an edge type references; an edge target, a node target no edge type references and an empty table collect none. Collected IDs are charged under a separate removed-ID allowance of the same size, each its UTF-8 length plus 24 bytes. Overwrite is exempt from keyed aggregate limits. The NDJSON reader also bounds projected Arrow bytes per table in every mode. Both readers check vector allocation and decoded Blob bytes before building columns. See [writes.md](writes.md#keyed-writes). The HTTP strict-batch body has its own fixed 32 MiB ceiling. Clients split larger incremental imports into explicit batches and accept one graph commit per batch.

## Blob and index behavior

External Blob references pass the graph's deny-by-default source policy. Overwrite may retain an allowed reference; keyed modes materialize selected external bytes within the same bounded preflight. See [blob.md](blob.md).

Load publishes logical data only. Declared physical indexes are derived and reconciled by `ensure_indices` or `optimize`; ingestion does not synchronously train ANN or FTS indexes.

## Why there is no MemWAL path

The removed experiment could durably admit rows into per-dataset Lance MemWALs, but Omnigraph still needed graph-level validation, cross-table ordering, recovery, fold, and one manifest publication. That extra coordinator duplicated authority and paid the graph commit cost later rather than removing it.

Current cluster configuration therefore rejects removed `streaming` declarations. A load leaves no stream profile, `_mem_wal`, `_stream_tokens`, lifecycle revision, receipt, or durable-but-not-visible acknowledgement state. A graph written by an unreleased experimental format must be exported with its matching binary and rebuilt.

If an application needs durable acceptance before graph visibility, put an external log or queue in front of Omnigraph. Its consumer submits bounded idempotent batches and checkpoints the external offset only after Omnigraph acknowledges the graph commit. That keeps each system's durability promise explicit.

## Test owners

- Parser, batching, branch creation, modes, bounds, and actor attribution: in-source `crates/omnigraph/src/loader/` tests.
- Atomic table staging and recovery: `crates/omnigraph/tests/writes.rs`, `integration/recovery.rs`, and `failpoints.rs`.
- Strict and compatibility HTTP routes: `crates/omnigraph-server/tests/integration/data_routes.rs`, auth coverage, and `integration/openapi.rs`.
- CLI local/remote load behavior: `crates/omnigraph-cli/tests/integration/system_local.rs`, `system_remote.rs`, and `parity_matrix.rs`.
- Absence of retired durable surfaces: `crates/omnigraph/tests/integration/lifecycle.rs` (`init_creates_graph`). The `removed_streaming_declaration` diagnostic has no test.
