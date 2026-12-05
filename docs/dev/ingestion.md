# Ingestion

The `Load` writer publishes all accepted records in a batch through one graph
commit. A validation-only check and a batch that rejects every record can both
succeed without publishing rows.

## Current surfaces

### Strict graph batch

The strict HTTP endpoint takes an `application/x-ndjson` body.

```text
POST /graphs/{graph_id}/load/ndjson
```

The engine equivalent is `load_graph_batch_as`. Each nonblank line is exactly one logical envelope:

```json
{"type":"Person","id":"p1","data":{"name":"Ada"}}
{"edge":"Knows","from":"p1","to":"p2","data":{"since":2026}}
```

The optional top-level `id` supplies entity identity. `data` holds user properties; on new graphs `data.id` is a user property only when declared in the schema. Legacy-vintage graphs also accept `data.id` as identity when top-level `id` is absent, and refuse both placements together. Before rebuilding an older export into a new graph, move `data.id` to the top level as shown in the [upgrade procedure](../user/operations/upgrade.md#rebuild).

Records use logical type and property names. Duplicate members, unknown fields,
reserved physical columns, malformed envelopes, and noncanonical supplied entity
IDs are record faults. By default a fault refuses the batch. With `on_error=skip`,
append and merge can set aside bounded record faults. Cross-record constraints,
resource limits and storage errors still refuse the load. Overwrite requires
valid input for the whole replacement.

The HTTP handler authorizes the change and any required branch creation before
polling the body. It verifies `Content-Type`, checks the declared length before
reading and checks the actual length as chunks arrive. Both the session's
`load_source_max_bytes` and the fixed 32 MiB HTTP ceiling apply. The parser
also bounds individual lines and per-table retained data before staging rows.

### Compatibility loader

`POST /graphs/{graph_id}/load` accepts a JSON envelope whose `data` field is loader-compatible NDJSON; the engine `load_as` takes the same NDJSON directly. This parser coerces a
nullable scalar or list item of the wrong JSON type to NULL. A non-nullable
property then refuses the load. A list must be a JSON array. Both parsers
refuse a wrong-typed `Date` or `DateTime` and name the property.

The engine `ingest*` methods are deprecated parser/default shims over the same loader, with no separate fast path or durability contract. They retain the old default of forking a missing branch from `main` when no base is supplied. CLI and HTTP integrations use `load` or `/load/ndjson`, which require an explicit base to create a missing branch.

## Transaction contract

The input determines where the source byte limit applies:

| Input | Admission |
|---|---|
| `load csv` | Captures an external object under the [Blob source policy](blob.md) and `load_source_max_bytes`. The statement never forks a branch. |
| CLI JSONL file | Checks file metadata and the bytes actually read. An embedded load uses the session's source limit. A remote load uses the 32 MiB request limit before submission, and the server enforces its own limits. |
| HTTP JSON envelope | Checks the decoded `data` string's length against the session's source limit before admission. |
| Embedded `load_as` and `load_graph_batch_as` | Take a string the caller already holds. They apply their respective parsing and write limits without a source-length check. |

`omnigraph::loader::check_load_source_len` returns
`OmniError::load_source_over_budget`. The `resource_limit_origin` function in `omnigraph-core`
maps the refusal back to the setting. For a load that publishes rows:

1. Resolve the target branch and optionally fork it from an explicit base.
2. Capture one accepted catalog and branch snapshot.
3. Parse, canonicalize, coalesce, validate, and enforce referential/cardinality constraints.
4. Stage at most one exact Lance transaction per touched table.
5. Acquire the write gates, revalidate the captured authority and commit the staged work as detached table versions.
6. Publish all table pins and graph lineage in one manifest CAS.
7. Return success only after the graph commit is durable and visible.

When `load` creates a missing branch, the caller's explicit base (`from`)
selects its starting point. That fork is durable before any rows are staged,
so it can survive a later refusal or a batch with nothing accepted. A check
reads the base it would fork from and never creates the branch.
See [load checks, record rejection and reports](../user/mutations/load-check-and-report.md).

`merge` upserts by exact entity ID, `append` inserts only absent IDs, and
`overwrite` replaces each named table. Readers see every touched table at the
new graph commit together. Detached staging is unreachable before publication.
An uncertain manifest outcome requires reconciliation before resubmission.
Ordinary loads create no recovery record. See the [write protocol](writes.md#the-protocol)
and [recovery](recovery.md).

Keyed loads admit up to 8,192 retained rows per table. `write_max_bytes`
(default 32 MiB) bounds parsing estimates, retained row data and logical Blob
payloads separately. Overwrite keeps bulk-input semantics and charges removed
IDs separately when validation requires them. The [keyed-write rules](writes.md#keyed-writes)
give exact scopes, charges and scan conditions. Larger incremental imports
require multiple explicit batches with one commit per published batch.

## Blob and index behavior

External Blob references pass the graph's deny-by-default source policy. Overwrite may retain an allowed reference; keyed modes materialize selected external bytes within the same bounded preflight. See [blob.md](blob.md).

Load publishes logical data only. Declared physical indexes are derived and reconciled by `ensure_indices` or `optimize`; ingestion does not synchronously train ANN or FTS indexes.

## Why there is no MemWAL path

Per-table MemWAL acceptance cannot acknowledge a visible graph commit. Omnigraph
must still validate across tables and publish their pins together. Applications
that need durable acceptance earlier can keep an external log, submit bounded
idempotent batches from it and checkpoint offsets after graph publication.
[RFC 0018](../rfcs/0018-ingest-wal.md) and [RFC 0026](../rfcs/0026-memwal-streaming-ingest.md)
record the rejected designs.

Cluster configuration rejects `streaming` declarations. A graph created by the
experimental build must be exported with that build and rebuilt. Current loads
create no stream profile, `_mem_wal`, `_stream_tokens`, lifecycle revision or
durable acceptance receipt ahead of publication.

## Test owners

- Parser, batching, branch creation, modes, bounds, and actor attribution: in-source `crates/omnigraph/src/loader/` tests.
- Checks, bounded rejection, atomic staging and recovery: `crates/omnigraph/tests/writes.rs`, `integration/recovery.rs`, and `failpoints.rs`.
- Strict and compatibility HTTP routes: `crates/omnigraph-server/tests/integration/data_routes.rs`, auth coverage, and `integration/openapi.rs`.
- CLI reports and local/remote load behavior: `crates/omnigraph-cli/tests/integration/cli_data.rs`, `system_local.rs`, `system_remote.rs`, and `parity_matrix.rs`.
- Absence of retired durable surfaces: `crates/omnigraph/tests/integration/lifecycle.rs` (`init_creates_graph`). The `removed_streaming_declaration` diagnostic has no test.
