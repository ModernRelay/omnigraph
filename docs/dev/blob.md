# Blob internals

Omnigraph treats a Blob as one property cell on an existing node or edge. Lance owns the Blob-v2 physical placement; Omnigraph owns logical identity, snapshot selection, authorization, external-source admission, bounded delivery, and graph-level publication.

This page describes the implemented read, ingestion and cell-write behavior proposed by [RFC 0033](../rfcs/0033-blob-management.md).

## Logical states

A Blob cell is exactly one of:

- **null** — no value;
- **managed** — bytes owned by the selected Lance dataset version;
- **external** — a persisted descriptor for caller-owned bytes at an absolute URI.

A valid zero-byte managed value is not null. Null detection uses Arrow validity, never descriptor-field heuristics. Managed placement—inline, packed, or dedicated—is derived Lance state and is not exposed as a product contract.

Blob properties cannot be keys, unique values, query projections, filters, ordering keys, or aggregate inputs. `.gq` rejects projection rather than substituting a plausible null.

## Engine read facade

The public engine entry point is:

```rust
read_blob_at(ReadTarget, BlobCell)
```

`BlobCell` carries entity kind, current type name, entity ID, and current property name. It supports nodes and edges symmetrically. The engine resolves the selector through one coherently captured catalog and snapshot, then carries stable table/incarnation and property identity internally.

A returned managed reader is pinned to the selected immutable dataset version. It never follows the branch after opening and remains `Send + Sync`. Each `read_range(start..end)` is half-open and limited to `BLOB_READ_RANGE_MAX_BYTES`; callers stream larger values with repeated bounded reads. There is no public unbounded `read_all` or Lance `BlobFile` escape.

Managed metadata includes a strong ETag bound to the exact logical cell and immutable opened version. Null has no payload or ETag. External classification returns the stored descriptor without opening the target object.

### Historical identity fences

The current accepted catalog resolves selector aliases even when the target is historical. A type rename can therefore reach older table history through stable table identity. The old type alias is not retained.

Property aliases are not bridged across historical physical field names. A target before a property rename fails rather than reading a similarly placed field. Upgraded tables whose older schema lacks the persisted stable-property marker also fail closed for those older versions.

Named-branch reads require evidence for the selected native branch incarnation. The exact current branch head is readable; an older named-branch snapshot without a persisted incarnation witness is rejected to prevent delete/recreate ABA retargeting.

These are compatibility limits, not lookup fallbacks. A Blob reader must never silently select a different lifetime.

## Write-path admission

Bulk load and mutation inputs use these values:

- `null` for a null cell;
- `base64:<payload>` for managed bytes;
- another string for an external URI request.

New external references are denied by default. A configured policy permits only normalized URIs beneath declared bases. Credentials must not be persisted in URIs. Cluster serving projects only server-safe bases; `file://` may be useful to a deliberate embedded process but is never admitted by the HTTP server. The same policy authorizes the source of a `load csv` statement (`crates/omnigraph/src/loader/csv.rs`): `probe_csv_source` runs the ingress preflight through `TableStore::external_source` (`authorize`, the size probe against `load_source_max_bytes`) and keeps the probe's size, etag and version. An overwrite then reads the object by byte range from its parse partitions (`ExternalSource::read_range`, each range a conditional GET with `If-Match` on the probe's etag, refused when the object's size or tag changed); an `insert`, `upsert` or `replace` reads it whole once (`ExternalSource::read_whole`, the complete response checked while it streams, so a replacement after the probe cannot publish an old-length prefix). The bytes are parsed and staged, and no reference to the object is stored.

A base may not overlap Omnigraph storage. Ingress reads with the process's storage principal, so a base over a graph or cluster root would let a writer copy manifest, table, or ledger bytes into a managed cell that Cedar then serves as graph data. Three checks hold the rule, each against the roots it knows: configuration capture compares every base with the storage root it knows (`external_blob_base_overlaps_storage_root`): a declared `storage:` at `cluster validate` and the selected root at plan and apply, while source-only validation with no declared root has none to compare; serve boot quarantines a graph whose applied server-safe base overlaps that root, and `Omnigraph::with_external_blob_policy` refuses a base overlapping the handle's own graph root. The comparison is by URI component in either direction, using the lexical and canonical forms of both sides (`ExternalBlobBase::ensure_disjoint_from_storage_root`). The root is classified by the storage layer's rule (`omnigraph_storage::storage_kind_for_uri`), so an absolute local path containing `://` is a local root, and a local root is made absolute by the storage adapter's own lexical fold (`omnigraph_storage::absolutize_lexically`), so `<dir>/link/../cluster` is compared at `<dir>/cluster`, where storage writes. A base whose scheme cannot name the root's storage kind (any base against an `az://` or in-memory root, an `s3://` base against a local root, a `file://` base against an S3 root) is disjoint without the root being rendered. A same-kind root that has no base-shaped form (an empty or percent-sign path component, an ancestor that fails to resolve for a reason other than absence) and a root in an unrecognized scheme fail closed as `StorageRootConflict::UncomparableRoot`, published as `external_blob_storage_root_uncomparable`; `StorageRootConflict::Overlap` is `external_blob_base_overlaps_storage_root`, and a base or policy that fails its own validation is `StorageRootConflict::InvalidPolicy`, never either code. Serve boot applies the quarantine only to a graph entry whose composite digest binds its policy; any other entry fails boot with `external_blob_policy_digest_mismatch`.

Admission is done after last-write-wins coalescing, so superseded external references cannot trigger target I/O. Equivalent normalized references are probed and read once per bounded operation where materialization is required, while every reference counts its payload length. An immutable `WriteBudget` carries the effective `write_max_bytes` for independent row-data and payload admission. URI metadata, selected reference count and per-URI length retain their fixed pre-effect limits; the user-facing values and reported resources are listed once in [Blob limits](../user/blobs.md#limits).

Storage mode determines ownership:

- full-table overwrite may retain an allowed external descriptor;
- incremental writes and row-writing merges materialize supplied external bytes into managed values. An upsert keeps an omitted reference by patching columns or refuses a row rewrite before reading external bytes. A presence mask on matched descriptors excludes explicitly replaced cells from preflight and payload reads;
- a pointer-only branch adoption keeps the existing dataset version and performs no source-object I/O.

An existing stored external reference remains classifiable even if current ingress policy would reject creating it, and exportable when it names its whole object (below). Omnigraph never deletes the referenced object.

Schema apply never materializes a Blob. Adding, renaming or dropping a property, Blob or not, is a metadata-only commit that keeps every data file (see [writes.md](writes.md#mutation-and-load)): managed payloads, null and valid-empty cells and external descriptors, ranged ones included, stay exactly as stored, and an added Blob property reads as null in every existing row. A dropped Blob property's managed bytes stay with their data files until the next `optimize`, which rewrites every fragment still holding a dropped column without reading it; `cleanup` then deletes the old data files and their sidecars once no retained version names them.

A null assigned to a nullable Blob clears the cell; `resolve_assignments` refuses a null on a non-nullable one before the update opens its table. An update omits the Blob columns it assigns from its materializing scan (`scan_with_pending_materialized_blobs`'s `omit_blob_columns`): their old cells are never taken, authorized, probed, read, or charged to the byte budget. An update that assigns no Blob and is its mutation's only write to the type may stage a column patch instead (`TableStore::scan_update_matches`, `KeyedWriteSemantics::KnownPresentColumnPatch`; see [writes.md](writes.md#column-patch-updates)): its scan reads no Blob payload, a stored external reference stays as stored, and nothing is charged for the Blob columns. It is chosen whenever a matched row's omitted Blob holds an external reference. A whole-row rewrite cannot carry the reference as stored, so the same update beside another statement on the type reads it or is refused; that shape dependence is tracked as debt in [#1274](https://github.com/ModernRelay/omnigraph/issues/1274). Otherwise, in a whole-row update, every other Blob cell of a matched row is carried, which means reading it and rewriting it as managed bytes, because the keyed writer has no external-reference option. Carrying a stored external reference therefore passes the graph's policy; a refusal on that path is `OmniError::StoredExternalBlobDenied`, naming the type, id and property, distinct from `ExternalBlobPolicy`, which refuses caller input. Merge and new-input admission keep `ExternalBlobPolicy`.

A materializing rewrite (a carried update or merge cell, the bounded rewrite stream) reads the managed cells of one batch through `TableStore::managed_blob_payloads`, one `Dataset::read_blobs` call, never one `BlobFile::read` per row. It passes managed row ids only, because given an external row Lance resolves and reads the referenced object itself; external cells go through the preflight (keyed writes). The read is streamed (`try_into_stream`, never `execute`) with an explicit `BLOB_READ_IO_BUFFER_BYTES` buffer, since Lance's default is 32 MiB times the store's I/O parallelism, and each value is checked against its descriptor length as it is consumed. Export and the change-feed baseline read the same way through `BlobRowReader`: it classifies every Blob cell of a batch from its descriptor first, then opens one such read per Blob column holding a managed cell and takes its values row by row as the rows render, so one row's values and one I/O buffer per column are resident, never the batch's payloads. Change-feed images, the change comparator's payload tie-break and entity reads use a one-row reader: the change feed admits one change at a time against its page budget, and its continuation sentinel reads no payload. Only the single-cell read facade keeps `take_blobs`, for bounded ranges of one stable row id.

A whole-object surface cannot carry a ranged external descriptor: `ExternalBlobRef::whole_object_uri` returns a `RangedExternalBlob` (whose display never includes the URI) for it, and the HTTP redirect, CLI delivery and export all refuse it rather than widen it. Surfaces that are not reloaded describe it instead: `BlobRowReader` takes `RangedExternalBlobs::{Refuse, Describe}` and returns `LogicalBlobValue::RangedExternal` under `Describe`, which `describe_ranged_blob_cells` writes as `{"uri", "offset", "length"}` with a positive length (the decoder below guarantees one; a missing length there is an internal error) into the row images of `logical_row_image` (change-feed images, entity reads) and the snapshot rows of the change-feed baseline, and change-row comparison compares exactly, so a ranged row never wedges a feed cursor or refuses a baseline. The baseline shares export's table walk and line format and passes `Describe` where export passes `Refuse`: it is the exact state its consumer starts from, and a refusal there would leave the graph with no baseline. The descriptor decoder refuses an external descriptor with an offset but size 0 as a Blob integrity error: Lance reads size 0 as the object's size but keeps the position, which would read past the object's end.

## Copying a Blob from a row

A mutation assignment that reads a Blob from its group's row
(`update $t set { content: $f.content }`, the same in `insert`, `upsert` and
`replace`, and under `if` and `coalesce`) is the one place the type checker
reads a Blob as a value (`T24` everywhere else, a `let` and `is null`
included). The write shaper lowers the value to the cells it copies
(`shape::write::BlobValue`): each Blob leaf `$v.p` becomes the selection
read's column holding `$v`'s identity, plus the edge type column where the
binding matches several edge types, and each `if` condition a Bool column.
`exec/blob_copy.rs` then reads, per selection batch, the cells the batch's
rows name at the write's snapshot: one filtered scan per source table and
property (`id` in the batch's ids, projecting the id and the descriptor, with
stable row ids) classifies every cell from its descriptor; the value's `if`
and `coalesce` choose a cell per row (a null cell is a null value); the
chosen managed lengths are charged to the write budget
(`decoded blob input bytes per operation`, across the statement's batches)
before any payload is read; and each source column's chosen managed cells are
read in one `TableStore::managed_blob_payloads` call. A cell no row chooses is
neither charged nor read. The value is returned in the input spelling above
(`base64:` bytes, an external whole-object URI, null), so the target cell is
admitted and built exactly as a parameter's value is: an external URI passes
`ExternalBlobPolicy`, and the keyed write materializes its object. A ranged
external source is refused (`ManifestErrorKind::BadRequest`, the
`RangedExternalBlob` display, no URI), since its whole-object spelling would
widen it. An `update` omits a Blob a row value assigns from its scan, as it
omits a constant's, and never stages a column patch for it. `E4` names two
different Blob values for one entity without showing either.

## Engine cell writes

`Session::put_blob_at_as` and `Session::clear_blob_at_as` (`exec/blob_write.rs`) replace one cell of an existing row. They are Mutation-protocol writes, not a writer kind of their own: an attempt captures a `WriteTxn`, stages one `PendingMode::Upsert` row through `MutationStaging`, and runs the Mutation tail, `commit_staged_mutation` (validation, staging, `commit_all`'s detached commit) then `publish_committed_mutation` (the protocol's one publisher call). `forbidden_apis.rs` registers the file under `MUTATION_V9`.

Lance has no single-cell Blob write (`UpdateBuilder` and `RewriteColumns` refuse Blob-v2 columns), so the row is rebuilt: the target column is the new value, and every other column comes from one `scan_with_pending_materialized_blobs` of the exact id with the target omitted, so the target's old payload is never read or charged and the other Blob cells are carried under the update rule above. The new value is a logical `{data, uri}` struct whose `LargeBinary` child adopts the caller's `Bytes` buffer without a copy. A put larger than the session's `write_max_bytes` (`WriteBudget`, captured once per operation) is refused before the write captures anything; the carried cells and the new value then share that operation's logical Blob payload allowance.

The precondition is evaluated against the attempt's base: the ETag is computed from the base table version the attempt opened, exactly as `read_blob_at` computes it. A publication that changed no row (optimize, an index build) between the attempt's capture and its gates does not send it back: the attempt is carried over it, the staged row rebased by Lance's conflict resolver, unless the rewrite replaced the row's fragment ([writes.md](writes.md#mutation-and-load)). A pre-effect `ReadSetChanged` re-prepares the whole attempt under the branch's writer gates, as for every writer, so a second attempt is not sent back by this process, within the bound of 32 (re-reading the cell, re-evaluating the precondition, re-carrying the row). A re-prepared attempt that sees a different native branch identifier or accepted schema than the first one returns `ReadSetChanged` for that member. The receipt's ETag is read from the detached version `commit_all` returned, before the manifest CAS, so nothing after publication reads storage and a later write cannot change it.

## HTTP and CLI delivery

`GET` and `HEAD /graphs/{graph_id}/blob` select one logical cell. Managed delivery supports one bounded range, strong conditional requests, and constant-memory backpressure. `HEAD` does not read payload bytes.

An external value produces a `302` redirect with the stored URI; the server never proxies or probes the target. A missing or non-Blob property, an unknown entity or null cell (one 404), an unsatisfiable range, a failed precondition and an integrity failure are distinct typed outcomes. MCP reaches Blob cells through `blobs_stat` and `blobs_clear`; it has no put.

The CLI exposes `blob get` and `blob stat` for embedded and remote graphs. `get` streams managed bytes to stdout or `--out`; `stat` returns kind, resolved-view metadata, size/ETag for managed data, or the descriptor for external data. The CLI refuses to follow external references.

`PUT` and `DELETE /graphs/{graph_id}/blob` call the engine cell writes. `PUT` is a raw ingress route like `/load/ndjson`: the ingress middleware reserves the put limit (`AppState::blob_put_limit`: the process `write_max_bytes`, at most the engine's `BLOB_WRITE_MAX_BYTES`, known before the body because a put takes no request settings) without collecting the body, and the handler authorizes `change` on the branch, checks `Content-Type` (415) and a declared `Content-Length` against that limit (413) before it polls a byte, then collects the body under the shared body deadline (408) into one buffer sized from that length, which the engine's value column adopts. The ingress reservation shrinks to the received size. Both verbs admit the actor's workload and submit the engine call through `owned_write`, so a disconnect after admission loses only the response. `omnigraph_api_types::parse_blob_if_match` turns `If-Match` field lines into a `BlobPrecondition` (`*` alone, or the strong tags of a list; weak tags dropped; malformed fields refused), and `blob_write_output` maps the engine outcome to the receipt; the CLI shares both. `BlobWritePreconditionFailed` maps to 412 with `ErrorCode::PreconditionFailed`, the `blob_precondition_failure` detail and an `ETag` header, never the graph-commit `precondition_failure`.

`blob put` and `blob clear` (`crates/omnigraph-cli`) parse `--if-match` and read `put`'s file or stdin, refusing more than `BLOB_WRITE_MAX_BYTES` without reading past one more byte, before credential acquisition or backend dispatch, so neither arm starts on bad input. That bound is the put limit's fixed cap (`BLOB_WRITE_MAX_BYTES`), which a served caller can rely on without seeing the server's `write_max_bytes`; a direct-target put is then bounded by the process `write_max_bytes` in the engine, itself capped by the same constant for puts. The embedded arm calls the engine writes and renders a precondition failure through `engine_error_output`, the body a server answers; the served arm sends the raw `If-Match` value and the bytes once, with no retry. A served 412 whose only detail is `blob_precondition_failure` is a verified request precondition, so a single-request command exits 4, as for a graph-commit precondition; the embedded arm exits 4 too, because the engine's refusal precedes any effect.

## Maintenance and export

Export emits managed values as base64 and whole-object external values as URI descriptors; a ranged external descriptor is refused, because a bare URI reloads as the whole object; change-feed images, the change-feed baseline and entity reads describe it as `{uri, offset, length}`. Its scratch space is one row's values and encoded line plus one bounded Blob read buffer per Blob column (above).

`optimize` compacts Blob-bearing tables. The pinned Lance release must pass the substrate guard proving null, empty, non-empty, neighboring payloads, stable row IDs, and range reads survive fragment compaction. Lance materializes every managed payload of a compaction scanner batch, so `stage_compaction` executes the plan's tasks itself and derives each task's batch size from a descriptor-only scan of that task's fragments: the largest row's managed Blob bytes, summed over its Blob columns (external descriptors are carried unread and count nothing), so one batch materializes at most `COMPACTION_BLOB_BATCH_BYTES` of managed payload. A row over 16 MiB puts its whole task on one-row batches, and a row over the budget is materialized whole. Every task of a Blob table gets the derived size explicitly (1 to 8192 rows, or a caller's smaller one), so it takes precedence over `LANCE_DEFAULT_BATCH_SIZE`, including when the variable is smaller. All tasks are sized before any executes, so when a fragment being compacted holds a descriptor the decoder refuses, sizing can refuse the compaction with a Blob integrity error before that table is rewritten, and nothing is committed; a table with nothing to compact is not scanned. This bounds payload per batch, not heap: Lance's writer copies inline payloads into its prepared arrays while the batch is held; see the compaction fence in [lance-fences.md](lance-fences.md#compaction-of-blob-tables). `cleanup` can reclaim old managed bytes with their dataset versions; callers must quiesce long-lived readers before destructive GC.

`omnigraph upgrade` reads no Blob descriptor and contacts no Blob store. Its supported legacy conversion validates the source's commit history without rewriting table rows; the stamp-only route for already served formats changes metadata only. The [storage upgrade support matrix](versioning.md#storage-upgrade-support-matrix) owns the supported sources and target. When a graph requires an [export/load rebuild](versioning.md#rebuild), the export rule above governs its external descriptors.

## Test owners

- Engine logical reads and ingestion: `crates/omnigraph/tests/integration/end_to_end.rs`, `integration/branching.rs`, and in-source Blob/table-store tests.
- Copying a Blob from a row: `writes.rs::blob_read_from_a_row_copies_the_cell_its_row_selects` (managed, external, null and several rows read back with `read_blob_at`, one batched read, the budget before any read, `E4`, a ranged source), the GQT case `blob_read_from_a_row_in_an_assignment.gqt`, the lowering table in `omnigraph-compiler` `query::check::tests::lowering`, and the DST golden rows `UpdateCopyBlob1M` and `ReplaceCopy4Blob1M`.
- Engine cell writes: `integration/end_to_end.rs::blob_put_and_clear_replace_one_cell_by_exact_id` (node and edge, preconditions, the receipt), `writes.rs` (`blob_put_*` and `blob_write_*`: the inclusive bound, carried siblings, a denied carried reference), `policy_engine_chassis.rs`, the `BlobPut` and `BlobClear` writers of `detached_commit_matrix.rs`, and `failpoints.rs` (a competing write re-evaluates the precondition and re-carries the row, a schema or branch change refuses the retry, a lost acknowledgement publishes once, a write after publication leaves the receipt unchanged).
- Export and change-feed Blob reads: `integration/export.rs::export_reads_each_batch_of_managed_blobs_in_one_read_per_column` (one batched read per Blob column per batch, request order, the baseline's shared walk), `integration/changes.rs::change_feed_detects_same_length_blob_only_update` (one read per managed cell an image or the tie-break needs), `integration/end_to_end.rs::blob_read_returns_bytes` (export and an edge entity read return the read facade's bytes across fragments), and the call-site pin `forbidden_apis.rs::lance_batched_blob_read_call_counts_are_pinned`.
- Base and storage-root disjointness: in-source `blob.rs` tests (root forms and S3/local overlap), `integration/end_to_end.rs::external_blob_policy_refuses_base_overlapping_graph_root`, and the `omnigraph-cluster` tests `external_blob_config_rejects_bases_overlapping_storage_root`, `direct_source_operations_use_selected_root_and_same_id_never_reexecutes` (plan and apply refuse an overlapping base over existing state), the server's `boot_quarantines_overlapping_external_blob_base_and_strict_boot_refuses`, `external_blob_config_reports_uncomparable_storage_root_under_its_own_code`, `serving_quarantines_applied_policies_overlapping_storage_root` (the classifier), `serving_snapshot_quarantines_graph_whose_applied_base_overlaps_storage_root` (the snapshot reader: quarantine with a healthy sibling, refusal when none is left, ledger unchanged), and `serving_snapshot_refuses_overlapping_policy_its_digest_does_not_bind`.
- Lance compatibility: `crates/omnigraph/tests/lance_surface_guards.rs`.
- Cluster policy persistence and serving projection: `omnigraph-cluster` in-source tests.
- HTTP transport: `crates/omnigraph-server/tests/integration/data_routes.rs`, `integration/auth_policy.rs`, and `integration/openapi.rs`. The writes: `data_routes.rs::blob_put_and_delete_return_exact_receipts_and_blob_preconditions`, `blob_put_raw_body_bounds_media_type_length_and_deadline`, the Blob doors of `disconnected_writes_keep_admission_until_the_original_operation_finishes`, the `change` cases of `auth_policy.rs::policy_blocks_change_on_protected_main_but_allows_unprotected_branch`, and the `If-Match` parser's tests in `omnigraph-api-types`.
- CLI and embedded/remote parity: `crates/omnigraph-cli/tests/integration/cli_data.rs` and `integration/parity_matrix.rs` (`parity_blob_put_and_clear_share_receipts_and_refusals` for the writes); `integration/system_remote.rs::remote_blob_write_delivery_loss_never_replays_committed_effect` owns lost delivery of a put or clear through the fault proxy.

The user contract and examples live in [Blob values](../user/blobs.md).
