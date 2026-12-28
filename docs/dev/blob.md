# Blob internals

Omnigraph treats a Blob as one property cell on an existing node or edge. Lance owns the Blob-v2 physical placement; Omnigraph owns logical identity, snapshot selection, authorization, external-source admission, bounded delivery, and graph-level publication.

This page describes the implemented read, ingestion and cell-write behavior proposed by [ADR 0033](../adr/0033-blob-management.md).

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

New external references are denied by default. A configured policy permits only normalized URIs beneath declared bases. Credentials must not be persisted in URIs. Cluster serving projects only server-safe bases; `file://` may be useful to a deliberate embedded process but is never admitted by the HTTP server. The same policy authorizes the source of a `load csv` statement (`crates/omnigraph/src/loader/csv.rs`): `probe_csv_source` runs the ingress preflight through `TableStore::external_source` (`authorize`, the size probe against `load_source_max_bytes`) and keeps the probe's size, etag and version. An overwrite then reads the object by byte range from its parse partitions (`ExternalSource::read_range`, each range a conditional GET with `If-Match` on the probe's etag, refused when the object's size or tag changed); an incremental load reads it whole once (`ExternalSource::read_whole`, the complete response checked while it streams, so a replacement after the probe cannot publish an old-length prefix). The bytes are parsed and staged, and no reference to the object is stored.

A base may not overlap Omnigraph storage. Ingress reads with the process's storage principal, so a base over a graph or cluster root would let a writer copy manifest, table, or ledger bytes into a managed cell that Cedar then serves as graph data. Three checks hold the rule, each against the roots it knows: configuration capture compares every base with the storage root it knows (`external_blob_base_overlaps_storage_root`): a declared `storage:` at `cluster validate` and the selected root at plan and apply, while source-only validation with no declared root has none to compare; serve boot quarantines a graph whose applied server-safe base overlaps that root, and `Omnigraph::with_external_blob_policy` refuses a base overlapping the handle's own graph root. The comparison is by URI component in either direction, using the lexical and canonical forms of both sides (`ExternalBlobBase::ensure_disjoint_from_storage_root`). The root is classified by the storage layer's rule (`omnigraph_storage::storage_kind_for_uri`), so an absolute local path containing `://` is a local root, and a local root is made absolute by the storage adapter's own lexical fold (`omnigraph_storage::absolutize_lexically`), so `<dir>/link/../cluster` is compared at `<dir>/cluster`, where storage writes. A base whose scheme cannot name the root's storage kind (any base against an `az://` or in-memory root, an `s3://` base against a local root, a `file://` base against an S3 root) is disjoint without the root being rendered. A same-kind root that has no base-shaped form (an empty or percent-sign path component, an ancestor that fails to resolve for a reason other than absence) and a root in an unrecognized scheme fail closed as `StorageRootConflict::UncomparableRoot`, published as `external_blob_storage_root_uncomparable`; `StorageRootConflict::Overlap` is `external_blob_base_overlaps_storage_root`, and a base or policy that fails its own validation is `StorageRootConflict::InvalidPolicy`, never either code. Serve boot applies the quarantine only to a graph entry whose composite digest binds its policy; any other entry fails boot with `external_blob_policy_digest_mismatch`.

Admission is done after last-write-wins coalescing, so superseded external references cannot trigger target I/O. Equivalent normalized references are probed and read once per bounded operation where materialization is required, while every reference counts its payload length. An immutable `WriteBudget` carries the effective `write_max_bytes` for independent row-data and payload admission. URI metadata, selected reference count and per-URI length retain their fixed pre-effect limits; the user-facing values and reported resources are listed once in [Blob limits](../user/blobs.md#limits).

Storage mode determines ownership:

- full-table overwrite may retain an allowed external descriptor;
- incremental writes and row-writing merges materialize supplied external bytes into managed values. An upsert keeps an omitted reference by patching columns or refuses a row rewrite before reading external bytes. A presence mask on matched descriptors excludes explicitly replaced cells from preflight and payload reads;
- a pointer-only branch adoption keeps the existing dataset version and performs no source-object I/O.

An existing stored external reference remains classifiable even if current ingress policy would reject creating it, and exportable when it names its whole object (below). Omnigraph never deletes the referenced object.

Schema apply never materializes a Blob. Adding, renaming or dropping a property, Blob or not, is a metadata-only commit that keeps every data file (see [writes.md](writes.md#mutation-and-load)): managed payloads, null and valid-empty cells and external descriptors, ranged ones included, stay exactly as stored, and an added Blob property reads as null in every existing row. A dropped Blob property's managed bytes stay with their data files until the next `optimize`, which rewrites every fragment still holding a dropped column without reading it; `cleanup` then deletes the old data files and their sidecars once no retained version names them.

A null assigned to a nullable Blob clears the cell; `resolve_assignments` refuses a null on a non-nullable one before the update opens its table. An update omits the Blob columns it assigns from its materializing scan (`scan_with_pending_materialized_blobs`'s `omit_blob_columns`): their old cells are never taken, authorized, probed, read, or charged to the byte budget. An update that assigns no Blob and is its mutation's only write to the type may stage a column patch instead (`TableStore::scan_update_matches`, `KeyedWriteSemantics::KnownPresentColumnPatch`; see [writes.md](writes.md#column-patch-updates)): its scan reads no Blob payload, a stored external reference stays as stored, and nothing is charged for the Blob columns. It is chosen whenever a matched row's omitted Blob holds an external reference. A whole-row rewrite cannot carry the reference as stored, so the same update beside another statement on the type reads it or is refused; that shape dependence is tracked as debt in [#1274](https://github.com/ModernRelay/omnigraph/issues/1274). Otherwise, in a whole-row update, every other Blob cell of a matched row is carried, which means reading it and rewriting it as managed bytes, because the keyed writer has no external-reference option. Carrying a stored external reference therefore passes the graph's policy; a refusal on that path is `OmniError::StoredExternalBlobDenied`, naming the type, id and property, distinct from `ExternalBlobPolicy`, which refuses caller input. Merge and new-input admission keep `ExternalBlobPolicy`.

A materializing rewrite (a carried update or merge cell, the bounded rewrite stream) reads the managed cells of one batch through `TableStore::managed_blob_payloads`, one `Dataset::read_blobs` call, never one `BlobFile::read` per row. It passes managed row ids only, because given an external row Lance resolves and reads the referenced object itself; external cells go through the preflight (keyed writes). The read is streamed (`try_into_stream`, never `execute`) with an explicit `BLOB_READ_IO_BUFFER_BYTES` buffer, since Lance's default is 32 MiB times the store's I/O parallelism, and each value is checked against its descriptor length as it is consumed.

`BlobRowReader` classifies the pinned descriptors before opening either
selection. Per column it batches small managed values into that ordered
stream and requests handles for the remaining values in one `take_blobs`
call. A mixed column can need both. `ManagedFile` verifies the number,
kind and length of the returned handles. The single-cell facade uses the
same selection. Each range must return exactly the requested bytes.

Export and the change-feed baseline render large fields in schema order.
Each nonfinal input window and each of its base64 pieces ends at a multiple
of three bytes, so padding occurs only once. The awaited transport callback
limits how far ahead the next range may be read. A fingerprint feeds the
same logical payload into one incremental digest. Chunk boundaries never
enter the fingerprint.

When physical identity is inconclusive the change and merge comparator
splits one 4 MiB budget between two large values. It reads the sides in
sequence and stops at the first differing range. The page builder measures the SDK serialization
and adds the exact padded lengths of deferred base64 strings before reading
those suffixes. A first change over the byte target still goes on a page
alone. Materialized pages and entity reads still own their final strings.
Filter by operation before comparing payloads. A continuation needs no
image, though proving a further update exists may still require comparing
both values for equality. See the
[read fence](lance-fences.md#blob-batch-reads).

A whole-object surface cannot carry a ranged external descriptor: `ExternalBlobRef::whole_object_uri` returns a `RangedExternalBlob` (whose display never includes the URI) for it, and the HTTP redirect, CLI delivery and export all refuse it rather than widen it. Surfaces that are not reloaded describe it instead: `BlobRowReader` takes `RangedExternalBlobs::{Refuse, Describe}` and returns `LogicalBlobValue::RangedExternal` under `Describe`, which `describe_ranged_blob_cells` writes as `{"uri", "offset", "length"}` with a positive length (the decoder below guarantees one; a missing length there is an internal error) into the row images of `logical_row_image` (change-feed images, entity reads) and the snapshot rows of the change-feed baseline, and change-row comparison compares exactly, so a ranged row never wedges a feed cursor or refuses a baseline. The baseline shares export's table walk and line format and passes `Describe` where export passes `Refuse`: it is the exact state its consumer starts from, and a refusal there would leave the graph with no baseline. The descriptor decoder refuses an external descriptor with an offset but size 0 as a Blob integrity error: Lance reads size 0 as the object's size but keeps the position, which would read past the object's end.

### Verifying newly written sidecars

Before graph publication, the collector scans descriptor columns belonging
to each newly written data file. For each packed or dedicated sidecar it
computes the greatest referenced end offset, using Lance's path resolver
within the owning base. It compares these requirements with the store's
listing. This catches a missing file even when cleanup removed the last
entry in the directory. The oldest required sidecar must pass the same
store-clock freshness test as the parent data file. A short file fails
the range check. The verifier never opens the payload or an external URI.

The parent file check and the descriptor scan can run concurrently.
If cleanup collected the parent, its missing-file result decides the
retryable staged-object conflict even when the scan failed first. A
scan failure on a fresh parent still refuses publication as a read or
integrity error.

Scalar column patches that keep the existing Blob file skip this scan.
The verifier holds one range end per distinct sidecar of each file being
checked, and asks the scanner to read ahead one batch.

### Checking retained Managed ranges

When a retained manifest declares Managed Blobs, the collector reads its
descriptors. A reference can address an independent object or a sidecar
whose original data file is gone. Resolve the descriptor's explicit base
or inherit its data file's base before comparing paths. The collector
refuses a borrowed base because a different location owns those bytes.

Each table plan keeps the greatest required end offset per distinct
referenced object. The existing orphan listing must account for every
object and cover every required byte, including the end of the last
range in a shared file. A missing or short object stops the plan before
deletion. This check adds neither payload reads nor per-object requests.
The [Lance compatibility fence](lance-fences.md#keyed-blob-replacement)
describes which manifests require tracing and which objects can be reclaimed.

## Engine cell writes

`Session::put_blob_at_as`, `Session::put_blob_body_at_as` and
`Session::clear_blob_at_as` (`exec/blob_write.rs`) replace one cell of an
existing row. Each uses the Mutation protocol. An attempt captures a
`WriteTxn`, stages one `PendingMode::Upsert` row through `MutationStaging`
and calls `commit_staged_mutation` for validation, staging and the detached
commit. Then `publish_committed_mutation` publishes once.
`forbidden_apis.rs` registers all three methods under `MUTATION_V9`.

Lance has no single-cell Blob write (`UpdateBuilder` and `RewriteColumns` refuse Blob-v2 columns), so the row is rebuilt: the target column is the new value, and every other column comes from one `scan_with_pending_materialized_blobs` of the exact id with the target omitted, so the target's old payload is never read or charged and the other Blob cells are carried under the update rule above. The new value is a logical `{data, uri}` struct whose `LargeBinary` child adopts the caller's `Bytes` buffer without a copy. A put larger than the session's `write_max_bytes` (`WriteBudget`, captured once per operation) is refused before the write captures anything; the carried cells and the new value then share that operation's logical Blob payload allowance.

The precondition is evaluated against the attempt's base: the ETag is computed from the base table version the attempt opened, exactly as `read_blob_at` computes it. A publication that changed no row (optimize, an index build) between the attempt's capture and its gates does not send it back: the attempt is carried over it, the staged row rebased by Lance's conflict resolver, unless the rewrite replaced the row's fragment ([writes.md](writes.md#mutation-and-load)). A pre-effect `ReadSetChanged` re-prepares the whole attempt under the branch's writer gates, as for every writer, so a second attempt is not sent back by this process, within the bound of 32 (re-reading the cell, re-evaluating the precondition, re-carrying the row). A re-prepared attempt that sees a different native branch identifier or accepted schema than the first one returns `ReadSetChanged` for that member. The receipt's ETag is read from the detached version `commit_all` returned, before the manifest CAS, so nothing after publication reads storage and a later write cannot change it.

## HTTP and CLI delivery

`GET` and `HEAD /graphs/{graph_id}/blob` select one logical cell. Managed delivery supports one bounded range, strong conditional requests, and constant-memory backpressure. `HEAD` does not read payload bytes.

An external value produces a `302` redirect with the stored URI; the server never proxies or probes the target. A missing or non-Blob property, an unknown entity or null cell (one 404), an unsatisfiable range, a failed precondition and an integrity failure are distinct typed outcomes. MCP reaches Blob cells through `blobs_stat` and `blobs_clear`; it has no put.

The CLI exposes `blob get` and `blob stat` for embedded and remote graphs. `get` streams managed bytes to stdout or `--out`; `stat` returns kind, resolved-view metadata, size/ETag for managed data, or the descriptor for external data. The CLI refuses to follow external references.

`PUT` and `DELETE /graphs/{graph_id}/blob` call the engine cell writes. For raw `PUT`, ingress classifies `Content-Length` once against `AppState::blob_put_limit`. A put takes no request settings. The process `write_max_bytes` applies up to `BLOB_WRITE_MAX_BYTES`. Both ingress and operation admission reserve the declared length when present and the full limit otherwise. Invalid or oversized declarations still take a request slot. They reserve zero bytes because the handler refuses them before polling the body. The handler checks `change` and `Content-Type` (415) before reporting a length error (400 or 413). Both verbs submit through `owned_write`. For a put, `RawBodyChunks` enforces the body deadline (408) and transport framing. The engine's `Session::put_blob_body_at_as` checks policy before pulling chunks and checks length and payload budget before opening a table. `RawBodyFailure` records that the input failed before it could be published. Carry that evidence through `owned_write` with `ApiError::applied_nothing`. A body timeout can be retried. A length mismatch requires a corrected request. A disconnect after a complete upload can lose the receipt while the write continues. The current row writer needs contiguous bytes, so `BoundedBlobBody::materialize` still collects up to the put limit. `Session::put_blob_at_as` supplies a complete value and keeps its allocation. For `BlobBody::from_stream`, release each input frame before polling again. A producer may need its only buffer back even to check for EOF.

`omnigraph_api_types::parse_blob_if_match` turns `If-Match` field lines into a `BlobPrecondition` (`*` alone, or the strong tags of a list; weak tags dropped; malformed fields refused), and `blob_write_output` maps the engine outcome to the receipt; the CLI shares both. `BlobWritePreconditionFailed` maps to 412 with `ErrorCode::PreconditionFailed`, the `blob_precondition_failure` detail and an `ETag` header, never the graph-commit `precondition_failure`.

`blob put` and `blob clear` (`crates/omnigraph-cli`) parse `--if-match` and check the put size before dispatch. The [CLI input rules](../user/blobs.md) describe which sources are captured and which are streamed. That bound is the put limit's fixed cap (`BLOB_WRITE_MAX_BYTES`), which a served caller can rely on without seeing the server's `write_max_bytes`; a direct-target put is then bounded by the process `write_max_bytes` in the engine, itself capped by the same constant for puts. The embedded arm calls the engine writes and renders a precondition failure through `engine_error_output`, the body a server answers; the served arm sends the raw `If-Match` value and the bytes once, with no retry. A served 412 whose only detail is `blob_precondition_failure` is a verified request precondition, so a single-request command exits 4, as for a graph-commit precondition; the embedded arm exits 4 too, because the engine's refusal precedes any effect.

### Change images

Keep `read:5`, `read:6`, `read:7` and `read:12` for Sync. A page can
contain two complete images of a managed value. Select once on the
accepted cut with `prepare_commit_changes`, `prepare_diff_page` or
`prepare_change_feed`. Selection compares equal-length values exactly
when their physical identities differ. A block holds the read protection
needed by its remaining images. Polling reacquires capture for the
next pair of pins before releasing its prior snapshot.

Use `write_to` with a `ChangeBlockSink` for bounded delivery. Only a
successful writer receives the next position. The collecting APIs
still allocate complete results. The optional `collect_with_limit` checks
the sum of the original packing charges for all blocks before fetching
deferred images. A solo change can exceed its packing target and still
face the collection limit. The JSON writers in `change_json.rs`
preserve field order, including the distinct query and HTTP diff
representations. A deferred response shares the export transport's
process reservation. If the wait times out, `ExportTransport::reserve`
returns `too_many_requests` before headers. The same request can
succeed when another stream releases its reservation. After headers,
a producer error interrupts the body.
Disconnect drops the writer. A held chunk owns its credit until drop.

The CLI's `output/change_page.rs` reads small pages in memory.
For a page above the response threshold, check the page before printing.
Open the temporary file only after the first nonempty encoded suffix
passes the spool budget check. The threshold
applies to the whole page. Several small fields can cross it together.
Seeking to restore an ordinary field flushes the buffered writes. The receiver checks `ChangePageLimits::max_spool_bytes` across
both images. Only the row limit travels with the request. The disk
budget defaults to `DEFAULT_SPOOL_BYTES` and is independent of
`MANAGED_JSON_BYTES`. A valid large ordinary value can still exceed
the latter. General query and MCP results retain their own limits.

## Maintenance and export

Export emits managed values as base64 and whole-object external values as URI descriptors; a ranged external descriptor is refused, because a bare URI reloads as the whole object; change-feed images, the change-feed baseline and entity reads describe it as `{uri, offset, length}`. The streaming writer retains the ordinary fields of a row, one bounded stream buffer per populated small-value column and one large input range plus encoding scratch. The `export_jsonl` convenience method collects the complete output.

`optimize` compacts Blob-bearing tables. The pinned Lance release must pass the substrate guard proving null, empty, non-empty, neighboring payloads, stable row IDs, and range reads survive fragment compaction. Lance materializes every managed payload of a compaction scanner batch, so `stage_compaction` executes the plan's tasks itself and derives each task's batch size from a descriptor-only scan of that task's fragments: the largest row's managed Blob bytes, summed over its Blob columns (external descriptors are carried unread and count nothing), so one batch materializes at most `COMPACTION_BLOB_BATCH_BYTES` of managed payload. A row over 16 MiB puts its whole task on one-row batches, and a row over the budget is materialized whole. Every task of a Blob table gets the derived size explicitly (1 to 8192 rows, or a caller's smaller one), so it takes precedence over `LANCE_DEFAULT_BATCH_SIZE`, including when the variable is smaller. All tasks are sized before any executes, so when a fragment being compacted holds a descriptor the decoder refuses, sizing can refuse the compaction with a Blob integrity error before that table is rewritten, and nothing is committed; a table with nothing to compact is not scanned. This bounds payload per batch, not heap: Lance's writer copies inline payloads into its prepared arrays while the batch is held; see the compaction fence in [lance-fences.md](lance-fences.md#compaction-of-blob-tables). Each managed `BlobReader` clone keeps the captured table versions alive through cleanup in this process, including after the original `BlobRead` drops. Stop readers in other processes before cleanup.


## Test owners

- Shared response capacity and replay from the same cursor: `crates/omnigraph-server/tests/multi_graph.rs::served_export_process_queue_budget_refuses_then_releases`.
- Engine logical reads and ingestion: `crates/omnigraph/tests/integration/end_to_end.rs`, `integration/branching.rs`, and in-source Blob/table-store tests.
- Engine cell writes: `integration/end_to_end.rs::blob_put_and_clear_replace_one_cell_by_exact_id` (node and edge, preconditions, the receipt), `writes.rs` (`blob_put_*` and `blob_write_*`: the inclusive bound, carried siblings, a denied carried reference), `policy_engine_chassis.rs`, the `BlobPut` and `BlobClear` writers of `detached_commit_matrix.rs`, and `failpoints.rs` (a competing write re-evaluates the precondition and re-carries the row, a schema or branch change refuses the retry, a lost acknowledgement publishes once, a write after publication leaves the receipt unchanged).
- `integration/export.rs` covers ordered selection, mixed small and large fields, null siblings, base64 boundaries and a rejected first chunk. `integration/changes.rs` covers exact comparison, range reads, complete images and the serialized byte boundary. `forbidden_apis.rs::lance_batched_blob_read_call_counts_are_pinned` guards the two selections.
- Base and storage-root disjointness: in-source `blob.rs` tests (root forms and S3/local overlap), `integration/end_to_end.rs::external_blob_policy_refuses_base_overlapping_graph_root`, and the `omnigraph-cluster` tests `external_blob_config_rejects_bases_overlapping_storage_root`, `direct_source_operations_use_selected_root_and_same_id_never_reexecutes` (plan and apply refuse an overlapping base over existing state), the server's `boot_quarantines_overlapping_external_blob_base_and_strict_boot_refuses`, `external_blob_config_reports_uncomparable_storage_root_under_its_own_code`, `serving_quarantines_applied_policies_overlapping_storage_root` (the classifier), `serving_snapshot_quarantines_graph_whose_applied_base_overlaps_storage_root` (the snapshot reader: quarantine with a healthy sibling, refusal when none is left, ledger unchanged), and `serving_snapshot_refuses_overlapping_policy_its_digest_does_not_bind`.
- Lance compatibility: `crates/omnigraph/tests/lance_surface_guards.rs`.
- Cluster policy persistence and serving projection: `omnigraph-cluster` in-source tests.
- HTTP transport: `crates/omnigraph-server/tests/integration/data_routes.rs`, `integration/auth_policy.rs`, and `integration/openapi.rs`. The writes: `data_routes.rs::blob_put_and_delete_return_exact_receipts_and_blob_preconditions`, `blob_put_raw_body_bounds_media_type_length_and_deadline`, `blob_put_streams_chunks_and_publishes_nothing_on_a_failed_body`, the Blob doors of `disconnected_writes_keep_admission_until_the_original_operation_finishes`, the `change` cases of `auth_policy.rs::policy_blocks_change_on_protected_main_but_allows_unprotected_branch`, and the `If-Match` parser's tests in `omnigraph-api-types`.
- CLI and embedded/remote parity: `crates/omnigraph-cli/tests/integration/cli_data.rs` and `integration/parity_matrix.rs` (`parity_blob_put_and_clear_share_receipts_and_refusals` for the writes); `integration/system_remote.rs::remote_blob_write_delivery_loss_never_replays_committed_effect` owns lost delivery of a put or clear through the fault proxy.

The user contract and examples live in [Blob values](../user/blobs.md).
