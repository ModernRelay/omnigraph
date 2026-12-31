# Lance compatibility fences

**Audience:** engine and storage contributors changing a Lance-shaped behavior
**Authority:** Omnigraph's current deltas over stock Lance 15.0.0; the required
upstream reading is in [lance.md](lance.md)

Each fence names a Lance behavior that Omnigraph depends on, works around or
forbids, and the tests that pin it. A fence that ends with a "Drop … at the
bump" sentence is a workaround: remove it, and replace its negative guard,
when the named upstream change ships. This page holds current fences only.
Rationale and bump evidence belong in the owning RFC or release note.

## Format, keys and row identity

### File format

Every production write explicitly selects stable V2_2. Experimental V2_3,
spilled row lineage and stable-row-ID fragment-reuse indexes are not enabled as
graph capabilities.

**Owners:** `integration/lifecycle.rs`, write-site source guards

### Graph keys

Node and edge tables carry the exact non-null `__id` unenforced primary key.
Edge endpoints use `__src` and `__dst`. Strict insert/upsert uses the sealed
filter-bearing adapter; raw keyed Append is forbidden. Both of Lance 15's
merge routes, the full-table join and the indexed probe, record the
inserted-key Bloom filter (lance-format/lance#10606), so route choice is a
cost decision. The filter is a fixed 16 KiB split-block Bloom filter sized for
8,192 keys: it has no false negatives at any batch size, but above that size
its false-positive rate rises and concurrent writers to one table conflict
without sharing a key. That conflict is retryable and never a missed one, and
is why the 8,192-row keyed bound stays at the engine's retained-memory and
probe bounds rather than at the filter.

**Owners:** `lance_surface_guards.rs`
(`indexed_route_concurrent_same_key_insert_conflicts`,
`inserted_key_filter_has_no_false_negatives_above_its_sizing_point`),
staged-table tests, `forbidden_apis.rs`

### Stable row IDs

Graph tables use stable row IDs; delete/update/index maintenance must retain
their mapping. Overwrite allocates fresh IDs and restore retains the allocation
high-water marks. Staged-view IDs are provisional, not committed identity.

**Owners:** `lance_surface_guards.rs`, staged-table tests, `writes.rs`

### Row version stamps

Every graph-table write keeps a fragment's `_rowid` and
`_row_last_updated_at_version` sequences inline in the manifest
(`RowIdMeta::Inline`, `RowDatasetVersionMeta::Inline`; Lance 13 writes them to a
file only under its spill configuration, which no graph write sets), one entry
per physical row, the deletion vector masking the deleted ones. A merge_insert
update keeps the row's `_rowid` and stamps it with the read manifest's version
plus one, assigned before the detached commit receives its random version, so
two sibling first commits over one parent stamp a row they both update with the
same value; a deletion-only commit restamps nothing; compaction carries every
live row's id and stamp into the rewritten fragments. Change discovery across a
window with no adjacent transaction
(`changes::candidate_scan::row_identity_plan`, the `change_lineage` setting)
pairs the live rows of two pinned versions by `_rowid` and reads only the pairs
whose stamps differ, and only where the `from` side is on the `to` side's
first-parent chain with no merge commit after it, since a merge can take the
merged branch's pin, whose history never read the target's; a fragment whose
sequences are absent, spilled or short takes the exact merge. Drop the ancestry
restriction at the bump whose stamp is the commit's own version.

**Owners:**
`lance_surface_guards.rs::row_identity_discovery_stamps_row_ids_and_rewrites_lance_13`,
`integration/changes_cost.rs`
(`graph_diff_over_several_commits_reads_data_flat_in_table_extent`,
`graph_diff_across_a_compaction_reads_data_flat_in_table_extent`,
`graph_diff_of_diverged_heads_takes_the_exact_merge`),
`cases/issue_969_graph_diff_wider_windows.gqt`,
`cases/graph_diff_across_a_fast_forward.gqt`,
`cases/branch_review_across_a_fast_forward_on_the_source.gqt`,
`integration/changes.rs::commit_changes_feed_and_diff_across_a_fast_forward_report_the_source_rows`

### Keyed write merge-insert plan

Keyed writes (`TableStore::stage_keyed_write`) invoke Lance's `MergeInsertJob`
with materialized batches through `execute_uncommitted_batches`, never a
one-shot stream (`forbidden_apis.rs` pins the call). Lance wraps batches in a
`MemTable` with exact statistics, which reach DataFusion's join selection under
dedupe `Fail`, so a write smaller than the table is the hash join's collected
build side and the table is probed (`CollectLeft`). Memory for the join scales
with the write size rather than the table size, avoiding unbounded target table
buffering (invariant 11). A write past DataFusion's 1 MiB collect threshold
(a keyed write chunk may hold up to 32 MiB of vectors or text) is partitioned,
and the build side follows `should_swap_join_order`, which compares row counts
because Lance reports no byte size for the table, so the write must still build
(`Partitioned Left`).

**Owners:**
`lance_surface_guards.rs::keyed_write_batch_source_is_the_merge_join_build_side_issue_1379`,
`table_store.rs`, `forbidden_apis.rs`

## Search and filters

### KNN result order

Lance 15 preserves rank through parallel V2 row-stream payload hydration.
Its scanner merges those streams in distance order before returning them. Graph writers
select V2_2.

Lance's top-k, flat or indexed, keeps whichever rows it meets first at the
`k`-th distance, so a tie at a window's last place would follow fragment order.
A `nearest` scan fetches one row past its window, widens the fetch while the
farthest row still ties the last place, and resolves the tie itself
(`engine/scan.rs`, `wider_fetch_for_a_boundary_tie` and `nearest_window`).

**Owners:** `lance_surface_guards.rs::flat_knn_v2_late_payload_preserves_order`,
`search.rs::nearest_large_k_preserves_global_order_through_payload_hydration`,
`cases/nearest_boundary_tie_follows_the_query_order.gqt`

### KNN probe budget

An uncapped `nearest` scan sets `search_effort(1.0)`, which puts every partition
of each delta in Lance 15's initial probe. Leaving `maximum_nprobes` unset does
not: the initial probe is then an adaptive share of the partitions, and Lance
stops there once it fills `k`, so a full page can miss nearer rows. An uncapped
index scan whose counters do not show every partition searched is rerun flat.

A capped `nearest` scan sets `maximum_nprobes` per index delta and widens it from
Lance's execution summary (`partitions_searched` / `partitions_ranked`, read
through `scan_stats_callback`). Lance 15 can cover a small IVF index in its
initial probe. If a later probe would be needed and the prefilter admits fewer
than `k` rows, Lance can return the remaining admitted rows at
`_distance = +inf`. The engine detects that marker and reruns the scan as flat
exact kNN (`use_index(false)`). `count_rows(None)` is the live
row count (deletions excluded), read for the ladder's exhaustion stop and as the
overfetch loop's exact-pass `k`. A renamed counter or marker turns the ladder
fail-closed. The factor and both fallbacks are the plan's declared
`NearestPolicy`. Every `nearest` scan pins the L2 metric (`ScanTuning::nearest`
sets `distance_metric`), and it uses a vector index only when every vector index
on the column ranks exactly by squared L2: IVF_FLAT with the L2 metric, as the
engine builds it (`plan_source::indexes::vector_indexes_rank_exactly_by_l2`).
Any other index on disk (quantized, HNSW, another metric, details with fields
Lance 13 does not know or no details) makes the scan flat, and index facts
report it `Unknown`; an index whose statistics name no partition count fails the
fold, except one whose segments cover no fragment (a column patch withdrew them
all, and Lance reports no statistics for such a segment), which holds no rows
and is rebuilt with the engine's one partition
(`TableStore::vector_partition_count`). The same counters decide whether a read
reports its `nearest` search exhaustive: an attempt that searched every
partition of such an IVF_FLAT index, or that carries neither counter (Lance's
flat kNN), ranked exactly; one counter alone does not.

**Owners:** `lance_surface_guards.rs`, `search.rs`
(`issue_567_flat_scan_returns_the_admitted_rows_in_nearest_order`,
`nearest_ranks_by_l2_over_a_cosine_index_issue_1297`,
`nearest_stays_exact_over_a_quantized_index_issue_1297`,
`nearest_without_a_probe_cap_searches_every_partition`),
`integration/maintenance.rs::index_build_and_optimize_rebuild_a_vector_index_a_column_patch_left_empty`,
`omnigraph-dst` storage-cost rows `VectorIndexRefreshEmptied` beside
`VectorIndexRefreshLagging` (`scenarios.rs::vector_index_recovery_cost_rows`)

### Full-text eligibility placement

With Lance 15, indexed and uncovered rows retain their BM25 scores under both
prefilter and postfilter for ordinary term queries. The indexed and flat paths
share corpus statistics. Omnigraph continues to filter before scoring under the
plan's recorded full coverage (`Eligibility::BeforeScoring`) and to postfilter
otherwise. Coverage is the union of the column's inverted segments' fragment
bitmaps. An untrained analyzer declaration has an empty bitmap.

Lance 15's unbounded Boolean FTS plan gives each posting-backed clause the
same prefilter. When a scalar index selects candidates and a residual
predicate refines them, one clause can consume the candidate stream before
another reads it. Matches in indexed fragments disappear. Omnigraph evaluates
the scalar filter from rows for Boolean FTS queries. Text postings still
serve the query, and eligibility stays on the side of scoring the plan chose.
The cost is reading scalar columns that an index could otherwise narrow.
Drop this fence when Lance replays the complete prefilter for every clause.

**Owners:**
`lance_surface_guards.rs::fts_prefilter_and_postfilter_preserve_scores_on_unindexed_rows`,
`cases/v2/bm25_score_ignores_a_filter_over_an_unindexed_fragment.gqt`,
`cases/v2/planner/access_path_id_lookup.gqt`,
`cases/v2/planner/access_path_hash_join.gqt`

### BM25 statistics of deleted rows

Lance's index statistics still count rows deleted or replaced after indexing
(`Scanner::plan_corpus_query` says so), so a score would follow the history of
the index and change at a rebuild. `engine/live_statistics.rs` gives Lance's
plan the statistics of the live rows (`MatchQueryExec::with_base_scorer`,
`FlatMatchQueryExec::with_base_scorer`). It relies on these public behaviors:
`DatasetPreFilter::create_restricted_deletion_mask` answers `None` only when
the table still holds every fragment it ever allocated, the segment covers
them and none has a deletion file; `InvertedIndex::bm25_row_stats_for_terms`
leaves out a set of row ids; a flat search adds its rows to the scorer it is
given and shares the sum with the indexed search.

Use Lance's `load_segments` for the row index. A second index on the same
field describes the same documents. Counting both inflates the corpus.
A new table without fragments may lack a segment. Once it has fragments,
a missing row index fails closed. A unary chain can end at an empty scan
even when Lance projects columns above it. The other supported shapes
are one indexed match or a shared corpus with one flat producer and one
indexed consumer. An empty branch cannot fill either role. Lance's
`SharedFtsScorerExec::binding` checks their association. The adapter rejects
extra output branches. It also refuses data overlays on the ranked field
because they can replace a text without moving or deleting its row.
Before enabling such writes, account for overlay visibility in both paths.
Keep flat and indexed document lengths equivalent when changing the index
format. Drop this fence when Lance scores from live rows.

**Owners:** `engine/live_statistics.rs` unit tests,
`search.rs::bm25_scores_do_not_change_when_the_index_is_rebuilt`,
`cases/v2/bm25_scores_count_live_rows_only.gqt`, `cases/v2/bm25_over_empty_corpus.gqt`, `omnigraph-dst` storage-cost
rows `RankedTextIntact` and `RankedTextAfterDelete`

### Full-text analyzer

Every selected FTS segment needs artifact-scoped compatibility proof. Explicit
branch rebuilds replace all segments from rows; old snapshots may refuse FTS.
With no segment, Lance's flat path tokenizes with a bare `SimpleTokenizer`, so
every committed version that holds no segment for a declared column gets an
untrained one (`TableStore::commit_staged_detached`), and `ensure_indices`
builds postings where no segment covers a fragment.

**Owners:** staged-table tests, `search.rs`, `integration/maintenance.rs`,
`schema_apply.rs::full_text_analyzer_survives_schema_evolution_issue_904`,
`search.rs::full_text_analyzer_holds_after_first_rows_and_overwrites_issue_904`,
`lance_surface_guards.rs::fts_untrained_segment_applies_its_analyzer_to_rows_it_does_not_cover`
(the untrained segment carries its analyzer)

### Fuzzy full-text search

Lance's fuzzy `MatchQuery` is not used. At a nonzero edit budget it splits the
query without the index's analyzer (`tokenizer_for_match_query_from_base`), so
case and stemming spend edits, and it keeps at most `max_expansions` (50)
terms for the whole query, so a common word can push out an exact match of
another. Its matches then depend on the vocabulary, not on the row. `fuzzy`
is Omnigraph's own row predicate over the same analyzer. Drop this fence when
Lance analyzes the query at every budget and reports or removes the cap.

**Owners:** `fts_fuzzy.rs`,
`cases/issue_748_fuzzy_query_bypasses_index_analyzer.gqt`,
`cases/issue_748_fuzzy_keeps_every_match_of_every_word.gqt`,
`cases/issue_749_index_state_changes_text_matches.gqt`

### Full-text compatibility

Lance 15 retains English negation in the default full-text analyzer. A query
for `not` finds a document containing “not once seen” in both indexed and
uncovered rows. The previous analyzer discarded that term. A live branch with
an older analyzer certificate needs an explicit rebuild before full-text search.

Every full-text segment used by a query must carry Omnigraph's artifact-scoped
analyzer certificate. The certificate is bound to the immutable UUID, index
details, and file inventory, not the current dataset writer or graph head.
Missing or unrecognized proof produces `FullTextIndexRebuildRequired` before
execution. Successful immutable proof uses Lance's bounded session metadata
cache; failures are not cached. Ordinary reads do not inspect these
certificates.

The full builder writes proof before the existing CreateIndex publication. The
same builder with `train(false)` writes an untrained segment (an empty fragment
bitmap, no postings) with the same proof; Lance matches every row it does not
cover with its analyzer, and every writer declares one for a declared column
whose committed version holds no segment
([writes](writes.md#mutation-and-load)); public object-store/base-path
resolution and native garbage collection own the bounded JSON file. Directory
placement mirrors Lance's private helper and is guarded against independently
written native index files. Stable-ID compaction preserves proof. Ordinary
optimize excludes incremental full-text folding, which lacks an uncommitted
provenance hook; uncovered rows remain searchable until an explicit rebuild.
Planning and execution share the same foldable-index predicate; pending
full-text coverage alone is not recovery work. Other index maintenance is
unchanged.

The audited analyzer dependency set has exact pins and a resolved-lockfile
guard. Any change needs a compatibility audit before keeping or changing the
certificate generation. See
[ADR 0043](../adr/0043-full-text-index-compatibility.md) for the decision and
[the operator procedure](../user/operations/upgrade.md#full-text-index-upgrade).

### Pushed filter simplification

Lance 13 prepares every scanner filter with DataFusion 54's `ExprSimplifier`
(`Planner::optimize_expr`), whose IN-list set rules fold two `=`/`!=`/`IN` tests
of one operand whose lists leave nothing to a bare `true` or `false`; for a null
operand the pair is null, so under `NOT`, or in the `NOT IN … OR NOT IN …` form,
the folded constant selects the null rows (apache/datafusion#24258 keeps the
null; no DataFusion that Lance uses has it). `ir_expr_to_df_expr` splits a
predicate on each nullable column that two or more such tests read,
`(c IS NOT NULL AND p) OR (c IS NULL AND p[c := NULL])`, at most
`MAX_NULL_SPLIT_COLUMNS` (4) columns, beyond which the predicate is not pushed
(a read evaluates it in memory, a mutation `where` refuses). When `p[c := NULL]`
reads no other column it is folded to a constant first, giving `c IS NULL OR p`
or `c IS NOT NULL AND p`: Lance has no index for a literal, so a
`c IS NULL AND NULL` branch carries a refine expression, and
`IndexedExpression::maybe_or` drops the index for an `OR` with a refine on
either side. A delete statement skips the rows earlier statements matched by
their recorded row addresses, so no earlier statement's test enters its filter,
and the combined staged delete wraps each predicate in its own `IS TRUE`, which
the simplifier leaves alone, so tests of different statements never meet. Lance
reads `IS TRUE` only as a test of a boolean column (`visit_is_bool`), so a
combined staged delete of two or more statements does not use a scalar index.
Drop the split and the wrappers at the bump whose DataFusion contains #24258.

**Owners:** in-source
`engine::scan::null_split_tests::the_split_keeps_null_rows_out_of_a_prepared_filter_issue_1277`
(goes red at that bump), `exec::staging::delete_predicate_tests`,
`cases/issue_1277_disjoint_in_lists_keep_null_rows_out.gqt` (its `expect plan`
step pins the index probe),
`cases/issue_1277_composed_and_wide_predicates_keep_null_rows_out.gqt`

### Signed zero in pushed comparisons

Lance 15 treats both signs of zero as equal. Its planner can remove an
integer-to-float cast before `signed_zero` rewrites a comparison. It also
expands a zero in an `IN` list or an `array_has` probe to both signs. Even
without those rewrites, DataFusion 55's `apply_cmp` normalizes both zeros.
GQ uses Arrow's ordering. In GQ, `-0.0 < 0.0` and integer zero widens to `0.0`.

For a floating comparison where both operands can be zero, the scanner calls
the projection comparator on the typed operands. A literal equality or
inclusive range can still narrow the candidates through a scalar index.
For `!=` the entire equality is negated. A constant list with just one sign
keeps its `IN` probe and excludes the other sign with one comparison.
Drop the guard when Lance supports Arrow ordering throughout cast removal,
filter preparation and index lookup.

**Owners:** `engine::scan::lance_filter_support::lance_prepares_both_signs_for_one_float_zero`,
`cases/signed_zero_comparisons.gqt`

## Blob and hydration reads

### Blob v2

Null, valid empty, non-empty, selector cardinality, neighboring bytes, and 3→1
compaction are pinned on Lance 13. A filtered scan that projects Blob-v2
descriptors is pinned before and after compaction: the single-cell read shape
(`read_blob_at`: one descriptor column, an `id` equality filter through a BTREE
plus an unindexed tail, stable row ids) and a predicate on the Blob column
itself under every `BlobHandling`. Omnigraph carries no workaround or fallback
for this shape, so a red guard blocks the bump.

**Owners:** `lance_surface_guards.rs`
(`filtered_scan_projects_blob_descriptors_on_indexed_multi_fragment_table`),
`integration/maintenance.rs`

### Blob batch reads

`TableStore::managed_blob_payloads` owns
`Dataset::read_blobs(column).with_row_ids(..).preserve_order(true)`.
Materializing rewrites and the small-value selection of `BlobRowReader`
consume `try_into_stream`. The stream preserves duplicates, order and
null versus valid empty. The engine checks each length. Only managed row
IDs enter either selection. Selecting an external row would read its object.

Set `with_io_buffer_size_bytes` to at most `BLOB_READ_IO_BUFFER_BYTES`
(8 MiB). The Lance default scales with I/O parallelism and a single value
larger than the buffer still arrives whole. Rewrites keep their separate
materialization budget. For logical reads, `BlobRowReader` excludes every
larger value from the whole-value stream. It makes one ordered
`ManagedFile::select` request per such column per batch. This reuses
the single-cell facade's `take_blobs` call. Never assume those handles
keep a graph version alive.

A consumer uses `BlobFile::read_range` with at most
`BLOB_READ_RANGE_MAX_BYTES` (4 MiB) and verifies the returned length.
The export writer waits for the sink before requesting another window.
An exact comparison holds two half-windows and issues only one range
request at a time. See the [measurements](../rfcs/2026-12-21-large-managed-blobs.md#comparison-and-delivery-at-scale).

Fingerprint admission charges the smaller of each whole-value selection
and the stream cap, the descriptors, row IDs, lazy handles and one shared
range window. A selection of empty values needs a positive one-byte
scheduler budget and reads no payload. The physical budget also bounds
gaps Lance reads while coalescing nearby ranges.

**Owners:** `lance_surface_guards.rs::compact_files_succeeds_on_blob_columns`
(Guard 10: every managed placement, small-buffer stream equals `execute`, a
taken value leaves the next batch unread, external rows are read),
`forbidden_apis.rs::lance_batched_blob_read_call_counts_are_pinned` (one
production `read_blobs` and one `with_io_buffer_size_bytes` call, both in
`table_store.rs`; the helper's callers in `table_store.rs` and `export.rs`;
`take_blobs` in `blob.rs` alone; no `read_blob_ranges`),
`integration/export.rs::export_observes_backpressure_within_one_blob`,
`integration/changes.rs::change_images_compare_large_blobs_through_the_first_differing_range`,
`integration/changes.rs::change_page_packs_the_exact_wire_length_before_reading_the_next_large_value`,
`integration/export.rs::export_reads_each_batch_of_managed_blobs_in_one_read_per_column`,
`integration/export.rs::fingerprint_charges_small_blob_columns_by_request`

### Hydration reads

`HydrateExec` reads deferred return columns through
`FileFragment::open(projection, FragReadConfig::with_row_address(true).with_scan_scheduler(..))`
and `FragmentReader::take(offsets, 1, ..)`: decode tasks of one row each (the
reader merges overlays and applies the deletion vector as `TakeBuilder` does),
each copied at its own size and charged before the next is awaited, because a
decoded row can slice a buffer of the whole read and the pool charges a buffer
by its allocation's capacity. The engine's `ScanScheduler` caps Lance's
read-ahead at an I/O buffer reserved in the query pool; `io_buffer_size` is a
soft limit, since the queue always admits its head request and a logical request
keeps moving once admitted. Lance 13 still ignores the passed scheduler for a
data file with a `base_id` (`open_current_file_reader`). Its optional
`BaseSchedulers` cache can supply a scheduler for each base, but the current
caller supplies none, so Lance opens a `SchedulerConfig::max_bandwidth`
scheduler for each inherited file. A Lance branch reaches its parent's files
through `base_id`; a graph branch stages detached commits in the table's own
base. If a fragment does contain an inherited file, the reader requests one
row per `take`, without I/O coalescing, and counts it as `single_row_reads`. Drop that fallback at the bump
that honors the passed scheduler for every base.

**Owners:**
`lance_surface_guards.rs::fragment_reads_bypass_the_passed_scheduler_for_inherited_files`
(goes red at that bump), in-source
`operators::hydrate::tests::fragment_rows_reads_inherited_and_own_fragments_by_address`,
`integration/engine_v2_memory.rs::a_hydrated_fetch_stops_at_the_chunk_bound_when_rows_widen`,
`integration/engine_v2_memory.rs::hydration_on_a_graph_branch_reads_in_coalesced_requests`,
`integration/engine_v2_memory.rs::hydrated_copies_of_a_joined_row_stay_within_the_chunk_bound`

## Schema evolution and compaction

### Schema evolution

Schema apply changes an existing table's columns without writing a data file
(`TableStore::stage_schema_evolution`). Renames and drops commit as
`Operation::Project` over the same field ids (Lance's own `alter_columns` rename
and `drop_columns`); additions commit as `Operation::Merge` over the unchanged
fragments with nullable fields whose ids exceed `Manifest::max_field_id`
(Lance's own all-null `add_columns`). Lance 15 permits a Merge rename to a
free sibling name and rejects an exchange of existing field IDs. Tables with
both renames or drops and additions chain the Merge on the Project. Lance 13 reads a field that no data file of a fragment holds as null
(`NullReader`) and skips a data file holding no projected field; Project drops a
data file whose every field is dropped; `retain_relevant_indices` keeps each
index whose fields survive, with its fragment bitmap, and removes an index on a
dropped field. Merge stamps no row version for fragments whose files are
unchanged. Keyed writes send batches in catalog column order, and Lance 13's
merge-insert matches a source to the full table schema only in the same field
order (otherwise it takes its subschema path), so the evolved schema keeps the
catalog order. A dropped column's values stay in the data files until optimize
rewrites the fragment (dropped-column erasure, next row). Making a nullable
column required (#721) commits a `Project` with `preserves_nullability: false`,
the flag Lance's own `alter_columns` uses, after the engine has checked the
rows. A deleted row keeps its value in the data file, and lance#10557 (after
13.0.0) makes `alter_columns` count deleted rows for the same reason, so the
check scans with `include_deleted_rows` (a deleted row returns with a null
`_rowid`). Fragments whose deleted rows hold a null are rewritten first as
single-fragment compaction tasks (`TableStore::stage_fragment_rewrite`), which
materialize deletions whatever Lance's `materialize_deletions_threshold`, a
planning-only option that `optimize` leaves at its 10% default.

**Owners:**
`lance_surface_guards.rs::metadata_only_schema_evolution_keeps_blob_files_ids_and_index_coverage`,
`lance_surface_guards.rs::include_deleted_rows_returns_a_deleted_rows_stored_null_issue_721`,
`schema_apply.rs` (`issue_721_*`), the deferred
`benchmarks/deferred/crates/omnigraph/tests/compaction_memory.rs.disabled`
schema-apply instrument (not an active test)

### Dropped-column erasure

A drop's `Operation::Project` keeps every data file that also holds a surviving
column, and that file's `DataFile::fields` still lists the dropped field id. A
Blob-v2 column is listed by its own id, never by its descriptor children's, so
on a table without drops every listed id is a schema field id. Lance 13's
planner also selects a fragment when a file contains only dropped user columns
but remains necessary for row lineage. It does not select a lone fragment solely
because a file mixes kept and dropped columns, so those bytes still need the
engine's extra task. `TableStore::plan_table_compaction`, the plan optimize
makes once per table, measures against its ceilings and hands to
`stage_compaction`, appends a single-fragment `TaskData` (public, as is
`CompactionPlan::tasks`) for every other fragment whose data or overlay files
list a non-negative id outside the schema. Lance's planner applies its per-run
source budgets (`max_source_fragments`, `max_source_rows`, `max_source_bytes`,
in `limit_tasks_to_source_budget`) to the tasks it returns, so the appended
tasks would fall outside them; the engine sets no budget, and
`plan_table_compaction` refuses options that set one. A single-fragment group is
the shape Lance plans for deletion materialization, and `Rewrite` replaces it in
place. Compaction re-encodes by default (`CompactionMode::Reencode`; binary copy
would carry pages) and scans the current schema, so the new files list only
current field ids and only the kept Blob values get new sidecars; the task is
sized like any other, from the kept Blob columns alone. `cleanup` then sweeps
the old files with their sidecars once no retained version names them.

**Owners:**
`lance_surface_guards.rs::compacting_a_chosen_fragment_drops_the_bytes_of_dropped_columns`,
`integration/maintenance.rs::optimize_then_cleanup_erases_dropped_property_values`,
`staged_tests.rs::table_compaction_planning_refuses_source_budgets`, the
deferred
`benchmarks/deferred/crates/omnigraph/tests/compaction_memory.rs.disabled`
erasure instrument (not an active test)

### Compaction of Blob tables

Lance 13 compaction cannot binary-copy a Blob table; it rewrites through a
scanner and materializes every managed Blob-v2 payload of one scanner batch
(external descriptors are carried unread). A batch never crosses a fragment, so
at the default batch size one batch can hold a whole fragment's payloads.
`TableStore::stage_compaction` executes the plan's tasks itself (a Blob table's
one at a time, other tables' side by side; each task holds one permit of the
run's `MaintenanceBudget`, which the run's index builds share) and sets each
task's `CompactionTask::options.batch_size` from a descriptor-only scan of that
task's fragments: the largest row's managed Blob bytes, summed over its Blob
columns, with external descriptors counting nothing
(`compaction_blob_batch_rows`: a 32 MiB budget, 1 to 8192 rows, so a row over 16
MiB puts its whole task on one-row batches; a nested or non-Blob-v2 Blob field
fails closed to one row). Every task of a Blob table gets the derived size
explicitly, capped by a caller's smaller one, so it takes precedence over
`LANCE_DEFAULT_BATCH_SIZE`, including when the variable is smaller; all tasks
are sized before any executes, so when a fragment being compacted holds a
descriptor the decoder refuses, sizing can refuse the compaction with a Blob
integrity error before that table is rewritten, and nothing is committed; a
table with nothing to compact is not scanned. Lance reads a task's options into
its scanner and ignores the batch size when planning. A set batch size beats
`LANCE_DEFAULT_BATCH_SIZE` on the V2.x read path, where the variable is only the
fallback. The fence is the scanner shape: a scanner built as compaction builds
it honors an explicit batch size over the variable. No CI-run test observes
Lance passing `CompactionOptions::batch_size` into that scanner; the historical
`compaction_memory.rs` instrument was the only observer and is now deferred
under `benchmarks/deferred/` pending GQ optimization support. This bounds
managed payload bytes per scanner batch, not total peak memory: decoder, I/O and
copy buffers are additional, and one oversized value may exceed the target. Drop
the derivation at the bump whose compaction streams Blob payloads.

**Owners:**
`lance_surface_guards.rs::explicit_scanner_batch_size_beats_lance_default_batch_size_env`
(Guard 10b: the compaction scanner shape honors an explicit batch size over the
variable),
`integration/maintenance.rs::optimize_compacts_large_blob_rows_in_bounded_batches`,
`integration/maintenance.rs::optimize_sizes_a_blob_batch_by_the_sum_of_a_rows_blob_columns`,
`integration/maintenance.rs::optimize_sizes_each_compaction_task_from_its_own_fragments`,
`integration/maintenance.rs::optimize_does_not_size_a_blob_batch_by_external_references`,
`integration/maintenance.rs::optimize_compacts_blob_fragments_with_deleted_rows`,
`staged_tests.rs::compaction_blob_batch_rows_bounds_one_batch`, the deferred
`benchmarks/deferred/crates/omnigraph/tests/compaction_memory.rs.disabled`
instrument (not an active test)

## Indexes and column patches

### Index coverage

Indexes are derived. Appends leave an uncovered tail, and reads must combine
indexed and scan paths until explicit reconciliation. A stable-row-id rewrite
carries row-ID-domain coverage to the new fragments. An address-domain index
such as a newly built BTREE requires an address remap. Staged compaction feeds
Lance’s compact old-to-new address map to its native index remapper and
publishes the returned replacement index files in the same detached Rewrite.
A raw Rewrite without the replacement drops address-domain coverage.


**Owners:** `integration/scalar_indexes.rs`, `search.rs`,
`integration/maintenance.rs`

### Index segments

Lance 15 uses segment ownership for full-text and B-tree queries on stable
row IDs. After an update moves a row to a new fragment, an appended index
segment supplies its new values. Queries for the old value miss the row, and a
term present in both versions yields it once. Omnigraph continues to rebuild
lagging indexes from rows. Full-text rebuilds replace every segment with a
certified one.

An untrained full-text segment carries its analyzer to uncovered rows. With
the default analyzer, the tested rows and scores match a full build. Without
an index declaration Lance's flat path uses a bare `SimpleTokenizer`.

**Owners:**
`lance_surface_guards.rs::index_delta_segments_mask_obsolete_entries_of_an_updated_row`,
`lance_surface_guards.rs::fts_untrained_segment_applies_its_analyzer_to_rows_it_does_not_cover`

### Untrainable vector columns

A fold rebuilds a lagging vector index whole under its partition count
(`TableStore::stage_index_fold`, and the same rebuild inside
`stage_index_reconciliation`). It skips the column, as pending index work, only
when the uncommitted build fails with `lance::Error::Unprocessable`, and treats
every other failure as an error, so a storage fault during a rebuild is never
reported as a column that cannot train. Lance 13 raises `Unprocessable` only
from vector training (`train_kmeans`, the PQ trainers), when the finite,
non-null vectors are fewer than the centroids to train: a column whose vectors
are all null or all non-finite has none, and a column with at least one builds
even with fewer vectors than partitions. The declared-index planner asks the
same question before it builds, by counting non-null vectors
(`vector_column_trainable`). Re-derive the skip at the bump that moves the
variant or the training rule.

**Owners:**
`lance_surface_guards.rs::vector_index_build_without_trainable_vectors_is_unprocessable_lance_13`,
`staged_tests.rs::index_fold_skips_only_a_vector_column_that_cannot_train`

### Keyed Blob replacement

Lance 15 rejects a Blob assignment in `RewriteColumns`. On a table with
independent Managed objects, `RewriteRows` reads and copies an omitted
Blob when replacing its sibling. The engine keeps independent Managed
objects disabled. The test
`lance_surface_guards.rs::keyed_blob_update_requires_the_omitted_managed_payload`
moves the original object out of reach and checks both modes, then restores
it and counts the files created by a successful rewrite.

Lance can preserve a packed or dedicated sidecar under its original data
file's stem after that file becomes unreachable. The graph collector
derives ownership from the stem, so on a manifest for which
`has_managed_blobs()` is true it also scans the descriptor columns and marks
each Managed object exactly: an adopted `data/<stem>/<id>.blob` and an
independent `_blobs/` object. An exact name only protects: while any
traced manifest names a sidecar exactly, neither its parent's sweep nor the
orphan rule takes it. An exact name in a swept or dead manifest never
deletes it, because a retained manifest can read the same bytes through
the parent data file it names. A sidecar goes as an orphan once its last
reference, exact or through its parent, is gone. No pass deletes a
`_blobs/` object. Tracing refuses a nested Blob field, a reference through
any base other than the location's own, and any other path. Only a
manifest the run keeps (a root, a kept linear version, a live or
undecidable staging) has its descriptors scanned. The plan fails if it
cannot read the descriptors or the location listing does not cover every
Managed range they name. A packed object can contain several ranges.
Check the largest end offset across retained versions before applying the
orphan rule, even for an object that has no parent data file.
A manifest the run removes (a swept version, a dead staging) is not
scanned. Its exact names neither delete nor protect, because every object
a kept manifest reads is protected by that manifest's own trace. Cleanup
removes manifests before their files. An older interrupted sweep may
have left a discarded manifest without its files. The next pass can
still plan its removal. Staged publication still refuses
Managed manifests. Ordinary tables read nothing more. The cases are the
`managed_blob_*` tests in `collector.rs`, which run the real `plan_sweep`
and `plan_orphans` with the adopter retained, swept, dead and live. The
`managed_blob_sweep_stopped_*` tests, built with `failpoints`, stop the
real `sweep_table` at `cleanup.sweep_pre_manifest_delete` and
`cleanup.sweep_pre_dead_manifest_delete` in both retention directions, then
plan and sweep again and read every value back.

### Column patch

An `update` may stage `MergeInsertWriteMode::RewriteColumns`
(`KeyedWriteSemantics::KnownPresentColumnPatch`,
[writes](writes.md#column-patch-updates)). Lance 15 accepts it for a matched-rows
update whose source omits a column, carries an assignment besides the key and
carries no Blob. It attaches one data file per touched fragment containing the
assigned columns, tombstones their older copies and keeps the other data files,
Blob sidecars, row IDs and fragment IDs. It restamps only the patched offsets.
Both the file and `fields_modified` omit the join key, so the key index keeps
its coverage. The patch uses V2_2 and carries no inserted-row filter.

**Owners:**
`lance_surface_guards.rs::column_patch_keeps_blob_files_row_ids_and_key_index_coverage_issue_1264`,
`writes.rs::update_of_one_scalar_patches_instead_of_rewriting_blobs_and_vectors_issue_1264`,
`cases/update_column_patch_matches_whole_row_update.gqt`

### Inherited index files

Lance 13 preserves inherited index bases during nested clones and resolves
external fragment-reuse details at their original base, pinned by cold
nested-clone queries. Production branch creation clones only the catalog's
`__manifest` dataset, which has no fragment-reuse index; graph tables are not
cloned, and stable-row-ID graph compaction does not produce external
fragment-reuse details. Malformed external fragment-reuse payloads are outside
the adapter's supported graph contract: native branch creation need not read or
reject them before publication, and such a payload can fail only when an index
is later read.

The clone adapter is installed during normal dataset opens and initial dataset
creation, preserving configured commit handlers without an additional reopen.
It checks the exact source version at branch creation and delegates clone
metadata to Lance. A task-local scope reuses the
known main-source `ManifestLocation` only for the matching native V2 path and
version, avoiding a listing; other locations retain native resolution. The
adapter delegates manifest writing, transactions and commit-handler capabilities
to the original handler. It neither captures an index inventory nor repairs
index bases or reads external fragment-reuse payloads.

**Owners:** `lance_clone` tests (exact source-version refusal, source-location
reuse and fallback, local ETag normalization, configured-handler/session/failure
semantics);
`lance_surface_guards.rs::stock_lance_nested_clone_preserves_inherited_index_base_issue_7840`

## Branches, refs and cleanup

### Branches/tags

Each named graph-branch lifetime has a native name `{logical}.{ULID}`.
`main`'s catalog records the branch set in one config entry of
`main`'s `__manifest` per branch, keyed `omnigraph.branch.<native name>` and
decoded by `BranchRows`; a retired branch keeps its key with the value `-`.
Logical enumeration (`live_named_branches`) reads `main`'s live entries with no
ref listing. Creation projects the accepted row's exact identifier and fork
point into an immutable Lance ref at its native name, then commits the
shallow clone. Lance 15 checks that ref on checkout and publication.
Deletion publishes an `omnigraph.tombstone` entry on the branch's
own `__manifest`, whose readers `refuse_tombstoned` then refuses with
`branch_deleted`, then rewrites the branch's entry on `main` as retired;
nothing is archived and no ref is unlinked. Cleanup removes the tree of a
retired branch that no live entry names, no tag names and no kept tree's
`base_paths` reach, then removes the retired entry from `main`'s config,
deferring it to a later run when that publication fails. Cleanup unlinks each
reclaimed tree's ref and keeps the ref of every retained tree, including a
retired branch that holds a protected merge base.

**Owners:** `integration/branching.rs`, `branch_control.rs` tests,
`integration/merge_cleanup.rs`

### Branch bases

Lance 15's `create_branch` and a shallow clone record the source branch's
absolute URI as a `BasePath`, and an inherited file is read through it. A copied
root would read its original. `omnigraph_core::branch_base` replaces each base of
`__manifest` with the same branch under the opened root after every open and
checkout, in memory, and refuses any other base. A table the graph reads has no
base. A used base keeps its store in a cache that clones of the handle share, so
the replaced handle starts with an empty one. Stored bytes do not change. A native
branch on a table can carry any base; cleanup reads its version without this rule,
never replaces the address, and keeps every table file unless the address is that
table's own. Drop this rule with the storage format that adopts relative addresses.

**Owners:** `omnigraph-core` `branch_base.rs` tests,
`lance_surface_guards.rs::stock_branch_base_records_the_absolute_source_uri_issue_1233`,
`forbidden_apis.rs::a_dataset_base_follows_the_opened_root_in_one_module_issue_1233`,
`integration/branching.rs::a_moved_graph_serves_every_branch_from_its_own_files_issue_1233`,
`collector.rs::borrowed_origin_tests`

### Branch ref reads

Lance 15 reads a ref as `head` then `get_range(0..size)`, so a
`replace_metadata` landing between the two calls serves a prefix of the
rewritten object and the read fails to parse instead of returning either
version. The engine reads an exact ref (`branch_control::get_branch_contents`,
`get_branch_identifier`, `dataset_branch_identifier` and each candidate of
`resolve_live_native_branch`) with one whole-object `get` (`read_ref_contents`)
to obtain one complete object version in one request. Lance 15's
`Branches::get` no longer probes existence first. A ref written before
identifiers existed still goes through Lance's reader, which derives its
synthetic identifier.
A complete graph inventory lists the ref paths recursively, then reads each
listed object. If a read returns `NotFound` or the contents fail to parse, it
retries the whole inventory up to three total attempts. A disappeared ref
drops out of the next listing. An object still listed but unreadable at the
bound produces an error. Lance 15's native `list_branches` silently omits an
entry that returned `NotFound`.
Logical resolution and enumeration read the branch entries on `main`. Lance uses
the corresponding immutable ref to check out the resolved native name.
Recheck the native read guard when `from_path` reads a ref in one `get`.

**Owners:** `branch_control.rs` exact-read and inventory-retry tests,
`lance_surface_guards.rs::branch_ref_read_survives_concurrent_metadata_rewrite`
(run with `--ignored`)

### Cleanup

Lance 15's `cleanup_old_versions` retains every detached manifest and the
files it references, including an old file inherited by a later detached
version. It can sweep aged files left by uncommitted writes. Lance applies
retention within a dataset. The graph decides which published and staged
table versions can be reclaimed across datasets.
The engine collector discovers canonical registrations,
including tombstoned table lifetimes. Roots include retained graph snapshots,
selected merge bases, exact tagged graph snapshots and exact tagged table
versions. Within one process cleanup also marks each still-present pin
held by an active read and protects its native graph branch. Reader pins
cannot extend the durable right to fork or merge. A missing pin of a
retained snapshot still stops cleanup. A historical read may capture a
partly reclaimed snapshot to read a surviving table.
The collector marks base and overlay data files, deletion files, index
directories, transaction files and Blob sidecars, preserving borrowed physical
origins. Graph branch tree candidates are frozen before graph capture; after table
inventories, unchanged branches, identities, heads and tag inventories must
validate before deletion. Valid staging witnesses are judged against captured
heads and a complete post-list live-identity cut; ambiguous ownership stays.
Retired graph trees are collectible after dependency closure. Foreign
linear versions remain untouched. Orphan objects require their own seven-day age on the store's clock. A sweep (never a plan, which writes
nothing and dates by the host clock it is given, `OrphanClock::Advisory`)
reads one clock per store: it writes `_omnigraph/collector_clock` beside
`main`'s `__manifest` before it lists any manifest, and, were a table's
location on another store, beside that table's location before listing its
manifests, then HEADs it (`collector::OrphanClock`). A table's unreferenced
objects are dated by the store that holds them. A writer refuses to publish a
commit whose added objects the store no longer holds or dates more than that
age before the commit's manifest, comparing on the manifest's store, and
refuses an added object on any other store, whose clock has no order against
the manifest's (`collector::verify_staged_objects`). The proof assumes a
store dates an object no earlier than it becomes listable; a gap there
(the PUT's duration on S3) is milliseconds against seven days. A failed trace
keeps its table, and incomplete origin tracing prevents physical-file
deletion across the run. Each table location loses all selected manifests
before any files they reference, including files shared by several swept
versions. If interrupted, the next run applies the orphan age rule to any
files left without a manifest.

`--keep N` retains the newest N `__manifest` versions per live branch, which is
N graph commits, and every table version they pin; it never counts Lance
versions of a dataset. Every policy takes the version numbers from the
`_versions/` listing (`Dataset::version_refs`, which reads no manifest, as
Lance's `retain_n_versions` does since lance#9019), so `--keep` alone reads only
the manifests it retains and those of the selected merge bases, which
`retained_merge_bases` pins even when the policy prunes them. `--older-than`
retains every `__manifest` version newer than the cutoff. It reads the commit
time of each version that the newest-N, HEAD and branch-base rule leaves
undecided through `Dataset::checkout_version` (a HEAD and a GET each), as many
at once as the store's `io_parallelism` allows, and no other: Lance stamps a
manifest with its writer's clock, so the times are not monotonic in the version.
Each is classified under its listed number, and a body naming another version is
refused. A manifest the run reads must decode or the plan fails; one it prunes
unread is not checked, since its pins are not roots either way.

**Owners:**
`lance_surface_guards.rs::stock_cleanup_retains_detached_versions_and_their_aged_files`
(detached reader protection and the aged orphan sweep),
`forbidden_apis.rs` (`cleanup_old_versions(` is deny-listed in engine sources),
`integration/maintenance.rs`, `collector.rs` tests, the DST collector oracle,
`integration/merge_cleanup.rs`, `integration/branching.rs`

### Bound branch create

A Lance 15 `CommitBuilder` handed no session runs on `Session::default()`, a
fresh registry of Lance's own providers: for a URI destination, the existence
probe of the new location (`DatasetBuilder::load`, a `_versions/` listing) and
the dataset the commit returns build their clients there. That registry knows
nothing of the graph's captured binding, its storage IO scope or, in a test or
DST build, a simulated S3 bucket, whose name it would build a real client for
(issue 1541). Every commit the engine makes therefore starts from
`lance_commit::commit_builder`, whose `CommitDestination` carries the session:
an opened dataset's own, or one named beside a URI. A branch tree
(`lance_clone::create_branch_tree`) commits on its source's session.

Lance 15's `Dataset::create_branch` reserves the native ref before cloning.
Its clone builder receives the source object store and store parameters, but
uses the default session. The accepted catalog registration selects the source.
The engine installs the matching ref and clones with the source dataset’s
session, store and installed commit handler. Revisit the bound clone when Lance’s native clone preserves
that binding.

The DST shared-memory provider decodes a URI path once, as the S3 and GCS
providers do. Lance 15's `SharedMemoryStoreProvider::extract_path` escapes
the percent signs in the URL, so its tree for `é/ü` cannot resolve back to
that branch. Drop the override when Lance decodes shared-memory paths once.

**Owners:**
`lance_surface_guards.rs::create_branch_commits_its_tree_on_a_default_session`
(goes red at that bump), `bound_storage.rs` (S3-configured decoy),
`issue_1541_branch_operations_on_a_simulated_bucket.gqt`,
`branch_create_refuses_a_name_no_native_ref_can_carry.gqt`

### Table forks

No table fork is created for a graph branch: a branch write stages detached on
the dataset and native ref its inherited registration names. Lance's
`create_branch` accepts a detached id as the parent but leaves the branch
headless (a linear commit on it is refused), which is why the engine forks
nothing. Cleanup has no ownership record for independent native table
branches. It preserves their refs and trees, even if an incarnation appears
in the name, a ref is missing or no tag points at the tree. Before sweeping
files it reads each native table manifest and its index section at the
listed path, checking the version, feature flags and storage format.
It preserves borrowed data, deletion and index origins. Both retention and
deletion join relative paths to the same normalized Lance base. A local
base under a different path can reach another table through a symlink, so
the collector protects every table's payloads while that alias is in use. Managed Blob
descriptors can reference a base even after a local rewrite, so the
collector keeps every base of a manifest with that feature. A failed
trace stops deletion. Retired graph
branches on `__manifest` follow the catalog rules above.

**Owners:** `lance_surface_guards.rs`, `integration/maintenance.rs`,
`collector.rs::borrowed_origin_tests`

## Commits and the catalog

### Detached commits

Every graph-table write is a Lance detached commit
(`_versions/d{version}.manifest`), which never moves HEAD and needs no conflict
pass, and it is the table's version for its whole life: nothing replays it
linearly, no `Restore` is used, a graph table's linear HEAD stays at its `v1`
create, and the registration's `omnigraph.last_linear_version` records where the
linear history stopped.

A successful detached commit preserves its input UUID and `read_version`,
including when Lance retries a version collision. The writer can therefore
hold the identity of the final successful transaction with its handle.
A reopened pin uses `Dataset::read_transaction`. Lance prefers the inline
record and falls back to the object the manifest names when the record is
external. Treat that file name as opaque. Even on Lance 15 an idempotent
linear append can name the file after an attempt while recording another
UUID. Every held or derived hit checks the physical version and recorded
UUID against the registration.

Lance can cache a transaction when it fits in the manifest tail. For a
detached open, `load_detached` can read a larger tail on a small-block store
to avoid separate transaction reads. It skips the larger read when
`peek_resident_with_key` finds the transaction. Recheck Lance's
dataset-scoped `TransactionKey` against `read_transaction` on upgrade.
Residency only selects the read size. Every pin still needs verification.
The original store serves subsequent reads. The lower-level
`load_by_uri` can fall back to the latest manifest, so check the version
before returning a handle. A fresh open that must observe reclamation or
branch recreation shares only the store registry and releases its temporary
metadata budget before returning. Verification still works with an empty
cache.

Change planning uses the child's record while the pin is open. The
collector and the pure-insert merge proof follow `read_version` to the
physical parent. A `CreateIndex` link moves no rows because Lance keeps
every fragment of its read version. A detached commit never triggers Lance
auto-cleanup. Only `commit_transaction` runs `auto_cleanup_hook`, and every
engine commit passes `skip_auto_cleanup: true`.

**Owners:** `lance_surface_guards.rs` (`rfc_0067_*`),
`omnigraph-core/src/handle_cache.rs`, `collector.rs`,
`integration/maintenance.rs`, `integration/changes_cost.rs`,
`integration/merge_fast_forward.rs`

### Catalog publication

Every `__manifest` publish is an `Operation::Overwrite` committed through
`CommitBuilder::with_max_retries(0)`. Lance 15 treats that as a strict
overwrite: it skips conflict resolution and writes
`_versions/{read_version + 1}.manifest` only if absent, so a concurrent commit
fails the publish with `CommitConflict` instead of being rebased over; the
publisher maps that to `RowLevelCasContention` and retries from a fresh load. A
Lance release that rebased overwrites under zero retries would break this
version CAS.

**Owners:** `omnigraph-catalog`
`stale_overwrite_loses_the_version_cas_without_replacing_the_winner` (the stale
publish itself), `publisher_retry_vocabulary_is_the_version_cas` (the error
mapping)

### Manifest request resolution

Lance 15 writes a version's manifest with one put-if-absent through the
dataset's `CommitHandler` (`ConditionalPutCommitHandler` on local Unix, S3,
Azure and Google Cloud Storage roots; on GCS the put-if-absent is
`x-goog-if-generation-match: 0`, whose 412 `object_store` reports as "already
exists"). It writes the transaction file first and propagates that put's
failure through a plain `?`, so no manifest request was sent. On a failed
manifest put it reads the version back (`verify_commit_outcome`), and because
that handler calls a missing version definitive
(`is_version_not_found_definitive`), an absent version ends the attempt at once,
although an abandoned put can still land afterwards. The handler Omnigraph
installs on every dataset (`lance_clone`) therefore re-issues an ambiguous
manifest put with the same manifest and precondition, by the storage crate's
shared conditional-request policy (`omnigraph_storage::conditional`, up to
`CONDITIONAL_REQUEST_REISSUES` times), before Lance reads back, and records per
commit whether a request was sent and how it ended (`manifest_request`). A held
version goes back as `CommitConflict` to Lance's read-back, which compares the
complete transaction at that version. A re-issue that meets a held version is
recorded unresolved, not held: S3 answers 409, which `object_store` reports as
"already exists", while the earlier copy is still in flight, so a missing
version on read-back proves nothing. The first copy's conflict stays held; a
direct writer's retrying Lance client can repeat that copy itself, which this
handler cannot see. A conflict followed by a missing version therefore keeps
the transaction available for the earlier copy. When the attempted version
is missing, Lance consults
`is_version_not_found_definitive` before deleting the transaction file.
The catalog observes the dataset’s installed handler for the duration of
that commit. Without evidence that this attempt could not have published,
the transaction file must survive verification so a late manifest can read
it. The collector reclaims orphaned table transaction files. The catalog
publisher reads the record: no request sent, or one
the store refused outright, is `Unpublished`; a request that may have applied is
read back. On Windows local storage, the rename handler publishes before it
reads the destination's ETag. That read can return `NotFound` after the
rename succeeded. A failed read there or a failure cleaning up the temporary
file can leave a durable manifest. An exact-version readback can confirm the
transaction. If verification stays unavailable, the outcome remains unknown.
Revisit re-issuing when Lance can settle an ambiguous manifest put itself.
Keep the record while its errors leave the manifest request’s outcome open.

**Owners:** in-source
`lance_clone::tests::manifest_request_is_re_issued_until_the_store_answers_issue_1067`,
`lance_clone::tests::a_shared_handler_never_calls_a_missing_version_definitive_issue_1067`,
`manifest_request` tests; `omnigraph-catalog`
`transaction_file_failure_before_the_manifest_is_unpublished_issue_1067`,
`unresolved_manifest_create_keeps_its_transaction_file_issue_1067`,
`lost_manifest_acknowledgement_resolves_by_re_issue_issue_1067`,
`manifest_create_by_rename_survives_a_missing_final_head_issue_1067`,
`first_manifest_create_conflict_preserves_the_pending_transaction_issue_1067`,
`abandoned_manifest_create_that_lands_late_publishes_once_issue_1067`,
`manifest_create_without_a_definite_answer_stays_in_doubt_issue_1067`

### Catalog freshness probe

A read on a warm handle learns whether its branch's `__manifest` moved by asking
for attached versions by name (`ManifestNamingScheme::manifest_path`, V1 or V2
paths): the held version `v` and `v + 1` in two concurrent HEADs, then `v + 2`
when `v + 1` exists; with `v` present, the first "not found" ends the history.
Lance 13's `latest_version_id` lists `_versions/` instead, and on a store with
ordered listing (S3, GCS, Azure) that one request returns up to 1,000 keys, so a
branch past 1,000 commits paid a full page on every read. The first absent name
is the latest because Lance writes an attached version only with a put-if-absent
over a read of the version below it, and nothing deletes a version of a live
branch's `__manifest` (`cleanup` collects a retired branch's whole tree, which
the named-branch probe's identifier read catches); a reclamation of old
`__manifest` versions must keep every version above one a live handle holds. An
absent `v` (a removed `__manifest` answers "not found" for every name), a gap of
more than two versions, a detached handle or any error falls back to the
listing, which reports a removed `__manifest` as `NotFound`. A process that
holds the branch's writer epoch skips the probe on its handle's bound branch, so
nothing there catches another process's delete of that branch until a publish of
the holder loads it ([writes](writes.md#writer-epoch)).

Deleting old `__manifest` versions of a live branch would also break the version
compare-and-swap. A version is committed by creating its file only if it is
absent. If `cleanup` has deleted that file, a stalled writer can create it again
and read its own success, although newer versions exist. Such a deletion first
needs a durable lower limit that every writer checks before it commits
([#644](https://github.com/ModernRelay/omnigraph/issues/644)).

**Owners:** `omnigraph-catalog`
`freshness_probe_asks_for_the_next_version_by_name` (V1 and V2 paths on an
ordered store: HEADs and no listing, the listing past two versions, the
listing's `NotFound` for a removed `__manifest`); engine
`lifecycle::write_preparation_manifest_read_failures_carry_before_effect_evidence`
(a write on a warm handle refuses before effects when `__manifest` is gone)


### Local manifest identity

`object_store` 0.14 quotes its local `inode-mtime-size` ETag, while Lance 13
direct discovery (`current_manifest_local`, through `object_writer::get_etag`)
returns the same token bare. The configured native-local commit handler quotes
only that known three-part hexadecimal representation when the store exposes
direct local paths, preserving warm manifest metadata reuse without extra I/O.
Strict generation and identity checks remain; custom handlers, cloud tokens,
absent tokens and unrecognized representations are unchanged.

**Owners:**
`lance_clone::tests::local_discovery_only_quotes_the_native_generation_token`,
`creation_preserves_configured_handler_session_and_failure_semantics`,
`newly_created_dataset_can_fork_twice_without_reopening`; catalog
`acknowledged_publisher_reuses_metadata_in_each_fresh_probe`,
`publisher_reuses_only_its_exact_bounded_published_rows`

### Packed catalog record

The `__manifest` record fields are one `Struct` column with
`lance-encoding:packed = true`, which Lance 2.1+ stores row-major in one column
(`PackedStructVariablePerValueEncoder`), so a scan reads one column's pages for
the record. Two Lance 13 limits still shape the layout: a packed struct child
with a null is refused at write
(`Per-value compression not yet supported for block type Nullable`, the row
format has no per-child null bit), so every child is non-null and the `present`
bitmask child carries the logical nulls; and projecting a fixed-width child
alone fails to decode (`invalid variable-width layout for UInt64`), so every
scan projects `record` whole (no scan filters on a record field). If packed
struct children gain null support, removing the persisted `present` layout
requires a separate graph-format decision. Remove the whole-record projection
only when native child projection is qualified.

**Owners:** `omnigraph-catalog`
`packed_record_round_trips_nulls_through_present_bits`,
`lance_surface_guards.rs::packed_struct_refuses_null_values_and_lone_child_projection_lance_11`
(goes red at either bump)

### Catalog fragment layout

A branch's highest-ID `__manifest` fragment holds its hot rows; other fragments
hold cold registry rows reused by the publisher. Generic `optimize` preserves
this layout. See [versioning](versioning.md) for the supported catalog stamp.

## Other surfaces

### Ordered walks

Lance 15's `HardCapBatchSizeExec` deep-copies a one-row slice and passes it
through even when it exceeds the configured batch target. Omnigraph's
`SortInputExec` checks that row's own allocation and reports its measured
bytes before the sort can reserve it. `FilteredReadExec` still re-slices tails without copying in
`rechunk_stream_by_size` (lance#9692), and a truly wide row still exceeds the
37.5 MiB sorter cap. Every `id`-ordered walk (branch merge, change feed, export)
therefore sorts only `id`, `_rowid` and `_rowaddr` and hydrates rows in bounded
chunks (`ordered_cursor.rs`).

**Owners:** `integration/changes.rs`, `integration/export.rs` and
`integration/merge_fast_forward.rs` wide-row tests
(`tests/helpers/wide_rows.rs`)

### MemWAL

Upstream MemWAL has no Omnigraph consumer: no stream profile, token ledger,
hidden stream column, or `_mem_wal` path exists.

**Owners:** `integration/lifecycle.rs`, cluster removed-field diagnostics
