mod sort_input;

use crate::storage_layer::{PendingProjection, WriteBudget};
use arrow_array::{
    Array, ArrayRef, LargeBinaryArray, RecordBatch, StringArray, StructArray, UInt64Array,
    builder::StringBuilder,
};
use arrow_schema::SchemaRef;
use datafusion::common::{
    DataFusionError,
    tree_node::{Transformed, TreeNode},
};
use datafusion::execution::{
    context::{SessionConfig, SessionContext},
    disk_manager::DiskManagerBuilder,
    memory_pool::{FairSpillPool, TrackConsumersPool},
    runtime_env::RuntimeEnvBuilder,
};
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, SendableRecordBatchStream,
    coalesce_partitions::CoalescePartitionsExec,
    execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions},
    sorts::{sort::SortExec, sort_preserving_merge::SortPreservingMergeExec},
    stream::RecordBatchStreamAdapter,
};
use datafusion::prelude::Expr;
use futures::{StreamExt, TryStreamExt, future::BoxFuture};
use lance::Dataset;
use lance::blob::BlobArrayBuilder;
use lance::dataset::index::DatasetIndexRemapperOptions;
use lance::dataset::optimize::IndexRemapperOptions;
use lance::dataset::optimize::{
    CompactionMetrics, CompactionOptions, CompactionPlan, TaskData, plan_compaction,
};
use lance::dataset::scanner::{ColumnOrdering, DatasetRecordBatchStream, Scanner};
use lance::dataset::transaction::{
    Operation, RewriteGroup, RewrittenIndex, Transaction, TransactionBuilder, UpdateMode,
};
use lance::dataset::write::merge_insert::inserted_rows::{KeyExistenceFilterBuilder, KeyValue};
use lance::dataset::write::merge_insert::{
    MergeStats, SourceDedupeBehavior, UncommittedMergeInsert,
};
use lance::dataset::{
    DeleteBuilder, InsertBuilder, MergeInsertBuilder, MergeInsertWriteMode, ReadBlobsStream,
    WhenMatched, WhenNotMatched, WriteMode, WriteParams,
};
use lance::datatypes::Schema as LanceSchema;
use lance::index::DatasetIndexExt;
use lance_core::utils::row_addr_remap::{GroupInput, RowAddrRemap};
use lance_core::{
    datatypes::BlobHandling,
    utils::{
        futures::FinallyStreamExt,
        tracing::{EXECUTION_PLAN_RUN, TRACE_EXECUTION},
    },
};
use lance_datafusion::exec::{
    ExecutionStatsCallback, ExecutionSummaryCounts, LanceExecutionOptions,
    collect_execution_metrics,
};
use lance_file::{version::LanceFileVersion, writer::FileWriterOptions};
use lance_index::scalar::ScalarIndexParams;
use lance_index::{IndexType, is_system_index};
use lance_linalg::distance::MetricType;
use lance_select::mask::{RowAddrTreeMap, RowSetOps};
use lance_table::format::{Fragment, IndexMetadata, RowIdMeta};
use lance_table::rowids::{RowIdSequence, write_row_ids};
use omnigraph_compiler::SystemColumns;
use omnigraph_compiler::schema::vector::VectorDistance;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::{num::NonZero, sync::Arc};

use crate::blob::{
    BlobDescriptor, BlobDescriptorDecoder, ExternalBlobPolicy, NormalizedExternalBlobUri,
    StorageRootConflict, nested_blob_field,
};
use crate::dataset_index::{
    ScalarIndexFamily, has_btree_index_on, has_fts_index_on, has_fts_postings_on,
    has_scalar_index_on, has_vector_index_on, is_full_text_index, validate_full_text_demand,
    validate_full_text_scan,
};
use crate::db::manifest::{TableVersionMetadata, open_dataset_entry};
use crate::db::{DatasetEntry, Snapshot};
use crate::error::{OmniError, Result};
use crate::seams::{decide_seam, skip};
use crate::storage_layer::{
    BLOB_READ_IO_BUFFER_BYTES, FullTextColumn, IndexBuildSpec, KEYED_WRITE_MAX_BYTES,
    KEYED_WRITE_MAX_ROWS, KeyedWriteSemantics, PendingScanBudget, ProvenInsertChunk,
};

pub(crate) use crate::error::is_scratch_exhaustion;
pub(crate) use omnigraph_core::dataset_index::FtsFilterDemand;
pub use omnigraph_core::dataset_index::IndexCoverage;
#[cfg(test)]
pub(crate) use omnigraph_core::staging::{
    STAGED_AGAINST_BRANCH_INCARNATION, STAGED_AGAINST_GRAPH_HEAD,
};
pub(crate) use omnigraph_core::staging::{StagedTransactionIdentity, StagingWitness};
pub(crate) use omnigraph_core::{fts_analysis, fts_compat};

/// Durable proof carried by an OmniGraph insertion-only transaction.
///
/// `v1` means that every key encoded by the transaction's exact-id conflict
/// filter was proven absent from the transaction's effective parent.  The
/// branch-merge pure-insert adapter accepts the no-target-probe route only when
/// every transaction in the complete source interval carries this exact
/// certificate and independently passes the structural history proof. A
/// strict insert may mint it after its exact preflight; an upsert may mint it
/// only when Lance's completed merge statistics and transaction shape prove
/// that the actual effect inserted every source row and updated nothing.
pub(crate) const INSERT_ABSENCE_PROPERTY: &str = "omnigraph.insert_absence";
pub(crate) const INSERT_ABSENCE_V1: &str = "v1";

const EXTERNAL_BLOB_PROBE_CONCURRENCY: usize = 8;
/// The IVF partition count the engine builds a declared vector index with.
/// A fold keeps an index's own count, except for an index that holds no
/// rows (`TableStore::vector_partition_count`).
const ENGINE_VECTOR_PARTITIONS: usize = 1;
const EXTERNAL_BLOB_REFERENCE_RESOURCE: &str = "external Blob reference cells";
const EXTERNAL_BLOB_URI_METADATA_RESOURCE: &str = "external Blob URI metadata bytes";

// Lance divides this per-writer accumulation allowance among top-level fields.
// A complete input array can overshoot a column's threshold; nested leaves and
// concurrent writers have independent queues. This is not an operation-wide
// memory reservation. Keep copying slices so a small column cannot retain its
// whole source batch. V2_2 does not enforce max_page_bytes in its encoder.
fn budgeted_file_writer_options(write_budget: WriteBudget) -> FileWriterOptions {
    FileWriterOptions {
        data_cache_bytes: Some(write_budget.bytes()),
        keep_original_array: Some(false),
        max_page_bytes: None,
    }
}

// Lance's ordinary Scanner stream executes SortExec with an unbounded memory
// pool and spilling disabled. Every OmniGraph-ordered scan instead uses an
// explicitly bounded FairSpillPool and scratch quota in its Lance execution
// context. Concurrent contexts each own that envelope; these are per-execution
// bounds, not a process-global admission controller. Keep the values explicit
// so ambient Lance tuning cannot silently widen one execution.
pub(crate) const ORDERED_SCAN_MEMORY_BYTES: u64 = 150 * 1024 * 1024;
pub(crate) const ORDERED_SCAN_SCRATCH_BYTES: u64 = 100 * 1024 * 1024 * 1024;
pub(crate) const ORDERED_SCAN_EXECUTION_BATCH_ROWS: usize = 8_192;
// The sorter cannot spill its first input batch. One quarter of the
// production pool is 37.5 MiB, above Omnigraph's 32 MiB logical write
// envelope while leaving room for sort bookkeeping. Tests with smaller
// pools derive the same fraction dynamically.
pub(crate) const ORDERED_SCAN_MAX_INPUT_BATCH_BYTES: u64 = ORDERED_SCAN_MEMORY_BYTES / 4;

/// Soft scanner hints of the streamed id scans behind delete and Overwrite removal.
pub(crate) const ID_SCAN_BATCH_ROWS: usize = 1024;
pub(crate) const ID_SCAN_BATCH_BYTES: u64 = 1024 * 1024;

/// The most data-file bytes, as the manifest records them, that the fragments
/// an id BTREE leaves uncovered may hold for an all-present upsert to take
/// Lance's indexed merge route instead of the id join. That route scans those
/// fragments for every source column, so this bounds what the switch can read
/// beyond the BTREE whatever the row width. One MiB is the id column alone of
/// tens of thousands of rows, so above that table size the switch reads less
/// than the join even at the bound, and below it the switch reads at most this
/// much more. A narrow one-row tail, the state a write leaves between index
/// builds, is a few KiB.
pub(crate) const KNOWN_PRESENT_TAIL_MAX_BYTES: u64 = 1024 * 1024;

/// The byte cap of one batch entering a `SortExec` under a pool of `memory_limit` bytes.
pub(crate) fn sort_input_batch_bytes(memory_limit: u64) -> usize {
    (memory_limit / 4).clamp(1, ORDERED_SCAN_MAX_INPUT_BATCH_BYTES) as usize
}

/// `plan` with a `SortInputExec` of `input_batch_bytes` under every
/// `SortExec`, its partitions merged into one stream: in order when the plan
/// declares an output ordering, otherwise as they arrive.
///
/// Lance splits oversized batches. Omnigraph also refuses a single row that
/// exceeds the cap before DataFusion attempts to reserve it.
pub(crate) fn cap_sort_inputs_and_merge_partitions(
    plan: Arc<dyn ExecutionPlan>,
    input_batch_bytes: usize,
) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
    let plan = plan
        .transform_down(|node| {
            if node.downcast_ref::<SortExec>().is_some() {
                let children = node
                    .children()
                    .into_iter()
                    .map(|child| {
                        Arc::new(sort_input::SortInputExec::new(
                            Arc::clone(child),
                            input_batch_bytes,
                        )) as Arc<dyn ExecutionPlan>
                    })
                    .collect();
                Ok(Transformed::yes(node.replace_children(
                    children,
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )?))
            } else {
                Ok(Transformed::no(node))
            }
        })?
        .data;
    Ok(if plan.output_partitioning().partition_count() == 1 {
        plan
    } else if let Some(ordering) = plan.output_ordering() {
        Arc::new(SortPreservingMergeExec::new(ordering.clone(), plan))
    } else {
        Arc::new(CoalescePartitionsExec::new(plan))
    })
}

/// DataFusion's sort spill reservation under a pool of `memory_limit` bytes:
/// what a sort's merge holds from the sort's first input batch on, and the
/// headroom DataFusion frees for the in-memory sort at every spill. A
/// sixteenth of the pool, at least a third of it up to 512 KiB, at most
/// DataFusion's own default of 10 MiB: a third (at most 40 MiB) sat idle
/// beside the batches' half and left the graph work producing the sort's
/// input a sixth (#1361), and under 1.5 MiB a sixteenth is less headroom
/// than a spill's in-memory sort needs beside a second spilling consumer.
pub(crate) fn sort_spill_reservation_bytes(memory_limit: u64) -> usize {
    (memory_limit / 16)
        .max((memory_limit / 3).min(512 * 1024))
        .min(10 * 1024 * 1024) as usize
}

/// The codec of every spill file the engine writes, in a query's session and
/// in an ordered scan's. A spill file counts against its scratch quota by its
/// compressed size, and a run whose spills outgrow the quota is refused, so
/// the codec is chosen for size: zstd. Spilled pairs repeat a row's values
/// across a fan-out further apart than LZ4's 64 KiB window, which zstd's
/// window still reaches, and on unique rows zstd's files are about half
/// LZ4's for roughly one and a half times its CPU time.
pub(crate) const SPILL_COMPRESSION: datafusion::common::config::SpillCompression =
    datafusion::common::config::SpillCompression::Zstd;

/// The built read and its scanner-normalized filter.
pub(crate) type PlannedScan = (Arc<dyn ExecutionPlan>, Option<Expr>);

/// Lance batches a pipelined read decodes ahead, which no memory pool sees.
pub(crate) const PIPELINED_READAHEAD: usize = 2;

/// Bytes Lance may hold fetched and not yet decoded for one pipelined read,
/// which no memory pool sees either. Lance's default is 32 MiB per I/O thread
/// (2 GiB on a cloud store), read ahead of a consumer that may stop after its
/// first batch; two 32 MiB pages keep its throughput.
pub(crate) const PIPELINED_IO_BUFFER_BYTES: u64 = 64 * 1024 * 1024;

/// Configuration surface for a scan after projection, filtering, and ordering
/// have been selected by [`TableStore::scan_stream_with`].
///
/// Deliberately does not expose `Scanner::order_by`: ordering is a routing
/// decision because it requires the bounded spill executor below. Keeping that
/// method out of the callback type makes it impossible for a caller to add an
/// ordered plan after `scan_stream_with` chose the ordinary Lance executor.
pub(crate) struct ScanTuning<'a> {
    scanner: &'a mut Scanner,
    /// FTS-index demand of the typed filters set through this surface, unioned
    /// over every `filter_expr` call although Lance keeps only the last filter:
    /// a fail-closed over-approximation.
    filter_demand: FtsFilterDemand,
}

/// A configured scanner and the full-text reads its validation checks.
struct PreparedScan {
    scanner: Scanner,
    has_ordering: bool,
    has_sql_filter: bool,
    filter_demand: FtsFilterDemand,
}

impl PreparedScan {
    fn configure<F>(
        ds: &Dataset,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
        configure: F,
    ) -> Result<Self>
    where
        F: FnOnce(&mut ScanTuning<'_>) -> Result<()>,
    {
        let has_ordering = order_by
            .as_ref()
            .is_some_and(|ordering| !ordering.is_empty());
        let mut scanner = ds.scan();
        if with_row_id {
            scanner.with_row_id();
        }
        if let Some(columns) = projection {
            scanner.project(columns).map_err(OmniError::storage)?;
        }
        if let Some(filter_sql) = filter {
            scanner.filter(filter_sql).map_err(OmniError::storage)?;
        }
        if let Some(ordering) = order_by {
            scanner
                .order_by(Some(ordering))
                .map_err(OmniError::storage)?;
        }
        let mut tuning = ScanTuning {
            scanner: &mut scanner,
            filter_demand: FtsFilterDemand::default(),
        };
        configure(&mut tuning)?;
        let filter_demand = tuning.filter_demand;
        Ok(Self {
            scanner,
            has_ordering,
            has_sql_filter: filter.is_some(),
            filter_demand,
        })
    }

    /// The scanner, once its full-text reads are checked against `dataset`.
    async fn validated(self, dataset: &Dataset) -> Result<Scanner> {
        if self.has_sql_filter {
            validate_full_text_scan(dataset, &self.scanner).await?;
        } else if !self.filter_demand.is_empty() {
            validate_full_text_demand(dataset, self.filter_demand).await?;
        }
        Ok(self.scanner)
    }
}

impl ScanTuning<'_> {
    pub(crate) fn use_scalar_index(&mut self, enabled: bool) -> &mut Self {
        self.scanner.use_scalar_index(enabled);
        self
    }

    pub(crate) fn filter_expr(&mut self, filter: Expr) -> &mut Self {
        self.filter_demand
            .merge(FtsFilterDemand::from_filter(&filter));
        self.scanner.filter_expr(filter);
        self
    }

    /// Scope the scan to exactly these physical fragments — a scan-input
    /// selection like `filter_expr`, not an ordering decision, so the bounded
    /// executor routing chosen by `scan_stream_with` is unaffected.
    pub(crate) fn with_fragments(&mut self, fragments: Vec<Fragment>) -> &mut Self {
        self.scanner.with_fragments(fragments);
        self
    }

    pub(crate) fn limit(&mut self, rows: i64) -> Result<&mut Self> {
        self.scanner
            .limit(Some(rows), None)
            .map_err(OmniError::storage)?;
        Ok(self)
    }

    pub(crate) fn batch_size(&mut self, batch_size: usize) -> &mut Self {
        self.scanner.batch_size(batch_size);
        self
    }

    pub(crate) fn batch_size_bytes(&mut self, batch_size_bytes: u64) -> &mut Self {
        self.scanner.batch_size_bytes(batch_size_bytes);
        self
    }

    pub(crate) fn batch_readahead(&mut self, batches: usize) -> &mut Self {
        self.scanner.batch_readahead(batches);
        self
    }

    pub(crate) fn io_buffer_size(&mut self, bytes: u64) -> &mut Self {
        self.scanner.io_buffer_size(bytes);
        self
    }

    /// Bound what Lance decodes ([`PIPELINED_READAHEAD`]) and fetches
    /// ([`PIPELINED_IO_BUFFER_BYTES`]) ahead of a consumer that takes one
    /// batch at a time: an engine read's scan, and branch merge validation's
    /// sweep of its delta. `fragment_readahead` keeps Lance's default.
    pub(crate) fn pipelined(&mut self) -> &mut Self {
        self.batch_readahead(PIPELINED_READAHEAD);
        self.io_buffer_size(PIPELINED_IO_BUFFER_BYTES)
    }

    pub(crate) fn prefilter(&mut self, should_prefilter: bool) -> &mut Self {
        self.scanner.prefilter(should_prefilter);
        self
    }

    /// A kNN over `column` by `distance`, the field's declared distance,
    /// which `nearest` promises. Without an explicit metric Lance ranks by
    /// the metric of whatever vector index covers the column; with one it
    /// searches an index of another metric flat instead (Lance 13
    /// `Scanner::create_plan`), so an index built for another distance is
    /// never used. A `cosine` index stores its vectors normalized and
    /// searches them under L2, so its `_distance` is not the flat path's
    /// value for the same row; a `cosine` search re-scores its candidates on
    /// the stored vectors (`refine(1)`), whose value is the flat kNN's, so a
    /// row's distance does not depend on index coverage.
    pub(crate) fn nearest(
        &mut self,
        column: &str,
        query: &dyn Array,
        limit: usize,
        distance: VectorDistance,
    ) -> std::result::Result<&mut Self, lance::Error> {
        self.scanner.nearest(column, query, limit)?;
        self.scanner.distance_metric(metric_type(distance));
        if distance == VectorDistance::Cosine {
            self.scanner.refine(1);
        }
        Ok(self)
    }

    pub(crate) fn maximum_nprobes(&mut self, n: usize) -> &mut Self {
        self.scanner.maximum_nprobes(n);
        self
    }

    /// Whether the `nearest` set on this scanner may use a vector index
    /// (Lance 11 `Scanner::use_index`; `false` runs the flat exact kNN over
    /// the rows the filter admits). A no-op before `nearest` is set. A
    /// scan-input decision, not an ordering one.
    pub(crate) fn use_index(&mut self, use_index: bool) -> &mut Self {
        self.scanner.use_index(use_index);
        self
    }

    /// Lance calls `callback` once with the plan's execution summary after
    /// the scan completes (partitions ranked/searched, bytes, IOPS). A
    /// scan-input observation, not an ordering decision.
    ///
    /// INPUT CONTRACT: honored on the unordered `scan_stream_with` path
    /// only; `execute_bounded_ordered_scan` builds its own plan from the
    /// scanner and drops the callback.
    pub(crate) fn scan_stats_callback(&mut self, callback: ExecutionStatsCallback) -> &mut Self {
        self.scanner.scan_stats_callback(callback);
        self
    }

    pub(crate) fn blob_handling(&mut self, blob_handling: BlobHandling) -> &mut Self {
        self.scanner.blob_handling(blob_handling);
        self
    }

    pub(crate) fn with_row_address(&mut self) -> &mut Self {
        self.scanner.with_row_address();
        self
    }
}

fn mark_ordered_scan_resource_error(
    error: DataFusionError,
    memory_limit: u64,
    scratch_limit: u64,
) -> DataFusionError {
    let refused = if is_scratch_exhaustion(&error) {
        Some(("ordered_scan_scratch_bytes", scratch_limit))
    } else if matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)) {
        Some(("ordered_scan_memory_bytes", memory_limit))
    } else {
        None
    };
    if let Some((resource, limit)) = refused {
        return OmniError::resource_limit(resource, limit, limit.saturating_add(1))
            .into_datafusion_external();
    }
    error
}

fn collect_ordered_scan_spills(plan: &dyn ExecutionPlan, counts: &mut ExecutionSummaryCounts) {
    if let Some(metrics) = plan.metrics() {
        for (name, value) in [
            ("spill_count", metrics.spill_count()),
            ("spilled_bytes", metrics.spilled_bytes()),
            ("spilled_rows", metrics.spilled_rows()),
        ] {
            *counts.all_counts.entry(name.to_string()).or_default() += value.unwrap_or_default();
        }
    }
    for child in plan.children() {
        collect_ordered_scan_spills(child.as_ref(), counts);
    }
}

fn ordered_scan_plan_summary(plan: &dyn ExecutionPlan) -> String {
    fn append(plan: &dyn ExecutionPlan, output: &mut String) {
        output.push_str(plan.name().trim_end_matches("Exec"));
        let children = plan.children();
        if !children.is_empty() {
            output.push('(');
            for (index, child) in children.iter().enumerate() {
                if index != 0 {
                    output.push(',');
                }
                append(child.as_ref(), output);
            }
            output.push(')');
        }
    }

    let mut output = String::new();
    append(plan, &mut output);
    output
}

pub(crate) fn has_insert_absence_certificate(transaction: &Transaction) -> bool {
    transaction
        .transaction_properties
        .as_ref()
        .and_then(|properties| properties.get(INSERT_ABSENCE_PROPERTY))
        .is_some_and(|value| value == INSERT_ABSENCE_V1)
}

/// Durable provenance marker asserting that a keyed-write `Operation::Update`
/// was produced by an OmniGraph keyed writer, whose `merge_insert` never uses a
/// delete-capable by-source arm (Lance defaults the unmatched-by-source arm to
/// Keep, and the `no_delete_capable_merge_arm_in_engine_source` guard forbids
/// such an arm in engine source). It therefore removed no unmatched-by-source
/// row, so a
/// consumer may treat the interval as row-set-preserving. Unlike
/// `insert_absence`, it is stamped on every **general keyed MergeInsert
/// update** — real upserts, known-present updates, and stream strict inserts —
/// not only pure inserts; batch/proven strict inserts carry `insert_absence`
/// instead, which consumers accept as the same no-delete proof. It is
/// read-advisory: a missing marker only forces a fall-back, never a
/// correctness change. A persisted `Update` from an external Lance merge
/// carries no marker and cannot be pruned.
pub(crate) const NO_BY_SOURCE_DELETE_PROPERTY: &str = "omnigraph.no_by_source_delete";
pub(crate) const NO_BY_SOURCE_DELETE_V1: &str = "v1";

pub(crate) fn has_no_by_source_delete_marker(transaction: &Transaction) -> bool {
    transaction
        .transaction_properties
        .as_ref()
        .and_then(|properties| properties.get(NO_BY_SOURCE_DELETE_PROPERTY))
        .is_some_and(|value| value == NO_BY_SOURCE_DELETE_V1)
}

/// The ids a delete commit removed, recorded by the writer at staging time
/// (RFC "Detached-only tables", change discovery): a JSON array inline under
/// this key up to [`DELETED_IDS_INLINE_MAX_BYTES`], above that in the
/// table-relative object [`DELETED_IDS_PATH_PROPERTY`] names.
pub(crate) const DELETED_IDS_PROPERTY: &str = "omnigraph.deleted_ids";
pub(crate) const DELETED_IDS_PATH_PROPERTY: &str = "omnigraph.deleted_ids_path";
pub(crate) const DELETED_IDS_INLINE_MAX_BYTES: usize = 64 * 1024;

/// Encoded limit for a complete deleted-ids record loaded by a feed page.
/// Larger deletes omit the record and use the unpruned scan path.
pub(crate) const DELETED_IDS_SPILL_MAX_BYTES: u64 = 16 * 1024 * 1024;

/// Where a delete commit keeps its removed ids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DeletedIdsRecord {
    Inline(Vec<String>),
    /// A JSON array in this object, relative to the table location.
    Spilled(String),
}

pub(crate) fn deleted_ids_record(transaction: &Transaction) -> Option<DeletedIdsRecord> {
    let properties = transaction.transaction_properties.as_deref()?;
    if let Some(relative) = properties.get(DELETED_IDS_PATH_PROPERTY) {
        return Some(DeletedIdsRecord::Spilled(relative.clone()));
    }
    let inline = properties.get(DELETED_IDS_PROPERTY)?;
    if inline.len() as u64 > DELETED_IDS_SPILL_MAX_BYTES {
        return None;
    }
    serde_json::from_str::<Vec<String>>(inline)
        .ok()
        .map(DeletedIdsRecord::Inline)
}

fn deleted_ids_spill_path(transaction_uuid: &str) -> String {
    format!("_omnigraph/deleted_ids/{transaction_uuid}.json")
}

/// The object-store path of a table-relative file, from the dataset's own
/// `_versions/` location (`Dataset::base` is private).
pub(crate) fn table_relative_object_path(
    dataset: &Dataset,
    relative: &str,
) -> object_store::path::Path {
    let versions_dir = dataset.versions_dir();
    let mut parts: Vec<_> = versions_dir.parts().collect();
    parts.pop();
    parts
        .into_iter()
        .chain(object_store::path::Path::from(relative).parts())
        .collect()
}

/// The ids a delete commit removed, or `None` when its transaction records
/// none (a delete staged before the record, or a foreign transaction).
pub(crate) async fn load_deleted_ids(
    dataset: &Dataset,
    transaction: &Transaction,
) -> Result<Option<Vec<String>>> {
    match deleted_ids_record(transaction) {
        None => Ok(None),
        Some(DeletedIdsRecord::Inline(ids)) => Ok(Some(ids)),
        Some(DeletedIdsRecord::Spilled(relative)) => {
            let store = dataset
                .object_store(None)
                .await
                .map_err(OmniError::storage)?;
            let path = table_relative_object_path(dataset, &relative);
            let size = store.size(&path).await.map_err(OmniError::storage)?;
            if size > DELETED_IDS_SPILL_MAX_BYTES {
                return Ok(None);
            }
            let size = usize::try_from(size).map_err(|error| {
                OmniError::manifest_internal(format!("deleted-ids record size is invalid: {error}"))
            })?;
            let bytes = store
                .read_one_range(&path, 0..size)
                .await
                .map_err(OmniError::storage)?;
            let ids: Vec<String> = serde_json::from_slice(&bytes).map_err(|error| {
                OmniError::manifest_internal(format!(
                    "deleted-ids record {relative} is not a JSON array of ids: {error}"
                ))
            })?;
            Ok(Some(ids))
        }
    }
}

/// A data file's physical identity, `(owning root, relative path)`, with
/// `base_id` resolved through the manifest's base paths; `None` when that base
/// path is missing, which callers treat as a changed fragment.
fn resolved_data_file_key<'a>(
    dataset: &'a Dataset,
    base_id: Option<u32>,
    path: &'a str,
) -> Option<(String, &'a str)> {
    let root = match base_id {
        None => dataset.uri(),
        Some(base_id) => dataset
            .manifest
            .base_paths
            .get(&base_id)
            .map(|base_path| base_path.path.as_str())?,
    };
    Some((local_location(root), path))
}

/// One local root spelled `file:///abs/path` by a dataset URI and `/abs/path`
/// by a stored base path compares equal; a non-file scheme stays as it is.
fn local_location(root: &str) -> String {
    match crate::storage::LocalRoot::parse_as_written(root) {
        Ok(local) if omnigraph_storage::names_local_path(root) => local.as_storage_str().to_owned(),
        _ => root.trim_end_matches('/').to_owned(),
    }
}

/// Whether two fragment incarnations hold byte-identical row data: same
/// resolved data files (base-path indirection resolved on each side) and the
/// same overlay list. Deletion state is compared separately — a deletion-file
/// mismatch is self-correcting through the deletion-vector content diff.
/// Overlay data files carry the same `base_id` indirection, and one `base_id`
/// can resolve to different roots in the two manifests, so overlays compare by
/// resolved physical identity too, never by struct equality: a false `true`
/// here is the one direction that breaks the candidate superset.
pub(crate) fn fragment_data_identical(
    base_dataset: &Dataset,
    base_meta: &lance_table::format::Fragment,
    side_dataset: &Dataset,
    side_meta: &lance_table::format::Fragment,
) -> bool {
    if base_meta.files.len() != side_meta.files.len()
        || base_meta.overlays.len() != side_meta.overlays.len()
    {
        return false;
    }
    let overlays_identical = base_meta
        .overlays
        .iter()
        .zip(side_meta.overlays.iter())
        .all(|(base_overlay, side_overlay)| {
            base_overlay.coverage == side_overlay.coverage
                && base_overlay.committed_version == side_overlay.committed_version
                && data_file_identical(
                    base_dataset,
                    &base_overlay.data_file,
                    side_dataset,
                    &side_overlay.data_file,
                )
        });
    if !overlays_identical {
        return false;
    }
    base_meta
        .files
        .iter()
        .zip(side_meta.files.iter())
        .all(|(base_file, side_file)| {
            data_file_identical(base_dataset, base_file, side_dataset, side_file)
        })
}

/// Whether two data-file references name the same physical file with the same
/// column layout, `base_id` indirection resolved on each side.
fn data_file_identical(
    base_dataset: &Dataset,
    base_file: &lance_table::format::DataFile,
    side_dataset: &Dataset,
    side_file: &lance_table::format::DataFile,
) -> bool {
    base_file.fields == side_file.fields
        && base_file.column_indices == side_file.column_indices
        && match (
            resolved_data_file_key(base_dataset, base_file.base_id, &base_file.path),
            resolved_data_file_key(side_dataset, side_file.base_id, &side_file.path),
        ) {
            (Some(base_key), Some(side_key)) => base_key == side_key,
            _ => false,
        }
}

/// Equal deletion descriptors refer to identical masks, whether Lance stores
/// them in the manifest or in a file. Different descriptors are compared by
/// reading their masks.
pub(crate) fn deletion_file_identical(
    base_meta: &lance_table::format::Fragment,
    side_meta: &lance_table::format::Fragment,
) -> bool {
    base_meta.deletion_file == side_meta.deletion_file
}

pub(crate) async fn fragment_deletion_vector(
    fragment: &lance::dataset::fragment::FileFragment,
) -> Result<Arc<lance_core::utils::deletion::DeletionVector>> {
    Ok(fragment
        .get_deletion_vector()
        .await
        .map_err(OmniError::storage)?
        .unwrap_or_default())
}

/// Stamp [`NO_BY_SOURCE_DELETE_PROPERTY`] on a keyed-write transaction before it
/// is committed. Unconditional: every OmniGraph keyed `merge_insert` is
/// no-by-source-delete by construction. Mirrors `certify_insert_absence`'s
/// property write; the two keys are distinct, so a pure-insert upsert that also
/// earns `insert_absence` carries both.
fn stamp_no_by_source_delete(transaction: &mut Transaction) {
    let properties = transaction
        .transaction_properties
        .get_or_insert_with(|| Arc::new(HashMap::new()));
    Arc::make_mut(properties).insert(
        NO_BY_SOURCE_DELETE_PROPERTY.to_string(),
        NO_BY_SOURCE_DELETE_V1.to_string(),
    );
}

/// Whether `transaction`, read at `expected_read_version`, only changes
/// indexes: a `CreateIndex`, such as a full-text declaration
/// ([`TableStore::stage_full_text_declarations`]), an index build or a fold.
/// Lance applies `CreateIndex` with every fragment of the version it read
/// unchanged, so it moves no row; the
/// `rfc_0067_create_index_keeps_every_fragment_of_its_read_version` guard pins
/// that apply.
pub(crate) fn is_index_only_commit(transaction: &Transaction, expected_read_version: u64) -> bool {
    transaction.read_version == expected_read_version
        && matches!(&transaction.operation, Operation::CreateIndex { .. })
}

/// Most links [`row_preserving_chain`] follows before it gives up. One
/// optimize run chains at most a rewrite, an index fold and an index build
/// per table, each possibly followed by a full-text declaration; the bound
/// leaves room for several runs between a write's capture and its gates and
/// keeps the walk's requests bounded. Past it the write starts over, as it
/// did before the chain was read.
pub(crate) const ROW_PRESERVING_CHAIN_MAX_LINKS: usize = 32;

/// The commits between a write's captured pin of a table and the table's
/// current pin, when every one of them leaves the table's rows as they were.
///
/// A link qualifies when its operation is a `Rewrite` or a `CreateIndex`.
/// Lance's transaction specification defines a rewrite as reorganizing data
/// without changing it (compaction, deletion materialization, dropped-column
/// erasure all commit one), and a `CreateIndex` applies with every fragment of
/// the version it read unchanged (`is_index_only_commit`). Those are the
/// operations optimize and index reconciliation publish; who published a link
/// is not consulted, only what its transaction records.
#[derive(Debug, Clone)]
pub(crate) struct RowPreservingChain {
    /// `(version, transaction)` of every link, lowest first: the first link
    /// read the captured pin, the last is the current pin.
    links: Vec<(u64, Transaction)>,
}

/// Walk `current`'s chain of commits by `read_version` links down to
/// `captured_version` and return it when every link preserves rows
/// ([`RowPreservingChain`]). `None` when a link is any other operation,
/// records no transaction, is no longer in storage, or the walk reaches
/// neither the captured version nor a stop within
/// [`ROW_PRESERVING_CHAIN_MAX_LINKS`]: the write must then treat the table as
/// changed.
///
/// A link below `current` is named by no `__manifest` version, so `cleanup`
/// deletes it, and a run can do so between a write's capture and its gates.
/// A link that is not found, at its checkout or when its transaction is read
/// (Lance 13 reads it from the manifest's inline section, else from the
/// transaction file the sweep deletes first), is therefore an unreadable
/// chain, not a storage fault. `current` is the table's pin, which the
/// collector keeps whole, so a failure to read its own transaction stays an
/// error.
pub(crate) async fn row_preserving_chain(
    current: &Dataset,
    captured_version: u64,
) -> Result<Option<RowPreservingChain>> {
    let collected = |error: &OmniError| {
        error
            .storage_failure()
            .is_some_and(|failure| failure.kind == crate::error::StorageFailureKind::NotFound)
    };
    let mut links = Vec::new();
    let mut dataset = current.clone();
    for _ in 0..ROW_PRESERVING_CHAIN_MAX_LINKS {
        let transaction = match dataset.read_transaction().await.map_err(OmniError::storage) {
            Ok(Some(transaction)) => transaction,
            Ok(None) => return Ok(None),
            Err(error) if !links.is_empty() && collected(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        if !matches!(
            transaction.operation,
            Operation::Rewrite { .. } | Operation::CreateIndex { .. }
        ) {
            return Ok(None);
        }
        let read_version = transaction.read_version;
        links.push((dataset.version().version, transaction));
        if read_version == captured_version {
            links.reverse();
            return Ok(Some(RowPreservingChain { links }));
        }
        if read_version == 0 {
            return Ok(None);
        }
        dataset = match dataset
            .checkout_version(read_version)
            .await
            .map_err(OmniError::storage)
        {
            Ok(link) => link,
            Err(error) if collected(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
    }
    Ok(None)
}

/// Carry a staged write prepared on `base` over the row-preserving `chain`
/// to `current`, the chain's last version, with Lance's own conflict
/// resolver (`TransactionRebase`, the pass `commit_transaction` runs for a
/// linear commit): every link is checked as a concurrent transaction, the
/// resolver finishes against `current`, and the transaction then records
/// `current` as the version it read, so the detached commit links to the
/// table's current pin like any other write. Nothing is written for the
/// operations the chain can hold, so a refusal leaves no effect.
///
/// The inner `Ok` is the write, now reading `current`, to commit detached
/// there; the inner `Err` is Lance's message when its conflict rules refuse
/// to carry the write over a link (an update or delete of a fragment a
/// rewrite replaced, for one).
pub(crate) async fn rebase_staged_write(
    base: &Dataset,
    staged: StagedWrite,
    current: &Dataset,
    chain: &RowPreservingChain,
) -> Result<std::result::Result<StagedWrite, String>> {
    let StagedWrite {
        transaction,
        commit_metadata,
        new_fragments,
        removed_fragment_ids,
        deleted_rows,
    } = staged;
    let mut rebase = lance::io::commit::conflict_resolver::TransactionRebase::try_new(
        base,
        transaction,
        commit_metadata.affected_rows.as_ref(),
    )
    .await
    .map_err(OmniError::storage)?;
    for (version, link) in &chain.links {
        if let Err(error) = rebase.check_txn(link, *version) {
            return match error {
                lance::Error::RetryableCommitConflict { .. }
                | lance::Error::IncompatibleTransaction { .. }
                | lance::Error::CommitConflict { .. } => Ok(Err(error.to_string())),
                other => Err(OmniError::storage(other)),
            };
        }
    }
    let mut transaction = match rebase.finish(current).await {
        Ok(transaction) => transaction,
        Err(
            error @ (lance::Error::RetryableCommitConflict { .. }
            | lance::Error::IncompatibleTransaction { .. }
            | lance::Error::CommitConflict { .. }),
        ) => return Ok(Err(error.to_string())),
        Err(error) => return Err(OmniError::storage(error)),
    };
    transaction.read_version = current.version().version;
    Ok(Ok(StagedWrite {
        transaction,
        commit_metadata,
        new_fragments,
        removed_fragment_ids,
        deleted_rows,
    }))
}

/// Verify one persisted link of the insertion-absence proof chain and return
/// its exact physical row contribution. This is intentionally stricter than a
/// property lookup: the caller must also supply the expected parent version,
/// exact primary-key field, and complete schema preorder observed for the
/// source interval.
pub(crate) fn certified_insert_absence_rows(
    transaction: &Transaction,
    expected_read_version: u64,
    id_field_id: i32,
    expected_schema_preorder_ids: &[u32],
) -> Option<u64> {
    if transaction.read_version != expected_read_version
        || transaction.uuid.is_empty()
        || !has_insert_absence_certificate(transaction)
    {
        return None;
    }
    let Operation::Update {
        removed_fragment_ids,
        updated_fragments,
        new_fragments,
        fields_modified,
        compacted_sstables,
        mem_wal_dir_id,
        fields_for_preserving_frag_bitmap,
        update_mode,
        inserted_rows_filter,
        updated_fragment_offsets,
    } = &transaction.operation
    else {
        return None;
    };
    if !removed_fragment_ids.is_empty()
        || !updated_fragments.is_empty()
        || new_fragments.is_empty()
        || !fields_modified.is_empty()
        || !compacted_sstables.is_empty()
        || mem_wal_dir_id.is_some()
        || fields_for_preserving_frag_bitmap != expected_schema_preorder_ids
        || update_mode != &Some(UpdateMode::RewriteRows)
        || updated_fragment_offsets.is_some()
        || inserted_rows_filter
            .as_ref()
            .is_none_or(|filter| filter.field_ids != vec![id_field_id])
    {
        return None;
    }
    new_fragments.iter().try_fold(0_u64, |rows, fragment| {
        rows.checked_add(fragment.physical_rows? as u64)
    })
}

/// The source rows a pure-insert proof admits: the rows of the fragments a
/// chain of detached commits added (RFC "Detached-only tables").
#[derive(Debug, Clone)]
pub enum ProvenInsertInterval {
    Fragments {
        source_version: u64,
        fragments: Vec<Fragment>,
    },
}

impl ProvenInsertInterval {
    /// The version the source must be pinned at.
    pub(crate) fn end_version(&self) -> u64 {
        match self {
            Self::Fragments { source_version, .. } => *source_version,
        }
    }

    /// The proof's preconditions on `source`: pinned at its end, an exact-id
    /// primary key.
    fn validate(
        &self,
        source: &Dataset,
        system_columns: SystemColumns,
        context: &'static str,
    ) -> Result<()> {
        if source.version().version != self.end_version() {
            return Err(OmniError::manifest_internal(format!(
                "{context} received source version {}, expected pinned end version {}",
                source.version().version,
                self.end_version()
            )));
        }
        exact_id_primary_key_field_id(source, system_columns, context)?;
        Ok(())
    }

    /// Restrict a scan of the source to the proven rows.
    fn select(&self, scanner: &mut ScanTuning<'_>) {
        match self {
            Self::Fragments { fragments, .. } => {
                scanner.with_fragments(fragments.clone());
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableState {
    pub version: u64,
    pub row_count: u64,
    pub(crate) version_metadata: TableVersionMetadata,
}

/// A Lance write that has produced fragment files on object storage but is
/// not yet committed to the dataset's manifest. The staged-write primitives
/// are consumed by `MutationStaging` (`exec/staging.rs`,
/// `exec/mutation.rs`) and the bulk loader (`loader/mod.rs`). The
/// intent: defer Lance commits to end-of-query so a mid-query failure
/// leaves the touched table at the pre-mutation HEAD instead of
/// drifting ahead. See `docs/dev/writes.md` for the publisher-CAS contract
/// this builds on.
///
/// `transaction` and `commit_metadata` are opaque from our side — Lance owns
/// their semantics. They must travel together so `commit_staged` can preserve
/// Lance's row-level conflict resolution metadata for staged deletes/updates.
///
/// For read-your-writes within the same query, `new_fragments` and
/// `removed_fragment_ids` together describe the post-stage view delta:
/// `scan_with_staged` (and `count_rows_with_staged`) compose
/// `committed - removed + new` so subsequent reads see the staged result
/// without double-counting fragments that `Operation::Update` rewrote.
/// Without `removed_fragment_ids`, a keyed write that rewrites
/// existing fragments would yield duplicate rows (the original fragment
/// stays in the committed manifest while its rewrite shows up in `new_fragments`).
// Sealed storage surface: `new_fragments`/`removed_fragment_ids` record the
// read-your-writes fragment delta of a staged effect.
#[allow(dead_code)]
/// One foldable index whose segments leave fragments uncovered.
struct IndexLag {
    name: String,
    fields: Vec<i32>,
    vector: bool,
    /// The scalar family a non-vector index is rebuilt in; `None` for a
    /// vector index.
    family: Option<ScalarIndexFamily>,
    /// The distance a vector index ranks by exactly, which its fold keeps;
    /// `None` for any other index.
    distance: Option<VectorDistance>,
}

/// How many BTREE index builds may run at once in one maintenance pass
/// (#1385). Each BTREE training that spills gets its own Lance memory pool of
/// 150 MiB per partition, one partition per core (`LANCE_MEM_POOL_SIZE`
/// overrides it), so the bound caps how many such pools exist at once;
/// full-text and vector builds have no such bound yet (#1296) and run alone.
pub const INDEX_BUILD_CONCURRENCY: usize = 4;

/// The heavy steps one maintenance pass may execute at once, shared by every
/// table it stages (#1384, #1385). The pass that owns it (an `ensure_indices`
/// or full-text rebuild pass, one `optimize` run) makes one and passes it to
/// every step, so the bound holds across its tables. Each step takes its
/// permits through [`Self::run`] (a compaction task: one permit) or
/// [`Self::permit_for`] (one index build), never while it holds others, so
/// permits cannot deadlock. A BTREE build takes enough permits that at most
/// [`INDEX_BUILD_CONCURRENCY`] run at once; a full-text or vector build takes
/// all of them, so it never overlaps another step. Permits are granted in
/// request order, so a waiting full-text build is not starved by later steps.
/// The pass never has more steps in flight than its width.
#[derive(Debug, Clone)]
pub struct MaintenanceBudget {
    permits: Arc<tokio::sync::Semaphore>,
    width: u32,
}

/// The permits one index build holds while it runs.
pub(crate) struct BuildPermit<'a> {
    _permit: tokio::sync::SemaphorePermit<'a>,
    _probe: Option<crate::instrumentation::StageWriteProbeGuard>,
}

impl MaintenanceBudget {
    /// A budget of `width` concurrent steps; `1` runs them one after another.
    pub fn new(width: usize) -> Self {
        let width = width.clamp(
            1,
            tokio::sync::Semaphore::MAX_PERMITS.min(u32::MAX as usize),
        );
        Self {
            permits: Arc::new(tokio::sync::Semaphore::new(width)),
            width: width as u32,
        }
    }

    /// The number of steps that may be in flight.
    pub fn width(&self) -> usize {
        self.width as usize
    }

    /// Run one compaction task holding one permit.
    pub async fn run<T>(&self, step: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| OmniError::manifest_internal("maintenance budget closed"))?;
        let _probe = crate::instrumentation::enter_optimize_step_probe().await;
        step.await
    }

    /// The permits one build of `kind` holds while it runs: a share of the
    /// width for a BTREE, so at most `INDEX_BUILD_CONCURRENCY` run at once
    /// (exactly that many only when the width is a multiple of it), and the
    /// whole width for any other kind, so a kind without a memory
    /// bound never overlaps another step. Every build acquires through here.
    pub(crate) async fn permit_for(&self, kind: IndexType) -> Result<BuildPermit<'_>> {
        let permits = if kind == IndexType::BTree {
            self.width.div_ceil(INDEX_BUILD_CONCURRENCY as u32)
        } else {
            self.width
        };
        let permit = self
            .permits
            .acquire_many(permits)
            .await
            .map_err(|_| OmniError::manifest_internal("maintenance budget closed"))?;
        Ok(BuildPermit {
            _permit: permit,
            _probe: crate::instrumentation::enter_optimize_step_probe().await,
        })
    }
}

impl Default for MaintenanceBudget {
    /// An index pass's budget: `INDEX_BUILD_CONCURRENCY` BTREE builds at once.
    fn default() -> Self {
        Self::new(INDEX_BUILD_CONCURRENCY)
    }
}

/// A staged index fold: the `CreateIndex` to commit detached, if any index
/// lagged and could be folded, and the columns whose vector delta could not
/// be trained.
#[derive(Default)]
pub struct StagedIndexFold {
    pub staged: Option<StagedWrite>,
    pub skipped: Vec<(String, String)>,
}

/// A staged index reconciliation: one `CreateIndex` holding the declared
/// indexes a table lacked and a whole rebuild of every lagging foldable
/// index, if either had work, the columns whose lagging index was rebuilt,
/// and the columns whose vector index could not be trained.
#[derive(Default)]
pub struct StagedIndexReconciliation {
    pub staged: Option<StagedWrite>,
    pub refreshed: Vec<RefreshedIndex>,
    pub skipped: Vec<(String, String)>,
}

/// A lagging index rebuilt whole over the current fragments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshedIndex {
    pub column: String,
    pub vector: bool,
    /// The family a rebuilt scalar index kept; `None` for a vector index.
    pub family: Option<ScalarIndexFamily>,
}

/// The name the engine gives a BITMAP, LABEL_LIST or NGRAM index on
/// `column`, and a String's BTREE beside its full-text index:
/// `{column}_{family}`. A same-batch companion builder cannot see another's
/// default name, so these are explicit.
pub(crate) fn scalar_index_name(column: &str, family: ScalarIndexFamily) -> String {
    format!("{column}_{}", family.as_str())
}

/// The Lance metric a field's declared distance names: Lance's `l2` is the
/// sum of squared differences, its `cosine` is `1 - cos` and its `dot` is
/// `1 - dot` (`lance_linalg::distance`), the values the RFC's table states.
pub(crate) fn metric_type(distance: VectorDistance) -> MetricType {
    match distance {
        VectorDistance::L2 => MetricType::L2,
        VectorDistance::Cosine => MetricType::Cosine,
        VectorDistance::Dot => MetricType::Dot,
    }
}

/// The distance a vector index segment scores every row of each partition
/// it searches by exactly: IVF with unquantized vectors (IVF_FLAT) and the
/// L2, cosine or dot metric, the only vector index the engine builds. `None`
/// for a segment with quantized vectors (PQ, SQ, RQ), an HNSW graph or
/// another metric, which approximate or rank differently, and for one whose
/// details are empty: Lance infers missing details when it loads indices,
/// and an empty value left after that is unknown, not the proto defaults
/// (L2, no compression) it would decode to. Details carrying a field this
/// Lance does not know are not exact either: the decoder drops the field,
/// which may be a newer sub-index (an IVF_VAMANA_FLAT index adds
/// `vamana_index_config`, lance#10318), so the re-encoded details must be
/// as long as the stored ones.
pub(crate) fn exact_vector_index_distance(index: &IndexMetadata) -> Option<VectorDistance> {
    use lance_index::pb::{
        VectorIndexDetails, VectorMetricType, vector_index_details::Compression,
    };
    let details = index.index_details.as_ref()?;
    if details.value.is_empty() || !crate::dataset_index::is_vector_index(index) {
        return None;
    }
    let decoded = details.to_msg::<VectorIndexDetails>().ok()?;
    if prost::Message::encoded_len(&decoded) != details.value.len() {
        return None;
    }
    if decoded.hnsw_index_config.is_some()
        || !matches!(decoded.compression, None | Some(Compression::Flat(_)))
    {
        return None;
    }
    match VectorMetricType::try_from(decoded.metric_type).ok()? {
        VectorMetricType::L2 => Some(VectorDistance::L2),
        VectorMetricType::Cosine => Some(VectorDistance::Cosine),
        VectorMetricType::Dot => Some(VectorDistance::Dot),
        _ => None,
    }
}

/// Whether every vector index segment keyed on `column` of `dataset` ranks
/// exactly by `distance` ([`exact_vector_index_distance`]); true when no
/// vector index covers the column, since Lance then scores every row flat.
pub(crate) async fn vector_indexes_rank_exactly(
    dataset: &Dataset,
    column: &str,
    distance: VectorDistance,
) -> Result<bool> {
    let Some(field) = dataset.schema().field(column) else {
        return Ok(true);
    };
    let indices = dataset.load_indices().await.map_err(OmniError::storage)?;
    Ok(indices
        .iter()
        .filter(|index| !is_system_index(index))
        .filter(|index| index.fields.first() == Some(&field.id))
        .filter(|index| {
            index.index_details.is_none() || crate::dataset_index::is_vector_index(index)
        })
        .all(|index| exact_vector_index_distance(index) == Some(distance)))
}

/// The name `spec`'s build takes when the engine names it: a companion
/// BTREE's explicit name, and `{column}_{family}` for a BITMAP, LABEL_LIST or
/// NGRAM ([`scalar_index_name`]). A build under Lance's default name avoids
/// the names present, and a full-text or vector build replaces by column.
fn name_a_build_takes(spec: &IndexBuildSpec) -> Option<String> {
    match spec {
        IndexBuildSpec::BTree { name, .. } => name.clone(),
        IndexBuildSpec::Scalar { column, family } => Some(scalar_index_name(column, *family)),
        IndexBuildSpec::FullText { .. } | IndexBuildSpec::Vector { .. } => None,
    }
}

/// The segments one index batch adds and the segments they replace, all
/// built from one pinned version and wrapped in one `CreateIndex`.
#[derive(Default)]
struct IndexBatch {
    new_indices: Vec<IndexMetadata>,
    removed_indices: Vec<IndexMetadata>,
}

impl IndexBatch {
    /// Add `other`, built from the same version. Two builders that produce
    /// one name would publish two definitions of one index; a segment both
    /// replace is removed once.
    fn extend(&mut self, other: IndexBatch) -> Result<()> {
        for index in &other.new_indices {
            if self.new_indices.iter().any(|new| new.name == index.name) {
                return Err(OmniError::manifest_internal(format!(
                    "index batch produced duplicate index name '{}'",
                    index.name
                )));
            }
        }
        self.new_indices.extend(other.new_indices);
        for index in other.removed_indices {
            if !self
                .removed_indices
                .iter()
                .any(|removed| removed.uuid == index.uuid)
            {
                self.removed_indices.push(index);
            }
        }
        Ok(())
    }

    fn stage(self, read_version: u64) -> Option<StagedWrite> {
        (!self.new_indices.is_empty()).then(|| {
            let transaction = TransactionBuilder::new(
                read_version,
                Operation::CreateIndex {
                    new_indices: self.new_indices,
                    removed_indices: self.removed_indices,
                },
            )
            .build();
            StagedWrite::new(transaction, Vec::new(), Vec::new())
        })
    }
}

/// A staged compaction: the `Rewrite` to commit detached and the metrics its
/// tasks reported.
pub struct StagedCompaction {
    pub staged: StagedWrite,
    pub metrics: CompactionMetrics,
}

/// Whether `fragment` still physically stores a column the current schema no
/// longer has: a field id that one of its data or overlay files lists and
/// `live` (the schema's field ids) lacks. A metadata-only drop keeps the
/// dropped id in every file that also holds a surviving column; a file
/// holding no surviving column leaves the fragment with the drop. Lance's
/// overlay tombstone is negative and names no column, and a Blob-v2 column is
/// listed by its own id, never by its descriptor children's, so a table
/// without a dropped column never matches. Manifest metadata only.
fn fragment_holds_dropped_column(fragment: &Fragment, live: &HashSet<i32>) -> bool {
    fragment
        .files
        .iter()
        .chain(fragment.overlays.iter().map(|overlay| &overlay.data_file))
        .any(|file| file.fields.iter().any(|id| *id >= 0 && !live.contains(id)))
}

/// The metadata-only commits of one table's schema evolution, planned once by
/// [`TableStore::plan_schema_evolution`] from the dataset's manifest alone and
/// consumed step by step by [`TableStore::stage_schema_evolution`].
#[derive(Debug, Clone)]
pub struct SchemaEvolution {
    /// Renames and drops: the surviving columns in target order, committed as
    /// `Operation::Project`. `None` when no column is renamed, dropped or
    /// otherwise changed.
    project: Option<LanceSchema>,
    /// Additions: the complete target schema, committed as `Operation::Merge`
    /// over the unchanged fragments. `None` when no column is added.
    merge: Option<LanceSchema>,
    /// The `(field id, name)` columns, in order, of the dataset the next step
    /// must be staged against: the planned base, then each step's result.
    expected: Vec<(i32, String)>,
    /// #721: a column goes from nullable to required, so the `Project` commit
    /// must not preserve nullability. The caller has judged that no live row
    /// holds a null.
    tightens: bool,
    /// #721: fragments whose deleted rows still hold a null in a column the
    /// evolution makes required. They are rewritten, deletions materialized,
    /// before the `Project` ([`TableStore::stage_fragment_rewrite`]).
    purge_fragments: Vec<u64>,
}

impl SchemaEvolution {
    /// Record the fragments to rewrite before the evolution's first step.
    pub(crate) fn set_purge_fragments(&mut self, fragments: Vec<u64>) {
        self.purge_fragments = fragments;
    }

    /// Take the fragments to rewrite; empty after the first call.
    pub(crate) fn take_purge_fragments(&mut self) -> Vec<u64> {
        std::mem::take(&mut self.purge_fragments)
    }
}

/// #721: what the stored rows of a table say about a schema promotion.
#[derive(Debug, Default)]
pub(crate) struct PromotionCheck {
    /// The first rule a live row breaks, with its stable code.
    pub(crate) violation: Option<String>,
    /// Fragments whose deleted rows hold a null in a column about to become
    /// required, sorted. No live row of them holds one.
    pub(crate) purge_fragments: Vec<u64>,
}

/// A schema's columns as `(field id, name)` in pre-order: the identity a
/// staged evolution step checks its dataset against.
fn schema_columns(schema: &LanceSchema) -> Vec<(i32, String)> {
    schema
        .fields_pre_order()
        .map(|field| (field.id, field.name.clone()))
        .collect()
}

#[derive(Debug, Clone)]
pub struct StagedWrite {
    transaction: Transaction,
    commit_metadata: StagedCommitMetadata,
    /// Exact ids carried by a production strict-insert batch. Kept only until
    /// commit so an effect-free substrate conflict can be re-probed against
    /// fresh manifest authority before it is normalized to `KeyConflict`.
    /// Fragments to surface alongside the committed manifest in
    /// `Scanner::with_fragments(committed - removed + new)`. For
    /// `Operation::Append` these are the freshly-appended fragments. For
    /// `Operation::Update` (merge_insert) these are
    /// `updated_fragments + new_fragments` (rewrites + freshly-inserted
    /// rows).
    new_fragments: Vec<Fragment>,
    /// Fragment IDs that this staged write supersedes. The committed
    /// manifest must filter these out before being combined with
    /// `new_fragments` for read-your-writes scans, otherwise rewrites
    /// yield duplicate rows. Empty for `stage_append` (`Operation::Append`
    /// adds without removing anything); populated from
    /// `Operation::Update.removed_fragment_ids` for keyed writes.
    removed_fragment_ids: Vec<u64>,
    /// Rows `stage_delete` removes, as Lance's delete scan counted them while
    /// staging. `None` for every other effect, including `stage_delete_rows`,
    /// whose rows the caller supplies and Lance does not count.
    deleted_rows: Option<u64>,
}

#[derive(Debug, Clone, Default)]
struct StagedCommitMetadata {
    affected_rows: Option<RowAddrTreeMap>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StagedCommitMode {
    Generic,
    EffectFreeExact,
}

impl StagedCommitMetadata {
    fn affected_rows(affected_rows: Option<RowAddrTreeMap>) -> Self {
        Self { affected_rows }
    }
}

/// One Lance detached commit of `transaction` on `ds`: no conflict pass, no
/// HEAD movement, no auto-cleanup.
async fn commit_detached(
    ds: Arc<Dataset>,
    transaction: Transaction,
    affected_rows: Option<RowAddrTreeMap>,
) -> Result<Dataset> {
    let mut builder = crate::lance_commit::commit_builder(ds)
        .with_skip_auto_cleanup(true)
        .with_detached(true);
    if let Some(affected_rows) = affected_rows {
        builder = builder.with_affected_rows(affected_rows);
    }
    // A detached commit is unreachable until a manifest names it, so its
    // failure is definite for the graph whatever its storage cause.
    builder
        .execute(transaction)
        .await
        .map_err(|error| OmniError::storage(error).unpublished())
}

/// After a detached commit lands, and before anything publishes it: prove
/// that every object the committed version added on `base` is still on the
/// store and protected from `cleanup`'s orphan rule
/// (`collector::verify_staged_objects`). Every table effect of an online
/// writer passes here, through [`TableStore::commit_staged_detached`] or
/// [`TableStore::commit_full_text_declarations`]; a refusal leaves the
/// detached version as unpublished staging and the graph unchanged. The
/// offline `omnigraph upgrade` conversion of `__manifest` stages and commits
/// attached, without this check: its graph refuses every other opener, so no
/// `cleanup` can run between its two steps.
async fn verify_committed_objects(
    base: &Dataset,
    committed: &Dataset,
    transactions: &[Transaction],
) -> Result<()> {
    let transactions: Vec<&Transaction> = transactions.iter().collect();
    // Whatever stops the check, nothing is published: an opaque failure of
    // it carries that evidence from here.
    crate::db::omnigraph::collector::verify_staged_objects(base, committed, &transactions)
        .await
        .map_err(OmniError::unpublished)
}

/// The columns of `columns` that hold no full-text segment once `effect`
/// commits on `base` (or on `base` itself, with no effect). Decided from the
/// base and the operation as Lance's manifest build decides, never by reading
/// the new version's index section, so a write that keeps its segments pays
/// no extra request (Lance's commit loads the base's indexes anyway): an
/// `Overwrite` keeps no index, a `CreateIndex` replaces the ones it removes
/// with the ones it adds, and every other operation keeps at least one segment
/// of an index whose column stays in the schema, empty or not. A base without
/// an index section holds none. Columns resolve by field id in the schema the
/// version will have (an `Overwrite`, `Project` or `Merge` sets it), so a
/// renamed column keeps its index; a column that version lacks, such as one a
/// later step adds, is not reported.
async fn full_text_columns_without_segment(
    base: &Dataset,
    effect: Option<&Operation>,
    columns: &[FullTextColumn],
) -> Result<Vec<FullTextColumn>> {
    let schema = match effect {
        Some(
            Operation::Overwrite { schema, .. }
            | Operation::Project { schema, .. }
            | Operation::Merge { schema, .. },
        ) => schema,
        _ => base.schema(),
    };
    let present: Vec<(&FullTextColumn, i32)> = columns
        .iter()
        .filter_map(|column| schema.field(&column.column).map(|field| (column, field.id)))
        .collect();
    if present.is_empty() || matches!(effect, Some(Operation::Overwrite { .. })) {
        return Ok(present
            .into_iter()
            .map(|(column, _)| column.clone())
            .collect());
    }
    let (removed, added) = match effect {
        Some(Operation::CreateIndex {
            new_indices,
            removed_indices,
        }) => (
            removed_indices
                .iter()
                .map(|index| index.uuid)
                .collect::<HashSet<_>>(),
            new_indices.as_slice(),
        ),
        _ => (HashSet::new(), &[][..]),
    };
    let mut covered = HashSet::new();
    if base.manifest.index_section.is_some() {
        for index in base
            .load_indices()
            .await
            .map_err(OmniError::storage)?
            .iter()
            .filter(|index| !removed.contains(&index.uuid))
        {
            if is_full_text_index(index) {
                covered.extend(index.fields.iter().copied());
            }
        }
    }
    for index in added.iter().filter(|index| is_full_text_index(index)) {
        covered.extend(index.fields.iter().copied());
    }
    Ok(present
        .into_iter()
        .filter(|(_, id)| !covered.contains(id))
        .map(|(column, _)| column.clone())
        .collect())
}

// Sealed storage surface: the `new_fragments`/`removed_fragment_ids`
// accessors complete the staged-effect vocabulary.
#[allow(dead_code)]
impl StagedWrite {
    fn new(
        transaction: Transaction,
        new_fragments: Vec<Fragment>,
        removed_fragment_ids: Vec<u64>,
    ) -> Self {
        Self {
            transaction,
            commit_metadata: StagedCommitMetadata::default(),
            new_fragments,
            removed_fragment_ids,
            deleted_rows: None,
        }
    }

    fn with_commit_metadata(
        transaction: Transaction,
        commit_metadata: StagedCommitMetadata,
        new_fragments: Vec<Fragment>,
        removed_fragment_ids: Vec<u64>,
    ) -> Self {
        Self {
            transaction,
            commit_metadata,
            new_fragments,
            removed_fragment_ids,
            deleted_rows: None,
        }
    }

    fn with_deleted_rows(mut self, deleted_rows: u64) -> Self {
        self.deleted_rows = Some(deleted_rows);
        self
    }

    /// Rows a `stage_delete` removes, as Lance's delete scan counted them;
    /// `None` for any other effect, including `stage_delete_rows`.
    pub(crate) fn deleted_rows(&self) -> Option<u64> {
        self.deleted_rows
    }

    pub fn new_fragments(&self) -> &[Fragment] {
        &self.new_fragments
    }

    pub fn removed_fragment_ids(&self) -> &[u64] {
        &self.removed_fragment_ids
    }

    /// Identity Lance assigned when this effect was staged.
    pub fn transaction_identity(&self) -> StagedTransactionIdentity {
        StagedTransactionIdentity::from(&self.transaction)
    }

    /// Record the ids this delete removes on its transaction: inline up to
    /// [`DELETED_IDS_INLINE_MAX_BYTES`], above that in a table-relative object
    /// written before the commit and named by the transaction's uuid, so a
    /// rebound identity must be bound before this call; nothing above
    /// [`DELETED_IDS_SPILL_MAX_BYTES`].
    pub(crate) async fn record_deleted_ids(&mut self, ds: &Dataset, ids: &[String]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let encoded = serde_json::to_string(ids).map_err(|error| {
            OmniError::manifest_internal(format!("deleted ids are not serializable: {error}"))
        })?;
        if encoded.len() as u64 > DELETED_IDS_SPILL_MAX_BYTES {
            return Ok(());
        }
        let mut properties = self
            .transaction
            .transaction_properties
            .as_deref()
            .cloned()
            .unwrap_or_default();
        if encoded.len() <= DELETED_IDS_INLINE_MAX_BYTES {
            properties.insert(DELETED_IDS_PROPERTY.to_string(), encoded);
        } else {
            let relative = deleted_ids_spill_path(&self.transaction.uuid);
            let store = ds.object_store(None).await.map_err(OmniError::storage)?;
            store
                .put(
                    &table_relative_object_path(ds, &relative),
                    encoded.as_bytes(),
                )
                .await
                .map_err(OmniError::storage)?;
            properties.insert(DELETED_IDS_PATH_PROPERTY.to_string(), relative);
        }
        self.transaction.transaction_properties = Some(Arc::new(properties));
        Ok(())
    }

    /// Bind a pre-minted transaction identity to a transaction staged after a
    /// deferred branch fork. The operation and read version still come from
    /// Lance; only its otherwise-random UUID is replaced.
    pub(crate) fn bind_transaction_identity(
        &mut self,
        planned: &StagedTransactionIdentity,
    ) -> Result<()> {
        if self.transaction.read_version != planned.read_version {
            return Err(OmniError::manifest_internal(format!(
                "staged transaction read version {} does not match pre-minted recovery pin {}",
                self.transaction.read_version, planned.read_version
            )));
        }
        self.transaction.uuid.clone_from(&planned.uuid);
        Ok(())
    }
}

struct PreflightedExternalBlob {
    normalized_uri: NormalizedExternalBlobUri,
    store: Arc<lance::io::ObjectStore>,
    path: object_store::path::Path,
    object_size: u64,
    e_tag: Option<String>,
    version: Option<String>,
}

/// Why an external object's `HEAD` or `GET` gave no object: the URI resolves
/// to no store, or the store answered with an error.
enum ExternalObjectFault {
    Resolve(String),
    Store(object_store::Error),
}

impl ExternalObjectFault {
    fn text(&self) -> String {
        match self {
            Self::Resolve(text) => text.clone(),
            Self::Store(error) => error.to_string(),
        }
    }

    fn into_error(self, uri: &str) -> OmniError {
        OmniError::external_blob_source(uri, self.text())
    }

    /// The store's answer as a probe verdict: no object is `Missing`, a
    /// refused credential or action `Denied`, everything else `Error`.
    fn into_probe(self) -> ExternalSourceProbe {
        let text = self.text();
        match self {
            Self::Store(object_store::Error::NotFound { .. }) => ExternalSourceProbe::Missing(text),
            Self::Store(
                object_store::Error::PermissionDenied { .. }
                | object_store::Error::Unauthenticated { .. },
            ) => ExternalSourceProbe::Denied(text),
            Self::Resolve(_) | Self::Store(_) => ExternalSourceProbe::Error(text),
        }
    }
}

/// What one `load csv` source answers to the engine's probe
/// ([`TableStore::probe_external_source`]): the policy's authorization, the
/// `HEAD` every external read starts from, then one `GET` of the first byte
/// under the `If-Match` and version the load's reads carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalSourceProbe {
    /// The object is readable: its size, and whether the store named a
    /// version id that every read of it is pinned to.
    Readable { size: u64, versioned: bool },
    /// The policy refused the URI, or the store refused the credential or the
    /// action; the refusal as the policy or the store worded it.
    Denied(String),
    /// The store has no object at the URI.
    Missing(String),
    /// The URI resolves to no store, or the store answered otherwise (a
    /// timeout, an object replaced between the `HEAD` and the `GET`).
    Error(String),
}

/// The `HEAD` every external read starts from: the store and path the
/// registry resolves `normalized` to, then the object's metadata.
async fn head_external_object(
    registry: Arc<lance::io::ObjectStoreRegistry>,
    normalized: NormalizedExternalBlobUri,
) -> std::result::Result<PreflightedExternalBlob, ExternalObjectFault> {
    let uri = normalized.as_str().to_string();
    let (store, path) = lance::io::ObjectStore::from_uri_and_params(
        registry,
        &uri,
        &lance::io::ObjectStoreParams::default(),
    )
    .await
    .map_err(|error| ExternalObjectFault::Resolve(error.to_string()))?;
    crate::instrumentation::record_external_blob_probe();
    let meta = object_store::ObjectStoreExt::head(store.inner.as_ref(), &path)
        .await
        .map_err(ExternalObjectFault::Store)?;
    Ok(PreflightedExternalBlob {
        normalized_uri: normalized,
        store,
        path,
        object_size: meta.size,
        e_tag: meta.e_tag,
        version: meta.version,
    })
}

/// One external object as a `load csv` statement captured it: the bytes of
/// one response, with the size and the validators its metadata probe
/// reported and the read was bound to.
#[derive(Debug, Clone)]
pub(crate) struct CapturedSource {
    pub(crate) bytes: Arc<[u8]>,
    pub(crate) admission: Option<Arc<dyn std::fmt::Debug + Send + Sync>>,
    pub(crate) size: u64,
    pub(crate) e_tag: Option<String>,
    pub(crate) version: Option<String>,
}

fn external_object_changed(uri: &str) -> OmniError {
    OmniError::external_blob_source(
        uri,
        "the external object changed between its metadata probe and its read",
    )
}

/// One external object a `load csv` statement reads from: the probe's handle
/// (store, path, size, validators), so every read of a byte range is bound
/// to the incarnation the probe saw and a changed object refuses.
#[derive(Clone)]
pub(crate) struct ExternalSource {
    blob: Arc<PreflightedExternalBlob>,
}

impl std::fmt::Debug for ExternalSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalSource")
            .field("uri", &self.blob.normalized_uri.as_str())
            .field("size", &self.blob.object_size)
            .field("e_tag", &self.blob.e_tag)
            .finish()
    }
}

impl ExternalSource {
    pub(crate) fn size(&self) -> u64 {
        self.blob.object_size
    }

    pub(crate) fn uri(&self) -> &str {
        self.blob.normalized_uri.as_str()
    }

    /// `range` of the object as one response pinned to the probe's validators.
    pub(crate) async fn read_range(&self, range: std::ops::Range<u64>) -> Result<Arc<[u8]>> {
        self.blob.read_range_pinned(range).await
    }

    /// The whole object as one response pinned to the probe's validators,
    /// `admit` called with its size before the first payload byte.
    pub(crate) async fn read_whole(
        &self,
        max_bytes: u64,
        resource: &str,
        admit: impl FnOnce(u64) -> Result<()>,
    ) -> Result<CapturedSource> {
        self.blob
            .read_full_bounded(max_bytes, resource, admit)
            .await
    }
}

impl PreflightedExternalBlob {
    fn range_size(&self, offset: u64, length: Option<u64>) -> Result<u64> {
        let payload_size = match length {
            Some(length) => length,
            None => self.object_size.checked_sub(offset).ok_or_else(|| {
                OmniError::external_blob_source(
                    self.normalized_uri.as_str(),
                    format!(
                        "external Blob offset {offset} exceeds object size {}",
                        self.object_size
                    ),
                )
            })?,
        };
        let end = offset.checked_add(payload_size).ok_or_else(|| {
            OmniError::external_blob_source(
                self.normalized_uri.as_str(),
                "external Blob range overflows u64",
            )
        })?;
        if end > self.object_size {
            return Err(OmniError::external_blob_source(
                self.normalized_uri.as_str(),
                format!(
                    "external Blob range {offset}..{end} exceeds object size {}",
                    self.object_size
                ),
            ));
        }
        Ok(payload_size)
    }

    async fn read_full_bounded(
        &self,
        max_bytes: u64,
        resource: &str,
        admit: impl FnOnce(u64) -> Result<()>,
    ) -> Result<CapturedSource> {
        if self.object_size > max_bytes {
            return Err(OmniError::resource_limit(
                resource,
                max_bytes,
                self.object_size,
            ));
        }
        admit(self.object_size)?;
        let uri = self.normalized_uri.as_str();
        crate::instrumentation::external_payload_read_stall().await;
        let options = object_store::GetOptions {
            if_match: self.e_tag.clone(),
            version: self.version.clone(),
            ..Default::default()
        };
        let response = self
            .store
            .inner
            .get_opts(&self.path, options)
            .await
            .map_err(|error| match error {
                object_store::Error::Precondition { .. }
                | object_store::Error::NotModified { .. } => external_object_changed(uri),
                other => OmniError::external_blob_source(uri, other.to_string()),
            })?;
        let object_size = response.meta.size;
        if object_size != self.object_size
            || (self.e_tag.is_some() && response.meta.e_tag != self.e_tag)
        {
            return Err(external_object_changed(uri));
        }
        if response.range != (0..object_size) {
            return Err(OmniError::external_blob_source(
                uri,
                "external object response did not contain the whole object",
            ));
        }
        let capacity = usize::try_from(object_size)
            .map_err(|_| OmniError::resource_limit(resource, usize::MAX as u64, object_size))?;
        let mut bytes = Vec::with_capacity(capacity);
        let mut stream = response.into_stream();
        while let Some(chunk) = stream
            .try_next()
            .await
            .map_err(|error| OmniError::external_blob_source(uri, error.to_string()))?
        {
            let actual = (bytes.len() as u64).saturating_add(chunk.len() as u64);
            if actual > max_bytes {
                return Err(OmniError::resource_limit(resource, max_bytes, actual));
            }
            if actual > object_size {
                return Err(OmniError::external_blob_source(
                    uri,
                    "external object response exceeded its declared size",
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() != capacity {
            return Err(OmniError::external_blob_source(
                uri,
                "external object response ended before its declared size",
            ));
        }
        crate::instrumentation::record_blob_payload_read();
        crate::instrumentation::record_external_blob_payload_read();
        Ok(CapturedSource {
            bytes: bytes.into(),
            admission: None,
            size: object_size,
            e_tag: self.e_tag.clone(),
            version: self.version.clone(),
        })
    }

    async fn read_full(&self) -> Result<Arc<[u8]>> {
        let uri = self.normalized_uri.as_str().to_string();
        if self.object_size == 0 {
            return Ok(Arc::<[u8]>::from([]));
        }
        let end = usize::try_from(self.object_size).map_err(|_| {
            OmniError::resource_limit(
                "external Blob object bytes",
                usize::MAX as u64,
                self.object_size,
            )
        })?;
        crate::instrumentation::external_payload_read_stall().await;
        let bytes = self
            .store
            .read_one_range(&self.path, 0..end)
            .await
            .map_err(|error| OmniError::external_blob_source(&uri, error.to_string()))?;
        crate::instrumentation::record_blob_payload_read();
        crate::instrumentation::record_external_blob_payload_read();
        Ok(Arc::<[u8]>::from(bytes.as_ref()))
    }

    /// `range` as one `get_opts` request under the probe's `If-Match` and
    /// version, the store's answer as given.
    async fn get_range_pinned(
        &self,
        range: std::ops::Range<u64>,
    ) -> std::result::Result<object_store::GetResult, object_store::Error> {
        crate::instrumentation::external_payload_read_stall().await;
        let options = object_store::GetOptions {
            if_match: self.e_tag.clone(),
            version: self.version.clone(),
            range: Some(object_store::GetRange::Bounded(range)),
            ..Default::default()
        };
        self.store.inner.get_opts(&self.path, options).await
    }

    /// `range` as one `get_opts` response under the probe's `If-Match` and
    /// version, its size, validator and range checked against the probe; a
    /// local object's range is one blocking read, never the 8 KiB chunk stream.
    async fn read_range_pinned(&self, range: std::ops::Range<u64>) -> Result<Arc<[u8]>> {
        let uri = self.normalized_uri.as_str();
        let length = range.end.checked_sub(range.start).ok_or_else(|| {
            OmniError::external_blob_source(
                uri,
                format!("external Blob range {range:?} is reversed"),
            )
        })?;
        self.range_size(range.start, Some(length))?;
        if length == 0 {
            return Ok(Arc::<[u8]>::from([]));
        }
        let capacity = usize::try_from(length).map_err(|_| {
            OmniError::external_blob_source(uri, "external Blob range does not fit usize")
        })?;
        let response = self
            .get_range_pinned(range.clone())
            .await
            .map_err(|error| match error {
                object_store::Error::Precondition { .. }
                | object_store::Error::NotModified { .. } => external_object_changed(uri),
                other => OmniError::external_blob_source(uri, other.to_string()),
            })?;
        if response.meta.size != self.object_size
            || (self.e_tag.is_some() && response.meta.e_tag != self.e_tag)
        {
            return Err(external_object_changed(uri));
        }
        if response.range != range {
            return Err(OmniError::external_blob_source(
                uri,
                format!(
                    "external object response covered {:?} of the {range:?} requested",
                    response.range
                ),
            ));
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|error| OmniError::external_blob_source(uri, error.to_string()))?;
        if bytes.len() != capacity {
            return Err(OmniError::external_blob_source(
                uri,
                format!(
                    "external object response held {} bytes of the {capacity} requested",
                    bytes.len()
                ),
            ));
        }
        crate::instrumentation::record_blob_payload_read();
        crate::instrumentation::record_external_blob_payload_read();
        Ok(Arc::<[u8]>::from(bytes.as_ref()))
    }

    async fn read_range(&self, offset: u64, length: Option<u64>) -> Result<Arc<[u8]>> {
        let payload_size = self.range_size(offset, length)?;
        let end_u64 = offset.checked_add(payload_size).ok_or_else(|| {
            OmniError::external_blob_source(
                self.normalized_uri.as_str(),
                "external Blob range overflows u64",
            )
        })?;
        if end_u64 > self.object_size {
            return Err(OmniError::external_blob_source(
                self.normalized_uri.as_str(),
                format!(
                    "external Blob range {offset}..{end_u64} exceeds object size {}",
                    self.object_size
                ),
            ));
        }
        if offset == 0 && end_u64 == self.object_size {
            return self.read_full().await;
        }
        if payload_size == 0 {
            return Ok(Arc::<[u8]>::from([]));
        }
        let start = usize::try_from(offset).map_err(|_| {
            OmniError::external_blob_source(
                self.normalized_uri.as_str(),
                "external Blob range start does not fit usize",
            )
        })?;
        let end = usize::try_from(end_u64).map_err(|_| {
            OmniError::external_blob_source(
                self.normalized_uri.as_str(),
                "external Blob range end does not fit usize",
            )
        })?;
        let bytes = self
            .store
            .read_one_range(&self.path, start..end)
            .await
            .map_err(|error| {
                OmniError::external_blob_source(self.normalized_uri.as_str(), error.to_string())
            })?;
        crate::instrumentation::record_blob_payload_read();
        crate::instrumentation::record_external_blob_payload_read();
        Ok(Arc::<[u8]>::from(bytes.as_ref()))
    }
}

/// Effect-free, operation-wide proof for every external Blob URI admitted by
/// an input batch. Entries retain the shared object-store client and exact
/// observed size so keyed materialization does not repeat setup or HEAD.
#[derive(Clone, Default)]
pub(crate) struct ExternalBlobPreflight {
    // The proof is cloned into bounded lazy materialization streams. Share its
    // admitted aliases instead of cloning up to 32 MiB of URI metadata for
    // every planning/publish pass.
    by_input: Arc<HashMap<String, Arc<PreflightedExternalBlob>>>,
}

pub(crate) type ExternalBlobPayloadCache = HashMap<(String, u64, Option<u64>), Arc<[u8]>>;

/// The managed payloads of one Blob column, in the order of the row ids given
/// to [`TableStore::managed_blob_payloads`]. The reader takes one per managed
/// descriptor and then calls `finish`.
pub(crate) struct ManagedBlobPayloads<'a> {
    column_name: &'a str,
    stream: Option<ReadBlobsStream>,
}

impl ManagedBlobPayloads<'_> {
    /// The next managed payload, which must be `length` bytes long.
    pub(crate) async fn next(&mut self, length: u64) -> Result<bytes::Bytes> {
        let column_name = self.column_name;
        let next = match self.stream.as_mut() {
            Some(stream) => stream.try_next().await.map_err(OmniError::storage)?,
            None => None,
        };
        let data = next
            .ok_or_else(|| {
                OmniError::blob_integrity(format!(
                    "managed Blob read of '{column_name}' lost alignment with its managed rows"
                ))
            })?
            .data
            .ok_or_else(|| {
                OmniError::blob_integrity(format!(
                    "managed Blob read of '{column_name}' returned null for a managed descriptor"
                ))
            })?;
        if data.len() as u64 != length {
            return Err(OmniError::blob_integrity(format!(
                "managed Blob read of '{column_name}' observed managed length {}, descriptor recorded {length}",
                data.len()
            )));
        }
        crate::instrumentation::record_blob_payload_read();
        Ok(data)
    }

    /// Refuse a read that returned more payloads than managed descriptors.
    pub(crate) async fn finish(mut self) -> Result<()> {
        if let Some(stream) = self.stream.as_mut()
            && stream
                .try_next()
                .await
                .map_err(OmniError::storage)?
                .is_some()
        {
            return Err(OmniError::blob_integrity(format!(
                "managed Blob read of '{}' produced extra managed blobs",
                self.column_name
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct ExternalBlobRangeRequest {
    uri: String,
    offset: u64,
    length: Option<u64>,
}

/// Descriptor-only accounting for the exact persisted Blob cells a branch
/// merge will carry. The first pass stores only bounded external requests and
/// a scalar managed-byte total; it never retains source rows or payloads.
#[derive(Debug, Default)]
pub(crate) struct PersistedBlobSelection {
    managed_payload_bytes: u64,
    external: Vec<ExternalBlobRangeRequest>,
    retained_uri_metadata_bytes: u64,
}

impl PersistedBlobSelection {
    pub(crate) fn include_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        append_persisted_blob_selection(self, batch)
    }

    pub(crate) fn external_cell_count(&self) -> usize {
        self.external.len()
    }

    fn push_external(&mut self, uri: String, offset: u64, length: Option<u64>) -> Result<()> {
        let next_count = self.external.len().checked_add(1).ok_or_else(|| {
            OmniError::manifest_internal("external Blob reference count overflow")
        })?;
        if next_count > KEYED_WRITE_MAX_ROWS {
            return Err(OmniError::resource_limit(
                EXTERNAL_BLOB_REFERENCE_RESOURCE,
                KEYED_WRITE_MAX_ROWS as u64,
                next_count as u64,
            ));
        }
        let retained = retained_string_bytes(&uri)?;
        let next_metadata = self
            .retained_uri_metadata_bytes
            .checked_add(retained)
            .ok_or_else(|| {
                OmniError::manifest_internal("external Blob URI metadata byte count overflow")
            })?;
        if next_metadata > KEYED_WRITE_MAX_BYTES {
            return Err(OmniError::resource_limit(
                EXTERNAL_BLOB_URI_METADATA_RESOURCE,
                KEYED_WRITE_MAX_BYTES,
                next_metadata,
            ));
        }
        self.retained_uri_metadata_bytes = next_metadata;
        self.external.push(ExternalBlobRangeRequest {
            uri,
            offset,
            length,
        });
        Ok(())
    }

    fn add_managed_payload(&mut self, length: u64) -> Result<()> {
        self.managed_payload_bytes =
            self.managed_payload_bytes
                .checked_add(length)
                .ok_or_else(|| {
                    OmniError::manifest_internal("materialized Blob payload byte count overflow")
                })?;
        Ok(())
    }

    pub(crate) fn materialized_payload_bytes(
        &self,
        preflight: &ExternalBlobPreflight,
    ) -> Result<u64> {
        self.external
            .iter()
            .try_fold(self.managed_payload_bytes, |total, request| {
                total
                    .checked_add(
                        preflight
                            .entry(&request.uri)?
                            .range_size(request.offset, request.length)?,
                    )
                    .ok_or_else(|| {
                        OmniError::manifest_internal(
                            "materialized Blob payload byte count overflow",
                        )
                    })
            })
    }
}

#[derive(Default)]
struct ExternalBlobMetadataBudget {
    bytes: u64,
}

impl ExternalBlobMetadataBudget {
    fn retain_string(&mut self, value: &str) -> Result<()> {
        self.retain_bytes(retained_string_bytes(value)?)
    }

    fn retain_bytes(&mut self, bytes: u64) -> Result<()> {
        let next = self.bytes.checked_add(bytes).ok_or_else(|| {
            OmniError::manifest_internal("external Blob URI metadata byte count overflow")
        })?;
        if next > KEYED_WRITE_MAX_BYTES {
            return Err(OmniError::resource_limit(
                EXTERNAL_BLOB_URI_METADATA_RESOURCE,
                KEYED_WRITE_MAX_BYTES,
                next,
            ));
        }
        self.bytes = next;
        Ok(())
    }
}

/// Bounded ownership for logical external-URI cells discovered after
/// last-write-wins folding. The source Arrow batches keep the original
/// strings; this collector charges its one retained copy before allocation so
/// an operation cannot build an unbounded URI vector and reject only later in
/// preflight.
#[derive(Default)]
pub(crate) struct ExternalBlobUriCollector {
    uris: Vec<String>,
    metadata: ExternalBlobMetadataBudget,
}

impl ExternalBlobUriCollector {
    pub(crate) fn include_batch(&mut self, batch: &RecordBatch) -> Result<std::ops::Range<usize>> {
        let start = self.uris.len();
        visit_external_blob_uris(batch, |uri| {
            let next_count = self.uris.len().checked_add(1).ok_or_else(|| {
                OmniError::manifest_internal("external Blob reference count overflow")
            })?;
            if next_count > KEYED_WRITE_MAX_ROWS {
                return Err(OmniError::resource_limit(
                    EXTERNAL_BLOB_REFERENCE_RESOURCE,
                    KEYED_WRITE_MAX_ROWS as u64,
                    next_count as u64,
                ));
            }
            self.metadata.retain_string(uri)?;
            self.uris.push(uri.to_owned());
            Ok(())
        })?;
        Ok(start..self.uris.len())
    }

    pub(crate) fn as_slice(&self) -> &[String] {
        &self.uris
    }

    fn into_vec(self) -> Vec<String> {
        self.uris
    }
}

fn retained_string_bytes(value: &str) -> Result<u64> {
    let bytes = value
        .len()
        .checked_add(std::mem::size_of::<String>())
        .ok_or_else(|| {
            OmniError::manifest_internal("external Blob URI metadata byte count overflow")
        })?;
    u64::try_from(bytes)
        .map_err(|_| OmniError::manifest_internal("external Blob URI metadata does not fit u64"))
}

impl ExternalBlobPreflight {
    fn entry(&self, uri: &str) -> Result<&Arc<PreflightedExternalBlob>> {
        self.by_input.get(uri).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "external Blob URI '{uri}' was not included in operation-wide preflight"
            ))
        })
    }

    /// Sum logical copied bytes with multiplicity. URI probes are deduplicated;
    /// payload reuse is separately bounded to one materialization batch. Two
    /// cells referencing the same object still become two managed values and
    /// therefore consume the operation budget twice.
    pub(crate) fn materialized_payload_bytes<T: AsRef<str>>(&self, uris: &[T]) -> Result<u64> {
        uris.iter().try_fold(0_u64, |total, uri| {
            total
                .checked_add(self.entry(uri.as_ref())?.object_size)
                .ok_or_else(|| {
                    OmniError::manifest_internal(
                        "materialized external Blob payload byte count overflow",
                    )
                })
        })
    }
}

#[derive(Debug, Clone)]
pub struct TableStore {
    root_uri: String,
    /// The graph's shared Lance `Session` (one per graph — LanceDB's
    /// one-session-per-connection pattern). Held non-optionally so every open
    /// this store performs attaches it; the read path's handle cache shares
    /// the same instance via `ReadCaches`.
    session: Arc<lance::session::Session>,
    /// Immutable graph-level resource policy. The default is deny; an engine
    /// builder replaces it before exposing the handle to writers.
    external_blob_policy: Arc<ExternalBlobPolicy>,
}

decide_seam! {
    /// The e_tag comparison in `open_at_entry_verified`. Skipping it simulates
    /// a store whose persisted table version metadata carries no e_tag. Tests
    /// combine it with `CHANGE_FEED_PRE_TABLE_OPEN` + a branch delete/recreate
    /// to prove the LOGICAL post-open head re-prove still refuses the
    /// replacement — the e_tag is defense-in-depth, not the load-bearing witness.
    pub static CHANGE_FEED_ETAG_WITNESS = ("change_feed.etag_witness", Unreachable, [Skip]);
}

impl TableStore {
    pub(crate) fn session(&self) -> Arc<lance::session::Session> {
        self.session.clone()
    }

    pub fn new(root_uri: &str, session: Arc<lance::session::Session>) -> Self {
        Self {
            root_uri: root_uri.trim_end_matches('/').to_string(),
            session,
            external_blob_policy: Arc::new(ExternalBlobPolicy::Deny),
        }
    }

    pub(crate) fn with_external_blob_policy(mut self, policy: ExternalBlobPolicy) -> Result<Self> {
        let policy = policy.validated()?;
        policy
            .ensure_disjoint_from_storage_root(&self.root_uri)
            .map_err(StorageRootConflict::into_error)?;
        self.external_blob_policy = Arc::new(policy);
        Ok(self)
    }

    /// Authorize, normalize, deduplicate, and probe every URI before any
    /// external payload read, target ref creation, table commit, or
    /// graph-visible effect. Scalar-only preparation may already have produced
    /// temporary in-memory or staged inputs. External sources retain their
    /// independent provider registry; a selected graph destination never
    /// overrides the source address or creates a cold client per row.
    pub(crate) async fn preflight_external_blob_uris(
        &self,
        uris: &[String],
    ) -> Result<ExternalBlobPreflight> {
        self.preflight_external_blob_uri_iter(uris.len(), uris.iter().map(String::as_str))
            .await
    }

    pub(crate) async fn preflight_persisted_blob_selection(
        &self,
        selection: &PersistedBlobSelection,
    ) -> Result<ExternalBlobPreflight> {
        self.preflight_external_blob_uri_iter(
            selection.external_cell_count(),
            selection
                .external
                .iter()
                .map(|request| request.uri.as_str()),
        )
        .await
    }

    async fn preflight_external_blob_uri_iter<'a>(
        &self,
        uri_count: usize,
        uris: impl IntoIterator<Item = &'a str>,
    ) -> Result<ExternalBlobPreflight> {
        if uri_count > KEYED_WRITE_MAX_ROWS {
            return Err(OmniError::resource_limit(
                EXTERNAL_BLOB_REFERENCE_RESOURCE,
                KEYED_WRITE_MAX_ROWS as u64,
                uri_count as u64,
            ));
        }

        // At peak the caller still retains its raw URI vector while this pass
        // owns one alias key per occurrence and two normalized strings per
        // distinct object (the grouping key and the eventual proof entry).
        // Charge every retained String slot plus bytes before cloning it.
        let mut metadata = ExternalBlobMetadataBudget::default();
        let mut pending: BTreeMap<String, (NormalizedExternalBlobUri, Vec<String>)> =
            BTreeMap::new();
        for uri in uris {
            // The caller's raw URI remains live and this pass retains one
            // alias copy. Reserve both before normalization allocates.
            metadata.retain_string(uri)?;
            metadata.retain_string(uri)?;
            let normalized = self.external_blob_policy.authorize(uri)?;
            if let Some((_, aliases)) = pending.get_mut(normalized.as_str()) {
                aliases.push(uri.to_string());
            } else {
                metadata.retain_string(normalized.as_str())?;
                metadata.retain_string(normalized.as_str())?;
                let normalized_uri = normalized.as_str().to_string();
                pending.insert(normalized_uri, (normalized, vec![uri.to_string()]));
            }
        }

        crate::instrumentation::record_external_blob_preflight_inputs(uri_count);
        let registry = crate::lance_access::external_source_registry(&self.session);
        let entries = futures::stream::iter(pending.into_values().map(|(normalized, aliases)| {
            let registry = Arc::clone(&registry);
            async move {
                let uri = normalized.as_str().to_string();
                let blob = head_external_object(registry, normalized)
                    .await
                    .map_err(|fault| fault.into_error(&uri))?;
                Ok::<_, OmniError>((aliases, Arc::new(blob)))
            }
        }))
        .buffer_unordered(EXTERNAL_BLOB_PROBE_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;

        let mut by_input = HashMap::with_capacity(uri_count);
        for (aliases, entry) in entries {
            for input in aliases {
                by_input.insert(input, Arc::clone(&entry));
            }
        }
        Ok(ExternalBlobPreflight {
            by_input: Arc::new(by_input),
        })
    }

    /// One external object for a `load csv` statement, probed and not read:
    /// authorized by the graph's external Blob policy, its size from the
    /// `HEAD` checked against `max_bytes` before any payload byte is read.
    /// Every read through the handle is bound to the version the probe
    /// reported (`If-Match` on its validator); an object that changed in
    /// between refuses as an external-source error. Shares the preflight the
    /// Blob ingress path runs, so every refusal the policy knows (`Deny`, a
    /// URI outside every base, a `file://` target escaping its base) is the
    /// same refusal here.
    pub(crate) async fn external_source(
        &self,
        uri: &str,
        max_bytes: u64,
        resource: &'static str,
    ) -> Result<ExternalSource> {
        let preflight = self.preflight_external_blob_uri_iter(1, [uri]).await?;
        let entry = preflight.by_input.get(uri).ok_or_else(|| {
            OmniError::manifest_internal("external object preflight dropped its one input")
        })?;
        if entry.object_size > max_bytes {
            return Err(OmniError::resource_limit(
                resource,
                max_bytes,
                entry.object_size,
            ));
        }
        Ok(ExternalSource {
            blob: Arc::clone(entry),
        })
    }

    /// One `load csv` source as the loader would meet it, no payload read: the
    /// policy's authorization, the `HEAD` every external read starts from,
    /// then one `GET` of the first byte under the `If-Match` and version the
    /// load's reads carry, so the store authorizes the exact requests a load
    /// sends. An empty object has no byte to read, so its `HEAD` alone
    /// answers. Nothing is parsed, staged or written.
    pub(crate) async fn probe_external_source(&self, uri: &str) -> ExternalSourceProbe {
        let normalized = match self.external_blob_policy.authorize(uri) {
            Ok(normalized) => normalized,
            Err(error @ OmniError::ExternalBlobPolicy { .. }) => {
                return ExternalSourceProbe::Denied(error.to_string());
            }
            Err(error) if crate::blob::file_target_is_missing(uri) => {
                return ExternalSourceProbe::Missing(error.to_string());
            }
            Err(error) => return ExternalSourceProbe::Error(error.to_string()),
        };
        let registry = crate::lance_access::external_source_registry(&self.session);
        let blob = match head_external_object(registry, normalized).await {
            Ok(blob) => blob,
            Err(fault) => return fault.into_probe(),
        };
        if blob.object_size > 0 {
            let bytes = match blob.get_range_pinned(0..1).await {
                Ok(response) => response.bytes().await,
                Err(error) => Err(error),
            };
            if let Err(error) = bytes {
                return ExternalObjectFault::Store(error).into_probe();
            }
        }
        ExternalSourceProbe::Readable {
            size: blob.object_size,
            versioned: blob.version.is_some(),
        }
    }

    // Sealed storage surface, pinned by name in tests/forbidden_apis.rs; no
    #[allow(dead_code)]
    pub fn root_uri(&self) -> &str {
        &self.root_uri
    }

    pub fn dataset_uri(&self, dataset_path: &str) -> String {
        format!("{}/{}", self.root_uri, dataset_path)
    }

    fn table_path_from_dataset_uri(&self, dataset_uri: &str) -> Result<String> {
        let prefix = format!("{}/", self.root_uri.trim_end_matches('/'));
        let table_path = dataset_uri
            .strip_prefix(&prefix)
            .map(|path| path.to_string())
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "dataset uri '{}' is not under root '{}'",
                    dataset_uri, self.root_uri
                ))
            })?;
        Ok(table_path
            .split_once("/tree/")
            .map(|(path, _)| path.to_string())
            .unwrap_or(table_path))
    }

    fn dataset_version_metadata(
        &self,
        dataset_uri: &str,
        ds: &Dataset,
    ) -> Result<TableVersionMetadata> {
        let table_path = self.table_path_from_dataset_uri(dataset_uri)?;
        TableVersionMetadata::from_dataset(&self.root_uri, &table_path, ds)
    }

    pub async fn open_snapshot_table(
        &self,
        snapshot: &Snapshot,
        type_key: &str,
    ) -> Result<Dataset> {
        snapshot.open_lance_dataset(type_key).await
    }

    pub async fn open_at_entry(&self, entry: &DatasetEntry) -> Result<Dataset> {
        open_dataset_entry(entry, &self.root_uri, Some(&self.session)).await
    }

    /// Open a table for change-feed enumeration, re-proving the branch
    /// incarnation after the physical open. The feed captures and proves a
    /// manifest snapshot, THEN opens the per-table datasets by (branch path,
    /// numeric version) — a window in which a named branch delete/recreate at
    /// the same path and version would retarget the open to the replacement
    /// branch's rows. For a named-branch entry this opens cache-bypassing (so a
    /// stale warm handle cannot mask the retarget) and requires the opened
    /// dataset's manifest e_tag to match the entry's recorded incarnation; a
    /// mismatch fails closed. Main entries cannot undergo branch-name ABA and
    /// use the warm path unchanged.
    pub async fn open_at_entry_verified(&self, entry: &DatasetEntry) -> Result<Dataset> {
        if entry.native_dataset_branch.is_none() {
            return self.open_at_entry(entry).await;
        }
        let fresh = crate::lance_access::statement_session(self.session.store_registry(), 0, 0);
        let dataset = match open_dataset_entry(entry, &self.root_uri, Some(&fresh)).await {
            Ok(dataset) => dataset,
            Err(error @ OmniError::HistoricalVersionReclaimed { .. }) => {
                // Cleanup can reclaim a pinned version of a live fork (a
                // retention gap), but a fork whose ref is gone altogether was
                // reclaimed with its deleted branch; under incarnation-suffixed
                // refs the branch may already live on elsewhere. Prove absence
                // from the ref listing; any other failure keeps its own class.
                if self.named_fork_is_absent(entry).await? {
                    return Err(OmniError::manifest(format!(
                        "change feed table '{}' has no persisted native-branch incarnation \
                         witness at the reopened dataset; the branch was deleted and \
                         recreated during the poll",
                        entry.type_key,
                    )));
                }
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        // Defense-in-depth only: the e_tag is not a sufficient native-branch
        // incarnation witness (a store may persist none, and equality is a
        // content heuristic, not identity). The load-bearing witness is the
        // LOGICAL post-open head re-prove in `plan_intervals`
        // (`reprove_named_branch_heads`), which is store-independent. The
        // failpoint seam simulates the e_tag-less-store configuration so tests
        // can prove the logical witness alone refuses a branch delete/recreate.
        let etag_witness_unavailable = skip(&CHANGE_FEED_ETAG_WITNESS);
        if !etag_witness_unavailable && !entry.version_metadata.witnesses(&dataset) {
            return Err(OmniError::manifest(format!(
                "change feed table '{}' has no persisted native-branch incarnation \
                 witness at the reopened dataset; the branch was deleted and \
                 recreated during the poll",
                entry.type_key,
            )));
        }
        Ok(dataset)
    }

    /// Whether a named fork the accepted snapshot places on `entry` no longer
    /// exists as a ref on its table dataset. Absence is proven from the ref
    /// listing so a transient or permission failure surfaces as itself rather
    /// than as a branch-lifecycle conclusion.
    pub(crate) async fn named_fork_is_absent(&self, entry: &DatasetEntry) -> Result<bool> {
        let Some(native) = entry.native_dataset_branch.as_deref() else {
            return Ok(false);
        };
        let uri = self.dataset_uri(&entry.dataset_path);
        let root = self.open_dataset_head(&uri, None).await?;
        let refs = crate::branch_control::list_branch_contents(&root).await?;
        Ok(!refs.contains_key(native))
    }

    pub async fn open_dataset_head(
        &self,
        dataset_uri: &str,
        branch: Option<&str>,
    ) -> Result<Dataset> {
        // Direct open by URI (O(1) latest-resolution). Routed through the one
        // opener so a cost test counts it via the per-query `table_wrapper`
        // (no-op in production — the task-local is unset, so this is exactly
        // `Dataset::open(uri)`).
        let ds = crate::instrumentation::open_dataset(
            dataset_uri,
            crate::instrumentation::VersionResolution::Latest,
            Some(&self.session),
            crate::instrumentation::table_wrapper(),
        )
        .await?;
        match branch {
            Some(branch) if branch != "main" => {
                ds.checkout_branch(branch).await.map_err(OmniError::storage)
            }
            _ => Ok(ds),
        }
    }

    /// Validate an original empty create for a non-destructive schema-apply retry.
    /// Returns whether its complete Arrow schema already matches the desired one.
    pub async fn validate_initial_empty_table(
        &self,
        ds: &Dataset,
        desired: &SchemaRef,
    ) -> Result<bool> {
        if ds.version().version != 1
            || !ds.manifest().uses_stable_row_ids()
            || ds.manifest().data_storage_format.lance_file_format()
                != LanceFileVersion::V2_2.resolve()
            || ds
                .manifest()
                .fragments
                .iter()
                .any(|fragment| fragment.physical_rows != Some(0))
        {
            return Err(OmniError::manifest_conflict(format!(
                "schema apply cannot reuse '{}': expected an original empty version-one table",
                ds.uri()
            )));
        }
        let transaction = ds.read_transaction().await.map_err(OmniError::storage)?;
        if !transaction.is_some_and(|transaction| {
            transaction.read_version == 0
                && matches!(transaction.operation, Operation::Overwrite { .. })
        }) {
            return Err(OmniError::manifest_conflict(format!(
                "schema apply cannot reuse '{}': version one is not an original create",
                ds.uri()
            )));
        }
        let actual = arrow_schema::Schema::from(ds.schema());
        Ok(&actual == desired.as_ref())
    }

    /// List the named Lance branches present on the dataset at `dataset_uri`.
    /// The `cleanup` orphan reconciler diffs this against the manifest branch
    /// set to find orphaned per-table forks. `main`/default is not a named
    /// branch and never appears here.
    pub async fn list_native_branches(&self, dataset_uri: &str) -> Result<Vec<String>> {
        let ds = crate::instrumentation::open_dataset(
            dataset_uri,
            crate::instrumentation::VersionResolution::Latest,
            Some(&self.session),
            crate::instrumentation::table_wrapper(),
        )
        .await?;
        let branches = crate::branch_control::list_branch_contents(&ds).await?;
        Ok(branches.into_keys().collect())
    }

    /// Idempotently drop `branch` from the dataset at `dataset_uri`.
    ///
    /// This tolerates an already-absent branch — pinned Lance's native
    /// `force_delete_branch` treats both a missing contents ref and a missing
    /// `tree/{branch}/` directory as success, while OmniGraph also normalizes a
    /// raced `RefNotFound` / `NotFound` around the non-atomic contents delete.
    /// Safe to call on a possibly-orphaned or already-reclaimed fork.
    ///
    /// A branch that still has referencing descendants (`RefConflict`) or a
    /// live physical path-child is NOT tolerated: those are real ordering
    /// errors. The graph namespace prevents new path-prefix overlaps; surfacing
    /// legacy ones keeps cleanup from falsely reporting a reclaim Lance skipped.
    /// Used by the explicit `cleanup` orphan reconciler.
    pub async fn force_delete_branch(&self, dataset_uri: &str, branch: &str) -> Result<()> {
        let mut ds = crate::instrumentation::open_dataset(
            dataset_uri,
            crate::instrumentation::VersionResolution::Latest,
            Some(&self.session),
            crate::instrumentation::table_wrapper(),
        )
        .await?;
        crate::branch_control::force_delete_branch_idempotent(&mut ds, branch).await
    }

    pub fn ensure_expected_version(
        &self,
        ds: &Dataset,
        type_key: &str,
        expected_version: u64,
    ) -> Result<()> {
        let actual = ds.version().version;
        if actual != expected_version {
            // Use the structured PublishedDatasetVersionMismatch variant so callers
            // (and the HTTP server) can match on details rather than parsing
            // the message. This drift is a publisher-style OCC failure: the
            // caller's pre-write view of the table version is stale relative
            // to the on-disk Lance head.
            return Err(OmniError::published_dataset_version_mismatch(
                type_key,
                expected_version,
                actual,
            ));
        }
        Ok(())
    }

    pub async fn scan_batches(&self, ds: &Dataset) -> Result<Vec<RecordBatch>> {
        self.scan(ds, None, None, None).await
    }

    /// Explicitly batch-bounded variant used by RFC-023's branch-adopt chain.
    /// Unlike the environment-controlled default scanner size, this ceiling is
    /// part of the chunk plan: one emitted batch becomes one strict keyed
    /// transaction.
    pub async fn scan_stream_for_rewrite_bounded(
        &self,
        ds: &Dataset,
        batch_rows: usize,
        batch_bytes: u64,
    ) -> Result<SendableRecordBatchStream> {
        if batch_rows == 0 || batch_bytes == 0 {
            return Err(OmniError::manifest_internal(
                "bounded rewrite stream requires non-zero row and byte ceilings",
            ));
        }
        let has_blob_columns = ds.schema().fields_pre_order().any(|field| field.is_blob());
        if has_blob_columns {
            let arrow_schema: SchemaRef = Arc::new(ds.schema().into());
            let raw: SendableRecordBatchStream =
                Self::scan_stream_with(ds, None, None, None, true, |scanner| {
                    // The byte cap sees compact blob descriptors, not payload.
                    // Materialize one descriptor row at a time; the downstream
                    // chunk assembler combines only writer-proven bounded rows.
                    scanner.batch_size(1);
                    scanner.batch_size_bytes(batch_bytes);
                    Ok(())
                })
                .await?
                .into();
            return Ok(self.materialize_blob_stream(ds.clone(), arrow_schema, raw, batch_bytes));
        }
        Ok(
            Self::scan_stream_with(ds, None, None, None, false, |scanner| {
                scanner.batch_size(batch_rows);
                scanner.batch_size_bytes(batch_bytes);
                Ok(())
            })
            .await?
            .into(),
        )
    }

    fn materialize_blob_stream(
        &self,
        ds: Dataset,
        schema: SchemaRef,
        raw: SendableRecordBatchStream,
        max_blob_bytes: u64,
    ) -> SendableRecordBatchStream {
        // Split to one row although the caller set `Scanner::batch_size(1)`:
        // the bound must not depend on which scan path Lance takes.
        let materialized = futures::stream::try_unfold(
            (raw, None::<RecordBatch>, 0_usize, ds, self.clone()),
            move |(mut raw, mut current, mut offset, ds, store)| async move {
                loop {
                    if let Some(batch) = current.as_ref()
                        && offset < batch.num_rows()
                    {
                        let row = batch.slice(offset, 1);
                        offset += 1;
                        let materialized = store
                            .materialize_blob_batch_with_limit(&ds, row, max_blob_bytes)
                            .await
                            .map_err(OmniError::into_datafusion_external)?;
                        return Ok(Some((materialized, (raw, current, offset, ds, store))));
                    }

                    match raw.try_next().await? {
                        Some(batch) => {
                            current = Some(batch);
                            offset = 0;
                        }
                        None => return Ok(None),
                    }
                }
            },
        );
        Box::pin(RecordBatchStreamAdapter::new(schema, materialized))
    }

    /// Branch-merge sibling that reuses normalized external payloads only
    /// within the caller's current bounded staging chunk.
    pub(crate) async fn materialize_blob_batch_bounded_with_preflight_cache(
        &self,
        ds: &Dataset,
        batch: RecordBatch,
        max_blob_bytes: u64,
        external_preflight: &ExternalBlobPreflight,
        external_payloads: &mut ExternalBlobPayloadCache,
    ) -> Result<RecordBatch> {
        let row_ids = batch
            .column_by_name("_rowid")
            .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| {
                OmniError::manifest_internal("expected _rowid column when materializing Blobs")
            })?
            .values()
            .to_vec();
        self.materialize_blob_batch_with_row_ids(
            ds,
            ds.schema(),
            batch,
            &row_ids,
            Some(max_blob_bytes),
            Some(external_preflight),
            Some(external_payloads),
        )
        .await
    }

    async fn materialize_blob_batch_with_limit(
        &self,
        ds: &Dataset,
        batch: RecordBatch,
        max_blob_bytes: u64,
    ) -> Result<RecordBatch> {
        let row_ids = batch
            .column_by_name("_rowid")
            .and_then(|col| col.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| {
                OmniError::manifest_internal("expected _rowid column when materializing blobs")
            })?
            .values()
            .iter()
            .copied()
            .collect::<Vec<_>>();

        self.materialize_blob_batch_with_row_ids(
            ds,
            ds.schema(),
            batch,
            &row_ids,
            Some(max_blob_bytes),
            None,
            None,
        )
        .await
    }

    /// Rebuild the Blob columns of `batch`, the `carried` projection of `ds`'s
    /// schema, from explicit stable `row_ids`: the sibling of
    /// `materialize_blob_batch_with_limit` for a predicate scan that omits Blobs.
    async fn materialize_blob_batch_with_row_ids(
        &self,
        ds: &Dataset,
        carried: &LanceSchema,
        batch: RecordBatch,
        row_ids: &[u64],
        max_blob_bytes: Option<u64>,
        supplied_external_preflight: Option<&ExternalBlobPreflight>,
        supplied_external_payloads: Option<&mut ExternalBlobPayloadCache>,
    ) -> Result<RecordBatch> {
        if batch.num_rows() != row_ids.len() {
            return Err(OmniError::manifest_internal(format!(
                "blob materialization row count {} does not match {} row ids",
                batch.num_rows(),
                row_ids.len()
            )));
        }

        let schema: SchemaRef = Arc::new(carried.into());
        let owned_external_preflight;
        let external_preflight = match supplied_external_preflight {
            Some(preflight) => {
                self.validate_persisted_blob_batch_preflight(
                    carried,
                    &batch,
                    max_blob_bytes,
                    preflight,
                )?;
                preflight
            }
            None => {
                owned_external_preflight = self
                    .preflight_persisted_blob_batch(carried, &batch, max_blob_bytes)
                    .await?;
                &owned_external_preflight
            }
        };
        // Payload reuse is scoped to this already-bounded materialized batch.
        // Keeping it out of ExternalBlobPreflight prevents a long branch merge
        // from retaining every distinct copied object for the operation's
        // lifetime.
        let mut owned_external_payloads = ExternalBlobPayloadCache::new();
        let external_payloads = supplied_external_payloads.unwrap_or(&mut owned_external_payloads);
        let mut columns = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let lance_field = lance::datatypes::Field::try_from(field.as_ref())
                .map_err(OmniError::lance_internal)?;
            let column = batch.column_by_name(field.name()).ok_or_else(|| {
                OmniError::manifest_internal(format!("batch missing column '{}'", field.name()))
            })?;
            if lance_field.is_blob() {
                let descriptions =
                    column
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .ok_or_else(|| {
                            OmniError::blob_integrity(format!(
                                "expected blob descriptions for '{}'",
                                field.name()
                            ))
                        })?;
                columns.push(
                    self.rebuild_blob_column(
                        ds,
                        field.name(),
                        descriptions,
                        row_ids,
                        external_preflight,
                        external_payloads,
                    )
                    .await?,
                );
            } else {
                columns.push(column.clone());
            }
        }

        RecordBatch::try_new(schema, columns).map_err(OmniError::arrow_internal)
    }

    async fn preflight_persisted_blob_batch(
        &self,
        carried: &LanceSchema,
        batch: &RecordBatch,
        max_blob_bytes: Option<u64>,
    ) -> Result<ExternalBlobPreflight> {
        let mut selection = PersistedBlobSelection::default();
        selection.include_batch(batch)?;
        let external = self.preflight_persisted_blob_selection(&selection).await?;
        self.validate_persisted_blob_batch_preflight(carried, batch, max_blob_bytes, &external)?;
        Ok(external)
    }

    fn validate_persisted_blob_batch_preflight(
        &self,
        carried: &LanceSchema,
        batch: &RecordBatch,
        max_blob_bytes: Option<u64>,
        external: &ExternalBlobPreflight,
    ) -> Result<()> {
        let total = self.persisted_blob_payload_bytes(carried, batch, external)?;
        if let Some(limit) = max_blob_bytes
            && total > limit
        {
            return Err(OmniError::resource_limit(
                MATERIALIZED_BLOB_PAYLOAD_BYTES,
                limit,
                total,
            ));
        }
        Ok(())
    }

    fn persisted_blob_payload_bytes(
        &self,
        carried: &LanceSchema,
        batch: &RecordBatch,
        external: &ExternalBlobPreflight,
    ) -> Result<u64> {
        let mut total = 0_u64;
        for field in carried.fields_pre_order().filter(|field| field.is_blob()) {
            let descriptions = batch
                .column_by_name(&field.name)
                .and_then(|column| column.as_any().downcast_ref::<StructArray>())
                .ok_or_else(|| {
                    OmniError::blob_integrity(format!(
                        "expected Blob descriptions for '{}'",
                        field.name
                    ))
                })?;
            let decoder = BlobDescriptorDecoder::try_new(descriptions)?;
            for row in 0..descriptions.len() {
                let bytes = match decoder.classify(row)? {
                    BlobDescriptor::Null => 0,
                    BlobDescriptor::Managed { length } => length,
                    BlobDescriptor::External {
                        uri,
                        offset,
                        length,
                    } => external.entry(&uri)?.range_size(offset, length)?,
                };
                total = total.checked_add(bytes).ok_or_else(|| {
                    OmniError::manifest_internal("materialized Blob payload byte count overflow")
                })?;
            }
        }
        Ok(total)
    }

    /// Name the carried cell behind an update scan's policy refusal: the first
    /// refused stored reference in the preflight's order (columns, then rows).
    /// `None` when none is refused, and the caller keeps its error.
    fn stored_external_blob_denial(
        &self,
        carried: &LanceSchema,
        batch: &RecordBatch,
        key_column: Option<&str>,
        table_key: &str,
    ) -> Option<OmniError> {
        let ids = batch
            .column_by_name(key_column?)?
            .as_any()
            .downcast_ref::<StringArray>()?;
        for field in carried.fields_pre_order().filter(|field| field.is_blob()) {
            let descriptions = batch
                .column_by_name(&field.name)?
                .as_any()
                .downcast_ref::<StructArray>()?;
            let decoder = BlobDescriptorDecoder::try_new(descriptions).ok()?;
            for row in 0..descriptions.len() {
                let BlobDescriptor::External { uri, .. } = decoder.classify(row).ok()? else {
                    continue;
                };
                if let Err(OmniError::ExternalBlobPolicy { uri, reason }) =
                    self.external_blob_policy.authorize(&uri)
                {
                    let reason = match self.external_blob_policy.as_ref() {
                        ExternalBlobPolicy::Deny => {
                            "the graph's external Blob policy admits no source".to_string()
                        }
                        ExternalBlobPolicy::Allow { .. } => reason,
                    };
                    return Some(OmniError::StoredExternalBlobDenied {
                        type_key: table_key.to_string(),
                        entity_id: ids.is_valid(row).then(|| ids.value(row))?.to_string(),
                        property: field.name.clone(),
                        uri,
                        reason,
                    });
                }
            }
        }
        None
    }

    /// Conservative pre-read size for a persisted descriptor batch. The raw
    /// one-row Arrow allocation already accounts every ordinary column and
    /// descriptor buffer; adding logical payload bytes may overestimate the
    /// smaller logical Blob descriptor, but cannot understate retained memory.
    pub(crate) fn predicted_materialized_blob_batch_bytes(
        &self,
        ds: &Dataset,
        batch: &RecordBatch,
        external: &ExternalBlobPreflight,
        max_blob_bytes: u64,
    ) -> Result<WriteBatchBytes> {
        let payload = self.persisted_blob_payload_bytes(ds.schema(), batch, external)?;
        if payload > max_blob_bytes {
            return Err(OmniError::resource_limit(
                MATERIALIZED_BLOB_PAYLOAD_BYTES,
                max_blob_bytes,
                payload,
            ));
        }
        let retained = u64::try_from(batch.get_array_memory_size()).map_err(|_| {
            OmniError::manifest_internal("persisted Blob batch memory size exceeds u64")
        })?;
        Ok(WriteBatchBytes {
            rows: retained,
            payload,
        })
    }

    async fn rebuild_blob_column(
        &self,
        ds: &Dataset,
        column_name: &str,
        descriptions: &StructArray,
        row_ids: &[u64],
        external_preflight: &ExternalBlobPreflight,
        external_payloads: &mut ExternalBlobPayloadCache,
    ) -> Result<ArrayRef> {
        let mut builder = BlobArrayBuilder::new(row_ids.len());
        let decoder = BlobDescriptorDecoder::try_new(descriptions)?;
        let mut descriptors = Vec::with_capacity(row_ids.len());
        let mut managed_row_ids = Vec::new();
        for (row, row_id) in row_ids.iter().enumerate() {
            let descriptor = decoder.classify(row)?;
            if matches!(descriptor, BlobDescriptor::Managed { .. }) {
                managed_row_ids.push(*row_id);
            }
            descriptors.push(descriptor);
        }

        let mut managed_blobs =
            Self::managed_blob_payloads(ds, column_name, managed_row_ids).await?;

        for descriptor in descriptors {
            match descriptor {
                BlobDescriptor::Null => builder.push_null().map_err(OmniError::lance_internal)?,
                BlobDescriptor::Managed { length } => {
                    builder
                        .push_bytes(managed_blobs.next(length).await?)
                        .map_err(OmniError::lance_internal)?;
                }
                BlobDescriptor::External {
                    uri,
                    offset,
                    length,
                } => {
                    let entry = external_preflight.entry(&uri)?;
                    let key = (entry.normalized_uri.as_str().to_string(), offset, length);
                    let bytes = match external_payloads.get(&key) {
                        Some(bytes) => Arc::clone(bytes),
                        None => {
                            let bytes = entry.read_range(offset, length).await?;
                            external_payloads.insert(key, Arc::clone(&bytes));
                            bytes
                        }
                    };
                    builder
                        .push_bytes(bytes.as_ref())
                        .map_err(OmniError::lance_internal)?;
                }
            }
        }

        managed_blobs.finish().await?;

        builder.finish().map_err(OmniError::lance_internal)
    }

    /// The one batched managed Blob read (`Dataset::read_blobs`): ordered,
    /// streamed, with the explicit I/O buffer. Materializing rewrites,
    /// export, the change-feed baseline, change images and entity reads all
    /// read managed payloads here. `managed_row_ids` must name managed rows
    /// only; Lance would resolve and read an external row.
    pub(crate) async fn managed_blob_payloads<'a>(
        ds: &Dataset,
        column_name: &'a str,
        managed_row_ids: Vec<u64>,
    ) -> Result<ManagedBlobPayloads<'a>> {
        let stream = if managed_row_ids.is_empty() {
            None
        } else {
            crate::instrumentation::record_blob_managed_batch_read();
            Some(
                Arc::new(ds.clone())
                    .read_blobs(column_name)
                    .map_err(OmniError::storage)?
                    .with_row_ids(managed_row_ids)
                    .preserve_order(true)
                    .with_io_buffer_size_bytes(BLOB_READ_IO_BUFFER_BYTES)
                    .try_into_stream()
                    .await
                    .map_err(OmniError::storage)?,
            )
        };
        Ok(ManagedBlobPayloads {
            column_name,
            stream,
        })
    }

    pub async fn scan_stream(
        ds: &Dataset,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
    ) -> Result<DatasetRecordBatchStream> {
        Self::scan_stream_with(ds, projection, filter, order_by, with_row_id, |_| Ok(())).await
    }

    /// Streaming scan with an explicit initial row estimate and approximate
    /// decoded-byte target. Lance composes the byte target with the row setting;
    /// neither setting is a hard limit, and Lance may emit a larger batch.
    /// Callers that retain or
    /// transform batches must charge the actual batch against their own hard
    /// budget instead of treating these scanner settings as admission.
    pub async fn scan_stream_bounded(
        ds: &Dataset,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
        batch_rows: usize,
        batch_bytes: u64,
    ) -> Result<DatasetRecordBatchStream> {
        if batch_rows == 0 || batch_bytes == 0 {
            return Err(OmniError::manifest_internal(
                "bounded scan requires non-zero row estimate and byte target",
            ));
        }
        Self::scan_stream_with(ds, projection, filter, order_by, with_row_id, |scanner| {
            scanner.batch_size(batch_rows);
            scanner.batch_size_bytes(batch_bytes);
            Ok(())
        })
        .await
    }

    /// INPUT CONTRACT: every `projection` name must exist in `ds`'s schema at
    /// its pinned version (`Scanner::project` errors typed otherwise);
    /// `filter`/`order_by` columns need not be projected (Lance
    /// late-materializes them); a caller whose consumers correlate rows must
    /// project the correlating column itself — compare `scan_with_pending`,
    /// which enforces that for its key column.
    pub fn scan_stream_with<F>(
        ds: &Dataset,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
        configure: F,
    ) -> BoxFuture<'static, Result<DatasetRecordBatchStream>>
    where
        F: FnOnce(&mut ScanTuning<'_>) -> Result<()>,
    {
        // Configure synchronously, then erase the scanner-execution future.
        // The storage and mutation futures are already deeply composed; making
        // every closure here another generic async layer pushes otherwise
        // ordinary integration-test crates past rustc's layout-query limit.
        let prepared =
            PreparedScan::configure(ds, projection, filter, order_by, with_row_id, configure);
        let dataset = ds.clone();
        Box::pin(async move {
            let prepared = prepared?;
            let has_ordering = prepared.has_ordering;
            let scanner = prepared.validated(&dataset).await?;
            if has_ordering {
                Self::execute_bounded_ordered_scan(
                    scanner,
                    LanceExecutionOptions {
                        use_spilling: true,
                        mem_pool_size: Some(ORDERED_SCAN_MEMORY_BYTES),
                        max_temp_directory_size: Some(ORDERED_SCAN_SCRATCH_BYTES),
                        batch_size: Some(ORDERED_SCAN_EXECUTION_BATCH_ROWS),
                        ..Default::default()
                    },
                )
                .await
            } else {
                scanner.try_into_stream().await.map_err(OmniError::storage)
            }
        })
    }

    /// A validated scan plan for execution under the caller's TaskContext.
    /// INPUT CONTRACT: that of [`Self::scan_stream_with`], without `order_by`:
    /// every `projection` name must exist in `ds`'s schema at its pinned version.
    pub(crate) fn scan_plan_with<F>(
        ds: &Dataset,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        with_row_id: bool,
        configure: F,
    ) -> BoxFuture<'static, Result<Arc<dyn ExecutionPlan>>>
    where
        F: FnOnce(&mut ScanTuning<'_>) -> Result<()>,
    {
        let prepared =
            PreparedScan::configure(ds, projection, filter, None, with_row_id, configure);
        let dataset = ds.clone();
        Box::pin(async move {
            let scanner = prepared?.validated(&dataset).await?;
            crate::instrumentation::record_scan_plan_built();
            scanner.create_plan().await.map_err(OmniError::storage)
        })
    }

    pub(crate) fn scan_plan_with_filter<F>(
        ds: &Dataset,
        projection: Option<&[&str]>,
        configure: F,
    ) -> BoxFuture<'static, Result<PlannedScan>>
    where
        F: FnOnce(&mut ScanTuning<'_>) -> Result<()>,
    {
        let prepared = PreparedScan::configure(ds, projection, None, None, false, configure);
        let dataset = ds.clone();
        Box::pin(async move {
            let scanner = prepared?.validated(&dataset).await?;
            crate::instrumentation::record_scan_plan_built();
            let plan = scanner.create_plan().await.map_err(OmniError::storage)?;
            let filter = scanner.get_expr_filter().map_err(OmniError::storage)?;
            Ok((plan, filter))
        })
    }

    async fn execute_bounded_ordered_scan(
        scanner: Scanner,
        options: LanceExecutionOptions,
    ) -> Result<DatasetRecordBatchStream> {
        // Lance permits LANCE_BYPASS_SPILLING to override even an explicit
        // option. Ordered graph scans fail closed instead of falling back to
        // an unbounded SortExec resident set.
        if !options.use_spilling() {
            return Err(OmniError::ResourceLimitExceeded {
                resource: "ordered_scan_spilling_disabled".to_string(),
                limit: 0,
                actual: 1,
            });
        }
        let memory_limit = options.mem_pool_size.ok_or_else(|| {
            OmniError::manifest_internal("ordered scan requires an explicit memory bound")
        })?;
        let scratch_limit = options.max_temp_directory_size.ok_or_else(|| {
            OmniError::manifest_internal("ordered scan requires an explicit scratch bound")
        })?;

        let input_batch_limit = sort_input_batch_bytes(memory_limit);
        let plan = scanner.create_plan().await.map_err(OmniError::storage)?;
        let plan = cap_sort_inputs_and_merge_partitions(plan, input_batch_limit)
            .map_err(OmniError::datafusion_internal)?;

        // Own one runtime context for this execution. Lance's general helper
        // caches contexts; after LRU eviction an active old context can coexist
        // with a new one, and a quota breach can poison the cached disk-usage
        // counter. Per-operation ownership makes the envelope and its cleanup
        // exact without maintaining another long-lived runtime view.
        let mut session_config = SessionConfig::new()
            .with_sort_spill_reservation_bytes(sort_spill_reservation_bytes(memory_limit))
            .with_spill_compression(SPILL_COMPRESSION);
        if let Some(target_partitions) = options.target_partition {
            session_config = session_config.with_target_partitions(target_partitions);
        }
        let runtime = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_max_temp_directory_size(scratch_limit),
            )
            .with_memory_pool(Arc::new(TrackConsumersPool::new(
                FairSpillPool::new(memory_limit as usize),
                NonZero::new(16).expect("16 is non-zero"),
            )))
            .build_arc()
            .map_err(OmniError::datafusion_internal)?;
        let session = SessionContext::new_with_config_rt(session_config, runtime);
        let mut state = session.state();
        if let Some(batch_size) = options.batch_size {
            state.config_mut().options_mut().execution.batch_size =
                datafusion::common::config::ConfigNonZeroUsize::try_new(batch_size)
                    .map_err(OmniError::datafusion_internal)?;
        }
        let stream = plan
            .execute(0, state.task_ctx())
            .map_err(OmniError::datafusion_internal)?;
        let stream = stream.map(move |result| {
            result.map_err(|error| {
                mark_ordered_scan_resource_error(error, memory_limit, scratch_limit)
            })
        });
        let skip_logging = options.skip_logging;
        let callback = options.execution_stats_callback;
        let plan_for_metrics = Arc::clone(&plan);
        let stream = stream.finally(move || {
            if !skip_logging || callback.is_some() {
                let mut counts = ExecutionSummaryCounts::default();
                collect_execution_metrics(plan_for_metrics.as_ref(), &mut counts);
                collect_ordered_scan_spills(plan_for_metrics.as_ref(), &mut counts);
                if !skip_logging {
                    let output_rows = plan_for_metrics
                        .metrics()
                        .and_then(|metrics| metrics.output_rows())
                        .unwrap_or_default();
                    tracing::info!(
                        target: TRACE_EXECUTION,
                        r#type = EXECUTION_PLAN_RUN,
                        plan_summary = ordered_scan_plan_summary(plan_for_metrics.as_ref()),
                        output_rows,
                        iops = counts.iops,
                        requests = counts.requests,
                        bytes_read = counts.bytes_read,
                        indices_loaded = counts.indices_loaded,
                        parts_loaded = counts.parts_loaded,
                        index_comparisons = counts.index_comparisons,
                        index_cache_hits = counts.index_cache_hits(),
                        index_cache_misses = counts.index_cache_misses(),
                        spill_count = counts.all_counts.get("spill_count").copied().unwrap_or_default(),
                        spilled_bytes = counts.all_counts.get("spilled_bytes").copied().unwrap_or_default(),
                        spilled_rows = counts.all_counts.get("spilled_rows").copied().unwrap_or_default(),
                    );
                }
                if let Some(callback) = callback {
                    callback(&counts);
                }
            }
        });
        let schema = plan.schema();
        let stream: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, stream));
        Ok(DatasetRecordBatchStream::new(stream))
    }

    /// Preserve a typed resource failure after Lance converts the DataFusion
    /// stream error at the public Dataset boundary.
    pub(crate) fn ordered_scan_error(error: lance::Error) -> OmniError {
        OmniError::lance_stream(error)
    }

    pub async fn scan(
        &self,
        ds: &Dataset,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
    ) -> Result<Vec<RecordBatch>> {
        let ordered = order_by
            .as_ref()
            .is_some_and(|ordering| !ordering.is_empty());
        Self::scan_stream(ds, projection, filter, order_by, false)
            .await?
            .try_collect()
            .await
            .map_err(|error| {
                if ordered {
                    Self::ordered_scan_error(error)
                } else {
                    OmniError::storage(error)
                }
            })
    }

    pub async fn scan_with<F>(
        &self,
        ds: &Dataset,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
        configure: F,
    ) -> Result<Vec<RecordBatch>>
    where
        F: FnOnce(&mut ScanTuning<'_>) -> Result<()>,
    {
        let ordered = order_by
            .as_ref()
            .is_some_and(|ordering| !ordering.is_empty());
        Self::scan_stream_with(ds, projection, filter, order_by, with_row_id, configure)
            .await?
            .try_collect()
            .await
            .map_err(|error| {
                if ordered {
                    Self::ordered_scan_error(error)
                } else {
                    OmniError::storage(error)
                }
            })
    }

    /// One eligibility rule for optimize planning and execution. Full-text
    /// folding cannot establish analyzer proof; unknown kinds cannot be planned.
    pub(crate) fn can_fold_index(index: &IndexMetadata) -> bool {
        !is_system_index(index)
            && index.index_details.is_some()
            && !is_full_text_index(index)
            && (Self::index_is_vector(index) || ScalarIndexFamily::of(index).is_some())
    }

    /// Whether a foldable index is a vector index.
    pub(crate) fn index_is_vector(index: &IndexMetadata) -> bool {
        crate::dataset_index::is_vector_index(index)
    }

    /// Coverage candidates for ordinary optimize: foldable index names whose
    /// segments, taken together, leave a fragment uncovered, plus vector
    /// indexes split into more than one segment (each segment costs a nearest
    /// scan its own probe set). RFC 0067 folds a lagging index by rebuilding
    /// it whole (`stage_index_fold`), which leaves one segment either way.
    pub(crate) async fn has_foldable_unindexed_fragments(ds: &Dataset) -> Result<bool> {
        Ok(!Self::foldable_index_lag(ds).await?.is_empty())
    }

    /// Whether Lance will remap any address-domain segment covered by the
    /// selected rewrite groups. The row ceiling charges the table before
    /// staging any fragment or replacement index files.
    pub(crate) async fn compaction_remaps_index<'a>(
        ds: &Dataset,
        source: impl Clone + Iterator<Item = &'a Fragment>,
    ) -> Result<bool> {
        if source.clone().next().is_none() {
            return Ok(false);
        }
        Ok(ds
            .load_indices()
            .await
            .map_err(OmniError::storage)?
            .iter()
            .any(|index| {
                !is_system_index(index)
                    && index.supports_eager_remap()
                    && index
                        .fragment_bitmap
                        .as_ref()
                        .is_none_or(|bitmap| source.clone().any(|f| bitmap.contains(f.id as u32)))
            }))
    }

    /// The partition count a fold keeps for a vector index: the count Lance
    /// reports for the index's segments. For an index that holds rows, a
    /// statistics read that fails or names no positive count is an error,
    /// not a silent rebuild with one partition. An index none of whose
    /// `segments` covers a fragment holds no rows, and Lance reports no
    /// statistics for it (an empty object per segment): a column patch of
    /// the indexed column withdraws every fragment it touches. Its former
    /// shape is not in its metadata, so it is rebuilt as a new declared
    /// vector index is built, with [`ENGINE_VECTOR_PARTITIONS`].
    async fn vector_partition_count(
        ds: &Dataset,
        name: &str,
        segments: &[&IndexMetadata],
    ) -> Result<usize> {
        if !segments.is_empty()
            && segments
                .iter()
                .all(|segment| crate::dataset_index::covers_no_fragment(segment))
        {
            return Ok(ENGINE_VECTOR_PARTITIONS);
        }
        fn first_num_partitions(value: &serde_json::Value) -> Option<u64> {
            match value {
                serde_json::Value::Object(map) => map
                    .get("num_partitions")
                    .and_then(|v| v.as_u64())
                    .or_else(|| map.values().find_map(first_num_partitions)),
                serde_json::Value::Array(items) => items.iter().find_map(first_num_partitions),
                _ => None,
            }
        }
        let stats = ds.index_statistics(name).await.map_err(|error| {
            OmniError::storage_context(format!("index statistics of '{name}'"), error)
        })?;
        serde_json::from_str::<serde_json::Value>(&stats)
            .ok()
            .and_then(|stats| first_num_partitions(&stats))
            .filter(|partitions| *partitions >= 1)
            .and_then(|partitions| usize::try_from(partitions).ok())
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "the statistics of vector index '{name}' name no partition count"
                ))
            })
    }

    async fn foldable_index_lag(ds: &Dataset) -> Result<Vec<IndexLag>> {
        let indices = ds.load_indices().await.map_err(OmniError::storage)?;
        let mut by_name = std::collections::BTreeMap::<String, Vec<&IndexMetadata>>::new();
        for index in indices.iter().filter(|index| Self::can_fold_index(index)) {
            by_name.entry(index.name.clone()).or_default().push(index);
        }
        let current = crate::dataset_index::current_fragments(ds);
        let mut lag = Vec::new();
        for (name, segments) in by_name {
            let coverage =
                crate::dataset_index::SegmentCoverage::of(segments.iter().copied(), &current);
            // As on the public coverage surface, unknown coverage is not
            // evidence of work. Such legacy inventory needs explicit handling.
            if !coverage.known {
                continue;
            }
            let vector = Self::index_is_vector(segments[0]);
            let complete = coverage.covers_every(&current);
            // A scalar index whose segments together cover every fragment
            // is current. A vector index split into segments (Lance's own
            // fold left deltas, or a partial rebuild) is collapsed into one.
            if complete && !(vector && segments.len() > 1) {
                continue;
            }
            lag.push(IndexLag {
                name,
                fields: segments[0].fields.clone(),
                vector,
                family: ScalarIndexFamily::of(segments[0]),
                distance: exact_vector_index_distance(segments[0]),
            });
        }
        Ok(lag)
    }

    /// RFC 0067: stage one `CreateIndex` that folds every lagging foldable
    /// index, ready to commit detached. Lance 13's own fold
    /// (`optimize_indices`) merges the delta and previous segments through a
    /// crate-private module (`index::append`) and commits linearly
    /// (`apply_commit`); this rebuilds each lagging index whole under its
    /// name with the public builder, which leaves the same single segment
    /// Lance's merge would. A vector training refusal (Lance's `Unprocessable`)
    /// is reported by column; any other build failure is an error. The builds
    /// count against `limit`, which the maintenance pass owns.
    pub async fn stage_index_fold(
        &self,
        ds: &Dataset,
        limit: &MaintenanceBudget,
    ) -> Result<StagedIndexFold> {
        let (batch, _, skipped) = Self::index_fold_batch(ds, limit).await?;
        Ok(StagedIndexFold {
            staged: batch.stage(ds.manifest.version),
            skipped,
        })
    }

    /// Stage, as one `CreateIndex` from `ds`, the declared indexes the table
    /// lacks (`specs`, as [`Self::stage_create_indices`] builds them) and the
    /// whole rebuild of every lagging foldable index (as
    /// [`Self::stage_index_fold`] builds it): one detached commit leaves every
    /// buildable declared index present and covering every current fragment.
    /// Full-text coverage is not folded (`can_fold_index`).
    /// The builds count against `limit`, which a caller staging several
    /// tables shares across them.
    pub async fn stage_index_reconciliation(
        &self,
        ds: &Dataset,
        specs: &[IndexBuildSpec],
        limit: &MaintenanceBudget,
    ) -> Result<StagedIndexReconciliation> {
        // A vector column a spec builds anew (its index is missing or was
        // built for another distance) is not also folded: the spec's index
        // replaces every vector index on the column.
        let rebuilt: HashSet<&str> = specs
            .iter()
            .filter_map(|spec| match spec {
                IndexBuildSpec::Vector { column, .. } => Some(column.as_str()),
                _ => None,
            })
            .collect();
        // An index is the declared (column, family) a spec builds, and the
        // spec's build replaces every segment of the name it takes. A lagging
        // index under that name is not also folded: an earlier binary that
        // knew no NGRAM rebuilt `body_ngram` as a BTREE of that name, and a
        // fold of it beside the NGRAM build would publish the name twice.
        let replaced: HashSet<String> = specs.iter().filter_map(name_a_build_takes).collect();
        let (mut batch, refreshed, skipped) =
            Self::index_fold_batch_except(ds, &rebuilt, &replaced, limit).await?;
        let mut vector_builds = 0;
        if !specs.is_empty() {
            let (created, builds) = Self::create_index_batch(ds, specs, limit).await?;
            batch.extend(created)?;
            vector_builds = builds;
        }
        let staged = batch.stage(ds.manifest.version);
        if staged.is_some() {
            for _ in 0..vector_builds {
                crate::instrumentation::record_stage_vector_index();
            }
        }
        Ok(StagedIndexReconciliation {
            staged,
            refreshed,
            skipped,
        })
    }

    /// The fold batch: every lagging foldable index rebuilt whole under its
    /// name, the columns rebuilt, and the vector columns that could not train.
    /// The rebuilds run under `limit`, BTREEs together and vectors alone, and
    /// join the batch in lag order.
    async fn index_fold_batch(
        ds: &Dataset,
        limit: &MaintenanceBudget,
    ) -> Result<(IndexBatch, Vec<RefreshedIndex>, Vec<(String, String)>)> {
        Self::index_fold_batch_except(ds, &HashSet::new(), &HashSet::new(), limit).await
    }

    /// [`Self::index_fold_batch`] leaving out the indexes on `columns` and
    /// the indexes named `names`, which the batch rebuilds otherwise.
    async fn index_fold_batch_except(
        ds: &Dataset,
        columns: &HashSet<&str>,
        names: &HashSet<String>,
        limit: &MaintenanceBudget,
    ) -> Result<(IndexBatch, Vec<RefreshedIndex>, Vec<(String, String)>)> {
        let lag: Vec<IndexLag> = Self::foldable_index_lag(ds)
            .await?
            .into_iter()
            .filter(|item| !names.contains(&item.name))
            .filter(|item| {
                item.fields
                    .first()
                    .and_then(|id| ds.schema().field_by_id(*id))
                    .is_none_or(|field| !columns.contains(field.name.as_str()))
            })
            .collect();
        if lag.is_empty() {
            return Ok((IndexBatch::default(), Vec::new(), Vec::new()));
        }
        let existing = ds.load_indices().await.map_err(OmniError::storage)?;
        let read_version = ds.manifest.version;
        let items: Vec<_> = lag
            .into_iter()
            .filter_map(|item| {
                let column = item
                    .fields
                    .first()
                    .and_then(|id| ds.schema().field_by_id(*id))
                    .map(|field| field.name.clone())?;
                let segments = existing
                    .iter()
                    .filter(|index| index.name == item.name)
                    .collect::<Vec<_>>();
                Some((item, column, segments))
            })
            .collect();
        // Only Lance's typed vector training refusal is a pending column.
        // Return any other failure through the stream so observing it in lag
        // order drops outstanding builds before the batch can be staged.
        let builds = items.iter().map(|(item, column, segments)| async move {
            let mut ds_clone = ds.clone();
            let columns = [column.as_str()];
            // A BTREE rebuild shares the budget's width; any other family
            // (BITMAP, LABEL_LIST, NGRAM) and a vector rebuild take all of
            // it (`MaintenanceBudget::permit_for`).
            let kind = if item.vector {
                IndexType::Vector
            } else {
                item.family
                    .map(ScalarIndexFamily::index_type)
                    .unwrap_or(IndexType::BTree)
            };
            let _permit = limit.permit_for(kind).await?;
            let built = if item.vector {
                // Keep the index's partition count: the engine builds one
                // partition, but a partitioned index (Lance's split, or an
                // explicit build) keeps its shape across folds.
                // The fold keeps the index's distance; an index that is not
                // an exact IVF_FLAT (one the engine never builds) is rebuilt
                // by `l2`, and the reconciler replaces any index whose
                // distance is not its field's.
                let partitions = Self::vector_partition_count(ds, &item.name, segments).await?;
                let params = lance::index::vector::VectorIndexParams::ivf_flat(
                    partitions,
                    metric_type(item.distance.unwrap_or_default()),
                );
                ds_clone
                    .create_index_builder(&columns, kind, &params)
                    .name(item.name.clone())
                    .replace(true)
                    .execute_uncommitted()
                    .await
            } else {
                // A scalar index is rebuilt in its own family; one of no
                // known family is not foldable (`can_fold_index`).
                let family = item.family.ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "lagging index '{}' has no scalar family to fold in",
                        item.name
                    ))
                })?;
                let params = ScalarIndexParams::default();
                let _probe = crate::instrumentation::enter_index_build_probe().await;
                ds_clone
                    .create_index_builder(&columns, family.index_type(), &params)
                    .name(item.name.clone())
                    .replace(true)
                    .execute_uncommitted()
                    .await
            };
            match built {
                Ok(index) => Ok(Ok(index)),
                Err(error @ lance::Error::Unprocessable { .. }) if item.vector => {
                    Ok(Err(error.to_string()))
                }
                Err(error) => Err(OmniError::storage_context(
                    format!("stage_index_fold: fold index '{}' on '{column}'", item.name),
                    error,
                )),
            }
        });
        let built: Vec<_> = futures::stream::iter(builds.collect::<Vec<_>>())
            .buffered(limit.width())
            .try_collect()
            .await?;

        let mut new_indices = Vec::new();
        let mut removed_indices = Vec::new();
        let mut refreshed = Vec::new();
        let mut skipped = Vec::new();
        for ((item, column, segments), built) in items.into_iter().zip(built) {
            let new_idx = match built {
                Ok(index) => index,
                Err(reason) => {
                    tracing::warn!(
                        index = item.name.as_str(),
                        column = column.as_str(),
                        error = %reason,
                        "vector index fold skipped: the column cannot train an index"
                    );
                    skipped.push((column, reason));
                    continue;
                }
            };
            if new_idx.dataset_version != read_version {
                return Err(OmniError::manifest_internal(format!(
                    "folded index '{}' was built from dataset version {}, expected {}",
                    new_idx.name, new_idx.dataset_version, read_version
                )));
            }
            removed_indices.extend(segments.into_iter().cloned());
            if item.vector {
                crate::instrumentation::record_stage_vector_index();
            }
            refreshed.push(RefreshedIndex {
                column,
                vector: item.vector,
                family: item.family,
            });
            new_indices.push(new_idx);
        }
        Ok((
            IndexBatch {
                new_indices,
                removed_indices,
            },
            refreshed,
            skipped,
        ))
    }

    pub async fn count_rows(&self, ds: &Dataset, filter: Option<String>) -> Result<usize> {
        if let Some(filter) = &filter {
            let mut scanner = ds.scan();
            scanner.filter(filter).map_err(OmniError::storage)?;
            validate_full_text_scan(ds, &scanner).await?;
        }
        ds.count_rows(filter).await.map_err(OmniError::storage)
    }

    pub fn dataset_version(&self, ds: &Dataset) -> u64 {
        ds.version().version
    }

    pub async fn table_state(&self, dataset_uri: &str, ds: &Dataset) -> Result<TableState> {
        Ok(TableState {
            version: self.dataset_version(ds),
            row_count: self.count_rows(ds, None).await? as u64,
            version_metadata: self.dataset_version_metadata(dataset_uri, ds)?,
        })
    }

    pub async fn append_or_create_batch(
        dataset_uri: &str,
        dataset: Option<Dataset>,
        batch: RecordBatch,
    ) -> Result<Dataset> {
        let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema());
        match dataset {
            Some(ds) => {
                let params = WriteParams {
                    mode: WriteMode::Append,
                    allow_external_blob_outside_bases: true,
                    auto_cleanup: None,
                    skip_auto_cleanup: true,
                    ..Default::default()
                };
                let ds = Arc::new(ds);
                let transaction = InsertBuilder::new(Arc::clone(&ds))
                    .with_params(&params)
                    .execute_uncommitted(vec![batch])
                    .await
                    .map_err(OmniError::storage)?;
                crate::lance_commit::commit_builder(ds)
                    .with_skip_auto_cleanup(true)
                    .execute(transaction)
                    .await
                    .map_err(OmniError::storage)
            }
            None => {
                let control_session = crate::lance_access::control_session();
                let params = WriteParams {
                    mode: WriteMode::Create,
                    store_params: Some(crate::storage::lance_store_params_for_uri(dataset_uri)?),
                    enable_stable_row_ids: true,
                    data_storage_version: Some(LanceFileVersion::V2_2),
                    allow_external_blob_outside_bases: true,
                    auto_cleanup: None,
                    skip_auto_cleanup: true,
                    session: Some(control_session),
                    ..Default::default()
                };
                let params = crate::storage_layer::lance_clone::write_params(dataset_uri, params)
                    .await
                    .map_err(OmniError::storage)?;
                Dataset::write(reader, dataset_uri, Some(params))
                    .await
                    .map_err(OmniError::storage)
            }
        }
    }

    /// Stage a delete without advancing Lance HEAD.
    /// `DeleteBuilder::execute_uncommitted` writes the
    /// per-fragment deletion files to object storage and returns an
    /// uncommitted `Operation::Delete` transaction; HEAD does NOT advance until
    /// `commit_staged`. A 0-row delete is a TRUE no-op: `None` (no transaction,
    /// no fragments, no version). For a non-empty delete the returned
    /// `StagedWrite` carries the deletion-vector-bearing `updated_fragments` as
    /// `new_fragments` and the superseded originals (+ any fully-removed
    /// fragments) as `removed_fragment_ids`, so `scan_with_staged`
    /// (`committed - removed + new`) makes an in-query read see the deletion.
    /// Like `stage_keyed_write`, this must carry Lance's `affected_rows`
    /// metadata through to `commit_staged`; otherwise a staged transaction loses
    /// the row-level conflict information Lance's rebase path needs.
    pub async fn stage_delete(&self, ds: &Dataset, filter: Expr) -> Result<Option<StagedWrite>> {
        let uncommitted = DeleteBuilder::from_expr(Arc::new(ds.clone()), filter)
            .execute_uncommitted()
            .await
            .map_err(|error| OmniError::storage(error).unpublished())?;

        if uncommitted.num_deleted_rows == 0 {
            return Ok(None);
        }

        let (new_fragments, removed_fragment_ids) = match &uncommitted.transaction.operation {
            Operation::Delete {
                updated_fragments,
                deleted_fragment_ids,
                ..
            } => {
                // The originals superseded by their deletion-vector rewrites must
                // be filtered out of the read view; `deleted_fragment_ids` are
                // whole-fragment removals.
                let mut removed = deleted_fragment_ids.clone();
                removed.extend(updated_fragments.iter().map(|f| f.id));
                (updated_fragments.clone(), removed)
            }
            other => {
                return Err(OmniError::manifest_internal(format!(
                    "stage_delete: expected Operation::Delete, got {:?}",
                    std::mem::discriminant(other)
                )));
            }
        };

        Ok(Some(
            StagedWrite::with_commit_metadata(
                uncommitted.transaction,
                StagedCommitMetadata::affected_rows(uncommitted.affected_rows),
                new_fragments,
                removed_fragment_ids,
            )
            .with_deleted_rows(uncommitted.num_deleted_rows),
        ))
    }

    /// Stage the delete of exactly the rows at `row_addrs`, captured by the
    /// caller's own filtered scan of `ds` at this same version, without
    /// scanning again. This is Lance's `DeleteBuilder` after its scan:
    /// each fragment holding an address extends its deletion vector
    /// (`FileFragment::extend_deletions`, which drops a fragment it empties),
    /// and the result is the same uncommitted `Operation::Delete`, with the
    /// addresses as its `affected_rows`. `predicate` is only the transaction's
    /// recorded predicate text, as `DeleteBuilder` records it. An empty
    /// address set is a no-op (`None`); an address outside `ds`'s fragments
    /// fails closed.
    pub async fn stage_delete_rows(
        &self,
        ds: &Dataset,
        predicate: &Expr,
        row_addrs: &RowAddrTreeMap,
    ) -> Result<Option<StagedWrite>> {
        let num_deleted_rows = row_addrs.len().unwrap_or(0);
        if num_deleted_rows == 0 {
            return Ok(None);
        }
        let mut updated_fragments = Vec::new();
        let mut deleted_fragment_ids = Vec::new();
        for (fragment_id, _) in row_addrs.iter() {
            let bitmap = row_addrs.get_fragment_bitmap(*fragment_id).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "stage_delete_rows: fragment {fragment_id} carries no row offsets"
                ))
            })?;
            let fragment = ds.get_fragment(*fragment_id as usize).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "stage_delete_rows: fragment {fragment_id} is not in version {}",
                    ds.version().version
                ))
                .unpublished()
            })?;
            match fragment
                .extend_deletions(bitmap.iter())
                .await
                .map_err(|error| OmniError::storage(error).unpublished())?
            {
                Some(updated) => updated_fragments.push(updated.metadata().clone()),
                None => deleted_fragment_ids.push(u64::from(*fragment_id)),
            }
        }
        let mut removed_fragment_ids = deleted_fragment_ids.clone();
        removed_fragment_ids.extend(updated_fragments.iter().map(|f| f.id));
        let new_fragments = updated_fragments.clone();
        let transaction = Transaction::new(
            ds.manifest.version,
            Operation::Delete {
                updated_fragments,
                deleted_fragment_ids,
                predicate: predicate.to_string(),
            },
            None,
        );
        Ok(Some(StagedWrite::with_commit_metadata(
            transaction,
            StagedCommitMetadata::affected_rows(Some(row_addrs.clone())),
            new_fragments,
            removed_fragment_ids,
        )))
    }

    // ─── Staged-write API ────────────────────────────────────────────────────
    //
    // These primitives wrap Lance's distributed-write API: each call writes
    // fragment files to object storage but does NOT advance the dataset's
    // HEAD or commit a manifest entry. The returned `Transaction` is held by
    // the caller (typically `MutationStaging` or the loader's accumulator)
    // and committed at end-of-query via `commit_staged`. On failure the
    // fragments remain unreferenced; `cleanup`'s collector deletes them under
    // its orphan rule once the store dates them older than Lance's
    // unverified-object age (`collector::UNVERIFIED_THRESHOLD_DAYS`). A write
    // whose detached commit lands proves its objects younger than that before
    // it publishes (`verify_committed_objects`).
    //
    // The extracted `Vec<Fragment>` is for read-your-writes within the same
    // query: subsequent ops construct a `Scanner` and call
    // `scanner.with_fragments(staged.clone())` to see staged data alongside
    // the committed snapshot. Lance's filter pushdown, vector search, and
    // FTS all respect the supplied fragment list.

    /// Stage an append: write fragment files for `batch`, return the
    /// uncommitted Lance transaction plus the new fragments for
    /// read-your-writes.
    ///
    /// `prior_stages` is the slice of staged writes already accumulated
    /// against the **same dataset** in the same query. Pass `&[]` for the
    /// first call; pass the accumulated stages for subsequent calls. The
    /// primitive uses this to offset row-ID assignment so chained
    /// `stage_append` calls don't produce overlapping `_rowid` ranges.
    /// Mirrors `scan_with_staged`'s `&[StagedWrite]` shape — the same
    /// slice gets passed to both.
    ///
    /// On stable-row-id datasets we manually populate `row_id_meta` on
    /// the cloned `new_fragments` we expose for `scan_with_staged`.
    /// Lance's `InsertBuilder::execute_uncommitted` produces fragments
    /// with `row_id_meta = None`; row IDs are normally assigned by
    /// `Transaction::assign_row_ids` during commit. Because
    /// `scan_with_staged` reads the staged fragments *before* commit,
    /// the scanner trips on a stable-row-id dataset
    /// (`Error::internal("Missing row id meta")` from
    /// `dataset/rowids.rs:22`). The transaction's internal fragment copy
    /// stays untouched — Lance assigns IDs there independently at commit
    /// time, and the two ID assignments don't have to agree because no
    /// caller threads `_rowid` from the staged scan into the commit
    /// path.
    ///
    /// **Contract: `prior_stages` must contain only previous
    /// `stage_append` results against the same dataset.** Mixing
    /// keyed writes into `prior_stages` would over-count because their
    /// `new_fragments` can include rewrites that do not add rows. This
    /// test-only primitive leaves that restriction to its caller.
    #[cfg(test)]
    pub async fn stage_append(
        &self,
        ds: &Dataset,
        batch: RecordBatch,
        prior_stages: &[StagedWrite],
    ) -> Result<StagedWrite> {
        if batch.num_rows() == 0 {
            return Err(OmniError::manifest_internal(
                "stage_append called with empty batch".to_string(),
            ));
        }
        let appended_rows = batch.num_rows() as u64;
        let params = WriteParams {
            mode: WriteMode::Append,
            allow_external_blob_outside_bases: true,
            auto_cleanup: None,
            skip_auto_cleanup: true,
            ..Default::default()
        };
        let transaction = InsertBuilder::new(Arc::new(ds.clone()))
            .with_params(&params)
            .execute_uncommitted(vec![batch])
            .await
            .map_err(|error| OmniError::storage(error).unpublished())?;
        // After the write succeeds, so a failed write never inflates the probe.
        crate::instrumentation::record_stage_append(appended_rows);
        let mut new_fragments = match &transaction.operation {
            Operation::Append { fragments } => fragments.clone(),
            Operation::Overwrite { fragments, .. } => fragments.clone(),
            other => {
                return Err(OmniError::manifest_internal(format!(
                    "stage_append: unexpected Lance operation {:?}",
                    std::mem::discriminant(other)
                )));
            }
        };
        // Assign real fragment IDs. Lance's `InsertBuilder::execute_uncommitted`
        // returns fragments with `id = 0` ("Temporary ID" — see lance-6.0.1
        // `dataset/write.rs:1044/1712`); the real assignment happens during
        // commit via `Transaction::fragments_with_ids`. Because we expose
        // these fragments to `scan_with_staged` *before* commit, two staged
        // fragments (or one staged + the seed) would collide on `id = 0`,
        // causing Lance's scanner to mishandle the combined list (silent
        // duplicates / dropped rows). Mirror the commit-time renumbering
        // here, using `ds.manifest.max_fragment_id() + 1` as the base and
        // accounting for prior stages.
        // ds.manifest.max_fragment_id is Option<u32>; cast up to u64 because
        // Lance's Fragment::id (and the commit-time renumbering counter in
        // Transaction::fragments_with_ids) operate on u64.
        let next_id_base = ds.manifest.max_fragment_id.unwrap_or(0) as u64
            + 1
            + prior_stages_fragment_count(prior_stages);
        assign_fragment_ids(&mut new_fragments, next_id_base);
        if ds.manifest.uses_stable_row_ids() {
            let prior_rows = prior_stages_row_count(prior_stages)?;
            let start_row_id = ds.manifest.next_row_id + prior_rows;
            assign_row_id_meta(&mut new_fragments, start_row_id)?;
        }
        Ok(StagedWrite::new(
            transaction,
            new_fragments,
            // Append never supersedes existing fragments.
            Vec::new(),
        ))
    }

    /// Stage one RFC-023 keyed write from an in-memory batch.
    ///
    /// This adapter fixes the join key to the graph's system id column and
    /// derives Lance actions from a closed logical enum.
    /// StrictInsert exact-probes its pinned parent, then stages the shared
    /// join-free filter-bearing insertion-only `Update`; Upsert keeps Lance's
    /// forced-v2 MergeInsert route. These are the only production
    /// insertion-bearing routes for keyed graph tables.
    ///
    /// Each call stages against the supplied committed view and cannot see
    /// another call's uncommitted fragments. `MutationStaging` combines pending
    /// upserts by key before invoking this once per touched table.
    pub async fn stage_keyed_write(
        &self,
        ds: Dataset,
        type_key: &str,
        batch: RecordBatch,
        mut semantics: KeyedWriteSemantics,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<StagedWrite> {
        if batch.num_rows() == 0 {
            return Err(OmniError::manifest_internal(
                "stage_keyed_write called with empty batch",
            ));
        }
        let usage = write_batch_bytes(&batch)?;
        let batch_bytes = usage.rows;
        write_budget.check(MATERIALIZED_BLOB_PAYLOAD_BYTES, usage.payload)?;
        if batch.num_rows() > KEYED_WRITE_MAX_ROWS {
            return Err(OmniError::resource_limit(
                format!("keyed write entities for {type_key}"),
                KEYED_WRITE_MAX_ROWS as u64,
                batch.num_rows() as u64,
            ));
        }
        if batch_bytes > write_budget.bytes() {
            return Err(OmniError::resource_limit(
                format!("keyed write bytes for {type_key}"),
                write_budget.bytes(),
                batch_bytes,
            ));
        }
        let id_field_id = exact_id_primary_key_field_id(&ds, system_columns, "stage_keyed_write")?;
        let expected_read_version = ds.version().version;
        let expected_schema_preorder_ids = schema_preorder_field_ids(&ds, "stage_keyed_write")?;
        let source_ids =
            validate_keyed_write_batch_ids(&batch, system_columns, type_key, "stage_keyed_write")?;
        if semantics == KeyedWriteSemantics::StrictInsert {
            Self::preflight_strict_insert_ids(&ds, type_key, &source_ids, system_columns).await?;
            return self
                .stage_absence_proven_strict_insert(
                    ds,
                    type_key,
                    batch,
                    source_ids,
                    id_field_id,
                    &expected_schema_preorder_ids,
                    "stage_keyed_write",
                    system_columns,
                    write_budget,
                )
                .await;
        }
        // Lance's insert-capable merge route joins the source against every
        // id of the table. An upsert whose rows are all new or all present
        // needs neither that join nor its inserted-key filter: the exact-id
        // probe a strict insert runs decides which, through the id BTREE.
        // All new, it stages through the absence-proven insert writer and
        // reads no more than the probe. All present, it may stage as a
        // known-present update, whose indexed merge reads the BTREE's pages
        // and then scans each fragment the BTREE leaves uncovered for every
        // source column (Lance 13 `merge_insert.rs`, the indexed route's
        // unindexed union), where the join reads only the id column of every
        // fragment. So it switches only while both costs of that tail are
        // bounded: the BTREE covers more fragments than it leaves (requests),
        // and the tail's recorded data files hold at most
        // `KNOWN_PRESENT_TAIL_MAX_BYTES` (bytes, whatever the row width). An
        // unrecorded file size keeps the join. A mixed batch keeps the join,
        // and so does a table without the BTREE, where the probe itself would
        // read every id. Lance plans the probe's IN list once per uncovered
        // fragment, so the probe runs only while those copies hold no more
        // ids than one keyed batch (#1225).
        let mut indexed_insert_route = false;
        let tail = match semantics {
            KeyedWriteSemantics::Upsert => {
                crate::dataset_index::key_column_uncovered_tail(&ds, system_columns.id)
                    .await?
                    .filter(|tail| {
                        tail.fragments.saturating_mul(source_ids.len()) <= KEYED_WRITE_MAX_ROWS
                    })
            }
            _ => None,
        };
        if let Some(tail) = tail {
            let present = Self::existing_id_count(&ds, &source_ids, system_columns).await?;
            if present == 0 {
                return self
                    .stage_absence_proven_strict_insert(
                        ds,
                        type_key,
                        batch,
                        source_ids,
                        id_field_id,
                        &expected_schema_preorder_ids,
                        "stage_keyed_write",
                        system_columns,
                        write_budget,
                    )
                    .await;
            }
            let covered = ds.fragments().len().saturating_sub(tail.fragments);
            let tail_is_bounded = tail.fragments < covered
                && tail
                    .data_file_bytes
                    .is_some_and(|bytes| bytes <= KNOWN_PRESENT_TAIL_MAX_BYTES);
            if tail_is_bounded {
                if present == source_ids.len() {
                    semantics = KeyedWriteSemantics::KnownPresentUpdate;
                } else {
                    // A mixed batch. Lance 15's indexed merge route records
                    // the inserted-key conflict filter as the full-table join
                    // does (lance-format/lance#10606), so the route is a cost
                    // choice only, and `validate_exact_id_filter` still
                    // refuses a staged write that lacks the filter. The
                    // planner's lookup price decides: per-key index reads
                    // against the table's id column.
                    let table_rows: u64 = ds
                        .fragments()
                        .iter()
                        .map(|fragment| fragment.physical_rows.unwrap_or(0) as u64)
                        .sum();
                    indexed_insert_route = omnigraph_planner::cost::choose_keyed_merge_route(
                        source_ids.len() as u64,
                        table_rows,
                    ) == omnigraph_planner::cost::KeyedMergeRoute::Indexed;
                }
            }
        }

        // MergeInsertBuilder does not expose WriteParams and therefore cannot
        // opt into Lance's `allow_external_blob_outside_bases` reference
        // policy. Materialize URI-bearing source cells under the same byte
        // ceiling before handing the still-logical blob array to Lance. This
        // retains keyed fencing without an Append side door; Overwrite keeps
        // Lance's external-reference behavior because it accepts WriteParams.
        let batch = self
            .prepare_keyed_write_batch(type_key, batch, system_columns, write_budget)
            .await?;

        let merged_rows = batch.num_rows() as u64;
        let schema = batch.schema();
        let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema);
        let stream = lance_datafusion::utils::reader_to_stream(Box::new(reader));
        let (mut staged, stats) = self
            .stage_keyed_write_from_stream(
                ds,
                stream,
                merged_rows,
                semantics,
                indexed_insert_route,
                id_field_id,
                system_columns,
                "stage_keyed_write",
            )
            .await?;
        if merge_stats_prove_pure_insert(&stats, merged_rows)
            && let Err(error) = certify_insert_absence(
                &mut staged.transaction,
                expected_read_version,
                id_field_id,
                &expected_schema_preorder_ids,
                &source_ids,
                "stage_keyed_write",
            )
        {
            // The certificate is an optional optimization for Upsert. Lance's
            // completed statistics prove this execution inserted every row,
            // but an unfamiliar future transaction shape must disable the
            // history shortcut rather than fail an otherwise valid logical
            // write. StrictInsert returned above; its writer certifies every
            // insertion unconditionally.
            tracing::debug!(
                type_key,
                error = %error,
                "all-new upsert is not eligible for the insertion-absence certificate"
            );
        }
        Ok(staged)
    }

    /// Stage the narrow RFC-023 pure-insert fast path.
    ///
    /// The complete source history carries a durable proof that every batch key
    /// was absent from its effective parent. The caller's final authority and
    /// physical-baseline gates establish that the pinned target still equals
    /// that parent, so this adapter does not repeat the exact target probe. It
    /// uses Lance's public insert writer for immutable data fragments and
    /// replaces only its uncommitted `Append` operation with the same
    /// filter-bearing, insert-only `Update` shape emitted by pinned Lance
    /// merge-insert. The resulting transaction inherits the certificate, so
    /// the proof composes across later branch generations without creating a
    /// graph-visible Append side door.
    pub async fn stage_proven_strict_insert(
        &self,
        ds: Dataset,
        chunk: ProvenInsertChunk,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<StagedWrite> {
        let (
            table_key,
            batch,
            expected_target_version,
            expected_schema_preorder_ids,
            expected_stable_row_ids,
            chunk_index,
        ) = chunk.into_parts();
        let table_key = table_key.as_str();
        if ds.version().version != expected_target_version {
            return Err(OmniError::manifest_read_set_changed(
                format!("proven_insert_target:{table_key}:chunk:{chunk_index}"),
                Some(expected_target_version.to_string()),
                Some(ds.version().version.to_string()),
            ));
        }
        if !expected_stable_row_ids || !ds.manifest.uses_stable_row_ids() {
            return Err(OmniError::manifest_internal(format!(
                "stage_proven_strict_insert requires stable target row ids for {table_key} chunk {chunk_index}"
            )));
        }
        let id_field_id =
            exact_id_primary_key_field_id(&ds, system_columns, "stage_proven_strict_insert")?;
        let source_ids = validate_keyed_write_batch_ids(
            &batch,
            system_columns,
            table_key,
            "stage_proven_strict_insert",
        )?;
        self.stage_absence_proven_strict_insert(
            ds,
            table_key,
            batch,
            source_ids,
            id_field_id,
            &expected_schema_preorder_ids,
            "stage_proven_strict_insert",
            system_columns,
            write_budget,
        )
        .await
    }

    /// Stage one strict insertion whose caller has already proved every source
    /// id absent from this exact pinned parent.
    ///
    /// The proof authority stays outside this helper: ordinary StrictInsert
    /// supplies an exact target preflight, while BranchMerge supplies an opaque
    /// complete-history capability. Both authorities intentionally converge on
    /// one filter-bearing insertion-only Lance transaction shape.
    async fn stage_absence_proven_strict_insert(
        &self,
        ds: Dataset,
        table_key: &str,
        batch: RecordBatch,
        source_ids: Vec<String>,
        id_field_id: i32,
        expected_schema_preorder_ids: &[u32],
        context: &'static str,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<StagedWrite> {
        if batch.num_rows() == 0 {
            return Err(OmniError::manifest_internal(format!(
                "{context} called with empty batch"
            )));
        }
        let usage = write_batch_bytes(&batch)?;
        let batch_bytes = usage.rows;
        write_budget.check(MATERIALIZED_BLOB_PAYLOAD_BYTES, usage.payload)?;
        if batch.num_rows() > KEYED_WRITE_MAX_ROWS {
            return Err(OmniError::resource_limit(
                format!("keyed write entities for {table_key}"),
                KEYED_WRITE_MAX_ROWS as u64,
                batch.num_rows() as u64,
            ));
        }
        if batch_bytes > write_budget.bytes() {
            return Err(OmniError::resource_limit(
                format!("keyed write bytes for {table_key}"),
                write_budget.bytes(),
                batch_bytes,
            ));
        }

        let batch = self
            .prepare_keyed_write_batch(table_key, batch, system_columns, write_budget)
            .await?;
        ensure_proven_insert_blobs_are_materialized(&batch, table_key)?;

        let mut filter_builder = KeyExistenceFilterBuilder::new(vec![id_field_id]);
        for id in &source_ids {
            filter_builder
                .insert(KeyValue::String(id.clone()))
                .map_err(OmniError::lance_internal)?;
        }
        if filter_builder.len() != batch.num_rows()
            || source_ids
                .iter()
                .any(|id| !filter_builder.contains(&KeyValue::String(id.clone())))
        {
            return Err(OmniError::manifest_internal(format!(
                "{context} did not encode every source id in Lance's key filter"
            )));
        }
        let inserted_rows_filter = filter_builder.build();

        // This full pre-order field list is load-bearing. Lance's Update
        // manifest builder uses it to keep every existing user index from
        // claiming coverage of these newly written, not-yet-indexed fragments.
        // An empty or top-level-only list can cause silent missing query rows.
        let fields_for_preserving_frag_bitmap = schema_preorder_field_ids(&ds, context)?;
        if fields_for_preserving_frag_bitmap != expected_schema_preorder_ids {
            return Err(OmniError::manifest_internal(format!(
                "{context} target schema changed for {table_key}"
            )));
        }
        let expected_read_version = ds.version().version;
        let ds = Arc::new(ds);
        let params = WriteParams {
            mode: WriteMode::Append,
            file_writer_options: Some(budgeted_file_writer_options(write_budget)),
            allow_external_blob_outside_bases: false,
            auto_cleanup: None,
            skip_auto_cleanup: true,
            ..Default::default()
        };
        let mut transaction = InsertBuilder::new(ds.clone())
            .with_params(&params)
            .execute_uncommitted(vec![batch])
            .await
            .map_err(|error| OmniError::storage(error).unpublished())?;
        if transaction.read_version != expected_read_version {
            return Err(OmniError::manifest_internal(format!(
                "{context} wrote against version {}, expected {expected_read_version}",
                transaction.read_version
            )));
        }
        let transaction_fragments = match &transaction.operation {
            Operation::Append { fragments } => fragments.clone(),
            other => {
                return Err(OmniError::manifest_internal(format!(
                    "{context}: expected Lance Append staging operation, got {:?}",
                    std::mem::discriminant(other)
                )));
            }
        };
        transaction.operation = Operation::Update {
            removed_fragment_ids: Vec::new(),
            updated_fragments: Vec::new(),
            new_fragments: transaction_fragments.clone(),
            fields_modified: Vec::new(),
            compacted_sstables: Vec::new(),
            mem_wal_dir_id: None,
            fields_for_preserving_frag_bitmap,
            update_mode: Some(UpdateMode::RewriteRows),
            inserted_rows_filter: Some(inserted_rows_filter),
            updated_fragment_offsets: None,
        };
        validate_transaction_exact_id_filter(&transaction, id_field_id, context)?;
        certify_insert_absence(
            &mut transaction,
            expected_read_version,
            id_field_id,
            expected_schema_preorder_ids,
            &source_ids,
            context,
        )?;

        // The transaction keeps Lance's temporary fragment ids and lets commit
        // assign target-local stable row ids. Only the read-your-writes copy is
        // normalized now, exactly as in the test-only staged Append adapter.
        let mut visible_fragments = transaction_fragments;
        let next_id_base = ds.manifest.max_fragment_id.unwrap_or(0) as u64 + 1;
        assign_fragment_ids(&mut visible_fragments, next_id_base);
        if ds.manifest.uses_stable_row_ids() {
            assign_row_id_meta(&mut visible_fragments, ds.manifest.next_row_id)?;
        }

        crate::instrumentation::record_stage_fenced_insert(source_ids.len() as u64);
        Ok(StagedWrite::with_commit_metadata(
            transaction,
            StagedCommitMetadata::affected_rows(Some(RowAddrTreeMap::new())),
            visible_fragments,
            Vec::new(),
        ))
    }

    /// Resolve any URI-bearing logical blobs into a bounded in-memory keyed
    /// source batch without writing Lance files or advancing HEAD.
    ///
    /// Deferred first-touch writes invoke this before their fork because
    /// their actual `MergeInsertBuilder` stage must wait until the target ref
    /// exists. Existing-table writes reach the same helper from
    /// [`Self::stage_keyed_write`].
    pub async fn prepare_keyed_write_batch(
        &self,
        type_key: &str,
        batch: RecordBatch,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<RecordBatch> {
        let external_uris = collect_external_blob_uris(&batch)?;
        let preflight = self.preflight_external_blob_uris(&external_uris).await?;
        self.prepare_keyed_write_batch_with_preflight(
            type_key,
            batch,
            &preflight,
            system_columns,
            write_budget,
        )
        .await
    }

    /// Operation-wide sibling of [`Self::prepare_keyed_write_batch`]. The
    /// caller has already admitted and probed every URI across all pending
    /// tables, so this method must not repeat policy checks or HEAD requests.
    pub(crate) async fn prepare_keyed_write_batch_with_preflight(
        &self,
        table_key: &str,
        batch: RecordBatch,
        preflight: &ExternalBlobPreflight,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<RecordBatch> {
        self.validate_keyed_write_batch(table_key, &batch, system_columns)?;
        let external_uris = collect_external_blob_uris(&batch)?;
        let external_bytes = preflight.materialized_payload_bytes(&external_uris)?;
        write_budget.check("materialized external blob payload bytes", external_bytes)?;
        let usage = write_batch_bytes(&batch)?;
        let payload_bytes = usage.payload.checked_add(external_bytes).ok_or_else(|| {
            OmniError::manifest_internal("materialized keyed Blob byte count overflow")
        })?;
        write_budget.check(MATERIALIZED_BLOB_PAYLOAD_BYTES, payload_bytes)?;
        write_budget.check(format!("keyed write bytes for {table_key}"), usage.rows)?;
        let batch =
            materialize_external_blob_inputs(batch, write_budget.bytes(), preflight).await?;
        let usage = write_batch_bytes(&batch)?;
        write_budget.check(format!("keyed write bytes for {table_key}"), usage.rows)?;
        write_budget.check(MATERIALIZED_BLOB_PAYLOAD_BYTES, usage.payload)?;
        Ok(batch)
    }

    /// Rewrite retained external references to the exact canonical URI proven
    /// by the operation-wide preflight, without reading payload bytes.
    ///
    /// Overwrite deliberately retains external descriptors. Persisting the
    /// caller's lexical spelling would be unsafe for `file://`: a symlink
    /// admitted inside a base could later be retargeted outside it. The
    /// preflight has already resolved that spelling to one canonical regular
    /// file, so the durable descriptor must carry the same proof target.
    pub(crate) fn prepare_overwrite_blob_references_with_preflight(
        &self,
        table_key: &str,
        batch: RecordBatch,
        preflight: &ExternalBlobPreflight,
        system_columns: SystemColumns,
    ) -> Result<RecordBatch> {
        self.validate_keyed_write_batch(table_key, &batch, system_columns)?;
        canonicalize_external_blob_inputs(batch, preflight)
    }

    /// Validate one physical v6 graph-table batch without staging files or
    /// touching any Lance/manifest authority. This is deliberately separate
    /// from [`Self::stage_keyed_write`]: Overwrite and deferred first-touch
    /// plans must fail before native-ref creation too.
    pub fn validate_keyed_write_batch(
        &self,
        type_key: &str,
        batch: &RecordBatch,
        system_columns: SystemColumns,
    ) -> Result<()> {
        validate_keyed_write_batch_ids(
            batch,
            system_columns,
            type_key,
            "prepare keyed write batch",
        )?;
        Ok(())
    }

    /// Exact existing-id check for one bounded source batch.  This probes the
    /// same pinned `Dataset` later handed to `MergeInsertBuilder`; it neither
    /// opens HEAD nor parses Lance/DataFusion error strings.  A structured
    /// expression lets Lance use covered scalar-index fragments while retaining
    /// its correctness fallback over uncovered fragments.
    async fn preflight_strict_insert_ids(
        ds: &Dataset,
        table_key: &str,
        source_ids: &[String],
        system_columns: SystemColumns,
    ) -> Result<()> {
        crate::instrumentation::record_strict_insert_preflight();
        if let Some(id) = Self::first_existing_id(ds, source_ids, system_columns).await? {
            return Err(OmniError::key_conflict(table_key, id));
        }
        Ok(())
    }

    /// Probe a manifest-pinned table image for one exact member of
    /// `source_ids`. This is shared by strict preflight and the post-conflict
    /// fresh-authority discriminator; both paths therefore use the same
    /// structured, scalar-index-eligible predicate and uncovered-fragment
    /// fallback.
    pub async fn first_existing_id(
        ds: &Dataset,
        source_ids: &[String],
        system_columns: SystemColumns,
    ) -> Result<Option<String>> {
        exact_id_primary_key_field_id(ds, system_columns, "first_existing_id")?;
        if source_ids.is_empty() {
            return Ok(None);
        }
        let mut target_ids = Self::exact_id_scan(ds, source_ids, system_columns).await?;
        while let Some(batch) = target_ids.try_next().await.map_err(OmniError::storage)? {
            let ids =
                string_id_column(&batch, system_columns, "stage_keyed_write strict preflight")?;
            for row in 0..ids.len() {
                if ids.is_valid(row) {
                    return Ok(Some(ids.value(row).to_string()));
                }
            }
        }
        Ok(None)
    }

    /// The id column of the pinned table's rows whose id is a member of
    /// `source_ids`: the one structured, scalar-index-eligible exact-id
    /// predicate both id probes run, which Lance serves from a covering
    /// BTREE and by a filtered scan of the fragments it leaves uncovered.
    async fn exact_id_scan(
        ds: &Dataset,
        source_ids: &[String],
        system_columns: SystemColumns,
    ) -> Result<DatasetRecordBatchStream> {
        use datafusion::prelude::{col, lit};

        let filter = col(system_columns.id)
            .in_list(source_ids.iter().map(|id| lit(id.clone())).collect(), false);
        Self::scan_stream_with(
            ds,
            Some(&[system_columns.id]),
            None,
            None,
            false,
            |scanner| {
                scanner.filter_expr(filter);
                Ok(())
            },
        )
        .await
    }

    /// How many members of `source_ids` the pinned table holds, through the
    /// same exact-id predicate as [`Self::first_existing_id`].
    async fn existing_id_count(
        ds: &Dataset,
        source_ids: &[String],
        system_columns: SystemColumns,
    ) -> Result<usize> {
        if source_ids.is_empty() {
            return Ok(0);
        }
        let mut target_ids = Self::exact_id_scan(ds, source_ids, system_columns).await?;
        let mut present = HashSet::new();
        while let Some(batch) = target_ids.try_next().await.map_err(OmniError::storage)? {
            let ids = string_id_column(&batch, system_columns, "stage_keyed_write upsert probe")?;
            for row in 0..ids.len() {
                if ids.is_valid(row) {
                    present.insert(ids.value(row).to_string());
                }
            }
        }
        Ok(present.len())
    }

    async fn stage_keyed_write_from_stream(
        &self,
        ds: Dataset,
        stream: SendableRecordBatchStream,
        merged_rows: u64,
        semantics: KeyedWriteSemantics,
        indexed_insert_route: bool,
        id_field_id: i32,
        system_columns: SystemColumns,
        context: &'static str,
    ) -> Result<(StagedWrite, MergeStats)> {
        // Strict insertion never reaches merge-insert: `stage_keyed_write`
        // and `stage_proven_strict_insert` stage it through
        // `stage_absence_proven_strict_insert`.
        let when_not_matched = match semantics {
            KeyedWriteSemantics::Upsert => WhenNotMatched::InsertAll,
            KeyedWriteSemantics::KnownPresentUpdate
            | KeyedWriteSemantics::KnownPresentColumnPatch => WhenNotMatched::DoNothing,
            KeyedWriteSemantics::StrictInsert => {
                return Err(OmniError::manifest_internal(format!(
                    "{context}: strict insert must stage through the absence-proven insert writer"
                )));
            }
        };
        let mut builder =
            MergeInsertBuilder::try_new(Arc::new(ds), vec![system_columns.id.to_string()])
                .map_err(OmniError::lance_internal)?;
        builder.when_matched(WhenMatched::UpdateAll);
        builder.when_not_matched(when_not_matched);
        let update_only = matches!(
            semantics,
            KeyedWriteSemantics::KnownPresentUpdate | KeyedWriteSemantics::KnownPresentColumnPatch
        );
        if !update_only && !indexed_insert_route {
            // The upsert cost model chose the full-table key join for this
            // batch: the id BTREE leaves an unbounded tail uncovered, and an
            // indexed merge reads every source column of that tail.
            builder.use_index(false);
        }
        if semantics == KeyedWriteSemantics::KnownPresentColumnPatch {
            // Patch the non-key source columns into the fragments holding
            // the matched rows; the columns the source omits are neither read
            // nor written. Lance refuses the mode, rather than falling back,
            // when the source covers every column or carries a Blob.
            builder.write_mode(MergeInsertWriteMode::RewriteColumns);
        }
        builder.conflict_retries(0);
        builder.source_dedupe_behavior(SourceDedupeBehavior::Fail);
        let uncommitted = builder
            .try_build()
            .map_err(OmniError::lance_internal)?
            .execute_uncommitted(stream)
            .await
            .map_err(OmniError::lance_stream)?;

        if semantics == KeyedWriteSemantics::KnownPresentColumnPatch {
            validate_known_present_column_patch(&uncommitted, merged_rows, context)?;
            let stats = uncommitted.stats.clone();
            crate::instrumentation::record_stage_known_present_update(merged_rows);
            return Ok((staged_column_patch_result(uncommitted, context)?, stats));
        }
        if semantics == KeyedWriteSemantics::KnownPresentUpdate {
            validate_known_present_update(&uncommitted, id_field_id, merged_rows, context)?;
        } else {
            validate_exact_id_filter(&uncommitted, id_field_id, context)?;
        }
        let stats = uncommitted.stats.clone();
        if semantics == KeyedWriteSemantics::KnownPresentUpdate {
            crate::instrumentation::record_stage_known_present_update(merged_rows);
        } else {
            crate::instrumentation::record_stage_merge_insert(merged_rows);
            if indexed_insert_route {
                crate::instrumentation::record_stage_indexed_merge_insert();
            }
        }
        Ok((staged_keyed_merge_result(uncommitted, context)?, stats))
    }

    /// Stream a provenance-proven pure-insert source interval in the same
    /// 8,192-row / 32-MiB chunks accepted by [`Self::stage_keyed_write`].
    ///
    /// The caller proves from Lance transaction history that every commit in
    /// `interval` is insertion-only. This adapter selects the proven rows of
    /// the pinned source and exposes only those; it neither writes files nor
    /// advances HEAD. Every emitted batch is compacted away from a retained
    /// parent allocation when needed and rechecked against both hard ceilings
    /// before it reaches the per-chunk strict keyed writer.
    pub async fn scan_proven_insert_delta_bounded(
        &self,
        source: &Dataset,
        type_key: &str,
        interval: &ProvenInsertInterval,
        external_preflight: &ExternalBlobPreflight,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<SendableRecordBatchStream> {
        interval
            .validate(
                source,
                system_columns,
                "scan_proven_insert_delta_bounded source",
            )
            .map_err(|error| error.with_context(format!("proven insert scan of {type_key}")))?;

        let output_schema: SchemaRef = Arc::new(source.schema().into());
        let has_blob_columns = source
            .schema()
            .fields_pre_order()
            .any(|field| field.is_blob());

        if !has_blob_columns {
            let selected = interval.clone();
            let raw: SendableRecordBatchStream =
                Self::scan_stream_with(source, None, None, None, false, move |scanner| {
                    selected.select(scanner);
                    scanner.batch_size(KEYED_WRITE_MAX_ROWS);
                    scanner.batch_size_bytes(write_budget.bytes());
                    Ok(())
                })
                .await?
                .into();
            let raw = observe_proven_insert_raw_stream(raw);
            return Ok(bounded_proven_insert_stream(
                output_schema,
                raw,
                type_key.to_string(),
                write_budget,
            ));
        }

        // Select the interval using only ordinary columns plus stable row
        // ids, then take and materialize each exact matched row. The per-row
        // `take_rows` is a redundant second read, not a substrate
        // requirement: Lance 11 returns Blob-v2 descriptors with stable row
        // ids from a fragment-restricted scan (pinned by the lance_surface_guards test
        // `filtered_scan_projects_blob_descriptors_on_indexed_multi_fragment_table`).
        // It is kept because the one-row materialization bounds payload
        // allocation and accounting per row; the stream normalizer below then
        // coalesces those rows into ordinary bounded transaction chunks.
        let raw = Self::scan_proven_insert_blob_row_ids(source, interval, system_columns).await?;
        let materialized = futures::stream::try_unfold(
            (
                raw,
                None::<RecordBatch>,
                0_usize,
                source.clone(),
                self.clone(),
                external_preflight.clone(),
            ),
            move |(mut raw, mut current, mut offset, source, store, external_preflight)| async move {
                loop {
                    if let Some(batch) = current.as_ref()
                        && offset < batch.num_rows()
                    {
                        let row = batch.slice(offset, 1);
                        offset += 1;
                        let row_id = row
                                .column_by_name("_rowid")
                                .and_then(|column| {
                                    column.as_any().downcast_ref::<UInt64Array>()
                                })
                                .ok_or_else(|| {
                                    OmniError::manifest_internal(
                                        "scan_proven_insert_delta_bounded expected stable _rowid in blob source scan"
                                            .to_string(),
                                    )
                                    .into_datafusion_external()
                                })?
                                .value(0);
                        let descriptors = source
                            .take_rows(&[row_id], source.schema().clone())
                            .await
                            .map_err(|error| {
                                OmniError::storage(error).into_datafusion_external()
                            })?;
                        let materialized = store
                            .materialize_blob_batch_with_row_ids(
                                &source,
                                source.schema(),
                                descriptors,
                                &[row_id],
                                Some(write_budget.bytes()),
                                Some(&external_preflight),
                                None,
                            )
                            .await
                            .map_err(OmniError::into_datafusion_external)?;
                        return Ok(Some((
                            materialized,
                            (raw, current, offset, source, store, external_preflight),
                        )));
                    }

                    match raw.try_next().await? {
                        Some(batch) => {
                            current = Some(batch);
                            offset = 0;
                        }
                        None => return Ok(None),
                    }
                }
            },
        );
        let materialized: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            output_schema.clone(),
            materialized,
        ));
        Ok(bounded_proven_insert_stream(
            output_schema,
            materialized,
            type_key.to_string(),
            write_budget,
        ))
    }

    /// Add only the Blob descriptors created in a provenance-proven source
    /// interval to branch merge's operation-wide admission plan.
    ///
    /// The proof has already established that every logical change in the
    /// interval is a new row, so a base/source ordered diff would repeat work
    /// and defeat the certified path. Stable row ids are selected through
    /// ordinary columns, then one exact descriptor row is taken at a time.
    /// That second read is redundant, not a substrate requirement: Lance 11
    /// returns Blob-v2 descriptors with stable row ids from a
    /// fragment-restricted scan (pinned by the lance_surface_guards test
    /// `filtered_scan_projects_blob_descriptors_on_indexed_multi_fragment_table`).
    /// The one-row shape is kept for bounded accounting: URI limits are
    /// charged before the selection retains a copy, and no payload or
    /// external object is read here.
    pub(crate) async fn include_proven_insert_blob_selection(
        &self,
        source: &Dataset,
        table_key: &str,
        interval: &ProvenInsertInterval,
        expected_rows: u64,
        selection: &mut PersistedBlobSelection,
        system_columns: SystemColumns,
    ) -> Result<()> {
        interval
            .validate(
                source,
                system_columns,
                "include_proven_insert_blob_selection source",
            )
            .map_err(|error| {
                error.with_context(format!("proven insert blob selection of {table_key}"))
            })?;

        let mut raw =
            Self::scan_proven_insert_blob_row_ids(source, interval, system_columns).await?;
        let mut observed_rows = 0_u64;
        while let Some(batch) = raw
            .try_next()
            .await
            .map_err(OmniError::datafusion_internal)?
        {
            let row_ids = batch
                .column_by_name("_rowid")
                .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "proven insert descriptor selection for {table_key} expected stable _rowid"
                    ))
                })?;
            for row in 0..batch.num_rows() {
                let descriptors = source
                    .take_rows(&[row_ids.value(row)], source.schema().clone())
                    .await
                    .map_err(OmniError::storage)?;
                selection.include_batch(&descriptors)?;
                observed_rows = observed_rows.checked_add(1).ok_or_else(|| {
                    OmniError::manifest_internal(
                        "branch merge proven-insert descriptor row count overflow",
                    )
                })?;
            }
        }
        if observed_rows != expected_rows {
            return Err(OmniError::manifest_internal(format!(
                "branch merge proven-insert descriptor selection for '{table_key}' observed {observed_rows} rows against a provenance proof for {expected_rows}"
            )));
        }
        Ok(())
    }

    async fn scan_proven_insert_blob_row_ids(
        source: &Dataset,
        interval: &ProvenInsertInterval,
        system_columns: SystemColumns,
    ) -> Result<SendableRecordBatchStream> {
        let selector_columns = [system_columns.id];
        let selected = interval.clone();
        let raw: SendableRecordBatchStream = Self::scan_stream_with(
            source,
            Some(&selector_columns),
            None,
            None,
            true,
            move |scanner| {
                selected.select(scanner);
                scanner.batch_size(KEYED_WRITE_MAX_ROWS);
                scanner.batch_size_bytes(KEYED_WRITE_MAX_BYTES);
                Ok(())
            },
        )
        .await?
        .into();
        Ok(observe_proven_insert_raw_stream(raw))
    }

    /// Commit a previously-staged write onto `ds`, returning the new dataset
    /// (with HEAD advanced). The staged packet owns the Lance transaction plus
    /// any commit metadata (`affected_rows` for delete/merge rebase). Used by
    /// the publisher at end-of-query to materialize all staged writes before
    /// the meta-manifest commit.
    pub async fn commit_staged(&self, ds: Arc<Dataset>, staged: StagedWrite) -> Result<Dataset> {
        self.commit_staged_with_mode(ds, staged, StagedCommitMode::Generic)
            .await
            .map(|(dataset, _)| dataset)
    }

    /// Commit a staged effect on the linear history with no commit-conflict
    /// retry.
    ///
    /// `CommitBuilder::with_max_retries(0)` gives Lance one commit attempt. It
    /// can still perform its initial conflict-resolution pass before that
    /// attempt, so this method also reads back and returns the identity of the
    /// transaction that actually landed. Callers must compare it with
    /// [`StagedWrite::transaction_identity`] AND require the returned dataset
    /// version to equal `read_version + 1`: Lance's preflight rebase can
    /// preserve the transaction fields while committing at a later version.
    /// Either mismatch is a durable post-effect outcome, not permission to
    /// widen the prepared plan.
    pub async fn commit_staged_exact(
        &self,
        ds: Arc<Dataset>,
        staged: StagedWrite,
    ) -> Result<(Dataset, StagedTransactionIdentity)> {
        let (dataset, committed_identity) = self
            .commit_staged_with_mode(ds, staged, StagedCommitMode::EffectFreeExact)
            .await?;
        let committed_identity = committed_identity.ok_or_else(|| {
            OmniError::manifest_internal(
                "Lance committed a staged effect without a readable transaction identity",
            )
        })?;
        Ok((dataset, committed_identity))
    }

    /// RFC 0067: commit a staged effect as a Lance detached
    /// version of its base. No conflict pass runs, nothing at HEAD moves, and
    /// the result is invisible until a manifest pin references it.
    ///
    /// `declared_full_text` names the table's declared full-text columns.
    /// Lance applies a full-text analyzer only through a segment of the
    /// index: rows no segment covers are matched with that segment's
    /// analyzer, and with no segment at all its flat path tokenizes bare (no
    /// lowercasing, no stemming). A column the committed version holds no
    /// full-text segment for (a table whose first rows land here, an
    /// overwrite, which drops every index) gets an untrained one in a second
    /// detached commit chained on the first under the same witness, and the
    /// returned version is that one. So no version a writer pins leaves a
    /// declared full-text index without its analyzer; postings still come
    /// from explicit reconciliation.
    pub async fn commit_staged_detached(
        &self,
        ds: Arc<Dataset>,
        mut staged: StagedWrite,
        witness: &StagingWitness,
        declared_full_text: &[FullTextColumn],
    ) -> Result<(Dataset, StagedTransactionIdentity)> {
        witness.stamp(&mut staged.transaction);
        let undeclared = full_text_columns_without_segment(
            &ds,
            Some(&staged.transaction.operation),
            declared_full_text,
        )
        .await?;
        let base = ds.clone();
        let effect = staged.transaction.clone();
        let mut dataset =
            commit_detached(ds, staged.transaction, staged.commit_metadata.affected_rows).await?;
        let mut committed = vec![effect];
        if let Some(mut declaration) = self
            .stage_full_text_declarations(&dataset, &undeclared)
            .await?
        {
            witness.stamp(&mut declaration);
            committed.push(declaration.clone());
            dataset = commit_detached(Arc::new(dataset), declaration, None).await?;
        }
        verify_committed_objects(&base, &dataset, &committed).await?;
        let identity = self.transaction_identity(&dataset)?;
        Ok((dataset, identity))
    }

    /// Commit, detached on `ds` under `witness`, the declaration of every
    /// column of `columns` holding no full-text segment
    /// ([`Self::stage_full_text_declarations`]): the effect of a schema apply
    /// that declares a full-text index on a table it does not rewrite. `None`
    /// when every column already has a segment.
    pub async fn commit_full_text_declarations(
        &self,
        ds: Arc<Dataset>,
        columns: &[FullTextColumn],
        witness: &StagingWitness,
    ) -> Result<Option<(Dataset, StagedTransactionIdentity)>> {
        let undeclared = full_text_columns_without_segment(&ds, None, columns).await?;
        let Some(mut declaration) = self.stage_full_text_declarations(&ds, &undeclared).await?
        else {
            return Ok(None);
        };
        witness.stamp(&mut declaration);
        let base = ds.clone();
        let committed = declaration.clone();
        let dataset = commit_detached(ds, declaration, None).await?;
        verify_committed_objects(&base, &dataset, &[committed]).await?;
        let identity = self.transaction_identity(&dataset)?;
        Ok(Some((dataset, identity)))
    }

    /// Commit, detached on `ds` under `witness`, the replacement of every
    /// full-text segment on each column of `columns` by one untrained,
    /// certified segment built with the column's analysis: the effect of a
    /// schema apply that changes a column's analyzer. No segment of the old
    /// analysis survives the commit, so no search on the column reads one;
    /// the postings are rebuilt from rows off the critical path, by
    /// `ensure_indices` once no segment covers a fragment.
    pub async fn commit_full_text_redeclarations(
        &self,
        ds: Arc<Dataset>,
        columns: &[FullTextColumn],
        witness: &StagingWitness,
    ) -> Result<(Dataset, StagedTransactionIdentity)> {
        let mut declaration = self
            .stage_full_text_segments(&ds, columns, true)
            .await?
            .ok_or_else(|| {
                OmniError::manifest_internal("a full-text redeclaration named no column")
            })?;
        witness.stamp(&mut declaration);
        let dataset = commit_detached(ds, declaration, None).await?;
        let identity = self.transaction_identity(&dataset)?;
        Ok((dataset, identity))
    }

    /// The `CreateIndex` that gives every column of `columns` an untrained,
    /// certified full-text segment on `ds`: an empty fragment bitmap, no
    /// postings, the column's analysis. `None` when `columns` is empty.
    pub(crate) async fn stage_full_text_declarations(
        &self,
        ds: &Dataset,
        columns: &[FullTextColumn],
    ) -> Result<Option<Transaction>> {
        self.stage_full_text_segments(ds, columns, false).await
    }

    /// [`Self::stage_full_text_declarations`], removing every existing
    /// full-text segment on those columns when `replace_existing`.
    async fn stage_full_text_segments(
        &self,
        ds: &Dataset,
        columns: &[FullTextColumn],
        replace_existing: bool,
    ) -> Result<Option<Transaction>> {
        let mut new_indices = Vec::new();
        let mut fields = HashSet::new();
        for column in columns {
            let name = column.column.as_str();
            let params = fts_analysis::native_params(column.analysis.profile)?;
            let mut builder_ds = ds.clone();
            let mut segment = builder_ds
                .create_index_builder(&[name], IndexType::Inverted, &params)
                .replace(true)
                .train(false)
                .execute_uncommitted()
                .await
                .map_err(|error| {
                    OmniError::storage_context(
                        format!("declare the full-text index on '{name}'"),
                        error,
                    )
                })?;
            fts_compat::write_certificate(
                ds,
                &mut segment,
                &column.analysis.fingerprint,
                column.analysis.profile,
                fts_analysis::native_build(),
            )
            .await?;
            fields.extend(segment.fields.iter().copied());
            new_indices.push(segment);
        }
        if new_indices.is_empty() {
            return Ok(None);
        }
        let removed_indices = if replace_existing && ds.manifest.index_section.is_some() {
            ds.load_indices()
                .await
                .map_err(OmniError::storage)?
                .iter()
                .filter(|index| {
                    is_full_text_index(index)
                        && index.fields.iter().any(|field| fields.contains(field))
                })
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        Ok(Some(
            TransactionBuilder::new(
                ds.manifest.version,
                Operation::CreateIndex {
                    new_indices,
                    removed_indices,
                },
            )
            .build(),
        ))
    }

    /// The identity of the transaction a version records (RFC 0067), read
    /// from the manifest alone.
    pub fn transaction_identity(&self, ds: &Dataset) -> Result<StagedTransactionIdentity> {
        StagedTransactionIdentity::recorded_by(ds).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "version {} of {} records no transaction file",
                ds.version().version,
                ds.uri()
            ))
        })
    }

    /// Commit a staged first-touch dataset creation with no conflict retry.
    ///
    /// A create transaction is Lance's `Operation::Overwrite` at
    /// `read_version = 0`. `with_max_retries(0)` selects Lance's strict
    /// overwrite path: if another writer created the dataset after this
    /// transaction was staged, Lance refuses the stale read-version-0 commit
    /// instead of rebasing it over the winner. If both writers still observe
    /// absence, the object store's atomic manifest create admits exactly one.
    pub async fn commit_staged_create_exact(
        &self,
        dataset_uri: &str,
        staged: StagedWrite,
    ) -> Result<(Dataset, StagedTransactionIdentity)> {
        if staged.transaction.read_version != 0
            || !matches!(staged.transaction.operation, Operation::Overwrite { .. })
        {
            return Err(OmniError::manifest_internal(
                "staged dataset creation must be an Overwrite transaction at read version 0",
            ));
        }
        if staged.commit_metadata.affected_rows.is_some() {
            return Err(OmniError::manifest_internal(
                "staged dataset creation cannot carry affected-row metadata",
            ));
        }

        let store_params =
            crate::storage::lance_store_params_for_session(dataset_uri, &self.session)?;
        let handler = crate::storage_layer::lance_clone::configured_commit_handler(
            dataset_uri,
            &Some(store_params.clone()),
            None,
        )
        .await
        .map_err(OmniError::storage)?;
        let dataset =
            crate::lance_commit::commit_builder(crate::lance_commit::CommitDestination::Uri {
                uri: dataset_uri,
                session: self.session.clone(),
            })
            .with_commit_handler(handler)
            .use_stable_row_ids(true)
            .with_storage_format(LanceFileVersion::V2_2)
            .enable_v2_manifest_paths(true)
            .with_store_params(store_params)
            .with_skip_auto_cleanup(true)
            .with_max_retries(0)
            .execute(staged.transaction)
            .await
            .map_err(OmniError::storage)?;
        let committed_identity = dataset
            .read_transaction()
            .await
            .map_err(OmniError::storage)?
            .as_ref()
            .map(StagedTransactionIdentity::from)
            .ok_or_else(|| {
                OmniError::manifest_internal(
                    "Lance created a dataset without a readable transaction identity",
                )
            })?;
        Ok((dataset, committed_identity))
    }

    async fn commit_staged_with_mode(
        &self,
        ds: Arc<Dataset>,
        staged: StagedWrite,
        mode: StagedCommitMode,
    ) -> Result<(Dataset, Option<StagedTransactionIdentity>)> {
        // Skip Lance's auto-cleanup hook on every commit. OmniGraph owns version
        // GC explicitly (optimize.rs::cleanup_all_datasets); Lance's hook fires off
        // the *dataset's stored* `lance.auto_cleanup.*` config, which graphs
        // created before the v7 bump (6.0.1 defaulted auto_cleanup ON) still
        // carry — so `WriteParams::auto_cleanup = None` alone does NOT stop it on
        // upgraded graphs. Skipping here covers the staged write path (the main
        // data path) for new and legacy datasets alike, preventing Lance from
        // GC'ing versions the __manifest still pins for snapshots/time-travel.
        let mut builder = crate::lance_commit::commit_builder(ds).with_skip_auto_cleanup(true);
        if mode == StagedCommitMode::EffectFreeExact {
            builder = builder.with_max_retries(0);
        }
        if let Some(affected_rows) = staged.commit_metadata.affected_rows {
            builder = builder.with_affected_rows(affected_rows);
        }
        let commit = builder.execute(staged.transaction).await;
        let dataset = match mode {
            // This private branch is reached only by `commit_staged_exact`.
            // Its zero-retry contract is the operation-local proof that a
            // surfaced contention result is effect-free; ordinary staged
            // commits must retain the generic `Storage(Precondition)` meaning.
            StagedCommitMode::EffectFreeExact => commit.map_err(map_lance_exact_commit_error)?,
            StagedCommitMode::Generic => commit.map_err(OmniError::storage)?,
        };
        let committed_identity = if mode == StagedCommitMode::EffectFreeExact {
            dataset
                .read_transaction()
                .await
                .map_err(OmniError::storage)?
                .as_ref()
                .map(StagedTransactionIdentity::from)
        } else {
            None
        };
        Ok((dataset, committed_identity))
    }

    /// Plan a graph table's compaction: Lance's plan for `options`, plus one
    /// task of its own for every other fragment that still physically holds
    /// a dropped column ([`fragment_holds_dropped_column`]).
    ///
    /// This is how a dropped property's values are erased. Schema apply drops
    /// a property with a metadata-only `Operation::Project`, which keeps every
    /// data file that also holds a surviving column, the dropped values
    /// included, and Lance's planner selects fragments by size, deletions and
    /// overlays, never by dropped columns. Planning those fragments here makes
    /// every `optimize` rewrite them: the rewrite scans the current schema
    /// only, so the new data files and Blob sidecars hold no dropped value,
    /// and a later `cleanup` that no longer retains the versions before the
    /// rewrite deletes the old files. A single-fragment task is the shape
    /// Lance itself plans for a fragment that compacts alone (deletion
    /// materialization), and its `Rewrite` group replaces the fragment in
    /// place. A fragment a Lance task already rewrites, or one
    /// `options.excluded_fragment_ids` names, gets no task of its own.
    /// Lance applies its per-run source budgets (`max_source_fragments`,
    /// `max_source_rows`, `max_source_bytes`) to its own tasks only, so
    /// options that set one are refused rather than let the added tasks run
    /// outside it. The selection reads only the manifest, so a table holding
    /// no dropped column costs nothing beyond Lance's own planning.
    pub(crate) async fn plan_table_compaction(
        ds: &Dataset,
        options: &CompactionOptions,
    ) -> Result<CompactionPlan> {
        if options.max_source_fragments.is_some()
            || options.max_source_rows.is_some()
            || options.max_source_bytes.is_some()
        {
            return Err(OmniError::manifest_internal(format!(
                "compaction of {} sets a per-run source budget, which Lance applies only to \
                 its own tasks; the dropped-column tasks would run outside it",
                ds.uri()
            )));
        }
        let mut plan = plan_compaction(ds, options)
            .await
            .map_err(OmniError::storage)?;
        let live = ds.schema().field_ids().into_iter().collect::<HashSet<_>>();
        let mut skip = plan
            .tasks
            .iter()
            .flat_map(|task| task.fragments.iter().map(|fragment| fragment.id))
            .chain(
                options
                    .excluded_fragment_ids
                    .iter()
                    .map(|id| u64::from(*id)),
            )
            .collect::<HashSet<_>>();
        for fragment in ds.manifest.fragments.iter() {
            if fragment_holds_dropped_column(fragment, &live) && skip.insert(fragment.id) {
                plan.tasks
                    .push(TaskData::rewrite_fragments(vec![fragment.clone()]));
            }
        }
        Ok(plan)
    }

    /// RFC 0067: execute `plan` ([`Self::plan_table_compaction`]'s for `ds`)
    /// against a pinned base and stage the result as one `Rewrite`
    /// transaction. The caller plans once and hands that plan here, so the
    /// plan a run measured against its ceilings is the one it executes; a
    /// plan of another version is refused. The new fragments take ids above
    /// the base's high-water mark, so the commit needs no `ReserveFragments`
    /// (whose replay would not conflict with its twin). Its native address
    /// remap and replacement index files are staged in that same transaction. `None` when the plan has no task. Every task of a
    /// Blob table is sized before any executes, so a sizing refusal leaves no
    /// rewritten file behind. The tasks run side by side, each holding one
    /// permit of `limit` ([`MaintenanceBudget`]), the run's budget of heavy
    /// steps.
    pub async fn stage_compaction(
        &self,
        ds: &Dataset,
        plan: CompactionPlan,
        limit: &MaintenanceBudget,
    ) -> Result<Option<StagedCompaction>> {
        if plan.read_version != ds.manifest.version {
            return Err(OmniError::manifest_internal(format!(
                "compaction of {} was planned at version {} and cannot be staged against version {}",
                ds.uri(),
                plan.read_version,
                ds.manifest.version
            )));
        }
        Self::stage_compaction_plan(ds, plan, limit).await
    }

    /// #721: rewrite exactly the fragments `fragment_ids` names, one
    /// single-fragment task each, so the rewrite materializes their deleted
    /// rows whatever their deleted share (Lance's own shape for deletion
    /// materialization; `materialize_deletions_threshold` only chooses
    /// fragments at planning). Staged like [`Self::stage_compaction`];
    /// `None` when `fragment_ids` is empty. Refuses an id `ds` does not hold.
    pub async fn stage_fragment_rewrite(
        &self,
        ds: &Dataset,
        fragment_ids: &[u64],
    ) -> Result<Option<StagedCompaction>> {
        if fragment_ids.is_empty() {
            return Ok(None);
        }
        let mut tasks = Vec::with_capacity(fragment_ids.len());
        for id in fragment_ids {
            let fragment = ds
                .manifest
                .fragments
                .iter()
                .find(|fragment| fragment.id == *id)
                .ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "fragment {id} to rewrite is not in {} version {}",
                        ds.uri(),
                        ds.manifest.version
                    ))
                })?;
            tasks.push(TaskData::rewrite_fragments(vec![fragment.clone()]));
        }
        let plan = CompactionPlan {
            tasks,
            read_version: ds.manifest.version,
            options: CompactionOptions::default(),
        };
        Self::stage_compaction_plan(ds, plan, &MaintenanceBudget::new(1)).await
    }

    /// Decode one native rewrite task's old-to-new address inputs under the
    /// run's shared maintenance permit.
    fn compaction_remap_group(group: &RewriteGroup, addresses: &[u8]) -> Result<GroupInput> {
        let address_width = |id: u64| {
            u32::try_from(id).map_err(|_| {
                OmniError::manifest_internal("compaction exceeds Lance row-address range")
            })
        };
        let new_frags = group
            .new_fragments
            .iter()
            .map(|f| {
                let rows = f.physical_rows.ok_or_else(|| {
                    OmniError::manifest_internal(
                        "compacted fragment is missing its physical row count",
                    )
                })?;
                Ok((address_width(f.id)?, address_width(rows as u64)?))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(GroupInput {
            rewritten_old_row_addrs: roaring::RoaringTreemap::deserialize_from(addresses).map_err(
                |error| {
                    OmniError::manifest_internal(format!(
                        "invalid compaction row addresses: {error}"
                    ))
                },
            )?,
            old_frag_ids: group
                .old_fragments
                .iter()
                .map(|f| address_width(f.id))
                .collect::<Result<Vec<_>>>()?,
            new_frags,
        })
    }

    /// Execute a compaction plan against `ds` and stage its result as one
    /// `Rewrite`; see [`Self::stage_compaction`].
    async fn stage_compaction_plan(
        ds: &Dataset,
        plan: CompactionPlan,
        limit: &MaintenanceBudget,
    ) -> Result<Option<StagedCompaction>> {
        if plan.num_tasks() == 0 {
            return Ok(None);
        }
        if !ds.manifest().uses_stable_row_ids() {
            return Err(OmniError::manifest_internal(format!(
                "{}: graph compaction requires stable row IDs",
                ds.uri()
            )));
        }
        if plan.tasks.iter().any(|task| {
            !matches!(
                task.kind,
                lance::dataset::optimize::CompactionTaskKind::RewriteFragments
            )
        }) {
            return Err(OmniError::manifest_internal(
                "graph compaction requires fragment rewrite tasks",
            ));
        }
        let has_blob_columns = ds.schema().fields_pre_order().any(|field| field.is_blob());
        let mut tasks = plan.compaction_tasks().collect::<Vec<_>>();
        if has_blob_columns {
            for task in &mut tasks {
                let derived =
                    match Self::max_row_blob_bytes(ds, task.task.fragments.clone()).await? {
                        Some(bytes) => compaction_blob_batch_rows(bytes),
                        None => 1,
                    };
                let rows = task
                    .options
                    .batch_size
                    .map_or(derived, |set| set.min(derived));
                task.options.batch_size = Some(rows);
            }
        }
        // Unordered, as Lance's `compact_files` runs them, so a slow task
        // does not keep finished slots empty; sorting by task index puts the
        // results, and the fragment ids assigned from them below, back in
        // task order however the tasks interleave.
        let width = if has_blob_columns { 1 } else { limit.width() };
        let mut results = futures::stream::iter(tasks.into_iter().enumerate())
            .map(|(index, task)| {
                limit.run(async move {
                    if let (true, Some(rows)) = (has_blob_columns, task.options.batch_size) {
                        crate::instrumentation::record_compaction_blob_batch(rows);
                    }
                    let result = task.execute(ds).await.map_err(OmniError::storage)?;
                    Ok((index, result))
                })
            })
            .buffer_unordered(width)
            .try_collect::<Vec<_>>()
            .await?;
        results.sort_unstable_by_key(|(index, _)| *index);
        let results = results
            .into_iter()
            .map(|(_, result)| result)
            .collect::<Vec<_>>();
        let mut row_addresses = Vec::with_capacity(results.len());
        let mut next_id = ds.manifest().max_fragment_id().map_or(0, |id| id + 1);
        let mut metrics = CompactionMetrics::default();
        let mut groups = Vec::with_capacity(results.len());
        let mut new_fragments = Vec::new();
        let mut removed_fragment_ids = Vec::new();
        for result in results {
            metrics += result.metrics;
            let mut fresh = result.new_fragments;
            for fragment in &mut fresh {
                fragment.id = next_id;
                next_id += 1;
            }
            row_addresses.push(result.row_addrs);
            removed_fragment_ids.extend(result.original_fragments.iter().map(|f| f.id));
            new_fragments.extend(fresh.iter().cloned());
            groups.push(RewriteGroup {
                old_fragments: result.original_fragments,
                new_fragments: fresh,
            });
        }
        // Lance 15's address-domain indices must move their entries to the
        // detached rewrite's assigned fragment IDs. Its remapper writes the
        // replacement index files without publishing. Stable-ID indices keep
        // their native fragment-coverage update in the same Rewrite.
        // Lance attaches row addresses to every task when any table index uses
        // them. Only a segment covering a rewritten fragment needs this work.
        let source = groups.iter().flat_map(|group| &group.old_fragments);
        let rewritten_indices = if row_addresses.iter().any(Option::is_some)
            && Self::compaction_remaps_index(ds, source).await?
        {
            limit
                .run(async {
                    let remapper = DatasetIndexRemapperOptions::default()
                        .create_remapper(ds)
                        .await
                        .map_err(OmniError::storage)?
                        .ok_or_else(|| {
                            OmniError::manifest_internal(
                                "compaction returned row addresses without an index remapper",
                            )
                        })?;
                    let mut inputs = Vec::new();
                    for (addresses, group) in row_addresses.into_iter().zip(&groups) {
                        if let Some(addresses) = addresses {
                            inputs.push(Self::compaction_remap_group(group, &addresses)?);
                        }
                    }
                    let remap = RowAddrRemap::compact(inputs).map_err(OmniError::storage)?;
                    Ok(remapper
                        .remap_indices_with_context(remap, &removed_fragment_ids, &groups)
                        .await
                        .map_err(OmniError::storage)?
                        .into_iter()
                        .map(|index| RewrittenIndex {
                            old_id: index.old_id,
                            new_id: index.new_id,
                            new_index_details: index.index_details,
                            new_index_version: index.index_version,
                            new_index_files: index.files,
                        })
                        .collect())
                })
                .await?
        } else {
            Vec::new()
        };
        let transaction = Transaction::new(
            ds.version().version,
            Operation::Rewrite {
                groups,
                rewritten_indices,
                frag_reuse_index: None,
            },
            None,
        );
        Ok(Some(StagedCompaction {
            staged: StagedWrite::new(transaction, new_fragments, removed_fragment_ids),
            metrics,
        }))
    }

    /// Most managed Blob bytes in one row of `fragments`, from descriptors (externals count
    /// nothing); after an early stop, a lower bound that already derives one-row batches.
    /// `None` when a nested or non-Blob-v2 Blob field cannot be sized.
    async fn max_row_blob_bytes(ds: &Dataset, fragments: Vec<Fragment>) -> Result<Option<u64>> {
        let mut max = 0_u64;
        let sized = Self::visit_row_blob_bytes(ds, fragments, |rows| {
            max = rows.iter().copied().fold(max, u64::max);
            compaction_blob_batch_rows(max) != 1
        })
        .await?;
        Ok(sized.then_some(max))
    }

    /// Managed Blob bytes in `fragments`, from descriptors (externals count nothing and
    /// are never fetched); the count stops once it passes `ceiling`, so a value above
    /// `ceiling` is a lower bound. `None` when a nested or non-Blob-v2 Blob field cannot
    /// be sized.
    pub(crate) async fn managed_blob_bytes(
        ds: &Dataset,
        fragments: Vec<Fragment>,
        ceiling: u64,
    ) -> Result<Option<u64>> {
        let mut total = 0_u64;
        let sized = Self::visit_row_blob_bytes(ds, fragments, |rows| {
            total = rows.iter().fold(total, |sum, row| sum.saturating_add(*row));
            total <= ceiling
        })
        .await?;
        Ok(sized.then_some(total))
    }

    /// Scan the Blob descriptors of `fragments` and hand each batch's per-row managed
    /// bytes to `visit`, which returns false to stop. Returns false, scanning nothing,
    /// when a nested or non-Blob-v2 Blob field cannot be sized.
    async fn visit_row_blob_bytes(
        ds: &Dataset,
        fragments: Vec<Fragment>,
        mut visit: impl FnMut(&[u64]) -> bool,
    ) -> Result<bool> {
        if nested_blob_field(ds.schema()).is_some()
            || ds
                .schema()
                .fields
                .iter()
                .any(|field| field.is_blob() && !field.is_blob_v2())
        {
            return Ok(false);
        }
        let blob_columns = ds
            .schema()
            .fields
            .iter()
            .filter(|field| field.is_blob())
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>();
        if blob_columns.is_empty() {
            return Ok(true);
        }
        let mut stream =
            Self::scan_stream_with(ds, Some(&blob_columns), None, None, false, |scanner| {
                scanner.with_fragments(fragments);
                Ok(())
            })
            .await?;
        while let Some(batch) = stream.try_next().await.map_err(OmniError::storage)? {
            let mut row_bytes = vec![0_u64; batch.num_rows()];
            for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
                let descriptions =
                    column
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .ok_or_else(|| {
                            OmniError::blob_integrity(format!(
                                "expected Blob descriptions for '{}'",
                                field.name()
                            ))
                        })?;
                let decoder = BlobDescriptorDecoder::try_new(descriptions)?;
                for (row, total) in row_bytes.iter_mut().enumerate() {
                    if let BlobDescriptor::Managed { length } = decoder.classify(row)? {
                        *total = total.saturating_add(length);
                    }
                }
            }
            if !visit(&row_bytes) {
                break;
            }
        }
        Ok(true)
    }

    /// Stage creation of a new dataset without publishing its first manifest.
    ///
    /// Lance models creation as an `Operation::Overwrite` transaction based on
    /// version 0. Data files may be written by this call, but the dataset is not
    /// readable until [`Self::commit_staged_create_exact`] atomically creates
    /// version 1.
    pub async fn stage_create(&self, dataset_uri: &str, batch: RecordBatch) -> Result<StagedWrite> {
        let params = WriteParams {
            mode: WriteMode::Create,
            store_params: Some(crate::storage::lance_store_params_for_session(
                dataset_uri,
                &self.session,
            )?),
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            allow_external_blob_outside_bases: true,
            session: Some(self.session.clone()),
            auto_cleanup: None,
            skip_auto_cleanup: true,
            ..Default::default()
        };
        let transaction = InsertBuilder::new(dataset_uri)
            .with_params(&params)
            .execute_uncommitted(vec![batch])
            .await
            .map_err(|error| OmniError::storage(error).unpublished())?;
        if transaction.read_version != 0 {
            return Err(OmniError::manifest_internal(format!(
                "stage_create resolved '{}' at existing version {}; expected an absent dataset",
                dataset_uri, transaction.read_version
            )));
        }
        let new_fragments = match &transaction.operation {
            Operation::Overwrite { fragments, .. } => fragments.clone(),
            other => {
                return Err(OmniError::manifest_internal(format!(
                    "stage_create: unexpected Lance operation {:?}",
                    std::mem::discriminant(other)
                )));
            }
        };
        Ok(StagedWrite::new(transaction, new_fragments, Vec::new()))
    }

    /// The dataset schema with `renames` applied in place: each source field
    /// keeps its id, nullability, metadata (the unenforced primary key marker
    /// included) and indexes; only its name changes. Shared by the staged
    /// rename primitive and the writer's preflight dry run so both build one shape.
    pub(crate) fn renamed_schema(
        ds: &Dataset,
        renames: &[(String, String)],
    ) -> Result<LanceSchema> {
        let mut schema = ds.schema().clone();
        for (from, to) in renames {
            let field_id = ds
                .schema()
                .field(from)
                .ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "rename source column '{from}' does not exist in the dataset"
                    ))
                })?
                .id;
            if ds.schema().field(to).is_some() {
                return Err(OmniError::manifest_internal(format!(
                    "rename target column '{to}' already exists in the dataset"
                )));
            }
            let field = schema.mut_field_by_id(field_id).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "rename source column '{from}' (field {field_id}) is missing from the cloned schema"
                ))
            })?;
            field.name.clone_from(to);
        }
        schema.validate().map_err(OmniError::lance_internal)?;
        Ok(schema)
    }

    /// Stage a rename-only column alteration: `Operation::Project` over the
    /// same field ids, no fragment written or rewritten, nullability asserted
    /// preserved exactly as Lance's own `alter_columns` does for a rename (the
    /// RFC 0040 system-column upgrade's per-table effect). HEAD does NOT
    /// advance until [`Self::commit_staged_exact`].
    pub async fn stage_rename_columns(
        &self,
        ds: &Dataset,
        renames: &[(String, String)],
    ) -> Result<StagedWrite> {
        let schema = Self::renamed_schema(ds, renames)?;
        let transaction = TransactionBuilder::new(
            ds.manifest.version,
            Operation::Project {
                schema,
                preserves_nullability: true,
            },
        )
        .build();
        Ok(StagedWrite::new(transaction, Vec::new(), Vec::new()))
    }

    /// Most memory, in estimated bytes, the keys of one `@unique` promotion
    /// check may hold. A table whose keys need more is refused rather than
    /// risking the process (#721).
    pub(crate) const PROMOTION_UNIQUE_KEY_BYTES: usize = 1 << 30;

    /// Estimated resident bytes of one held key: its strings plus a fixed
    /// allowance for the set entry and the vector and string headers.
    fn promotion_key_bytes(key: &[String]) -> usize {
        64 + key.iter().map(|part| 24 + part.len()).sum::<usize>()
    }

    /// #721: judge the rows of `ds` against the constraints a schema promotion
    /// would add. Reads only the named columns.
    ///
    /// The null check reads deleted rows too (`include_deleted_rows`): a
    /// deleted row keeps its value in the data file, and the column is about
    /// to become non-nullable in Lance (lance#10557 is the same rule in
    /// Lance's own `alter_columns`). A null in a live row is a violation
    /// (`OG-MF-104`). A null only in deleted rows is not: the fragments that
    /// hold one come back in `purge_fragments`, for the caller to rewrite
    /// before tightening the column. The key check reads live rows only and
    /// reports the first key two of them share (`OG-MF-108`); it holds at
    /// most `PROMOTION_UNIQUE_KEY_BYTES` of keys and refuses a larger table.
    pub(crate) async fn promotion_check(
        ds: &Dataset,
        required: &[String],
        unique: &[Vec<String>],
    ) -> Result<PromotionCheck> {
        let mut check = PromotionCheck::default();
        let mut purge = BTreeSet::<u64>::new();
        for column in required {
            let mut scanner = ds.scan();
            scanner
                .project(&[column.as_str()])
                .map_err(OmniError::storage)?;
            scanner
                .with_row_id()
                .with_row_address()
                .include_deleted_rows();
            let mut stream = scanner
                .try_into_stream()
                .await
                .map_err(OmniError::storage)?;
            let mut live_nulls = 0usize;
            while let Some(batch) = stream.try_next().await.map_err(OmniError::storage)? {
                let lost = |name: &str| {
                    OmniError::manifest_internal(format!("promotion scan lost column '{name}'"))
                };
                let values = batch.column_by_name(column).ok_or_else(|| lost(column))?;
                if values.null_count() == 0 {
                    continue;
                }
                // A deleted row comes back with a null `_rowid`.
                let row_ids = batch
                    .column_by_name("_rowid")
                    .ok_or_else(|| lost("_rowid"))?;
                let row_addrs = batch
                    .column_by_name("_rowaddr")
                    .ok_or_else(|| lost("_rowaddr"))?
                    .as_any()
                    .downcast_ref::<arrow_array::UInt64Array>()
                    .ok_or_else(|| {
                        OmniError::manifest_internal("promotion scan: _rowaddr is not UInt64")
                    })?;
                for row in 0..batch.num_rows() {
                    if values.is_valid(row) {
                        continue;
                    }
                    if row_ids.is_null(row) {
                        purge.insert(row_addrs.value(row) >> 32);
                    } else {
                        live_nulls += 1;
                    }
                }
            }
            if live_nulls > 0 {
                check.violation = Some(format!(
                    "[{}] {live_nulls} row(s) hold a null in '{column}'; backfill them before making it required",
                    omnigraph_compiler::lint::codes::OG_MF_104.code
                ));
                return Ok(check);
            }
        }
        for group in unique {
            let mut scanner = ds.scan();
            scanner.project(group).map_err(OmniError::storage)?;
            let mut stream = scanner
                .try_into_stream()
                .await
                .map_err(OmniError::storage)?;
            let mut seen = HashSet::<Vec<String>>::new();
            let mut held = 0usize;
            while let Some(batch) = stream.try_next().await.map_err(OmniError::storage)? {
                let columns = group
                    .iter()
                    .map(|name| {
                        batch.column_by_name(name).cloned().ok_or_else(|| {
                            OmniError::manifest_internal(format!(
                                "promotion scan lost column '{name}'"
                            ))
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                for row in 0..batch.num_rows() {
                    let Some(key) = crate::loader::composite_unique_key(&columns, row)? else {
                        continue;
                    };
                    let bytes = Self::promotion_key_bytes(&key);
                    if seen.contains(&key) {
                        check.violation = Some(format!(
                            "[{}] value {} of {} is held by more than one row; make the values distinct before adding @unique",
                            omnigraph_compiler::lint::codes::OG_MF_108.code,
                            crate::loader::format_tuple(&key),
                            crate::loader::format_tuple(group),
                        ));
                        return Ok(check);
                    }
                    held += bytes;
                    if held > Self::PROMOTION_UNIQUE_KEY_BYTES {
                        return Err(OmniError::manifest(format!(
                            "@unique{} cannot be checked: its keys need more than an estimated {} bytes of memory",
                            crate::loader::format_tuple(group),
                            Self::PROMOTION_UNIQUE_KEY_BYTES
                        )));
                    }
                    seen.insert(key);
                }
            }
        }
        check.purge_fragments = purge.into_iter().collect();
        Ok(check)
    }

    /// Plan the metadata-only commits that move a table from its dataset
    /// schema to `target`, the desired physical schema in catalog order, with
    /// `renames` naming each renamed column as `(from, to)`. Reads only the
    /// manifest.
    ///
    /// A target column maps to the dataset column it is renamed from, or to
    /// the column of its own name, and keeps that column's field id, type,
    /// nullability and metadata (the unenforced primary key and the Blob-v2
    /// extension included), so the data files and indexes that reference the
    /// id keep serving it; only its name and its
    /// `omnigraph.stable_property_id` marker follow the target. A marker that
    /// names another property refuses. Every other target column is new: it
    /// must be nullable, and it takes a field id above every id the table's
    /// data files still reference (`Manifest::max_field_id`), so a fragment
    /// that lacks it reads it as null. A dataset column no target column maps
    /// to is dropped. A column whose type or nullability would change refuses:
    /// that needs a rewrite, which schema apply never plans.
    pub(crate) fn plan_schema_evolution(
        ds: &Dataset,
        target: &arrow_schema::Schema,
        renames: &[(String, String)],
    ) -> Result<SchemaEvolution> {
        let current = ds.schema();
        let mut source_of = HashMap::<&str, &str>::with_capacity(renames.len());
        for (from, to) in renames {
            if source_of.insert(to.as_str(), from.as_str()).is_some() {
                return Err(OmniError::manifest_internal(format!(
                    "schema evolution renames two columns to '{to}'"
                )));
            }
        }
        let mut fields = Vec::with_capacity(target.fields().len());
        let mut consumed = HashSet::<&str>::new();
        let mut renamed = false;
        let mut added = false;
        let mut tightens = false;
        for target_field in target.fields() {
            let name = target_field.name().as_str();
            let source = match source_of.get(name) {
                Some(from) if current.field(from).is_some() => Some(*from),
                // The rename was applied by an earlier step of this evolution.
                Some(_) if current.field(name).is_some() => Some(name),
                Some(from) => {
                    return Err(OmniError::manifest_internal(format!(
                        "column '{name}' is renamed from '{from}', which the dataset does not have"
                    )));
                }
                None => current.field(name).map(|_| name),
            };
            let Some(source) = source else {
                if !target_field.is_nullable() {
                    return Err(OmniError::manifest_internal(format!(
                        "new column '{name}' is not nullable; adding it without a rewrite needs a nullable column"
                    )));
                }
                fields.push(
                    lance::datatypes::Field::try_from(target_field.as_ref())
                        .map_err(OmniError::lance_internal)?,
                );
                added = true;
                continue;
            };
            if !consumed.insert(source) {
                return Err(OmniError::manifest_internal(format!(
                    "two target columns map to dataset column '{source}'"
                )));
            }
            let existing = current
                .field(source)
                .expect("the source column was found above");
            let desired = lance::datatypes::Field::try_from(target_field.as_ref())
                .map_err(OmniError::lance_internal)?;
            let tightening = existing.nullable && !desired.nullable;
            if existing.data_type() != desired.data_type()
                || (existing.nullable != desired.nullable && !tightening)
            {
                return Err(OmniError::manifest_internal(format!(
                    "column '{source}' cannot become '{name}' without a rewrite: {:?} (nullable {}) -> {:?} (nullable {})",
                    existing.data_type(),
                    existing.nullable,
                    desired.data_type(),
                    desired.nullable,
                )));
            }
            let mut field = existing.clone();
            if tightening {
                field.nullable = false;
                tightens = true;
            }
            if source != name {
                field.name = name.to_string();
                renamed = true;
            }
            match target_field
                .metadata()
                .get(crate::db::STABLE_PROPERTY_ID_METADATA_KEY)
            {
                Some(property_id) => {
                    match field
                        .metadata
                        .get(crate::db::STABLE_PROPERTY_ID_METADATA_KEY)
                    {
                        Some(existing_id) if existing_id != property_id => {
                            return Err(OmniError::manifest_internal(format!(
                                "column '{source}' carries property identity {existing_id}, not {property_id}"
                            )));
                        }
                        Some(_) => {}
                        None => {
                            field.metadata.insert(
                                crate::db::STABLE_PROPERTY_ID_METADATA_KEY.to_string(),
                                property_id.clone(),
                            );
                        }
                    }
                }
                None => {
                    if field
                        .metadata
                        .contains_key(crate::db::STABLE_PROPERTY_ID_METADATA_KEY)
                    {
                        return Err(OmniError::manifest_internal(format!(
                            "column '{source}' carries a property identity its target '{name}' lacks"
                        )));
                    }
                }
            }
            fields.push(field);
        }
        let dropped = current
            .fields
            .iter()
            .any(|field| !consumed.contains(field.name.as_str()));

        let mut evolved = LanceSchema {
            fields,
            metadata: current.metadata.clone(),
        };
        // Only the new columns (id -1) take ids, above every id the table's
        // data files still reference.
        evolved.set_field_id(Some(ds.manifest.max_field_id()));
        evolved.validate().map_err(OmniError::lance_internal)?;

        let expected = schema_columns(current);
        if !added {
            let project = (&evolved != current).then_some(evolved);
            return Ok(SchemaEvolution {
                project,
                merge: None,
                expected,
                tightens,
                purge_fragments: Vec::new(),
            });
        }
        let project = if renamed || dropped {
            let surviving = evolved
                .fields
                .iter()
                .filter(|field| current.field_by_id(field.id).is_some())
                .cloned()
                .collect();
            Some(LanceSchema {
                fields: surviving,
                metadata: current.metadata.clone(),
            })
        } else {
            None
        };
        Ok(SchemaEvolution {
            project,
            merge: Some(evolved),
            expected,
            tightens,
            purge_fragments: Vec::new(),
        })
    }

    /// Stage the next metadata-only commit of a planned schema evolution (see
    /// [`Self::plan_schema_evolution`]) against `ds`, or `None` when no step
    /// remains. Renames and drops stage first, as `Operation::Project`
    /// (Lance's own rename and drop); additions follow, as `Operation::Merge`
    /// over `ds`'s unchanged fragments (Lance's own all-null add). Lance
    /// refuses a Merge that moves a field ID onto an occupied sibling name,
    /// so a table with both kinds
    /// commits the Project detached and stages the Merge against that
    /// version: at most two commits. `ds` must have the columns the previous
    /// step left (the planned base first), or the step refuses. Neither step
    /// writes or rewrites a data file or reads a row; every surviving index
    /// keeps its coverage, and an index on a dropped column leaves with it.
    /// HEAD does NOT advance.
    pub async fn stage_schema_evolution(
        &self,
        ds: &Dataset,
        evolution: &mut SchemaEvolution,
    ) -> Result<Option<StagedWrite>> {
        if schema_columns(ds.schema()) != evolution.expected {
            return Err(OmniError::manifest_internal(format!(
                "schema evolution step staged against {} version {}, whose columns are not the ones the plan expects",
                ds.uri(),
                ds.manifest.version
            )));
        }
        let operation = if let Some(schema) = evolution.project.take() {
            evolution.expected = schema_columns(&schema);
            Operation::Project {
                schema,
                preserves_nullability: !evolution.tightens,
            }
        } else if let Some(schema) = evolution.merge.take() {
            evolution.expected = schema_columns(&schema);
            Operation::Merge {
                fragments: ds.manifest.fragments.as_ref().clone(),
                schema,
                preserves_nullability: true,
            }
        } else {
            return Ok(None);
        };
        let transaction = TransactionBuilder::new(ds.manifest.version, operation).build();
        Ok(Some(StagedWrite::new(transaction, Vec::new(), Vec::new())))
    }

    /// Stage an overwrite from one batch; see [`Self::stage_overwrite_batches`].
    pub async fn stage_overwrite(&self, ds: &Dataset, batch: RecordBatch) -> Result<StagedWrite> {
        self.stage_overwrite_batches(ds, vec![batch], WriteBudget::default(), 1)
            .await
    }

    /// Stage an overwrite (write_fragments + Operation::Overwrite { schema, fragments })
    /// from the batches as they were produced, never concatenated, through
    /// up to `writers` Lance writers at once. Returns a StagedWrite carrying
    /// the replacement fragments. HEAD does NOT advance.
    ///
    /// Lance shape: `InsertBuilder::with_params(WriteParams { mode: Overwrite, .. })
    /// .execute_uncommitted(batches)` produces a `Transaction` whose
    /// `Operation::Overwrite` carries the new schema + fragments, sized by
    /// Lance's own fragment target, and writes those files one after another.
    /// So the batches are cut at that target into contiguous chunks, one call
    /// per chunk with `writers` calls in flight, and the chunks' fragments
    /// are joined in chunk order into one `Operation::Overwrite`: the files
    /// one call would write, in the order it would write them, numbered by
    /// Lance at commit (the staged scan view numbers them `1..=n` itself,
    /// whatever each call numbered). A chunk that fails leaves the finished
    /// chunks' files unreferenced, like every staged-but-unpublished write.
    /// Zero-row batches contribute nothing; with no row at all the
    /// transaction carries no fragment and the first batch's schema, or the
    /// dataset's own schema when no batch was given. The transaction is
    /// committed via `commit_staged` (same call as `stage_append`).
    pub async fn stage_overwrite_batches(
        &self,
        ds: &Dataset,
        batches: Vec<RecordBatch>,
        write_budget: WriteBudget,
        writers: usize,
    ) -> Result<StagedWrite> {
        self.stage_overwrite_chunks(ds, batches, write_budget, writers, overwrite_chunk_rows())
            .await
    }

    /// [`Self::stage_overwrite_batches`] with the chunk target spelled out; refuses
    /// mixed schemas among the non-empty batches before any writer starts, as one
    /// Lance call would, since an overwrite takes whatever schema each call brings.
    async fn stage_overwrite_chunks(
        &self,
        ds: &Dataset,
        batches: Vec<RecordBatch>,
        write_budget: WriteBudget,
        writers: usize,
        chunk_rows: usize,
    ) -> Result<StagedWrite> {
        let schema = batches.first().map(RecordBatch::schema);
        let mut filled = batches.iter().filter(|batch| batch.num_rows() > 0);
        if let Some(first) = filled.next()
            && let Some(other) = filled.find(|batch| batch.schema() != first.schema())
        {
            return Err(OmniError::manifest_internal(format!(
                "stage_overwrite_batches: all batches must share one schema, {}",
                first_schema_difference(&first.schema(), &other.schema())
            )));
        }
        let chunks = overwrite_chunks(batches, chunk_rows)
            .into_iter()
            .enumerate()
            .map(|(index, batches)| {
                Ok(OverwriteChunk {
                    order: (0, index as u64),
                    batches,
                    lease: None,
                })
            });
        self.stage_overwrite_stream(
            ds,
            futures::stream::iter(chunks),
            schema,
            write_budget,
            writers,
        )
        .await
    }

    /// [`Self::stage_overwrite_batches`] over chunks as a producer cuts them:
    /// each chunk goes to a Lance writer as it arrives, `writers` in flight,
    /// and pulling pauses while they are; the finished calls' fragments are
    /// joined in `order` into one `Operation::Overwrite`, whatever order the
    /// writers returned in. A refusal from a writer waits for the writers in
    /// flight, deletes every file the finished calls wrote, and is returned; a
    /// producer's refusal first follows the producer to its end, dropping every
    /// later chunk unwritten, so the operator that owns the refused row parks
    /// its own verdict for the caller before the same deletion and return. A
    /// drop mid-stream deletes them off the runtime. `schema` is the
    /// transaction's when no chunk carries a row.
    pub(crate) async fn stage_overwrite_stream(
        &self,
        ds: &Dataset,
        chunks: impl futures::Stream<Item = Result<OverwriteChunk>> + Send,
        schema: Option<SchemaRef>,
        write_budget: WriteBudget,
        writers: usize,
    ) -> Result<StagedWrite> {
        let params = Arc::new(WriteParams {
            mode: WriteMode::Overwrite,
            file_writer_options: Some(budgeted_file_writer_options(write_budget)),
            enable_stable_row_ids: true,
            allow_external_blob_outside_bases: true,
            auto_cleanup: None,
            skip_auto_cleanup: true,
            ..Default::default()
        });
        let writers = writers.max(1);
        let ds = Arc::new(ds.clone());
        let mut written = WrittenChunks::new(Arc::clone(&ds));
        let mut in_flight = futures::stream::FuturesUnordered::new();
        let mut chunks = std::pin::pin!(chunks);
        let mut first_schema: Option<SchemaRef> = None;
        let mut failure: Option<OmniError> = None;
        let mut producer_refused = false;
        while failure.is_none() {
            while in_flight.len() >= writers {
                match in_flight.next().await {
                    Some(Ok(finished)) => written.push(finished),
                    Some(Err(error)) => {
                        failure = Some(error);
                        break;
                    }
                    None => break,
                }
            }
            if failure.is_some() {
                break;
            }
            let chunk = match chunks.next().await {
                Some(Ok(chunk)) => chunk,
                Some(Err(error)) => {
                    failure = Some(error);
                    producer_refused = true;
                    break;
                }
                None => break,
            };
            let OverwriteChunk {
                order,
                mut batches,
                lease,
            } = chunk;
            batches.retain(|batch| batch.num_rows() > 0);
            let Some(first) = batches.first() else {
                continue;
            };
            let seen = first_schema.get_or_insert_with(|| first.schema());
            if let Some(other) = batches.iter().find(|batch| batch.schema() != *seen) {
                failure = Some(OmniError::manifest_internal(format!(
                    "stage_overwrite_batches: all batches must share one schema, {}",
                    first_schema_difference(seen, &other.schema())
                )));
                break;
            }
            let ds = Arc::clone(&ds);
            let params = Arc::clone(&params);
            in_flight.push(async move {
                let transaction = InsertBuilder::new(ds)
                    .with_params(&params)
                    .execute_uncommitted(batches)
                    .await
                    .map_err(|error| OmniError::storage(error).unpublished())?;
                drop(lease);
                Ok::<_, OmniError>((order, transaction))
            });
        }
        while let Some(result) = in_flight.next().await {
            match result {
                Ok(finished) => written.push(finished),
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        if let Some(error) = failure {
            if producer_refused {
                while chunks.next().await.is_some() {}
            }
            written.discard().await;
            return Err(error);
        }
        let mut transactions = written.take();
        transactions.sort_by_key(|(order, _)| *order);
        let mut transactions = transactions.into_iter().map(|(_, transaction)| transaction);
        let (transaction, mut new_fragments) = match transactions.next() {
            None => {
                let schema = match schema.or(first_schema) {
                    Some(schema) => {
                        LanceSchema::try_from(schema.as_ref()).map_err(OmniError::lance_internal)?
                    }
                    None => ds.schema().clone(),
                };
                let transaction = TransactionBuilder::new(
                    ds.manifest.version,
                    Operation::Overwrite {
                        fragments: Vec::new(),
                        schema,
                        config_upsert_values: None,
                        initial_bases: None,
                    },
                )
                .build();
                (transaction, Vec::new())
            }
            Some(mut transaction) => {
                let fragments = match &mut transaction.operation {
                    Operation::Overwrite { fragments, .. } => fragments,
                    other => {
                        return Err(OmniError::manifest_internal(format!(
                            "stage_overwrite_batches: unexpected Lance operation {:?}",
                            std::mem::discriminant(other)
                        )));
                    }
                };
                for later in transactions {
                    match later.operation {
                        Operation::Overwrite {
                            fragments: chunk_fragments,
                            ..
                        } => fragments.extend(chunk_fragments),
                        other => {
                            return Err(OmniError::manifest_internal(format!(
                                "stage_overwrite_batches: unexpected Lance operation {:?}",
                                std::mem::discriminant(&other)
                            )));
                        }
                    }
                }
                let mut new_fragments = fragments.clone();
                new_fragments
                    .iter_mut()
                    .for_each(|fragment| fragment.id = 0);
                (transaction, new_fragments)
            }
        };
        // These IDs belong only to the pre-commit scan view. All committed
        // fragments are removed below, so provisional fragment IDs starting
        // at 1 and row IDs starting at 0 cannot collide within that view.
        // Only the cloned fragments are annotated: the untouched transaction
        // lets Lance 11 allocate committed IDs above the historical high-water
        // marks. Staged IDs must never be treated as committed identity.
        assign_fragment_ids(&mut new_fragments, 1);
        if ds.manifest.uses_stable_row_ids() {
            assign_row_id_meta(&mut new_fragments, 0)?;
        }
        // Overwrite REPLACES every committed fragment. For
        // read-your-writes via scan_with_staged, list every committed
        // fragment in removed_fragment_ids so the post-stage view shows
        // ONLY the staged fragments.
        let removed_fragment_ids: Vec<u64> = ds.manifest.fragments.iter().map(|f| f.id).collect();
        Ok(StagedWrite::new(
            transaction,
            new_fragments,
            removed_fragment_ids,
        ))
    }

    /// Stage a batch of full-table index builds as one Lance transaction.
    ///
    /// Each builder writes its immutable index artifact and returns complete
    /// `IndexMetadata` through pinned Lance's public `execute_uncommitted` surface.
    /// All metadata is based on the same pinned dataset version and is wrapped
    /// in one `Operation::CreateIndex`, so committing any number of requested
    /// BTREE, FTS, and vector indexes advances the table exactly once. HEAD does
    /// not move during this method.
    ///
    /// This intentionally covers OmniGraph's current one-segment full-table
    /// vector shape. Lance's generic multi-segment commit helper remains an
    /// inline-commit API and is not used here.
    ///
    /// The builds count against `limit`, which the maintenance pass owns and
    /// shares across the tables it stages.
    pub async fn stage_create_indices(
        &self,
        ds: &Dataset,
        specs: &[IndexBuildSpec],
        limit: &MaintenanceBudget,
    ) -> Result<StagedWrite> {
        if specs.is_empty() {
            return Err(OmniError::manifest_internal(
                "stage_create_indices requires at least one index specification",
            ));
        }
        let (batch, vector_builds) = Self::create_index_batch(ds, specs, limit).await?;
        let staged = batch.stage(ds.manifest.version).ok_or_else(|| {
            OmniError::manifest_internal(
                "stage_create_indices built no index for its specifications",
            )
        })?;
        // Preserve the existing build-count probe while moving the vector
        // operation from inline commit to staged publication. Record only once
        // the entire batch staged successfully.
        for _ in 0..vector_builds {
            crate::instrumentation::record_stage_vector_index();
        }
        Ok(staged)
    }

    /// The batch `specs` build from `ds`, with the number of vector indexes
    /// in it. Each new index replaces any index of its name and, for full
    /// text, every full-text segment on its column.
    async fn create_index_batch(
        ds: &Dataset,
        specs: &[IndexBuildSpec],
        limit: &MaintenanceBudget,
    ) -> Result<(IndexBatch, usize)> {
        let read_version = ds.manifest.version;
        let existing_indices = ds
            .load_indices()
            .await
            .map_err(|error| OmniError::storage_context("stage_create_indices", error))?;
        for spec in specs {
            let (column, index_type) = spec.column_and_kind();
            if column.is_empty() {
                return Err(OmniError::manifest_internal(format!(
                    "stage_create_indices received an empty {index_type} column name"
                )));
            }
        }

        // Independent BTREE builds overlap under `limit`; any other kind (a
        // BITMAP, LABEL_LIST, NGRAM, full-text or vector build) runs alone.
        // Each builds from the same snapshot and the results join the batch
        // in specification order, so the batch is the one a serial loop
        // builds. Observing a build error in that order drops outstanding
        // builds. Files they wrote remain unreferenced.
        let builds = specs.iter().map(|spec| async move {
            let (column, index_type) = spec.column_and_kind();
            let mut ds_clone = ds.clone();
            let _permit = limit.permit_for(spec.index_type()).await?;
            let built = match spec {
                IndexBuildSpec::BTree { column, name } => {
                    let params = ScalarIndexParams::default();
                    let columns = [column.as_str()];
                    let mut builder =
                        ds_clone.create_index_builder(&columns, IndexType::BTree, &params);
                    // Same-snapshot builders cannot see each other's new
                    // default names; companions need explicit distinct names
                    // even with Lance 13's sequential collision avoidance,
                    // which suffixes a default name only against the
                    // committed indexes (`index/create.rs`).
                    if let Some(name) = name {
                        builder = builder.name(name.clone());
                    }
                    let _probe = crate::instrumentation::enter_index_build_probe().await;
                    builder.replace(true).execute_uncommitted().await
                }
                IndexBuildSpec::Scalar { column, family } => {
                    let params = ScalarIndexParams::default();
                    ds_clone
                        .create_index_builder(&[column.as_str()], family.index_type(), &params)
                        .name(scalar_index_name(column, *family))
                        .replace(true)
                        .execute_uncommitted()
                        .await
                }
                IndexBuildSpec::FullText { column, analysis } => {
                    let params = fts_analysis::native_params(analysis.profile)?;
                    ds_clone
                        .create_index_builder(&[column.as_str()], IndexType::Inverted, &params)
                        .replace(true)
                        .execute_uncommitted()
                        .await
                }
                IndexBuildSpec::Vector { column, distance } => {
                    let params = lance::index::vector::VectorIndexParams::ivf_flat(
                        ENGINE_VECTOR_PARTITIONS,
                        metric_type(*distance),
                    );
                    ds_clone
                        .create_index_builder(&[column.as_str()], IndexType::Vector, &params)
                        .replace(true)
                        .execute_uncommitted()
                        .await
                }
            };
            built.map_err(|error| {
                OmniError::storage_context(
                    format!("stage_create_indices: build {index_type} index on '{column}'"),
                    error,
                )
            })
        });
        let built: Vec<_> = futures::stream::iter(builds.collect::<Vec<_>>())
            .buffered(limit.width())
            .try_collect()
            .await?;

        let mut new_indices = Vec::with_capacity(specs.len());
        let mut new_names = std::collections::HashSet::with_capacity(specs.len());
        let mut vector_builds = 0usize;
        let mut full_text_fields = HashSet::new();
        let mut vector_fields = HashSet::new();
        for (spec, mut new_idx) in specs.iter().zip(built) {
            if new_idx.dataset_version != read_version {
                return Err(OmniError::manifest_internal(format!(
                    "staged index '{}' was built from dataset version {}, expected {}",
                    new_idx.name, new_idx.dataset_version, read_version
                )));
            }
            if let IndexBuildSpec::FullText { analysis, .. } = spec {
                fts_compat::write_certificate(
                    ds,
                    &mut new_idx,
                    &analysis.fingerprint,
                    analysis.profile,
                    fts_analysis::native_build(),
                )
                .await?;
                full_text_fields.extend(new_idx.fields.iter().copied());
            }
            if let IndexBuildSpec::Vector { .. } = spec {
                vector_builds += 1;
                vector_fields.extend(new_idx.fields.iter().copied());
            }
            if !new_names.insert(new_idx.name.clone()) {
                return Err(OmniError::manifest_internal(format!(
                    "stage_create_indices produced duplicate index name '{}'",
                    new_idx.name
                )));
            }
            new_indices.push(new_idx);
        }

        // A new vector index replaces every vector index on its column,
        // whatever its name, so an index built for another distance is
        // removed with it.
        let removed_indices: Vec<IndexMetadata> = existing_indices
            .iter()
            .filter(|idx| {
                new_names.contains(&idx.name)
                    || (is_full_text_index(idx)
                        && idx
                            .fields
                            .iter()
                            .any(|field| full_text_fields.contains(field)))
                    || (!is_system_index(idx)
                        && Self::index_is_vector(idx)
                        && idx.fields.iter().any(|field| vector_fields.contains(field)))
            })
            .cloned()
            .collect();
        Ok((
            IndexBatch {
                new_indices,
                removed_indices,
            },
            vector_builds,
        ))
    }

    /// Run a scan with optional uncommitted staged writes visible
    /// alongside the committed snapshot. When `staged` is empty this is
    /// identical to `scan(...)`.
    ///
    /// Composes the visible fragment list as `committed - removed + new`:
    /// the committed manifest's fragments, minus any fragment IDs that
    /// staged `Operation::Update`s (merge_insert rewrites) have superseded,
    /// plus the staged new/updated fragments. Without the `removed`
    /// filter, a merge_insert that rewrites an existing fragment would
    /// surface twice — once via the original committed fragment, once via
    /// the rewrite in `new_fragments`.
    ///
    /// **Filtered staged reads were incomplete before Lance 9.0.0.** Through
    /// 9.0.0-rc.1, a `Some(filter)` scan pushed the predicate to per-fragment
    /// scans with stats-based pruning, and uncommitted fragments produced by
    /// `write_fragments_internal` lack the per-column statistics committed
    /// fragments carry — so Lance's optimizer dropped them from the filtered
    /// scan even when their data matched, and `scanner.use_stats(false)` did
    /// not bypass it. Lance 9.0.0 closed that gap: matching staged rows are
    /// now returned. `staged_tests::scan_with_staged_with_filter_returns_
    /// matching_staged_rows` pins the current behavior.
    ///
    /// Combining independently staged keyed writes does not resolve their
    /// overlapping keys: each write saw only the committed snapshot. The
    /// keyed-write staging tests pin that limitation.
    ///
    /// Production never depended on either side of this. The engine's
    /// `MutationStaging` accumulator unions in-memory pending batches with
    /// the committed scan via DataFusion `MemTable` for read-your-writes
    /// (see `scan_with_pending`), and no production caller passes a filter
    /// here. This method remains on the surface for primitive-level testing.
    // Sealed storage surface, pinned by name in tests/forbidden_apis.rs; no
    #[allow(dead_code)]
    pub async fn scan_with_staged(
        &self,
        ds: &Dataset,
        staged: &[StagedWrite],
        projection: Option<&[&str]>,
        filter: Option<&str>,
    ) -> Result<Vec<RecordBatch>> {
        if staged.is_empty() {
            return self.scan(ds, projection, filter, None).await;
        }
        let mut scanner = ds.scan();
        if let Some(cols) = projection {
            let owned: Vec<String> = cols.iter().map(|s| s.to_string()).collect();
            scanner.project(&owned).map_err(OmniError::storage)?;
        }
        if let Some(f) = filter {
            scanner.filter(f).map_err(OmniError::storage)?;
        }
        scanner.with_fragments(combine_committed_with_staged(ds, staged));
        if filter.is_some() {
            validate_full_text_scan(ds, &scanner).await?;
        }
        let stream = scanner
            .try_into_stream()
            .await
            .map_err(OmniError::storage)?;
        stream.try_collect().await.map_err(OmniError::storage)
    }

    /// Scan committed via Lance + apply the same filter to in-memory
    /// pending batches via DataFusion `MemTable`, concat the two result
    /// streams. The replacement for `scan_with_staged` in engine code:
    /// the staged-write writer accumulates input batches in memory and
    /// unions them with the committed snapshot at read time,
    /// sidestepping the `Scanner::with_fragments` filter-pushdown
    /// limitation documented on `scan_with_staged`.
    ///
    /// `committed_ds` should be opened at the pre-mutation
    /// `expected_version` (the same version captured in `MutationStaging::expected_versions`
    /// at first touch of the table). `pending_batches` are the per-table
    /// accumulator's batches in their input shape. `pending_schema` is
    /// the schema of the accumulated batches; passing `None` falls back
    /// to the schema of the first pending batch.
    ///
    /// `filter` is the Lance / DataFusion SQL predicate. It is applied
    /// to both sides — Lance pushes it down on the committed side; the
    /// pending side runs it through a fresh DataFusion `SessionContext`
    /// with the batches registered as a `MemTable` named `pending`.
    ///
    /// `key_column` controls how committed and pending are unioned:
    /// - **`None` (union semantics)**: every committed row that matches
    ///   the filter and every pending row that matches the filter is
    ///   returned. Correct when committed and pending cannot share a
    ///   primary key — e.g., Append-mode loads with ULID-generated ids,
    ///   or any read where pending hasn't been used to update committed
    ///   rows.
    /// - **`Some(col)` (merge / shadow semantics)**: committed rows whose
    ///   `col` value appears in any pending batch are EXCLUDED from the
    ///   result; only pending's view of those rows is returned. Required
    ///   for Merge-mode reads (e.g., `execute_update` on the engine path)
    ///   so a chained `update` doesn't see stale committed values that
    ///   a prior op already updated in pending. Without this, a predicate
    ///   like `where age > 30` can match a row that an earlier
    ///   `set age = 20` already moved out of range.
    ///
    /// The committed side is always streamed so this mutation-only helper can
    /// enforce its resource budget incrementally, including when there are no
    /// pending batches.
    pub async fn scan_with_pending(
        &self,
        committed_ds: &Dataset,
        pending_batches: &[RecordBatch],
        pending_schema: Option<SchemaRef>,
        projection: Option<&[&str]>,
        filter: Option<Expr>,
        key_column: Option<&str>,
        budget: PendingScanBudget,
    ) -> Result<Vec<RecordBatch>> {
        // Contract: when merge-shadow semantics are requested via
        // `key_column`, the committed-side projection MUST include that
        // column so we can filter committed rows whose key appears in
        // pending. Silently dropping the shadow when projection omits
        // the key would re-introduce union semantics behind the
        // caller's back. Reject up front with a clear error so callers
        // either (a) include the key in projection or (b) drop
        // `key_column` if union is what they wanted.
        if let (Some(key_col), Some(cols)) = (key_column, projection) {
            if !cols.contains(&key_col) {
                return Err(OmniError::manifest_internal(format!(
                    "scan_with_pending: key_column '{}' must appear in projection \
                     when merge-shadow semantics are requested (got projection = {:?})",
                    key_col, cols
                )));
            }
        }

        // Pending is already bounded by MutationStaging, so evaluate its
        // predicate first. Its complete key set (including pending rows that
        // do not match this predicate) is retained separately and shadows the
        // committed side before that side is charged to the output budget.
        let pending_keys = match key_column {
            Some(key_col) => collect_string_column_values(pending_batches, key_col)?,
            None => std::collections::HashSet::new(),
        };
        let pending = if pending_batches.is_empty() {
            Vec::new()
        } else {
            scan_pending_batches(pending_batches, pending_schema, projection, filter.clone())
                .await?
        };
        let mut account = PendingScanAccount::new(budget)?;
        let pending = account.retain_all(pending)?;

        let scan_rows = account.next_scan_rows();
        let scan_bytes = account.next_scan_bytes();
        // An identity equality on the merge key alone reaches Lance; the rest
        // is rechecked on the row it returns, when the projection holds it.
        let (filter, recheck) = match (filter, key_column) {
            (Some(filter), Some(id_column)) => match split_identity_probe(&filter, id_column) {
                Some((probe, recheck))
                    if projection.is_none_or(|columns| {
                        recheck
                            .column_refs()
                            .iter()
                            .all(|column| columns.contains(&column.name.as_str()))
                    }) =>
                {
                    (Some(probe), Some(recheck))
                }
                _ => (Some(filter), None),
            },
            (filter, _) => (filter, None),
        };
        let mut stream =
            Self::scan_stream_with(committed_ds, projection, None, None, false, |scanner| {
                if let Some(filter) = filter {
                    scanner.filter_expr(filter);
                }
                // Scanner byte batches are approximate, so correctness comes
                // from the per-emission accounting below. These values keep a
                // normal scan from decoding the entire match set before that
                // accounting can return the typed limit.
                scanner.batch_size(scan_rows);
                scanner.batch_size_bytes(scan_bytes);
                Ok(())
            })
            .await?;

        let mut committed = Vec::new();
        while let Some(batch) = stream.try_next().await.map_err(OmniError::storage)? {
            let batch = match &recheck {
                Some(recheck) => recheck_batch(batch, recheck)?,
                None => batch,
            };
            let batch = if let Some(key_col) = key_column
                && !pending_keys.is_empty()
            {
                filter_out_rows_where_string_in(vec![batch], key_col, &pending_keys)?
                    .into_iter()
                    .next()
                    .expect("one committed input batch produces one shadow-filtered batch")
            } else {
                batch
            };
            if batch.num_rows() == 0 {
                continue;
            }
            committed.push(account.retain(batch)?);
        }

        committed.extend(pending);
        Ok(committed)
    }

    /// Read a blob-bearing table as a full logical merge source while retaining
    /// [`Self::scan_with_pending`]'s merge-shadow semantics.
    ///
    /// Lance normally scans blob-v2 columns as physical descriptor structs.
    /// Those descriptors are a read representation, not valid writer input: a
    /// full-row merge sends them through the blob writer, which requires the
    /// logical `Struct<data, uri>` shape and fails with `Blob struct missing
    /// data field`. This remained hidden while an `id` BTREE forced Lance's
    /// partial-column merge plan; once index creation became reconciler-owned,
    /// an index-absent table correctly selected the full-scan plan and exposed
    /// the representation mismatch.
    ///
    /// A first scan evaluates `filter` with blob columns excluded and retains
    /// stable row ids, so the matched rows' non-blob bytes are charged before
    /// any descriptor is read. Full descriptor rows are then taken by those
    /// ids without a filter, and only their payloads are rebuilt as logical
    /// [`BlobArrayBuilder`] columns. Pending rows already carry logical blob
    /// arrays; both sides have the dataset's full logical schema before the
    /// existing shadow union. The resulting batch is therefore valid for either
    /// of Lance's merge plans, making physical index presence a performance
    /// detail rather than a correctness precondition.
    ///
    /// Updates replace whole Blob columns. Sparse upserts also project
    /// away wholly supplied scalar/vector columns, and mask replaced Blob
    /// cells before inspecting the descriptors of a mixed batch.
    pub async fn scan_with_pending_materialized_blobs(
        &self,
        committed_ds: &Dataset,
        pending_batches: &[RecordBatch],
        pending_schema: Option<SchemaRef>,
        filter: Option<Expr>,
        key_column: Option<&str>,
        projection: PendingProjection<'_>,
        budget: PendingScanBudget,
    ) -> Result<Vec<RecordBatch>> {
        let omitted = match &projection {
            PendingProjection::ReplaceBlobs(names) => {
                if let Some(unknown) = names.iter().find(|name| {
                    !committed_ds
                        .schema()
                        .fields
                        .iter()
                        .any(|f| f.is_blob() && f.name == **name)
                }) {
                    return Err(OmniError::manifest_internal(format!(
                        "cannot omit '{unknown}' from a Blob-materializing scan: it is not a Blob column"
                    )));
                }
                names.to_vec()
            }
            PendingProjection::Upsert { supplied, .. } => supplied
                .iter()
                .filter(|(name, mask)| Some(*name) != key_column && mask.true_count() == mask.len())
                .map(|(name, _)| *name)
                .collect(),
        };
        let kept = committed_ds
            .schema()
            .fields
            .iter()
            .filter(|f| !omitted.contains(&f.name.as_str()))
            .map(|f| f.name.as_str())
            .collect::<Vec<_>>();
        let pending_projection = (!omitted.is_empty()).then_some(kept.as_slice());
        if !committed_ds
            .schema()
            .fields
            .iter()
            .any(|field| field.is_blob())
        {
            return self
                .scan_with_pending(
                    committed_ds,
                    pending_batches,
                    pending_schema,
                    pending_projection,
                    filter,
                    key_column,
                    budget,
                )
                .await;
        }
        let mut carried = if omitted.is_empty() {
            committed_ds.schema().clone()
        } else {
            committed_ds
                .schema()
                .project(&kept)
                .map_err(OmniError::lance_internal)?
        };
        // A masked descriptor is a transient null even for a required field.
        // The caller restores each replaced value before validation.
        if let PendingProjection::Upsert { supplied, .. } = &projection {
            for field in &mut carried.fields {
                if field.is_blob()
                    && supplied
                        .iter()
                        .any(|(name, mask)| *name == field.name && mask.true_count() != 0)
                {
                    field.nullable = true;
                }
            }
        }

        // Select the matched rows without blob columns, retaining stable
        // `_rowid`, then take exactly those full descriptor rows without a
        // filter and rebuild their logical blobs. The two-read shape is kept
        // for its accounting order: the non-blob bytes of a match are charged
        // before any descriptor is read. It no longer avoids a Lance defect:
        // Lance 11 projects Blob-v2 descriptors in a filtered scan (pinned by
        // the lance_surface_guards test
        // `filtered_scan_projects_blob_descriptors_on_indexed_multi_fragment_table`).
        // Payload I/O remains proportional to matched rows and independent of
        // which merge/index plan Lance selects later.
        let non_blob_columns = carried
            .fields
            .iter()
            .filter(|field| !field.is_blob())
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>();
        let pending_keys = match key_column {
            Some(key_col) => collect_string_column_values(pending_batches, key_col)?,
            None => std::collections::HashSet::new(),
        };
        let pending = if pending_batches.is_empty() {
            Vec::new()
        } else {
            scan_pending_batches(pending_batches, pending_schema, None, filter.clone()).await?
        };
        let pending = match &pending_projection {
            None => pending,
            Some(kept) => pending
                .into_iter()
                .map(|batch| {
                    let indices = kept
                        .iter()
                        .map(|name| {
                            batch.schema().index_of(name).map_err(|_| {
                                OmniError::manifest_internal(format!(
                                    "pending batch missing column '{name}'"
                                ))
                            })
                        })
                        .collect::<Result<Vec<_>>>()?;
                    batch.project(&indices).map_err(OmniError::arrow_internal)
                })
                .collect::<Result<Vec<_>>>()?,
        };
        let mut account = PendingScanAccount::new(budget)?;
        let pending = account.retain_all(pending)?;
        let carried_without_blobs: Option<SchemaRef> =
            (!carried.fields.iter().any(|field| field.is_blob()))
                .then(|| Arc::new((&carried).into()));

        let scan_rows = account.next_scan_rows();
        let scan_bytes = account.next_scan_bytes();
        let mut matched = Self::scan_stream_with(
            committed_ds,
            Some(&non_blob_columns),
            None,
            None,
            true,
            |scanner| {
                if let Some(filter) = filter {
                    scanner.filter_expr(filter);
                }
                scanner.batch_size(scan_rows);
                scanner.batch_size_bytes(scan_bytes);
                Ok(())
            },
        )
        .await?;

        let mut committed = Vec::new();
        while let Some(batch) = matched.try_next().await.map_err(OmniError::storage)? {
            // Shadow before row charging and before any blob handle/read. A
            // prior pending row owns the logical id even when it no longer
            // matches this update predicate.
            let batch = if let Some(key_col) = key_column
                && !pending_keys.is_empty()
            {
                filter_out_rows_where_string_in(vec![batch], key_col, &pending_keys)?
                    .into_iter()
                    .next()
                    .expect("one committed input batch produces one shadow-filtered batch")
            } else {
                batch
            };
            if batch.num_rows() == 0 {
                continue;
            }
            account.ensure_additional_rows(batch.num_rows())?;
            if let Some(schema) = &carried_without_blobs {
                let carried_rows = predicate_rows_as(schema, &batch)?;
                committed.push(account.retain(carried_rows)?);
                continue;
            }

            // This predicate scan contains every logical non-blob column and
            // `_rowid`, but no blob descriptors/payloads. Charge the logical
            // columns now so an already-overwide match fails before
            // `take_rows` performs the second full-row read. A scanner batch
            // can share buffers with rows it does not contain, so measure a
            // copy of the matched rows, as `PendingScanAccount::retain` does.
            let batch = copy_batch_range(&batch, 0, batch.num_rows())?;
            let non_blob_bytes = non_blob_column_bytes(&carried, &batch)?;
            account.remaining_bytes_after(non_blob_bytes)?;
            let payload_budget = account.write_budget.bytes() - account.payload_bytes;

            let row_ids = batch
                .column_by_name("_rowid")
                .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| {
                    OmniError::manifest_internal("expected _rowid in predicate-matched blob scan")
                })?
                .values()
                .to_vec();
            if row_ids.is_empty() {
                continue;
            }
            let descriptors = committed_ds
                .take_rows(&row_ids, carried.clone())
                .await
                .map_err(OmniError::storage)?;
            // A full-row merge rewrites a carried URI as managed bytes.
            // Refuse before authorization or network I/O when the caller
            // promised that an omitted property would retain its reference.
            let descriptors = if let PendingProjection::Upsert { rows, supplied } = &projection {
                let descriptors =
                    mask_replaced_blobs(&carried, descriptors, key_column, rows, supplied)?;
                let mut selection = PersistedBlobSelection::default();
                selection.include_batch(&descriptors)?;
                if selection.external_cell_count() != 0 {
                    return Err(OmniError::manifest(format!(
                        "upsert on '{}' cannot preserve an omitted external Blob in a row rewrite. Use a column update or supply a complete replacement",
                        account.table_key()
                    )));
                }
                descriptors
            } else {
                descriptors
            };
            let materialized = match self
                .materialize_blob_batch_with_row_ids(
                    committed_ds,
                    &carried,
                    descriptors.clone(),
                    &row_ids,
                    Some(payload_budget),
                    None,
                    None,
                )
                .await
            {
                Err(error @ OmniError::ExternalBlobPolicy { .. }) => {
                    return Err(self
                        .stored_external_blob_denial(
                            &carried,
                            &descriptors,
                            key_column,
                            account.table_key(),
                        )
                        .unwrap_or(error));
                }
                Err(OmniError::ResourceLimitExceeded {
                    ref resource,
                    actual,
                    ..
                }) if resource == MATERIALIZED_BLOB_PAYLOAD_BYTES => {
                    let actual = account.payload_bytes.checked_add(actual).ok_or_else(|| {
                        OmniError::manifest_internal("pending scan byte count overflow")
                    })?;
                    return Err(OmniError::resource_limit(
                        MATERIALIZED_BLOB_PAYLOAD_BYTES,
                        account.write_budget.bytes(),
                        actual,
                    ));
                }
                Err(error) => return Err(error),
                Ok(materialized) => materialized,
            };
            committed.push(account.retain(materialized)?);
        }

        committed.extend(pending);
        Ok(committed)
    }

    /// Select the rows an `update` matches and decide how its write lands
    /// (issue #1264): as a column patch, Lance's `RewriteColumns`, which writes
    /// `id` and the assigned columns into a data file beside each touched
    /// fragment and never reads or writes the `request.omitted` columns; or as
    /// whole rows, the keyed upsert every other write uses.
    ///
    /// One filtered scan reads the carried columns (every column but the
    /// omitted ones) with `_rowid` and `_rowaddr`; on a table whose omitted
    /// columns are all vectors it reads those too, so a row rewrite reads
    /// what it always did (a patch then drops them unwritten). That fixes
    /// [`UpdateWriteCost::patch_bytes`] and a lower bound of
    /// [`UpdateWriteCost::rows_bytes`] (the carried columns and the vectors at
    /// full width); a patch that beats the bound is chosen without reading any
    /// omitted column. Otherwise the matched rows' omitted columns are taken by
    /// `_rowid` (vectors and Blob descriptors, never a payload), which a row
    /// rewrite needs anyway: their managed Blob lengths complete the estimate,
    /// and a stored external reference selects the patch whatever the
    /// estimate, because only the patch keeps it without reading or refusing
    /// it. (On a vector-only table the bound is the whole estimate.)
    ///
    /// A patch returns the carried columns, schema order, for validation; the
    /// patch source is cut from them at staging. Rows rebuild the taken Blobs,
    /// as [`Self::scan_with_pending_materialized_blobs`] does, and return the
    /// dataset's full logical schema. The caller holds no pending row of the
    /// table, so this scan has no merge-shadow side.
    pub async fn scan_update_matches(
        &self,
        ds: &Dataset,
        request: &UpdateMatchRequest,
        filter: Expr,
        budget: PendingScanBudget,
    ) -> Result<UpdateMatches> {
        let schema = ds.schema();
        if request.omitted.is_empty() {
            return Err(OmniError::manifest_internal(
                "scan_update_matches: a column patch must omit at least one column",
            ));
        }
        let mut vector_row_bytes = 0_u64;
        let mut omitted_blobs = Vec::new();
        for name in &request.omitted {
            let field = schema.field(name).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "scan_update_matches: omitted column '{name}' is not in the table"
                ))
            })?;
            let width = if field.is_blob() {
                field.is_blob_v2().then_some(0)
            } else {
                fixed_width_row_bytes(&field.data_type())
            };
            let Some(width) = width else {
                // A legacy Blob or a vector of non-primitive items: no patch
                // is estimated, so the update rewrites whole rows as before.
                let batches = self
                    .scan_with_pending_materialized_blobs(
                        ds,
                        &[],
                        None,
                        Some(filter),
                        Some(&request.id_column),
                        PendingProjection::ReplaceBlobs(&[]),
                        budget,
                    )
                    .await?;
                return Ok(UpdateMatches {
                    mode: UpdateWriteMode::Rows,
                    cost: UpdateWriteCost::default(),
                    batches,
                });
            };
            if field.is_blob() {
                omitted_blobs.push(name.as_str());
            }
            vector_row_bytes = vector_row_bytes
                .checked_add(width)
                .ok_or_else(|| OmniError::manifest_internal("vector row bytes overflow"))?;
        }
        let mut assigned_field_ids: Vec<(HashSet<i32>, u64)> = Vec::new();
        for (name, row_bytes) in &request.assigned {
            let field = schema.field(name).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "scan_update_matches: assigned column '{name}' is not in the table"
                ))
            })?;
            if field.is_blob() || request.omitted.contains(name) || *name == request.id_column {
                return Err(OmniError::manifest_internal(format!(
                    "scan_update_matches: '{name}' cannot be a column patch's assigned column"
                )));
            }
            let mut ids = HashSet::new();
            let mut pending = vec![field];
            while let Some(field) = pending.pop() {
                ids.insert(field.id);
                pending.extend(field.children.iter());
            }
            assigned_field_ids.push((ids, *row_bytes));
        }
        let indices = ds.load_indices().await.map_err(OmniError::storage)?;
        let indexed_assigned_row_bytes = assigned_field_ids
            .iter()
            .filter(|(ids, _)| {
                indices
                    .iter()
                    .filter(|index| !is_system_index(index))
                    .any(|index| index.fields.iter().any(|id| ids.contains(id)))
            })
            .map(|(_, row_bytes)| *row_bytes)
            .fold(0_u64, u64::saturating_add);
        let assigned_row_bytes = request
            .assigned
            .iter()
            .map(|(_, row_bytes)| *row_bytes)
            .fold(0_u64, u64::saturating_add);

        let carried_names = schema
            .fields
            .iter()
            .filter(|field| !request.omitted.contains(&field.name))
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>();
        if !carried_names.contains(&request.id_column.as_str()) {
            return Err(OmniError::manifest_internal(
                "scan_update_matches: the id column must be carried",
            ));
        }
        let carried: SchemaRef = Arc::new(
            (&schema
                .project(&carried_names)
                .map_err(OmniError::lance_internal)?)
                .into(),
        );
        let omitted_names = request
            .omitted
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let omitted_schema = schema
            .project(&omitted_names)
            .map_err(OmniError::lance_internal)?;

        // With no omitted Blob, the omitted columns are vectors and a row
        // rewrite needs nothing else: the scan projects them, so a rewrite
        // reads exactly what it always did and a patch drops them unwritten.
        // A separate take of them would open another reader, which on Lance
        // 13 reads the column's metadata again.
        let scan_vectors = omitted_blobs.is_empty();
        let projection = if scan_vectors {
            schema
                .fields
                .iter()
                .map(|field| field.name.as_str())
                .collect()
        } else {
            carried_names.clone()
        };
        let full: SchemaRef = Arc::new(schema.into());
        let mut account = PendingScanAccount::new(budget)?;
        let scan_rows = account.next_scan_rows();
        let scan_bytes = account.next_scan_bytes();
        let mut matched =
            Self::scan_stream_with(ds, Some(&projection), None, None, true, |scanner| {
                scanner.filter_expr(filter);
                scanner.with_row_address();
                scanner.batch_size(scan_rows);
                scanner.batch_size_bytes(scan_bytes);
                Ok(())
            })
            .await?;

        let mut cost = UpdateWriteCost {
            indexed_assigned_row_bytes,
            rows_disallowed: !request.rows_allowed,
            ..UpdateWriteCost::default()
        };
        let mut fragments = HashSet::new();
        let mut scanned: Vec<(RecordBatch, Vec<u64>)> = Vec::new();
        let mut scanned_whole: Vec<RecordBatch> = Vec::new();
        let mut carried_bytes = 0_u64;
        while let Some(batch) = matched.try_next().await.map_err(OmniError::storage)? {
            if batch.num_rows() == 0 {
                continue;
            }
            account.ensure_additional_rows(batch.num_rows())?;
            // A filtered scan returns the matched rows as a slice of a batch
            // decoded from their fragment, which pins that batch's buffers.
            // Copied into their own buffers before they are charged or kept,
            // the rows hold, and are charged, only their own bytes, whatever
            // else their fragment stores or the scan's batch size was.
            let batch = copy_batch_range(&batch, 0, batch.num_rows())?;
            // Admission charges the carried columns alone, what a patch
            // retains, whichever mode the update then takes.
            let rows = predicate_rows_as(&carried, &batch)?;
            carried_bytes = carried_bytes
                .checked_add(rows.get_array_memory_size() as u64)
                .ok_or_else(|| OmniError::manifest_internal("pending scan byte count overflow"))?;
            account.remaining_bytes_after(carried_bytes)?;
            let addresses = batch
                .column_by_name("_rowaddr")
                .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| {
                    OmniError::manifest_internal("expected _rowaddr in an update's match scan")
                })?;
            fragments.extend(addresses.values().iter().map(|address| address >> 32));
            let ids = rows
                .column_by_name(&request.id_column)
                .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| {
                    OmniError::manifest_internal(
                        "expected a Utf8 id column in an update's match scan",
                    )
                })?;
            // The offsets bound this batch's values: a slice shares its
            // parent's whole values buffer.
            let offsets = ids.value_offsets();
            let id_values = offsets[offsets.len() - 1] - offsets[0];
            cost.id_bytes = cost
                .id_bytes
                .saturating_add(u64::try_from(id_values).unwrap_or(0))
                .saturating_add(4 * ids.len() as u64);
            cost.carried_bytes = cost.carried_bytes.saturating_add(value_bytes(&rows));
            cost.matched_rows = cost.matched_rows.saturating_add(rows.num_rows() as u64);
            let row_ids = batch
                .column_by_name("_rowid")
                .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| {
                    OmniError::manifest_internal("expected _rowid in an update's match scan")
                })?
                .values()
                .to_vec();
            if scan_vectors {
                scanned_whole.push(predicate_rows_as(&full, &batch)?);
            }
            scanned.push((rows, row_ids));
        }
        cost.vector_bytes = vector_row_bytes.saturating_mul(cost.matched_rows);
        cost.assigned_bytes = assigned_row_bytes.saturating_mul(cost.matched_rows);
        cost.touched_rows = ds
            .manifest
            .fragments
            .iter()
            .filter(|fragment| fragments.contains(&fragment.id))
            .try_fold(0_u64, |rows, fragment| {
                fragment
                    .physical_rows
                    .map(|physical| rows.saturating_add(physical as u64))
            })
            .unwrap_or(u64::MAX);

        // The Blob lengths only add to a row rewrite's bytes: a patch that
        // beats the bound without them beats it with them.
        let patch = |scanned: Vec<(RecordBatch, Vec<u64>)>,
                     account: &mut PendingScanAccount,
                     cost: UpdateWriteCost|
         -> Result<UpdateMatches> {
            let mut batches = Vec::with_capacity(scanned.len());
            for (rows, _) in scanned {
                batches.push(account.retain(rows)?);
            }
            Ok(UpdateMatches {
                mode: UpdateWriteMode::ColumnPatch,
                cost,
                batches,
            })
        };
        if cost.matched_rows == 0 || cost.mode() == UpdateWriteMode::ColumnPatch {
            return patch(scanned, &mut account, cost);
        }
        if scan_vectors {
            // A row rewrite that does not fit the write budget takes the
            // patch, which always fits when the carried columns do, so the
            // budget constrains the choice and never decides admission.
            let mut trial = account.clone();
            let mut batches = Vec::with_capacity(scanned_whole.len());
            for whole in scanned_whole {
                match trial.retain(whole) {
                    Ok(whole) => batches.push(whole),
                    Err(OmniError::ResourceLimitExceeded { .. }) => {
                        cost.rows_over_budget = true;
                        return patch(scanned, &mut account, cost);
                    }
                    Err(error) => return Err(error),
                }
            }
            return Ok(UpdateMatches {
                mode: UpdateWriteMode::Rows,
                cost,
                batches,
            });
        }

        // Take the matched rows' omitted columns: vectors and Blob
        // descriptors, no payload.
        let mut taken = Vec::with_capacity(scanned.len());
        for (_, row_ids) in &scanned {
            let omitted = ds
                .take_rows(row_ids, omitted_schema.clone())
                .await
                .map_err(OmniError::storage)?;
            for name in &omitted_blobs {
                let descriptions = omitted
                    .column_by_name(name)
                    .and_then(|column| column.as_any().downcast_ref::<StructArray>())
                    .ok_or_else(|| {
                        OmniError::blob_integrity(format!(
                            "expected Blob descriptions for '{name}' in an update's matched rows"
                        ))
                    })?;
                let decoder = BlobDescriptorDecoder::try_new(descriptions)?;
                for row in 0..omitted.num_rows() {
                    match decoder.classify(row)? {
                        BlobDescriptor::Null => {}
                        BlobDescriptor::Managed { length } => {
                            cost.managed_blob_bytes =
                                cost.managed_blob_bytes.saturating_add(length);
                        }
                        BlobDescriptor::External { .. } => cost.external_blob = true,
                    }
                }
            }
            taken.push(omitted);
        }
        if cost.mode() == UpdateWriteMode::ColumnPatch {
            return patch(scanned, &mut account, cost);
        }

        // Rows: rebuild the taken Blobs and join them to the carried columns.
        // A row rewrite that does not fit the write budget takes the patch,
        // which fits whenever the carried columns do (they were charged
        // above), so the budget constrains the choice and never decides the
        // outcome. Payload lengths are known from the descriptors, so an
        // overrun is found before any payload is read; the rows are charged
        // to a trial account, kept only when every batch fits.
        let payload_fits = account
            .payload_bytes
            .checked_add(cost.managed_blob_bytes)
            .is_some_and(|payload| payload <= account.write_budget.bytes());
        if !payload_fits {
            cost.rows_over_budget = true;
            return patch(scanned, &mut account, cost);
        }
        let mut trial = account.clone();
        let mut batches = Vec::with_capacity(scanned.len());
        for ((rows, row_ids), omitted) in scanned.iter().zip(taken) {
            let whole = match self
                .rows_with_omitted(
                    ds,
                    &full,
                    &omitted_schema,
                    !omitted_blobs.is_empty(),
                    rows,
                    omitted,
                    row_ids,
                    &trial,
                )
                .await
                .and_then(|whole| trial.retain(whole))
            {
                Ok(whole) => whole,
                Err(OmniError::ResourceLimitExceeded { .. }) => {
                    cost.rows_over_budget = true;
                    return patch(scanned, &mut account, cost);
                }
                Err(error) => return Err(error),
            };
            batches.push(whole);
        }
        Ok(UpdateMatches {
            mode: UpdateWriteMode::Rows,
            cost,
            batches,
        })
    }

    /// One batch of an update's matched rows, whole: the carried `rows` joined
    /// to their `omitted` columns, whose Blobs are rebuilt as logical values
    /// within what remains of `account`'s payload budget.
    #[allow(clippy::too_many_arguments)]
    async fn rows_with_omitted(
        &self,
        ds: &Dataset,
        full: &SchemaRef,
        omitted_schema: &LanceSchema,
        has_blobs: bool,
        rows: &RecordBatch,
        omitted: RecordBatch,
        row_ids: &[u64],
        account: &PendingScanAccount,
    ) -> Result<RecordBatch> {
        account.remaining_bytes_after(rows.get_array_memory_size() as u64)?;
        let omitted = if has_blobs {
            let payload_budget = account.write_budget.bytes() - account.payload_bytes;
            self.materialize_blob_batch_with_row_ids(
                ds,
                omitted_schema,
                omitted,
                row_ids,
                Some(payload_budget),
                None,
                None,
            )
            .await?
        } else {
            omitted
        };
        let columns = full
            .fields()
            .iter()
            .map(|field| {
                rows.column_by_name(field.name())
                    .or_else(|| omitted.column_by_name(field.name()))
                    .cloned()
                    .ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "an update's matched rows lack column '{}'",
                            field.name()
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new(full.clone(), columns).map_err(OmniError::arrow_internal)
    }

    /// `count_rows` variant that respects staged writes. Used for
    /// edge-cardinality validation that needs to see staged edges before
    /// commit. Same `committed - removed + new` composition as
    /// `scan_with_staged`.
    // Sealed storage surface, pinned by name in tests/forbidden_apis.rs; no
    #[allow(dead_code)]
    pub async fn count_rows_with_staged(
        &self,
        ds: &Dataset,
        staged: &[StagedWrite],
        filter: Option<String>,
    ) -> Result<usize> {
        if staged.is_empty() {
            return self.count_rows(ds, filter).await;
        }
        let mut scanner = ds.scan();
        if let Some(f) = &filter {
            scanner.filter(f).map_err(OmniError::storage)?;
        }
        scanner.with_fragments(combine_committed_with_staged(ds, staged));
        if filter.is_some() {
            validate_full_text_scan(ds, &scanner).await?;
        }
        let count = scanner.count_rows().await.map_err(OmniError::storage)?;
        Ok(count as usize)
    }

    pub async fn has_btree_index(&self, ds: &Dataset, column: &str) -> Result<bool> {
        has_btree_index_on(ds, column).await
    }

    /// Whether `column` carries an index of `family`.
    pub async fn has_scalar_index(
        &self,
        ds: &Dataset,
        column: &str,
        family: ScalarIndexFamily,
    ) -> Result<bool> {
        has_scalar_index_on(ds, column, family).await
    }

    pub async fn has_fts_index(&self, ds: &Dataset, column: &str) -> Result<bool> {
        has_fts_index_on(ds, column).await
    }

    pub async fn has_fts_postings(&self, ds: &Dataset, column: &str) -> Result<bool> {
        has_fts_postings_on(ds, column).await
    }

    /// Whether every vector index on `column` is an exact IVF_FLAT built
    /// for `distance` and at least one exists: an index built for another
    /// distance is never used, so the reconciler builds one anew.
    pub async fn has_vector_index_for(
        &self,
        ds: &Dataset,
        column: &str,
        distance: VectorDistance,
    ) -> Result<bool> {
        if !has_vector_index_on(ds, column).await? {
            return Ok(false);
        }
        vector_indexes_rank_exactly(ds, column, distance).await
    }

    pub async fn create_empty_dataset(dataset_uri: &str, schema: &SchemaRef) -> Result<Dataset> {
        let batch = RecordBatch::new_empty(schema.clone());
        Self::write_dataset(dataset_uri, batch).await
    }

    pub async fn first_row_id_for_filter(
        &self,
        ds: &Dataset,
        filter: Expr,
        system_columns: SystemColumns,
    ) -> Result<Option<u64>> {
        let batches = Self::scan_stream_with(
            ds,
            Some(&[system_columns.id]),
            None,
            None,
            true,
            |scanner| {
                scanner.filter_expr(filter);
                Ok(())
            },
        )
        .await?
        .try_collect::<Vec<RecordBatch>>()
        .await
        .map_err(OmniError::storage)?;
        Ok(batches.iter().find_map(|batch| {
            batch
                .column_by_name("_rowid")
                .and_then(|col| col.as_any().downcast_ref::<UInt64Array>())
                .and_then(|arr| (!arr.is_empty()).then(|| arr.value(0)))
        }))
    }

    pub async fn write_dataset(dataset_uri: &str, batch: RecordBatch) -> Result<Dataset> {
        let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema());
        let control_session = crate::lance_access::control_session();
        let params = WriteParams {
            mode: WriteMode::Create,
            store_params: Some(crate::storage::lance_store_params_for_uri(dataset_uri)?),
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_2),
            allow_external_blob_outside_bases: true,
            auto_cleanup: None,
            skip_auto_cleanup: true,
            session: Some(control_session),
            ..Default::default()
        };
        let params = crate::storage_layer::lance_clone::write_params(dataset_uri, params)
            .await
            .map_err(OmniError::storage)?;
        Dataset::write(reader, dataset_uri, Some(params))
            .await
            .map_err(OmniError::storage)
    }
}

/// Translate only the zero-retry exact staged-commit conflict vocabulary into
/// the engine's effect-free replay signal. Generic Lance classification keeps
/// these variants as `Storage(Precondition)`.
fn map_lance_exact_commit_error(error: lance::Error) -> OmniError {
    match error {
        error @ (lance::Error::RetryableCommitConflict { .. }
        | lance::Error::TooMuchWriteContention { .. }) => {
            OmniError::RetryableCommitConflict(error.to_string())
        }
        error => OmniError::storage(error),
    }
}

/// Count fragments from earlier `stage_append` calls against the same dataset.
/// Keyed writes are not append history: their fragments can include rewrites.
#[allow(dead_code)]
fn prior_stages_fragment_count(prior_stages: &[StagedWrite]) -> u64 {
    prior_stages
        .iter()
        .map(|s| s.new_fragments.len() as u64)
        .sum()
}

/// The rows one overwrite chunk holds: Lance's file target, so a chunk is
/// the file one call would cut there; a test pins it lower through
/// `with_overwrite_chunk_rows`.
pub(crate) fn overwrite_chunk_rows() -> usize {
    crate::instrumentation::overwrite_chunk_rows()
        .unwrap_or_else(|| WriteParams::default().max_rows_per_file)
}

/// One overwrite chunk as a producer hands it to
/// [`TableStore::stage_overwrite_stream`]: the batches one Lance call writes,
/// their place in the source (`order`: the source partition, then the chunk's
/// index within it), and whatever the producer holds for them until the
/// writer returns.
pub(crate) struct OverwriteChunk {
    pub(crate) order: (u32, u64),
    pub(crate) batches: Vec<RecordBatch>,
    pub(crate) lease: Option<Box<dyn Send>>,
}

/// The overwrite chunks whose Lance calls returned, with the files they wrote:
/// taken whole by the join, deleted by a refusal, and deleted off the runtime
/// when the staging is dropped before either.
struct WrittenChunks {
    ds: Arc<Dataset>,
    transactions: Vec<((u32, u64), Transaction)>,
}

impl WrittenChunks {
    fn new(ds: Arc<Dataset>) -> Self {
        Self {
            ds,
            transactions: Vec::new(),
        }
    }

    fn push(&mut self, finished: ((u32, u64), Transaction)) {
        self.transactions.push(finished);
    }

    fn take(&mut self) -> Vec<((u32, u64), Transaction)> {
        std::mem::take(&mut self.transactions)
    }

    async fn discard(&mut self) {
        let transactions = self.take();
        delete_overwrite_files(&self.ds, &transactions).await;
    }
}

impl Drop for WrittenChunks {
    fn drop(&mut self) {
        if self.transactions.is_empty() {
            return;
        }
        let transactions = self.take();
        let ds = Arc::clone(&self.ds);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move { delete_overwrite_files(&ds, &transactions).await });
        }
    }
}

/// Delete the data files the finished overwrite calls wrote under the
/// dataset's `data/`; a file that stays is logged and left to cleanup, the
/// refusal that brought us here still wins.
async fn delete_overwrite_files(ds: &Dataset, transactions: &[((u32, u64), Transaction)]) {
    let store = match ds.object_store(None).await {
        Ok(store) => store,
        Err(error) => {
            tracing::warn!(%error, "a refused overwrite's fragment files stayed; cleanup reclaims them");
            return;
        }
    };
    let data_dir = ds.data_dir();
    for (_, transaction) in transactions {
        let Operation::Overwrite { fragments, .. } = &transaction.operation else {
            continue;
        };
        for file in fragments.iter().flat_map(|fragment| fragment.files.iter()) {
            let path = data_dir.clone().join(file.path.as_str());
            if let Err(error) = store.delete(&path).await {
                tracing::warn!(%path, %error, "a refused overwrite's fragment file stayed; cleanup reclaims it");
            }
        }
    }
}

/// Cut `batches` into contiguous runs of exactly `chunk_rows` rows, the last
/// run shorter, a batch straddling the target sliced without a copy,
/// zero-row batches dropped.
fn overwrite_chunks(batches: Vec<RecordBatch>, chunk_rows: usize) -> Vec<Vec<RecordBatch>> {
    let chunk_rows = chunk_rows.max(1);
    let mut chunks = Vec::new();
    let mut current: Vec<RecordBatch> = Vec::new();
    let mut rows = 0;
    for mut batch in batches.into_iter().filter(|batch| batch.num_rows() > 0) {
        while rows + batch.num_rows() >= chunk_rows {
            let fill = chunk_rows - rows;
            current.push(batch.slice(0, fill));
            chunks.push(std::mem::take(&mut current));
            rows = 0;
            batch = batch.slice(fill, batch.num_rows() - fill);
        }
        if batch.num_rows() > 0 {
            rows += batch.num_rows();
            current.push(batch);
        }
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    chunks
}

/// The first field on which two overwrite batches' schemas differ, both
/// types named, for the one-schema refusal.
fn first_schema_difference(
    expected: &arrow_schema::Schema,
    found: &arrow_schema::Schema,
) -> String {
    let (expected, found) = (expected.fields(), found.fields());
    if let Some((a, b)) = expected.iter().zip(found.iter()).find(|(a, b)| a != b) {
        return format!(
            "field `{}` {} in one batch and `{}` {} in another",
            a.name(),
            a.data_type(),
            b.name(),
            b.data_type()
        );
    }
    match expected.len().cmp(&found.len()) {
        std::cmp::Ordering::Less => format!(
            "field `{}` {} in one batch only",
            found[expected.len()].name(),
            found[expected.len()].data_type()
        ),
        std::cmp::Ordering::Greater => format!(
            "field `{}` {} in one batch only",
            expected[found.len()].name(),
            expected[found.len()].data_type()
        ),
        std::cmp::Ordering::Equal => "the schemas differ in metadata only".to_string(),
    }
}

/// Assign sequential fragment IDs starting at `start_id`. Mirrors Lance's
/// commit-time `Transaction::fragments_with_ids` (lance-6.0.1
/// `dataset/transaction.rs:1456`) — fragments produced by
/// `InsertBuilder::execute_uncommitted` start with `id = 0` as a temporary
/// placeholder; we renumber here so they don't collide with committed
/// fragments (or with each other across chained stages) when the slice is
/// passed to `Scanner::with_fragments`.
fn assign_fragment_ids(fragments: &mut [Fragment], start_id: u64) {
    for (i, fragment) in fragments.iter_mut().enumerate() {
        if fragment.id == 0 {
            fragment.id = start_id + i as u64;
        }
    }
}

/// Sum the physical rows from earlier `stage_append` calls against one dataset.
#[allow(dead_code)]
fn prior_stages_row_count(prior_stages: &[StagedWrite]) -> Result<u64> {
    let mut total: u64 = 0;
    for stage in prior_stages {
        for fragment in &stage.new_fragments {
            let physical_rows = fragment.physical_rows.ok_or_else(|| {
                OmniError::manifest_internal(
                    "prior_stages_row_count: fragment is missing physical_rows".to_string(),
                )
            })? as u64;
            total += physical_rows;
        }
    }
    Ok(total)
}

/// Assign sequential row IDs to fragments that lack them, starting from
/// `start_row_id`. Mirrors the relevant arm of Lance's
/// `Transaction::assign_row_ids` (lance-6.0.1 `dataset/transaction.rs:2682`)
/// for the `row_id_meta = None` case — fragments produced by
/// `InsertBuilder::execute_uncommitted` against a stable-row-id dataset.
///
/// Used by staged appends, strict inserts and overwrites for read-your-writes.
/// These provisional IDs never become committed identity; Lance assigns the
/// transaction's IDs at commit.
fn assign_row_id_meta(fragments: &mut [Fragment], start_row_id: u64) -> Result<()> {
    let mut next_row_id = start_row_id;
    for fragment in fragments {
        if fragment.row_id_meta.is_some() {
            continue;
        }
        let physical_rows = fragment.physical_rows.ok_or_else(|| {
            OmniError::manifest_internal(
                "stage_append: fragment is missing physical_rows".to_string(),
            )
        })? as u64;
        let row_ids = next_row_id..(next_row_id + physical_rows);
        let sequence = RowIdSequence::from(row_ids);
        let serialized = write_row_ids(&sequence);
        fragment.row_id_meta = Some(RowIdMeta::Inline(serialized.into()));
        next_row_id += physical_rows;
    }
    Ok(())
}

/// What [`TableStore::scan_update_matches`] needs from the update.
#[derive(Debug, Clone)]
pub struct UpdateMatchRequest {
    /// The graph's system id column, the patch's join key.
    pub id_column: String,
    /// The assigned columns, none a Blob, each with the bytes one row's
    /// value occupies in the patch source.
    pub assigned: Vec<(String, u64)>,
    /// Unassigned Blob and fixed-width vector columns: a column patch neither
    /// reads nor writes them.
    pub omitted: Vec<String>,
    /// Whether the update may rewrite whole rows. A mutation that writes
    /// another table shares one write budget with it, and a row rewrite
    /// charges carried payload a patch does not, so there the update patches
    /// and its charge does not depend on the mode. The caller sets it only for
    /// a mutation of one statement (`ir.ops.len() == 1`), so every update in
    /// a mutation of several statements patches whatever [`UpdateWriteCost`]
    /// estimates: the estimate chooses the mode for single-statement
    /// mutations alone, and tuning it changes nothing for the others.
    pub rows_allowed: bool,
}

/// How an update's matched rows reach Lance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateWriteMode {
    /// `id` and the assigned columns, patched into the touched fragments
    /// (`MergeInsertWriteMode::RewriteColumns`).
    ColumnPatch,
    /// Whole rows, moved to a new fragment (`RewriteRows`).
    Rows,
}

/// The facts an update's write mode is chosen from, in bytes. A column patch
/// writes a column file covering every row of each touched fragment, so its
/// size is the touched rows times the source row (`id` plus the assigned
/// values) and barely falls as fewer rows match; a row rewrite reads and
/// writes each matched row whole, its carried columns, vectors and managed
/// Blob payloads. Both read about what they write, and both write one object
/// per touched fragment (a patch file or a deletion vector), so the object
/// count does not separate them.
///
/// The choice is a physical plan decision and never decides the outcome:
/// admission charges the carried columns, which both modes hold, and a row
/// rewrite that would exceed the write budget takes the patch
/// (`rows_over_budget`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UpdateWriteCost {
    pub matched_rows: u64,
    /// Physical rows of the fragments holding a matched row.
    pub touched_rows: u64,
    /// The matched rows' ids, values plus offsets.
    pub id_bytes: u64,
    /// The matched rows' assigned values in the patch source.
    pub assigned_bytes: u64,
    /// The matched rows' carried (non-omitted) columns as stored.
    pub carried_bytes: u64,
    /// The matched rows' omitted vectors, at full width.
    pub vector_bytes: u64,
    /// The matched rows' managed Blob payloads in omitted columns.
    pub managed_blob_bytes: u64,
    /// Bytes one row's values occupy in the assigned columns an index covers.
    /// A patch withdraws every touched fragment from such an index until the
    /// next reconciliation, so reads of the column scan those fragments: one
    /// read of the column over them is added to the patch's cost.
    pub indexed_assigned_row_bytes: u64,
    /// An omitted Blob column of a matched row holds an external reference.
    pub external_blob: bool,
    /// The mutation writes another table, so the update patches.
    pub rows_disallowed: bool,
    /// The row rewrite would exceed the write budget, so the update patches.
    pub rows_over_budget: bool,
}

impl UpdateWriteCost {
    /// The bytes a column patch costs: the source row times the touched rows,
    /// plus a read of each indexed assigned column over the touched rows.
    pub fn patch_bytes(&self) -> u128 {
        if self.matched_rows == 0 {
            return 0;
        }
        let source = u128::from(self.id_bytes) + u128::from(self.assigned_bytes);
        source * u128::from(self.touched_rows) / u128::from(self.matched_rows)
            + u128::from(self.indexed_assigned_row_bytes) * u128::from(self.touched_rows)
    }

    /// The bytes a row rewrite writes: every matched row whole.
    pub fn rows_bytes(&self) -> u128 {
        u128::from(self.carried_bytes)
            + u128::from(self.vector_bytes)
            + u128::from(self.managed_blob_bytes)
    }

    /// A stored external reference takes the patch, which keeps it unread;
    /// so does a mutation that writes another table, or a row rewrite over
    /// the write budget. Otherwise the smaller cost wins.
    pub fn mode(&self) -> UpdateWriteMode {
        if self.external_blob
            || self.rows_disallowed
            || self.rows_over_budget
            || self.patch_bytes() < self.rows_bytes()
        {
            UpdateWriteMode::ColumnPatch
        } else {
            UpdateWriteMode::Rows
        }
    }
}

/// An update's matched rows in the shape its write mode stages: the carried
/// columns for a patch, the full logical rows otherwise.
#[derive(Debug)]
pub struct UpdateMatches {
    pub mode: UpdateWriteMode,
    pub cost: UpdateWriteCost,
    pub batches: Vec<RecordBatch>,
}

/// Bytes per row of a fixed-width vector column (`FixedSizeList` of a
/// primitive), `None` for any other type.
pub(crate) fn fixed_width_row_bytes(data_type: &arrow_schema::DataType) -> Option<u64> {
    match data_type {
        arrow_schema::DataType::FixedSizeList(item, length) => {
            let width = item.data_type().primitive_width()?;
            u64::try_from(*length)
                .ok()?
                .checked_mul(u64::try_from(width).ok()?)
        }
        _ => None,
    }
}

/// Bytes the values of `batch` occupy, slices counted at their length.
fn value_bytes(batch: &RecordBatch) -> u64 {
    batch
        .columns()
        .iter()
        .map(|column| column.to_data().get_slice_memory_size().unwrap_or(0) as u64)
        .fold(0_u64, u64::saturating_add)
}

/// Incremental resource accounting for a pending-aware update scan.
///
/// The retained `Vec<RecordBatch>` never grows past this account: pending
/// results are charged first, and each committed scanner emission is charged
/// only after pending-key shadowing. Every kept batch goes through
/// [`Self::retain`], so neither the charge nor the memory held depends on the
/// rows stored beside a match. `initial_rows` represents this table's
/// retained batches, while `initial_bytes` represents every table retained by
/// `MutationStaging`, so a chained cross-table update receives only the
/// remaining graph-operation byte budget.
#[derive(Clone)]
struct PendingScanAccount {
    table_key: String,
    rows: u64,
    bytes: u64,
    payload_bytes: u64,
    write_budget: WriteBudget,
}

impl PendingScanAccount {
    fn new(budget: PendingScanBudget) -> Result<Self> {
        let mut account = Self {
            table_key: budget.table_key,
            rows: 0,
            bytes: 0,
            payload_bytes: budget.initial.payload_bytes,
            write_budget: budget.write_budget,
        };
        account
            .write_budget
            .check(MATERIALIZED_BLOB_PAYLOAD_BYTES, account.payload_bytes)?;
        account.add_usage(budget.initial.rows, budget.initial.bytes)?;
        Ok(account)
    }

    fn table_key(&self) -> &str {
        &self.table_key
    }

    /// [`Self::retain`] each batch in order.
    fn retain_all(&mut self, batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
        batches
            .into_iter()
            .map(|batch| self.retain(batch))
            .collect()
    }

    /// The one way a pending-aware scan keeps a batch, and the only method
    /// that charges one: copy its rows into buffers of their own, then charge
    /// the copy, and return the copy to keep.
    ///
    /// A Lance scanner batch can share buffers with rows it does not contain,
    /// so charging (or keeping) it as emitted could count rows stored beside
    /// a match. Copying first makes both the charge and the memory held
    /// depend only on the kept rows, never on storage layout (issue #1303).
    /// There is deliberately no separate batch charge method. Only `new` and
    /// `retain` call `add_usage`, by convention rather than by the compiler,
    /// so a new retention point should keep its batches through `retain`, and
    /// must not charge an uncopied batch through `add_usage`. The copy is
    /// made before the charge: its size is bounded by the input batch, not by
    /// the budget, so an over-budget copy is made and then refused.
    fn retain(&mut self, batch: RecordBatch) -> Result<RecordBatch> {
        let batch = copy_batch_range(&batch, 0, batch.num_rows())?;
        let rows = u64::try_from(batch.num_rows())
            .map_err(|_| OmniError::manifest_internal("pending scan row count exceeds u64"))?;
        let usage = write_batch_bytes(&batch)?;
        let payload_bytes = self
            .payload_bytes
            .checked_add(usage.payload)
            .ok_or_else(|| OmniError::manifest_internal("pending scan Blob payload overflow"))?;
        self.write_budget
            .check(MATERIALIZED_BLOB_PAYLOAD_BYTES, payload_bytes)?;
        self.add_usage(rows, usage.rows)?;
        self.payload_bytes = payload_bytes;
        Ok(batch)
    }

    fn add_usage(&mut self, rows: u64, bytes: u64) -> Result<()> {
        let next_rows = self
            .rows
            .checked_add(rows)
            .ok_or_else(|| OmniError::manifest_internal("pending scan row count overflow"))?;
        if next_rows > KEYED_WRITE_MAX_ROWS as u64 {
            return Err(OmniError::resource_limit(
                format!("keyed entities for {}", self.table_key),
                KEYED_WRITE_MAX_ROWS as u64,
                next_rows,
            ));
        }
        let next_bytes = self
            .bytes
            .checked_add(bytes)
            .ok_or_else(|| OmniError::manifest_internal("pending scan byte count overflow"))?;
        if next_bytes > self.write_budget.bytes() {
            return Err(OmniError::resource_limit(
                "retained keyed batch bytes per operation",
                self.write_budget.bytes(),
                next_bytes,
            ));
        }
        self.rows = next_rows;
        self.bytes = next_bytes;
        Ok(())
    }

    fn ensure_additional_rows(&self, rows: usize) -> Result<()> {
        let rows = u64::try_from(rows)
            .map_err(|_| OmniError::manifest_internal("pending scan row count exceeds u64"))?;
        let actual = self
            .rows
            .checked_add(rows)
            .ok_or_else(|| OmniError::manifest_internal("pending scan row count overflow"))?;
        if actual > KEYED_WRITE_MAX_ROWS as u64 {
            return Err(OmniError::resource_limit(
                format!("keyed entities for {}", self.table_key),
                KEYED_WRITE_MAX_ROWS as u64,
                actual,
            ));
        }
        Ok(())
    }

    fn bytes_with(&self, bytes: u64) -> Result<u64> {
        self.bytes
            .checked_add(bytes)
            .ok_or_else(|| OmniError::manifest_internal("pending scan byte count overflow"))
    }

    fn remaining_bytes_after(&self, bytes: u64) -> Result<u64> {
        let actual = self.bytes_with(bytes)?;
        if actual > self.write_budget.bytes() {
            return Err(OmniError::resource_limit(
                "retained keyed batch bytes per operation",
                self.write_budget.bytes(),
                actual,
            ));
        }
        Ok(self.write_budget.bytes() - actual)
    }

    fn next_scan_rows(&self) -> usize {
        let remaining = (KEYED_WRITE_MAX_ROWS as u64).saturating_sub(self.rows);
        usize::try_from(remaining.saturating_add(1).min(KEYED_WRITE_MAX_ROWS as u64))
            .unwrap_or(KEYED_WRITE_MAX_ROWS)
            .max(1)
    }

    fn next_scan_bytes(&self) -> u64 {
        self.write_budget.bytes().saturating_sub(self.bytes).max(1)
    }
}

/// Align input presence to the actual scan order. Masking the descriptor
/// parent suppresses both URI preflight and managed payload reads, without
/// issuing a fresh table scan for every combination of omitted properties.
fn mask_replaced_blobs(
    carried: &LanceSchema,
    descriptors: RecordBatch,
    id: Option<&str>,
    rows: &std::collections::HashMap<&str, usize>,
    supplied: &[(&str, &arrow_array::BooleanArray)],
) -> Result<RecordBatch> {
    let keys = id
        .and_then(|name| descriptors.column_by_name(name))
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| OmniError::manifest_internal("upsert descriptor scan missing id"))?;
    let input = keys
        .iter()
        .map(|key| {
            key.and_then(|key| rows.get(key).copied()).ok_or_else(|| {
                OmniError::manifest_internal("upsert descriptor scan returned unknown id")
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut fields = descriptors.schema().fields().to_vec();
    let mut columns = descriptors.columns().to_vec();
    for field in carried.fields.iter().filter(|field| field.is_blob()) {
        let Some((_, mask)) = supplied
            .iter()
            .find(|(name, mask)| *name == field.name && mask.true_count() != 0)
        else {
            continue;
        };
        let index = descriptors
            .schema()
            .index_of(&field.name)
            .map_err(OmniError::arrow_internal)?;
        let replace =
            arrow_array::BooleanArray::from_iter(input.iter().map(|&row| Some(mask.value(row))));
        fields[index] = Arc::new(fields[index].as_ref().clone().with_nullable(true));
        columns[index] = arrow_select::nullif::nullif(columns[index].as_ref(), &replace)
            .map_err(OmniError::arrow_internal)?;
    }
    RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns)
        .map_err(OmniError::arrow_internal)
}

/// Exact Arrow bytes already present in the eventual logical output before
/// blob payload arrays are rebuilt. This lets the blob-size preflight consume
/// only the true remaining table budget before any `BlobFile::read`.
fn non_blob_column_bytes(schema: &LanceSchema, batch: &RecordBatch) -> Result<u64> {
    schema
        .fields
        .iter()
        .filter(|field| !field.is_blob())
        .try_fold(0_u64, |total, field| {
            let column = batch.column_by_name(&field.name).ok_or_else(|| {
                OmniError::manifest_internal(format!("batch missing column '{}'", field.name))
            })?;
            let bytes = u64::try_from(column.get_array_memory_size()).map_err(|_| {
                OmniError::manifest_internal("non-blob pending scan bytes exceed u64")
            })?;
            total.checked_add(bytes).ok_or_else(|| {
                OmniError::manifest_internal("non-blob pending scan byte count overflow")
            })
        })
}

/// The predicate scan's rows as a batch of `carried`, a projection that holds
/// no Blob column: every carried column is already in `batch`, bound here by
/// name, so the scan needs no second read of the matched rows.
fn predicate_rows_as(carried: &SchemaRef, batch: &RecordBatch) -> Result<RecordBatch> {
    let columns = carried
        .fields()
        .iter()
        .map(|field| {
            batch.column_by_name(field.name()).cloned().ok_or_else(|| {
                OmniError::manifest_internal(format!("batch missing column '{}'", field.name()))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(carried.clone(), columns).map_err(OmniError::arrow_internal)
}

/// Collect the set of values in a Utf8 column across multiple batches.
/// Used by `scan_with_pending`'s merge-semantic path to identify
/// committed rows that are shadowed by pending writes. NULL values are
/// skipped.
fn collect_string_column_values(
    batches: &[RecordBatch],
    column: &str,
) -> Result<std::collections::HashSet<String>> {
    use arrow_array::{Array, StringArray};
    let mut out = std::collections::HashSet::new();
    for batch in batches {
        let Some(col) = batch.column_by_name(column) else {
            return Err(OmniError::manifest_internal(format!(
                "scan_with_pending: pending batch missing key column '{}'",
                column
            )));
        };
        let arr = col.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "scan_with_pending: key column '{}' is not Utf8",
                column
            ))
        })?;
        for i in 0..arr.len() {
            if arr.is_valid(i) {
                out.insert(arr.value(i).to_string());
            }
        }
    }
    Ok(out)
}

/// Drop rows from `batches` whose Utf8 `column` value is in `excluded`.
/// Used by `scan_with_pending`'s merge-semantic path to shadow committed
/// rows that pending has already updated. Returns the surviving rows.
///
/// `scan_with_pending` validates up front that the projection contains
/// `column`, so a missing column here is a programmer error — error
/// loudly instead of silently passing batches through (which would
/// re-introduce the union semantics the caller asked us to avoid).
/// Split a scan filter around an identity equality. `identity = v` (a
/// literal) selects at most one row, so Lance is given that conjunct alone
/// and probes the identity index; the other conjuncts are returned to be
/// rechecked on the row it returns. Probing a second index as well (a key
/// column's own BTREE beside the identity equality derived from it, or any
/// other) would read that index's pages for a row the identity probe already
/// decides; the rows are the same either way. `None` when the filter has no
/// identity equality or nothing besides it.
pub(crate) fn split_identity_probe(filter: &Expr, id_column: &str) -> Option<(Expr, Expr)> {
    use datafusion::logical_expr::utils::{conjunction, split_conjunction};
    use datafusion::logical_expr::{BinaryExpr, Operator};
    let conjuncts = split_conjunction(filter);
    let is_probe = |expr: &Expr| match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Eq,
            right,
        }) => [(left, right), (right, left)]
            .into_iter()
            .any(|(column, value)| {
                matches!(column.as_ref(), Expr::Column(column) if column.name == id_column)
                    && matches!(value.as_ref(), Expr::Literal(..))
            }),
        _ => false,
    };
    let at = conjuncts.iter().position(|expr| is_probe(expr))?;
    let rest = conjuncts
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != at)
        .map(|(_, expr)| (*expr).clone());
    let recheck = conjunction(rest)?;
    Some((conjuncts[at].clone(), recheck))
}

/// The rows of `batch` `predicate` keeps (null rejects), the predicate
/// evaluated as DataFusion evaluates a scan's refine filter.
pub(crate) fn recheck_batch(batch: RecordBatch, predicate: &Expr) -> Result<RecordBatch> {
    use datafusion::execution::context::ExecutionProps;
    use datafusion::physical_expr::create_physical_expr;
    let schema = datafusion::common::DFSchema::try_from(batch.schema().as_ref().clone())
        .map_err(|error| OmniError::manifest_internal(format!("recheck schema: {error}")))?;
    let predicate = create_physical_expr(
        predicate,
        &schema,
        &ExecutionProps::new(),
        &Default::default(),
    )
    .map_err(|error| OmniError::manifest_internal(format!("recheck predicate: {error}")))?;
    let mask = predicate
        .evaluate(&batch)
        .and_then(|value| value.into_array(batch.num_rows()))
        .map_err(|error| OmniError::manifest_internal(format!("recheck: {error}")))?;
    let mask = mask
        .as_any()
        .downcast_ref::<arrow_array::BooleanArray>()
        .ok_or_else(|| OmniError::manifest_internal("recheck is not a Boolean"))?;
    arrow_select::filter::filter_record_batch(&batch, mask)
        .map_err(|error| OmniError::manifest_internal(format!("recheck filter: {error}")))
}

fn filter_out_rows_where_string_in(
    batches: Vec<RecordBatch>,
    column: &str,
    excluded: &std::collections::HashSet<String>,
) -> Result<Vec<RecordBatch>> {
    use arrow_array::{Array, BooleanArray, StringArray};
    let mut out = Vec::with_capacity(batches.len());
    for batch in batches {
        if batch.num_rows() == 0 {
            out.push(batch);
            continue;
        }
        let col = batch.column_by_name(column).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "scan_with_pending: committed batch missing key column '{}' \
                 (the up-front projection check should have rejected this)",
                column
            ))
        })?;
        let arr = col.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "scan_with_pending: committed column '{}' is not Utf8",
                column
            ))
        })?;
        let mask: BooleanArray = (0..arr.len())
            .map(|i| {
                if arr.is_valid(i) {
                    Some(!excluded.contains(arr.value(i)))
                } else {
                    Some(true)
                }
            })
            .collect();
        let filtered = arrow_select::filter::filter_record_batch(&batch, &mask)
            .map_err(OmniError::arrow_internal)?;
        out.push(filtered);
    }
    Ok(out)
}

/// `filter`, the typed expression Lance's scanner evaluates on the committed
/// side, then `projection` over the non-empty pending batches through a fresh
/// DataFusion `SessionContext`: `scan_with_pending`'s read-your-writes side.
async fn scan_pending_batches(
    pending_batches: &[RecordBatch],
    pending_schema: Option<SchemaRef>,
    projection: Option<&[&str]>,
    filter: Option<Expr>,
) -> Result<Vec<RecordBatch>> {
    let schema = pending_schema.unwrap_or_else(|| pending_batches[0].schema());
    let ctx = datafusion::execution::context::SessionContext::new();
    let mem = datafusion::datasource::MemTable::try_new(schema, vec![pending_batches.to_vec()])
        .map_err(OmniError::datafusion_internal)?;
    ctx.register_table("pending", Arc::new(mem))
        .map_err(OmniError::datafusion_internal)?;

    let mut df = ctx
        .table("pending")
        .await
        .map_err(OmniError::datafusion_internal)?;
    if let Some(filter) = filter {
        df = df.filter(filter).map_err(OmniError::datafusion_internal)?;
    }
    if let Some(columns) = projection {
        df = df
            .select_columns(columns)
            .map_err(OmniError::datafusion_internal)?;
    }
    df.collect().await.map_err(OmniError::datafusion_internal)
}

// Staged-write helper retained alongside the sealed storage surface; its
// only callers are the equally-unused `*_with_staged` methods.
#[allow(dead_code)]
fn combine_committed_with_staged(ds: &Dataset, staged: &[StagedWrite]) -> Vec<Fragment> {
    let removed: std::collections::HashSet<u64> = staged
        .iter()
        .flat_map(|w| w.removed_fragment_ids.iter().copied())
        .collect();
    let mut combined: Vec<Fragment> = ds
        .manifest
        .fragments
        .iter()
        .filter(|f| !removed.contains(&f.id))
        .cloned()
        .collect();
    for write in staged {
        combined.extend(write.new_fragments.iter().cloned());
    }
    combined
}

pub(crate) const MATERIALIZED_BLOB_PAYLOAD_BYTES: &str = "materialized blob payload bytes";

/// Row data includes Arrow bookkeeping and URI descriptors. Only the data
/// buffer of a typed logical Blob is excluded: payload bytes are admitted in
/// their own account, so a payload at the allowance can accompany a small row.
#[derive(Debug, Default)]
pub(crate) struct WriteBatchBytes {
    pub(crate) rows: u64,
    pub(crate) payload: u64,
}

pub(crate) fn write_batch_bytes(batch: &RecordBatch) -> Result<WriteBatchBytes> {
    let mut bytes = WriteBatchBytes {
        rows: u64::try_from(batch.get_array_memory_size())
            .map_err(|_| OmniError::manifest_internal("write batch bytes exceed u64"))?,
        payload: 0,
    };
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let lance_field =
            lance::datatypes::Field::try_from(field.as_ref()).map_err(OmniError::lance_internal)?;
        if !lance_field.is_blob() {
            continue;
        }
        let Some(descriptions) = column.as_any().downcast_ref::<StructArray>() else {
            return Err(OmniError::manifest_internal(
                "Blob write column is not a struct",
            ));
        };
        if descriptions.column_by_name("data").is_none() {
            continue;
        }
        let input = logical_blob_input(descriptions, field.name())?;
        let capacity = u64::try_from(input.data.values().capacity())
            .map_err(|_| OmniError::manifest_internal("Blob buffer capacity exceeds u64"))?;
        bytes.rows = bytes.rows.checked_sub(capacity).ok_or_else(|| {
            OmniError::manifest_internal("Blob buffer exceeds its Arrow memory charge")
        })?;
        for row in 0..descriptions.len() {
            if descriptions.is_valid(row) && input.data.is_valid(row) {
                let length = u64::try_from(input.data.value_length(row))
                    .map_err(|_| OmniError::manifest_internal("Blob value length exceeds u64"))?;
                bytes.payload = bytes.payload.checked_add(length).ok_or_else(|| {
                    OmniError::manifest_internal("Blob payload byte count overflow")
                })?;
            }
        }
    }
    Ok(bytes)
}

struct LogicalBlobInput<'a> {
    data: &'a LargeBinaryArray,
    uris: &'a StringArray,
}

fn logical_blob_input<'a>(
    descriptions: &'a StructArray,
    field_name: &str,
) -> Result<LogicalBlobInput<'a>> {
    let fields = descriptions.fields();
    let exact_shape = fields.len() == 2
        && fields[0].name() == "data"
        && fields[0].data_type() == &arrow_schema::DataType::LargeBinary
        && fields[0].is_nullable()
        && fields[1].name() == "uri"
        && fields[1].data_type() == &arrow_schema::DataType::Utf8
        && fields[1].is_nullable();
    if !exact_shape {
        return Err(OmniError::manifest(format!(
            "logical Blob input '{field_name}' must have exact nullable children data:LargeBinary and uri:Utf8; prepared storage descriptors are not accepted"
        )));
    }
    let data = descriptions
        .column(0)
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| {
            OmniError::manifest(format!(
                "logical Blob input '{field_name}' has a non-LargeBinary data child"
            ))
        })?;
    let uris = descriptions
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            OmniError::manifest(format!(
                "logical Blob input '{field_name}' has a non-Utf8 uri child"
            ))
        })?;
    Ok(LogicalBlobInput { data, uris })
}

/// Add persisted Blob-v2 descriptors to a bounded, descriptor-only operation
/// selection without opening a target object. Managed lengths and exact
/// external ranges survive this pass so branch merge neither undercounts
/// carried bytes nor charges a small range as the whole external object.
fn append_persisted_blob_selection(
    selection: &mut PersistedBlobSelection,
    batch: &RecordBatch,
) -> Result<()> {
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let lance_field =
            lance::datatypes::Field::try_from(field.as_ref()).map_err(OmniError::lance_internal)?;
        if !lance_field.is_blob() {
            continue;
        }
        let descriptions = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                OmniError::blob_integrity(format!(
                    "persisted Blob descriptor '{}' is not a struct",
                    field.name()
                ))
            })?;
        let decoder = BlobDescriptorDecoder::try_new(descriptions)?;
        for row in 0..descriptions.len() {
            match decoder.classify(row)? {
                BlobDescriptor::Null => {}
                BlobDescriptor::Managed { length } => {
                    selection.add_managed_payload(length)?;
                }
                BlobDescriptor::External {
                    uri,
                    offset,
                    length,
                } => {
                    selection.push_external(uri, offset, length)?;
                }
            }
        }
    }
    Ok(())
}

/// Validate the exact logical Blob input shape and visit URI cells with
/// multiplicity. Raw length is checked before the visitor can retain a copy.
/// This function performs no object-store I/O.
fn visit_external_blob_uris<'a>(
    batch: &'a RecordBatch,
    mut visit: impl FnMut(&'a str) -> Result<()>,
) -> Result<()> {
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let lance_field =
            lance::datatypes::Field::try_from(field.as_ref()).map_err(OmniError::lance_internal)?;
        if !lance_field.is_blob() {
            continue;
        }
        let descriptions = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                OmniError::manifest(format!(
                    "logical Blob input '{}' is not a struct",
                    field.name()
                ))
            })?;
        let input = logical_blob_input(descriptions, field.name())?;
        for row in 0..descriptions.len() {
            if descriptions.is_null(row) {
                continue;
            }
            let has_data = input.data.is_valid(row);
            let has_uri = input.uris.is_valid(row) && !input.uris.value(row).is_empty();
            match (has_data, has_uri) {
                (true, false) => {}
                (false, true) => {
                    let uri = input.uris.value(row);
                    crate::blob::validate_external_blob_uri_raw_limit(uri)?;
                    visit(uri)?;
                }
                (true, true) => {
                    return Err(OmniError::manifest(format!(
                        "Blob '{}' row {row} cannot contain both inline data and a URI",
                        field.name()
                    )));
                }
                (false, false) => {
                    return Err(OmniError::manifest(format!(
                        "non-null Blob '{}' row {row} contains neither data nor a URI",
                        field.name()
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Validate and collect one batch's external URI cells under the same bounded
/// ownership contract used by graph-operation staging.
pub(crate) fn collect_external_blob_uris(batch: &RecordBatch) -> Result<Vec<String>> {
    let mut collector = ExternalBlobUriCollector::default();
    collector.include_batch(batch)?;
    Ok(collector.into_vec())
}

/// Replace each logical URI cell with the canonical spelling admitted by the
/// preflight while preserving parent validity and the original data child.
/// This is descriptor-only: no external payload is read and inline values are
/// not copied into a new binary buffer.
fn canonicalize_external_blob_inputs(
    batch: RecordBatch,
    preflight: &ExternalBlobPreflight,
) -> Result<RecordBatch> {
    let external_uris = collect_external_blob_uris(&batch)?;
    if external_uris.is_empty() {
        return Ok(batch);
    }

    let schema = batch.schema();
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        let lance_field =
            lance::datatypes::Field::try_from(field.as_ref()).map_err(OmniError::lance_internal)?;
        if !lance_field.is_blob() {
            columns.push(column.clone());
            continue;
        }
        let descriptions = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| OmniError::manifest("logical Blob input is not a struct"))?;
        let input = logical_blob_input(descriptions, field.name())?;
        let mut uris = StringBuilder::with_capacity(descriptions.len(), 0);
        for row in 0..descriptions.len() {
            if input.uris.is_null(row) {
                uris.append_null();
            } else if descriptions.is_null(row) {
                // Parent validity is the sole null signal. Preserve ignored
                // child state exactly instead of consulting policy for it.
                uris.append_value(input.uris.value(row));
            } else {
                let raw = input.uris.value(row);
                let entry = preflight.entry(raw)?;
                uris.append_value(entry.normalized_uri.as_str());
            }
        }
        columns.push(Arc::new(StructArray::new(
            descriptions.fields().clone(),
            vec![Arc::new(input.data.clone()), Arc::new(uris.finish())],
            descriptions.nulls().cloned(),
        )) as ArrayRef);
    }
    RecordBatch::try_new(schema, columns).map_err(OmniError::arrow_internal)
}

/// Materialize logical external-URI Blob cells before keyed merge-insert.
/// Preflight owns policy, normalization, shared-client setup, and HEAD. This
/// pass charges every URI occurrence before its first payload read.
async fn materialize_external_blob_inputs(
    batch: RecordBatch,
    max_payload_bytes: u64,
    preflight: &ExternalBlobPreflight,
) -> Result<RecordBatch> {
    let external_uris = collect_external_blob_uris(&batch)?;
    let materialized_payload_bytes = preflight.materialized_payload_bytes(&external_uris)?;
    if materialized_payload_bytes > max_payload_bytes {
        return Err(OmniError::resource_limit(
            "materialized external blob payload bytes",
            max_payload_bytes,
            materialized_payload_bytes,
        ));
    }
    if external_uris.is_empty() {
        return Ok(batch);
    }

    let schema = batch.schema();
    let mut columns = Vec::with_capacity(batch.num_columns());
    let mut external_payloads: HashMap<String, Arc<[u8]>> = HashMap::new();
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        let lance_field =
            lance::datatypes::Field::try_from(field.as_ref()).map_err(OmniError::lance_internal)?;
        if !lance_field.is_blob() {
            columns.push(column.clone());
            continue;
        }
        let descriptions = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| OmniError::manifest("logical Blob input is not a struct"))?;
        let input = logical_blob_input(descriptions, field.name())?;
        let mut builder = BlobArrayBuilder::new(descriptions.len());
        for row in 0..descriptions.len() {
            if descriptions.is_null(row) {
                builder.push_null().map_err(OmniError::lance_internal)?;
            } else if input.data.is_valid(row) {
                builder
                    .push_bytes(input.data.value(row))
                    .map_err(OmniError::lance_internal)?;
            } else {
                let uri = input.uris.value(row);
                let entry = preflight.entry(uri)?;
                let normalized = entry.normalized_uri.as_str();
                let bytes = match external_payloads.get(normalized) {
                    Some(bytes) => Arc::clone(bytes),
                    None => {
                        let bytes = entry.read_full().await?;
                        external_payloads.insert(normalized.to_string(), Arc::clone(&bytes));
                        bytes
                    }
                };
                builder
                    .push_bytes(bytes.as_ref())
                    .map_err(OmniError::lance_internal)?;
            }
        }
        columns.push(builder.finish().map_err(OmniError::lance_internal)?);
    }
    RecordBatch::try_new(schema, columns).map_err(OmniError::arrow_internal)
}

/// The provenance scanner copies every source blob into a logical in-memory
/// value before the proof-only adapter is selected. Refuse any prepared blob-v2
/// descriptor or remaining URI here: Lance treats prepared descriptors as a
/// passthrough, so `allow_external_blob_outside_bases = false` alone would not
/// stop a future caller from smuggling a source-branch file reference into the
/// target dataset.
fn ensure_proven_insert_blobs_are_materialized(batch: &RecordBatch, table_key: &str) -> Result<()> {
    for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
        let lance_field =
            lance::datatypes::Field::try_from(field.as_ref()).map_err(OmniError::lance_internal)?;
        if !lance_field.is_blob() {
            continue;
        }
        let descriptions = column
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "proven insert blob '{}' on {table_key} is not a logical blob struct",
                    field.name()
                ))
            })?;
        if descriptions.column_by_name("kind").is_some() {
            return Err(OmniError::manifest_internal(format!(
                "proven insert blob '{}' on {table_key} retained a prepared descriptor",
                field.name()
            )));
        }
        let data = descriptions
            .column_by_name("data")
            .and_then(|array| array.as_any().downcast_ref::<LargeBinaryArray>())
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "proven insert blob '{}' on {table_key} is missing materialized data",
                    field.name()
                ))
            })?;
        let uris = descriptions
            .column_by_name("uri")
            .and_then(|array| array.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "proven insert blob '{}' on {table_key} is missing its logical URI field",
                    field.name()
                ))
            })?;
        for row in 0..descriptions.len() {
            if descriptions.is_null(row) {
                continue;
            }
            if !data.is_valid(row) {
                return Err(OmniError::manifest_internal(format!(
                    "proven insert blob '{}' on {table_key} row {row} has no materialized bytes",
                    field.name()
                )));
            }
            if uris.is_valid(row) && !uris.value(row).is_empty() {
                return Err(OmniError::manifest_internal(format!(
                    "proven insert blob '{}' on {table_key} row {row} still references an external URI",
                    field.name()
                )));
            }
        }
    }
    Ok(())
}

/// Managed Blob bytes one compaction scanner batch may materialize: Lance 13
/// never binary-copies a table with a Blob column
/// (`can_use_binary_copy_current`) and rewrites it through a scanner whose
/// every batch has its managed payloads read (`transform_blob_v2_batch`), so
/// `stage_compaction` sizes each task's batches against this, per row (a row
/// sums its Blob columns; one over the budget is a one-row batch).
const COMPACTION_BLOB_BATCH_BYTES: u64 = KEYED_WRITE_MAX_BYTES;
/// Most rows a Blob table's compaction batch may hold: Lance's own fallback
/// default. `stage_compaction` always sets the derived size on a Blob table,
/// so it takes precedence over `LANCE_DEFAULT_BATCH_SIZE` there.
const COMPACTION_MAX_BATCH_ROWS: usize = lance::dataset::scanner::BATCH_SIZE_FALLBACK;

/// Scanner rows per compaction batch for fragments whose largest row carries
/// `max_row_blob_bytes` Blob bytes: as many rows as fit the byte budget, at
/// least one, at most Lance's fallback batch size.
pub(crate) fn compaction_blob_batch_rows(max_row_blob_bytes: u64) -> usize {
    if max_row_blob_bytes == 0 {
        return COMPACTION_MAX_BATCH_ROWS;
    }
    usize::try_from(COMPACTION_BLOB_BATCH_BYTES / max_row_blob_bytes)
        .unwrap_or(1)
        .clamp(1, COMPACTION_MAX_BATCH_ROWS)
}

pub(crate) fn exact_id_primary_key_field_id(
    ds: &Dataset,
    system_columns: SystemColumns,
    context: &'static str,
) -> Result<i32> {
    let primary_key = ds.schema().unenforced_primary_key();
    if primary_key.len() == 1
        && primary_key[0].name == system_columns.id
        && !primary_key[0].nullable
        && primary_key[0].data_type() == arrow_schema::DataType::Utf8
    {
        return Ok(primary_key[0].id);
    }
    let actual: Vec<&str> = primary_key
        .iter()
        .map(|field| field.name.as_str())
        .collect();
    Err(OmniError::manifest_internal(format!(
        "{context}: dataset must declare exactly ['{}'] as a non-null Utf8 Lance unenforced \
         primary key, got {actual:?}",
        system_columns.id
    )))
}

fn schema_preorder_field_ids(ds: &Dataset, context: &'static str) -> Result<Vec<u32>> {
    ds.schema()
        .fields_pre_order()
        .map(|field| {
            u32::try_from(field.id).map_err(|_| {
                OmniError::manifest_internal(format!(
                    "{context}: dataset schema contains negative field id {}",
                    field.id
                ))
            })
        })
        .collect()
}

fn string_id_column<'a>(
    batch: &'a RecordBatch,
    system_columns: SystemColumns,
    context: &'static str,
) -> Result<&'a StringArray> {
    let column = batch.column_by_name(system_columns.id).ok_or_else(|| {
        OmniError::manifest_internal(format!(
            "{context}: source batch missing '{}' column",
            system_columns.id
        ))
    })?;
    column
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "{context}: '{}' column is not Utf8 (got {:?})",
                system_columns.id,
                column.data_type()
            ))
        })
}

fn validate_keyed_write_batch_ids(
    batch: &RecordBatch,
    system_columns: SystemColumns,
    table_key: &str,
    context: &'static str,
) -> Result<Vec<String>> {
    let ids = string_id_column(batch, system_columns, context)?;
    let mut seen = std::collections::HashSet::with_capacity(ids.len());
    let mut source_ids = Vec::with_capacity(ids.len());
    for row in 0..ids.len() {
        if !ids.is_valid(row) {
            return Err(OmniError::manifest(format!(
                "{context}: source row has a null '{}'",
                system_columns.id
            )));
        }
        let id = ids.value(row);
        if !seen.insert(id) {
            return Err(OmniError::key_conflict(table_key, id));
        }
        source_ids.push(id.to_string());
    }
    Ok(source_ids)
}

/// Assert the exact RFC-023 substrate proof carried by pinned Lance's v2
/// merge-insert route.  Checking both public copies makes a future Lance
/// refactor that drops the transaction's inserted-row key filter fail closed;
/// the insertion-absence certificate and the merge proof read that filter.
fn validate_exact_id_filter(
    uncommitted: &UncommittedMergeInsert,
    id_field_id: i32,
    context: &'static str,
) -> Result<()> {
    let transaction_filter =
        transaction_exact_id_filter(&uncommitted.transaction, id_field_id, context)?;
    if uncommitted.inserted_rows_filter.as_ref() != Some(transaction_filter) {
        return Err(OmniError::manifest_internal(format!(
            "{context}: Lance uncommitted result and transaction disagree on the inserted-row key filter"
        )));
    }
    Ok(())
}

fn validate_known_present_update(
    uncommitted: &UncommittedMergeInsert,
    id_field_id: i32,
    expected_rows: u64,
    context: &'static str,
) -> Result<()> {
    let stats = &uncommitted.stats;
    if stats.num_inserted_rows != 0
        || stats.num_updated_rows != expected_rows
        || stats.num_deleted_rows != 0
        || stats.num_skipped_duplicates != 0
    {
        return Err(OmniError::manifest_read_set_changed(
            format!("{context}:known_present_ids"),
            Some(format!(
                "updated={expected_rows}, inserted=0, deleted=0, skipped=0"
            )),
            Some(format!(
                "updated={}, inserted={}, deleted={}, skipped={}",
                stats.num_updated_rows,
                stats.num_inserted_rows,
                stats.num_deleted_rows,
                stats.num_skipped_duplicates
            )),
        ));
    }
    if uncommitted.affected_rows.is_none() {
        return Err(OmniError::manifest_internal(format!(
            "{context}: known-present update omitted affected-row conflict metadata"
        )));
    }
    let Operation::Update {
        update_mode,
        inserted_rows_filter,
        ..
    } = &uncommitted.transaction.operation
    else {
        return Err(OmniError::manifest_internal(format!(
            "{context}: known-present update did not stage Lance Operation::Update"
        )));
    };
    if update_mode != &Some(UpdateMode::RewriteRows) {
        return Err(OmniError::manifest_internal(format!(
            "{context}: known-present update used {update_mode:?}, expected RewriteRows"
        )));
    }
    if let Some(filter) = inserted_rows_filter {
        let empty_filter = KeyExistenceFilterBuilder::new(vec![id_field_id]).build();
        if filter != &empty_filter {
            return Err(OmniError::manifest_internal(format!(
                "{context}: update-only transaction carried a non-empty inserted-row filter"
            )));
        }
    }
    Ok(())
}

/// The shape a known-present column patch must stage: every source id
/// matched once and updated in place, nothing inserted or deleted, and one
/// `Update { RewriteColumns }` that only attaches data files to existing
/// fragments (no new or removed fragment, no inserted-row filter) and lists
/// the offsets it patched, which `build_manifest` restamps.
fn validate_known_present_column_patch(
    uncommitted: &UncommittedMergeInsert,
    expected_rows: u64,
    context: &'static str,
) -> Result<()> {
    let stats = &uncommitted.stats;
    if stats.num_inserted_rows != 0
        || stats.num_updated_rows != expected_rows
        || stats.num_deleted_rows != 0
        || stats.num_skipped_duplicates != 0
    {
        return Err(OmniError::manifest_read_set_changed(
            format!("{context}:known_present_ids"),
            Some(format!(
                "updated={expected_rows}, inserted=0, deleted=0, skipped=0"
            )),
            Some(format!(
                "updated={}, inserted={}, deleted={}, skipped={}",
                stats.num_updated_rows,
                stats.num_inserted_rows,
                stats.num_deleted_rows,
                stats.num_skipped_duplicates
            )),
        ));
    }
    match &uncommitted.transaction.operation {
        Operation::Update {
            removed_fragment_ids,
            updated_fragments,
            new_fragments,
            update_mode,
            inserted_rows_filter,
            updated_fragment_offsets,
            fields_modified,
            ..
        } if removed_fragment_ids.is_empty()
            && new_fragments.is_empty()
            && !updated_fragments.is_empty()
            && !fields_modified.is_empty()
            && update_mode == &Some(UpdateMode::RewriteColumns)
            && inserted_rows_filter.is_none()
            && updated_fragment_offsets.is_some() =>
        {
            Ok(())
        }
        _ => Err(OmniError::manifest_internal(format!(
            "{context}: known-present column patch did not stage an in-place RewriteColumns Update"
        ))),
    }
}

/// The staged packet of a column patch: the patched fragments replace their
/// committed selves in a read-your-writes view (`committed - removed + new`),
/// so they are both the removed and the new fragments. It removes no row, so
/// it carries the same no-by-source-delete marker as every keyed update.
fn staged_column_patch_result(
    mut uncommitted: UncommittedMergeInsert,
    context: &'static str,
) -> Result<StagedWrite> {
    let Operation::Update {
        updated_fragments, ..
    } = &uncommitted.transaction.operation
    else {
        return Err(OmniError::manifest_internal(format!(
            "{context}: a column patch is not an Update"
        )));
    };
    let new_fragments = updated_fragments.clone();
    let removed_fragment_ids = updated_fragments
        .iter()
        .map(|fragment| fragment.id)
        .collect();
    stamp_no_by_source_delete(&mut uncommitted.transaction);
    Ok(StagedWrite::with_commit_metadata(
        uncommitted.transaction,
        StagedCommitMetadata::affected_rows(None),
        new_fragments,
        removed_fragment_ids,
    ))
}

fn merge_stats_prove_pure_insert(stats: &MergeStats, expected_rows: u64) -> bool {
    stats.num_inserted_rows == expected_rows
        && stats.num_updated_rows == 0
        && stats.num_deleted_rows == 0
        && stats.num_skipped_duplicates == 0
        && stats.num_attempts == 1
}

fn validate_transaction_exact_id_filter(
    transaction: &Transaction,
    id_field_id: i32,
    context: &'static str,
) -> Result<()> {
    transaction_exact_id_filter(transaction, id_field_id, context).map(|_| ())
}

/// Validate and mint the inductive insertion-absence certificate.
///
/// A strict preflight or an all-new MergeInsert result proves absence at the
/// transaction's pinned parent. This post-stage check binds that proof to the
/// exact transaction that can later be observed in Lance history: it must be a
/// pure insertion-only `Update`, carry an exact-id filter containing precisely
/// every source key, and describe the same number of physical rows. The proven
/// branch-merge adapter invokes the same validator from an inherited history
/// proof. We preserve any unrelated Lance properties.
fn certify_insert_absence(
    transaction: &mut Transaction,
    expected_read_version: u64,
    id_field_id: i32,
    expected_schema_preorder_ids: &[u32],
    source_ids: &[String],
    context: &'static str,
) -> Result<()> {
    if source_ids.is_empty() {
        return Err(OmniError::manifest_internal(format!(
            "{context}: cannot certify an empty strict insert"
        )));
    }

    if transaction.read_version != expected_read_version {
        return Err(OmniError::manifest_internal(format!(
            "{context}: strict insert read version {} does not match pinned parent {expected_read_version}",
            transaction.read_version
        )));
    }

    let (new_fragments, filter) = match &transaction.operation {
        Operation::Update {
            removed_fragment_ids,
            updated_fragments,
            new_fragments,
            fields_modified,
            compacted_sstables,
            fields_for_preserving_frag_bitmap,
            update_mode,
            inserted_rows_filter,
            updated_fragment_offsets,
            ..
        } if removed_fragment_ids.is_empty()
            && updated_fragments.is_empty()
            && !new_fragments.is_empty()
            && fields_modified.is_empty()
            && compacted_sstables.is_empty()
            && fields_for_preserving_frag_bitmap == expected_schema_preorder_ids
            && update_mode == &Some(UpdateMode::RewriteRows)
            && updated_fragment_offsets.is_none() =>
        {
            let filter = inserted_rows_filter.as_ref().ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "{context}: insertion-only effect cannot be certified without an exact-id filter"
                ))
            })?;
            (new_fragments, filter)
        }
        _ => {
            return Err(OmniError::manifest_internal(format!(
                "{context}: strict insert did not stage a pure insertion-only Update"
            )));
        }
    };

    let mut expected_filter = KeyExistenceFilterBuilder::new(vec![id_field_id]);
    for id in source_ids {
        expected_filter
            .insert(KeyValue::String(id.clone()))
            .map_err(OmniError::lance_internal)?;
    }
    if expected_filter.len() != source_ids.len()
        || source_ids
            .iter()
            .any(|id| !expected_filter.contains(&KeyValue::String(id.clone())))
        || filter != &expected_filter.build()
    {
        return Err(OmniError::manifest_internal(format!(
            "{context}: strict-insert filter does not encode exactly every source id"
        )));
    }

    let physical_rows = new_fragments.iter().try_fold(0_u64, |rows, fragment| {
        let fragment_rows = fragment.physical_rows.ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "{context}: strict-insert fragment is missing physical_rows"
            ))
        })?;
        rows.checked_add(fragment_rows as u64).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "{context}: strict-insert physical row count overflow"
            ))
        })
    })?;
    if physical_rows != source_ids.len() as u64 {
        return Err(OmniError::manifest_internal(format!(
            "{context}: strict-insert transaction describes {physical_rows} physical rows for {} source ids",
            source_ids.len()
        )));
    }

    if transaction
        .transaction_properties
        .as_ref()
        .and_then(|properties| properties.get(INSERT_ABSENCE_PROPERTY))
        .is_some_and(|value| value != INSERT_ABSENCE_V1)
    {
        return Err(OmniError::manifest_internal(format!(
            "{context}: insertion-absence certificate property already contains an unsupported value"
        )));
    }
    let properties = transaction
        .transaction_properties
        .get_or_insert_with(|| Arc::new(HashMap::new()));
    Arc::make_mut(properties).insert(
        INSERT_ABSENCE_PROPERTY.to_string(),
        INSERT_ABSENCE_V1.to_string(),
    );
    Ok(())
}

fn transaction_exact_id_filter<'a>(
    transaction: &'a Transaction,
    id_field_id: i32,
    context: &'static str,
) -> Result<&'a lance::dataset::write::merge_insert::inserted_rows::KeyExistenceFilter> {
    let transaction_filter = match &transaction.operation {
        Operation::Update {
            inserted_rows_filter,
            ..
        } => inserted_rows_filter.as_ref(),
        other => {
            return Err(OmniError::manifest_internal(format!(
                "{context}: keyed merge produced unexpected Lance operation {:?}",
                std::mem::discriminant(other)
            )));
        }
    };
    let filter = transaction_filter.ok_or_else(|| {
        OmniError::manifest_internal(format!(
            "{context}: exact-id keyed merge did not produce an inserted-row key filter"
        ))
    })?;
    if filter.field_ids != vec![id_field_id] {
        return Err(OmniError::manifest_internal(format!(
            "{context}: keyed merge filter covers field ids {:?}, expected exact id field [{id_field_id}]",
            filter.field_ids
        )));
    }
    Ok(filter)
}

/// Normalize scanner output into the exact per-transaction boundaries accepted
/// by the keyed writer. Lance's byte target is approximate, strict row sizing
/// can be overridden by process configuration, and blob materialization emits
/// one safe row at a time. This layer therefore splits oversized emissions,
/// compacts retained-parent slices, and coalesces small emissions before the
/// chunk planner observes any boundary.
fn bounded_proven_insert_stream(
    schema: SchemaRef,
    raw: SendableRecordBatchStream,
    table_key: String,
    write_budget: WriteBudget,
) -> SendableRecordBatchStream {
    let output_schema = schema.clone();
    let bounded = futures::stream::try_unfold(
        (
            raw,
            None::<RecordBatch>,
            0_usize,
            None::<(RecordBatch, usize)>,
            Vec::<RecordBatch>::new(),
            0_usize,
            0_u64,
            0_u64,
            schema,
            table_key,
        ),
        move |(
            mut raw,
            mut current,
            mut current_offset,
            mut pending,
            mut accumulated,
            mut accumulated_rows,
            mut accumulated_bytes,
            mut accumulated_payload_bytes,
            schema,
            table_key,
        )| async move {
            loop {
                if let Some((batch, consumed_rows)) = pending.take() {
                    let batch_rows = batch.num_rows();
                    let usage =
                        write_batch_bytes(&batch).map_err(OmniError::into_datafusion_external)?;
                    let batch_bytes = usage.rows;
                    let fits = accumulated_rows
                        .checked_add(batch_rows)
                        .is_some_and(|rows| rows <= KEYED_WRITE_MAX_ROWS)
                        && accumulated_bytes
                            .checked_add(batch_bytes)
                            .is_some_and(|bytes| bytes <= write_budget.bytes())
                        && accumulated_payload_bytes
                            .checked_add(usage.payload)
                            .is_some_and(|bytes| bytes <= write_budget.bytes());
                    if accumulated.is_empty() || fits {
                        accumulated_rows += batch_rows;
                        accumulated_bytes += batch_bytes;
                        accumulated_payload_bytes += usage.payload;
                        accumulated.push(batch);
                        current_offset += consumed_rows;
                        if current
                            .as_ref()
                            .is_some_and(|batch| current_offset == batch.num_rows())
                        {
                            current = None;
                            current_offset = 0;
                        }
                        if accumulated_rows == KEYED_WRITE_MAX_ROWS
                            || accumulated_bytes == write_budget.bytes()
                            || accumulated_payload_bytes == write_budget.bytes()
                        {
                            let output = finish_proven_insert_batch(
                                &schema,
                                std::mem::take(&mut accumulated),
                                &table_key,
                                write_budget,
                            )
                            .map_err(OmniError::into_datafusion_external)?;
                            return Ok(Some((
                                output,
                                (
                                    raw,
                                    current,
                                    current_offset,
                                    None,
                                    Vec::new(),
                                    0,
                                    0,
                                    0,
                                    schema,
                                    table_key,
                                ),
                            )));
                        }
                        continue;
                    }

                    pending = Some((batch, consumed_rows));
                    let output = finish_proven_insert_batch(
                        &schema,
                        std::mem::take(&mut accumulated),
                        &table_key,
                        write_budget,
                    )
                    .map_err(OmniError::into_datafusion_external)?;
                    return Ok(Some((
                        output,
                        (
                            raw,
                            current,
                            current_offset,
                            pending,
                            Vec::new(),
                            0,
                            0,
                            0,
                            schema,
                            table_key,
                        ),
                    )));
                }

                if let Some(batch) = current.as_ref() {
                    if current_offset < batch.num_rows() {
                        pending = Some(
                            next_proven_insert_batch(
                                batch,
                                current_offset,
                                &table_key,
                                write_budget,
                            )
                            .map_err(OmniError::into_datafusion_external)?,
                        );
                        continue;
                    }
                    current = None;
                    current_offset = 0;
                    continue;
                }

                match raw.try_next().await? {
                    Some(batch) => {
                        if batch.num_rows() != 0 {
                            current = Some(batch);
                        }
                    }
                    None if accumulated.is_empty() => return Ok(None),
                    None => {
                        let output = finish_proven_insert_batch(
                            &schema,
                            std::mem::take(&mut accumulated),
                            &table_key,
                            write_budget,
                        )
                        .map_err(OmniError::into_datafusion_external)?;
                        return Ok(Some((
                            output,
                            (
                                raw,
                                current,
                                current_offset,
                                pending,
                                Vec::new(),
                                0,
                                0,
                                0,
                                schema,
                                table_key,
                            ),
                        )));
                    }
                }
            }
        },
    );
    Box::pin(RecordBatchStreamAdapter::new(output_schema, bounded))
}

fn observe_proven_insert_raw_stream(raw: SendableRecordBatchStream) -> SendableRecordBatchStream {
    let schema = raw.schema();
    let observed = raw.map_ok(|batch| {
        crate::instrumentation::record_proven_insert_raw_batch(
            u64::try_from(batch.get_array_memory_size()).unwrap_or(u64::MAX),
        );
        batch
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, observed))
}

/// Produce only the next bounded candidate from one scanner emission.
///
/// A scanner batch can be wider than either hard writer boundary, and an Arrow
/// slice can retain every buffer owned by its parent. Copy partial ranges as
/// they are requested so downstream retention keeps only the selected rows.
/// Crucially, the caller holds at most this one copied candidate: it never
/// materializes a queue containing every split of a large source batch.
fn next_proven_insert_batch(
    batch: &RecordBatch,
    offset: usize,
    table_key: &str,
    write_budget: WriteBudget,
) -> Result<(RecordBatch, usize)> {
    if offset >= batch.num_rows() {
        return Err(OmniError::manifest_internal(format!(
            "proven insert delta offset {offset} is outside {table_key} batch with {} rows",
            batch.num_rows()
        )));
    }

    let max_rows = (batch.num_rows() - offset).min(KEYED_WRITE_MAX_ROWS);
    let (mut rows, mut logical_bytes) =
        largest_proven_insert_prefix(batch, offset, max_rows, write_budget)?;
    loop {
        let is_whole_batch = offset == 0 && rows == batch.num_rows();
        let retained_bytes = u64::try_from(batch.get_array_memory_size()).unwrap_or(u64::MAX);
        // ArrayData's logical slice measure excludes the backing capacity held
        // by an Arrow slice. Preserve an already-compact whole scanner batch,
        // but copy any selected prefix or obvious retained-parent emission.
        let retained_parent_slop = 64_u64 * 1024;
        let keeps_only_logical_slice =
            retained_bytes <= logical_bytes.saturating_add(retained_parent_slop);
        let retained_usage = write_batch_bytes(batch)?;
        let candidate = if is_whole_batch
            && retained_usage.rows <= write_budget.bytes()
            && retained_usage.payload <= write_budget.bytes()
            && retained_bytes <= write_budget.bytes().saturating_mul(2)
            && keeps_only_logical_slice
        {
            batch.clone()
        } else {
            copy_batch_range(batch, offset, rows)?
        };
        let usage = write_batch_bytes(&candidate)?;
        let bytes = usage.rows.max(usage.payload);
        if bytes <= write_budget.bytes() {
            validate_proven_insert_source_batch(&candidate, table_key, write_budget)?;
            return Ok((candidate, rows));
        }
        if rows == 1 {
            return Err(OmniError::resource_limit(
                format!("proven insert delta bytes for {table_key}"),
                write_budget.bytes(),
                bytes,
            ));
        }
        drop(candidate);
        rows = ((u128::try_from(rows).unwrap() * u128::from(write_budget.bytes()))
            / u128::from(bytes))
        .try_into()
        .unwrap_or(1_usize)
        .clamp(1, rows - 1);
        logical_bytes = batch_slice_memory_size(batch, offset, rows)?;
    }
}

/// Select the largest row prefix whose logical Arrow buffers fit the byte
/// ceiling without copying it first. Physical `get_array_memory_size` counts a
/// sliced array's complete backing buffers; `ArrayData::get_slice_memory_size`
/// instead approximates the compact buffers for just the selected rows.
fn largest_proven_insert_prefix(
    batch: &RecordBatch,
    offset: usize,
    max_rows: usize,
    write_budget: WriteBudget,
) -> Result<(usize, u64)> {
    let fits = |rows| -> Result<bool> {
        let slice = batch.slice(offset, rows);
        let usage = write_batch_bytes(&slice)?;
        let mut row_bytes = batch_slice_memory_size(batch, offset, rows)?;
        for (field, column) in slice.schema().fields().iter().zip(slice.columns()) {
            let lance_field = lance::datatypes::Field::try_from(field.as_ref())
                .map_err(OmniError::lance_internal)?;
            if lance_field.is_blob()
                && let Some(descriptions) = column.as_any().downcast_ref::<StructArray>()
                && descriptions.column_by_name("data").is_some()
            {
                let input = logical_blob_input(descriptions, field.name())?;
                let offsets = input.data.value_offsets();
                let payload_buffer = u64::try_from(offsets[offsets.len() - 1] - offsets[0])
                    .map_err(|_| {
                        OmniError::manifest_internal("logical Blob slice bytes exceed u64")
                    })?;
                row_bytes = row_bytes.checked_sub(payload_buffer).ok_or_else(|| {
                    OmniError::manifest_internal("logical Blob slice exceeds row size")
                })?;
            }
        }
        Ok(row_bytes <= write_budget.bytes() && usage.payload <= write_budget.bytes())
    };
    if max_rows == 1 || !fits(1)? {
        return Ok((1, batch_slice_memory_size(batch, offset, 1)?));
    }
    if fits(max_rows)? {
        return Ok((max_rows, batch_slice_memory_size(batch, offset, max_rows)?));
    }
    let mut low = 1_usize;
    let mut high = max_rows - 1;
    while low < high {
        let middle = low + (high - low).div_ceil(2);
        if fits(middle)? {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    Ok((low, batch_slice_memory_size(batch, offset, low)?))
}

/// The bytes `rows` rows of `batch` from `offset` span in their buffers
/// (`ArrayData::get_slice_memory_size`): every slot's offset range, a null's
/// included. A Lance scan can return a null whose offsets span a neighbouring
/// row's bytes in a shared decode buffer, so this counts what a `concat` of
/// the rows would copy, not what they hold ([`column_logical_bytes`]).
pub(crate) fn batch_slice_memory_size(
    batch: &RecordBatch,
    offset: usize,
    rows: usize,
) -> Result<u64> {
    batch.columns().iter().try_fold(0_u64, |total, column| {
        let bytes = column
            .slice(offset, rows)
            .to_data()
            .get_slice_memory_size()
            .map_err(OmniError::arrow_internal)?;
        total
            .checked_add(u64::try_from(bytes).map_err(|_| {
                OmniError::manifest_internal("logical batch slice bytes exceed u64")
            })?)
            .ok_or_else(|| OmniError::manifest_internal("logical batch slice bytes overflow"))
    })
}

fn finish_proven_insert_batch(
    schema: &SchemaRef,
    mut batches: Vec<RecordBatch>,
    table_key: &str,
    write_budget: WriteBudget,
) -> Result<RecordBatch> {
    let batch = if batches.len() == 1 {
        batches.pop().expect("length checked")
    } else {
        arrow_select::concat::concat_batches(schema, &batches).map_err(OmniError::arrow_internal)?
    };
    validate_proven_insert_source_batch(&batch, table_key, write_budget)?;
    Ok(batch)
}

/// The bytes `column`'s rows hold: every non-null value's bytes plus the
/// column's offsets or views and its validity, which is what a
/// [`copy_batch_range`] of the rows holds and what a fact built from them
/// can copy. A null counts no value bytes, whatever range its offsets span
/// ([`batch_slice_memory_size`] counts that range, and so does the
/// allocation). A view array keeps a value of at most 12 bytes inside its
/// 16-byte view, so only longer values add bytes; it is measured here but not
/// compacted by [`copy_batch_range`], which keeps its data buffers, so a copy
/// of a view array is no smaller than the slice it copies. A fixed-width or
/// nested column counts its slice, or its whole allocation where that is
/// unavailable.
pub(crate) fn column_logical_bytes(column: &dyn Array) -> usize {
    use arrow_array::cast::AsArray;
    use arrow_schema::DataType;

    fn sum(lengths: impl Iterator<Item = usize>) -> usize {
        lengths.fold(0, usize::saturating_add)
    }
    // A view of at most this many bytes stores the value inline.
    const VIEW_INLINE_BYTES: usize = 12;
    let outlined = |length: usize| {
        if length > VIEW_INLINE_BYTES {
            length
        } else {
            0
        }
    };
    let rows = column.len();
    let validity = column.nulls().map_or(0, |_| rows.div_ceil(8));
    let (values, framing) = match column.data_type() {
        DataType::Utf8 => (
            sum(column.as_string::<i32>().iter().flatten().map(str::len)),
            rows.saturating_add(1).saturating_mul(4),
        ),
        DataType::LargeUtf8 => (
            sum(column.as_string::<i64>().iter().flatten().map(str::len)),
            rows.saturating_add(1).saturating_mul(8),
        ),
        DataType::Utf8View => (
            sum(column
                .as_string_view()
                .iter()
                .flatten()
                .map(|value| outlined(value.len()))),
            rows.saturating_mul(16),
        ),
        DataType::Binary => (
            sum(column.as_binary::<i32>().iter().flatten().map(<[u8]>::len)),
            rows.saturating_add(1).saturating_mul(4),
        ),
        DataType::LargeBinary => (
            sum(column.as_binary::<i64>().iter().flatten().map(<[u8]>::len)),
            rows.saturating_add(1).saturating_mul(8),
        ),
        DataType::BinaryView => (
            sum(column
                .as_binary_view()
                .iter()
                .flatten()
                .map(|value| outlined(value.len()))),
            rows.saturating_mul(16),
        ),
        _ => {
            return column
                .to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| column.get_array_memory_size());
        }
    };
    values.saturating_add(framing).saturating_add(validity)
}

/// The bytes `batch`'s rows hold, column by column ([`column_logical_bytes`]).
pub(crate) fn batch_logical_bytes(batch: &RecordBatch) -> u64 {
    batch.columns().iter().fold(0_u64, |total, column| {
        total.saturating_add(
            u64::try_from(column_logical_bytes(column.as_ref())).unwrap_or(u64::MAX),
        )
    })
}

/// `rows` rows of `batch` from `offset`, copied into buffers of their own: an
/// Arrow slice keeps every buffer of its parent alive, a copy only its rows.
/// `take` copies a variable-width column's valid values alone, so a null
/// whose offsets span a neighbour's bytes is not copied with them; a view
/// array keeps its data buffers.
pub(crate) fn copy_batch_range(
    batch: &RecordBatch,
    offset: usize,
    rows: usize,
) -> Result<RecordBatch> {
    let end = offset
        .checked_add(rows)
        .ok_or_else(|| OmniError::manifest_internal("batch copy range overflow"))?;
    let offset = u64::try_from(offset)
        .map_err(|_| OmniError::manifest_internal("batch copy offset exceeds u64"))?;
    let end = u64::try_from(end)
        .map_err(|_| OmniError::manifest_internal("batch copy end exceeds u64"))?;
    let indices = UInt64Array::from_iter_values(offset..end);
    arrow_select::take::take_record_batch(batch, &indices).map_err(OmniError::arrow_internal)
}

fn validate_proven_insert_source_batch(
    batch: &RecordBatch,
    table_key: &str,
    write_budget: WriteBudget,
) -> Result<()> {
    if batch.num_rows() > KEYED_WRITE_MAX_ROWS {
        return Err(OmniError::resource_limit(
            format!("proven insert delta entities for {table_key}"),
            KEYED_WRITE_MAX_ROWS as u64,
            batch.num_rows() as u64,
        ));
    }
    let usage = write_batch_bytes(batch)?;
    write_budget.check(
        format!("proven insert delta bytes for {table_key}"),
        usage.rows,
    )?;
    write_budget.check(MATERIALIZED_BLOB_PAYLOAD_BYTES, usage.payload)?;
    Ok(())
}

/// Preserve all conflict metadata Lance returned while exposing the physical
/// fragment delta needed by read-your-writes scans.
fn staged_keyed_merge_result(
    mut uncommitted: UncommittedMergeInsert,
    context: &'static str,
) -> Result<StagedWrite> {
    let (new_fragments, removed_fragment_ids) = match &uncommitted.transaction.operation {
        Operation::Update {
            new_fragments,
            updated_fragments,
            removed_fragment_ids,
            ..
        } => {
            let mut all = updated_fragments.clone();
            all.extend(new_fragments.iter().cloned());
            (all, removed_fragment_ids.clone())
        }
        other => {
            return Err(OmniError::manifest_internal(format!(
                "{context}: keyed merge produced unexpected Lance operation {:?}",
                std::mem::discriminant(other)
            )));
        }
    };
    // This is the single chokepoint for every general OmniGraph keyed
    // `merge_insert` Update (upsert, known-present update, stream strict
    // insert), none of which use a by-source-delete arm. Stamp the durable
    // no-by-source-delete marker before the transaction is committed, so the CDC
    // candidate-pruning classifier can trust this persisted `Update` removed no
    // rows (an external Lance merge carries no marker).
    stamp_no_by_source_delete(&mut uncommitted.transaction);
    Ok(StagedWrite::with_commit_metadata(
        uncommitted.transaction,
        StagedCommitMetadata::affected_rows(uncommitted.affected_rows),
        new_fragments,
        removed_fragment_ids,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{StringArray, UInt8Array, UInt32Array};

    /// A row's logical bytes count its non-null values: a null whose offsets
    /// span a neighbour's bytes in a shared buffer counts none of them, as no
    /// copy or fact holds them (#1427); a view counts a value inline in it
    /// once; a fixed-width column counts its slice.
    #[test]
    fn column_logical_bytes_count_values_not_their_buffers_issue_1427() {
        use arrow_array::{BinaryViewArray, Int64Array, StringViewArray};
        use datafusion::arrow::buffer::{Buffer, NullBuffer, OffsetBuffer};

        let spanning_null = StringArray::new(
            OffsetBuffer::new(vec![0_i32, 5, 10].into()),
            Buffer::from("aaaaabbbbb".as_bytes()),
            Some(NullBuffer::from(vec![true, false])),
        );
        assert_eq!(
            spanning_null.to_data().get_slice_memory_size().unwrap(),
            10 + 3 * 4 + 1,
            "the slice counts both offset boundaries and the null's bytes"
        );
        assert_eq!(column_logical_bytes(&spanning_null), 5 + 3 * 4 + 1);
        let copied = copy_batch_range(
            &RecordBatch::try_from_iter([("s", Arc::new(spanning_null) as ArrayRef)]).unwrap(),
            0,
            2,
        )
        .unwrap();
        assert_eq!(
            copied.column(0).to_data().get_slice_memory_size().unwrap(),
            5 + 3 * 4 + 1,
            "a copy holds the valid value's bytes alone"
        );
        assert_eq!(
            column_logical_bytes(&StringArray::from(vec!["abc", "de"])),
            5 + 3 * 4
        );
        assert_eq!(
            column_logical_bytes(&Int64Array::from(vec![1, 2, 3])),
            3 * 8
        );
        let long = "x".repeat(13);
        assert_eq!(
            column_logical_bytes(&StringViewArray::from(vec!["inline", long.as_str()])),
            2 * 16 + 13,
            "a view holds a value of at most 12 bytes inline"
        );
        assert_eq!(
            column_logical_bytes(&BinaryViewArray::from(vec![
                b"twelve bytes".as_slice(),
                long.as_bytes()
            ])),
            2 * 16 + 13
        );
    }

    /// Issue #1264: the write mode an update takes from its byte estimate.
    #[test]
    fn update_write_mode_follows_bytes_external_references_and_indexes() {
        // One row of a 512-row fragment, a 32-byte vector: a patch writes the
        // whole fragment's key and value, a rewrite the one row.
        let point = UpdateWriteCost {
            matched_rows: 1,
            touched_rows: 512,
            id_bytes: 30,
            assigned_bytes: 4,
            carried_bytes: 60,
            vector_bytes: 32,
            ..UpdateWriteCost::default()
        };
        assert_eq!(point.patch_bytes(), 512 * 34);
        assert_eq!(point.rows_bytes(), 92);
        assert_eq!(point.mode(), UpdateWriteMode::Rows);
        // The same row holding a 1 MiB Blob.
        let blob = UpdateWriteCost {
            managed_blob_bytes: 1 << 20,
            ..point
        };
        assert_eq!(blob.mode(), UpdateWriteMode::ColumnPatch);
        // Every row of the fragment, even with no Blob.
        let all = UpdateWriteCost {
            matched_rows: 512,
            id_bytes: 512 * 30,
            assigned_bytes: 512 * 4,
            carried_bytes: 512 * 60,
            vector_bytes: 512 * 32,
            ..point
        };
        assert_eq!(all.mode(), UpdateWriteMode::ColumnPatch);
        // An index on the assigned column adds a read of it over the touched
        // rows to the patch: still cheaper than rewriting a 1 MiB Blob, not
        // than rewriting a narrow row that the patch already loses to.
        let indexed = UpdateWriteCost {
            indexed_assigned_row_bytes: 4,
            ..blob
        };
        assert_eq!(indexed.patch_bytes(), 512 * 34 + 512 * 4);
        assert_eq!(indexed.mode(), UpdateWriteMode::ColumnPatch);
        let indexed_all = UpdateWriteCost {
            matched_rows: 512,
            id_bytes: 512 * 30,
            assigned_bytes: 512 * 4,
            carried_bytes: 512 * 40,
            indexed_assigned_row_bytes: 30,
            ..point
        };
        assert_eq!(indexed_all.mode(), UpdateWriteMode::Rows);
        // A stored external reference, a mutation writing another table, and
        // a row rewrite over the write budget take the patch whatever the
        // estimate.
        for cost in [point, indexed_all] {
            for forced in [
                UpdateWriteCost {
                    external_blob: true,
                    ..cost
                },
                UpdateWriteCost {
                    rows_disallowed: true,
                    ..cost
                },
                UpdateWriteCost {
                    rows_over_budget: true,
                    ..cost
                },
            ] {
                assert_eq!(forced.mode(), UpdateWriteMode::ColumnPatch);
            }
        }
        // Equal bytes keep the row rewrite; no match writes nothing.
        let tie = UpdateWriteCost {
            matched_rows: 1,
            touched_rows: 2,
            id_bytes: 5,
            assigned_bytes: 5,
            carried_bytes: 20,
            ..UpdateWriteCost::default()
        };
        assert_eq!(tie.mode(), UpdateWriteMode::Rows);
        assert_eq!(UpdateWriteCost::default().patch_bytes(), 0);
    }
    use arrow_schema::{DataType, Field, Schema};
    use lance::blob::BlobArrayBuilder;

    fn batch_with_ids(ids: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let col = Arc::new(StringArray::from(ids.to_vec())) as ArrayRef;
        RecordBatch::try_new(schema, vec![col]).unwrap()
    }

    /// Issue #1297: a fold keeps a vector index's partition count, and a
    /// statistics read that names none is an error, not one partition.
    #[tokio::test]
    async fn vector_partition_count_reads_the_index_or_refuses_issue_1297() {
        use arrow_array::{FixedSizeListArray, Float32Array};
        use lance::index::DatasetIndexExt;
        let dir = tempfile::tempdir().unwrap();
        let uri = format!("{}/vectors", dir.path().to_str().unwrap());
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let values = Float32Array::from((0..64).map(|value| value as f32).collect::<Vec<_>>());
        let vectors = FixedSizeListArray::try_new(item, 2, Arc::new(values), None).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "embedding",
            vectors.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(vectors)]).unwrap();
        let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema);
        // forbidden-api-allow: test writes a scratch Lance dataset, not a graph table.
        let mut ds = Dataset::write(reader, &uri, None).await.unwrap();
        ds.create_index(
            &["embedding"],
            IndexType::Vector,
            Some("embedding_idx".to_string()),
            &lance::index::vector::VectorIndexParams::ivf_flat(2, MetricType::L2),
            true,
        )
        .await
        .unwrap();
        let indices = ds.load_indices().await.unwrap();
        let segments = indices.iter().collect::<Vec<_>>();
        assert_eq!(
            TableStore::vector_partition_count(&ds, "embedding_idx", &segments)
                .await
                .unwrap(),
            2
        );
        assert!(
            TableStore::vector_partition_count(&ds, "missing_idx", &[])
                .await
                .is_err(),
            "a failed statistics read must not fold the index with one partition"
        );
        // A segment that covers no fragment holds no rows and has no
        // statistics; an index of only such segments is rebuilt as the
        // engine builds a new one.
        let mut emptied = indices[0].clone();
        emptied.fragment_bitmap.as_mut().unwrap().clear();
        assert_eq!(
            TableStore::vector_partition_count(&ds, "embedding_idx", &[&emptied])
                .await
                .unwrap(),
            ENGINE_VECTOR_PARTITIONS
        );
        assert_eq!(
            TableStore::vector_partition_count(&ds, "embedding_idx", &[&emptied, &indices[0]])
                .await
                .unwrap(),
            2,
            "a segment that covers rows keeps the index's count"
        );
    }

    #[tokio::test]
    async fn schema_retry_refuses_noninitial_or_nonempty_tables_without_mutation() {
        for case in ["nonempty", "advanced", "unstable", "wrong-format"] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().to_str().unwrap();
            let uri = format!("{root}/candidate");
            let store = TableStore::new(root, Arc::new(lance::session::Session::default()));
            let batch = batch_with_ids(if case == "nonempty" {
                &["retained"]
            } else {
                &[]
            });
            let desired = batch.schema();
            let params = WriteParams {
                enable_stable_row_ids: case != "unstable",
                data_storage_version: Some(if case == "wrong-format" {
                    LanceFileVersion::V2_1
                } else {
                    LanceFileVersion::V2_2
                }),
                auto_cleanup: None,
                skip_auto_cleanup: true,
                ..Default::default()
            };
            let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], desired.clone());
            let mut dataset = Dataset::write(reader, &uri, Some(params)).await.unwrap();
            if case == "advanced" {
                dataset
                    .update_config([("retry-probe", Some("1"))])
                    .await
                    .unwrap();
            }
            let manifest_path = format!("/{}", dataset.manifest_location().path);
            let bytes = std::fs::read(&manifest_path).unwrap();
            let version = dataset.version().version;
            let error = store
                .validate_initial_empty_table(&dataset, &desired)
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("original empty version-one table"),
                "{case}: {error}"
            );
            assert_eq!(std::fs::read(&manifest_path).unwrap(), bytes, "{case}");
            let reopened = Dataset::open(&uri).await.unwrap();
            assert_eq!(reopened.version().version, version, "{case}");
            assert_eq!(
                reopened.count_rows(None).await.unwrap(),
                usize::from(case == "nonempty"),
                "{case}"
            );
        }
    }

    #[test]
    fn staging_witness_requires_complete_canonical_authority() {
        use lance::dataset::refs::BranchIdentifier;
        let head = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let identifier = BranchIdentifier {
            version_mapping: vec![(0, "1234567890abcdef1234567890abcdef".to_string())],
        };
        for identifier in [BranchIdentifier::main(), identifier.clone()] {
            for head in [None, Some(head)] {
                let witness = StagingWitness::new(&identifier, head).unwrap();
                let mut transaction =
                    Transaction::new(1, Operation::Append { fragments: vec![] }, None);
                witness.stamp(&mut transaction);
                assert_eq!(
                    StagingWitness::from_transaction(&transaction),
                    Some(witness)
                );
            }
        }
        let mut transaction = Transaction::new(1, Operation::Append { fragments: vec![] }, None);
        StagingWitness::new(&identifier, Some(head))
            .unwrap()
            .stamp(&mut transaction);
        let original = transaction
            .transaction_properties
            .as_deref()
            .unwrap()
            .clone();
        let malformed_identifiers = [
            "foreign".to_string(),
            "{\"version_mapping\":[],\"unknown\":true}".to_string(),
            "{\"version_mapping\":[[0,\"invalid\"]]}".to_string(),
            serde_json::to_string(&BranchIdentifier::missing_identifier_sentinel()).unwrap(),
        ];
        for (key, value) in [
            (STAGED_AGAINST_BRANCH_INCARNATION, None),
            (STAGED_AGAINST_GRAPH_HEAD, None),
            (STAGED_AGAINST_GRAPH_HEAD, Some("not-a-head".to_string())),
        ]
        .into_iter()
        .chain(
            malformed_identifiers
                .into_iter()
                .map(|value| (STAGED_AGAINST_BRANCH_INCARNATION, Some(value))),
        ) {
            let mut properties = original.clone();
            match value {
                Some(value) => {
                    properties.insert(key.to_string(), value);
                }
                None => {
                    properties.remove(key);
                }
            }
            transaction.transaction_properties = Some(Arc::new(properties));
            assert_eq!(
                StagingWitness::from_transaction(&transaction),
                None,
                "{key}"
            );
        }
    }

    #[tokio::test]
    async fn deleted_ids_spill_is_bounded_before_download_and_inline_decode() {
        use lance::dataset::builder::DatasetBuilder;
        use lance_io::object_store::ObjectStoreParams;
        use lance_io::utils::tracking_store::IOTracker;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let uri = format!("{root}/people.lance");
        let dataset = TableStore::write_dataset(&uri, batch_with_ids(&["seed"]))
            .await
            .unwrap();
        let store = TableStore::new(root, Arc::new(lance::session::Session::default()));
        let mut staged = store
            .stage_delete(&dataset, datafusion::prelude::lit(true))
            .await
            .unwrap()
            .unwrap();
        let ids = vec!["x".repeat(DELETED_IDS_INLINE_MAX_BYTES)];
        staged.record_deleted_ids(&dataset, &ids).await.unwrap();
        let Some(DeletedIdsRecord::Spilled(relative)) = deleted_ids_record(&staged.transaction)
        else {
            panic!("a record larger than the inline limit must spill");
        };
        let tracker = IOTracker::default();
        let tracked = DatasetBuilder::from_uri(&uri)
            .with_store_params(ObjectStoreParams {
                object_store_wrapper: Some(Arc::new(tracker.clone())),
                ..Default::default()
            })
            .load()
            .await
            .unwrap();
        tracker.incremental_stats();
        assert_eq!(
            load_deleted_ids(&tracked, &staged.transaction)
                .await
                .unwrap(),
            Some(ids)
        );
        assert!(tracker.incremental_stats().read_bytes > 0);

        let spill = dir.path().join("people.lance").join(&relative);
        std::fs::File::create(&spill)
            .unwrap()
            .set_len(DELETED_IDS_SPILL_MAX_BYTES + 1)
            .unwrap();
        assert!(
            load_deleted_ids(&tracked, &staged.transaction)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            tracker.incremental_stats().read_iops,
            1,
            "oversized spills stop after the size request"
        );

        let oversized = "x".repeat(usize::try_from(DELETED_IDS_SPILL_MAX_BYTES).unwrap());
        let mut inline = staged.transaction.clone();
        inline.transaction_properties = Some(Arc::new(HashMap::from([(
            DELETED_IDS_PROPERTY.to_string(),
            serde_json::to_string(&[&oversized]).unwrap(),
        )])));
        assert!(load_deleted_ids(&tracked, &inline).await.unwrap().is_none());
        let mut unrecorded = store
            .stage_delete(&dataset, datafusion::prelude::lit(true))
            .await
            .unwrap()
            .unwrap();
        unrecorded
            .record_deleted_ids(&dataset, &[oversized])
            .await
            .unwrap();
        assert!(deleted_ids_record(&unrecorded.transaction).is_none());
    }

    /// `FtsFilterDemand::from_filter` names the columns a typed filter reads
    /// through `contains_tokens`, at any nesting; a call whose first argument
    /// is not a plain column fails closed to every column.
    #[test]
    fn fts_filter_demand_names_contains_tokens_columns_and_fails_closed() {
        use datafusion::logical_expr::{Cast, expr::ScalarFunction};
        use datafusion::prelude::{col, lit};
        use lance_datafusion::udf::CONTAINS_TOKENS_UDF;

        let contains_tokens = |args: Vec<Expr>| {
            Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::new(CONTAINS_TOKENS_UDF.clone()),
                args,
            ))
        };
        let body = || HashSet::from(["body".to_string()]);

        let plain = FtsFilterDemand::from_filter(&contains_tokens(vec![col("body"), lit("x")]));
        assert!(!plain.all_columns);
        assert_eq!(plain.columns, body());

        let cast = FtsFilterDemand::from_filter(&contains_tokens(vec![
            Expr::Cast(Cast::new(Box::new(col("body")), DataType::Utf8)),
            lit("x"),
        ]));
        assert!(cast.all_columns, "a wrapped column fails closed");

        let swapped = FtsFilterDemand::from_filter(&contains_tokens(vec![lit("x"), col("body")]));
        assert!(
            swapped.all_columns,
            "a literal in column position fails closed"
        );

        let bare = FtsFilterDemand::from_filter(&contains_tokens(vec![]));
        assert!(bare.all_columns, "a call with no arguments fails closed");

        let nested = FtsFilterDemand::from_filter(
            &(!contains_tokens(vec![col("body"), lit("x")])).and(col("a").eq(lit(1))),
        );
        assert!(!nested.all_columns);
        assert_eq!(nested.columns, body(), "a call under NOT and AND is found");

        assert!(
            FtsFilterDemand::from_filter(&col("a").eq(lit(1))).is_empty(),
            "a filter without the call demands nothing"
        );
    }

    #[tokio::test]
    async fn ordered_scan_spills_under_explicit_memory_and_scratch_bounds() {
        const ROWS: usize = 20_000;
        const PAYLOAD_BYTES: usize = 8;

        let ids = (0..ROWS)
            .rev()
            // Keep the ordering key itself larger than the test pool. Lance
            // can late-materialize non-ordering payload columns below Take,
            // so a wide payload alone would not prove SortExec spilled.
            .map(|row| format!("{row:08}-{row:0248}"))
            .collect::<Vec<_>>();
        let payloads = (0..ROWS)
            .map(|_| "x".repeat(PAYLOAD_BYTES))
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(ids)) as ArrayRef,
                Arc::new(StringArray::from(payloads)) as ArrayRef,
            ],
        )
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let dataset = TableStore::write_dataset(
            directory.path().join("ordered.lance").to_str().unwrap(),
            batch,
        )
        .await
        .unwrap();

        let summary = Arc::new(std::sync::Mutex::new(None));
        let summary_for_callback = Arc::clone(&summary);
        let mut scanner = dataset.scan();
        scanner
            .order_by(Some(vec![ColumnOrdering::asc_nulls_last("id".to_string())]))
            .unwrap();
        scanner.batch_size(1_024);
        let mut stream = TableStore::execute_bounded_ordered_scan(
            scanner,
            LanceExecutionOptions {
                use_spilling: true,
                mem_pool_size: Some(2 * 1024 * 1024),
                max_temp_directory_size: Some(64 * 1024 * 1024),
                batch_size: Some(1_024),
                execution_stats_callback: Some(Arc::new(move |counts| {
                    *summary_for_callback.lock().unwrap() = Some(counts.clone());
                })),
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let mut previous = None::<String>;
        let mut observed = 0_usize;
        while let Some(batch) = stream.try_next().await.unwrap() {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for id in ids.iter().flatten() {
                if let Some(previous) = previous.as_deref() {
                    assert!(previous < id, "ordered scan returned {id} after {previous}");
                }
                previous = Some(id.to_string());
                observed += 1;
            }
        }
        drop(stream);
        assert_eq!(observed, ROWS);

        let summary = summary.lock().unwrap().clone().unwrap();
        for metric in ["spill_count", "spilled_bytes", "spilled_rows"] {
            assert!(
                summary.all_counts.get(metric).copied().unwrap_or_default() > 0,
                "ordered scan must report non-zero {metric}: {summary:?}"
            );
        }

        // A fresh per-operation context with an impossible scratch quota must
        // fail before a globally sorted row can be emitted, and the Lance
        // stream boundary must preserve the typed resource classification.
        let mut scanner = dataset.scan();
        scanner
            .order_by(Some(vec![ColumnOrdering::asc_nulls_last("id".to_string())]))
            .unwrap();
        scanner.batch_size(1_024);
        let mut exhausted = TableStore::execute_bounded_ordered_scan(
            scanner,
            LanceExecutionOptions {
                use_spilling: true,
                mem_pool_size: Some(2 * 1024 * 1024),
                max_temp_directory_size: Some(1),
                batch_size: Some(1_024),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut emitted_before_error = 0_usize;
        let error = loop {
            match exhausted.try_next().await {
                Ok(Some(batch)) => emitted_before_error += batch.num_rows(),
                Ok(None) => panic!("one-byte scratch quota unexpectedly completed the sort"),
                Err(error) => break TableStore::ordered_scan_error(error),
            }
        };
        assert_eq!(emitted_before_error, 0);
        assert!(
            matches!(
                &error,
                OmniError::ResourceLimitExceeded {
                    resource,
                    limit: 1,
                    actual: 2,
                } if resource == "ordered_scan_scratch_bytes"
            ),
            "unexpected scratch exhaustion classification: {error:?}"
        );

        let mut scanner = dataset.scan();
        scanner
            .order_by(Some(vec![ColumnOrdering::asc_nulls_last("id".to_string())]))
            .unwrap();
        let refusal = TableStore::execute_bounded_ordered_scan(
            scanner,
            LanceExecutionOptions {
                use_spilling: false,
                mem_pool_size: Some(1024 * 1024),
                max_temp_directory_size: Some(1024 * 1024),
                ..Default::default()
            },
        )
        .await;
        assert!(matches!(
            refusal,
            Err(OmniError::ResourceLimitExceeded {
                ref resource,
                limit: 0,
                actual: 1,
            }) if resource == "ordered_scan_spilling_disabled"
        ));
    }

    /// An indivisible decoded row over the hard cap must surface the byte
    /// count of the copied row, including its Arrow overhead. The input has
    /// two wide rows, so measuring their shared allocation would overreport.
    #[tokio::test]
    async fn ordered_scan_single_row_cap_reports_measured_bytes() {
        const WIDE_BYTES: usize = 3 * 1024 * 1024;
        // input_batch_limit = mem_pool / 4.
        const POOL_BYTES: u64 = 4 * 1024 * 1024;
        const CAP_BYTES: u64 = POOL_BYTES / 4;

        let ids: Vec<String> = (0..9).rev().map(|row| format!("row-{row}")).collect();
        let payloads: Vec<String> = (0..9)
            .map(|row| {
                if row == 3 || row == 6 {
                    "x".repeat(WIDE_BYTES)
                } else {
                    "tiny".to_string()
                }
            })
            .collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(ids)) as ArrayRef,
                Arc::new(StringArray::from(payloads)) as ArrayRef,
            ],
        )
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let dataset =
            TableStore::write_dataset(directory.path().join("wide.lance").to_str().unwrap(), batch)
                .await
                .unwrap();

        let mut scanner = dataset.scan();
        scanner
            .order_by(Some(vec![ColumnOrdering::asc_nulls_last("id".to_string())]))
            .unwrap();
        let mut stream = TableStore::execute_bounded_ordered_scan(
            scanner,
            LanceExecutionOptions {
                use_spilling: true,
                mem_pool_size: Some(POOL_BYTES),
                max_temp_directory_size: Some(64 * 1024 * 1024),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let error = loop {
            match stream.try_next().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("an over-cap indivisible row unexpectedly sorted"),
                Err(error) => break TableStore::ordered_scan_error(error),
            }
        };
        assert!(
            matches!(
                &error,
                OmniError::ResourceLimitExceeded {
                    resource,
                    limit: CAP_BYTES,
                    actual,
                } if resource == "ordered_scan_input_batch_bytes"
                    && (WIDE_BYTES as u64..POOL_BYTES).contains(actual)
            ),
            "hard-cap failure must carry the measured row bytes: {error:?}"
        );
    }

    fn logical_blob_batch(values: &[&str]) -> RecordBatch {
        let mut builder = BlobArrayBuilder::new(values.len());
        for value in values {
            builder.push_uri(*value).unwrap();
        }
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![lance::blob::blob_field("payload", false)])),
            vec![builder.finish().unwrap()],
        )
        .unwrap()
    }

    fn persisted_external_blob_batch(values: &[&str]) -> RecordBatch {
        let fields = lance::datatypes::BLOB_V2_DESC_FIELDS.clone();
        let descriptions = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(UInt8Array::from(vec![3; values.len()])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![0; values.len()])) as ArrayRef,
                Arc::new(UInt64Array::from(vec![0; values.len()])) as ArrayRef,
                Arc::new(UInt32Array::from(vec![0; values.len()])) as ArrayRef,
                Arc::new(StringArray::from(values.to_vec())) as ArrayRef,
            ],
            None,
        );
        let field = Field::new("payload", DataType::Struct(fields), false)
            .with_metadata(lance::datatypes::BLOB_V2_DESC_FIELD.metadata().clone());
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![Arc::new(descriptions)],
        )
        .unwrap()
    }

    #[test]
    fn logical_blob_uri_collection_preserves_multiplicity() {
        let batch = logical_blob_batch(&["s3://bucket/base/object", "s3://bucket/base/%6Fbject"]);
        assert_eq!(
            collect_external_blob_uris(&batch).unwrap(),
            vec![
                "s3://bucket/base/object".to_string(),
                "s3://bucket/base/%6Fbject".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn file_preflight_deduplicates_normalized_target_but_counts_cells() {
        let directory = tempfile::tempdir().unwrap();
        let object = directory.path().join("file");
        std::fs::write(&object, b"payload").unwrap();
        let base_uri = url::Url::from_directory_path(directory.path()).unwrap();
        let object_uri = url::Url::from_file_path(&object).unwrap().to_string();
        let equivalent_uri = format!(
            "{}%66ile",
            object_uri
                .strip_suffix("file")
                .expect("test file URI suffix")
        );
        let policy = ExternalBlobPolicy::allow(vec![
            crate::blob::ExternalBlobBase::new(
                base_uri.as_str(),
                crate::blob::ExternalBlobExecutionScope::EmbeddedOnly,
            )
            .unwrap(),
        ])
        .unwrap();
        // The graph root must lie outside every external base.
        let graph_root = tempfile::tempdir().unwrap();
        let store = TableStore::new(
            graph_root.path().to_string_lossy().as_ref(),
            crate::lance_access::LanceAccessContext::new().data_session(),
        )
        .with_external_blob_policy(policy)
        .unwrap();
        let uris = vec![object_uri, equivalent_uri];
        let preflight = store.preflight_external_blob_uris(&uris).await.unwrap();
        assert_eq!(preflight.materialized_payload_bytes(&uris).unwrap(), 14);
        let first = preflight.entry(&uris[0]).unwrap();
        let second = preflight.entry(&uris[1]).unwrap();
        assert!(Arc::ptr_eq(first, second));

        let refused = crate::instrumentation::with_external_payload_read_stalled(
            first.read_full_bounded(15, "csv_source_bytes", |size| {
                assert_eq!(size, 7);
                Err(OmniError::resource_limit("query_memory_bytes", 8, 14))
            }),
        );
        let error = futures::FutureExt::now_or_never(refused)
            .expect("admission must finish before the payload boundary")
            .unwrap_err();
        assert!(
            matches!(error, OmniError::ResourceLimitExceeded { ref resource, limit: 8, actual: 14 }
            if resource == "query_memory_bytes")
        );

        let captured = first
            .read_full_bounded(15, "csv_source_bytes", |_| Ok(()))
            .await
            .unwrap();
        assert_eq!(captured.bytes.as_ref(), b"payload");
        assert_eq!(captured.size, 7);
        assert!(
            captured.e_tag.is_some(),
            "file:// objects carry a validator"
        );

        let replacement = directory.path().join("replacement");
        std::fs::write(&replacement, b"payload changed").unwrap();
        std::fs::rename(&replacement, &object).unwrap();
        let error = first
            .read_full_bounded(15, "csv_source_bytes", |_| Ok(()))
            .await
            .unwrap_err();
        assert!(
            matches!(error, OmniError::ExternalBlobSource { ref reason, .. } if reason.contains("changed")),
            "a replacement after the probe refuses the read instead of serving another version: {error}"
        );

        let reprobed = store.preflight_external_blob_uris(&uris).await.unwrap();
        let captured = reprobed
            .entry(&uris[0])
            .unwrap()
            .read_full_bounded(15, "csv_source_bytes", |_| Ok(()))
            .await
            .unwrap();
        assert_eq!(captured.bytes.as_ref(), b"payload changed");

        std::fs::write(&replacement, b"payload changed!").unwrap();
        std::fs::rename(&replacement, &object).unwrap();
        let reprobed = store.preflight_external_blob_uris(&uris).await.unwrap();
        assert!(matches!(
            reprobed
                .entry(&uris[0])
                .unwrap()
                .read_full_bounded(15, "csv_source_bytes", |_| Ok(()))
                .await
                .unwrap_err(),
            OmniError::ResourceLimitExceeded { ref resource, limit: 15, actual: 16 }
                if resource == "csv_source_bytes"
        ));
    }

    #[test]
    fn external_blob_metadata_budget_accepts_exact_limit_and_refuses_one_more() {
        let mut budget = ExternalBlobMetadataBudget::default();
        budget.retain_bytes(KEYED_WRITE_MAX_BYTES).unwrap();
        let error = budget.retain_bytes(1).unwrap_err();
        assert!(matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: KEYED_WRITE_MAX_BYTES,
                actual,
            } if resource == EXTERNAL_BLOB_URI_METADATA_RESOURCE
                && actual == KEYED_WRITE_MAX_BYTES + 1
        ));
    }

    #[test]
    fn persisted_blob_selection_admits_exact_external_cells_and_refuses_one_over() {
        let batch = persisted_external_blob_batch(
            &(0..KEYED_WRITE_MAX_ROWS)
                .map(|_| "s3://bucket/base/object")
                .collect::<Vec<_>>(),
        );
        let mut selection = PersistedBlobSelection::default();
        selection.include_batch(&batch).unwrap();
        assert_eq!(selection.external_cell_count(), KEYED_WRITE_MAX_ROWS);

        let one_more = persisted_external_blob_batch(&["s3://bucket/base/object"]);
        let error = selection.include_batch(&one_more).unwrap_err();
        assert!(matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit,
                actual,
            } if resource == EXTERNAL_BLOB_REFERENCE_RESOURCE
                && limit == KEYED_WRITE_MAX_ROWS as u64
                && actual == KEYED_WRITE_MAX_ROWS as u64 + 1
        ));
    }

    #[test]
    fn persisted_blob_selection_uri_metadata_exact_and_plus_one_use_descriptor_batch() {
        let uri = "s3://bucket/base/object";
        let batch = persisted_external_blob_batch(&[uri]);
        let charge = retained_string_bytes(uri).unwrap();

        let mut exact = PersistedBlobSelection {
            retained_uri_metadata_bytes: KEYED_WRITE_MAX_BYTES - charge,
            ..PersistedBlobSelection::default()
        };
        exact.include_batch(&batch).unwrap();
        assert_eq!(
            exact.retained_uri_metadata_bytes, KEYED_WRITE_MAX_BYTES,
            "the final descriptor at the exact metadata ceiling must be admitted"
        );

        let mut plus_one = PersistedBlobSelection {
            retained_uri_metadata_bytes: KEYED_WRITE_MAX_BYTES - charge + 1,
            ..PersistedBlobSelection::default()
        };
        let error = plus_one.include_batch(&batch).unwrap_err();
        assert!(matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: KEYED_WRITE_MAX_BYTES,
                actual,
            } if resource == EXTERNAL_BLOB_URI_METADATA_RESOURCE
                && actual == KEYED_WRITE_MAX_BYTES + 1
        ));
        assert_eq!(
            plus_one.external_cell_count(),
            0,
            "metadata refusal must precede retaining the descriptor"
        );
    }

    #[tokio::test]
    async fn persisted_blob_selection_charges_exact_external_range_not_whole_object() {
        let directory = tempfile::tempdir().unwrap();
        let object = directory.path().join("large-sparse-object");
        std::fs::File::create(&object)
            .unwrap()
            .set_len(KEYED_WRITE_MAX_BYTES + 1)
            .unwrap();
        let base_uri = url::Url::from_directory_path(directory.path()).unwrap();
        let object_uri = url::Url::from_file_path(&object).unwrap().to_string();
        let policy = ExternalBlobPolicy::allow(vec![
            crate::blob::ExternalBlobBase::new(
                base_uri.as_str(),
                crate::blob::ExternalBlobExecutionScope::EmbeddedOnly,
            )
            .unwrap(),
        ])
        .unwrap();
        // The graph root must lie outside every external base.
        let graph_root = tempfile::tempdir().unwrap();
        let store = TableStore::new(
            graph_root.path().to_string_lossy().as_ref(),
            crate::lance_access::LanceAccessContext::new().data_session(),
        )
        .with_external_blob_policy(policy)
        .unwrap();
        let mut selection = PersistedBlobSelection::default();
        selection.add_managed_payload(7).unwrap();
        selection
            .push_external(object_uri, 1024, Some(2048))
            .unwrap();
        let preflight = store
            .preflight_persisted_blob_selection(&selection)
            .await
            .unwrap();
        assert_eq!(
            selection.materialized_payload_bytes(&preflight).unwrap(),
            2055,
            "a persisted range must not be charged as its whole backing object"
        );
    }
}

#[cfg(test)]
mod staged_tests;
