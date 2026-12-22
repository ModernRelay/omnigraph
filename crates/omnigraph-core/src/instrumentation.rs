//! Read and write cost instrumentation
//! (`docs/dev/test-ownership.md`, "Cost tests and benchmarks").
//!
//! Probes are task-local and scoped to one future. Without a probe, `record_*` calls
//! do nothing and wrappers and limits read as `None`. The CLI's `--stats` installs
//! manifest and table wrappers to count storage calls. The counters only observe.
//! Some test hooks can stall a read or lower a limit.
//!
//! - **Lance object store** ([`QueryIoProbes`]): a [`WrappingObjectStore`] on each
//!   dataset the future opens, so a test counts real `read_iops`.
//! - **`StorageAdapter`** ([`CountingStorageAdapter`]): a decorator that counts calls
//!   per method.
//! - **Branch merge and keyed writes** ([`MergeWriteProbes`]): route counters and
//!   completed timing intervals. The clock is not read when no probe is installed.
//!
//! `IOTracker`, the concrete counter, comes to the tests from the `lance-io`
//! dev-dependency. This module names only the trait `lance::io` re-exports, so it adds
//! no production dependency.
//!
//! Every dataset open also goes through this module ([`open_dataset`]).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::io::WrappingObjectStore;

use crate::error::{OmniError, Result};
pub use crate::logical_calls::{LogicalCallCounter, LogicalCallCounts};
use crate::storage::{ListDirBounds, StorageAdapter, StorageResult};

#[macro_export]
macro_rules! declare_engine_cargo_features {
    ($($feature:literal),+ $(,)?) => {
        /// Every Cargo feature declared by `omnigraph-engine`.
        ///
        /// Benchmark admission compares this list to the crate manifest its build
        /// script captured, so a feature missing here fails closed instead of giving
        /// two builds one benchmark identity.
        #[doc(hidden)]
        pub const fn declared_engine_cargo_features() -> &'static [&'static str] {
            &[$($feature),+]
        }

        /// Cargo features compiled into this `omnigraph-engine` artifact.
        ///
        /// A dependent crate cannot answer this itself: its `cfg(feature = ...)` does
        /// not see features that Cargo's workspace feature graph enables on
        /// `omnigraph-engine`.
        #[doc(hidden)]
        pub const fn enabled_engine_cargo_features() -> &'static [&'static str] {
            &[
                $(
                    #[cfg(feature = $feature)]
                    $feature,
                )+
            ]
        }
    };
}

/// The distinct Lance `ObjectStore`s behind the opens of one [`QueryIoProbes`] plane.
#[derive(Clone, Default)]
pub struct ProbedStores(Arc<Mutex<Vec<Arc<lance::io::ObjectStore>>>>);

impl ProbedStores {
    fn register(&self, store: Arc<lance::io::ObjectStore>) {
        let mut stores = self.0.lock().unwrap();
        if !stores.iter().any(|known| Arc::ptr_eq(known, &store)) {
            stores.push(store);
        }
    }

    pub fn stores(&self) -> Vec<Arc<lance::io::ObjectStore>> {
        self.0.lock().unwrap().clone()
    }
}

/// Per-query IO probes, installed with [`with_query_io_probes`].
///
/// A wrapper is attached to the datasets its plane opens, so a test reads `read_iops`
/// off its own `IOTracker` handle.
#[derive(Clone, Default)]
pub struct QueryIoProbes {
    pub manifest_wrapper: Option<Arc<dyn WrappingObjectStore>>,
    /// Attached to the opens and the creation of `__history`, which carry
    /// `manifest_wrapper` when this is absent.
    pub history_wrapper: Option<Arc<dyn WrappingObjectStore>>,
    /// Attached to the opens of per-table data.
    pub table_wrapper: Option<Arc<dyn WrappingObjectStore>>,
    /// Calls of the version probe. It runs on the coordinator's open handle, which no
    /// wrapper of this query sees.
    pub probe_count: Arc<AtomicU64>,
    /// Bytes spilled by bounded ordered plans, including the key-only sort.
    pub ordered_scan_spilled_bytes: Arc<AtomicU64>,
    /// Opens of a data table through [`open_dataset`]. The opens of `__manifest` and
    /// `__history` are excluded: the publisher opens `__manifest` on every write, so
    /// counting them would make the gate `data_open_count <= touched tables`
    /// unreachable. `forbidden_apis` refuses a direct dataset open outside the storage
    /// layer, so the count is complete for a keyed write.
    pub data_open_count: Arc<AtomicU64>,
    /// Opens of `__manifest` and `__history`, the complement of `data_open_count`.
    pub internal_open_count: Arc<AtomicU64>,
    /// Full `__manifest` row scans. The state scan and the lineage scan count
    /// separately, also when they share one handle.
    pub manifest_scan_count: Arc<AtomicU64>,
    /// Topology-index builds. A cached index that is reused does not count.
    pub graph_build_count: Arc<AtomicU64>,
    /// Switches from the indexed path to the CSR walk in the middle of a traversal.
    /// Both paths give the same rows, so only this shows that a switch happened.
    pub traversal_mid_switches: Arc<AtomicU64>,
    /// The path each Expand ran: the indexed scan, or the CSR walk, chosen up front or
    /// switched to. An Expand that switches counts once on each. A logic test pinned
    /// with `# traversal:` asserts that the other path's counter stayed zero: the pin
    /// is a task-local override, and equal rows cannot show that the executor ignored
    /// it.
    pub expand_indexed_runs: Arc<AtomicU64>,
    pub expand_csr_runs: Arc<AtomicU64>,
    /// Edge tables included in topology builds, summed over builds. A query that names
    /// one edge must build only that edge.
    pub graph_edges_built: Arc<AtomicU64>,
    /// IR filters lowered into a scan's DataFusion `filter_expr`, where Lance can probe
    /// a covering index. The rows are the same when a filter runs in memory instead, so
    /// a test of the pushdown needs this count.
    pub pushed_filter_exprs: Arc<AtomicU64>,
    /// Filters evaluated in memory, the complement of `pushed_filter_exprs`.
    pub in_memory_filters: Arc<AtomicU64>,
    /// Commits the change-feed poll walked into its first-parent chain. This CPU and
    /// allocation cost grows with the backlog even when the page is small, and the IO
    /// counters do not show it.
    pub feed_commits_visited: Arc<AtomicU64>,
    /// Transaction operations inspected by CDC candidate planning after
    /// pin verification. Wider intervals inspect none. Object-store probes
    /// count the physical reads, including those at open.
    pub candidate_transaction_reads: Arc<AtomicU64>,
    /// Manifest fragment entries compared or validated while deriving a CDC candidate
    /// plan: a CPU cost the IO counters do not show.
    pub candidate_fragment_metadata_steps: Arc<AtomicU64>,
    /// Candidate child rows pulled by the pruned emitter. A page of one change over
    /// rows that all changed should pull that row and one more, which shows that more
    /// follow.
    pub candidate_rows_examined: Arc<AtomicU64>,
    /// Change intervals with no adjacent-transaction proof, by route: live rows paired
    /// by stable row id (`change_lineage` on or verify), or the exact ordered merge of
    /// both versions. Read counts cannot tell a flat route from a small table.
    pub change_intervals_row_identity: Arc<AtomicU64>,
    pub change_intervals_exact_merge: Arc<AtomicU64>,
    /// Largest scanner target in rows and in bytes that a candidate emitter requested.
    /// Maxima, not sums: the parent and child streams use the same current-page target.
    pub candidate_scan_target_rows_peak: Arc<AtomicU64>,
    pub candidate_scan_target_bytes_peak: Arc<AtomicU64>,
    /// Complete logical change images materialized, each of which may read managed Blob
    /// payloads. The extra row pulled to see whether more follow must not count.
    pub change_images_materialized: Arc<AtomicU64>,
    /// Refreshes of the manifest projection, served by the incremental fold (which
    /// reads only the appended catalog fragments) or by the full O(history) scan.
    pub projection_incremental_refreshes: Arc<AtomicU64>,
    pub projection_full_refreshes: Arc<AtomicU64>,
    /// Times a mutation, a load or a Blob write prepared again after a
    /// `ReadSetChanged`. The caller sees only that the attempts ran out, so this is the
    /// one view of the attempts behind an acknowledged write.
    pub mutation_reprepares: Arc<AtomicU64>,
    /// Attempts carried over publications that changed no row (a compaction or an index
    /// build) by rebasing every staged table, instead of preparing again. An attempt
    /// whose carry Lance refused is not counted.
    pub writes_carried_over_row_preserving: Arc<AtomicU64>,
    /// The Lance `ObjectStore`s behind the opens that carried the wrapper of each
    /// plane. A store's own `io_tracker` also sees Lance's direct local reader and
    /// writer, which on `file://` never reach a `WrappingObjectStore`. Read it for
    /// counts that are complete on every backend.
    pub manifest_stores: ProbedStores,
    pub history_stores: ProbedStores,
    pub table_stores: ProbedStores,
    /// Rows returned by BM25-ranked scans, summed over scans. A wrong cap changes this
    /// count while every result still looks right.
    pub bm25_scan_rows: Arc<AtomicU64>,
    /// Rescans of a nearest scan that returned fewer than `k` rows under its probe cap,
    /// or rows out of order (the ladder in `execute_node_scan`). Every nearest scan
    /// counts, the arms of an RRF included.
    pub ann_rescans: Arc<AtomicU64>,
    /// The `ann_rescans` that reran as Lance's flat exact kNN (`use_index(false)`)
    /// because the IVF scan held rows at `_distance = +inf`. Lance returns a
    /// prefilter-admitted row that its probes did not reach without a distance, so the
    /// batches were out of `nearest` order. A scan that ran flat from the start is not
    /// a rescan.
    pub ann_flat_rescans: Arc<AtomicU64>,
    /// Maximum probe budget the most recent nearest scan asked for. Zero means no
    /// maximum. Lance applies the value per index delta, so the partitions read may be
    /// a multiple.
    pub ann_max_nprobes: Arc<AtomicU64>,
    /// Rows the most recent nearest scan returned.
    pub ann_scan_rows: Arc<AtomicU64>,
    /// `partitions_searched` of the most recent nearest scan, summed over index deltas.
    /// A scan without partition counters (a flat scan) leaves it as it was.
    pub ann_partitions_searched: Arc<AtomicU64>,
    /// `partitions_ranked` of the same scan, summed the same way.
    pub ann_partitions_ranked: Arc<AtomicU64>,
    /// `partitions_searched` of every nearest scan in scope order, one entry per rung
    /// of every ladder, the arms of an RRF included.
    pub ann_rung_partitions_searched: Arc<Mutex<Vec<u64>>>,
    /// Capped nearest scans that ended short of `k` without usable partition counters
    /// from Lance, each of which rescans uncapped. A flat scan has neither counter and
    /// does not count.
    pub ann_summary_missing: Arc<AtomicU64>,
    /// Reruns of a query with a larger `k` after a full nearest scan was cut short of
    /// `limit` by a later operator. The exact pass counts here too.
    pub ann_overfetches: Arc<AtomicU64>,
    /// Exact passes of that loop: the scan at the largest `k` was still full and the
    /// answer still short, so the query ran flat over every live row of the type. It
    /// does not say whether the pass filled `limit`.
    pub ann_exact_passes: Arc<AtomicU64>,
    /// Verdicts of `rrf_prefilter_gate`, one per RRF execution in scope order. Its two
    /// plans give the same answer, so no result shows a gate that always falls back.
    pub rrf_gate_verdicts: Arc<Mutex<Vec<RrfGateVerdict>>>,
    /// Verdicts of `nearest_prefilter_gate` in scope order, one per ranked scan outside
    /// an RRF whose plan declares a prefilter. On a fixture with one index partition
    /// both plans return the same rows, so no result shows a gate that always falls
    /// back.
    pub ann_prefilter_verdicts: Arc<Mutex<Vec<RrfGateVerdict>>>,
    /// The projection each NodeScan handed to `Scanner::project`, in scope order.
    /// `None` means every column; a list includes `_distance` or `_score` on a search
    /// scan.
    pub node_scan_projections: Arc<Mutex<Vec<Option<Vec<String>>>>>,
    /// Accepted catalogs compiled. A `ReadCaches::accepted_catalog` miss that can reuse
    /// the previous entry's catalog does not count.
    pub catalog_builds: Arc<AtomicU64>,
    /// Misses of `ReadCaches::compiled_queries`.
    pub query_compiles: Arc<AtomicU64>,
    /// Derivations of a pinned table's planning facts (index facts, fragment count,
    /// stored bytes, column sizes): the misses of `TableHandleCache::derived`.
    pub table_fact_derivations: Arc<AtomicU64>,
    /// Lance scan plans built for graph-table reads. A scan that reuses a plan built
    /// earlier in the same query does not count.
    pub scan_plans_built: Arc<AtomicU64>,
    /// Full-text validations entered. Only a scan with a full-text query, a SQL-string
    /// filter or a `contains_tokens` demand in a typed filter enters one.
    pub fts_validations: Arc<AtomicU64>,
}

/// The two candidate plans of a prefilter gate. For an RRF they give the same answer
/// (`rrf_prefilter_gate` states the conditions), so the choice decides only cost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RrfGatePlan {
    /// Rank only the eligible ids of the traversal.
    Prefilter,
    /// Rank the whole corpus, and let the traversal filter after.
    Postfilter,
}

/// Why a gate ran the postfilter plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RrfGateFallback {
    /// The eligible set is too large, by ratio or by absolute count.
    Threshold,
    /// The plan admits no prefilter for this query shape.
    Shape,
    /// The full-text index of the ranked table does not cover every fragment. Uncovered
    /// fragments are scored depending on the filter, so a prefilter could change BM25
    /// scores. A correctness fence: forcing the prefilter does not override it.
    Coverage,
    /// The graph index could not be built or is misaligned. A query must not fail
    /// because an optimization could not start.
    BuildErr,
    /// The eligible set is empty.
    EmptyEligible,
    /// The setting `rrf_plan = force_postfilter`.
    Forced,
}

/// One decision of a prefilter gate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RrfGateVerdict {
    pub plan: RrfGatePlan,
    pub fallback: Option<RrfGateFallback>,
    /// A setting forced the plan, so the threshold was not consulted. A forced
    /// prefilter can still fall back at a correctness fence: `plan` is then
    /// `Postfilter` and this stays `true`.
    pub forced: bool,
    /// Eligible ids counted from the adjacency. `None` when the gate fell back before
    /// counting.
    pub eligible: Option<u64>,
    /// The `entity_count` of the ranked node type in the manifest. `None` when the gate
    /// fell back before reading it.
    pub corpus: Option<u64>,
}

tokio::task_local! {
    static QUERY_IO_PROBES: QueryIoProbes;
}

pub async fn with_query_io_probes<F>(probes: QueryIoProbes, fut: F) -> F::Output
where
    F: std::future::Future,
{
    QUERY_IO_PROBES.scope(probes, fut).await
}

/// The probes of this task, for work that moves to a blocking task. Tokio does not
/// inherit task locals, so that task reinstalls them with [`with_query_io_probes`].
pub fn capture_query_io_probes() -> Option<QueryIoProbes> {
    QUERY_IO_PROBES.try_with(Clone::clone).ok()
}

fn current<R>(f: impl FnOnce(&QueryIoProbes) -> R) -> Option<R> {
    QUERY_IO_PROBES.try_with(f).ok()
}

tokio::task_local! {
    static QUERY_MEMORY_LIMIT: u64;
}

/// Run `fut` with the memory pool of every engine v2 read capped at `bytes`.
pub async fn with_query_memory_limit<F>(bytes: u64, fut: F) -> F::Output
where
    F: std::future::Future,
{
    QUERY_MEMORY_LIMIT.scope(bytes, fut).await
}

pub fn query_memory_limit() -> Option<u64> {
    QUERY_MEMORY_LIMIT.try_with(|bytes| *bytes).ok()
}

tokio::task_local! {
    static CSV_SLICE_BYTES: usize;
}

/// Run `fut` with every `load csv` source it parses cut into slices of `bytes` instead
/// of the planner's partition size.
pub async fn with_csv_slice_bytes<F>(bytes: usize, fut: F) -> F::Output
where
    F: std::future::Future,
{
    CSV_SLICE_BYTES.scope(bytes, fut).await
}

pub fn csv_slice_bytes() -> Option<usize> {
    CSV_SLICE_BYTES.try_with(|bytes| *bytes).ok()
}

tokio::task_local! {
    static OVERWRITE_CHUNK_ROWS: usize;
}

/// Run `fut` with every `load csv` overwrite chunk holding `rows` rows before its Lance
/// writer takes it, instead of Lance's file target (1 Mi rows).
pub async fn with_overwrite_chunk_rows<F>(rows: usize, fut: F) -> F::Output
where
    F: std::future::Future,
{
    OVERWRITE_CHUNK_ROWS.scope(rows, fut).await
}

pub fn overwrite_chunk_rows() -> Option<usize> {
    OVERWRITE_CHUNK_ROWS.try_with(|rows| *rows).ok()
}

/// Reservations and execution metrics of the engine v2 reads in a scope. Holding a pool
/// here does not hold its reservations.
#[derive(Clone, Debug, Default)]
pub struct QueryMemoryProbes {
    pools: Arc<Mutex<Vec<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>>>,
    metrics: Arc<Mutex<Vec<QueryExecutionMetrics>>>,
    ladder_reports: Arc<Mutex<Vec<QueryLadderReport>>>,
    blocking_started: Arc<AtomicU64>,
    active_blocking: Arc<AtomicU64>,
    refusals: Arc<Mutex<Vec<String>>>,
    pause: Arc<Mutex<Option<Arc<QueryBlockingPause>>>>,
}

/// Metrics of one DataFusion node, captured before its plan is dropped.
#[derive(Clone, Debug)]
pub struct QueryExecutionMetrics {
    pub operator: String,
    pub spill_count: usize,
    pub spilled_rows: usize,
    pub spilled_bytes: usize,
    pub output_rows: usize,
    pub values: std::collections::BTreeMap<String, usize>,
}

impl QueryMemoryProbes {
    pub fn reserved_bytes(&self) -> usize {
        self.pools
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|pool| pool.reserved())
            .sum()
    }

    pub fn pools_created(&self) -> usize {
        self.pools
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    pub fn blocking_started(&self) -> u64 {
        self.blocking_started.load(Ordering::SeqCst)
    }

    pub fn active_blocking_work(&self) -> u64 {
        self.active_blocking.load(Ordering::SeqCst)
    }

    pub fn refusals(&self) -> Vec<String> {
        self.refusals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn record_refusal(&self, name: &str) {
        self.refusals
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(name.to_string());
    }

    /// Pause a blocking body at its first checkpoint. The wait is bounded, so a body
    /// that wrongly runs inline cannot hang the test runtime.
    #[doc(hidden)]
    pub fn pause_blocking_work(&self) -> QueryBlockingPauseGuard {
        let pause = Arc::new(QueryBlockingPause::default());
        *self
            .pause
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(&pause));
        QueryBlockingPauseGuard(pause)
    }

    pub fn ladder_reports(&self) -> Vec<QueryLadderReport> {
        self.ladder_reports
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn execution_metrics(&self) -> Vec<QueryExecutionMetrics> {
        self.metrics
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

tokio::task_local! {
    static QUERY_MEMORY_PROBES: QueryMemoryProbes;
}

pub async fn with_query_memory_probes<F>(probes: QueryMemoryProbes, fut: F) -> F::Output
where
    F: std::future::Future,
{
    QUERY_MEMORY_PROBES.scope(probes, fut).await
}

/// One checkpoint pause. The first body to reach it claims it, marks it waiting and
/// only then marks it entered, so a test that has seen `entered()` also sees
/// `is_paused()` until it releases the pause.
#[derive(Debug, Default)]
struct QueryBlockingPause {
    released: Mutex<bool>,
    wake: std::sync::Condvar,
    claimed: AtomicBool,
    entered: AtomicBool,
    waiting: AtomicBool,
}

/// Releases the pause on drop, so an assertion that unwinds does not leave it held.
#[doc(hidden)]
pub struct QueryBlockingPauseGuard(Arc<QueryBlockingPause>);

impl QueryBlockingPauseGuard {
    pub fn entered(&self) -> bool {
        self.0.entered.load(Ordering::SeqCst)
    }

    pub fn is_paused(&self) -> bool {
        self.0.waiting.load(Ordering::SeqCst)
    }

    pub fn release(&self) {
        *self
            .0
            .released
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = true;
        self.0.wake.notify_all();
    }
}

impl Drop for QueryBlockingPauseGuard {
    fn drop(&mut self) {
        self.release();
    }
}

pub fn current_query_memory_probes() -> Option<QueryMemoryProbes> {
    QUERY_MEMORY_PROBES.try_with(Clone::clone).ok()
}

/// What the query-level nearest overfetch decides on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryLadderReport {
    pub rows: usize,
    pub k: usize,
    pub maximum_nprobes: Option<usize>,
    pub exhausted: bool,
    pub dataset_rows: u64,
}

pub fn record_query_ladder_report(report: QueryLadderReport) {
    let _ = QUERY_MEMORY_PROBES.try_with(|probes| {
        probes
            .ladder_reports
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(report);
    });
}

pub fn record_query_memory_pool(pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>) {
    let _ = QUERY_MEMORY_PROBES.try_with(|probes| {
        probes
            .pools
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Arc::clone(pool));
    });
}

fn query_operator_metrics(
    node: &dyn datafusion::physical_plan::ExecutionPlan,
) -> Option<QueryExecutionMetrics> {
    node.metrics().map(|metrics| QueryExecutionMetrics {
        operator: node.name().to_string(),
        spill_count: metrics.spill_count().unwrap_or(0),
        spilled_rows: metrics.spilled_rows().unwrap_or(0),
        spilled_bytes: metrics.spilled_bytes().unwrap_or(0),
        output_rows: metrics.output_rows().unwrap_or(0),
        values: metrics
            .iter()
            .fold(std::collections::BTreeMap::new(), |mut values, metric| {
                *values.entry(metric.value().name().to_string()).or_default() +=
                    metric.value().as_usize();
                values
            }),
    })
}

pub fn record_query_execution_metrics(root: &Arc<dyn datafusion::physical_plan::ExecutionPlan>) {
    let _ = QUERY_MEMORY_PROBES.try_with(|probes| {
        fn visit(
            node: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
            visited: &mut std::collections::HashSet<*const ()>,
            out: &mut Vec<QueryExecutionMetrics>,
        ) {
            if !visited.insert(Arc::as_ptr(node).cast::<()>()) {
                return;
            }
            out.extend(query_operator_metrics(node.as_ref()));
            for child in node.children() {
                visit(child, visited, out);
            }
        }
        visit(
            root,
            &mut std::collections::HashSet::new(),
            &mut probes
                .metrics
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
    });
}

/// Created on the query's task and moved into its blocking closure, because
/// `spawn_blocking` does not inherit task locals.
pub struct QueryBlockingWorkGuard {
    probes: Option<QueryMemoryProbes>,
    started: bool,
}

pub fn query_blocking_work_guard() -> QueryBlockingWorkGuard {
    QueryBlockingWorkGuard {
        probes: QUERY_MEMORY_PROBES.try_with(Clone::clone).ok(),
        started: false,
    }
}

impl QueryBlockingWorkGuard {
    pub fn checkpoint(&self) {
        let Some(probes) = &self.probes else { return };
        let Some(pause) = probes
            .pause
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        else {
            return;
        };
        if pause.claimed.swap(true, Ordering::SeqCst) {
            return;
        }
        pause.waiting.store(true, Ordering::SeqCst);
        pause.entered.store(true, Ordering::SeqCst);
        let released = pause
            .released
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(
            pause
                .wake
                .wait_timeout_while(released, std::time::Duration::from_secs(5), |released| {
                    !*released
                })
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        pause.waiting.store(false, Ordering::SeqCst);
    }

    pub fn started(&mut self) {
        if !self.started {
            self.started = true;
            if let Some(probes) = &self.probes {
                probes.active_blocking.fetch_add(1, Ordering::SeqCst);
                probes.blocking_started.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
}

impl Drop for QueryBlockingWorkGuard {
    fn drop(&mut self) {
        if self.started {
            if let Some(probes) = &self.probes {
                probes.active_blocking.fetch_sub(1, Ordering::SeqCst);
            }
        }
    }
}

#[cfg(debug_assertions)]
tokio::task_local! {
    static RRF_GATE_SUBSET_DROP: Option<String>;
}

/// Red control: drop `id` from the eligible set of `rrf_prefilter_gate` within `fut`,
/// which breaks the gate's rule that the set holds every survivor. The differential
/// oracle uses it to prove it can fail: with one survivor dropped, the two forced plans
/// must answer differently. It corrupts answers, so it must not exist in a release
/// binary.
#[cfg(debug_assertions)]
pub async fn with_rrf_gate_subset_drop<F>(id: String, fut: F) -> F::Output
where
    F: std::future::Future,
{
    RRF_GATE_SUBSET_DROP.scope(Some(id), fut).await
}

#[cfg(debug_assertions)]
pub fn rrf_gate_subset_drop() -> Option<String> {
    RRF_GATE_SUBSET_DROP.try_with(|m| m.clone()).ok().flatten()
}

tokio::task_local! {
    static STAGE_WRITE_PROBES: StageWriteProbes;
}

tokio::task_local! {
    static INDEX_BUILD_PROBES: IndexBuildProbes;
    static OPTIMIZE_STEP_PROBES: OptimizeStepProbes;
}

tokio::task_local! {
    static EXTERNAL_PAYLOAD_READ_STALL: ();
}

/// Run `fut` with every external object payload read parked forever at its request
/// site, so a test can prove that a deadline around the read fires and nothing after it
/// runs.
pub async fn with_external_payload_read_stalled<F>(fut: F) -> F::Output
where
    F: std::future::Future,
{
    EXTERNAL_PAYLOAD_READ_STALL.scope((), fut).await
}

tokio::task_local! {
    static EXTERNAL_PAYLOAD_READ_HOLD: ExternalPayloadReadHold;
}

/// A rendezvous at the request site of an external object payload read. The read
/// reports that it reached the site and waits for [`Self::release`], so a test can
/// change the object between its metadata probe and its payload read.
#[derive(Clone, Default)]
pub struct ExternalPayloadReadHold {
    state: Arc<ExternalPayloadReadHoldState>,
}

#[derive(Default)]
struct ExternalPayloadReadHoldState {
    reached: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl ExternalPayloadReadHold {
    pub async fn reached(&self) {
        self.state.reached.notified().await;
    }

    pub fn release(&self) {
        self.state.release.notify_one();
    }

    async fn park(&self) {
        self.state.reached.notify_one();
        self.state.release.notified().await;
    }
}

pub async fn with_external_payload_read_held<F>(hold: ExternalPayloadReadHold, fut: F) -> F::Output
where
    F: std::future::Future,
{
    EXTERNAL_PAYLOAD_READ_HOLD.scope(hold, fut).await
}

/// Called at the request site of an external object payload read. The stall and the
/// hold act here.
pub async fn external_payload_read_stall() {
    if EXTERNAL_PAYLOAD_READ_STALL.try_with(|_| ()).is_ok() {
        std::future::pending::<()>().await;
    }
    if let Ok(hold) = EXTERNAL_PAYLOAD_READ_HOLD.try_with(Clone::clone) {
        hold.park().await;
    }
}

/// The task-local seams an external object payload read answers to. A load plan reads
/// its sources on blocking workers under tasks that DataFusion spawns, and none of them
/// inherits a task local. So the statement's task captures the seams and the worker
/// reinstalls them with [`with_external_read_seams`].
#[derive(Clone, Default)]
pub struct ExternalReadSeams {
    stalled: bool,
    hold: Option<ExternalPayloadReadHold>,
    probes: Option<MergeWriteProbes>,
}

impl std::fmt::Debug for ExternalReadSeams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExternalReadSeams")
            .field("stalled", &self.stalled)
            .field("hold", &self.hold.is_some())
            .field("probes", &self.probes.is_some())
            .finish()
    }
}

pub fn capture_external_read_seams() -> ExternalReadSeams {
    ExternalReadSeams {
        stalled: EXTERNAL_PAYLOAD_READ_STALL.try_with(|_| ()).is_ok(),
        hold: EXTERNAL_PAYLOAD_READ_HOLD.try_with(Clone::clone).ok(),
        probes: MERGE_WRITE_PROBES.try_with(Clone::clone).ok(),
    }
}

pub async fn with_external_read_seams<F>(seams: ExternalReadSeams, fut: F) -> F::Output
where
    F: std::future::Future,
{
    let ExternalReadSeams {
        stalled,
        hold,
        probes,
    } = seams;
    let probed = async move {
        match probes {
            Some(probes) => MERGE_WRITE_PROBES.scope(probes, fut).await,
            None => fut.await,
        }
    };
    let held = async move {
        match hold {
            Some(hold) => EXTERNAL_PAYLOAD_READ_HOLD.scope(hold, probed).await,
            None => probed.await,
        }
    };
    if stalled {
        EXTERNAL_PAYLOAD_READ_STALL.scope((), held).await
    } else {
        held.await
    }
}

/// Counts the table-staging calls that are inside storage at once.
///
/// The first `release_after` calls wait until that many have entered, and later ones
/// pass straight through. So a loss of concurrency times out, instead of passing
/// because the results are equal.
#[derive(Clone)]
pub struct StageWriteProbes {
    state: Arc<StageWriteProbeState>,
}

struct StageWriteProbeState {
    active: AtomicU64,
    entered: AtomicU64,
    peak: AtomicU64,
    release_after: u64,
    rendezvous: tokio::sync::Barrier,
}

impl StageWriteProbes {
    pub fn rendezvous(release_after: usize) -> Self {
        assert!(release_after > 0, "stage-write rendezvous must be non-zero");
        Self {
            state: Arc::new(StageWriteProbeState {
                active: AtomicU64::new(0),
                entered: AtomicU64::new(0),
                peak: AtomicU64::new(0),
                release_after: release_after as u64,
                rendezvous: tokio::sync::Barrier::new(release_after),
            }),
        }
    }

    /// Calls that entered the probe.
    pub fn entered(&self) -> u64 {
        self.state.entered.load(Ordering::Relaxed)
    }

    /// Most calls inside the probe at once.
    pub fn peak_in_flight(&self) -> u64 {
        self.state.peak.load(Ordering::Relaxed)
    }
}

pub struct StageWriteProbeGuard {
    state: Arc<StageWriteProbeState>,
}

impl Drop for StageWriteProbeGuard {
    fn drop(&mut self) {
        self.state.active.fetch_sub(1, Ordering::Relaxed);
    }
}

pub async fn with_stage_write_probes<F>(probes: StageWriteProbes, fut: F) -> F::Output
where
    F: std::future::Future,
{
    STAGE_WRITE_PROBES.scope(probes, fut).await
}

pub async fn enter_stage_write_probe() -> Option<StageWriteProbeGuard> {
    let state = STAGE_WRITE_PROBES
        .try_with(|probes| probes.state.clone())
        .ok()?;
    Some(enter_probe(state).await)
}

/// The same probe around each BTREE index build of one index pass (#1385). Full-text
/// and vector builds run alone and are not counted.
#[derive(Clone)]
pub struct IndexBuildProbes(StageWriteProbes);

impl IndexBuildProbes {
    pub fn rendezvous(release_after: usize) -> Self {
        Self(StageWriteProbes::rendezvous(release_after))
    }

    pub fn entered(&self) -> u64 {
        self.0.entered()
    }

    pub fn peak_in_flight(&self) -> u64 {
        self.0.peak_in_flight()
    }
}

pub async fn with_index_build_probes<F>(probes: IndexBuildProbes, fut: F) -> F::Output
where
    F: std::future::Future,
{
    INDEX_BUILD_PROBES.scope(probes, fut).await
}

pub async fn enter_index_build_probe() -> Option<StageWriteProbeGuard> {
    let state = INDEX_BUILD_PROBES
        .try_with(|probes| probes.0.state.clone())
        .ok()?;
    Some(enter_probe(state).await)
}

async fn enter_probe(state: Arc<StageWriteProbeState>) -> StageWriteProbeGuard {
    let prior = state.entered.fetch_add(1, Ordering::Relaxed);
    // Only the first group waits, so a call count that is not a multiple of the group
    // never leaves a last call parked.
    let in_first_group = prior < state.release_after;
    if in_first_group {
        state.rendezvous.wait().await;
    }
    let active = state.active.fetch_add(1, Ordering::Relaxed) + 1;
    state.peak.fetch_max(active, Ordering::Relaxed);
    let guard = StageWriteProbeGuard { state };
    // Meet again before any work. The last call to arrive is not parked above, and on a
    // busy host it can finish, and leave the count, before the others are counted.
    if in_first_group {
        guard.state.rendezvous.wait().await;
    }
    guard
}

/// The same probe around each step that holds permits of a `MaintenanceBudget` (#1384,
/// #1385): a compaction task or one index build, across every table of the run.
#[derive(Clone)]
pub struct OptimizeStepProbes(StageWriteProbes);

impl OptimizeStepProbes {
    pub fn rendezvous(release_after: usize) -> Self {
        Self(StageWriteProbes::rendezvous(release_after))
    }

    pub fn entered(&self) -> u64 {
        self.0.entered()
    }

    pub fn peak_in_flight(&self) -> u64 {
        self.0.peak_in_flight()
    }
}

pub async fn with_optimize_step_probes<F>(probes: OptimizeStepProbes, fut: F) -> F::Output
where
    F: std::future::Future,
{
    OPTIMIZE_STEP_PROBES.scope(probes, fut).await
}

pub async fn enter_optimize_step_probe() -> Option<StageWriteProbeGuard> {
    let state = OPTIMIZE_STEP_PROBES
        .try_with(|probes| probes.0.state.clone())
        .ok()?;
    Some(enter_probe(state).await)
}

pub fn manifest_wrapper() -> Option<Arc<dyn WrappingObjectStore>> {
    current(|p| p.manifest_wrapper.clone()).flatten()
}

pub fn history_wrapper() -> Option<Arc<dyn WrappingObjectStore>> {
    current(|p| {
        p.history_wrapper
            .clone()
            .or_else(|| p.manifest_wrapper.clone())
    })
    .flatten()
}

pub fn table_wrapper() -> Option<Arc<dyn WrappingObjectStore>> {
    current(|p| p.table_wrapper.clone()).flatten()
}

pub fn record_probe() {
    let _ = current(|p| p.probe_count.fetch_add(1, Ordering::Relaxed));
}

/// Tables whose opens are metadata opens, not data opens. Keep in sync with
/// `omnigraph-catalog/src/layout.rs`.
const INTERNAL_TABLE_DIRS: [&str; 2] = [crate::branch_base::MANIFEST_DIR, "__history"];

fn open_is_internal(uri: &str) -> bool {
    let trimmed = uri.trim_end_matches('/');
    let last = trimmed.rsplit('/').next().unwrap_or(trimmed);
    INTERNAL_TABLE_DIRS.contains(&last)
}

pub fn record_open(uri: &str) {
    let _ = current(|p| {
        if open_is_internal(uri) {
            p.internal_open_count.fetch_add(1, Ordering::Relaxed);
        } else {
            p.data_open_count.fetch_add(1, Ordering::Relaxed);
        }
    });
}

pub fn record_manifest_scan() {
    let _ = current(|p| {
        p.manifest_scan_count.fetch_add(1, Ordering::Relaxed);
    });
}

/// Register `store` under the plane whose wrapper the open carried.
pub fn record_probed_store(
    wrapper: &Arc<dyn WrappingObjectStore>,
    store: Arc<lance::io::ObjectStore>,
) {
    let _ = current(|p| {
        let carried = |plane: &Option<Arc<dyn WrappingObjectStore>>| {
            plane.as_ref().is_some_and(|w| Arc::ptr_eq(w, wrapper))
        };
        if carried(&p.manifest_wrapper) {
            p.manifest_stores.register(store.clone());
        }
        if carried(&p.history_wrapper) {
            p.history_stores.register(store.clone());
        }
        if carried(&p.table_wrapper) {
            p.table_stores.register(store);
        }
    });
}

pub fn record_mutation_reprepare() {
    let _ = current(|p| {
        p.mutation_reprepares.fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_write_carried_over_row_preserving() {
    let _ = current(|p| {
        p.writes_carried_over_row_preserving
            .fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_projection_incremental_refresh() {
    let _ = current(|p| {
        p.projection_incremental_refreshes
            .fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_projection_full_refresh() {
    let _ = current(|p| {
        p.projection_full_refreshes.fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_graph_build(edges: usize) {
    let _ = current(|p| {
        p.graph_build_count.fetch_add(1, Ordering::Relaxed);
        p.graph_edges_built
            .fetch_add(edges as u64, Ordering::Relaxed);
    });
}

pub fn record_traversal_mid_switch() {
    let _ = current(|p| p.traversal_mid_switches.fetch_add(1, Ordering::Relaxed));
}

pub fn record_expand_path(indexed: bool) {
    let _ = current(|p| {
        let counter = if indexed {
            &p.expand_indexed_runs
        } else {
            &p.expand_csr_runs
        };
        counter.fetch_add(1, Ordering::Relaxed)
    });
}

pub fn record_pushed_filter_exprs(n: u64) {
    if n > 0 {
        let _ = current(|p| p.pushed_filter_exprs.fetch_add(n, Ordering::Relaxed));
    }
}

pub fn record_in_memory_filter() {
    let _ = current(|p| p.in_memory_filters.fetch_add(1, Ordering::Relaxed));
}

pub fn record_bm25_scan_rows(rows: u64) {
    let _ = current(|p| p.bm25_scan_rows.fetch_add(rows, Ordering::Relaxed));
}

pub fn record_ann_probe_budget(maximum: Option<usize>) {
    let _ = current(|p| {
        p.ann_max_nprobes
            .store(maximum.unwrap_or_default() as u64, Ordering::Relaxed);
    });
}

pub fn record_ann_rescan() {
    let _ = current(|p| p.ann_rescans.fetch_add(1, Ordering::Relaxed));
}

/// Call it beside [`record_ann_rescan`], not instead of it.
pub fn record_ann_flat_rescan() {
    let _ = current(|p| p.ann_flat_rescans.fetch_add(1, Ordering::Relaxed));
}

pub fn record_ann_scan_rows(rows: u64) {
    let _ = current(|p| p.ann_scan_rows.store(rows, Ordering::Relaxed));
}

pub fn record_ann_partition_counters(searched: u64, ranked: u64) {
    let _ = current(|p| {
        p.ann_partitions_searched.store(searched, Ordering::Relaxed);
        p.ann_partitions_ranked.store(ranked, Ordering::Relaxed);
        p.ann_rung_partitions_searched
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(searched);
    });
}

pub fn record_ann_summary_missing() {
    let _ = current(|p| p.ann_summary_missing.fetch_add(1, Ordering::Relaxed));
}

pub fn record_ann_overfetch() {
    let _ = current(|p| p.ann_overfetches.fetch_add(1, Ordering::Relaxed));
}

pub fn record_ann_exact_pass() {
    let _ = current(|p| p.ann_exact_passes.fetch_add(1, Ordering::Relaxed));
}

pub fn record_rrf_gate_verdict(verdict: RrfGateVerdict) {
    let _ = current(|p| {
        // Push through a poisoned lock: a verdict dropped after an unrelated panic
        // would fail a test's count and hide the cause.
        p.rrf_gate_verdicts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(verdict);
    });
}

pub fn record_node_scan_projection(projection: Option<&[&str]>) {
    let _ = current(|p| {
        p.node_scan_projections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(projection.map(|columns| columns.iter().map(|c| c.to_string()).collect()));
    });
}

pub fn record_ann_prefilter_verdict(verdict: RrfGateVerdict) {
    let _ = current(|p| {
        p.ann_prefilter_verdicts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(verdict);
    });
}

pub fn record_catalog_build() {
    let _ = current(|p| p.catalog_builds.fetch_add(1, Ordering::Relaxed));
}

pub fn record_query_compile() {
    let _ = current(|p| p.query_compiles.fetch_add(1, Ordering::Relaxed));
}

pub fn record_table_fact_derivation() {
    let _ = current(|p| p.table_fact_derivations.fetch_add(1, Ordering::Relaxed));
}

pub fn record_scan_plan_built() {
    let _ = current(|p| p.scan_plans_built.fetch_add(1, Ordering::Relaxed));
}

pub fn record_fts_validation() {
    let _ = current(|p| p.fts_validations.fetch_add(1, Ordering::Relaxed));
}

pub fn record_feed_commits_visited(commits: usize) {
    let _ = current(|p| {
        p.feed_commits_visited
            .fetch_add(commits as u64, Ordering::Relaxed)
    });
}

pub fn record_candidate_transaction_read() {
    let _ = current(|p| {
        p.candidate_transaction_reads
            .fetch_add(1, Ordering::Relaxed)
    });
}

pub fn record_candidate_fragment_metadata_steps(steps: u64) {
    if steps > 0 {
        let _ = current(|p| {
            p.candidate_fragment_metadata_steps
                .fetch_add(steps, Ordering::Relaxed)
        });
    }
}

pub fn record_candidate_row_examined() {
    let _ = current(|p| p.candidate_rows_examined.fetch_add(1, Ordering::Relaxed));
}

pub fn record_change_interval_row_identity() {
    let _ = current(|p| {
        p.change_intervals_row_identity
            .fetch_add(1, Ordering::Relaxed)
    });
}

pub fn record_change_interval_exact_merge() {
    let _ = current(|p| {
        p.change_intervals_exact_merge
            .fetch_add(1, Ordering::Relaxed)
    });
}

pub fn record_candidate_scan_targets(rows: usize, bytes: u64) {
    let _ = current(|p| {
        p.candidate_scan_target_rows_peak
            .fetch_max(rows as u64, Ordering::Relaxed);
        p.candidate_scan_target_bytes_peak
            .fetch_max(bytes, Ordering::Relaxed);
    });
}

pub fn record_change_image_materialized() {
    let _ = current(|p| p.change_images_materialized.fetch_add(1, Ordering::Relaxed));
}

#[derive(Debug, Clone, Copy)]
pub enum MergeTimingPhase {
    OuterPrepare,
    ProvenInsertHistory,
    ProvenInsertPlanScan,
    /// One three-way ordered walk of a table, with the staging of its merged rows. A
    /// proven-insert route does not enter this phase.
    TableWalk,
    CandidateValidation,
    FinalRevalidation,
    PhysicalPublish,
    KeyedStage,
    KeyedCommit,
    ManifestPublish,
    OuterRestoreRefresh,
}

impl MergeTimingPhase {
    const COUNT: usize = 11;

    const fn index(self) -> usize {
        self as usize
    }

    const ALL: [Self; Self::COUNT] = [
        Self::OuterPrepare,
        Self::ProvenInsertHistory,
        Self::ProvenInsertPlanScan,
        Self::TableWalk,
        Self::CandidateValidation,
        Self::FinalRevalidation,
        Self::PhysicalPublish,
        Self::KeyedStage,
        Self::KeyedCommit,
        Self::ManifestPublish,
        Self::OuterRestoreRefresh,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::OuterPrepare => "OuterPrepare",
            Self::ProvenInsertHistory => "ProvenInsertHistory",
            Self::ProvenInsertPlanScan => "ProvenInsertPlanScan",
            Self::TableWalk => "TableWalk",
            Self::CandidateValidation => "CandidateValidation",
            Self::FinalRevalidation => "FinalRevalidation",
            Self::PhysicalPublish => "PhysicalPublish",
            Self::KeyedStage => "KeyedStage",
            Self::KeyedCommit => "KeyedCommit",
            Self::ManifestPublish => "ManifestPublish",
            Self::OuterRestoreRefresh => "OuterRestoreRefresh",
        }
    }
}

/// The completed intervals of one merge phase. Durations are rounded down to whole
/// microseconds, so one can be zero while `interval_count` is not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct MergeTimingReading {
    /// Stable identifier. An existing one is never renamed or reused, and new ones may
    /// appear: match by name, not by position.
    pub phase: &'static str,
    pub total_us: u64,
    pub max_us: u64,
    pub interval_count: u64,
}

#[derive(Default)]
struct MergeTimingCounters {
    total_ns: [AtomicU64; MergeTimingPhase::COUNT],
    max_ns: [AtomicU64; MergeTimingPhase::COUNT],
    interval_count: [AtomicU64; MergeTimingPhase::COUNT],
}

/// Route and timing counters of branch merges and keyed writes.
///
/// Counters accumulate for the lifetime of this value, so install a fresh one for each
/// measured repetition and read it after the scoped future completes.
#[derive(Clone, Default)]
pub struct MergeWriteProbes {
    pub stage_append_calls: Arc<AtomicU64>,
    pub stage_append_rows: Arc<AtomicU64>,
    pub stage_merge_insert_calls: Arc<AtomicU64>,
    pub stage_merge_insert_rows: Arc<AtomicU64>,
    /// The `stage_merge_insert_calls` that ran Lance's indexed merge route (a probe of
    /// the id BTREE) instead of the full-table key join.
    pub stage_indexed_merge_insert_calls: Arc<AtomicU64>,
    /// Update-only keyed stages whose ids merge classification proved present. An
    /// upsert, which can also insert, does not count.
    pub stage_known_present_update_calls: Arc<AtomicU64>,
    pub stage_known_present_update_rows: Arc<AtomicU64>,
    /// Strict inserts that write new fragments directly and carry Lance's inserted-row
    /// key filter, with no merge join against the target.
    pub stage_fenced_insert_calls: Arc<AtomicU64>,
    pub stage_fenced_insert_rows: Arc<AtomicU64>,
    /// Probes that the target holds none of the ids, run before a strict insert is
    /// staged. A proven branch-merge insert needs none, because durable source
    /// provenance proves it. Any other strict write must run one.
    pub strict_insert_preflight_calls: Arc<AtomicU64>,
    /// Full-table vector-index (IVF) builds staged. A prepared attempt that went stale
    /// can abandon a staged build, so this does not count published ones.
    pub stage_vector_index_calls: Arc<AtomicU64>,
    /// Whole-delta materializations. Nothing records one, and the bounded keyed path
    /// (RFC-023) must keep it at zero.
    pub scan_staged_combined_calls: Arc<AtomicU64>,
    /// Tables a mutation statement opened for its read or staging, one per statement. A
    /// statement refused while its assignments resolve must leave this at zero.
    pub mutation_table_open_calls: Arc<AtomicU64>,
    /// Blob payload values consumed: by a rewrite that rebuilds descriptor rows (a
    /// keyed write or a branch merge), or by an export, a change image or an entity
    /// read. A managed value counts after the batched read returned it and its length
    /// matched; an external one counts per object read, in rewrites only. Zero does not
    /// prove that no payload IO ran, because `blob_managed_batch_read_calls` counts a
    /// read before any byte arrives.
    pub blob_payload_read_calls: Arc<AtomicU64>,
    /// Batched managed Blob reads (`Dataset::read_blobs`), counted before the read is
    /// issued: one per batch column that holds a managed cell, however many values it
    /// carries. It tells a batched read from one read per value, which
    /// `blob_payload_read_calls` cannot.
    pub blob_managed_batch_read_calls: Arc<AtomicU64>,
    /// Compaction tasks run on a table with a Blob field.
    pub compaction_blob_batch_calls: Arc<AtomicU64>,
    /// Scanner batch size of the last such task: the engine's derived bound, or a
    /// smaller caller value.
    pub compaction_blob_batch_rows: Arc<AtomicU64>,
    /// The payload reads of `blob_payload_read_calls` that went to an external object.
    pub external_blob_payload_read_calls: Arc<AtomicU64>,
    /// External Blob cells given to a preflight, and the `HEAD` requests it issued.
    /// Repeated cells and equivalent spellings of one URI must share one request.
    pub external_blob_probe_inputs: Arc<AtomicU64>,
    pub external_blob_probe_calls: Arc<AtomicU64>,
    /// Ordered cursor scans over a whole table, and the row and byte limits per batch
    /// that the last one requested. A scan with a filter or a fragment list does not
    /// count.
    pub ordered_cursor_scan_calls: Arc<AtomicU64>,
    pub ordered_cursor_batch_rows: Arc<AtomicU64>,
    pub ordered_cursor_batch_bytes: Arc<AtomicU64>,
    /// Table classifications completed, by route, also when the result is a no-op or a
    /// conflict. Verify mode can complete both. A table the lineage gate refuses
    /// completes only the full walk.
    pub completed_full_walk_classification_calls: Arc<AtomicU64>,
    pub completed_lineage_classification_calls: Arc<AtomicU64>,
    /// Work to discover changed rows by physical identity, not the logical candidates
    /// found.
    pub lineage_candidate_scan_rows: Arc<AtomicU64>,
    pub lineage_candidate_address_take_calls: Arc<AtomicU64>,
    pub lineage_candidate_address_take_rows: Arc<AtomicU64>,
    pub lineage_candidate_address_take_max_rows: Arc<AtomicU64>,
    pub lineage_candidate_budget_fallback_calls: Arc<AtomicU64>,
    pub proven_insert_history_read_calls: Arc<AtomicU64>,
    /// Takes that the two-phase merge cursor makes after its narrow key sort, with
    /// their rows and decoded bytes. Payload must flow through these bounded takes and
    /// never through the input of a sort.
    pub ordered_cursor_hydration_calls: Arc<AtomicU64>,
    pub ordered_cursor_hydration_rows: Arc<AtomicU64>,
    pub ordered_cursor_hydration_bytes: Arc<AtomicU64>,
    /// Largest such take in decoded bytes. It must not grow with the table: only a
    /// single row wider than the hydration ceiling may pass that ceiling.
    pub ordered_cursor_hydration_max_chunk_bytes: Arc<AtomicU64>,
    /// Projected scalar batches that the merge validation sweep read, and their Arrow
    /// allocation. The sweep keeps only the key columns.
    pub validation_scan_batches: Arc<AtomicU64>,
    pub validation_scan_projected_bytes: Arc<AtomicU64>,
    /// Batches Lance returned for a proven insert, before they are copied and split to
    /// the writer's limits. The maximum shows the decode size, which the writer's hard
    /// cap does not bound.
    pub proven_insert_raw_batch_calls: Arc<AtomicU64>,
    pub proven_insert_raw_batch_max_bytes: Arc<AtomicU64>,
    /// `KeyedStage` and `KeyedCommit` are parts of `PhysicalPublish`. The other phases
    /// do not overlap.
    merge_timing: Arc<MergeTimingCounters>,
}

impl MergeWriteProbes {
    pub fn stage_append_calls(&self) -> u64 {
        self.stage_append_calls.load(Ordering::Relaxed)
    }
    pub fn stage_append_rows(&self) -> u64 {
        self.stage_append_rows.load(Ordering::Relaxed)
    }
    pub fn stage_merge_insert_calls(&self) -> u64 {
        self.stage_merge_insert_calls.load(Ordering::Relaxed)
    }
    pub fn stage_merge_insert_rows(&self) -> u64 {
        self.stage_merge_insert_rows.load(Ordering::Relaxed)
    }
    pub fn stage_indexed_merge_insert_calls(&self) -> u64 {
        self.stage_indexed_merge_insert_calls
            .load(Ordering::Relaxed)
    }
    pub fn stage_known_present_update_calls(&self) -> u64 {
        self.stage_known_present_update_calls
            .load(Ordering::Relaxed)
    }
    pub fn stage_known_present_update_rows(&self) -> u64 {
        self.stage_known_present_update_rows.load(Ordering::Relaxed)
    }
    pub fn stage_fenced_insert_calls(&self) -> u64 {
        self.stage_fenced_insert_calls.load(Ordering::Relaxed)
    }
    pub fn stage_fenced_insert_rows(&self) -> u64 {
        self.stage_fenced_insert_rows.load(Ordering::Relaxed)
    }
    pub fn strict_insert_preflight_calls(&self) -> u64 {
        self.strict_insert_preflight_calls.load(Ordering::Relaxed)
    }
    pub fn stage_vector_index_calls(&self) -> u64 {
        self.stage_vector_index_calls.load(Ordering::Relaxed)
    }
    pub fn scan_staged_combined_calls(&self) -> u64 {
        self.scan_staged_combined_calls.load(Ordering::Relaxed)
    }
    pub fn mutation_table_open_calls(&self) -> u64 {
        self.mutation_table_open_calls.load(Ordering::Relaxed)
    }
    pub fn blob_payload_read_calls(&self) -> u64 {
        self.blob_payload_read_calls.load(Ordering::Relaxed)
    }
    pub fn blob_managed_batch_read_calls(&self) -> u64 {
        self.blob_managed_batch_read_calls.load(Ordering::Relaxed)
    }
    pub fn compaction_blob_batch_calls(&self) -> u64 {
        self.compaction_blob_batch_calls.load(Ordering::Relaxed)
    }
    pub fn compaction_blob_batch_rows(&self) -> u64 {
        self.compaction_blob_batch_rows.load(Ordering::Relaxed)
    }
    pub fn external_blob_payload_read_calls(&self) -> u64 {
        self.external_blob_payload_read_calls
            .load(Ordering::Relaxed)
    }
    pub fn external_blob_probe_inputs(&self) -> u64 {
        self.external_blob_probe_inputs.load(Ordering::Relaxed)
    }
    pub fn external_blob_probe_calls(&self) -> u64 {
        self.external_blob_probe_calls.load(Ordering::Relaxed)
    }
    pub fn ordered_cursor_scan_calls(&self) -> u64 {
        self.ordered_cursor_scan_calls.load(Ordering::Relaxed)
    }
    pub fn ordered_cursor_batch_rows(&self) -> u64 {
        self.ordered_cursor_batch_rows.load(Ordering::Relaxed)
    }
    pub fn ordered_cursor_batch_bytes(&self) -> u64 {
        self.ordered_cursor_batch_bytes.load(Ordering::Relaxed)
    }
    pub fn completed_full_walk_classification_calls(&self) -> u64 {
        self.completed_full_walk_classification_calls
            .load(Ordering::Relaxed)
    }
    pub fn completed_lineage_classification_calls(&self) -> u64 {
        self.completed_lineage_classification_calls
            .load(Ordering::Relaxed)
    }
    pub fn lineage_candidate_scan_rows(&self) -> u64 {
        self.lineage_candidate_scan_rows.load(Ordering::Relaxed)
    }
    pub fn lineage_candidate_address_take_calls(&self) -> u64 {
        self.lineage_candidate_address_take_calls
            .load(Ordering::Relaxed)
    }
    pub fn lineage_candidate_address_take_rows(&self) -> u64 {
        self.lineage_candidate_address_take_rows
            .load(Ordering::Relaxed)
    }
    pub fn lineage_candidate_address_take_max_rows(&self) -> u64 {
        self.lineage_candidate_address_take_max_rows
            .load(Ordering::Relaxed)
    }
    pub fn lineage_candidate_budget_fallback_calls(&self) -> u64 {
        self.lineage_candidate_budget_fallback_calls
            .load(Ordering::Relaxed)
    }
    pub fn proven_insert_history_read_calls(&self) -> u64 {
        self.proven_insert_history_read_calls
            .load(Ordering::Relaxed)
    }
    pub fn ordered_cursor_hydration_calls(&self) -> u64 {
        self.ordered_cursor_hydration_calls.load(Ordering::Relaxed)
    }
    pub fn ordered_cursor_hydration_rows(&self) -> u64 {
        self.ordered_cursor_hydration_rows.load(Ordering::Relaxed)
    }
    pub fn ordered_cursor_hydration_bytes(&self) -> u64 {
        self.ordered_cursor_hydration_bytes.load(Ordering::Relaxed)
    }
    pub fn ordered_cursor_hydration_max_chunk_bytes(&self) -> u64 {
        self.ordered_cursor_hydration_max_chunk_bytes
            .load(Ordering::Relaxed)
    }
    pub fn validation_scan_batches(&self) -> u64 {
        self.validation_scan_batches.load(Ordering::Relaxed)
    }
    pub fn validation_scan_projected_bytes(&self) -> u64 {
        self.validation_scan_projected_bytes.load(Ordering::Relaxed)
    }
    pub fn proven_insert_raw_batch_calls(&self) -> u64 {
        self.proven_insert_raw_batch_calls.load(Ordering::Relaxed)
    }
    pub fn proven_insert_raw_batch_max_bytes(&self) -> u64 {
        self.proven_insert_raw_batch_max_bytes
            .load(Ordering::Relaxed)
    }
    fn merge_timing_total_us(&self, phase: MergeTimingPhase) -> u64 {
        self.merge_timing.total_ns[phase.index()].load(Ordering::Relaxed) / 1_000
    }
    fn merge_timing_max_us(&self, phase: MergeTimingPhase) -> u64 {
        self.merge_timing.max_ns[phase.index()].load(Ordering::Relaxed) / 1_000
    }
    fn merge_timing_interval_count(&self, phase: MergeTimingPhase) -> u64 {
        self.merge_timing.interval_count[phase.index()].load(Ordering::Relaxed)
    }
    pub fn outer_prepare_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::OuterPrepare)
    }
    pub fn proven_insert_history_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::ProvenInsertHistory)
    }
    pub fn proven_insert_plan_scan_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::ProvenInsertPlanScan)
    }
    pub fn table_walk_total_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::TableWalk)
    }
    pub fn table_walk_max_us(&self) -> u64 {
        self.merge_timing_max_us(MergeTimingPhase::TableWalk)
    }
    pub fn table_walk_interval_count(&self) -> u64 {
        self.merge_timing_interval_count(MergeTimingPhase::TableWalk)
    }
    pub fn candidate_validation_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::CandidateValidation)
    }
    pub fn final_revalidation_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::FinalRevalidation)
    }
    pub fn physical_publish_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::PhysicalPublish)
    }
    pub fn keyed_stage_total_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::KeyedStage)
    }
    pub fn keyed_stage_max_us(&self) -> u64 {
        self.merge_timing_max_us(MergeTimingPhase::KeyedStage)
    }
    pub fn keyed_commit_total_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::KeyedCommit)
    }
    pub fn keyed_commit_max_us(&self) -> u64 {
        self.merge_timing_max_us(MergeTimingPhase::KeyedCommit)
    }
    pub fn manifest_publish_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::ManifestPublish)
    }
    pub fn outer_restore_refresh_us(&self) -> u64 {
        self.merge_timing_total_us(MergeTimingPhase::OuterRestoreRefresh)
    }

    /// Every phase in a fixed order, completed intervals only.
    pub fn merge_timing_snapshot(&self) -> Vec<MergeTimingReading> {
        MergeTimingPhase::ALL
            .into_iter()
            .map(|phase| MergeTimingReading {
                phase: phase.name(),
                total_us: self.merge_timing_total_us(phase),
                max_us: self.merge_timing_max_us(phase),
                interval_count: self.merge_timing_interval_count(phase),
            })
            .collect()
    }
}

tokio::task_local! {
    static MERGE_WRITE_PROBES: MergeWriteProbes;
}

pub async fn with_merge_write_probes<F>(probes: MergeWriteProbes, fut: F) -> F::Output
where
    F: std::future::Future,
{
    MERGE_WRITE_PROBES.scope(probes, fut).await
}

#[cfg(any(test, feature = "test-util"))]
pub fn record_stage_append(rows: u64) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.stage_append_calls.fetch_add(1, Ordering::Relaxed);
        p.stage_append_rows.fetch_add(rows, Ordering::Relaxed);
    });
}

pub fn record_stage_merge_insert(rows: u64) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.stage_merge_insert_calls.fetch_add(1, Ordering::Relaxed);
        p.stage_merge_insert_rows.fetch_add(rows, Ordering::Relaxed);
    });
}

pub fn record_stage_indexed_merge_insert() {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.stage_indexed_merge_insert_calls
            .fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_stage_known_present_update(rows: u64) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.stage_known_present_update_calls
            .fetch_add(1, Ordering::Relaxed);
        p.stage_known_present_update_rows
            .fetch_add(rows, Ordering::Relaxed);
    });
}

pub fn record_stage_fenced_insert(rows: u64) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.stage_fenced_insert_calls.fetch_add(1, Ordering::Relaxed);
        p.stage_fenced_insert_rows
            .fetch_add(rows, Ordering::Relaxed);
    });
}

pub fn record_strict_insert_preflight() {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.strict_insert_preflight_calls
            .fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_stage_vector_index() {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.stage_vector_index_calls.fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_mutation_table_open() {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.mutation_table_open_calls.fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_blob_payload_read() {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.blob_payload_read_calls.fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_blob_managed_batch_read() {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.blob_managed_batch_read_calls
            .fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_compaction_blob_batch(batch_rows: usize) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.compaction_blob_batch_calls
            .fetch_add(1, Ordering::Relaxed);
        p.compaction_blob_batch_rows
            .store(batch_rows as u64, Ordering::Relaxed);
    });
}

/// Call it beside [`record_blob_payload_read`], not instead of it.
pub fn record_external_blob_payload_read() {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.external_blob_payload_read_calls
            .fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_external_blob_preflight_inputs(inputs: usize) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.external_blob_probe_inputs
            .fetch_add(inputs as u64, Ordering::Relaxed);
    });
}

/// Call it at the request site: a preflight that fails fast may never poll a request it
/// planned.
pub fn record_external_blob_probe() {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.external_blob_probe_calls.fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_completed_merge_classification(lineage: bool) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        let counter = if lineage {
            &p.completed_lineage_classification_calls
        } else {
            &p.completed_full_walk_classification_calls
        };
        counter.fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_lineage_candidate_scan_rows(rows: usize) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.lineage_candidate_scan_rows
            .fetch_add(rows as u64, Ordering::Relaxed);
    });
}

pub fn record_lineage_candidate_address_take(rows: usize) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.lineage_candidate_address_take_calls
            .fetch_add(1, Ordering::Relaxed);
        p.lineage_candidate_address_take_rows
            .fetch_add(rows as u64, Ordering::Relaxed);
        p.lineage_candidate_address_take_max_rows
            .fetch_max(rows as u64, Ordering::Relaxed);
    });
}

pub fn record_lineage_candidate_budget_fallback() {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.lineage_candidate_budget_fallback_calls
            .fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_proven_insert_history_read() {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.proven_insert_history_read_calls
            .fetch_add(1, Ordering::Relaxed);
    });
}

pub fn record_ordered_cursor_scan(batch_rows: usize, batch_bytes: u64) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.ordered_cursor_scan_calls.fetch_add(1, Ordering::Relaxed);
        p.ordered_cursor_batch_rows
            .store(batch_rows as u64, Ordering::Relaxed);
        p.ordered_cursor_batch_bytes
            .store(batch_bytes, Ordering::Relaxed);
    });
}

pub fn record_ordered_cursor_hydration(rows: usize, bytes: u64) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.ordered_cursor_hydration_calls
            .fetch_add(1, Ordering::Relaxed);
        p.ordered_cursor_hydration_rows
            .fetch_add(rows as u64, Ordering::Relaxed);
        p.ordered_cursor_hydration_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        p.ordered_cursor_hydration_max_chunk_bytes
            .fetch_max(bytes, Ordering::Relaxed);
    });
}

pub fn record_merge_validation_batch(projected_bytes: u64) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.validation_scan_batches.fetch_add(1, Ordering::Relaxed);
        p.validation_scan_projected_bytes
            .fetch_add(projected_bytes, Ordering::Relaxed);
    });
}

pub fn record_proven_insert_raw_batch(bytes: u64) {
    let _ = MERGE_WRITE_PROBES.try_with(|p| {
        p.proven_insert_raw_batch_calls
            .fetch_add(1, Ordering::Relaxed);
        p.proven_insert_raw_batch_max_bytes
            .fetch_max(bytes, Ordering::Relaxed);
    });
}

/// A running timing interval. Only [`Self::finish`] records it, so a phase that fails
/// or is cancelled does not count.
#[must_use = "call finish after the timed phase succeeds"]
pub struct MergeTimingSpan {
    active: Option<ActiveMergeTimingSpan>,
}

struct ActiveMergeTimingSpan {
    phase: MergeTimingPhase,
    started: Instant,
    counters: Arc<MergeTimingCounters>,
}

impl MergeTimingSpan {
    pub fn finish(self) {
        let Some(ActiveMergeTimingSpan {
            phase,
            started,
            counters,
        }) = self.active
        else {
            return;
        };
        let nanos = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        counters.total_ns[phase.index()].fetch_add(nanos, Ordering::Relaxed);
        counters.max_ns[phase.index()].fetch_max(nanos, Ordering::Relaxed);
        counters.interval_count[phase.index()].fetch_add(1, Ordering::Relaxed);
    }
}

pub fn start_merge_timing(phase: MergeTimingPhase) -> MergeTimingSpan {
    let active = MERGE_WRITE_PROBES
        .try_with(|probes| ActiveMergeTimingSpan {
            phase,
            counters: Arc::clone(&probes.merge_timing),
            started: Instant::now(),
        })
        .ok();
    MergeTimingSpan { active }
}

/// Which version [`open_dataset`] resolves.
///
/// The choice decides correctness: a strict read-modify-write needs `Latest`, which
/// looks up the current head, and a snapshot read needs `At`, which opens that version
/// without a listing. So the caller states it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VersionResolution {
    Latest,
    At(u64),
}

mod small_manifest_reads;
pub use small_manifest_reads::manifest_scan_dataset;
mod control_dataset;
pub use control_dataset::{current_control_dataset, retain_control_dataset};

/// Open only the physical version named by a graph registration. The
/// linear HEAD is independent of a detached pin, even after reclamation.
pub async fn open_pinned_dataset(
    uri: &str,
    published: u64,
    metadata: &crate::metadata::TableVersionMetadata,
    session: Option<&Arc<lance::session::Session>>,
    wrapper: Option<Arc<dyn WrappingObjectStore>>,
) -> Result<crate::metadata::OpenedPin> {
    let version = metadata.pinned_version(published)?;
    let (first, hint_used) = crate::lance_clone::scope_pinned_version_location(
        version,
        metadata,
        open_dataset(
            uri,
            VersionResolution::At(version),
            session,
            wrapper.clone(),
        ),
    )
    .await;
    // With an explicit manifest size and ETag, Lance skips HEAD and opens
    // lazily; a deleted manifest or an ETag/precondition mismatch (for example,
    // after a graph root is copied/relocated with pre-copy metadata) can fail
    // with PreconditionFailed, Storage(Precondition | NotFound), or
    // "failed to read manifest " instead of resolving the live location. Retry
    // once without the hint so resolve_version_location opens the live
    // manifest or preserves HistoricalVersionReclaimed.
    let dataset = match first {
        Ok(dataset) => dataset,
        Err(error) if hint_used && should_retry_pinned_open_without_hint(&error) => {
            open_dataset(uri, VersionResolution::At(version), session, wrapper).await?
        }
        Err(error) => return Err(error),
    };
    let opened = crate::metadata::OpenedPin::read(dataset).await?;
    metadata.check_pin(version, opened.pin())?;
    Ok(opened)
}

fn should_retry_pinned_open_without_hint(error: &OmniError) -> bool {
    match error {
        OmniError::PreconditionFailed { .. } => true,
        OmniError::Storage(failure) => {
            matches!(
                failure.kind,
                crate::error::StorageFailureKind::Precondition
                    | crate::error::StorageFailureKind::NotFound
            ) || failure.message.contains("failed to read manifest ")
        }
        _ => false,
    }
}

/// Open a dataset. Every engine open goes through this module, so each one is counted
/// (`record_open`) and carries the probe's `wrapper` from its first request;
/// `Dataset::with_object_store_wrappers` would wrap only a store that is already open.
///
/// A data `session` keeps Lance's metadata and index caches warm across opens. Without
/// one the open gets a control session that caches nothing, so mutable metadata cannot
/// go stale in it. Both reuse the process's object-store clients.
pub async fn open_dataset(
    uri: &str,
    version: VersionResolution,
    session: Option<&Arc<lance::session::Session>>,
    wrapper: Option<Arc<dyn WrappingObjectStore>>,
) -> Result<Dataset> {
    load_recorded(uri, version, session, wrapper)
        .await?
        .map_err(|error| open_error(error, version))
}

/// [`open_dataset`] for `cleanup`, which also opens versions that other tools wrote. It
/// reads no rows from them and has to keep the files they need, so their bases stay as
/// they are stored and none is refused ([`crate::branch_base`]).
pub async fn open_dataset_to_retain(
    uri: &str,
    version: VersionResolution,
    session: Option<&Arc<lance::session::Session>>,
    wrapper: Option<Arc<dyn WrappingObjectStore>>,
) -> Result<Dataset> {
    load_as_stored(uri, version, session, wrapper)
        .await?
        .map_err(|error| open_error(error, version))
}

fn open_error(error: lance::Error, version: VersionResolution) -> OmniError {
    match (error, version) {
        // These two mean reclaimed history for a pinned read: cleanup removed the
        // version, or the whole directory of a dropped table. A bare `NotFound`
        // does not: a live manifest names a missing object, which is corruption or
        // a store fault, and the change feed would report it as a harmless
        // retention gap. One case stays undetected: `DatasetNotFound` for a table
        // that is still current looks like a dropped one. The baseline the feed
        // then asks for still fails loudly.
        (
            lance::Error::VersionNotFound { .. } | lance::Error::DatasetNotFound { .. },
            VersionResolution::At(published_dataset_version),
        ) => OmniError::HistoricalVersionReclaimed {
            published_dataset_version,
        },
        (error, _) => OmniError::storage(error),
    }
}

/// [`open_dataset`] at exactly `version`, without listing `_versions/`, and with every
/// Lance failure reported as a storage error. A missing version is not reclaimed
/// history here: the caller of a control dataset such as `__manifest` already read that
/// version.
pub async fn open_dataset_at_version(
    uri: &str,
    version: u64,
    session: Option<&Arc<lance::session::Session>>,
    wrapper: Option<Arc<dyn WrappingObjectStore>>,
) -> Result<Dataset> {
    load_recorded(uri, VersionResolution::At(version), session, wrapper)
        .await?
        .map_err(OmniError::storage)
}

/// [`open_dataset`] at the latest version, or `None` when Lance finds no dataset at
/// `uri`.
pub async fn open_dataset_if_present(
    uri: &str,
    session: Option<&Arc<lance::session::Session>>,
    wrapper: Option<Arc<dyn WrappingObjectStore>>,
) -> Result<Option<Dataset>> {
    match load_recorded(uri, VersionResolution::Latest, session, wrapper).await? {
        Ok(dataset) => Ok(Some(dataset)),
        Err(lance::Error::DatasetNotFound { .. }) => Ok(None),
        Err(error) => Err(OmniError::storage(error)),
    }
}

/// The one body of every open of a dataset the graph reads. The inner error is Lance's
/// own load failure, or the refusal of a base outside the opened root, which each caller
/// reports in its own terms. The outer one is a failure to build the open or to reach
/// the loaded store.
async fn load_recorded(
    uri: &str,
    version: VersionResolution,
    session: Option<&Arc<lance::session::Session>>,
    wrapper: Option<Arc<dyn WrappingObjectStore>>,
) -> Result<std::result::Result<Dataset, lance::Error>> {
    Ok(
        match load_as_stored(uri, version, session, wrapper).await? {
            Ok(dataset) => crate::branch_base::follow_opened_root(dataset).await,
            Err(error) => Err(error),
        },
    )
}

async fn load_as_stored(
    uri: &str,
    version: VersionResolution,
    session: Option<&Arc<lance::session::Session>>,
    wrapper: Option<Arc<dyn WrappingObjectStore>>,
) -> Result<std::result::Result<Dataset, lance::Error>> {
    record_open(uri);
    let session = session
        .cloned()
        .unwrap_or_else(crate::lance_access::control_session);
    let mut params = crate::storage::lance_store_params_for_session(uri, &session)?;
    if let Some(wrapper) = &wrapper {
        params.object_store_wrapper = Some(Arc::clone(wrapper));
    }
    let handler = crate::lance_clone::configured_commit_handler(uri, &Some(params.clone()), None)
        .await
        .map_err(OmniError::storage)?;
    let builder = DatasetBuilder::from_uri(uri)
        .with_session(Arc::clone(&session))
        .with_store_params(params.clone())
        .with_commit_handler(handler);
    let opened = match version {
        VersionResolution::Latest => builder.load().await,
        VersionResolution::At(v) if crate::staging::is_detached_version(v) => {
            // The detached open carries Lance's store builder and loader across
            // awaits. Keep that state out of every caller's future.
            Box::pin(load_detached(builder, uri, v, session, params)).await
        }
        VersionResolution::At(v) => builder.with_version(v).load().await,
    };
    let dataset = match opened {
        Ok(dataset) => dataset,
        Err(error) => return Ok(Err(error)),
    };
    if let Some(wrapper) = &wrapper {
        let store = dataset
            .object_store(None)
            .await
            .map_err(OmniError::storage)?;
        record_probed_store(wrapper, store);
    }
    Ok(Ok(dataset))
}

/// One cloud-sized tail read can bring in the manifest and its inline
/// transaction together. This is a hint, never a size limit or proof that
/// the transaction is present. Lance reads any missing bytes on demand.
pub const DETACHED_MANIFEST_TAIL_BYTES: usize = 64 * 1024;

async fn load_detached(
    builder: DatasetBuilder,
    uri: &str,
    version: u64,
    session: Arc<lance::session::Session>,
    params: lance::io::ObjectStoreParams,
) -> lance::Result<Dataset> {
    let (store, base, handler) = builder.build_object_store().await?;
    // Change only the opening read. Share the client, wrapper and I/O
    // tracker, and leave caller-selected block sizes alone. A resident
    // transaction saves the extra bytes on a continuation. This probe is
    // only a hint. A hit never replaces opening and verifying the pin.
    let table_session: &lance_table_runtime::TableSession = session.as_ref().as_ref();
    let prefetch = store.block_size() < DETACHED_MANIFEST_TAIL_BYTES
        && params.resolved_block_size()?.is_none()
        && session.file_metadata_cache().capacity_bytes() != Some(0)
        && !table_session
            .metadata_cache()
            .for_dataset(uri)
            .peek_resident_with_key(&lance_table_runtime::caches::TransactionKey { version })
            .await;
    let opening_store = if prefetch {
        Arc::new(store.with_block_size(DETACHED_MANIFEST_TAIL_BYTES))
    } else {
        Arc::clone(&store)
    };
    let mut dataset = DatasetBuilder::load_by_uri(
        session,
        None,
        None,
        uri.to_owned(),
        Some(version),
        opening_store,
        base,
        handler,
        Some(params),
        None,
    )
    .await?;
    // Like DatasetBuilder::load, reject load_by_uri's fallback to latest
    // when the exact manifest was reclaimed.
    if dataset.version_id() != version {
        return Err(lance::Error::VersionNotFound {
            message: format!("version {version} not found"),
        });
    }
    if prefetch {
        dataset = dataset.with_object_store(Arc::clone(&store), None);
        dataset.refs = lance::dataset::refs::Refs::new(
            store,
            dataset.commit_handler(),
            dataset.branch_location(),
        );
    }
    Ok(dataset)
}

#[derive(Debug, Default)]
pub struct StorageReadCounts {
    pub read_text: AtomicU64,
    pub read_text_if_exists: AtomicU64,
    pub read_bytes_if_exists: AtomicU64,
    pub exists: AtomicU64,
    pub read_text_versioned: AtomicU64,
    pub list_dir: AtomicU64,
    pub mutation_calls: AtomicU64,
    pub write_text: AtomicU64,
    pub write_bytes: AtomicU64,
    pub delete: AtomicU64,
}

impl StorageReadCounts {
    pub fn read_text(&self) -> u64 {
        self.read_text.load(Ordering::Relaxed)
    }
    pub fn read_text_if_exists(&self) -> u64 {
        self.read_text_if_exists.load(Ordering::Relaxed)
    }
    pub fn read_bytes_if_exists(&self) -> u64 {
        self.read_bytes_if_exists.load(Ordering::Relaxed)
    }
    pub fn exists(&self) -> u64 {
        self.exists.load(Ordering::Relaxed)
    }
    pub fn read_text_versioned(&self) -> u64 {
        self.read_text_versioned.load(Ordering::Relaxed)
    }
    pub fn list_dir(&self) -> u64 {
        self.list_dir.load(Ordering::Relaxed)
    }
    pub fn mutation_calls(&self) -> u64 {
        self.mutation_calls.load(Ordering::Relaxed)
    }
    pub fn write_text(&self) -> u64 {
        self.write_text.load(Ordering::Relaxed)
    }
    pub fn write_bytes(&self) -> u64 {
        self.write_bytes.load(Ordering::Relaxed)
    }
    pub fn delete(&self) -> u64 {
        self.delete.load(Ordering::Relaxed)
    }
}

/// Counts every call of a [`StorageAdapter`] and delegates it. Open an engine on it
/// with `Omnigraph::open_with_storage` to count its storage IO outside Lance.
#[derive(Debug)]
pub struct CountingStorageAdapter {
    inner: Arc<dyn StorageAdapter>,
    counts: Arc<StorageReadCounts>,
}

impl CountingStorageAdapter {
    /// Returns the erased adapter the engine takes, and the counts, which the caller
    /// could not reach through it.
    #[allow(clippy::new_ret_no_self)]
    pub fn new(
        inner: Arc<dyn StorageAdapter>,
    ) -> (Arc<dyn StorageAdapter>, Arc<StorageReadCounts>) {
        let counts = Arc::new(StorageReadCounts::default());
        let adapter: Arc<dyn StorageAdapter> = Arc::new(Self {
            inner,
            counts: Arc::clone(&counts),
        });
        (adapter, counts)
    }
}

#[async_trait]
impl StorageAdapter for CountingStorageAdapter {
    fn binding(&self) -> Option<crate::storage::CapturedStorageBinding> {
        self.inner.binding()
    }
    fn io_scope(&self) -> Option<crate::storage::StorageIoScope> {
        self.inner.io_scope()
    }
    fn read_through_mount(&self) -> Option<crate::storage::ReadThroughMount> {
        self.inner.read_through_mount()
    }
    async fn read_text(&self, uri: &str) -> StorageResult<String> {
        self.counts.read_text.fetch_add(1, Ordering::Relaxed);
        self.inner.read_text(uri).await
    }

    async fn read_text_if_exists(&self, uri: &str) -> StorageResult<Option<String>> {
        self.counts
            .read_text_if_exists
            .fetch_add(1, Ordering::Relaxed);
        self.inner.read_text_if_exists(uri).await
    }

    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<String>> {
        self.counts
            .read_text_if_exists
            .fetch_add(1, Ordering::Relaxed);
        self.inner.read_text_if_exists_bounded(uri, max_bytes).await
    }

    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<Vec<u8>>> {
        self.counts
            .read_bytes_if_exists
            .fetch_add(1, Ordering::Relaxed);
        self.inner
            .read_bytes_if_exists_bounded(uri, max_bytes)
            .await
    }

    async fn write_text(&self, uri: &str, contents: &str) -> StorageResult<()> {
        self.counts.mutation_calls.fetch_add(1, Ordering::Relaxed);
        self.counts.write_text.fetch_add(1, Ordering::Relaxed);
        self.inner.write_text(uri, contents).await
    }

    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> StorageResult<()> {
        self.counts.mutation_calls.fetch_add(1, Ordering::Relaxed);
        self.counts.write_bytes.fetch_add(1, Ordering::Relaxed);
        self.inner.write_bytes(uri, contents).await
    }

    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> StorageResult<bool> {
        self.counts.mutation_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.write_text_if_absent(uri, contents).await
    }

    async fn exists(&self, uri: &str) -> StorageResult<bool> {
        self.counts.exists.fetch_add(1, Ordering::Relaxed);
        self.inner.exists(uri).await
    }

    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> StorageResult<()> {
        self.counts.mutation_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.rename_text(from_uri, to_uri).await
    }

    async fn delete(&self, uri: &str) -> StorageResult<()> {
        self.counts.mutation_calls.fetch_add(1, Ordering::Relaxed);
        self.counts.delete.fetch_add(1, Ordering::Relaxed);
        self.inner.delete(uri).await
    }

    async fn list_dir(&self, dir_uri: &str) -> StorageResult<Vec<String>> {
        self.counts.list_dir.fetch_add(1, Ordering::Relaxed);
        self.inner.list_dir(dir_uri).await
    }

    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: ListDirBounds,
    ) -> StorageResult<Vec<String>> {
        self.counts.list_dir.fetch_add(1, Ordering::Relaxed);
        self.inner
            .list_dir_bounded(dir_uri, matching_suffix, bounds)
            .await
    }

    async fn read_text_versioned(&self, uri: &str) -> StorageResult<(String, String)> {
        self.counts
            .read_text_versioned
            .fetch_add(1, Ordering::Relaxed);
        self.inner.read_text_versioned(uri).await
    }

    async fn read_text_versioned_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<(String, String)>> {
        self.counts
            .read_text_versioned
            .fetch_add(1, Ordering::Relaxed);
        self.inner
            .read_text_versioned_if_exists_bounded(uri, max_bytes)
            .await
    }

    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> StorageResult<Option<String>> {
        self.counts.mutation_calls.fetch_add(1, Ordering::Relaxed);
        self.inner
            .write_text_if_match(uri, contents, expected_version)
            .await
    }

    async fn delete_prefix(&self, prefix_uri: &str) -> StorageResult<()> {
        self.counts.mutation_calls.fetch_add(1, Ordering::Relaxed);
        self.inner.delete_prefix(prefix_uri).await
    }
}

#[cfg(test)]
mod overlap_probe_tests {
    use super::*;

    /// On a busy host every blocking step of a call can be done before it is polled, so
    /// the call finishes in one poll. These calls do nothing, which is that case at its
    /// shortest.
    #[tokio::test]
    async fn calls_that_finish_in_one_poll_still_count_as_overlapping() {
        let probes = StageWriteProbes::rendezvous(3);
        let call = || async { drop(enter_stage_write_probe().await) };
        with_stage_write_probes(probes.clone(), async {
            tokio::join!(call(), call(), call(), call())
        })
        .await;
        assert_eq!((probes.entered(), probes.peak_in_flight()), (4, 3));
    }
}

#[cfg(test)]
mod merge_timing_phase_tests {
    use super::*;

    #[test]
    fn all_lists_every_phase_in_counter_order() {
        for (index, phase) in MergeTimingPhase::ALL.into_iter().enumerate() {
            assert_eq!(phase.index(), index);
        }
    }

    #[tokio::test]
    async fn timing_spans_record_only_when_explicitly_finished() {
        assert!(
            start_merge_timing(MergeTimingPhase::TableWalk)
                .active
                .is_none()
        );

        let probes = MergeWriteProbes::default();
        with_merge_write_probes(probes.clone(), async {
            start_merge_timing(MergeTimingPhase::TableWalk).finish();
            drop(start_merge_timing(MergeTimingPhase::TableWalk));
        })
        .await;

        assert_eq!(probes.table_walk_interval_count(), 1);
        let readings = probes.merge_timing_snapshot();
        assert_eq!(readings.len(), MergeTimingPhase::COUNT);
        let table_walk = readings
            .iter()
            .find(|reading| reading.phase == "TableWalk")
            .expect("TableWalk timing reading");
        assert_eq!(table_walk.interval_count, 1);
    }
}
