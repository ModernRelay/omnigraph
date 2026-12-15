//! Storage trait surface — MR-793.
//!
//! `TableStorage` is the engine-internal trait that exposes the
//! staged-write primitives (`stage_keyed_write`, `stage_overwrite`,
//! `stage_delete`, `stage_create_indices`) separately from their commit.
//! Graph-table effects commit detached before one manifest publication;
//! staging never advances Lance HEAD.
//!
//! `delete_where` was the final data-write residual until MR-A: Lance 7.0's
//! `DeleteBuilder::execute_uncommitted` (#6658) made delete a staged write
//! (`TableStorage::stage_delete` → `commit_staged`), so delete no longer
//! advances Lance HEAD inline. Pinned Lance's public full-table index
//! `execute_uncommitted` shape now does the same for BTREE, FTS, and vector
//! index builds. There is no separate inline-commit storage surface left.
//!
//! The forbidden-API guard test catches direct lance::* misuse outside the
//! storage layer.
//!
//! ## Sealed
//!
//! `TableStorage` is `: sealed::Sealed`.
//! Only types in this crate can implement them, so a downstream crate
//! cannot subvert the contract by providing its own impl.
//!
//! ## Opaque handles
//!
//! `SnapshotHandle` and `StagedHandle` wrap `lance::Dataset` and
//! `StagedWrite` respectively. Their inner Lance types are
//! `pub(crate)` — engine code outside `table_store` cannot reach
//! through. This aligns with the storage-boundary invariant:
//! `lance::Dataset` does not appear in trait signatures.
//!
//! ## Migration status
//!
//! Phases 1a / 2 / 4 / 5 / 6 landed in MR-793 PR #70 (trait scaffolding,
//! staged primitives, migration of `ensure_indices` / `branch_merge` /
//! `schema_apply` onto the staged surface). Phase 1b (call-site
//! conversion) and Phase 9 landed in MR-854, which made `db.storage()`
//! staged-only. The exact EnsureIndices adapter later retired the final
//! inline-commit residual. Phase 8 (index reconciler) is tracked as MR-848.

pub(crate) use omnigraph_core::lance_clone;

use std::fmt::Debug;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::prelude::Expr;
use lance::Dataset;
use lance::dataset::scanner::{ColumnOrdering, DatasetRecordBatchStream};
use omnigraph_compiler::SystemColumns;

use crate::db::{DatasetEntry, Snapshot};
use crate::error::{OmniError, Result};
use crate::table_store::{
    ExternalBlobPreflight, ID_SCAN_BATCH_BYTES, ID_SCAN_BATCH_ROWS, MaintenanceBudget,
    OverwriteChunk, RefreshedIndex, StagedTransactionIdentity, StagedWrite, TableState, TableStore,
    UpdateMatchRequest, UpdateMatches,
};

/// One fenced merge chunk is bounded in both rows and materialized Arrow
/// bytes. The byte ceiling bounds the staging adapter; the row ceiling
/// prevents pathological tiny-row filter expressions and keeps evidence
/// repeatable. Callers must also bound parsing/materialization before this
/// final Arrow-sized check. The byte ceiling is also the size of three separate
/// operation-wide allowances: retained keyed batches across tables, the keyed
/// parse estimate, and the removed-ID collection.
pub(crate) const KEYED_WRITE_MAX_ROWS: usize = 8192;
pub(crate) const KEYED_WRITE_MAX_BYTES: u64 = 32 * 1024 * 1024;

/// Immutable allowance captured from the effective session once per operation.
/// Each existing row, payload, parser and removed-id account has this ceiling;
/// the accounts remain independent and keep their original scopes. Strict
/// inserts and overwrites also use it as each native file writer's accumulation
/// target, which can overshoot and is not a total memory ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WriteBudget(u64);

impl WriteBudget {
    pub(crate) fn from_settings(settings: &omnigraph_compiler::settings::SessionSettings) -> Self {
        Self(settings.write_max_bytes())
    }

    pub(crate) fn bytes(self) -> u64 {
        self.0
    }

    pub(crate) fn check(self, resource: impl Into<String>, actual: u64) -> Result<()> {
        if actual > self.0 {
            return Err(OmniError::resource_limit(resource, self.0, actual));
        }
        Ok(())
    }
}

impl Default for WriteBudget {
    fn default() -> Self {
        Self::from_settings(&omnigraph_compiler::settings::SessionSettings::default())
    }
}

/// The operation-wide sibling of the per-table row-data ceiling. Arrow
/// bookkeeping and shared buffers retain their conservative accounting;
/// logical Blob payload buffers have a separate allowance.
pub(crate) fn retained_keyed_bytes(
    current: u64,
    additional: u64,
    budget: WriteBudget,
) -> Result<u64> {
    let actual = current
        .checked_add(additional)
        .ok_or_else(|| OmniError::manifest_internal("retained keyed batch byte count overflow"))?;
    budget.check("retained keyed batch bytes per operation", actual)?;
    Ok(actual)
}

pub(crate) fn retain_keyed_batch(
    current: u64,
    batch: &RecordBatch,
    budget: WriteBudget,
) -> Result<u64> {
    retained_keyed_bytes(
        current,
        crate::table_store::write_batch_bytes(batch)?.rows,
        budget,
    )
}

/// One allowance per mutation (all tables and cascades) or load (all replacement
/// removals): each removed id is charged its UTF-8 bytes plus one String slot before
/// the copy. Native scan batches, predicate copies and validation state are outside it.
#[derive(Default)]
pub(crate) struct DeletedIdBudget {
    bytes: u64,
    budget: WriteBudget,
}

impl DeletedIdBudget {
    pub(crate) fn new(budget: WriteBudget) -> Self {
        Self { bytes: 0, budget }
    }

    pub(crate) fn retain(&mut self, id: &str) -> Result<()> {
        let bytes = id
            .len()
            .checked_add(std::mem::size_of::<String>())
            .and_then(|bytes| u64::try_from(bytes).ok())
            .and_then(|bytes| self.bytes.checked_add(bytes))
            .ok_or_else(|| {
                OmniError::manifest_internal("retained removed-id byte count overflow")
            })?;
        self.budget
            .check("retained removed-id bytes per operation", bytes)?;
        self.bytes = bytes;
        Ok(())
    }
}

/// Scheduler I/O buffer of every batched managed Blob read; Lance's default is
/// 32 MiB times the store's I/O parallelism. Lance plans the reads in
/// request-order batches no larger than this, a larger value alone, and reads a
/// batch when the stream reaches it, so a reader that takes values one at a
/// time holds one batch of read-ahead.
pub(crate) const BLOB_READ_IO_BUFFER_BYTES: u64 = 8 * 1024 * 1024;

/// Resources a mutation already retains before a pending-aware update scan:
/// `rows` on the scanned table, `bytes` and `payload_bytes` across every table.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PendingUsage {
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
    pub(crate) payload_bytes: u64,
}

/// Which columns of a stored row are still needed. A sparse load may
/// replace a Blob on one row and need the very same column on another.
pub(crate) enum PendingProjection<'a> {
    ReplaceBlobs(&'a [&'a str]),
    Upsert {
        rows: std::collections::HashMap<&'a str, usize>,
        supplied: Vec<(&'a str, &'a arrow_array::BooleanArray)>,
    },
}

/// Resource budget for a pending-aware keyed scan that will feed one mutation
/// table transaction.
///
/// `initial.rows` accounts for batches already accumulated on this table;
/// `initial.bytes` accounts for every table already retained by the graph
/// mutation. A later `update` allocates another full-row batch before the
/// end-of-query dedupe, so its matched committed/pending view must fit in the
/// remaining operation byte budget rather than receiving a fresh 32-MiB
/// allowance per table. Keeping this value on the sealed storage boundary
/// makes the bounded streaming scan part of the only production
/// read-modify-write path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingScanBudget {
    pub(crate) table_key: String,
    pub(crate) initial: PendingUsage,
    pub(crate) write_budget: WriteBudget,
}

impl PendingScanBudget {
    pub(crate) fn new(
        table_key: impl Into<String>,
        initial: PendingUsage,
        write_budget: WriteBudget,
    ) -> Self {
        Self {
            table_key: table_key.into(),
            initial,
            write_budget,
        }
    }
}

// ─── sealed module ──────────────────────────────────────────────────────────

pub(crate) mod sealed {
    /// Sealed marker — only types defined in `omnigraph-engine` can
    /// implement `TableStorage`. Combined with the trait being the only
    /// route to write APIs from engine code, this gives type-system
    /// enforcement of the staged-write invariant.
    pub trait Sealed {}

    impl Sealed for crate::table_store::TableStore {}
}

/// One physical index artifact to include in a staged table-level index
/// transaction.
///
/// A non-empty slice of these specs is built against one pinned Lance dataset
/// version and published by [`TableStorage::stage_create_indices`] as one
/// transaction. The type deliberately describes only the full-table shapes
/// OmniGraph owns today; generic prebuilt/multi-segment publication remains
/// outside this storage contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexBuildSpec {
    /// `name: None` uses Lance's default name, starting at `{column}_idx` and
    /// avoiding other index kinds already present in the pinned dataset.
    /// Same-column companion builds in one staged batch still need an explicit
    /// name: independent builders cannot see each other's uncommitted names.
    /// Replacement remains by name, not kind (pinned by
    /// `lance_surface_guards::index_default_names_distinguish_kinds_and_replacement_is_by_name`).
    BTree {
        column: String,
        name: Option<String>,
    },
    /// A BITMAP, LABEL_LIST or NGRAM index (a BTREE is [`Self::BTree`]),
    /// named `{column}_{family}` so it never collides with a companion built
    /// on the same column in the same batch.
    Scalar {
        column: String,
        family: omnigraph_core::dataset_index::ScalarIndexFamily,
    },
    FullText {
        column: String,
        analysis: FullTextBuild,
    },
    /// An IVF_FLAT index built for the column's declared distance; it
    /// replaces every vector index on the column.
    Vector {
        column: String,
        distance: omnigraph_compiler::schema::vector::VectorDistance,
    },
}

/// The analysis a full-text segment is built with: the profile the column's
/// accepted schema applies (`english_v1` where it names none) and the
/// fingerprint the segment's certificate records
/// (the GQ 3 RFC, section 4). Both are required, so no segment
/// is built without the fingerprint its certificate needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FullTextBuild {
    pub profile: omnigraph_compiler::schema::analysis::AnalyzerProfile,
    pub fingerprint: String,
}

#[cfg(test)]
impl FullTextBuild {
    /// `english_v1` with a fixed fingerprint, for a test that builds an index
    /// outside a catalog.
    pub(crate) fn for_test() -> Self {
        Self {
            profile: omnigraph_compiler::schema::analysis::AnalyzerProfile::EnglishV1,
            fingerprint: "sha256:test".to_string(),
        }
    }
}

/// One column carrying a declared full-text index, with its analysis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FullTextColumn {
    pub column: String,
    pub analysis: FullTextBuild,
}

impl IndexBuildSpec {
    /// The column the index covers and the kind's display name.
    pub(crate) fn column_and_kind(&self) -> (&str, &'static str) {
        match self {
            Self::BTree { column, .. } => (column, "BTREE"),
            Self::Scalar { column, family } => (column, family.as_str()),
            Self::FullText { column, .. } => (column, "FTS"),
            Self::Vector { column, .. } => (column, "Vector"),
        }
    }

    /// The Lance index kind this specification builds.
    pub(crate) fn index_type(&self) -> lance_index::IndexType {
        match self {
            Self::BTree { .. } => lance_index::IndexType::BTree,
            Self::Scalar { family, .. } => family.index_type(),
            Self::FullText { .. } => lance_index::IndexType::Inverted,
            Self::Vector { .. } => lance_index::IndexType::Vector,
        }
    }
}

/// A staged index reconciliation
/// ([`TableStorage::stage_index_reconciliation`]): the batch to commit
/// detached, if any index had work, the lagging indexes it rebuilds whole,
/// and the vector columns whose index could not be trained, with the reason.
pub struct IndexReconciliation {
    pub staged: Option<StagedHandle>,
    pub refreshed: Vec<RefreshedIndex>,
    pub skipped: Vec<(String, String)>,
}

/// Logical semantics for an RFC-023 keyed write.
///
/// The storage adapter, rather than its callers, maps these modes onto Lance's
/// merge-insert actions.  This keeps `id` as the only expressible key and
/// prevents a caller from accidentally weakening strict insert into upsert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyedWriteSemantics {
    /// Insert every source row and reject an `id` already present at the pinned
    /// base.  A proven pre-existing match surfaces `OmniError::KeyConflict`.
    StrictInsert,
    /// Insert new ids and replace the full row for ids already present.
    Upsert,
    /// Replace full rows only for ids already proven present by a coherent
    /// merge classification. Missing ids are an internal read-set change,
    /// never inserts.
    KnownPresentUpdate,
    /// Replace only the source's columns of ids already proven present, in
    /// the fragments that hold them (Lance `RewriteColumns`): the batch is
    /// `id` plus the patched columns, none a Blob, and every other column
    /// keeps its stored bytes. An `update` stages it when
    /// [`TableStorage::scan_update_matches`] selects a column patch. Missing
    /// ids are an internal read-set change, never inserts.
    KnownPresentColumnPatch,
}

/// One exact chunk admitted to the join-free strict-insert adapter by the
/// branch-merge provenance proof.
///
/// The batch is owned by this opaque capability instead of travelling beside a
/// reusable zero-sized token. Construction binds it to the current target
/// version and complete physical schema, so an accidental in-crate reuse
/// against another table/version cannot reach Lance staging. Downstream users
/// cannot construct it because the storage trait is sealed and the constructor
/// remains crate-private; the structural protocol test pins the one production
/// mint site to the verified branch-merge path.
#[derive(Debug)]
pub struct ProvenInsertChunk {
    table_key: String,
    batch: RecordBatch,
    expected_target_version: u64,
    expected_schema_preorder_ids: Vec<u32>,
    expected_stable_row_ids: bool,
    chunk_index: usize,
}

impl ProvenInsertChunk {
    pub(crate) fn from_verified_history(
        target: &SnapshotHandle,
        table_key: &str,
        batch: RecordBatch,
        chunk_index: usize,
    ) -> Result<Self> {
        let expected_schema_preorder_ids = target
            .dataset()
            .schema()
            .fields_pre_order()
            .map(|field| {
                u32::try_from(field.id).map_err(|_| {
                    OmniError::manifest_internal(format!(
                        "proven insert chunk encountered negative field id {}",
                        field.id
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            table_key: table_key.to_string(),
            batch,
            expected_target_version: target.version(),
            expected_schema_preorder_ids,
            expected_stable_row_ids: target.uses_stable_row_ids(),
            chunk_index,
        })
    }

    pub(crate) fn into_parts(self) -> (String, RecordBatch, u64, Vec<u32>, bool, usize) {
        (
            self.table_key,
            self.batch,
            self.expected_target_version,
            self.expected_schema_preorder_ids,
            self.expected_stable_row_ids,
            self.chunk_index,
        )
    }
}

// ─── opaque handles ────────────────────────────────────────────────────────

/// Opaque handle to a snapshot of a single sub-table dataset at a
/// specific version.
///
/// Engine code normally holds `SnapshotHandle` and passes it back to
/// `TableStorage` methods. The inner field is private. A small set of
/// `pub(crate)` accessors remains for the trait implementation and explicitly
/// registered read/maintenance exceptions; `tests/forbidden_apis.rs` pins
/// every call site by file and count.
#[derive(Debug, Clone)]
pub struct SnapshotHandle {
    inner: Arc<Dataset>,
}

impl SnapshotHandle {
    /// Construct from a Lance dataset. `pub(crate)` for the storage
    /// implementation and explicitly registered writer bridges.
    pub(crate) fn new(ds: Dataset) -> Self {
        Self {
            inner: Arc::new(ds),
        }
    }

    /// Borrow the underlying Lance dataset. Calls outside this module are
    /// enumerated as read-only or maintenance exceptions by the protocol guard.
    pub(crate) fn dataset(&self) -> &Dataset {
        &self.inner
    }

    /// Take ownership of the inner `Arc<Dataset>`. Used by the `TableStorage`
    /// impl for staged commits and by the registered read-only blob accessor.
    ///
    /// Performance note: callers consume the returned `Arc` via
    /// `Arc::try_unwrap(...).unwrap_or_else(|arc| (*arc).clone())`. The
    /// fast path (no clone) only fires when the snapshot is single-ref
    /// — i.e. the caller dropped every other `SnapshotHandle` clone
    /// before calling. Holding parallel clones (e.g. across an `await`
    /// point or stashed in a struct) forces a deep `Dataset` clone on
    /// every mutating op. Engine callers should pass `SnapshotHandle`
    /// by value into the mutating method, not keep a side copy.
    pub(crate) fn into_arc(self) -> Arc<Dataset> {
        self.inner
    }

    /// Take ownership of the inner `Dataset` by unwrapping the `Arc`
    /// (or cloning if the snapshot is shared). `pub(crate)` — used only by
    /// Optimize's registered physical-maintenance paths, which must hand
    /// `&mut Dataset` to Lance compaction APIs
    /// that the `TableStorage` trait does not (and should not)
    /// surface. Engine code that participates in the staged-write
    /// invariant must stay on the trait methods.
    ///
    /// Single-ref invariant: same fast-path/clone behavior as
    /// `into_arc` — see that method's doc. Drop sibling
    /// `SnapshotHandle` clones before calling.
    pub(crate) fn into_dataset(self) -> Dataset {
        Arc::try_unwrap(self.inner).unwrap_or_else(|arc| (*arc).clone())
    }

    // ── public, lance-free accessors ──

    /// Current Lance manifest version of the snapshot.
    pub fn version(&self) -> u64 {
        self.inner.version().version
    }

    /// Whether the underlying dataset uses stable row IDs.
    pub fn uses_stable_row_ids(&self) -> bool {
        self.inner.manifest.uses_stable_row_ids()
    }
}

/// Opaque handle to a staged Lance transaction (data write or scalar
/// index build) that has not yet advanced HEAD.
///
/// Produced by `TableStorage::stage_*`, consumed by
/// `TableStorage::commit_staged`. Carries the underlying `StagedWrite`
/// (transaction + commit metadata + read-your-writes deltas) behind
/// `pub(crate)`.
#[derive(Debug, Clone)]
pub struct StagedHandle {
    inner: StagedWrite,
}

impl StagedHandle {
    pub(crate) fn new(staged: StagedWrite) -> Self {
        Self { inner: staged }
    }

    /// Take ownership of the inner `StagedWrite`. Used by `commit_staged`.
    pub(crate) fn into_staged(self) -> StagedWrite {
        self.inner
    }

    /// Lance transaction identity captured when this effect was staged.
    pub fn transaction_identity(&self) -> StagedTransactionIdentity {
        self.inner.transaction_identity()
    }

    /// Rows a `stage_delete` removes, as Lance's delete scan counted them;
    /// see `StagedWrite::deleted_rows`.
    pub(crate) fn deleted_rows(&self) -> Option<u64> {
        self.inner.deleted_rows()
    }

    /// Record the ids a staged delete removes on its transaction; see
    /// `StagedWrite::record_deleted_ids`.
    pub(crate) async fn record_deleted_ids(&mut self, ds: &Dataset, ids: &[String]) -> Result<()> {
        self.inner.record_deleted_ids(ds, ids).await
    }
}

/// Result of the no-conflict-retry linear commit path. `is_exact` checks both
/// transaction identity and achieved version: Lance's initial
/// conflict-resolution pass can preserve `(read_version, uuid)` while
/// committing at a later version. The table effect is durable when that
/// happens, so the caller must not treat the outcome as effect-free.
#[derive(Debug)]
pub struct ExactCommitOutcome {
    snapshot: SnapshotHandle,
    planned_transaction: StagedTransactionIdentity,
    committed_transaction: StagedTransactionIdentity,
}

impl ExactCommitOutcome {
    pub fn is_exact(&self) -> bool {
        self.planned_transaction == self.committed_transaction
            && self.snapshot.version() == self.planned_transaction.read_version + 1
    }

    pub fn into_snapshot(self) -> SnapshotHandle {
        self.snapshot
    }
}

/// Helper: clone the inner `StagedWrite` out of each `StagedHandle` and
/// collect into a `Vec<StagedWrite>` for handing to
/// `TableStore::stage_append`'s `prior_stages` parameter. The result is
/// owned (not borrowed) — callers that already had a `&[StagedHandle]`
/// pay a clone cost per element. `StagedWrite::clone` is cheap because
/// `Transaction`, commit metadata, and `Vec<Fragment>` are shallow-clone
/// friendly.
// Staged-write helper retained alongside the sealed storage surface (it
// adapts `StagedHandle`s for `stage_append`'s `prior_stages`).
#[allow(dead_code)]
pub(crate) fn staged_handles_as_writes(handles: &[StagedHandle]) -> Vec<StagedWrite> {
    handles.iter().map(|h| h.inner.clone()).collect()
}

// ─── TableStorage trait ────────────────────────────────────────────────────

/// Engine-internal trait covering every Lance dataset operation an
/// `omnigraph` engine call site might perform.
///
/// `TableStore` is the only `impl`. The trait is sealed; the inline
/// Lance APIs are not reachable through trait dispatch. New writers that
/// might advance Lance HEAD MUST add a staged-shape method here.
// Sealed storage surface: the trait defines the full staged-write
// vocabulary, so not every method has a caller. Pinned by name in
// tests/forbidden_apis.rs — deleting one shrinks the audited gateway.
#[allow(dead_code)]
#[async_trait]
pub trait TableStorage: sealed::Sealed + Send + Sync + Debug {
    // ── Snapshot opens (no HEAD advance) ────────────────────────────────

    async fn open_snapshot_at_entry(&self, entry: &DatasetEntry) -> Result<SnapshotHandle>;

    async fn open_snapshot_at_table(
        &self,
        snapshot: &Snapshot,
        table_key: &str,
    ) -> Result<SnapshotHandle>;

    async fn open_dataset_head(
        &self,
        dataset_uri: &str,
        branch: Option<&str>,
    ) -> Result<SnapshotHandle>;

    /// Validate an original empty create and compare its complete physical schema.
    async fn validate_initial_empty_table(
        &self,
        snapshot: &SnapshotHandle,
        desired: &SchemaRef,
    ) -> Result<bool>;

    /// Native identity of the branch backing an already-open snapshot. Branch
    /// merge uses it to bind a proven source interval and its target to the
    /// exact native ref incarnation, closing delete/recreate ABA.
    async fn branch_identifier(
        &self,
        snapshot: &SnapshotHandle,
    ) -> Result<lance::dataset::refs::BranchIdentifier>;

    /// Idempotent branch-tree reclaim used by the best-effort fork cleanup
    /// under branch delete (`db/omnigraph.rs::cleanup_deleted_branch_tables`)
    /// and by the orphan-fork reconciler in `optimize`. Beta.21 makes an
    /// already-absent native branch/ref tree a success; OmniGraph additionally
    /// normalizes a raced `RefNotFound` / `NotFound` from the non-atomic native
    /// branch-contents delete. A still-referenced branch (`RefConflict`) or live
    /// physical path-child remains an error.
    async fn force_delete_branch(&self, dataset_uri: &str, branch: &str) -> Result<()>;

    /// List the named Lance branches present on the dataset at `dataset_uri`.
    /// The `cleanup` orphan reconciler diffs this against the manifest
    /// branch set to find orphaned per-table forks. `main`/default is not a
    /// named branch and never appears here.
    async fn list_native_branches(&self, dataset_uri: &str) -> Result<Vec<String>>;

    fn ensure_expected_version(
        &self,
        snapshot: &SnapshotHandle,
        table_key: &str,
        expected_version: u64,
    ) -> Result<()>;

    // ── Reads (no HEAD advance) ────────────────────────────────────────

    async fn scan(
        &self,
        snapshot: &SnapshotHandle,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
    ) -> Result<Vec<RecordBatch>>;

    async fn scan_with_row_id(
        &self,
        snapshot: &SnapshotHandle,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
    ) -> Result<Vec<RecordBatch>>;

    /// Stream under the typed filter built from a GQ test; no SQL text is
    /// rendered. Scanner sizing is a soft hint; consumers admit retained data.
    async fn scan_filtered(
        &self,
        snapshot: &SnapshotHandle,
        projection: Option<&[&str]>,
        filter: Expr,
    ) -> Result<DatasetRecordBatchStream>;

    /// [`Self::scan_filtered`] with Lance's `_rowaddr` as the last output
    /// column: the exact rows a later [`Self::stage_delete_rows`] on the same
    /// snapshot removes. `None` filter reads every row; `fragments` limits
    /// the scan to those fragments (`None`: the whole table).
    async fn scan_filtered_row_addrs(
        &self,
        snapshot: &SnapshotHandle,
        projection: &[&str],
        filter: Option<Expr>,
        fragments: Option<Vec<lance_table::format::Fragment>>,
    ) -> Result<DatasetRecordBatchStream>;

    async fn scan_batches(&self, snapshot: &SnapshotHandle) -> Result<Vec<RecordBatch>>;

    async fn count_rows(&self, snapshot: &SnapshotHandle, filter: Option<String>) -> Result<usize>;

    async fn count_rows_with_staged(
        &self,
        snapshot: &SnapshotHandle,
        staged: &[StagedHandle],
        filter: Option<String>,
    ) -> Result<usize>;

    async fn scan_with_staged(
        &self,
        snapshot: &SnapshotHandle,
        staged: &[StagedHandle],
        projection: Option<&[&str]>,
        filter: Option<&str>,
    ) -> Result<Vec<RecordBatch>>;

    async fn scan_with_pending(
        &self,
        snapshot: &SnapshotHandle,
        pending: &[RecordBatch],
        pending_schema: Option<SchemaRef>,
        projection: Option<&[&str]>,
        filter: Option<Expr>,
        key_column: Option<&str>,
        budget: PendingScanBudget,
    ) -> Result<Vec<RecordBatch>>;

    /// Blob-aware sibling of `scan_with_pending` for mutation updates; see
    /// `TableStore::scan_with_pending_materialized_blobs`. Never fetch or
    /// authorize a Blob payload the caller replaces.
    async fn scan_with_pending_materialized_blobs(
        &self,
        snapshot: &SnapshotHandle,
        pending: &[RecordBatch],
        pending_schema: Option<SchemaRef>,
        filter: Option<Expr>,
        key_column: Option<&str>,
        projection: PendingProjection<'_>,
        budget: PendingScanBudget,
    ) -> Result<Vec<RecordBatch>>;

    /// Select an `update`'s matched rows and its write mode; see
    /// `TableStore::scan_update_matches`. The caller holds no pending row of
    /// the table.
    async fn scan_update_matches(
        &self,
        snapshot: &SnapshotHandle,
        request: &UpdateMatchRequest,
        filter: Expr,
        budget: PendingScanBudget,
    ) -> Result<UpdateMatches>;

    async fn first_row_id_for_filter(
        &self,
        snapshot: &SnapshotHandle,
        filter: Expr,
        system_columns: SystemColumns,
    ) -> Result<Option<u64>>;

    /// Return one exact source id already present in this manifest-pinned
    /// table image. RFC-023 uses this after an effect-free substrate conflict
    /// to distinguish a logical duplicate from unrelated physical movement.
    async fn first_existing_id(
        &self,
        snapshot: &SnapshotHandle,
        source_ids: &[String],
        system_columns: SystemColumns,
    ) -> Result<Option<String>>;

    async fn table_state(&self, dataset_uri: &str, snapshot: &SnapshotHandle)
    -> Result<TableState>;

    /// Stage a first-touch dataset creation. This may write unreferenced data
    /// files, but no Lance manifest/HEAD exists until
    /// [`Self::commit_staged_create_exact`] succeeds.
    async fn stage_create(&self, dataset_uri: &str, batch: RecordBatch) -> Result<StagedHandle>;

    /// RFC 0067: stage one detached-ready compaction rewrite of the pinned
    /// base from `plan`, the plan `TableStore::plan_table_compaction` made
    /// for that base, or `None` when it has no task. Its tasks run within
    /// `limit`, the run's shared budget of heavy steps.
    async fn stage_compaction(
        &self,
        snapshot: &SnapshotHandle,
        plan: lance::dataset::optimize::CompactionPlan,
        limit: &crate::table_store::MaintenanceBudget,
    ) -> Result<Option<(StagedHandle, lance::dataset::optimize::CompactionMetrics)>>;

    /// #721: stage one detached-ready rewrite of exactly the named
    /// fragments, deletions materialized, or `None` when none is named. See
    /// `TableStore::stage_fragment_rewrite`.
    async fn stage_fragment_rewrite(
        &self,
        snapshot: &SnapshotHandle,
        fragment_ids: &[u64],
    ) -> Result<Option<StagedHandle>>;

    /// RFC 0067: stage one detached-ready fold of every foldable index whose
    /// coverage lags the fragments, each rebuilt whole under its name; `None`
    /// when every index is current. The second value names the vector
    /// columns whose index could not be trained. The builds count against
    /// `limit`, which the maintenance pass owns.
    async fn stage_index_fold(
        &self,
        snapshot: &SnapshotHandle,
        limit: &MaintenanceBudget,
    ) -> Result<(Option<StagedHandle>, Vec<(String, String)>)>;

    /// Stage, as one detached-ready `CreateIndex`, the declared indexes the
    /// table lacks (`specs`) and the whole rebuild of every lagging foldable
    /// index; `staged` is `None` when neither has work.
    async fn stage_index_reconciliation(
        &self,
        snapshot: &SnapshotHandle,
        specs: &[IndexBuildSpec],
        limit: &MaintenanceBudget,
    ) -> Result<IndexReconciliation>;

    /// Atomically create version 1 from a staged read-version-0 transaction.
    /// Lance conflict retries are disabled so a concurrently-created dataset
    /// is rejected rather than overwritten.
    async fn commit_staged_create_exact(
        &self,
        dataset_uri: &str,
        staged: StagedHandle,
    ) -> Result<ExactCommitOutcome>;

    // ── Staged writes (no HEAD advance) ────────────────────────────────

    /// Resolve bounded keyed-source inputs that require pre-stage I/O (today,
    /// absolute blob URIs) without writing Lance files or advancing HEAD.
    /// Deferred first-touch writers call this before their fork because the
    /// target ref needed by `stage_keyed_write` does not exist yet.
    async fn prepare_keyed_write_batch(
        &self,
        table_key: &str,
        batch: RecordBatch,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<RecordBatch>;

    /// Authorize and probe the complete operation's distinct external Blob
    /// sources before any participant writes staged files.
    async fn preflight_external_blob_uris(&self, uris: &[String]) -> Result<ExternalBlobPreflight>;

    /// Materialize one keyed source batch from an operation-wide preflight
    /// proof without repeating source HEAD requests.
    async fn prepare_keyed_write_batch_with_preflight(
        &self,
        table_key: &str,
        batch: RecordBatch,
        preflight: &ExternalBlobPreflight,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<RecordBatch>;

    /// Rewrite retained Overwrite URI cells to the exact normalized targets
    /// admitted by an operation-wide preflight, without reading payloads.
    fn prepare_overwrite_blob_references_with_preflight(
        &self,
        table_key: &str,
        batch: RecordBatch,
        preflight: &ExternalBlobPreflight,
        system_columns: SystemColumns,
    ) -> Result<RecordBatch>;

    /// Validate the physical key contract shared by every v6 graph-table
    /// write batch: exact Utf8 `id`, no nulls, and no duplicate ids within the
    /// batch. Callers preparing a deferred first-touch or Overwrite plan must
    /// invoke this before a native branch ref is created.
    fn validate_keyed_write_batch(
        &self,
        table_key: &str,
        batch: &RecordBatch,
        system_columns: SystemColumns,
    ) -> Result<()>;

    #[cfg(test)]
    async fn stage_append(
        &self,
        snapshot: &SnapshotHandle,
        batch: RecordBatch,
        prior_stages: &[StagedHandle],
    ) -> Result<StagedHandle>;

    /// Stage one RFC-023 fenced keyed write from an in-memory batch.
    ///
    /// This production adapter accepts only the graph `id` key and checks that
    /// the target dataset declares exactly that unenforced primary key.
    /// Insertion-capable Upsert forces Lance's filter-bearing non-index route;
    /// known-present update-only staging may use the indexed route because
    /// `DoNothing` makes insertion structurally unreachable.
    async fn stage_keyed_write(
        &self,
        snapshot: SnapshotHandle,
        table_key: &str,
        batch: RecordBatch,
        semantics: KeyedWriteSemantics,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<StagedHandle>;

    /// Stage a provenance-proven strict insert without re-running Lance's
    /// target merge join or exact target-membership preflight. The caller's
    /// complete durable absence proof and final target-incarnation/baseline
    /// gates discharge that repeated lookup. The adapter commits a Lance
    /// `Update` carrying the inserted-row key filter, so concurrent key
    /// conflicts remain loud.
    async fn stage_proven_strict_insert(
        &self,
        snapshot: SnapshotHandle,
        chunk: ProvenInsertChunk,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<StagedHandle>;

    /// Blob-aware full-row stream with an explicit batch ceiling. Branch
    /// adoption uses this to turn a large all-new delta into an exact chain of
    /// bounded fenced writes instead of one delta-wide hash join.
    async fn scan_stream_for_rewrite_bounded(
        &self,
        source: &SnapshotHandle,
        batch_rows: usize,
        batch_bytes: u64,
    ) -> Result<SendableRecordBatchStream>;

    /// Stream only the proven rows of a pure-insert source interval (`source`
    /// pinned at its end) as bounded full-row batches for the strict keyed
    /// writer; read-only, it writes no files and advances no HEAD.
    async fn scan_proven_insert_delta_bounded(
        &self,
        source: &SnapshotHandle,
        table_key: &str,
        interval: &crate::table_store::ProvenInsertInterval,
        external_preflight: &ExternalBlobPreflight,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<SendableRecordBatchStream>;

    async fn commit_staged(
        &self,
        snapshot: SnapshotHandle,
        staged: StagedHandle,
    ) -> Result<SnapshotHandle>;

    /// Commit one staged effect with Lance conflict retries disabled and expose
    /// the transaction identity that actually landed. Other linear callers
    /// retain `commit_staged`.
    async fn commit_staged_exact(
        &self,
        snapshot: SnapshotHandle,
        staged: StagedHandle,
    ) -> Result<ExactCommitOutcome>;

    /// The commits from `current` down to `captured_version` when every one
    /// leaves the table's rows unchanged (`table_store::row_preserving_chain`).
    async fn row_preserving_chain(
        &self,
        current: &SnapshotHandle,
        captured_version: u64,
    ) -> Result<Option<crate::table_store::RowPreservingChain>>;

    /// Carry a staged effect prepared on `base` over a row-preserving chain
    /// to `current` with Lance's conflict resolver
    /// (`table_store::rebase_staged_write`). Writes nothing.
    async fn rebase_staged_write(
        &self,
        base: &SnapshotHandle,
        staged: StagedHandle,
        current: &SnapshotHandle,
        chain: &crate::table_store::RowPreservingChain,
    ) -> Result<std::result::Result<StagedHandle, String>>;

    /// RFC 0067: commit one staged effect as a detached version, stamped
    /// with the authority it was staged against, declaring every full-text
    /// column of `declared_full_text` the version holds no segment for
    /// (`TableStore::commit_staged_detached`).
    async fn commit_staged_detached(
        &self,
        snapshot: SnapshotHandle,
        staged: StagedHandle,
        witness: &crate::table_store::StagingWitness,
        declared_full_text: &[FullTextColumn],
    ) -> Result<(
        SnapshotHandle,
        crate::table_store::StagedTransactionIdentity,
    )>;

    /// Commit, detached under `witness`, an untrained full-text segment for
    /// every column of `columns` the version holds no segment for
    /// (`TableStore::commit_full_text_declarations`).
    async fn commit_full_text_declarations(
        &self,
        snapshot: SnapshotHandle,
        columns: &[FullTextColumn],
        witness: &crate::table_store::StagingWitness,
    ) -> Result<
        Option<(
            SnapshotHandle,
            crate::table_store::StagedTransactionIdentity,
        )>,
    >;

    /// Commit, detached under `witness`, the replacement of every full-text
    /// segment of each column of `columns` by one untrained segment built
    /// with the column's analysis (`TableStore::commit_full_text_redeclarations`):
    /// the effect of a schema apply that changes a column's analyzer.
    async fn commit_full_text_redeclarations(
        &self,
        snapshot: SnapshotHandle,
        columns: &[FullTextColumn],
        witness: &crate::table_store::StagingWitness,
    ) -> Result<(
        SnapshotHandle,
        crate::table_store::StagedTransactionIdentity,
    )>;

    /// RFC 0067: the identity of the transaction a version records.
    fn transaction_identity(
        &self,
        snapshot: &SnapshotHandle,
    ) -> Result<crate::table_store::StagedTransactionIdentity>;

    /// Stage an overwrite (Operation::Overwrite). MR-793 Phase 2.
    async fn stage_overwrite(
        &self,
        snapshot: &SnapshotHandle,
        batch: RecordBatch,
    ) -> Result<StagedHandle>;

    /// Stage an overwrite from the batches as they were produced: one
    /// `Operation::Overwrite` whose fragments hold every row, sized by Lance,
    /// `writers` Lance writers at once; see `TableStore::stage_overwrite_batches`.
    async fn stage_overwrite_batches(
        &self,
        snapshot: &SnapshotHandle,
        batches: Vec<RecordBatch>,
        write_budget: WriteBudget,
        writers: usize,
    ) -> Result<StagedHandle>;

    /// Stage an overwrite from chunks as a producer cuts them, each written
    /// as it arrives, the fragments joined in source order at the end; a
    /// refusal deletes what was written. See `TableStore::stage_overwrite_stream`.
    async fn stage_overwrite_stream(
        &self,
        snapshot: &SnapshotHandle,
        chunks: futures::stream::BoxStream<'_, Result<OverwriteChunk>>,
        schema: Option<SchemaRef>,
        write_budget: WriteBudget,
        writers: usize,
    ) -> Result<StagedHandle>;

    /// Stage a rename-only column alteration; see
    /// `TableStore::stage_rename_columns`. Committed through `commit_staged_exact`.
    async fn stage_rename_columns(
        &self,
        snapshot: &SnapshotHandle,
        renames: &[(String, String)],
    ) -> Result<StagedHandle>;

    /// Stage the next metadata-only commit of a planned schema evolution, or
    /// `None` when no step remains; see `TableStore::stage_schema_evolution`.
    /// Committed through `commit_staged_detached`.
    async fn stage_schema_evolution(
        &self,
        snapshot: &SnapshotHandle,
        evolution: &mut crate::table_store::SchemaEvolution,
    ) -> Result<Option<StagedHandle>>;

    /// Stage a delete (two-phase, no HEAD advance) of the rows `filter`, a typed
    /// DataFusion expression, selects; `None` when 0 rows match and the table is
    /// not touched (no transaction, no version). See `TableStore::stage_delete`.
    async fn stage_delete(
        &self,
        snapshot: &SnapshotHandle,
        filter: Expr,
    ) -> Result<Option<StagedHandle>>;

    /// Stage a delete of exactly `row_addrs`, captured by
    /// [`Self::scan_filtered_row_addrs`] on this snapshot, with no second
    /// scan; `predicate` is the transaction's recorded text. See
    /// `TableStore::stage_delete_rows`.
    async fn stage_delete_rows(
        &self,
        snapshot: &SnapshotHandle,
        predicate: &Expr,
        row_addrs: &lance_select::mask::RowAddrTreeMap,
    ) -> Result<Option<StagedHandle>>;

    /// Stage every requested full-table index in one Lance transaction.
    /// Building the index files does not advance HEAD; the returned handle is
    /// committed through `commit_staged` or `commit_staged_exact`. The builds
    /// count against `limit`, which the maintenance pass owns and shares
    /// across the tables it stages.
    async fn stage_create_indices(
        &self,
        snapshot: &SnapshotHandle,
        specs: &[IndexBuildSpec],
        limit: &MaintenanceBudget,
    ) -> Result<StagedHandle>;

    // ── Index presence (reads, no HEAD advance) ──────────────────────

    async fn has_btree_index(&self, snapshot: &SnapshotHandle, column: &str) -> Result<bool>;
    /// Whether `column` carries an index of the scalar `family`.
    async fn has_scalar_index(
        &self,
        snapshot: &SnapshotHandle,
        column: &str,
        family: omnigraph_core::dataset_index::ScalarIndexFamily,
    ) -> Result<bool>;
    async fn has_fts_index(&self, snapshot: &SnapshotHandle, column: &str) -> Result<bool>;
    /// Whether a full-text segment on `column` holds postings; an untrained
    /// declaration segment does not.
    async fn has_fts_postings(&self, snapshot: &SnapshotHandle, column: &str) -> Result<bool>;
    /// Whether `column` has a vector index and every vector index on it is
    /// built for `distance`, the field's declared distance.
    async fn has_vector_index_for(
        &self,
        snapshot: &SnapshotHandle,
        column: &str,
        distance: omnigraph_compiler::schema::vector::VectorDistance,
    ) -> Result<bool>;

    // ── URI helpers ────────────────────────────────────────────────────
    //
    // These are pure string formatting; they live on the trait so engine
    // code holding `Arc<dyn TableStorage>` can compute dataset URIs
    // without importing the concrete struct.

    fn root_uri(&self) -> &str;
    fn dataset_uri(&self, table_path: &str) -> String;

    // ── Streaming access (used by the export path) ────────────────────
    //
    // Engine code that needs a `DatasetRecordBatchStream` (rather than a
    // collected `Vec<RecordBatch>`) goes through this trait method.
    // Useful for the JSONL exporter that streams rows to a writer
    // without materializing the whole result.

    async fn scan_stream(
        &self,
        snapshot: &SnapshotHandle,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
    ) -> Result<DatasetRecordBatchStream>;

    /// Streaming sibling with an explicit initial row estimate and approximate
    /// decoded-byte target. Lance's byte target overrides the row setting;
    /// neither setting is a hard limit, and Lance may emit a larger batch.
    /// Callers with a retained
    /// resource budget must charge the actual emitted batch before keeping it.
    async fn scan_stream_bounded(
        &self,
        snapshot: &SnapshotHandle,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
        batch_rows: usize,
        batch_bytes: u64,
    ) -> Result<DatasetRecordBatchStream>;
}

// ─── single impl: TableStore ──────────────────────────────────────────────

#[async_trait]
impl TableStorage for TableStore {
    async fn open_snapshot_at_entry(&self, entry: &DatasetEntry) -> Result<SnapshotHandle> {
        self.open_at_entry(entry).await.map(SnapshotHandle::new)
    }

    async fn open_snapshot_at_table(
        &self,
        snapshot: &Snapshot,
        table_key: &str,
    ) -> Result<SnapshotHandle> {
        self.open_snapshot_table(snapshot, table_key)
            .await
            .map(SnapshotHandle::new)
    }

    async fn open_dataset_head(
        &self,
        dataset_uri: &str,
        branch: Option<&str>,
    ) -> Result<SnapshotHandle> {
        TableStore::open_dataset_head(self, dataset_uri, branch)
            .await
            .map(SnapshotHandle::new)
    }

    async fn validate_initial_empty_table(
        &self,
        snapshot: &SnapshotHandle,
        desired: &SchemaRef,
    ) -> Result<bool> {
        TableStore::validate_initial_empty_table(self, snapshot.dataset(), desired).await
    }

    async fn branch_identifier(
        &self,
        snapshot: &SnapshotHandle,
    ) -> Result<lance::dataset::refs::BranchIdentifier> {
        crate::branch_control::dataset_branch_identifier(snapshot.dataset())
            .await
            .map_err(OmniError::storage)
    }

    async fn force_delete_branch(&self, dataset_uri: &str, branch: &str) -> Result<()> {
        TableStore::force_delete_branch(self, dataset_uri, branch).await
    }

    async fn list_native_branches(&self, dataset_uri: &str) -> Result<Vec<String>> {
        TableStore::list_native_branches(self, dataset_uri).await
    }

    fn ensure_expected_version(
        &self,
        snapshot: &SnapshotHandle,
        table_key: &str,
        expected_version: u64,
    ) -> Result<()> {
        TableStore::ensure_expected_version(self, snapshot.dataset(), table_key, expected_version)
    }

    async fn scan(
        &self,
        snapshot: &SnapshotHandle,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
    ) -> Result<Vec<RecordBatch>> {
        TableStore::scan(self, snapshot.dataset(), projection, filter, order_by).await
    }

    async fn scan_with_row_id(
        &self,
        snapshot: &SnapshotHandle,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
    ) -> Result<Vec<RecordBatch>> {
        TableStore::scan_with(
            self,
            snapshot.dataset(),
            projection,
            filter,
            order_by,
            with_row_id,
            |_| Ok(()),
        )
        .await
    }

    async fn scan_filtered(
        &self,
        snapshot: &SnapshotHandle,
        projection: Option<&[&str]>,
        filter: Expr,
    ) -> Result<DatasetRecordBatchStream> {
        TableStore::scan_stream_with(
            snapshot.dataset(),
            projection,
            None,
            None,
            false,
            |scanner| {
                scanner.filter_expr(filter);
                scanner.batch_size(ID_SCAN_BATCH_ROWS);
                scanner.batch_size_bytes(ID_SCAN_BATCH_BYTES);
                Ok(())
            },
        )
        .await
    }

    async fn scan_filtered_row_addrs(
        &self,
        snapshot: &SnapshotHandle,
        projection: &[&str],
        filter: Option<Expr>,
        fragments: Option<Vec<lance_table::format::Fragment>>,
    ) -> Result<DatasetRecordBatchStream> {
        TableStore::scan_stream_with(
            snapshot.dataset(),
            Some(projection),
            None,
            None,
            false,
            |scanner| {
                if let Some(filter) = filter {
                    scanner.filter_expr(filter);
                }
                if let Some(fragments) = fragments {
                    scanner.with_fragments(fragments);
                }
                scanner.with_row_address();
                scanner.batch_size(ID_SCAN_BATCH_ROWS);
                scanner.batch_size_bytes(ID_SCAN_BATCH_BYTES);
                Ok(())
            },
        )
        .await
    }

    async fn scan_batches(&self, snapshot: &SnapshotHandle) -> Result<Vec<RecordBatch>> {
        TableStore::scan_batches(self, snapshot.dataset()).await
    }

    async fn count_rows(&self, snapshot: &SnapshotHandle, filter: Option<String>) -> Result<usize> {
        TableStore::count_rows(self, snapshot.dataset(), filter).await
    }

    async fn count_rows_with_staged(
        &self,
        snapshot: &SnapshotHandle,
        staged: &[StagedHandle],
        filter: Option<String>,
    ) -> Result<usize> {
        let staged_writes = staged_handles_as_writes(staged);
        TableStore::count_rows_with_staged(self, snapshot.dataset(), &staged_writes, filter).await
    }

    async fn scan_with_staged(
        &self,
        snapshot: &SnapshotHandle,
        staged: &[StagedHandle],
        projection: Option<&[&str]>,
        filter: Option<&str>,
    ) -> Result<Vec<RecordBatch>> {
        let staged_writes = staged_handles_as_writes(staged);
        TableStore::scan_with_staged(self, snapshot.dataset(), &staged_writes, projection, filter)
            .await
    }

    async fn scan_with_pending(
        &self,
        snapshot: &SnapshotHandle,
        pending: &[RecordBatch],
        pending_schema: Option<SchemaRef>,
        projection: Option<&[&str]>,
        filter: Option<Expr>,
        key_column: Option<&str>,
        budget: PendingScanBudget,
    ) -> Result<Vec<RecordBatch>> {
        TableStore::scan_with_pending(
            self,
            snapshot.dataset(),
            pending,
            pending_schema,
            projection,
            filter,
            key_column,
            budget,
        )
        .await
    }

    async fn scan_with_pending_materialized_blobs(
        &self,
        snapshot: &SnapshotHandle,
        pending: &[RecordBatch],
        pending_schema: Option<SchemaRef>,
        filter: Option<Expr>,
        key_column: Option<&str>,
        projection: PendingProjection<'_>,
        budget: PendingScanBudget,
    ) -> Result<Vec<RecordBatch>> {
        TableStore::scan_with_pending_materialized_blobs(
            self,
            snapshot.dataset(),
            pending,
            pending_schema,
            filter,
            key_column,
            projection,
            budget,
        )
        .await
    }

    async fn scan_update_matches(
        &self,
        snapshot: &SnapshotHandle,
        request: &UpdateMatchRequest,
        filter: Expr,
        budget: PendingScanBudget,
    ) -> Result<UpdateMatches> {
        TableStore::scan_update_matches(self, snapshot.dataset(), request, filter, budget).await
    }

    async fn first_row_id_for_filter(
        &self,
        snapshot: &SnapshotHandle,
        filter: Expr,
        system_columns: SystemColumns,
    ) -> Result<Option<u64>> {
        TableStore::first_row_id_for_filter(self, snapshot.dataset(), filter, system_columns).await
    }

    async fn first_existing_id(
        &self,
        snapshot: &SnapshotHandle,
        source_ids: &[String],
        system_columns: SystemColumns,
    ) -> Result<Option<String>> {
        TableStore::first_existing_id(snapshot.dataset(), source_ids, system_columns).await
    }

    async fn table_state(
        &self,
        dataset_uri: &str,
        snapshot: &SnapshotHandle,
    ) -> Result<TableState> {
        TableStore::table_state(self, dataset_uri, snapshot.dataset()).await
    }

    async fn stage_create(&self, dataset_uri: &str, batch: RecordBatch) -> Result<StagedHandle> {
        TableStore::stage_create(self, dataset_uri, batch)
            .await
            .map(StagedHandle::new)
    }

    async fn stage_compaction(
        &self,
        snapshot: &SnapshotHandle,
        plan: lance::dataset::optimize::CompactionPlan,
        limit: &crate::table_store::MaintenanceBudget,
    ) -> Result<Option<(StagedHandle, lance::dataset::optimize::CompactionMetrics)>> {
        Ok(
            TableStore::stage_compaction(self, snapshot.dataset(), plan, limit)
                .await?
                .map(|compaction| (StagedHandle::new(compaction.staged), compaction.metrics)),
        )
    }

    async fn stage_fragment_rewrite(
        &self,
        snapshot: &SnapshotHandle,
        fragment_ids: &[u64],
    ) -> Result<Option<StagedHandle>> {
        Ok(
            TableStore::stage_fragment_rewrite(self, snapshot.dataset(), fragment_ids)
                .await?
                .map(|compaction| StagedHandle::new(compaction.staged)),
        )
    }

    async fn stage_index_fold(
        &self,
        snapshot: &SnapshotHandle,
        limit: &MaintenanceBudget,
    ) -> Result<(Option<StagedHandle>, Vec<(String, String)>)> {
        let fold = TableStore::stage_index_fold(self, snapshot.dataset(), limit).await?;
        Ok((fold.staged.map(StagedHandle::new), fold.skipped))
    }

    async fn stage_index_reconciliation(
        &self,
        snapshot: &SnapshotHandle,
        specs: &[IndexBuildSpec],
        limit: &MaintenanceBudget,
    ) -> Result<IndexReconciliation> {
        let work =
            TableStore::stage_index_reconciliation(self, snapshot.dataset(), specs, limit).await?;
        Ok(IndexReconciliation {
            staged: work.staged.map(StagedHandle::new),
            refreshed: work.refreshed,
            skipped: work.skipped,
        })
    }

    async fn commit_staged_create_exact(
        &self,
        dataset_uri: &str,
        staged: StagedHandle,
    ) -> Result<ExactCommitOutcome> {
        let planned_transaction = staged.transaction_identity();
        let (dataset, committed_transaction) =
            TableStore::commit_staged_create_exact(self, dataset_uri, staged.into_staged()).await?;
        Ok(ExactCommitOutcome {
            snapshot: SnapshotHandle::new(dataset),
            planned_transaction,
            committed_transaction,
        })
    }

    async fn prepare_keyed_write_batch(
        &self,
        table_key: &str,
        batch: RecordBatch,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<RecordBatch> {
        TableStore::prepare_keyed_write_batch(self, table_key, batch, system_columns, write_budget)
            .await
    }

    async fn preflight_external_blob_uris(&self, uris: &[String]) -> Result<ExternalBlobPreflight> {
        TableStore::preflight_external_blob_uris(self, uris).await
    }

    async fn prepare_keyed_write_batch_with_preflight(
        &self,
        table_key: &str,
        batch: RecordBatch,
        preflight: &ExternalBlobPreflight,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<RecordBatch> {
        TableStore::prepare_keyed_write_batch_with_preflight(
            self,
            table_key,
            batch,
            preflight,
            system_columns,
            write_budget,
        )
        .await
    }

    fn prepare_overwrite_blob_references_with_preflight(
        &self,
        table_key: &str,
        batch: RecordBatch,
        preflight: &ExternalBlobPreflight,
        system_columns: SystemColumns,
    ) -> Result<RecordBatch> {
        TableStore::prepare_overwrite_blob_references_with_preflight(
            self,
            table_key,
            batch,
            preflight,
            system_columns,
        )
    }

    fn validate_keyed_write_batch(
        &self,
        table_key: &str,
        batch: &RecordBatch,
        system_columns: SystemColumns,
    ) -> Result<()> {
        TableStore::validate_keyed_write_batch(self, table_key, batch, system_columns)
    }

    #[cfg(test)]
    async fn stage_append(
        &self,
        snapshot: &SnapshotHandle,
        batch: RecordBatch,
        prior_stages: &[StagedHandle],
    ) -> Result<StagedHandle> {
        let staged_writes = staged_handles_as_writes(prior_stages);
        TableStore::stage_append(self, snapshot.dataset(), batch, &staged_writes)
            .await
            .map(StagedHandle::new)
    }

    async fn stage_keyed_write(
        &self,
        snapshot: SnapshotHandle,
        table_key: &str,
        batch: RecordBatch,
        semantics: KeyedWriteSemantics,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<StagedHandle> {
        let ds = Arc::try_unwrap(snapshot.into_arc()).unwrap_or_else(|arc| (*arc).clone());
        TableStore::stage_keyed_write(
            self,
            ds,
            table_key,
            batch,
            semantics,
            system_columns,
            write_budget,
        )
        .await
        .map(StagedHandle::new)
    }

    async fn stage_proven_strict_insert(
        &self,
        snapshot: SnapshotHandle,
        chunk: ProvenInsertChunk,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<StagedHandle> {
        let ds = Arc::try_unwrap(snapshot.into_arc()).unwrap_or_else(|arc| (*arc).clone());
        TableStore::stage_proven_strict_insert(self, ds, chunk, system_columns, write_budget)
            .await
            .map(StagedHandle::new)
    }

    async fn scan_stream_for_rewrite_bounded(
        &self,
        source: &SnapshotHandle,
        batch_rows: usize,
        batch_bytes: u64,
    ) -> Result<SendableRecordBatchStream> {
        TableStore::scan_stream_for_rewrite_bounded(self, source.dataset(), batch_rows, batch_bytes)
            .await
    }

    async fn scan_proven_insert_delta_bounded(
        &self,
        source: &SnapshotHandle,
        table_key: &str,
        interval: &crate::table_store::ProvenInsertInterval,
        external_preflight: &ExternalBlobPreflight,
        system_columns: SystemColumns,
        write_budget: WriteBudget,
    ) -> Result<SendableRecordBatchStream> {
        TableStore::scan_proven_insert_delta_bounded(
            self,
            source.dataset(),
            table_key,
            interval,
            external_preflight,
            system_columns,
            write_budget,
        )
        .await
    }

    async fn commit_staged(
        &self,
        snapshot: SnapshotHandle,
        staged: StagedHandle,
    ) -> Result<SnapshotHandle> {
        let ds_arc = snapshot.into_arc();
        TableStore::commit_staged(self, ds_arc, staged.into_staged())
            .await
            .map(SnapshotHandle::new)
    }

    async fn row_preserving_chain(
        &self,
        current: &SnapshotHandle,
        captured_version: u64,
    ) -> Result<Option<crate::table_store::RowPreservingChain>> {
        crate::table_store::row_preserving_chain(current.dataset(), captured_version).await
    }

    async fn rebase_staged_write(
        &self,
        base: &SnapshotHandle,
        staged: StagedHandle,
        current: &SnapshotHandle,
        chain: &crate::table_store::RowPreservingChain,
    ) -> Result<std::result::Result<StagedHandle, String>> {
        Ok(crate::table_store::rebase_staged_write(
            base.dataset(),
            staged.into_staged(),
            current.dataset(),
            chain,
        )
        .await?
        .map(StagedHandle::new))
    }

    async fn commit_staged_detached(
        &self,
        snapshot: SnapshotHandle,
        staged: StagedHandle,
        witness: &crate::table_store::StagingWitness,
        declared_full_text: &[FullTextColumn],
    ) -> Result<(
        SnapshotHandle,
        crate::table_store::StagedTransactionIdentity,
    )> {
        let ds_arc = snapshot.into_arc();
        let (dataset, identity) = TableStore::commit_staged_detached(
            self,
            ds_arc,
            staged.into_staged(),
            witness,
            declared_full_text,
        )
        .await?;
        Ok((SnapshotHandle::new(dataset), identity))
    }

    fn transaction_identity(
        &self,
        snapshot: &SnapshotHandle,
    ) -> Result<crate::table_store::StagedTransactionIdentity> {
        TableStore::transaction_identity(self, snapshot.dataset())
    }

    async fn commit_full_text_declarations(
        &self,
        snapshot: SnapshotHandle,
        columns: &[FullTextColumn],
        witness: &crate::table_store::StagingWitness,
    ) -> Result<
        Option<(
            SnapshotHandle,
            crate::table_store::StagedTransactionIdentity,
        )>,
    > {
        Ok(
            TableStore::commit_full_text_declarations(self, snapshot.into_arc(), columns, witness)
                .await?
                .map(|(dataset, identity)| (SnapshotHandle::new(dataset), identity)),
        )
    }

    async fn commit_full_text_redeclarations(
        &self,
        snapshot: SnapshotHandle,
        columns: &[FullTextColumn],
        witness: &crate::table_store::StagingWitness,
    ) -> Result<(
        SnapshotHandle,
        crate::table_store::StagedTransactionIdentity,
    )> {
        let (dataset, identity) = TableStore::commit_full_text_redeclarations(
            self,
            snapshot.into_arc(),
            columns,
            witness,
        )
        .await?;
        Ok((SnapshotHandle::new(dataset), identity))
    }

    async fn commit_staged_exact(
        &self,
        snapshot: SnapshotHandle,
        staged: StagedHandle,
    ) -> Result<ExactCommitOutcome> {
        let planned_transaction = staged.transaction_identity();
        let ds_arc = snapshot.into_arc();
        let (dataset, committed_transaction) =
            TableStore::commit_staged_exact(self, ds_arc, staged.into_staged()).await?;
        Ok(ExactCommitOutcome {
            snapshot: SnapshotHandle::new(dataset),
            planned_transaction,
            committed_transaction,
        })
    }

    async fn stage_overwrite(
        &self,
        snapshot: &SnapshotHandle,
        batch: RecordBatch,
    ) -> Result<StagedHandle> {
        TableStore::stage_overwrite(self, snapshot.dataset(), batch)
            .await
            .map(StagedHandle::new)
    }

    async fn stage_overwrite_batches(
        &self,
        snapshot: &SnapshotHandle,
        batches: Vec<RecordBatch>,
        write_budget: WriteBudget,
        writers: usize,
    ) -> Result<StagedHandle> {
        TableStore::stage_overwrite_batches(
            self,
            snapshot.dataset(),
            batches,
            write_budget,
            writers,
        )
        .await
        .map(StagedHandle::new)
    }

    async fn stage_overwrite_stream(
        &self,
        snapshot: &SnapshotHandle,
        chunks: futures::stream::BoxStream<'_, Result<OverwriteChunk>>,
        schema: Option<SchemaRef>,
        write_budget: WriteBudget,
        writers: usize,
    ) -> Result<StagedHandle> {
        TableStore::stage_overwrite_stream(
            self,
            snapshot.dataset(),
            chunks,
            schema,
            write_budget,
            writers,
        )
        .await
        .map(StagedHandle::new)
    }

    async fn stage_rename_columns(
        &self,
        snapshot: &SnapshotHandle,
        renames: &[(String, String)],
    ) -> Result<StagedHandle> {
        TableStore::stage_rename_columns(self, snapshot.dataset(), renames)
            .await
            .map(StagedHandle::new)
    }

    async fn stage_schema_evolution(
        &self,
        snapshot: &SnapshotHandle,
        evolution: &mut crate::table_store::SchemaEvolution,
    ) -> Result<Option<StagedHandle>> {
        Ok(
            TableStore::stage_schema_evolution(self, snapshot.dataset(), evolution)
                .await?
                .map(StagedHandle::new),
        )
    }

    async fn stage_delete(
        &self,
        snapshot: &SnapshotHandle,
        filter: Expr,
    ) -> Result<Option<StagedHandle>> {
        Ok(TableStore::stage_delete(self, snapshot.dataset(), filter)
            .await?
            .map(StagedHandle::new))
    }

    async fn stage_delete_rows(
        &self,
        snapshot: &SnapshotHandle,
        predicate: &Expr,
        row_addrs: &lance_select::mask::RowAddrTreeMap,
    ) -> Result<Option<StagedHandle>> {
        Ok(
            TableStore::stage_delete_rows(self, snapshot.dataset(), predicate, row_addrs)
                .await?
                .map(StagedHandle::new),
        )
    }

    async fn stage_create_indices(
        &self,
        snapshot: &SnapshotHandle,
        specs: &[IndexBuildSpec],
        limit: &MaintenanceBudget,
    ) -> Result<StagedHandle> {
        TableStore::stage_create_indices(self, snapshot.dataset(), specs, limit)
            .await
            .map(StagedHandle::new)
    }

    async fn has_btree_index(&self, snapshot: &SnapshotHandle, column: &str) -> Result<bool> {
        TableStore::has_btree_index(self, snapshot.dataset(), column).await
    }

    async fn has_scalar_index(
        &self,
        snapshot: &SnapshotHandle,
        column: &str,
        family: omnigraph_core::dataset_index::ScalarIndexFamily,
    ) -> Result<bool> {
        TableStore::has_scalar_index(self, snapshot.dataset(), column, family).await
    }

    async fn has_fts_index(&self, snapshot: &SnapshotHandle, column: &str) -> Result<bool> {
        TableStore::has_fts_index(self, snapshot.dataset(), column).await
    }

    async fn has_fts_postings(&self, snapshot: &SnapshotHandle, column: &str) -> Result<bool> {
        TableStore::has_fts_postings(self, snapshot.dataset(), column).await
    }

    async fn has_vector_index_for(
        &self,
        snapshot: &SnapshotHandle,
        column: &str,
        distance: omnigraph_compiler::schema::vector::VectorDistance,
    ) -> Result<bool> {
        TableStore::has_vector_index_for(self, snapshot.dataset(), column, distance).await
    }

    fn root_uri(&self) -> &str {
        TableStore::root_uri(self)
    }

    fn dataset_uri(&self, table_path: &str) -> String {
        TableStore::dataset_uri(self, table_path)
    }

    async fn scan_stream(
        &self,
        snapshot: &SnapshotHandle,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
    ) -> Result<DatasetRecordBatchStream> {
        // Note: existing TableStore::scan_stream is an associated fn that
        // takes &Dataset, so we delegate via the dataset reference held by
        // the snapshot.
        TableStore::scan_stream(
            snapshot.dataset(),
            projection,
            filter,
            order_by,
            with_row_id,
        )
        .await
    }

    async fn scan_stream_bounded(
        &self,
        snapshot: &SnapshotHandle,
        projection: Option<&[&str]>,
        filter: Option<&str>,
        order_by: Option<Vec<ColumnOrdering>>,
        with_row_id: bool,
        batch_rows: usize,
        batch_bytes: u64,
    ) -> Result<DatasetRecordBatchStream> {
        TableStore::scan_stream_bounded(
            snapshot.dataset(),
            projection,
            filter,
            order_by,
            with_row_id,
            batch_rows,
            batch_bytes,
        )
        .await
    }
}
