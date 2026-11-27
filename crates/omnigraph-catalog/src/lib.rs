// Lance 6's trait surface (heavier futures/streams nesting around the
// staged-write API in `storage_layer.rs`) pushes us past the default
// trait-resolution recursion limit of 128 on Linux builds. Raising to
// 256 here is the upstream-suggested fix from rustc itself
// ("consider increasing the recursion limit"). macOS happens to short-
// circuit before tripping the limit; CI on Linux does not. Revisit if
// future Lance bumps stop needing this.
#![recursion_limit = "256"]
//! The `__manifest` catalog, an internal crate of the omnigraph engine with no
//! compatibility promise: depend on `omnigraph`, whose facade fences the writers.

pub(crate) use omnigraph_core::dst_ids;
pub(crate) use omnigraph_core::{
    branch_control, branch_names, dataset_index, error, handle_cache, instrumentation,
    lance_access, lance_clone, lance_commit, manifest_request, metadata, seams, staging, storage,
};
pub mod branch_detail;
pub mod branch_rows;
pub mod cleanup_release;
pub mod commit_graph;

mod commit;
mod record;
mod row;
mod schema_publication;
pub use schema_publication::{
    SchemaPublicationCandidate, SchemaPublicationEvidence, read_schema_publication_at,
    read_schema_publication_candidate_at, read_schema_publication_candidate_with_session,
    read_schema_publication_with_session,
};

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::branch_control::list_live_manifest_branch_contents;
use crate::commit_graph::{CommitGraph, HistoryCache};
use crate::error::{OmniError, Result, missing_graph_type_at_snapshot};
use crate::handle_cache::TableHandleCache;
use crate::instrumentation::VersionResolution;
use crate::seams::{decide_seam, fail};
use datafusion::logical_expr::Expr;
use lance::Dataset;
use lance::dataset::scanner::{DatasetRecordBatchStream, Scanner};
use lance::datatypes::{BlobHandling, Schema as LanceSchema};
use lance::index::DatasetIndexExt;
use lance_namespace::models::CreateTableVersionRequest;
use lance_table::format::IndexMetadata;
use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::{SYSTEM_COLUMNS_LEGACY, SYSTEM_COLUMNS_V3, SystemColumns};
use omnigraph_core::graph_commit_id::commit_id_answers;

pub mod graph;
pub mod history;
pub mod layout;
#[doc(hidden)]
pub mod legacy;
pub mod migrations;
// Test-only since RFC-013 step 3a (compiled under `test` or the `test-util`
// feature the engine's tests enable): with both reads (Fix 2) and writes
// bypassing the Lance namespace, nothing in production routes through it; the
// `LanceNamespace` impls are retained only to validate the contract in tests.
#[cfg(any(test, feature = "test-util"))]
pub mod namespace;
mod probe_flights;
pub mod publisher;
pub mod publisher_seam;
#[cfg(feature = "test-util")]
pub mod read_executor;
pub mod retention;
pub mod state;
pub mod unattached;
pub mod unpublished;
mod writer_epoch;
pub use branch_detail::{
    GraphBranchDetail, GraphBranchListing, list_graph_branches_detailed,
    list_graph_branches_detailed_for_admission,
};
pub use branch_names::is_merge_input_tag;
pub use branch_rows::{BranchRow, BranchRows, TombstoneRow};
pub use migrations::{
    UNATTACHED_BRANCHES_STAMP, UNPUBLISHED_COMMITS_STAMP, require_unattached_branches,
    require_unpublished_commits, supports_unattached_branches, supports_unpublished_commits,
};
pub use unattached::{
    CandidateProperty, UNATTACHED_PROPERTY_VERSION, UNATTACHED_TAG_PREFIX, UnattachedCommit,
    UnattachedCommitProperty, UnattachedExpiry, UnattachedInventoryReader, UnattachedLifetime,
    is_unattached_tag, unattached_tag_name, unattached_tag_parts, unattached_tag_root_prefix,
};
pub use unpublished::{
    UNPUBLISHED_TAG_PREFIX, UnpublishedCommit, UnpublishedCommitProperty, UnpublishedExpiry,
    UnpublishedLifetime, UnpublishedMergeInputs, is_unpublished_tag, unpublished_tag_commit_id,
    unpublished_tag_name,
};

pub use graph::{GenesisManifestAttempt, ManifestInitError};
use graph::{
    OpenedManifest, VersionState, init_manifest_graph, load_initial_manifest_state,
    open_exact_genesis_manifest, open_manifest_graph, snapshot_state_at,
};
pub use history::HistoryRecord;
#[cfg(test)]
use layout::open_manifest_dataset;
use layout::{
    branch_ref_error, open_manifest_branch_with_identifier,
    open_manifest_dataset_native_at_with_session, open_manifest_dataset_native_with_session,
    open_manifest_dataset_with_session, resolve_native_manifest_branch, table_uri_for_path,
};
pub use layout::{has_branch_rows, history_uri, manifest_uri};
pub use metadata::TableVersionMetadata;
#[cfg(test)]
use metadata::{
    OMNIGRAPH_ROW_COUNT_KEY, object_store_path_from_uri, table_version_metadata_for_state,
};
pub use migrations::stamp_for_system_columns;
#[cfg(test)]
use namespace::{branch_manifest_namespace, staged_table_namespace};
pub use publisher::{
    CandidateOutcome, ClaimPublication, GraphHeadExpectation, LineageIntent, PublishPrecondition,
    RowAttempt, RowIntent, UnattachedIntent, UnattachedOutcome, UnattachedWriteBase,
};
use publisher::{GraphNamespacePublisher, ManifestBatchPublisher, PublishOutcome};
pub use state::DatasetEntry;
use state::read_schema_contract_row;
#[cfg(test)]
use state::string_column;
pub use state::{
    BlockRun, BranchRecords, CommitBuffer, LineageRegistry, MergeEdge, ReplacedRow, ReplacedTable,
};
pub use state::{
    GraphLineageRow, SchemaContractHead, SchemaContractRow, TablePin, TableRow, TableState,
};
use state::{ManifestRows, ManifestState, read_manifest_state};

/// The maximum supported storage-format stamp, the one a graph this binary
/// creates is born at; the served range starts at [`MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION`].
/// Read a graph's per-branch stamp with [`internal_schema_stamp_at_with_session`].
pub const INTERNAL_MANIFEST_SCHEMA_VERSION: u32 = migrations::INTERNAL_MANIFEST_SCHEMA_VERSION;
/// The lowest storage-format stamp normal open serves.
pub const MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION: u32 =
    migrations::MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION;
pub use migrations::is_served_stamp;

/// One row per table identity: its registration and its current pin or drop.
pub const OBJECT_TYPE_TABLE: &str = "table";
/// The record of the head graph commit, one row per `__manifest` version,
/// written by the publish CAS that moves the head. `object_id` is the commit's
/// id.
pub const OBJECT_TYPE_SCHEMA_CONTRACT: &str = "schema_contract";
pub const SCHEMA_CONTRACT_OBJECT_ID: &str = "schema_contract";
/// The writer epoch of a branch, a control fact: at most one row per
/// `__manifest` version, its payload a [`state::WriterEpochRow`] in `metadata`.
pub const OBJECT_TYPE_WRITER_EPOCH: &str = "writer_epoch";
pub const WRITER_EPOCH_OBJECT_ID: &str = "writer_epoch";
pub const OBJECT_TYPE_GRAPH_COMMIT: &str = "graph_commit";
/// The record of a buffered commit: a first-parent ancestor of the head that
/// the branch has not appended to `__history`. `object_id` is the commit's id.
pub const OBJECT_TYPE_SETTLED_COMMIT: &str = "settled_commit";
/// What a publish read for a table identity it then changed, kept while a
/// buffered commit is older than that publish.
pub const OBJECT_TYPE_REPLACED_TABLE: &str = "replaced_table";
/// One released first-parent run of a history block, as the merge-base walk
/// reads it: the block, its slot range, the generation of its first slot and
/// that slot's parent. `object_id` is [`history_block_object_id`].
pub const OBJECT_TYPE_HISTORY_BLOCK: &str = "history_block";
/// One merge commit inside a released run: its block and slot, its generation
/// and its merged parent, the one edge that leaves the run's chain.
/// `object_id` is [`history_merge_object_id`].
pub const OBJECT_TYPE_HISTORY_MERGE: &str = "history_merge";
/// The commit ceiling of the buffer of a `__manifest` version. The buffer is
/// released on [`HISTORY_RELEASE_BYTES`]; the ceiling only bounds a buffer of
/// tiny commits. Equal to the slot ceiling of a history block.
pub const TAIL_MAX_COMMITS: usize = 16 * 1024;
/// The byte budget of the buffer, in the measure of
/// [`CommitBuffer::buffered_bytes`]: the commit that reaches it closes its
/// history block, and the next publish writes the buffered commits to `__history`.
/// The production budget and the ceiling; a session's `history_release_bytes`
/// setting lowers it for that session's publishes, carried on
/// [`LineageIntent::history_release_bytes`].
pub const HISTORY_RELEASE_BYTES: usize = 256 * 1024;

/// The byte budget one publish measures its buffer against: the production
/// [`HISTORY_RELEASE_BYTES`] or a session's lower `history_release_bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryReleaseBytes(pub usize);

impl HistoryReleaseBytes {
    /// The production budget, [`HISTORY_RELEASE_BYTES`].
    pub const PRODUCTION: Self = Self(HISTORY_RELEASE_BYTES);
}

impl Default for HistoryReleaseBytes {
    fn default() -> Self {
        Self(HISTORY_RELEASE_BYTES)
    }
}

/// The key of the main branch in [`ManifestState::graph_heads`], matching the
/// `"main"` sentinel already used by `SnapshotId::synthetic` and
/// `open_for_branch`.
pub const MAIN_BRANCH_HEAD_KEY: &str = "main";

/// The result of a manifest commit that may have folded in a graph commit
/// (RFC-013 Phase 7).
#[derive(Debug, Clone)]
pub struct CommitOutcome {
    /// The new `__manifest` version after the publish.
    pub version: u64,
    /// The parent the publisher resolved for the recorded commit, or `None` when
    /// no lineage was recorded. Lets the caller update its in-memory commit
    /// cache without re-reading the manifest.
    pub parent_commit_id: Option<String>,
    /// The record of the commit the publish wrote, `None` when no lineage was
    /// recorded.
    pub commit: Option<GraphLineageRow>,
}

/// The on-disk internal-schema stamp of `__manifest` at `branch` (main when
/// `None`), or `None` when no parseable stamp exists (a torn init by an
/// older binary, a genuine pre-stamp store, or corrupt metadata — see
/// `migrations::guard_stamp`, which the open paths use instead). Surfaces
/// the storage version to operators (`omnigraph snapshot`). Test-only:
/// production reads pass the reading handle's control session.
#[cfg(any(test, feature = "test-util"))]
pub async fn internal_schema_stamp_at(root_uri: &str, branch: Option<&str>) -> Result<Option<u32>> {
    internal_schema_stamp_at_with_session(root_uri, branch, &crate::lance_access::control_session())
        .await
}

pub async fn internal_schema_stamp_at_with_session(
    root_uri: &str,
    branch: Option<&str>,
    session: &Arc<lance::session::Session>,
) -> Result<Option<u32>> {
    let dataset = open_manifest_dataset_with_session(root_uri, branch, session).await?;
    Ok(migrations::read_stamp(&dataset))
}

/// Read main's supported storage-format stamp before either graph-open path
/// loads data. The publisher separately validates the selected branch before
/// publication; supported bounds are owned by [`migrations::guard_stamp`].
/// Test-only: production reads pass the reading handle's control session.
#[cfg(any(test, feature = "test-util"))]
pub async fn read_supported_internal_schema_version(root_uri: &str) -> Result<u32> {
    let control_session = crate::lance_access::control_session();
    let dataset = open_manifest_dataset_with_session(root_uri, None, &control_session).await?;
    migrations::guard_stamp(&dataset)
}

/// Whether the selected graph-manifest dataset depends on files outside its
/// own dataset root.
///
/// A directory copy is self-contained only when both this manifest dataset
/// and every user dataset have no Lance `base_paths`. Keep the paths private:
/// callers need a relocation eligibility bit, not access to storage
/// locations that may contain credentials or deployment details.
/// Test-only: production reads pass the reading handle's control session.
#[cfg(any(test, feature = "test-util"))]
pub async fn manifest_has_external_base_paths(
    root_uri: &str,
    branch: Option<&str>,
) -> Result<bool> {
    manifest_has_external_base_paths_with_session(
        root_uri,
        branch,
        &crate::lance_access::control_session(),
    )
    .await
}

pub async fn manifest_has_external_base_paths_with_session(
    root_uri: &str,
    branch: Option<&str>,
    session: &Arc<lance::session::Session>,
) -> Result<bool> {
    let dataset = open_manifest_dataset_with_session(root_uri, branch, session).await?;
    Ok(!dataset.manifest().base_paths.is_empty())
}

/// Where the text of a snapshot's schema contract is read.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ContractSource {
    /// The `__manifest` version the snapshot was captured from.
    Manifest,
    /// The content a commit record names under `__history/schemas/`.
    Archive(Option<String>),
}

/// Immutable point-in-time view of the database.
///
/// Cheap to create (no storage I/O). All reads within a query go through one
/// Snapshot to guarantee cross-type consistency.
#[derive(Debug, Clone)]
pub struct Snapshot {
    root_uri: String,
    pub version: u64,
    pub entries: HashMap<String, DatasetEntry>,
    /// Exact materialized `graph_head:<branch>` commit ids from this SAME
    /// pinned manifest version (see `ManifestState::graph_heads`). Carried so
    /// a read can report the commit id of the world it was served from —
    /// resolving the head separately (e.g. via `CommitGraph`) could pair this
    /// snapshot's datasets with a different version's head.
    pub graph_heads: HashMap<String, String>,
    /// The `schema_contract` row's head from this SAME pinned manifest
    /// version (see `ManifestState::schema_contract`).
    schema_contract: Option<SchemaContractHead>,
    /// The branch rows of this SAME pinned manifest version (see
    /// `ManifestState::branch_rows`): the live branch set on a main-bound
    /// view, empty on every other.
    branch_rows: Arc<BranchRows>,
    contract_source: ContractSource,
    manifest_dataset: Option<Arc<Dataset>>,
    /// The control session of the `__manifest` this view was read from. Every
    /// table, contract and manifest read the snapshot itself makes goes
    /// through its store registry, so a handle bound to one storage
    /// destination never falls back to the ambient provider configuration.
    session: Arc<lance::session::Session>,
    captured_contract: Option<Arc<SchemaContractRow>>,
    /// Logical graph branch used to capture this snapshot, including historical reads.
    graph_branch: Option<String>,
    /// Native ref of the live branch coordinator; named writes record it as fork owner.
    /// `None` on main and directly built test snapshots.
    native_branch: Option<String>,
    /// Per-graph read caches (shared `Session` + held-handle cache), injected by
    /// `Omnigraph::resolved_target` for live Branch reads so dataset opens reuse
    /// handles (0 IO on a warm repeat) and one `Session`. `None` for write-prelude
    /// snapshots, time-travel / Snapshot-id reads, and directly-built test
    /// snapshots, which fall back to a plain open.
    read_caches: Option<SnapshotReadCaches>,
    /// Table keys this view pins at a version the accepted contract it plans
    /// against was not published with: set by `bind_catalog_aliases` on a
    /// historical query view, empty on every other view.
    uncovered_tables: HashSet<String>,
}

#[derive(Clone)]
pub struct SnapshotReadCaches {
    pub session: Arc<lance::session::Session>,
    pub handles: Arc<TableHandleCache>,
    /// A statement-scoped store wrapper (the load read memo); `None` on the
    /// graph-lifetime caches live Branch reads attach.
    pub table_wrapper: Option<Arc<omnigraph_core::read_memo::RangeMemoWrapper>>,
}

impl std::fmt::Debug for SnapshotReadCaches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotReadCaches").finish_non_exhaustive()
    }
}

pub fn is_edge_table_key(table_key: &str) -> bool {
    table_key.starts_with("edge:")
}

/// The vintage a system identity column's spelling belongs to.
fn vintage_of_identity_spelling(id: &str, table_key: &str) -> Result<SystemColumns> {
    if id == SYSTEM_COLUMNS_LEGACY.id {
        Ok(SYSTEM_COLUMNS_LEGACY)
    } else if id == SYSTEM_COLUMNS_V3.id {
        Ok(SYSTEM_COLUMNS_V3)
    } else {
        Err(OmniError::manifest_internal(format!(
            "table '{table_key}': its system identity column is spelled '{id}', which is \
             neither 'id' nor '__id'"
        )))
    }
}

/// Resolve system column spellings from a pinned image's exact non-null Utf8 primary key.
pub fn system_columns_at_image(image: &LanceSchema, table_key: &str) -> Result<SystemColumns> {
    let primary_key = image.unenforced_primary_key();
    let [id] = primary_key.as_slice() else {
        return Err(OmniError::manifest_internal(format!(
            "table '{table_key}': the pinned image has {} unenforced primary key fields, \
             expected exactly the system identity column",
            primary_key.len()
        )));
    };
    if id.nullable || id.data_type() != arrow_schema::DataType::Utf8 {
        return Err(OmniError::manifest_internal(format!(
            "table '{table_key}': the system identity primary key must be non-null Utf8"
        )));
    }
    let vintage = vintage_of_identity_spelling(&id.name, table_key)?;
    if is_edge_table_key(table_key)
        && (image.field(vintage.src).is_none() || image.field(vintage.dst).is_none())
    {
        return Err(OmniError::manifest_internal(format!(
            "table '{table_key}': the pinned image lacks the '{}'/'{}' endpoints of its \
             identity column's vintage",
            vintage.src, vintage.dst
        )));
    }
    Ok(vintage)
}

/// Read-only view of one backing dataset pinned by a [`Snapshot`].
///
/// The underlying Lance [`Dataset`] is deliberately private: a snapshot dataset
/// can scan rows and inspect read metadata, but it cannot reach Lance's
/// mutating APIs or advance a dataset HEAD outside OmniGraph's coordinated write
/// path.
#[derive(Debug, Clone)]
pub struct SnapshotDataset {
    dataset: Dataset,
}

/// Read-only scan builder for a [`SnapshotDataset`].
///
/// This forwards scan configuration and execution, but not Lance's raw
/// [`Scanner`] or physical-plan construction. A Lance physical scan plan
/// exposes its embedded [`Dataset`], which would let SDK callers recover a
/// writable handle and bypass graph publication.
pub struct SnapshotScanner {
    scanner: Scanner,
    dataset: Dataset,
}

impl SnapshotScanner {
    /// Select the output columns.
    pub fn project<T: AsRef<str>>(&mut self, columns: &[T]) -> Result<&mut Self> {
        self.scanner.project(columns).map_err(OmniError::storage)?;
        Ok(self)
    }

    /// Apply a SQL filter expression.
    pub fn filter(&mut self, filter: &str) -> Result<&mut Self> {
        self.scanner.filter(filter).map_err(OmniError::storage)?;
        Ok(self)
    }

    /// Apply a structured DataFusion filter expression.
    pub fn filter_expr(&mut self, filter: Expr) -> &mut Self {
        self.scanner.filter_expr(filter);
        self
    }

    /// Set the maximum number of rows returned in one scan batch.
    ///
    /// When [`Self::batch_size_bytes`] is also configured, both limits apply;
    /// whichever is reached first determines the batch size.
    pub fn batch_size(&mut self, batch_size: usize) -> &mut Self {
        self.scanner.batch_size(batch_size);
        self
    }

    /// Set the approximate in-memory byte target for one scan batch.
    ///
    /// This composes with [`Self::batch_size`], but cannot be combined with
    /// [`Self::strict_batch_size`] because merging batches can exceed the target.
    pub fn batch_size_bytes(&mut self, batch_size_bytes: u64) -> &mut Self {
        self.scanner.batch_size_bytes(batch_size_bytes);
        self
    }

    /// Require full output batches to contain exactly the requested row count.
    ///
    /// The final batch may contain fewer rows. Enabling this with a byte target
    /// (including one inherited from the dataset) fails when the scan executes.
    pub fn strict_batch_size(&mut self, strict_batch_size: bool) -> &mut Self {
        self.scanner.strict_batch_size(strict_batch_size);
        self
    }

    /// Apply a row limit and offset.
    pub fn limit(&mut self, limit: Option<i64>, offset: Option<i64>) -> Result<&mut Self> {
        self.scanner
            .limit(limit, offset)
            .map_err(OmniError::storage)?;
        Ok(self)
    }

    /// Include Lance's stable row-id column in the output.
    pub fn with_row_id(&mut self) -> &mut Self {
        self.scanner.with_row_id();
        self
    }

    /// Choose how blob columns are represented in scan output.
    pub fn blob_handling(&mut self, blob_handling: BlobHandling) -> &mut Self {
        self.scanner.blob_handling(blob_handling);
        self
    }

    /// Execute the configured read without exposing its physical plan.
    pub async fn try_into_stream(&self) -> Result<DatasetRecordBatchStream> {
        crate::dataset_index::validate_full_text_scan(&self.dataset, &self.scanner, None).await?;
        self.scanner
            .try_into_stream()
            .await
            .map_err(OmniError::storage)
    }
}

impl SnapshotDataset {
    pub fn new(dataset: Dataset) -> Self {
        Self { dataset }
    }

    /// Build a read-only scanner over this pinned dataset version.
    pub fn scan(&self) -> SnapshotScanner {
        SnapshotScanner {
            scanner: self.dataset.scan(),
            dataset: self.dataset.clone(),
        }
    }

    /// Count physical rows in this pinned dataset version, optionally with a filter.
    pub async fn count_rows(&self, filter: Option<String>) -> Result<usize> {
        if let Some(filter) = &filter {
            let mut scanner = self.dataset.scan();
            scanner.filter(filter).map_err(OmniError::storage)?;
            crate::dataset_index::validate_full_text_scan(&self.dataset, &scanner, None).await?;
        }
        self.dataset
            .count_rows(filter)
            .await
            .map_err(OmniError::storage)
    }

    /// Lance schema of this pinned dataset version.
    pub fn schema(&self) -> &LanceSchema {
        self.dataset.schema()
    }

    /// Lance version of this pinned dataset.
    pub fn published_dataset_version(&self) -> u64 {
        self.dataset.version().version
    }

    /// Read-only physical index metadata for this pinned dataset version.
    pub async fn load_indices(&self) -> Result<Arc<Vec<IndexMetadata>>> {
        self.dataset
            .load_indices()
            .await
            .map_err(OmniError::storage)
    }

    /// Whether this pinned Lance manifest carries any raw index-metadata
    /// section, without filtering entries by the current reader's supported
    /// index versions.
    ///
    /// An absent section proves an empty physical index inventory. Callers
    /// that require that proof must not substitute [`Self::load_indices`],
    /// whose compatibility filtering can hide unsupported metadata.
    pub fn has_raw_index_section(&self) -> bool {
        self.dataset.manifest().index_section.is_some()
    }

    /// Whether this pinned table version depends on files outside its dataset
    /// root through Lance's `base_paths` relocation mechanism.
    ///
    /// The actual paths remain private so this read-only metadata surface
    /// cannot disclose source locations or expose a writable Lance handle.
    pub fn has_external_base_paths(&self) -> bool {
        !self.dataset.manifest().base_paths.is_empty()
    }

    /// Whether `column` has complete usable BTREE coverage.
    pub async fn index_coverage(
        &self,
        column: &str,
    ) -> Result<crate::dataset_index::IndexCoverage> {
        crate::dataset_index::key_column_index_coverage(&self.dataset, column).await
    }

    /// Whether any user index leaves current fragments uncovered.
    pub async fn has_unindexed_fragments(&self) -> Result<bool> {
        crate::dataset_index::has_unindexed_fragments(&self.dataset).await
    }

    /// Whether this dataset has a user BTREE index on physical `column`.
    pub async fn has_btree_index(&self, column: &str) -> Result<bool> {
        crate::dataset_index::has_btree_index_on(&self.dataset, column).await
    }

    /// Whether this dataset has a user full-text index on physical `column`.
    pub async fn has_fts_index(&self, column: &str) -> Result<bool> {
        crate::dataset_index::has_fts_index_on(&self.dataset, column).await
    }

    /// Whether a full-text segment on physical `column` holds postings; an
    /// untrained segment, which only declares the analyzer, does not.
    pub async fn has_fts_postings(&self, column: &str) -> Result<bool> {
        crate::dataset_index::has_fts_postings_on(&self.dataset, column).await
    }

    /// The names of this version's built index entries: every entry of the
    /// raw index-metadata section, read without the current reader's
    /// supported-version filtering (see [`Self::has_raw_index_section`]),
    /// except untrained full-text segments, which index no row. System
    /// entries count as built. Empty proves the version holds no built index.
    pub async fn built_index_names(&self) -> Result<Vec<String>> {
        if !self.has_raw_index_section() {
            return Ok(Vec::new());
        }
        let store = self
            .dataset
            .object_store(None)
            .await
            .map_err(OmniError::storage)?;
        let indices = lance_table::io::manifest::read_manifest_indexes(
            &store,
            self.dataset.manifest_location(),
            self.dataset.manifest(),
        )
        .await
        .map_err(OmniError::storage)?;
        Ok(indices
            .into_iter()
            .filter(|index| !crate::dataset_index::is_untrained_full_text(index))
            .map(|index| index.name)
            .collect())
    }

    /// Whether this dataset has a user vector index on physical `column`.
    pub async fn has_vector_index(&self, column: &str) -> Result<bool> {
        crate::dataset_index::has_vector_index_on(&self.dataset, column).await
    }
}

impl Snapshot {
    /// Conservative allocation of `clone`, excluding immutable state shared by Arc.
    /// Includes collection growth and owned strings without allocating to measure them.
    pub fn clone_allocation_bytes(&self) -> usize {
        fn text(value: &str) -> usize {
            value.len().saturating_mul(2).saturating_add(32)
        }
        fn slots<T>(capacity: usize) -> usize {
            capacity
                .saturating_mul(std::mem::size_of::<T>().saturating_add(1))
                .saturating_mul(4)
        }
        let mut bytes = std::mem::size_of::<Self>()
            .saturating_add(text(&self.root_uri))
            .saturating_add(slots::<(String, DatasetEntry)>(self.entries.capacity()))
            .saturating_add(slots::<(String, String)>(self.graph_heads.capacity()))
            .saturating_add(slots::<String>(self.uncovered_tables.capacity()));
        for (key, entry) in &self.entries {
            bytes = bytes
                .saturating_add(text(key))
                .saturating_add(text(&entry.type_key))
                .saturating_add(text(&entry.dataset_path))
                .saturating_add(entry.native_dataset_branch.as_deref().map_or(0, text))
                .saturating_add(entry.version_metadata.clone_allocation_bytes());
        }
        for (branch, head) in &self.graph_heads {
            bytes = bytes
                .saturating_add(text(branch))
                .saturating_add(text(head));
        }
        for table in &self.uncovered_tables {
            bytes = bytes.saturating_add(text(table));
        }
        if let Some(contract) = &self.schema_contract {
            bytes = bytes
                .saturating_add(text(&contract.schema_ir_hash))
                .saturating_add(text(&contract.schema_identity_domain));
        }
        if let ContractSource::Archive(Some(hash)) = &self.contract_source {
            bytes = bytes.saturating_add(text(hash));
        }
        bytes
            .saturating_add(self.graph_branch.as_deref().map_or(0, text))
            .saturating_add(self.native_branch.as_deref().map_or(0, text))
    }

    pub fn graph_branch(&self) -> Option<&str> {
        self.graph_branch.as_deref()
    }

    /// The native Lance ref this branch snapshot was served from (`None` on
    /// main, for time-travel reads, and for directly built snapshots).
    pub fn native_branch(&self) -> Option<&str> {
        self.native_branch.as_deref()
    }

    /// Exact `graph_head:<branch>` commit id from this snapshot's own pinned
    /// graph-manifest version (`None` = main). Absent on a branch with no commits.
    ///
    /// This exact row is write authority when present. A fresh named branch has
    /// no materialized row yet; callers that need its effective inherited
    /// lineage head must resolve it through `GraphCoordinator`.
    pub fn graph_head(&self, branch: Option<&str>) -> Option<&str> {
        let branch_key = branch.unwrap_or(MAIN_BRANCH_HEAD_KEY);
        self.graph_heads.get(branch_key).map(String::as_str)
    }

    /// The schema contract's head (IR hash, identity version and domain) from
    /// this snapshot's own pinned manifest version. `None` only for a version
    /// written before the contract lived in `__manifest` (a time-travel read
    /// of a stamp-12 version) or a directly built test snapshot.
    pub fn schema_contract(&self) -> Option<&SchemaContractHead> {
        self.schema_contract.as_ref()
    }

    /// The branch rows of this snapshot's own pinned manifest version: every
    /// live branch on a main-bound snapshot, the surface the tests and the DST
    /// assert over; empty on a branch-bound snapshot, whose coordinator's main
    /// is a copy as of its last refresh (RFC "Branch existence in the catalog").
    pub fn branch_rows(&self) -> &BranchRows {
        &self.branch_rows
    }

    /// Whether both snapshots captured the same immutable manifest image.
    pub fn same_manifest_image(&self, other: &Self) -> bool {
        self.root_uri == other.root_uri
            && self.version == other.version
            && self.native_branch == other.native_branch
            && self.schema_contract == other.schema_contract
            && match (&self.manifest_dataset, &other.manifest_dataset) {
                (Some(left), Some(right)) => publisher::manifest_image_matches(
                    left.manifest(),
                    left.manifest_location(),
                    right,
                ),
                _ => false,
            }
    }

    /// Bind the current accepted catalog's aliases onto a historical snapshot
    /// by immutable table identity for query execution.
    ///
    /// Public historical snapshots retain their original aliases. This method
    /// is used only on the operation-local copy behind `run_query_at` and an
    /// explicit snapshot-target query, whose source is typechecked against the
    /// current catalog. A pure type rename can therefore address the same old
    /// table lifetime under its current name. Conversely, a reused name whose
    /// current identity is absent from the historical snapshot is removed from
    /// the execution view, preventing cross-incarnation adoption.
    ///
    /// `live` is the live view `catalog` was accepted against. A bound table
    /// whose pinned version is not exactly the one `live` pins is recorded as
    /// uncovered (`contract_covers`): the catalog's property names were not
    /// published with that version, so a read there resolves each property by
    /// its persisted stable property id instead.
    pub fn bind_catalog_aliases(&mut self, catalog: &Catalog, live: &Snapshot) -> Result<()> {
        // Freeze the historical identity map before changing any aliases. A
        // renamed-away alias may later be reused by a new live type; resolving
        // that replacement first must not remove the only entry needed to bind
        // the original identity under its current renamed alias.
        let historical_by_identity = self
            .entries
            .values()
            .cloned()
            .map(|entry| (entry.identity, entry))
            .collect::<HashMap<_, _>>();
        let schema_ir = catalog.bound_schema_ir().ok_or_else(|| {
            OmniError::manifest_internal(
                "historical query alias binding requires an identity-bound catalog".to_string(),
            )
        })?;
        let table_aliases = schema_ir
            .nodes
            .iter()
            .map(|node| {
                (
                    format!("node:{}", node.name),
                    node.type_id.get(),
                    node.table_incarnation_id.get(),
                )
            })
            .chain(schema_ir.edges.iter().map(|edge| {
                (
                    format!("edge:{}", edge.name),
                    edge.type_id.get(),
                    edge.table_incarnation_id.get(),
                )
            }))
            .collect::<Vec<_>>();

        self.uncovered_tables.clear();
        for (table_key, stable_table_id, incarnation_id) in table_aliases {
            let identity = TableIdentity::new(stable_table_id, incarnation_id)?;

            // An exact alias belonging to another lifetime is actively unsafe:
            // remove it before looking for this catalog type's identity under a
            // historical name.
            self.entries.remove(&table_key);
            if let Some(entry) = historical_by_identity.get(&identity) {
                let covered = live
                    .entries
                    .get(&table_key)
                    .is_some_and(|live_entry| live_entry.same_physical_version(entry));
                if !covered {
                    self.uncovered_tables.insert(table_key.clone());
                }
                self.entries.insert(table_key, entry.clone());
            }
        }
        Ok(())
    }

    /// Whether the accepted contract this view plans against was published
    /// with the version it pins for `type_key`, so its property names name
    /// that version's columns. False only on a historical query view, for a
    /// table pinned at a version other than the live one.
    pub fn contract_covers(&self, type_key: &str) -> bool {
        !self.uncovered_tables.contains(type_key)
    }

    /// Open a backing dataset at its pinned version by qualified graph type key. With read caches present
    /// (live Branch reads), reuse a held handle through the cache (0 open IO on a
    /// warm repeat) and the shared `Session`; otherwise plain-open (Fix 2).
    pub async fn open_dataset(&self, type_key: &str) -> Result<SnapshotDataset> {
        self.open_lance_dataset(type_key)
            .await
            .map(SnapshotDataset::new)
    }

    /// Open the raw Lance dataset for engine-internal read execution.
    ///
    /// `pub` only because the engine crate calls it across the crate boundary;
    /// it is hidden from the documented surface. The engine wraps this type in
    /// its facade `Snapshot` (`crates/omnigraph/src/db/snapshot.rs`) as a
    /// private field, so no engine consumer can reach this method; a
    /// direct dependency on `omnigraph-catalog` steps outside the engine's
    /// contract.
    #[doc(hidden)]
    pub async fn open_lance_dataset(&self, type_key: &str) -> Result<Dataset> {
        let entry = self
            .entries
            .get(type_key)
            .ok_or_else(|| OmniError::manifest(missing_graph_type_at_snapshot(type_key)))?;
        match &self.read_caches {
            Some(caches) => {
                let location = table_uri_for_path(
                    &self.root_uri,
                    &entry.dataset_path,
                    entry.native_dataset_branch.as_deref(),
                )?;
                caches
                    .handles
                    .get_or_open(
                        &entry.dataset_path,
                        entry.native_dataset_branch.as_deref(),
                        entry.published_dataset_version,
                        entry.version_metadata.e_tag(),
                        entry.version_metadata.staged_version(),
                        entry.version_metadata.transaction_uuid(),
                        entry.version_metadata.last_linear_version(),
                        &location,
                        Some(&caches.session),
                        caches.table_wrapper.clone(),
                    )
                    .await
            }
            None => {
                let session =
                    crate::lance_access::statement_session(self.session.store_registry(), 0, 0);
                open_dataset_entry(entry, &self.root_uri, Some(&session)).await
            }
        }
    }

    /// The `T` that `derive` computes from the dataset `type_key` pins in this
    /// snapshot. With read caches (a live branch read) it is computed once per
    /// pinned version and shared: `derive` must be a pure function of that
    /// immutable version, and an error is never stored. Without them it runs
    /// on every call.
    #[doc(hidden)]
    pub async fn derived_from_table<T, F, Fut>(&self, type_key: &str, derive: F) -> Result<Arc<T>>
    where
        T: std::any::Any + Send + Sync,
        F: FnOnce(Dataset) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let entry = self
            .entries
            .get(type_key)
            .ok_or_else(|| OmniError::manifest(missing_graph_type_at_snapshot(type_key)))?;
        let Some(caches) = &self.read_caches else {
            return Ok(Arc::new(
                derive(self.open_lance_dataset(type_key).await?).await?,
            ));
        };
        let key = omnigraph_core::handle_cache::TableHandleKey::new(
            &entry.dataset_path,
            entry.native_dataset_branch.as_deref(),
            entry.published_dataset_version,
            entry.version_metadata.staged_version(),
            entry.version_metadata.e_tag(),
        );
        if let Some(held) = caches.handles.derived::<T>(&key) {
            return Ok(held);
        }
        let derived = Arc::new(derive(self.open_lance_dataset(type_key).await?).await?);
        caches.handles.set_derived(&key, Arc::clone(&derived));
        Ok(derived)
    }

    /// Attach per-graph read caches (shared `Session` + handle cache) so this
    /// snapshot's dataset opens reuse handles and the session. Set by
    /// `Omnigraph::resolved_target` for live Branch reads only.
    pub fn set_read_caches(&mut self, caches: SnapshotReadCaches) {
        self.read_caches = Some(caches);
    }

    /// Graph-manifest version this snapshot was taken from.
    pub fn graph_manifest_version(&self) -> u64 {
        self.version
    }

    /// Store root this snapshot's datasets live under (the object-store
    /// prefix). Consumed by the graph-index artifact path derivation.
    pub fn root_uri(&self) -> &str {
        &self.root_uri
    }

    /// Look up backing-dataset metadata by qualified graph type key.
    pub fn dataset(&self, type_key: &str) -> Option<&DatasetEntry> {
        self.entries.get(type_key)
    }

    /// Iterate over metadata for every backing dataset in this snapshot.
    pub fn datasets(&self) -> impl Iterator<Item = &DatasetEntry> {
        self.entries.values()
    }
}

impl HistoryRecord {
    /// The snapshot of the graph as of this commit, built from the `table`
    /// rows the record carries. Its schema contract is read from the content
    /// the commit names under `__history/schemas/`, never from a `__manifest`
    /// version.
    ///
    /// `session` is the control session of the handle reading the record; the
    /// snapshot's table and contract reads use its store registry.
    pub fn snapshot(
        &self,
        root_uri: &str,
        session: &Arc<lance::session::Session>,
    ) -> Result<Snapshot> {
        let mut snapshot = self.snapshot_as(
            root_uri,
            self.commit.graph_manifest_version,
            self.commit.native_branch.as_deref(),
            session,
        )?;
        snapshot.graph_branch = self.commit.graph_branch.clone();
        Ok(snapshot)
    }

    /// [`Self::snapshot`] as `version` of the ref `native` reads it: labelled
    /// with that version, and holding the head only when `native` wrote it.
    pub(crate) fn snapshot_as(
        &self,
        root_uri: &str,
        version: u64,
        native: Option<&str>,
        session: &Arc<lance::session::Session>,
    ) -> Result<Snapshot> {
        let state = state::manifest_state(
            &self.tables,
            &self.commit,
            None,
            &Arc::default(),
            version,
            native,
        )?;
        let mut snapshot =
            ManifestCoordinator::snapshot_from_state(root_uri, state, Arc::clone(session));
        snapshot.contract_source = ContractSource::Archive(self.commit.schema_content_hash.clone());
        snapshot.graph_branch = native
            .map(branch_names::logical_branch_name)
            .map(str::to_string);
        snapshot.native_branch = native.map(str::to_string);
        Ok(snapshot)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestIncarnation {
    pub version: u64,
    pub e_tag: Option<String>,
    timestamp_nanos: Option<u128>,
    branch_identifier: lance::dataset::refs::BranchIdentifier,
}

impl ManifestIncarnation {
    /// Whether this incarnation and `other` belong to one branch lifetime.
    pub fn same_lifetime(&self, other: &Self) -> bool {
        self.branch_identifier == other.branch_identifier
    }

    /// Whether installing this incarnation over `installed` never moves the
    /// handle backwards within one lifetime: a version at least as new (an
    /// equal version may carry another image, the root replaced underneath
    /// the handle). Lifetimes have no order; `Omnigraph::install_coordinator`
    /// decides a lifetime change by the provenance of the clone instead.
    pub fn supersedes(&self, installed: &Self) -> bool {
        self.same_lifetime(installed) && self.version >= installed.version
    }

    pub fn matches(&self, held: &Self) -> bool {
        if self.version != held.version || self.branch_identifier != held.branch_identifier {
            return false;
        }
        match (&self.e_tag, &held.e_tag) {
            (Some(latest), Some(current)) => latest == current,
            _ => match (self.timestamp_nanos, held.timestamp_nanos) {
                (Some(latest), Some(current)) => latest == current,
                // Some object stores can omit both e_tag and manifest timestamp
                // from the reachable API. In that narrow case the version-number
                // probe is the strongest available identity.
                _ => true,
            },
        }
    }
}

/// Immutable probe handle captured from one exact manifest dataset
/// incarnation.
///
/// It retains only Lance's pinned Dataset handle plus the active branch and
/// incarnation token. It does not carry mutable graph-head state or a lineage
/// projection, so callers cannot mistake it for publish authority.
#[derive(Debug, Clone)]
pub struct CapturedManifestProbe {
    dataset: Dataset,
    active_branch: Option<String>,
    captured: ManifestIncarnation,
    /// The main the branch resolved through, whose rows answer the lifetime
    /// without a request; `None` on main.
    main: Option<Dataset>,
    /// Shared with the coordinator this probe was captured from.
    flights: Arc<ManifestProbeFlights>,
}

impl CapturedManifestProbe {
    pub async fn probe_latest_incarnation(&self) -> Result<ManifestIncarnation> {
        probe_latest_incarnation_shared(
            &self.flights,
            &self.dataset,
            self.active_branch.as_deref(),
            self.main.as_ref(),
        )
        .await
    }

    pub async fn is_current(&self) -> Result<bool> {
        Ok(self
            .probe_latest_incarnation()
            .await?
            .matches(&self.captured))
    }

    /// The incarnation this handle was captured at.
    pub fn captured(&self) -> &ManifestIncarnation {
        &self.captured
    }
}

/// The flights of one coordinator's freshness probes and of every capture
/// of it, by the exact view probed.
pub(crate) type ManifestProbeFlights =
    probe_flights::ProbeFlights<ManifestProbeKey, ManifestIncarnation, OmniError>;

/// Everything a freshness probe reads before it asks the store: the held
/// `__manifest` image (its location, version and identity), the branch it
/// probes for, and the main image whose rows answer a branch's lifetime. Two
/// probes with one key ask the store the same question and interpret the
/// answer the same way, so concurrent callers with one key may share one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ManifestProbeKey {
    held: ManifestImage,
    active_branch: Option<String>,
    main: Option<ManifestImage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ManifestImage {
    uri: String,
    native_branch: Option<String>,
    version: u64,
    e_tag: Option<String>,
    timestamp_nanos: u128,
}

impl ManifestImage {
    fn of(dataset: &Dataset) -> Self {
        Self {
            uri: dataset.uri().to_string(),
            native_branch: dataset.manifest().branch.clone(),
            version: dataset.version().version,
            e_tag: dataset.manifest_location().e_tag.clone(),
            timestamp_nanos: dataset.manifest().timestamp_nanos,
        }
    }
}

/// [`probe_dataset_latest_incarnation`] through `flights`: callers that
/// overlap on one held view share a probe that started after each of them
/// arrived (`read:2`), so a commit acknowledged before a caller began is in
/// its answer. Each probe that runs is counted once.
async fn probe_latest_incarnation_shared(
    flights: &ManifestProbeFlights,
    dataset: &Dataset,
    active_branch: Option<&str>,
    main: Option<&Dataset>,
) -> Result<ManifestIncarnation> {
    let key = ManifestProbeKey {
        held: ManifestImage::of(dataset),
        active_branch: active_branch.map(str::to_string),
        main: main.map(ManifestImage::of),
    };
    let dataset = dataset.clone();
    let active_branch = active_branch.map(str::to_string);
    let main = main.cloned();
    flights
        .probe(key, move || {
            let dataset = dataset.clone();
            let active_branch = active_branch.clone();
            let main = main.clone();
            async move {
                crate::instrumentation::record_probe();
                probe_dataset_latest_incarnation(&dataset, active_branch.as_deref(), main.as_ref())
                    .await
            }
        })
        .await
}

/// The latest attached version of `dataset`'s location (main or the branch
/// tree it is checked out on), asked for by name from the version it holds.
///
/// `latest_version_id` lists `_versions/`. On a store whose listing is
/// ordered (S3, GCS, Azure) that is one request returning up to a thousand
/// keys however few of them are new, and a warm read pays it on every query.
/// Attached versions are contiguous: Lance writes version `v + 1` only with a
/// put-if-absent over a read of `v`, and nothing deletes a version of a live
/// branch's `__manifest`, so while the held version `v` exists the first
/// absent name above it ends the history. (`cleanup` collects a retired
/// branch's whole tree; the named-branch probe's identifier read catches
/// that.) A reclamation of old `__manifest` versions must keep every version
/// above one a live handle holds.
///
/// The probe HEADs `v` and `v + 1` together, then `v + 2` when `v + 1`
/// exists. `v` must answer: a removed or unreadable `__manifest` answers "not
/// found" for every name, and only the listing reports it as the failure it
/// is. A gap of more than two versions, a detached handle, an absent `v` or
/// any error falls back to the listing, which stays the authority. Like the
/// listing, the probe relies on the store showing a completed write to a
/// later request.
async fn latest_attached_version(dataset: &Dataset) -> lance::Result<u64> {
    let held = dataset.version().version;
    if !lance_table::format::is_detached_version(held) {
        let scheme = dataset.manifest_location().naming_scheme;
        let base = dataset.branch_location().path;
        let store = dataset.object_store(None).await?;
        let [at, next, after] = [held, held + 1, held + 2].map(|v| scheme.manifest_path(&base, v));
        let (held_present, next_present) = futures::join!(store.exists(&at), store.exists(&next));
        match (held_present, next_present) {
            (Ok(true), Ok(false)) => return Ok(held),
            (Ok(true), Ok(true)) => {
                if let Ok(false) = store.exists(&after).await {
                    return Ok(held + 1);
                }
            }
            _ => {}
        }
    }
    dataset.latest_version_id().await
}

/// The latest incarnation of `dataset`'s branch: main's version number; a
/// named branch's chain version with its row's identifier when `main` is held
/// at or above the branch-row stamp, with the ref's identifier otherwise.
async fn probe_dataset_latest_incarnation(
    dataset: &Dataset,
    active_branch: Option<&str>,
    main: Option<&Dataset>,
) -> Result<ManifestIncarnation> {
    if active_branch.is_none() {
        return Ok(ManifestIncarnation {
            version: latest_attached_version(dataset)
                .await
                .map_err(OmniError::storage)?,
            e_tag: dataset.manifest_location().e_tag.clone(),
            timestamp_nanos: Some(dataset.manifest().timestamp_nanos),
            branch_identifier: lance::dataset::refs::BranchIdentifier::main(),
        });
    }
    let branch = active_branch.expect("named-branch arm checked above");
    if let Some(main) = main
        && migrations::supports_branch_rows(migrations::guard_stamp(main)?)
    {
        return probe_latest_incarnation_by_rows(dataset, branch, main).await;
    }
    // A named branch's native identifier is its lifetime witness. Pair it with
    // the branch-local latest version instead of loading the manifest body:
    // version changes catch ordinary commits, while the identifier catches a
    // same-source delete/recreate even when version, e-tag, and timestamp all
    // repeat. Read the version first so a recreation between the two probes
    // yields the replacement identifier rather than a false match to the held
    // lifetime.
    let held = async {
        let version = latest_attached_version(dataset)
            .await
            .map_err(|error| branch_ref_error(error, branch))?;
        let native = dataset.manifest().branch.as_deref().ok_or_else(|| {
            OmniError::manifest_internal("named coordinator has no native manifest ref")
        })?;
        let branch_identifier =
            crate::branch_control::get_live_manifest_branch_contents(dataset, native)
                .await?
                .identifier;
        Ok::<_, OmniError>(ManifestIncarnation {
            version,
            e_tag: None,
            timestamp_nanos: None,
            branch_identifier,
        })
    }
    .await;
    match held {
        Ok(incarnation) => return Ok(incarnation),
        Err(OmniError::BranchNotFound { .. } | OmniError::Storage(_)) => {}
        Err(error) => return Err(error),
    }
    let native = resolve_native_manifest_branch(dataset, branch).await?;
    let replacement = dataset
        .checkout_branch(&native)
        .await
        .map_err(|error| branch_ref_error(error, branch))?;
    let branch_identifier = crate::branch_control::dataset_branch_identifier(&replacement)
        .await
        .map_err(|error| branch_ref_error(error, branch))?;
    Ok(ManifestIncarnation {
        version: replacement.version().version,
        e_tag: None,
        timestamp_nanos: None,
        branch_identifier,
    })
}

/// The row arm of [`probe_dataset_latest_incarnation`]: the held chain's
/// latest version under its row's identifier, or, for a chain that cannot be
/// listed, `branch` resolved again through main's latest rows.
async fn probe_latest_incarnation_by_rows(
    dataset: &Dataset,
    branch: &str,
    main: &Dataset,
) -> Result<ManifestIncarnation> {
    let native = dataset.manifest().branch.as_deref().ok_or_else(|| {
        OmniError::manifest_internal("named coordinator has no native manifest tree")
    })?;
    let rows = BranchRows::decode(main.manifest())?;
    let held = match rows.branch(native) {
        Some(row) => latest_attached_version(dataset)
            .await
            .map_err(OmniError::storage)
            .map(|version| ManifestIncarnation {
                version,
                e_tag: None,
                timestamp_nanos: None,
                branch_identifier: row.identifier.clone(),
            }),
        None => Err(OmniError::BranchNotFound {
            branch: branch.to_string(),
        }),
    };
    match held {
        Ok(incarnation) => return Ok(incarnation),
        Err(OmniError::BranchNotFound { .. } | OmniError::Storage(_)) => {}
        Err(error) => return Err(error),
    }
    let latest = main.latest_version_id().await.map_err(OmniError::storage)?;
    let main = main
        .checkout_version(latest)
        .await
        .map_err(OmniError::storage)?;
    let row = BranchRows::decode(main.manifest())?
        .by_logical(branch)
        .cloned()
        .ok_or_else(|| OmniError::BranchNotFound {
            branch: branch.to_string(),
        })?;
    let replacement =
        layout::checkout_manifest_branch(&main, &row.native, VersionResolution::Latest)
            .await
            .map_err(|error| layout::branch_tree_error(error, branch))?;
    Ok(ManifestIncarnation {
        version: replacement.version().version,
        e_tag: None,
        timestamp_nanos: None,
        branch_identifier: row.identifier,
    })
}

impl DatasetUpdate {
    pub fn to_create_table_version_request(&self) -> CreateTableVersionRequest {
        self.version_metadata.to_create_table_version_request(
            &self.type_key,
            self.published_dataset_version,
            self.entity_count,
            self.native_dataset_branch.as_deref(),
        )
    }
}

/// Immutable graph-level identity of one physical table lifetime.
///
/// `stable_table_id` survives supported type renames. Dropping and re-adding a
/// type mints a new `table_incarnation_id`, so old version and tombstone rows
/// can never alias the replacement even when it reuses the same display name.
/// Both components are non-zero; zero remains the sentinel for "no table" in
/// external formats and is never persisted on a table-bearing manifest row.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct TableIdentity {
    pub stable_table_id: u64,
    pub table_incarnation_id: u64,
}

impl TableIdentity {
    pub fn new(stable_table_id: u64, table_incarnation_id: u64) -> Result<Self> {
        let identity = Self {
            stable_table_id,
            table_incarnation_id,
        };
        identity.validate()?;
        Ok(identity)
    }

    pub fn validate(self) -> Result<()> {
        if self.stable_table_id == 0 || self.table_incarnation_id == 0 {
            return Err(OmniError::manifest(format!(
                "table identity components must be non-zero (stable_table_id={}, \
                 table_incarnation_id={})",
                self.stable_table_id, self.table_incarnation_id
            )));
        }
        Ok(())
    }
}

impl std::fmt::Display for TableIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:016x}:{:016x}",
            self.stable_table_id, self.table_incarnation_id
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRegistration {
    pub identity: TableIdentity,
    pub table_key: String,
    pub table_path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableTombstone {
    pub identity: TableIdentity,
    pub table_key: String,
    pub tombstone_version: u64,
}

/// A live graph branch's `__manifest` as the collector reads it: one open,
/// every observation from that open, so a publication is visible to all of
/// them or to none.
#[derive(Clone)]
pub struct CollectorBranch {
    root_uri: String,
    branch: Option<String>,
    dataset: Dataset,
    identifier: lance::dataset::refs::BranchIdentifier,
}

impl CollectorBranch {
    pub fn head_version(&self) -> u64 {
        self.dataset.version().version
    }

    pub fn identifier(&self) -> &lance::dataset::refs::BranchIdentifier {
        &self.identifier
    }

    /// A fresh authority inventory: main's latest rows at or above the
    /// branch-row stamp, the refs below it; the held dataset caches neither.
    pub async fn live_identifiers(&self) -> Result<Vec<lance::dataset::refs::BranchIdentifier>> {
        let main =
            open_manifest_dataset_with_session(&self.root_uri, None, &self.dataset.session())
                .await?;
        let mut identifiers = match layout::has_branch_rows(&main) {
            true => BranchRows::decode(main.manifest())?
                .live()
                .map(|row| row.identifier.clone())
                .collect::<Vec<_>>(),
            false => crate::branch_control::list_live_manifest_branch_contents(&self.dataset)
                .await?
                .into_values()
                .map(|contents| contents.identifier)
                .collect(),
        };
        identifiers.push(lance::dataset::refs::BranchIdentifier::main());
        Ok(identifiers)
    }

    pub fn dataset(&self) -> &Dataset {
        &self.dataset
    }

    /// The commit graph of the head the opened version holds, the same
    /// immutable dataset as the table roots, over the settled commits
    /// `history` has read.
    pub async fn commit_graph(
        &self,
        history: &crate::commit_graph::HistoryCache,
    ) -> Result<crate::commit_graph::CommitGraph> {
        let rows = state::read_manifest_rows_projected(&self.dataset).await?;
        Ok(crate::commit_graph::CommitGraph::from_head(
            &self.root_uri,
            self.dataset.session(),
            rows.head,
            rows.buffer.commits(),
            history.clone(),
        )
        .with_registry(Arc::new(rows.registry), &self.dataset))
    }

    /// The attached version numbers up to the opened version, ascending, from
    /// the `_versions/` listing alone: `Dataset::version_refs` reads no
    /// manifest (`Dataset::versions` reads and decodes every one, one after
    /// another). A version published after the open is listed by the store
    /// and dropped here.
    pub async fn version_numbers(&self) -> Result<Vec<u64>> {
        let head = self.head_version();
        Ok(self
            .dataset
            .version_refs()
            .await
            .map_err(OmniError::storage)?
            .into_iter()
            .map(|version| version.version)
            .filter(|version| *version <= head)
            .collect())
    }

    /// The listed `versions`' manifests, read through the opened branch in
    /// the order given, as many at once as the store's I/O parallelism allows
    /// (Lance's own bound: 8 on a local store, 64 on object storage). Each
    /// read resolves the version's manifest path with a HEAD (V2, else V1),
    /// then reads the manifest. A manifest whose body names another version
    /// than the listed path it was read from is refused: `checkout_version`
    /// does not compare them, and a caller keyed by the body's number would
    /// lose the listed version.
    pub async fn read_versions(&self, versions: &[u64]) -> Result<Vec<lance::dataset::Version>> {
        use futures::{StreamExt, TryStreamExt};
        let concurrency = self
            .dataset
            .object_store(None)
            .await
            .map_err(OmniError::storage)?
            .io_parallelism();
        futures::stream::iter(versions.iter().copied())
            .map(|version| async move {
                let dataset = retention::open_exact_manifest_version(
                    &self.dataset,
                    self.dataset.manifest().branch.as_deref(),
                    version,
                )
                .await?;
                Ok(dataset.version())
            })
            .buffered(concurrency.max(1))
            .try_collect()
            .await
    }

    /// Every pin the branch has held up to the opened version.
    pub async fn rows(&self) -> Result<Vec<DatasetEntry>> {
        state::read_manifest_entries(&self.root_uri, &self.dataset).await
    }

    /// The snapshot at the opened version.
    pub async fn snapshot(&self) -> Result<Snapshot> {
        let mut snapshot = ManifestCoordinator::snapshot_from_state(
            &self.root_uri,
            read_manifest_state(&self.dataset).await?,
            self.dataset.session(),
        );
        snapshot.graph_branch = self.branch.clone();
        snapshot.native_branch = self.dataset.manifest().branch.clone();
        Ok(snapshot)
    }

    /// The snapshot at a retained `version` of the branch, through `history`,
    /// as [`ManifestCoordinator::snapshot_at_in_with_session`] serves it; `None` for a
    /// version below the genesis commit, which holds no table to protect.
    pub async fn snapshot_at(
        &self,
        version: u64,
        history: &crate::commit_graph::HistoryCache,
    ) -> Result<Option<Snapshot>> {
        let branch = self.branch.as_deref();
        // The opened branch checks the version out itself: no reopen from the
        // root, and the version belongs to the incarnation this run holds.
        let dataset = retention::open_exact_manifest_version(
            &self.dataset,
            self.dataset.manifest().branch.as_deref(),
            version,
        )
        .await?;
        let state = graph::version_state(
            &self.root_uri,
            &dataset,
            history.objects(),
            &self.dataset.session(),
        )
        .await?;
        ManifestCoordinator::version_snapshot(&self.root_uri, branch, version, dataset, state)
    }
}

/// Metadata-only rebinding of one live table identity to a new alias.
///
/// `table_path` is the path the caller observed. The publisher requires it to
/// equal the currently registered path and rewrites only the registration row;
/// no `table_version` row is emitted, so the Lance version is preserved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRename {
    pub identity: TableIdentity,
    pub expected_table_key: String,
    pub table_key: String,
    pub table_path: String,
}

#[derive(Debug, Clone)]
pub enum ManifestChange {
    SchemaContract(SchemaContractRow),
    Update(DatasetUpdate),
    RegisterTable(TableRegistration),
    RenameTable(TableRename),
    Tombstone(TableTombstone),
}

/// One table-version authority assertion supplied to a publish attempt.
///
/// The map key is the immutable table identity. `table_key` is retained only
/// as a diagnostic binding and is itself checked, so a caller prepared before a
/// metadata-only rename cannot accidentally publish against the renamed table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableVersionExpectation {
    pub table_key: String,
    pub table_version: u64,
    pub native_ref: NativeRefPin,
}

/// The native ref a pinned data version was read on. `Exact` pins the
/// registration itself, `Exact(None)` is the root lineage; `Unchecked` is for a
/// producer that pins a data version without a registration in hand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativeRefPin {
    Unchecked,
    Exact(Option<String>),
}

pub type ExpectedTableVersions = HashMap<TableIdentity, TableVersionExpectation>;

/// Open this dataset at its pinned version directly by location (Fix 2),
/// without the Lance namespace — which would full-scan `__manifest` twice per
/// open (`describe_table` + `describe_table_version`). The resolved Snapshot
/// already holds the path, version, and branch. Branches are Lance native
/// branches, so `with_branch` resolves `{base}/tree/{branch}` from the base
/// URI; main uses `with_version`.
pub async fn open_dataset_entry(
    entry: &DatasetEntry,
    root_uri: &str,
    session: Option<&Arc<lance::session::Session>>,
) -> Result<Dataset> {
    // The branch-qualified location is the dataset that physically holds this
    // version: main at `{table_path}`, a branch at
    // `{table_path}/tree/{branch}` (Lance native-branch storage). `with_version`
    // then resolves the version within THAT dataset's `_versions` — a branch
    // version lives under `tree/{branch}/_versions`, not the base. This
    // matches the physical layout the namespace path resolved, without the
    // per-open `__manifest` scan.
    let location = table_uri_for_path(
        root_uri,
        &entry.dataset_path,
        entry.native_dataset_branch.as_deref(),
    )?;
    // Route through the one opener (Fix 3). With no session this is exactly
    // the Fix-2 `from_uri(location).with_version`. This is the uncached
    // fallback (a snapshot detached from its graph's read caches); the
    // cached path (`Snapshot::open_lance_dataset` → handle cache) calls the same opener on
    // a miss with the shared session, so both paths count on the per-query
    // `table_wrapper`.
    crate::instrumentation::open_pinned_dataset(
        &location,
        entry.published_dataset_version,
        entry.version_metadata.staged_version(),
        entry.version_metadata.transaction_uuid(),
        entry.version_metadata.last_linear_version(),
        session,
        crate::instrumentation::table_wrapper(),
    )
    .await
}

pub fn table_path_for_identity(table_key: &str, identity: TableIdentity) -> Result<String> {
    if table_key.strip_prefix("node:").is_some() {
        return Ok(format!(
            "nodes/{:016x}-{:016x}",
            identity.stable_table_id, identity.table_incarnation_id
        ));
    }
    if is_edge_table_key(table_key) {
        return Ok(format!(
            "edges/{:016x}-{:016x}",
            identity.stable_table_id, identity.table_incarnation_id
        ));
    }
    Err(OmniError::manifest(format!(
        "invalid table key '{}'",
        table_key
    )))
}

/// An update to apply to the manifest via `commit`.
#[derive(Debug, Clone)]
pub struct DatasetUpdate {
    pub identity: TableIdentity,
    pub type_key: String,
    pub published_dataset_version: u64,
    pub native_dataset_branch: Option<String>,
    pub entity_count: u64,
    pub version_metadata: TableVersionMetadata,
}

/// Coordinates cross-dataset state through the namespace `__manifest` table.
///
/// A `table` row registers a table and carries its current pin; the publish
/// that replaces the rows of a branch's `__manifest` is the graph publish
/// boundary, and the rows of one version are the graph snapshot.
pub struct PreparedManifestOpen {
    root_uri: String,
    dataset: Dataset,
}

/// What a refresh found at the branch's latest version (RFC "Branch
/// existence in the catalog" §Readers): the held image, a version carrying the
/// held rows under another config map, or rows read again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshOutcome {
    /// The held version is the latest: nothing moved.
    Unchanged,
    /// A later version with the same data files and schema: the dataset and
    /// the branch rows were swapped, every row, pin and cache keyed on them
    /// stands.
    MetadataOnly,
    /// The rows were read again from the latest version.
    Reloaded,
}

impl RefreshOutcome {
    /// Whether the refresh replaced the table state a read cache is keyed on.
    pub fn reloaded_rows(self) -> bool {
        self == Self::Reloaded
    }
}

pub struct ManifestCoordinator {
    captured_contract: Option<Arc<SchemaContractRow>>,
    root_uri: String,
    dataset: Dataset,
    pub known_state: ManifestState,
    active_branch: Option<String>,
    /// The native Lance ref `active_branch` resolved to at open time
    /// (`{logical}.{incarnation}`, or the bare name for a legacy ref). `None`
    /// on main. Forks copy this exact name, so a recreated branch never
    /// shares physical paths with a dead incarnation.
    native_branch: Option<String>,
    /// Lance-native lifetime captured coherently with `dataset` and
    /// `known_state`. A named ref keeps this value across ordinary commits and
    /// receives a new value after delete/recreate.
    branch_identifier: lance::dataset::refs::BranchIdentifier,
    /// The main `__manifest` a branch-bound coordinator resolved its branch
    /// through, whose rows hold the branch's existence and identifier (RFC
    /// "Branch existence in the catalog" §Readers); `None` when main-bound.
    main: Option<Dataset>,
    publisher: Arc<dyn ManifestBatchPublisher>,
    /// A branch-bound coordinator's publisher of main, built on its first
    /// control fact and kept, so its acknowledged image serves the next.
    main_publisher: std::sync::OnceLock<Arc<dyn ManifestBatchPublisher>>,
    /// The head commit's record and the `table` rows of the `__manifest`
    /// version `known_state` was read at.
    head: Arc<HistoryRecord>,
    /// The buffer of that same version.
    buffer: Arc<CommitBuffer>,
    /// The block registry rows that version's hot fragment holds.
    registry: Arc<LineageRegistry>,
    history: HistoryCache,
    /// The freshness probes callers of this coordinator and of its captures
    /// are waiting on, shared so overlapping callers share one.
    probe_flights: Arc<ManifestProbeFlights>,
}

/// The history block an addressable commit id names; `None` for any other id.
fn commit_block(graph_commit_id: &str) -> Option<ulid::Ulid> {
    omnigraph_core::graph_commit_id::parse_history_block_id(graph_commit_id)
        .ok()
        .flatten()
        .map(|id| id.block)
}

decide_seam! {
    /// A refresh has opened and decoded a replacement manifest and has not
    /// installed it. Failure here must leave the old coordinator coherent.
    /// Crossed by reads only, which no case step kind names yet.
    pub static READ_REFRESH_POST_STATE_PRE_LINEAGE = ("read.refresh_post_state_pre_lineage", Unreachable, [Fail]);
}

decide_seam! {
    /// After a create's row landed on main and before its tree is written: a
    /// failure leaves a live row with no tree, the not-ready branch, which
    /// `branch delete` removes and `cleanup` keeps the fork point for.
    pub static BRANCH_CREATE_POST_ROW = ("branch_create.post_row", BranchCreate, [Fail]);
}

decide_seam! {
    /// The accepted registration's native ref is durable. Its shallow clone
    /// still has no head, so this branch remains not ready.
    pub static BRANCH_CREATE_POST_REF = ("branch_create.post_ref", BranchCreate, [Fail]);
}

decide_seam! {
    /// After a create's tree is written and before main is probed for a
    /// delete that overtook the row: the branch exists; only the probe and
    /// the acknowledgement are lost.
    pub static BRANCH_CREATE_POST_TREE = ("branch_create.post_tree", BranchCreate, [Fail]);
}

decide_seam! {
    /// After a delete's tombstone landed on the branch's chain and before
    /// its retired row on main: the branch refuses reads and writes
    /// `branch_deleted` and still lists; the next `branch delete` of the
    /// name settles the history again and finishes.
    pub static BRANCH_DELETE_POST_TOMBSTONE = ("branch_delete.post_tombstone", BranchDelete, [Fail]);
}

decide_seam! {
    /// Before a delete's first effect at or above the branch-row stamp, the
    /// tombstone, once the row resolved, the fence was read and the tree's
    /// readiness is known: a failure here leaves the branch as it was.
    pub static BRANCH_DELETE_PRE_TOMBSTONE = ("branch_delete.pre_tombstone", BranchDelete, [Fail]);
}

decide_seam! {
    /// After a delete's retired row landed on main and before the process
    /// releases its claim: the branch is gone; only the acknowledgement is lost.
    pub static BRANCH_DELETE_POST_RETIRED_ROW = ("branch_delete.post_retired_row", BranchDelete, [Fail]);
}

/// Where a create takes its fork point: main's version each attempt loads,
/// so the row forks from the version it lands beside, or a fixed version
/// of the source, whose schema contract main's must still be.
enum ForkPoint {
    MainAtAttempt,
    Fixed {
        version: u64,
        contract: Option<SchemaContractHead>,
        snapshot: cleanup_release::ReleaseSnapshot,
    },
}

/// One create's row as every attempt builds it: the names and identity the
/// create minted before its first attempt, and where the branch starts.
struct CreateRow {
    name: String,
    native: String,
    attempt_id: String,
    created_at: u64,
    fork: ForkPoint,
    source_native: Option<String>,
    source_identifier: lance::dataset::refs::BranchIdentifier,
}

impl CreateRow {
    /// The row over what `attempt` loaded (RFC "Branch existence in the
    /// catalog" §Create): its own row unchanged once a put of this create
    /// landed it, else every check of the create over the loaded rows.
    fn row_for(&self, attempt: &RowAttempt<'_>) -> Result<BranchRow> {
        let landed = attempt.branch_rows.branch(&self.native);
        if let Some(own) = landed.filter(|row| row.attempt_id == self.attempt_id) {
            return Ok(own.clone());
        }
        if attempt.branch_rows.is_retired(&self.native) {
            return Err(OmniError::BranchDeleted {
                branch: self.name.clone(),
            });
        }
        attempt.branch_rows.refuse_create_overlap(&self.name)?;
        let parent_version = match &self.fork {
            ForkPoint::MainAtAttempt => attempt.version,
            ForkPoint::Fixed {
                version,
                contract,
                snapshot,
            } => {
                attempt.release.check_snapshot(snapshot, None)?;
                if attempt.release.preparing.is_some() {
                    return Err(OmniError::manifest_read_set_changed(
                        "cleanup_release",
                        Some("completed".to_string()),
                        Some("preparing".to_string()),
                    ));
                }
                if attempt.schema_contract != contract.as_ref() {
                    return Err(OmniError::branch_start_refused(
                        snapshot.commit.clone(),
                        crate::error::BranchStartRefusal::SchemaChanged,
                    ));
                }
                *version
            }
        };
        let parent = match &self.source_native {
            None => MAIN_BRANCH_HEAD_KEY.to_string(),
            Some(source_native) => {
                let live = attempt
                    .branch_rows
                    .branch(source_native)
                    .is_some_and(|row| row.identifier == self.source_identifier);
                if !live {
                    return Err(OmniError::BranchDeleted {
                        branch: crate::branch_names::logical_branch_name(source_native).to_string(),
                    });
                }
                source_native.clone()
            }
        };
        Ok(BranchRow {
            native: self.native.clone(),
            identifier: lance::dataset::refs::BranchIdentifier::new(
                &self.source_identifier,
                parent_version,
            ),
            parent,
            parent_version,
            created_at: self.created_at,
            attempt_id: self.attempt_id.clone(),
        })
    }
}

/// The wall clock in Unix seconds: what a branch row and a tombstone record.
fn unix_seconds() -> Result<u64> {
    Ok(u64::try_from(omnigraph_core::metadata::now_micros()? / 1_000_000).unwrap_or_default())
}

impl ManifestCoordinator {
    /// Take an operation-local copy of this exact immutable view. The caller
    /// still checks its authority after acquiring the operation's gates.
    pub fn capture(&self) -> Self {
        Self {
            captured_contract: self.captured_contract.clone(),
            root_uri: self.root_uri.clone(),
            dataset: self.dataset.clone(),
            known_state: self.known_state.clone(),
            active_branch: self.active_branch.clone(),
            native_branch: self.native_branch.clone(),
            branch_identifier: self.branch_identifier.clone(),
            main: self.main.clone(),
            publisher: Arc::clone(&self.publisher),
            main_publisher: self.shared_main_publisher(),
            head: Arc::clone(&self.head),
            buffer: Arc::clone(&self.buffer),
            registry: Arc::clone(&self.registry),
            history: self.history.clone(),
            probe_flights: Arc::clone(&self.probe_flights),
        }
    }

    /// The main-publisher cell, filled first when this coordinator is
    /// branch-bound, so a capture shares the publisher and the acknowledged
    /// image its row commits leave behind.
    fn shared_main_publisher(&self) -> std::sync::OnceLock<Arc<dyn ManifestBatchPublisher>> {
        if self.active_branch.is_some() {
            self.main_publisher();
        }
        self.main_publisher.clone()
    }

    fn default_batch_publisher(
        root_uri: &str,
        active_branch: Option<&str>,
        native: Option<&str>,
        control_session: Arc<lance::session::Session>,
        admission: Option<u64>,
    ) -> Arc<dyn ManifestBatchPublisher> {
        let mut publisher = GraphNamespacePublisher::new_with_session(
            root_uri,
            active_branch,
            Arc::clone(&control_session),
        );
        publisher.admission = admission;
        publisher.captured_native = native.map(str::to_owned);
        publisher_seam::decorate(
            Arc::new(publisher),
            root_uri,
            active_branch,
            native,
            &control_session,
            admission,
        )
    }

    /// The cluster admission this coordinator's publications must assert.
    pub fn writer_admission(&self) -> Option<u64> {
        self.publisher.writer_admission()
    }

    /// Bind a freshly opened coordinator before sharing it with any writer.
    /// The publisher keeps the image the open read.
    pub fn bind_writer_admission(&mut self, generation: u64) {
        self.publisher = self
            .publisher
            .bound_to_admission(self.native_branch.as_deref(), generation)
            .unwrap_or_else(|| {
                Self::default_batch_publisher(
                    &self.root_uri,
                    self.active_branch.as_deref(),
                    self.native_branch.as_deref(),
                    self.dataset.session(),
                    Some(generation),
                )
            });
        self.main_publisher = std::sync::OnceLock::new();
    }

    /// A coordinator of `active_branch` over one opened `__manifest` version,
    /// with the default publisher and no settled commit read.
    fn from_opened(root_uri: &str, opened: OpenedManifest, active_branch: Option<String>) -> Self {
        let OpenedManifest {
            dataset,
            known_state,
            rows,
            branch_identifier,
            native_branch,
            main,
        } = opened;
        let publisher = Self::default_batch_publisher(
            root_uri,
            active_branch.as_deref(),
            native_branch.as_deref(),
            dataset.session(),
            None,
        );
        let ManifestRows {
            tables,
            head,
            buffer,
            schema_contract,
            registry,
            ..
        } = rows;
        Self {
            captured_contract: schema_contract.map(Arc::new),
            root_uri: root_uri.trim_end_matches('/').to_string(),
            dataset,
            known_state,
            active_branch,
            native_branch,
            branch_identifier,
            main,
            publisher,
            main_publisher: std::sync::OnceLock::new(),
            head: Arc::new(HistoryRecord {
                commit: head,
                tables,
            }),
            buffer: Arc::new(buffer),
            registry: Arc::new(registry),
            history: HistoryCache::default(),
            probe_flights: Arc::default(),
        }
    }

    fn snapshot_from_state(
        root_uri: &str,
        state: ManifestState,
        session: Arc<lance::session::Session>,
    ) -> Snapshot {
        Snapshot {
            root_uri: root_uri.trim_end_matches('/').to_string(),
            version: state.version,
            entries: state
                .entries
                .into_iter()
                .map(|entry| (entry.type_key.clone(), entry))
                .collect(),
            schema_contract: state.schema_contract,
            branch_rows: state.branch_rows,
            contract_source: ContractSource::Manifest,
            captured_contract: None,
            manifest_dataset: None,
            session,
            graph_heads: state.graph_heads,
            graph_branch: None,
            native_branch: None,
            read_caches: None,
            uncovered_tables: HashSet::new(),
        }
    }

    #[cfg(test)]
    fn with_batch_publisher(mut self, publisher: Arc<dyn ManifestBatchPublisher>) -> Self {
        self.publisher = publisher;
        self
    }

    /// Test-only composition of the two init halves; production init goes
    /// through them separately so the commit point is a caller-visible
    /// boundary (issue #495).
    #[cfg(any(test, feature = "test-util"))]
    pub async fn init(root_uri: &str, catalog: &Catalog) -> Result<Self> {
        let control_session = crate::lance_access::control_session();
        let attempt = GenesisManifestAttempt::mint(catalog.system_columns)?;
        let contract = SchemaContractRow::for_test_catalog(catalog)?;
        let dataset =
            Self::init_commit(root_uri, catalog, &contract, &control_session, &attempt).await?;
        Self::finish_init(root_uri, dataset).await
    }

    /// Commit half of manifest init; ends at the `__manifest` Create commit
    /// (assembled in `init_manifest_graph`).
    #[doc(hidden)]
    pub async fn init_commit(
        root_uri: &str,
        catalog: &Catalog,
        contract: &SchemaContractRow,
        control_session: &Arc<lance::session::Session>,
        attempt: &GenesisManifestAttempt,
    ) -> std::result::Result<Dataset, ManifestInitError> {
        init_manifest_graph(
            root_uri.trim_end_matches('/'),
            catalog,
            contract,
            control_session,
            attempt,
        )
        .await
    }

    pub async fn read_schema_contract(&self) -> Result<SchemaContractRow> {
        if let Some(row) = &self.captured_contract
            && self.known_state.schema_contract.as_ref() == Some(&row.head)
        {
            return Ok((**row).clone());
        }
        if let Some(batch) = self.publisher.cached_rows(&self.dataset) {
            return state::schema_contract_from_batch(
                &self.dataset,
                &batch,
                self.known_state.schema_contract.as_ref(),
            );
        }
        read_schema_contract_row(&self.dataset, self.known_state.schema_contract.as_ref()).await
    }

    pub async fn read_schema_contract_for_snapshot(
        root_uri: &str,
        snapshot: &Snapshot,
    ) -> Result<SchemaContractRow> {
        if root_uri.trim_end_matches('/') != snapshot.root_uri {
            return Err(OmniError::manifest(
                "schema-contract snapshot belongs to another root",
            ));
        }
        if let Some(row) = &snapshot.captured_contract
            && snapshot.schema_contract() == Some(&row.head)
        {
            return Ok((**row).clone());
        }
        if let ContractSource::Archive(named) = &snapshot.contract_source {
            let (Some(digest), Some(head)) = (named, snapshot.schema_contract()) else {
                return Err(OmniError::manifest_internal(
                    "the commit of this snapshot recorded no schema content; its schema \
                     contract cannot be read",
                ));
            };
            return history::read_schema(&snapshot.root_uri, &snapshot.session, digest, head).await;
        }
        let dataset =
            Self::snapshot_manifest_dataset(root_uri, snapshot, "schema-contract").await?;
        read_schema_contract_row(&dataset, snapshot.schema_contract()).await
    }

    /// The internal-schema stamp of the `__manifest` version a live snapshot
    /// captured (see [`internal_schema_stamp_at_with_session`]): read from the snapshot's
    /// own manifest dataset, so it describes the same version as the rest of
    /// the snapshot and costs no request when the snapshot carries it.
    pub async fn internal_schema_stamp_for_snapshot(
        root_uri: &str,
        snapshot: &Snapshot,
    ) -> Result<Option<u32>> {
        if root_uri.trim_end_matches('/') != snapshot.root_uri {
            return Err(OmniError::manifest(
                "stamp snapshot belongs to another root",
            ));
        }
        let dataset = Self::snapshot_manifest_dataset(root_uri, snapshot, "stamp").await?;
        Ok(migrations::read_stamp(&dataset))
    }

    /// The `__manifest` dataset at the exact native branch and version a live
    /// snapshot captured: the one it carries, or a fresh open checked out at
    /// that version. A named snapshot without native provenance fails rather
    /// than reading another branch.
    async fn snapshot_manifest_dataset(
        root_uri: &str,
        snapshot: &Snapshot,
        purpose: &str,
    ) -> Result<Dataset> {
        if let Some(dataset) = &snapshot.manifest_dataset {
            return Ok(dataset.as_ref().clone());
        }
        if snapshot.graph_branch().is_some() && snapshot.native_branch().is_none() {
            return Err(OmniError::manifest(format!(
                "named {purpose} snapshot lacks native branch provenance"
            )));
        }
        open_manifest_dataset_native_at_with_session(
            root_uri.trim_end_matches('/'),
            snapshot.native_branch(),
            snapshot.graph_manifest_version(),
            &snapshot.session,
        )
        .await
    }

    /// Test-only: production reads pass the reading handle's control session.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn read_schema_contract_at(
        root_uri: &str,
        branch: Option<&str>,
        version: u64,
    ) -> Result<SchemaContractRow> {
        let control_session = crate::lance_access::control_session();
        let dataset = layout::open_manifest_dataset_at_with_session(
            root_uri.trim_end_matches('/'),
            branch,
            version,
            &control_session,
        )
        .await?;
        let state = read_manifest_state(&dataset).await?;
        read_schema_contract_row(&dataset, state.schema_contract.as_ref()).await
    }

    pub fn validate_serving_format(&self) -> Result<()> {
        migrations::refuse_if_stamp_unsupported(migrations::guard_stamp(&self.dataset)?)
    }

    pub async fn prepare_open_with_contract(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<PreparedManifestOpen> {
        let root = root_uri.trim_end_matches('/');
        let dataset = layout::open_main_manifest_of_graph(root, control_session).await?;
        migrations::refuse_if_stamp_unsupported(migrations::guard_stamp(&dataset)?)?;
        Ok(PreparedManifestOpen {
            root_uri: root.to_string(),
            dataset,
        })
    }

    pub async fn open_prepared_with_lineage_and_contract(
        root_uri: &str,
        prepared: PreparedManifestOpen,
    ) -> Result<(Self, Vec<GraphLineageRow>, Result<SchemaContractRow>)> {
        let root = root_uri.trim_end_matches('/');
        if prepared.root_uri != root {
            return Err(OmniError::manifest_internal(
                "prepared manifest belongs to a different graph root",
            ));
        }
        let dataset = prepared.dataset;
        let control_session = dataset.session();
        let captured_manifest = dataset.manifest().clone();
        let captured_location = dataset.manifest_location().clone();
        let captured = Box::pin(Self::project_opened_with_lineage(
            root,
            None,
            layout::OpenedBranch::main(dataset),
            true,
        ))
        .await;
        let (coordinator, lineage, contract) = match captured {
            Ok(captured) => captured,
            Err(error) => {
                let current =
                    open_manifest_dataset_with_session(root, None, &control_session).await?;
                let location = current.manifest_location();
                if captured_location.path == location.path
                    && captured_location.version == location.version
                    && captured_location.naming_scheme == location.naming_scheme
                    && captured_location.e_tag == location.e_tag
                    && captured_location.size == location.size
                    && &captured_manifest == current.manifest()
                    && captured_manifest.schema.metadata == current.schema().metadata
                {
                    return Err(error);
                }
                migrations::refuse_if_stamp_unsupported(migrations::guard_stamp(&current)?)?;
                Box::pin(Self::project_opened_with_lineage(
                    root,
                    None,
                    layout::OpenedBranch::main(current),
                    true,
                ))
                .await?
            }
        };
        Ok((
            coordinator,
            lineage,
            contract.expect("contract projection returns its complete schema row"),
        ))
    }

    async fn open_with_lineage_inner(
        root_uri: &str,
        branch: Option<&str>,
        control_session: &Arc<lance::session::Session>,
        read_contract: bool,
    ) -> Result<(
        Self,
        Vec<GraphLineageRow>,
        Option<Result<SchemaContractRow>>,
    )> {
        let root = root_uri.trim_end_matches('/');
        let branch = branch.filter(|branch| *branch != "main");
        // Retain the fold accumulators alongside the state (the incremental merge-authority projection): the
        // scan this open pays anyway becomes the base a later refresh folds
        // deltas into, instead of a sunk cost repeated per refresh.
        let opened = open_manifest_branch_with_identifier(root, branch, control_session).await?;
        layout::refuse_tombstoned(&opened, branch)?;
        Self::project_opened_with_lineage(root, branch, opened, read_contract).await
    }

    pub async fn open_with_lineage_and_contract(
        root_uri: &str,
        branch: Option<&str>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<(Self, Vec<GraphLineageRow>, Result<SchemaContractRow>)> {
        let (coordinator, lineage, contract) = Box::pin(Self::open_with_lineage_inner(
            root_uri,
            branch,
            control_session,
            true,
        ))
        .await?;
        Ok((
            coordinator,
            lineage,
            contract.expect("contract projection returns its complete schema row"),
        ))
    }

    async fn project_opened_with_lineage(
        root: &str,
        branch: Option<&str>,
        opened: layout::OpenedBranch,
        _read_contract: bool,
    ) -> Result<(
        Self,
        Vec<GraphLineageRow>,
        Option<Result<SchemaContractRow>>,
    )> {
        let layout::OpenedBranch {
            dataset,
            branch_identifier,
            native_branch,
            main,
        } = opened;
        let (rows, contract, batch) =
            state::read_manifest_rows_with_contract_and_batch(&dataset).await?;
        let known_state = rows.state(dataset.version().version, native_branch.as_deref())?;
        let opened = OpenedManifest {
            dataset,
            known_state,
            rows,
            branch_identifier,
            native_branch,
            main,
        };
        let coordinator = Self::from_opened(root, opened, branch.map(str::to_string));
        if let Some(batch) = batch {
            coordinator
                .publisher
                .adopt_image(&coordinator.dataset, batch)
                .await;
        }
        Ok((coordinator, Vec::new(), Some(contract)))
    }

    /// Probe an acknowledgement-unknown manifest Create and accept only the
    /// exact immutable genesis receipt minted by this initialization attempt.
    /// A transport/read/mismatch error remains indeterminate to the caller;
    /// this method never turns absence or ambiguity into cleanup authority.
    pub async fn open_exact_genesis(
        root_uri: &str,
        attempt: &GenesisManifestAttempt,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<Self> {
        let root = root_uri.trim_end_matches('/');
        let opened = open_exact_genesis_manifest(root, attempt, control_session).await?;
        Ok(Self::from_opened(root, opened, None))
    }

    /// Post-commit half of manifest init: reads the committed state back and
    /// assembles the coordinator; see `init_post_commit_checks` for the
    /// caller contract.
    pub async fn finish_init(root_uri: &str, dataset: Dataset) -> Result<Self> {
        let root = root_uri.trim_end_matches('/');
        let opened = load_initial_manifest_state(dataset).await?;
        Ok(Self::from_opened(root, opened, None))
    }

    /// Open an existing graph's manifest. Test-only: production opens pass
    /// the reading handle's control session.
    #[doc(hidden)]
    #[cfg(any(test, feature = "test-util"))]
    pub async fn open(root_uri: &str) -> Result<Self> {
        let control_session = crate::lance_access::control_session();
        Self::open_with_session(root_uri, &control_session).await
    }

    pub async fn open_with_session(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<Self> {
        let root = root_uri.trim_end_matches('/');
        let opened = Box::pin(open_manifest_graph(root, None, control_session)).await?;
        Ok(Self::from_opened(root, opened, None))
    }

    /// Open an existing graph's manifest at a specific branch. Test-only:
    /// production opens pass the reading handle's control session.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn open_at_branch(root_uri: &str, branch: &str) -> Result<Self> {
        let control_session = crate::lance_access::control_session();
        Self::open_at_branch_with_session(root_uri, branch, &control_session).await
    }

    pub async fn open_at_branch_with_session(
        root_uri: &str,
        branch: &str,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<Self> {
        if branch == "main" {
            return Self::open_with_session(root_uri, control_session).await;
        }

        let root = root_uri.trim_end_matches('/');
        let opened = Box::pin(open_manifest_graph(root, Some(branch), control_session)).await?;
        Ok(Self::from_opened(root, opened, Some(branch.to_string())))
    }

    /// Test-only: production reads pass the reading handle's control session.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn snapshot_at(
        root_uri: &str,
        branch: Option<&str>,
        version: u64,
    ) -> Result<Snapshot> {
        Self::snapshot_at_in(root_uri, branch, version, &HistoryCache::default()).await
    }

    /// [`Self::snapshot_at_in_with_session`] on the process-wide session.
    /// Test-only: production reads pass the reading handle's control session.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn snapshot_at_in(
        root_uri: &str,
        branch: Option<&str>,
        version: u64,
        history: &HistoryCache,
    ) -> Result<Snapshot> {
        Self::snapshot_at_in_with_session(
            root_uri,
            branch,
            version,
            history,
            &crate::lance_access::control_session(),
        )
        .await
    }

    pub async fn snapshot_at_with_session(
        root_uri: &str,
        branch: Option<&str>,
        version: u64,
        session: &Arc<lance::session::Session>,
    ) -> Result<Snapshot> {
        Self::snapshot_at_in_with_session(
            root_uri,
            branch,
            version,
            &HistoryCache::default(),
            session,
        )
        .await
    }

    /// The snapshot at `version` through `history` and `session`. A version of
    /// an upgraded root written before the storage upgrade is served from the
    /// legacy history: the record of its commit, or of the nearest commit at
    /// or below it.
    pub async fn snapshot_at_in_with_session(
        root_uri: &str,
        branch: Option<&str>,
        version: u64,
        history: &HistoryCache,
        session: &Arc<lance::session::Session>,
    ) -> Result<Snapshot> {
        let root = root_uri.trim_end_matches('/');
        let (dataset, state) =
            snapshot_state_at(root, branch, version, history.objects(), session).await?;
        let native = dataset.manifest().branch.clone();
        Self::version_snapshot(root, branch, version, dataset, state)?
            .ok_or_else(|| crate::legacy::pre_genesis(native.as_deref(), version))
    }

    /// The snapshot of a checked-out version; `None` for a version below the
    /// genesis commit, which holds no table.
    fn version_snapshot(
        root: &str,
        branch: Option<&str>,
        version: u64,
        dataset: Dataset,
        state: VersionState,
    ) -> Result<Option<Snapshot>> {
        use crate::legacy::LegacyAt;
        let native = dataset.manifest().branch.clone();
        let session = dataset.session();
        let mut snapshot = match state {
            VersionState::Rows(state) => Self::snapshot_from_state(root, state, session),
            VersionState::Legacy(LegacyAt::PreGenesis) => return Ok(None),
            VersionState::Legacy(LegacyAt::Exact(record) | LegacyAt::Nearest(record)) => {
                record.snapshot_as(root, version, native.as_deref(), &session)?
            }
        };
        snapshot.native_branch = native;
        snapshot.manifest_dataset = Some(Arc::new(dataset));
        snapshot.graph_branch = branch
            .filter(|branch| *branch != "main")
            .map(str::to_string);
        Ok(Some(snapshot))
    }

    /// One live graph branch's `__manifest` opened once for the collector,
    /// under the cleanup control gates: every version, registration row and
    /// head the run compares for that branch comes from this open.
    pub async fn collector_branch_under_control_gates(
        root_uri: &str,
        branch: Option<&str>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<CollectorBranch> {
        let layout::OpenedBranch {
            dataset,
            branch_identifier: identifier,
            ..
        } = open_manifest_branch_with_identifier(root_uri, branch, control_session).await?;
        Ok(CollectorBranch {
            root_uri: root_uri.trim_end_matches('/').to_string(),
            branch: branch
                .filter(|branch| *branch != "main")
                .map(str::to_string),
            dataset,
            identifier,
        })
    }

    /// Inventory registered table lifetimes, including soft-dropped tables, under cleanup's gates.
    pub async fn table_registrations_under_control_gates(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<Vec<TableRegistration>> {
        let main =
            open_manifest_dataset_native_with_session(root_uri, None, control_session).await?;
        state::read_manifest_table_registrations(&main).await
    }

    /// Return a Snapshot from the known manifest state. No storage I/O.
    pub fn snapshot(&self) -> Snapshot {
        let mut snapshot = Self::snapshot_from_state(
            &self.root_uri,
            self.known_state.clone(),
            self.dataset.session(),
        );
        snapshot.native_branch = self.native_branch.clone();
        snapshot.graph_branch = self.active_branch.clone();
        snapshot.manifest_dataset = Some(Arc::new(self.dataset.clone()));
        snapshot.captured_contract = self.captured_contract.clone();
        snapshot
    }

    pub fn control_session(&self) -> Arc<lance::session::Session> {
        self.dataset.session()
    }

    pub fn captured_probe(&self) -> CapturedManifestProbe {
        CapturedManifestProbe {
            dataset: self.dataset.clone(),
            active_branch: self.active_branch.clone(),
            captured: self.incarnation(),
            main: self.main.clone(),
            flights: Arc::clone(&self.probe_flights),
        }
    }

    /// The main `__manifest` this coordinator holds: its own when main-bound,
    /// else the main its branch resolved through.
    pub fn main_manifest(&self) -> &Dataset {
        self.main.as_ref().unwrap_or(&self.dataset)
    }

    /// The identifier of `branch`'s live row on the held main; `None` when no
    /// row is live, and below the branch-row stamp.
    pub fn live_row_identifier(
        &self,
        branch: &str,
    ) -> Result<Option<lance::dataset::refs::BranchIdentifier>> {
        let main = self.main_manifest();
        if !layout::has_branch_rows(main) {
            return Ok(None);
        }
        Ok(BranchRows::decode(main.manifest())?
            .by_logical(branch)
            .map(|row| row.identifier.clone()))
    }

    /// The publisher of main for this coordinator's control facts, the branch
    /// row and the retired row among them (RFC "Branch existence in the
    /// catalog" §Readers): its own when main-bound, else one over the root
    /// whose epoch assertion reads the process's holders, built once and
    /// kept so its acknowledged image serves every later control fact.
    /// This coordinator's own publisher: the branch's chain publisher when
    /// branch-bound, main's when main-bound.
    pub fn publisher(&self) -> Arc<dyn ManifestBatchPublisher> {
        Arc::clone(&self.publisher)
    }

    pub fn main_publisher(&self) -> Arc<dyn ManifestBatchPublisher> {
        match self.active_branch {
            None => Arc::clone(&self.publisher),
            Some(_) => Arc::clone(self.main_publisher.get_or_init(|| {
                self.publisher
                    .main_publisher(&self.root_uri, self.dataset.session())
            })),
        }
    }

    /// Whether this main-bound coordinator holds main's latest branch rows:
    /// its process holds main's writer epoch with its last publication there
    /// installed, at or above the branch-row stamp.
    fn holds_current_main_rows(&self) -> bool {
        self.active_branch.is_none()
            && layout::has_branch_rows(self.main_manifest())
            && self
                .held_writer_version()
                .is_some_and(|landed| self.version() >= landed)
    }

    /// The held main at its latest version: the held one when the freshness
    /// probe (two or three existence requests) finds nothing after it, else
    /// one read of the version it found.
    async fn latest_main(&self) -> Result<Dataset> {
        let main = self.main_manifest();
        let latest = latest_attached_version(main)
            .await
            .map_err(OmniError::storage)?;
        if latest == main.version().version {
            return Ok(main.clone());
        }
        main.checkout_version(latest)
            .await
            .map_err(OmniError::storage)
    }

    /// Install the main a control fact landed on: this coordinator's own
    /// view when main-bound, else the main its branch resolves through.
    fn adopt_main(&mut self, outcome: PublishOutcome) {
        match self.active_branch {
            None => {
                self.install_outcome(outcome, Vec::new());
            }
            Some(_) => self.main = Some(outcome.dataset),
        }
    }

    /// Install the latest version of the branch's `__manifest`: its table
    /// state, its head commit's record and its schema contract, from one
    /// scan of that version, the scan an open takes. Every fallible read
    /// completes before a field is replaced, so a failure leaves the previous
    /// view coherent. The contract is captured with the rows because the
    /// read that follows a refresh validates it: without it, that read opened
    /// and scanned the same version a second time. A contract content error
    /// stays deferred to [`Self::read_schema_contract`], as on open.
    /// A branch recreated since the held version is a new lifetime.
    /// A root replaced at the held version is one too, and it resets the history
    /// cache in place, for every handle and coordinator sharing it: no commit
    /// or `__history` object held from the replaced root describes the new one.
    /// Main's native branch identifier and numeric version survive a replacement
    /// of the root, so the held view is kept only while the complete immutable
    /// manifest image still matches its held pin.
    pub async fn refresh(&mut self) -> Result<RefreshOutcome> {
        Box::pin(self.refresh_inner()).await
    }

    /// Whether `next` carries the rows `held` does, the same data files and
    /// schema whatever the fragment ids and version stamps, so only its config
    /// map and version differ (RFC "Branch existence in the catalog" §Readers).
    pub(crate) fn same_rows_image(
        held: &lance_table::format::Manifest,
        next: &lance_table::format::Manifest,
    ) -> bool {
        let data_files = |manifest: &lance_table::format::Manifest| {
            manifest
                .fragments
                .iter()
                .map(|fragment| {
                    (
                        fragment
                            .files
                            .iter()
                            .map(|file| file.path.clone())
                            .collect::<Vec<_>>(),
                        fragment.deletion_file.clone(),
                        fragment.physical_rows,
                    )
                })
                .collect::<Vec<_>>()
        };
        data_files(held) == data_files(next)
            && held.schema == next.schema
            && held.schema.metadata == next.schema.metadata
    }

    /// The body of [`Self::refresh`], boxed there: it is awaited deep inside
    /// the merge future, the engine's known stack-depth hazard, and the box
    /// keeps its layout out of every caller's generator frame.
    async fn refresh_inner(&mut self) -> Result<RefreshOutcome> {
        let control_session = self.dataset.session();
        let opened = open_manifest_branch_with_identifier(
            &self.root_uri,
            self.active_branch.as_deref(),
            &control_session,
        )
        .await?;
        layout::refuse_tombstoned(&opened, self.active_branch.as_deref())?;
        let layout::OpenedBranch {
            dataset,
            branch_identifier,
            native_branch,
            main,
        } = opened;
        crate::instrumentation::record_projection_incremental_refresh();
        let recreated = branch_identifier != self.branch_identifier;
        let mut replaced_root = false;
        if !recreated && dataset.version().version == self.version() {
            let held_image_still_pinned = publisher::manifest_image_matches(
                self.dataset.manifest(),
                self.dataset.manifest_location(),
                &dataset,
            );
            if held_image_still_pinned {
                self.main = main;
                return Ok(RefreshOutcome::Unchanged);
            }
            tracing::debug!(
                "manifest refresh: manifest image changed at the held version; root replaced, full read"
            );
            replaced_root = true;
        }
        if !recreated
            && !replaced_root
            && Self::same_rows_image(self.dataset.manifest(), dataset.manifest())
        {
            let branch_rows = Arc::new(BranchRows::decode(dataset.manifest())?);
            fail(&READ_REFRESH_POST_STATE_PRE_LINEAGE)?;
            self.dataset = dataset;
            self.known_state.version = self.dataset.version().version;
            self.known_state.branch_rows = branch_rows;
            self.main = main;
            self.publisher.rekey_image(&self.dataset).await;
            return Ok(RefreshOutcome::MetadataOnly);
        }
        let (rows, _, batch) = state::read_manifest_rows_with_contract_and_batch(&dataset).await?;
        let known_state = rows.state(dataset.version().version, native_branch.as_deref())?;
        fail(&READ_REFRESH_POST_STATE_PRE_LINEAGE)?;
        self.dataset = dataset;
        self.known_state = known_state;
        self.branch_identifier = branch_identifier;
        self.native_branch = native_branch;
        self.main = main;
        if replaced_root {
            self.history.reset();
        }
        self.install_head(rows, Vec::new());
        if let Some(batch) = batch {
            self.publisher.adopt_image(&self.dataset, batch).await;
        }
        Ok(RefreshOutcome::Reloaded)
    }

    /// Replace the head and the buffer with those of `rows`. The commits this
    /// coordinator held and `rows` does not were appended to `__history`, and
    /// `merged` was unless `rows` holds it: they enter the history cache, oldest first.
    fn install_head(&mut self, rows: ManifestRows, merged: Vec<GraphLineageRow>) {
        let ManifestRows {
            tables,
            head,
            buffer,
            schema_contract,
            registry,
            ..
        } = rows;
        self.captured_contract = schema_contract.map(Arc::new);
        self.registry = Arc::new(registry);
        let head = HistoryRecord {
            commit: head,
            tables,
        };
        let replaced = std::mem::replace(&mut self.head, Arc::new(head));
        let previous = std::mem::replace(&mut self.buffer, Arc::new(buffer));
        let left = previous
            .commits()
            .iter()
            .chain(std::iter::once(&replaced.commit))
            .filter(|commit| self.held_commit(&commit.graph_commit_id).is_none())
            .cloned();
        self.history.settle(
            left.chain(merged)
                .map(commit_graph::graph_commit_from_manifest_row),
        );
    }

    /// The head commit's record, from the `__manifest` version
    /// [`Self::snapshot`] was read at: the branch's effective head, which a
    /// fork that has not published inherited from its source.
    pub fn head(&self) -> &GraphLineageRow {
        &self.head.commit
    }

    /// The head commit's record with the `table` rows of the `__manifest`
    /// version that holds it.
    pub fn head_record(&self) -> &HistoryRecord {
        &self.head
    }

    /// The buffer of the `__manifest` version [`Self::snapshot`] was read at.
    pub fn buffer(&self) -> &CommitBuffer {
        &self.buffer
    }

    /// The head or the buffered commit `graph_commit_id`, with no request.
    pub fn held_commit(&self, graph_commit_id: &str) -> Option<&GraphLineageRow> {
        if self.head.commit.graph_commit_id == graph_commit_id {
            return Some(&self.head.commit);
        }
        self.buffer.get(graph_commit_id)
    }

    /// The head or the buffered commit that `requested` names by its published
    /// ID or by its intent nonce; two held commits answering one request is a
    /// malformed manifest, refused as `requested_commit` refuses it.
    pub fn held_commit_answering(&self, requested: &str) -> Result<Option<&GraphLineageRow>> {
        let mut answering = None;
        for commit in std::iter::once(&self.head.commit).chain(self.buffer.commits()) {
            if commit_id_answers(&commit.graph_commit_id, requested)? {
                if answering.is_some() {
                    return Err(OmniError::manifest_internal(format!(
                        "two held commits answer the requested commit id {requested}"
                    )));
                }
                answering = Some(commit);
            }
        }
        Ok(answering)
    }

    /// The record of the head or of the buffered commit `graph_commit_id`,
    /// with the `table` rows of the version that wrote it and no request.
    pub fn held_record(&self, graph_commit_id: &str) -> Option<HistoryRecord> {
        if self.head.commit.graph_commit_id == graph_commit_id {
            return Some(self.head.as_ref().clone());
        }
        self.buffer
            .get(graph_commit_id)
            .map(|commit| self.buffer.record_of(commit, &self.head.tables))
    }

    /// The records of the buffered commits, oldest first, and of the head:
    /// what a merge of this branch appends to `__history`.
    pub fn branch_records(&self) -> BranchRecords {
        BranchRecords {
            buffer: self.buffer.as_ref().clone(),
            head: self.head.as_ref().clone(),
            merge_base: None,
            registry: self.registry.as_ref().clone(),
        }
    }

    /// The block registry rows the held version's hot fragment holds.
    pub fn registry(&self) -> &LineageRegistry {
        &self.registry
    }

    /// The commit graph of the head and the buffer this coordinator holds.
    pub fn commit_graph(&self) -> CommitGraph {
        CommitGraph::from_head(
            &self.root_uri,
            self.dataset.session(),
            self.head.commit.clone(),
            self.buffer.commits(),
            self.history.clone(),
        )
        .with_registry(Arc::clone(&self.registry), &self.dataset)
    }

    pub fn history(&self) -> &HistoryCache {
        &self.history
    }

    /// Read settled commits through `history`, the cache of the handle that
    /// opened this coordinator.
    pub fn share_history(&mut self, history: HistoryCache) {
        self.history = history;
    }

    /// Commit updated sub-table versions to the manifest.
    ///
    /// Atomically replaces the pin of each updated table.
    /// The overwrite commit on `__manifest` is the graph-level publish point.
    #[cfg(test)]
    pub async fn commit(&mut self, updates: &[DatasetUpdate]) -> Result<u64> {
        let changes = updates
            .iter()
            .cloned()
            .map(ManifestChange::Update)
            .collect::<Vec<_>>();
        self.commit_changes(&changes).await
    }

    /// Same as [`commit`], but with caller-supplied per-table expected
    /// versions used for optimistic concurrency control. Each entry asserts
    /// the manifest's current latest non-tombstoned `table_version` for that
    /// table identity is exactly what the caller observed; mismatches surface
    /// as `OmniError::Manifest` with `ManifestConflictDetails::PublishedDatasetVersionMismatch`.
    #[cfg(test)]
    pub async fn commit_with_expected(
        &mut self,
        updates: &[DatasetUpdate],
        expected_table_versions: &ExpectedTableVersions,
    ) -> Result<u64> {
        let changes = updates
            .iter()
            .cloned()
            .map(ManifestChange::Update)
            .collect::<Vec<_>>();
        self.commit_changes_with_expected(&changes, expected_table_versions)
            .await
    }

    #[cfg(any(test, feature = "test-util"))]
    pub async fn commit_changes(&mut self, changes: &[ManifestChange]) -> Result<u64> {
        self.commit_changes_with_expected(changes, &HashMap::new())
            .await
    }

    #[cfg(any(test, feature = "test-util"))]
    pub async fn commit_changes_with_expected(
        &mut self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
    ) -> Result<u64> {
        Ok(self
            .commit_changes_with_lineage(changes, expected_table_versions, None)
            .await?
            .version)
    }

    /// Publish `changes` and, when `lineage` is present, record the graph commit
    /// in the SAME overwrite (RFC-013 Phase 7): the commit's record rides the
    /// publish of the `table` rows, so the whole commit lands at one manifest
    /// version — no separate write, no manifest→commit-graph atomicity gap, no
    /// per-write commit-graph refresh. Returns the new version and the record
    /// the publisher wrote for the commit (so the caller can update its
    /// in-memory commit cache without a re-read). Without `lineage` the head
    /// commit's record stays as it is while the `table` rows move, which no
    /// production writer does.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn commit_changes_with_lineage(
        &mut self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        lineage: Option<&LineageIntent>,
    ) -> Result<CommitOutcome> {
        self.commit_changes_with_lineage_and_precondition(
            changes,
            expected_table_versions,
            lineage,
            &PublishPrecondition::Any,
        )
        .await
    }

    /// Token-aware graph publication. Exact authority is checked by the
    /// publisher from every CAS attempt's existing one-scan state.
    #[doc(hidden)]
    pub async fn commit_changes_with_lineage_and_precondition(
        &mut self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        lineage: Option<&LineageIntent>,
        precondition: &PublishPrecondition,
    ) -> Result<CommitOutcome> {
        if changes.is_empty()
            && expected_table_versions.is_empty()
            && lineage.is_none()
            && matches!(precondition, PublishPrecondition::Any)
        {
            return Ok(CommitOutcome {
                version: self.version(),
                parent_commit_id: None,
                commit: None,
            });
        }

        let published = self
            .publisher
            .publish_with_precondition(changes, expected_table_versions, lineage, precondition)
            .await?;
        let parent_commit_id = published.parent_commit_id.clone();
        let recorded = parent_commit_id.is_some();
        let merged = lineage
            .filter(|_| recorded)
            .and_then(|intent| intent.merged_parent.as_ref())
            .into_iter()
            .flat_map(BranchRecords::commits)
            .cloned()
            .collect();
        let head = self.install_outcome(published, merged);
        Ok(CommitOutcome {
            version: self.version(),
            parent_commit_id,
            commit: recorded.then_some(head),
        })
    }

    /// Claim this branch's writer epoch for this process, on the incarnation
    /// this coordinator captured, and install the version the claim observed or wrote.
    /// Answers the epoch the process holds and whether this claim wrote a version.
    #[doc(hidden)]
    pub async fn claim_writer_epoch(&mut self) -> Result<(u64, ClaimPublication)> {
        let publisher::WriterEpochClaim {
            epoch,
            publication,
            published,
        } = self
            .publisher
            .claim_writer_epoch(&self.branch_identifier)
            .await?;
        self.install_outcome(published, Vec::new());
        Ok((epoch, publication))
    }

    /// The version of this process's last publication on this branch while it
    /// holds the branch's writer epoch and no publish attempt has failed or
    /// been dropped since; `None` otherwise, and the caller probes for the head.
    #[doc(hidden)]
    pub fn held_writer_version(&self) -> Option<u64> {
        self.publisher
            .held_writer_version(self.native_branch.as_deref())
    }

    /// Install the version `outcome` holds as this coordinator's view, with
    /// `merged` entering the history cache, and answer its head.
    fn install_outcome(
        &mut self,
        outcome: PublishOutcome,
        merged: Vec<GraphLineageRow>,
    ) -> GraphLineageRow {
        let PublishOutcome {
            dataset,
            parent_commit_id: _,
            known_state,
            head,
            tables,
            buffer,
            schema_contract,
            registry,
            writer_epoch,
            branch_rows,
        } = outcome;
        self.dataset = dataset;
        self.known_state = known_state;
        let rows = ManifestRows {
            schema_contract_head: schema_contract.as_ref().map(|row| row.head.clone()),
            tables,
            head: head.clone(),
            buffer,
            schema_contract,
            registry,
            writer_epoch,
            branch_rows,
        };
        self.install_head(rows, merged);
        head
    }

    /// The head commit's record of `branch`, from the latest version of its
    /// `__manifest`.
    pub async fn read_head_at(
        root_uri: &str,
        branch: Option<&str>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<GraphLineageRow> {
        let dataset = open_manifest_dataset_with_session(root_uri, branch, control_session).await?;
        Ok(state::read_manifest_rows_projected(&dataset).await?.head)
    }

    /// The head commit's record of `branch` and the buffer beside it, from the
    /// latest version of its `__manifest`.
    pub async fn read_held_at(
        root_uri: &str,
        branch: Option<&str>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<(GraphLineageRow, CommitBuffer)> {
        let (rows, _) = Self::read_rows_at(root_uri, branch, control_session).await?;
        Ok((rows.head, rows.buffer))
    }

    /// The rows of the latest version of `branch`'s `__manifest`, beside the
    /// version they were read from.
    pub(crate) async fn read_rows_at(
        root_uri: &str,
        branch: Option<&str>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<(ManifestRows, Dataset)> {
        let dataset = open_manifest_dataset_with_session(root_uri, branch, control_session).await?;
        let rows = state::read_manifest_rows_projected(&dataset).await?;
        Ok((rows, dataset))
    }

    /// The record of `graph_commit_id` from the latest `__manifest` version of
    /// a live branch that holds it as its head or in its buffer: where a
    /// commit is found while `__history` does not hold it yet. One open of
    /// `__manifest`, one listing of its branches, and one scan per branch
    /// until the commit is found: the branch of this coordinator, then main,
    /// then the other live branches, the one created last first. A live row
    /// whose tree is not written, the not-ready branch, holds no commit and
    /// is passed over.
    pub async fn record_in_live_branches(
        &self,
        graph_commit_id: &str,
    ) -> Result<Option<HistoryRecord>> {
        let session = self.dataset.session();
        let main = open_manifest_dataset_with_session(&self.root_uri, None, &session).await?;
        let lifetimes: Vec<(String, u64)> = match layout::has_branch_rows(&main) {
            true => BranchRows::decode(main.manifest())?
                .live()
                .map(|row| (row.native.clone(), row.created_at))
                .collect(),
            false => list_live_manifest_branch_contents(&main)
                .await?
                .into_iter()
                .map(|(native, contents)| (native, contents.create_at))
                .collect(),
        };
        let mut others: Vec<(u64, Option<String>, String)> = lifetimes
            .into_iter()
            .filter(|(native, _)| native != "main" && Some(native) != self.native_branch.as_ref())
            .map(|(native, created_at)| {
                let (_, incarnation) = crate::branch_names::split_native_branch_name(&native);
                let incarnation = incarnation.map(str::to_string);
                (created_at, incarnation, native)
            })
            .collect();
        others.sort_by(|a, b| b.cmp(a));
        let own = self.native_branch.clone().map(Some);
        let natives = own
            .into_iter()
            .chain(std::iter::once(None))
            .chain(others.into_iter().map(|(_, _, native)| Some(native)));
        for native in natives {
            let branch = match &native {
                None => main.clone(),
                Some(native) => {
                    match layout::checkout_manifest_branch(&main, native, VersionResolution::Latest)
                        .await
                    {
                        Ok(branch) => branch,
                        Err(lance::Error::RefNotFound { .. }) => continue,
                        Err(error) if layout::tree_never_written(&error) => continue,
                        Err(error) => return Err(OmniError::storage(error)),
                    }
                }
            };
            let rows = state::read_manifest_rows_projected(&branch).await?;
            if let Some(record) = rows.record(graph_commit_id) {
                if let Some(block) = commit_block(graph_commit_id) {
                    self.history.remember_block_home(block, native);
                }
                return Ok(Some(record));
            }
        }
        Ok(None)
    }

    /// The record of `graph_commit_id` from the branch where a lookup through
    /// this coordinator's history cache last found a commit of the same
    /// history block: one open of `__manifest` and one branch scan, before
    /// `__history` and [`Self::record_in_live_branches`]. `None` when no such
    /// branch is known, or it no longer holds the commit (released or merged
    /// since), or its tree is gone (`cleanup` reclaims a retired branch's tree
    /// after its commits reached `__history`); the hint is then dropped and
    /// the caller looks as before. A deleted branch keeps its hint while its
    /// tree and its native ref are on disk: checkout and one scan answer the
    /// commit until `cleanup` reclaims the tree and its ref. A stop-gap until a durable
    /// commit-to-branch address (#972) removes both the hint and the scan.
    pub async fn record_in_hinted_branch(
        &self,
        graph_commit_id: &str,
    ) -> Result<Option<HistoryRecord>> {
        Box::pin(self.record_in_hinted_branch_inner(graph_commit_id)).await
    }

    /// The body of [`Self::record_in_hinted_branch`], boxed there as
    /// [`Self::refresh`] boxes its body: it is awaited inside the commit
    /// lookups of the merge, snapshot and cluster futures, which already meet
    /// the compiler's query depth limit, and the box keeps its layout out of
    /// theirs.
    async fn record_in_hinted_branch_inner(
        &self,
        graph_commit_id: &str,
    ) -> Result<Option<HistoryRecord>> {
        let Some(block) = commit_block(graph_commit_id) else {
            return Ok(None);
        };
        let Some(native) = self.history.block_home(block) else {
            return Ok(None);
        };
        let session = self.dataset.session();
        let main = open_manifest_dataset_with_session(&self.root_uri, None, &session).await?;
        let branch = match &native {
            None => main,
            Some(native) => match main.checkout_branch(native).await {
                Ok(branch) => branch,
                // Cleanup can reclaim a retired tree and its ref. A missing
                // physical target invalidates the hint, so read settled history.
                Err(lance::Error::RefNotFound { .. } | lance::Error::NotFound { .. }) => {
                    self.history.forget_block_home(block);
                    return Ok(None);
                }
                Err(error) => return Err(OmniError::storage(error)),
            },
        };
        let rows = state::read_manifest_rows_projected(&branch).await?;
        let record = rows.record(graph_commit_id);
        if record.is_none() {
            self.history.forget_block_home(block);
        }
        Ok(record)
    }

    /// Refuse `commit` unless the branch incarnation that wrote it is the live
    /// incarnation of its branch. The tables a commit of a retired incarnation
    /// names are the collector's to reclaim, and a recreated branch reuses the
    /// name and the version numbers of the one it replaces.
    pub async fn ensure_incarnation_live(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
        commit: &GraphLineageRow,
    ) -> Result<()> {
        if Self::incarnation_is_live(root_uri, control_session, commit).await? {
            return Ok(());
        }
        let branch = commit.graph_branch.clone().unwrap_or_default();
        let main = open_manifest_dataset_with_session(root_uri, None, control_session).await?;
        // A deleted name is `BranchNotFound`; a recreated one is a mismatch.
        resolve_native_manifest_branch(&main, &branch).await?;
        Err(OmniError::manifest(format!(
            "commit '{}' has no persisted native-branch incarnation witness: branch \
             '{branch}' was deleted and recreated after the commit was written",
            commit.graph_commit_id
        )))
    }

    /// Whether the incarnation that wrote `commit` is the live one of its
    /// branch. A commit of main, or one with no recorded incarnation, is.
    pub async fn incarnation_is_live(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
        commit: &GraphLineageRow,
    ) -> Result<bool> {
        let (Some(native), Some(branch)) = (&commit.native_branch, &commit.graph_branch) else {
            return Ok(true);
        };
        Self::native_incarnation_is_live(root_uri, control_session, branch, native).await
    }

    /// Whether `native` is the live native ref of the logical `branch`. A
    /// native ref name carries its incarnation, so a retired one never names
    /// a recreated branch's history.
    pub async fn native_incarnation_is_live(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
        branch: &str,
        native: &str,
    ) -> Result<bool> {
        let main = open_manifest_dataset_with_session(root_uri, None, control_session).await?;
        match resolve_native_manifest_branch(&main, branch).await {
            Ok(live) => Ok(live == native),
            Err(OmniError::BranchNotFound { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// The Lance identifier of the live native ref of `branch` now. A fresh
    /// read, unlike [`Self::branch_identifier`]: it changes when the branch is
    /// deleted and recreated, and a deleted branch is `BranchNotFound`.
    pub async fn live_branch_identifier(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
        branch: &str,
    ) -> Result<lance::dataset::refs::BranchIdentifier> {
        let main = open_manifest_dataset_with_session(root_uri, None, control_session).await?;
        if migrations::supports_branch_rows(migrations::guard_stamp(&main)?) {
            return BranchRows::decode(main.manifest())?
                .by_logical(branch)
                .map(|row| row.identifier.clone())
                .ok_or_else(|| OmniError::BranchNotFound {
                    branch: branch.to_string(),
                });
        }
        let native = resolve_native_manifest_branch(&main, branch).await?;
        crate::branch_control::get_branch_identifier(&main, &native)
            .await
            .map_err(|error| layout::branch_ref_error(error, branch))
    }

    /// The exact manifest a commit of a retired incarnation names, opened
    /// through its live or retired native ref
    /// ([`Self::pinned_graph_commit_with_session`]); a reclaimed manifest or
    /// table pin is the loud gap that open reports. The caller has already
    /// established that a live branch retains the commit.
    pub async fn ensure_retired_incarnation_opens(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
        commit: &GraphLineageRow,
    ) -> Result<()> {
        let commit = commit_graph::graph_commit_from_manifest_row(commit.clone());
        Self::pinned_graph_commit_with_session(root_uri, &commit, control_session)
            .await
            .map(drop)
    }

    /// Current graph-manifest version.
    pub fn version(&self) -> u64 {
        self.dataset.version().version
    }

    #[cfg(test)]
    pub async fn probe_latest_version(&self) -> Result<u64> {
        self.dataset
            .latest_version_id()
            .await
            .map_err(OmniError::storage)
    }

    /// Lance-native stable identity captured with the active manifest state.
    /// Unlike a manifest version/eTag, this remains stable across ordinary
    /// commits and changes when a named branch is deleted and recreated (ABA
    /// protection). Returning the capture, rather than re-reading the live ref,
    /// prevents callers from pairing old state with a replacement witness.
    pub async fn branch_identifier(&self) -> Result<lance::dataset::refs::BranchIdentifier> {
        Ok(self.branch_identifier.clone())
    }

    /// The native Lance ref this coordinator's branch resolved to; `None` on main.
    pub fn native_branch(&self) -> Option<&str> {
        self.native_branch.as_deref()
    }

    /// Exact head of the active branch from the same pinned
    /// manifest version as [`Self::snapshot`]. This is write authority, not a
    /// lineage-cache query: a read may refresh only the manifest, so consulting
    /// `CommitGraph` here would combine a fresh table snapshot with a stale head.
    pub fn exact_graph_head(&self) -> Option<String> {
        let branch_key = self
            .active_branch
            .as_deref()
            .unwrap_or(MAIN_BRANCH_HEAD_KEY);
        self.known_state.graph_heads.get(branch_key).cloned()
    }

    pub fn incarnation(&self) -> ManifestIncarnation {
        ManifestIncarnation {
            version: self.version(),
            e_tag: self.dataset.manifest_location().e_tag.clone(),
            timestamp_nanos: Some(self.dataset.manifest().timestamp_nanos),
            branch_identifier: self.branch_identifier.clone(),
        }
    }

    /// Latest committed manifest identity. Main cannot be deleted/recreated, so
    /// the cheap version-number probe is sufficient there. Non-main Lance
    /// branches can be deleted and recreated with the same version, e_tag, and
    /// timestamp when both lifetimes fork the same source; the native branch
    /// identifier is therefore part of the freshness result as well.
    ///
    /// Concurrent callers on one held view share one probe that started after
    /// each of them arrived (`probe_flights`).
    pub async fn probe_latest_incarnation(&self) -> Result<ManifestIncarnation> {
        probe_latest_incarnation_shared(
            &self.probe_flights,
            &self.dataset,
            self.active_branch.as_deref(),
            self.main.as_ref(),
        )
        .await
    }

    /// Create the logical branch `name` as a fresh native incarnation.
    ///
    /// The native ref is `{name}.{ulid}`, so a recreated branch never shares a
    /// physical path with a dead predecessor; the logical name stays the only
    /// public identity. The registry check runs on logical names, so a live
    /// legacy ref named exactly `name` also counts as existing.
    ///
    /// `binding` is the captured storage destination of the handle creating
    /// the branch, if any; the native create reaches only that destination.
    #[doc(hidden)]
    pub async fn create_branch(
        &mut self,
        name: &str,
        binding: Option<&crate::storage::CapturedStorageBinding>,
    ) -> Result<()> {
        crate::branch_names::ensure_new_branch_name(name).map_err(OmniError::before_effect)?;
        let version = self.version();
        if layout::has_branch_rows(self.main_manifest()) {
            let source = self.dataset.clone();
            let fork = match self.active_branch {
                None => ForkPoint::MainAtAttempt,
                Some(_) => ForkPoint::Fixed {
                    version,
                    contract: self.known_state.schema_contract.clone(),
                    snapshot: cleanup_release::ReleaseSnapshot::from_lineage(self.head())?,
                },
            };
            return self.create_branch_by_row(source, fork, name, binding).await;
        }
        Self::create_branch_from(self.dataset.clone(), name, version, binding).await
    }

    /// Create the logical branch `name` as a fresh native incarnation whose
    /// first `__manifest` version is a clone of this branch's version
    /// `version`, the version whose publish made `graph_commit_id` the head:
    /// the new branch starts with that commit's table pins, lineage and
    /// schema contract, exactly as a branch created while the commit was the
    /// head. The version must hold `graph_commit_id` as its head in the
    /// format this build writes; a version only the legacy history serves is
    /// refused. Every refusal here precedes any effect. `binding` is as for
    /// [`Self::create_branch`].
    #[doc(hidden)]
    pub async fn create_branch_at(
        &mut self,
        name: &str,
        version: u64,
        graph_commit_id: &str,
        binding: Option<&crate::storage::CapturedStorageBinding>,
    ) -> Result<()> {
        crate::branch_names::ensure_new_branch_name(name).map_err(OmniError::before_effect)?;
        let dataset = if version == self.version() {
            self.dataset.clone()
        } else {
            self.dataset
                .checkout_version(version)
                .await
                .map_err(|error| OmniError::storage(error).before_effect())?
        };
        if crate::legacy::legacy_version(&dataset).is_some() {
            return Err(OmniError::branch_start_refused(
                graph_commit_id,
                crate::error::BranchStartRefusal::EarlierStorageFormat,
            )
            .before_effect());
        }
        let rows = state::read_manifest_rows_projected(&dataset)
            .await
            .map_err(OmniError::before_effect)?;
        if rows.head.graph_commit_id != graph_commit_id {
            return Err(OmniError::manifest_internal(format!(
                "`__manifest` version {version} of {} holds head commit '{}', not '{graph_commit_id}' \
                 its record names; no branch was created",
                self.native_branch.as_deref().unwrap_or("main"),
                rows.head.graph_commit_id
            ))
            .before_effect());
        }
        if layout::has_branch_rows(self.main_manifest()) {
            let fork = ForkPoint::Fixed {
                version,
                contract: rows.schema_contract_head.clone(),
                snapshot: cleanup_release::ReleaseSnapshot::from_lineage(&rows.head)?,
            };
            return self
                .create_branch_by_row(dataset, fork, name, binding)
                .await;
        }
        Self::create_branch_from(dataset, name, version, binding).await
    }

    /// RFC "Branch existence in the catalog" §Create: the row on main with
    /// every check run per attempt, the tree as a shallow clone of `source`
    /// at the fork point the landed row names, one probe of main.
    async fn create_branch_by_row(
        &mut self,
        source: Dataset,
        fork: ForkPoint,
        name: &str,
        binding: Option<&crate::storage::CapturedStorageBinding>,
    ) -> Result<()> {
        let source_native = source.manifest().branch.clone();
        let source_logical = self
            .active_branch
            .clone()
            .unwrap_or_else(|| "main".to_string());
        if BranchRows::decode(source.manifest())?.tombstone().is_some() {
            return Err(OmniError::BranchDeleted {
                branch: source_logical,
            }
            .before_effect());
        }
        let native =
            crate::branch_names::native_branch_name(name, &crate::branch_names::mint_incarnation());
        lance::dataset::refs::check_valid_branch(&native)
            .map_err(|error| OmniError::manifest(error.to_string()).before_effect())?;
        let create = CreateRow {
            name: name.to_string(),
            native: native.clone(),
            attempt_id: crate::branch_names::mint_incarnation(),
            created_at: unix_seconds()?,
            fork,
            source_native: source_native.clone(),
            source_identifier: self.branch_identifier.clone(),
        };
        let intent = RowIntent::branch_row(create.attempt_id.clone(), move |attempt| {
            create.row_for(attempt)
        });
        let outcome = self.main_publisher().publish_rows(&intent).await?;
        let row = outcome
            .branch_rows
            .branch(&native)
            .cloned()
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "the row of branch '{name}' is missing from the version its publication landed"
                ))
            })?;
        self.adopt_main(outcome);
        fail(&BRANCH_CREATE_POST_ROW)?;
        let source = match source_native {
            None if source.version().version != row.parent_version => self
                .main_manifest()
                .checkout_version(row.parent_version)
                .await
                .map_err(OmniError::storage)?,
            _ => source,
        };
        crate::branch_control::install_branch_ref(
            &source,
            &native,
            row.parent_version,
            &row.identifier,
            row.created_at,
        )
        .await
        .map_err(OmniError::storage)?;
        fail(&BRANCH_CREATE_POST_REF)?;
        crate::lance_clone::create_branch_tree(&source, &native, row.parent_version, binding)
            .await
            .map_err(OmniError::storage)?;
        fail(&BRANCH_CREATE_POST_TREE)?;
        self.refuse_if_row_retired(&native, name).await
    }

    /// RFC §Create step 4: one probe of main for a version after the row's;
    /// a main that moved is read once, and a row retired meanwhile refuses
    /// `BranchDeleted`, the tree left to the collector.
    async fn refuse_if_row_retired(&mut self, native: &str, name: &str) -> Result<()> {
        let main = self.main_manifest();
        let latest = latest_attached_version(main)
            .await
            .map_err(OmniError::storage)?;
        if latest == main.version().version {
            return Ok(());
        }
        let moved = main
            .checkout_version(latest)
            .await
            .map_err(OmniError::storage)?;
        if BranchRows::decode(moved.manifest())?
            .branch(native)
            .is_none()
        {
            return Err(OmniError::BranchDeleted {
                branch: name.to_string(),
            });
        }
        if self.active_branch.is_some() {
            self.main = Some(moved);
        }
        Ok(())
    }

    /// Create `name` as a clone of `ds`, checked out at `version`.
    async fn create_branch_from(
        mut ds: Dataset,
        name: &str,
        version: u64,
        binding: Option<&crate::storage::CapturedStorageBinding>,
    ) -> Result<()> {
        crate::branch_control::ensure_manifest_branch_create_namespace(&ds, name)
            .await
            .map_err(OmniError::before_effect)?;
        let native =
            crate::branch_names::native_branch_name(name, &crate::branch_names::mint_incarnation());
        match crate::branch_control::create_branch_recoverably(&mut ds, &native, version, binding)
            .await?
        {
            crate::branch_control::BranchCreateOutcome::Created => Ok(()),
            crate::branch_control::BranchCreateOutcome::RefAlreadyExists => Err(
                OmniError::manifest_conflict(format!("branch '{}' already exists", name)),
            ),
        }
    }

    /// Main's latest `__manifest`, read through this coordinator's control
    /// session: the identifier a branch delete compares must come from the
    /// destination this coordinator is bound to.
    async fn open_branch_control_dataset(&self) -> Result<Dataset> {
        let uri = manifest_uri(&self.root_uri);
        crate::instrumentation::open_dataset(
            &uri,
            crate::instrumentation::VersionResolution::Latest,
            Some(&self.dataset.session()),
            crate::instrumentation::manifest_wrapper(),
        )
        .await
    }

    /// Append the commits the branch `native` wrote, of those it buffers and
    /// its head, to `__history` as one Append, before its ref is retired. The
    /// commits it inherited stay with the branch that wrote them; a retry appends copies.
    async fn settle_head_of(&self, control: &Dataset, native: &str, logical: &str) -> Result<()> {
        let records = match self.native_branch.as_deref() == Some(native) {
            true => self.branch_records(),
            false => {
                let branch = control
                    .checkout_branch(native)
                    .await
                    .map_err(|error| branch_ref_error(error, logical))?;
                state::read_manifest_rows_projected(&branch)
                    .await?
                    .records()
            }
        };
        self.settle_records(records, native).await
    }

    /// [`Self::settle_head_of`] from `records`, the branch's buffer and head
    /// as the caller already holds them, so nothing is read again.
    async fn settle_records(&self, records: BranchRecords, native: &str) -> Result<()> {
        let mut closed = history::ClosedBlocks::default();
        history::closed_blocks(records.commits(), &mut closed)?;
        let records: Vec<_> = records
            .held()
            .filter(|held| held.commit.native_branch.as_deref() == Some(native))
            .collect();
        if records.is_empty() {
            return Ok(());
        }
        history::settle_closed(&self.root_uri, &self.dataset.session(), &records, &closed).await?;
        Ok(())
    }

    #[doc(hidden)]
    pub async fn delete_branch(&mut self, name: &str) -> Result<()> {
        if layout::has_branch_rows(self.main_manifest()) {
            return self
                .delete_branch_by_row(name, None, None)
                .await
                .map_err(OmniError::without_pre_effect_evidence);
        }
        let ds = self.open_branch_control_dataset().await?;
        let branches = list_live_manifest_branch_contents(&ds).await?;
        let native =
            crate::branch_names::resolve_native_branch(branches.keys().map(String::as_str), name)?
                .ok_or_else(|| {
                    OmniError::manifest_not_found(format!("branch '{}' not found", name))
                })?;
        let expected_identifier = branches
            .get(&native)
            .ok_or_else(|| OmniError::manifest_not_found(format!("branch '{}' not found", name)))?
            .identifier
            .clone();
        self.settle_head_of(&ds, &native, name).await?;
        self.retire_held_branch(&ds, name, &native, &expected_identifier)
            .await
            // Legacy control is also used to finish a schema apply. Its
            // caller may already have effects, so an inner refusal cannot
            // certify the whole operation as effect-free.
            .map_err(OmniError::without_pre_effect_evidence)?;
        Ok(())
    }

    /// Retire the incarnation `native` of `branch`. What this process holds
    /// there is withdrawn before the retire's first request and dropped once
    /// it has landed, so a handle bound to the branch probes from here on.
    async fn retire_held_branch(
        &self,
        control: &Dataset,
        branch: &str,
        native: &str,
        expected_identifier: &lance::dataset::refs::BranchIdentifier,
    ) -> Result<()> {
        self.publisher.withdraw_held_version(branch, native);
        crate::branch_control::retire_branch_recoverably(control, native, expected_identifier)
            .await?;
        self.publisher.release_writer_epoch(branch, native);
        Ok(())
    }

    /// Delete `name` only if its live Lance BranchContents still has the exact
    /// identifier captured by the caller's post-gate branch view.
    ///
    /// The coordinator may itself be bound to `name`: operation-local native
    /// controls discard that captured coordinator after the authority change,
    /// so refreshing a just-deleted bound ref would be both wasted work and an
    /// error. Deleting a sibling ref does not mutate this coordinator's pinned
    /// manifest version/state either.
    #[doc(hidden)]
    pub async fn delete_branch_with_expected(
        &mut self,
        name: &str,
        expected_identifier: &lance::dataset::refs::BranchIdentifier,
    ) -> Result<()> {
        self.delete_branch_through(name, expected_identifier, None)
            .await
    }

    /// [`Self::delete_branch_with_expected`] with `chain`, the publisher of a
    /// coordinator this process holds on the branch, publishing the tombstone
    /// from its acknowledged image at or above the branch-row stamp; `None`
    /// opens the chain.
    #[doc(hidden)]
    pub async fn delete_branch_through(
        &mut self,
        name: &str,
        expected_identifier: &lance::dataset::refs::BranchIdentifier,
        chain: Option<Arc<dyn ManifestBatchPublisher>>,
    ) -> Result<()> {
        if layout::has_branch_rows(self.main_manifest()) {
            return self
                .delete_branch_by_row(name, Some(expected_identifier), chain)
                .await;
        }
        let ds = self
            .open_branch_control_dataset()
            .await
            .map_err(OmniError::before_effect)?;
        let native = resolve_native_manifest_branch(&ds, name)
            .await
            .map_err(OmniError::before_effect)?;
        self.settle_head_of(&ds, &native, name).await?;
        self.retire_held_branch(&ds, name, &native, expected_identifier)
            .await
    }

    /// RFC "Branch existence in the catalog" §Delete: main's epoch checked
    /// up front, the tombstone on the chain unless the row has no tree, the
    /// history settled, the retired row on main, the claim released.
    async fn delete_branch_by_row(
        &mut self,
        name: &str,
        expected_identifier: Option<&lance::dataset::refs::BranchIdentifier>,
        chain: Option<Arc<dyn ManifestBatchPublisher>>,
    ) -> Result<()> {
        let row = BranchRows::decode(self.main_manifest().manifest())?
            .by_logical(name)
            .cloned()
            .ok_or_else(|| {
                OmniError::BranchNotFound {
                    branch: name.to_string(),
                }
                .before_effect()
            })?;
        if expected_identifier.is_some_and(|expected| *expected != row.identifier) {
            return Err(OmniError::manifest_conflict(format!(
                "branch '{name}' changed before retirement"
            ))
            .before_effect());
        }
        let main_publisher = self.main_publisher();
        main_publisher
            .refuse_if_fenced()
            .await
            .map_err(OmniError::before_effect)?;
        let attempt_id = crate::branch_names::mint_incarnation();
        let held = self.native_branch.as_deref() == Some(row.native.as_str());
        let ready = held
            || chain.is_some()
            || match layout::checkout_manifest_branch(
                self.main_manifest(),
                &row.native,
                VersionResolution::Latest,
            )
            .await
            {
                Ok(_) => true,
                Err(error) if layout::tree_has_no_head(&error) => false,
                Err(error) => return Err(OmniError::storage(error).before_effect()),
            };
        fail(&BRANCH_DELETE_PRE_TOMBSTONE).map_err(OmniError::before_effect)?;
        self.publisher.withdraw_held_version(name, &row.native);
        if ready {
            let tombstone = TombstoneRow {
                attempt_id: attempt_id.clone(),
                deleted_at: unix_seconds()?,
            };
            let branch_publisher = match (held, chain) {
                (true, _) => Arc::clone(&self.publisher),
                (false, Some(chain)) => chain,
                (false, None) => Self::default_batch_publisher(
                    &self.root_uri,
                    Some(name),
                    Some(&row.native),
                    self.dataset.session(),
                    self.writer_admission(),
                ),
            };
            let ended = branch_publisher
                .publish_rows(&RowIntent::tombstone(&row.native, &tombstone))
                .await?;
            fail(&BRANCH_DELETE_POST_TOMBSTONE)?;
            let records = BranchRecords {
                buffer: ended.buffer.clone(),
                head: history::HistoryRecord {
                    commit: ended.head.clone(),
                    tables: ended.tables.clone(),
                },
                merge_base: None,
                registry: ended.registry.clone(),
            };
            if held {
                self.install_outcome(ended, Vec::new());
            }
            self.settle_records(records, &row.native).await?;
        }
        let retired = main_publisher
            .publish_rows(&RowIntent::retired_row(&row.native, attempt_id))
            .await?;
        fail(&BRANCH_DELETE_POST_RETIRED_ROW)?;
        self.publisher.release_writer_epoch(name, &row.native);
        self.adopt_main(retired);
        Ok(())
    }

    /// Logical graph branches, `main` first. Each live native ref maps to
    /// exactly one logical name; a duplicate incarnation fails loudly. A
    /// main-bound coordinator whose process holds main at or above the
    /// branch-row stamp lists the rows it holds and sends no request, since
    /// every row and retired row on main asserts main's writer epoch.
    pub async fn list_graph_branches(&self) -> Result<Vec<String>> {
        let main = if self.holds_current_main_rows() {
            self.main_manifest().clone()
        } else {
            self.latest_main().await?
        };
        let named = branch_detail::live_named_branches(&main).await?;
        Ok(std::iter::once("main".to_string())
            .chain(named.into_iter().map(|branch| branch.name))
            .collect())
    }
}

#[cfg(test)]
mod tests;
