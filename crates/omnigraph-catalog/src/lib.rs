// The futures around the staged-write API exceed rustc's default trait-resolution
// recursion limit of 128 on Linux. A macOS build does not reach it.
#![recursion_limit = "256"]
//! The `__manifest` catalog, an internal crate of the omnigraph engine with no
//! compatibility promise: depend on `omnigraph`, whose facade fences the writers.

pub(crate) use omnigraph_core::dst_ids;
pub(crate) use omnigraph_core::{
    branch_base, branch_control, branch_names, dataset_index, error, handle_cache, instrumentation,
    lance_access, lance_clone, lance_commit, manifest_request, metadata, seams, staging, storage,
};
pub mod branch_detail;
pub mod branch_rows;
#[cfg(any(test, feature = "dst"))]
pub mod catalog_format;
mod chain_commit;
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
use omnigraph_compiler::{SYSTEM_COLUMNS_V3, SystemColumns};
use omnigraph_core::graph_commit_id::commit_id_answers;
use omnigraph_core::metadata::{OpenedPin, PinnedDataset};

pub mod graph;
#[cfg(any(test, feature = "dst"))]
pub mod graph_log;
pub mod history;
pub mod layout;
pub mod migrations;
// Test-only: production reads and writes bypass the Lance namespace. The impls check
// the `LanceNamespace` contract in tests.
#[cfg(any(test, feature = "test-util"))]
pub mod namespace;
mod probe_flights;
pub mod publisher;
pub mod publisher_seam;
pub mod reader_seam;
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
    OpenedManifest, init_manifest_graph, load_initial_manifest_state, open_exact_genesis_manifest,
    open_manifest_graph, snapshot_state_at,
};
pub use history::HistoryRecord;
#[cfg(test)]
use layout::open_manifest_dataset;
pub use layout::{history_uri, manifest_uri};
use layout::{
    open_manifest_branch_with_identifier, open_manifest_dataset_native_with_session,
    open_manifest_dataset_with_session, resolve_native_manifest_branch, table_uri_for_path,
};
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
#[cfg(test)]
use state::string_column;
pub use state::{
    BlockRun, BranchRecords, CommitBuffer, LineageRegistry, MergeEdge, ReplacedRow, ReplacedTable,
};
pub use state::{
    GraphLineageRow, SchemaContractHead, SchemaContractRow, TablePin, TableRow, TableState,
};
use state::{ManifestRows, ManifestState, read_manifest_state};

pub const INTERNAL_MANIFEST_SCHEMA_VERSION: u32 = migrations::INTERNAL_MANIFEST_SCHEMA_VERSION;
pub const MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION: u32 =
    migrations::MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION;
pub use migrations::is_served_stamp;

/// Persisted graph-level property identity carried by each user property's
/// physical Lance field. Historical consumers compare this authority rather
/// than inferring property lifetime from a Lance field id or field position.
pub const STABLE_PROPERTY_ID_METADATA_KEY: &str = "omnigraph.stable_property_id";

/// One row per table identity: its registration and its current pin or drop.
pub const OBJECT_TYPE_TABLE: &str = "table";
pub const OBJECT_TYPE_SCHEMA_CONTRACT: &str = "schema_contract";
pub const SCHEMA_CONTRACT_OBJECT_ID: &str = "schema_contract";
/// The writer epoch of a branch, a control fact: at most one row per
/// `__manifest` version, its payload a [`state::WriterEpochRow`] in `metadata`.
pub const OBJECT_TYPE_WRITER_EPOCH: &str = "writer_epoch";
pub const WRITER_EPOCH_OBJECT_ID: &str = "writer_epoch";
/// The record of the head graph commit, one row per `__manifest` version, written by
/// the publish CAS that moves the head. `object_id` is the commit's id.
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
/// The byte budget of the buffer, in the measure of [`CommitBuffer::buffered_bytes`]:
/// the commit that reaches it closes its history block, and the next publish writes the
/// buffered commits to `__history`. This is the production budget and the ceiling; a
/// session's `history_release_bytes` setting can only lower it.
pub const HISTORY_RELEASE_BYTES: usize = 256 * 1024;

/// The budget one publish measures its buffer against, carried on
/// [`LineageIntent::history_release_bytes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryReleaseBytes(pub usize);

impl HistoryReleaseBytes {
    pub const PRODUCTION: Self = Self(HISTORY_RELEASE_BYTES);
}

impl Default for HistoryReleaseBytes {
    fn default() -> Self {
        Self(HISTORY_RELEASE_BYTES)
    }
}

/// The key of main in [`ManifestState::graph_heads`].
pub const MAIN_BRANCH_HEAD_KEY: &str = "main";

/// The result of a manifest commit. `parent_commit_id` and `commit` are `None` when the
/// publish recorded no lineage.
#[derive(Debug, Clone)]
pub struct CommitOutcome {
    pub version: u64,
    /// The parent the publisher resolved, so that the caller can update its commit
    /// cache without reading the manifest again.
    pub parent_commit_id: Option<String>,
    pub commit: Option<GraphLineageRow>,
}

/// The test-only readers of this crate open a control session of their own. Production
/// passes the session of its handle, which is bound to one storage destination.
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

/// Main's stamp only: the publisher checks the stamp of the branch it writes.
#[cfg(any(test, feature = "test-util"))]
pub async fn read_supported_internal_schema_version(root_uri: &str) -> Result<u32> {
    let control_session = crate::lance_access::control_session();
    let dataset = open_manifest_dataset_with_session(root_uri, None, &control_session).await?;
    migrations::guard_stamp(&dataset)
}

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

/// Whether the manifest dataset depends on files outside the graph root.
///
/// A copy of the whole root is self-contained only when this dataset and every user
/// dataset answer `false`. A named branch reads the files it inherited under the opened
/// root, so branches do not make a graph depend on another location.
pub async fn manifest_has_external_base_paths_with_session(
    root_uri: &str,
    branch: Option<&str>,
    session: &Arc<lance::session::Session>,
) -> Result<bool> {
    let dataset = open_manifest_dataset_with_session(root_uri, branch, session).await?;
    Ok(branch_base::has_external_bases(&dataset))
}

/// Where the text of a snapshot's schema contract is read.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ContractSource {
    /// The `__manifest` version the snapshot was captured from.
    Manifest,
    /// The content a commit record names under `__history/schemas/`.
    Archive(Option<String>),
}

/// An immutable view of the graph at one `__manifest` version. All reads of one query
/// go through one snapshot, so every type is seen at the same version.
#[derive(Debug, Clone)]
pub struct Snapshot {
    root_uri: String,
    pub version: u64,
    pub entries: HashMap<String, DatasetEntry>,
    /// The exact head commit id of the branch read. It is carried here because a head
    /// resolved separately (for example through `CommitGraph`) could belong to another
    /// version than the datasets.
    pub graph_heads: HashMap<String, String>,
    schema_contract: Option<SchemaContractHead>,
    /// The live branch set on a main-bound view. Empty on every other, whose
    /// coordinator holds main only as of its last refresh (ADR "Branch existence in the
    /// catalog").
    branch_rows: Arc<BranchRows>,
    contract_source: ContractSource,
    manifest_dataset: Option<Arc<Dataset>>,
    /// The control session the manifest was read with. The snapshot's own table,
    /// contract and manifest reads go through its store registry, so a handle bound to
    /// one storage destination never falls back to the ambient provider configuration.
    session: Arc<lance::session::Session>,
    captured_contract: Option<Arc<SchemaContractRow>>,
    /// The logical branch the snapshot was captured through, for a historical read too.
    graph_branch: Option<String>,
    /// The native ref the rows were read from. A named write records it as fork owner.
    /// `None` on main and on a directly built snapshot.
    native_branch: Option<String>,
    /// The shared `Session` and handle cache that let a warm dataset open reuse its
    /// handle with no request. With `None` every open is a plain one.
    read_caches: Option<SnapshotReadCaches>,
    /// Table keys whose pinned version was not published with the contract this view
    /// plans against ([`Self::contract_covers`]). Set by `bind_catalog_aliases` on a
    /// historical query view, empty on every other.
    uncovered_tables: HashSet<String>,
}

#[derive(Clone)]
pub struct SnapshotReadCaches {
    pub session: Arc<lance::session::Session>,
    pub handles: Arc<TableHandleCache>,
    /// A statement-scoped store wrapper (the load read memo). `None` on the
    /// graph-lifetime caches a live branch read attaches.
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

/// Require the current system columns on the exact pinned image.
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
    if id.name != SYSTEM_COLUMNS_V3.id {
        return Err(OmniError::manifest_internal(format!(
            "table '{table_key}': its system identity column is spelled '{}', expected '{}'",
            id.name, SYSTEM_COLUMNS_V3.id
        )));
    }
    if is_edge_table_key(table_key)
        && (image.field(SYSTEM_COLUMNS_V3.src).is_none()
            || image.field(SYSTEM_COLUMNS_V3.dst).is_none())
    {
        return Err(OmniError::manifest_internal(format!(
            "table '{table_key}': the pinned image lacks the '{}'/'{}' endpoints",
            SYSTEM_COLUMNS_V3.src, SYSTEM_COLUMNS_V3.dst
        )));
    }
    Ok(SYSTEM_COLUMNS_V3)
}

/// A read-only view of one backing dataset pinned by a [`Snapshot`].
///
/// The Lance [`Dataset`] stays private, because its mutating APIs could advance a
/// dataset HEAD outside Omnigraph's coordinated write path.
#[derive(Debug, Clone)]
pub struct SnapshotDataset {
    dataset: Dataset,
}

/// A read-only scan builder for a [`SnapshotDataset`].
///
/// It exposes neither Lance's raw [`Scanner`] nor a physical plan. A Lance plan holds
/// its [`Dataset`], from which an SDK caller could recover a writable handle and bypass
/// graph publication.
pub struct SnapshotScanner {
    scanner: Scanner,
    dataset: Dataset,
}

impl SnapshotScanner {
    pub fn project<T: AsRef<str>>(&mut self, columns: &[T]) -> Result<&mut Self> {
        self.scanner.project(columns).map_err(OmniError::storage)?;
        Ok(self)
    }

    /// `filter` is a SQL expression.
    pub fn filter(&mut self, filter: &str) -> Result<&mut Self> {
        self.scanner.filter(filter).map_err(OmniError::storage)?;
        Ok(self)
    }

    pub fn filter_expr(&mut self, filter: Expr) -> &mut Self {
        self.scanner.filter_expr(filter);
        self
    }

    /// The maximum rows per batch. [`Self::batch_size_bytes`] can end a batch sooner.
    pub fn batch_size(&mut self, batch_size: usize) -> &mut Self {
        self.scanner.batch_size(batch_size);
        self
    }

    /// The approximate in-memory bytes per batch. It cannot be combined with
    /// [`Self::strict_batch_size`], because merging batches can exceed the target.
    pub fn batch_size_bytes(&mut self, batch_size_bytes: u64) -> &mut Self {
        self.scanner.batch_size_bytes(batch_size_bytes);
        self
    }

    /// Every batch but the last holds exactly the requested row count. With a byte
    /// target, one inherited from the dataset included, the scan fails when it
    /// executes.
    pub fn strict_batch_size(&mut self, strict_batch_size: bool) -> &mut Self {
        self.scanner.strict_batch_size(strict_batch_size);
        self
    }

    pub fn limit(&mut self, limit: Option<i64>, offset: Option<i64>) -> Result<&mut Self> {
        self.scanner
            .limit(limit, offset)
            .map_err(OmniError::storage)?;
        Ok(self)
    }

    pub fn with_row_id(&mut self) -> &mut Self {
        self.scanner.with_row_id();
        self
    }

    pub fn blob_handling(&mut self, blob_handling: BlobHandling) -> &mut Self {
        self.scanner.blob_handling(blob_handling);
        self
    }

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

    pub fn scan(&self) -> SnapshotScanner {
        SnapshotScanner {
            scanner: self.dataset.scan(),
            dataset: self.dataset.clone(),
        }
    }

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

    pub fn schema(&self) -> &LanceSchema {
        self.dataset.schema()
    }

    pub fn published_dataset_version(&self) -> u64 {
        self.dataset.version().version
    }

    pub async fn load_indices(&self) -> Result<Arc<Vec<IndexMetadata>>> {
        self.dataset
            .load_indices()
            .await
            .map_err(OmniError::storage)
    }

    /// Whether the manifest has any index-metadata section. Only its absence proves
    /// that the version holds no index: [`Self::load_indices`] hides the entries whose
    /// index version this reader does not support.
    pub fn has_raw_index_section(&self) -> bool {
        self.dataset.manifest().index_section.is_some()
    }

    /// Whether this version depends on files outside the graph root, as
    /// [`manifest_has_external_base_paths_with_session`] says it of `__manifest`.
    pub fn has_external_base_paths(&self) -> bool {
        branch_base::has_external_bases(&self.dataset)
    }

    /// The BTREE coverage of `column`.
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

    pub async fn has_btree_index(&self, column: &str) -> Result<bool> {
        crate::dataset_index::has_btree_index_on(&self.dataset, column).await
    }

    pub async fn has_fts_index(&self, column: &str) -> Result<bool> {
        crate::dataset_index::has_fts_index_on(&self.dataset, column).await
    }

    /// Whether a full-text segment on physical `column` holds postings; an
    /// untrained segment, which only declares the analyzer, does not.
    pub async fn has_fts_postings(&self, column: &str) -> Result<bool> {
        crate::dataset_index::has_fts_postings_on(&self.dataset, column).await
    }

    /// The names of the built index entries, system entries included. An untrained
    /// full-text segment indexes no row and is left out. The raw section is read
    /// without the reader's version filter ([`Self::has_raw_index_section`]), so an
    /// empty result proves that the version holds no built index.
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

    pub async fn has_vector_index(&self, column: &str) -> Result<bool> {
        crate::dataset_index::has_vector_index_on(&self.dataset, column).await
    }
}

impl Snapshot {
    /// A conservative estimate of what `clone` allocates, without the state shared by
    /// `Arc`. Measuring allocates nothing.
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

    pub fn native_branch(&self) -> Option<&str> {
        self.native_branch.as_deref()
    }

    /// The exact head commit id of `branch` (`None` is main). When present it is write
    /// authority. It is absent on a branch that has not published: the head such a
    /// branch inherited comes from `GraphCoordinator`.
    pub fn graph_head(&self, branch: Option<&str>) -> Option<&str> {
        let branch_key = branch.unwrap_or(MAIN_BRANCH_HEAD_KEY);
        self.graph_heads.get(branch_key).map(String::as_str)
    }

    /// Directly constructed test snapshots can lack a contract.
    pub fn schema_contract(&self) -> Option<&SchemaContractHead> {
        self.schema_contract.as_ref()
    }

    pub fn branch_rows(&self) -> &BranchRows {
        &self.branch_rows
    }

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

    /// Rename a historical view's entries to the aliases of the current `catalog`, by
    /// table identity, for a query that was typechecked against that catalog.
    ///
    /// A renamed type then reaches its old table under its current name. A reused name
    /// whose current identity this view does not hold is removed, so a query never
    /// reads another incarnation. Only the operation-local copy of a query is bound: a
    /// public historical snapshot keeps its original aliases.
    ///
    /// `live` is the view `catalog` was accepted against. A table that `live` pins at
    /// another version is uncovered ([`Self::contract_covers`]): a read there resolves
    /// each property by its persisted stable property id.
    pub fn bind_catalog_aliases(&mut self, catalog: &Catalog, live: &Snapshot) -> Result<()> {
        // Taken before any alias changes. A new live type can reuse a renamed-away
        // alias, and binding that type first must not remove the only entry of the
        // original identity.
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

            // An alias that belongs to another lifetime is unsafe, so it goes first.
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

    /// Whether the contract this view plans against was published with the version it
    /// pins for `type_key`, so that its property names name that version's columns.
    /// False only on a historical query view, for a table pinned at another version
    /// than the live one.
    pub fn contract_covers(&self, type_key: &str) -> bool {
        !self.uncovered_tables.contains(type_key)
    }

    pub async fn open_dataset(&self, type_key: &str) -> Result<SnapshotDataset> {
        self.open_lance_dataset(type_key)
            .await
            .map(SnapshotDataset::new)
    }

    /// For the engine's read execution only. It is `pub` because the engine is another
    /// crate. The engine's facade `Snapshot` (`crates/omnigraph/src/db/snapshot.rs`)
    /// holds this type in a private field, so no engine consumer can reach it.
    #[doc(hidden)]
    pub async fn open_lance_dataset(&self, type_key: &str) -> Result<Dataset> {
        Ok(self.open_pin(type_key).await?.into_dataset())
    }

    /// Keep the transaction evidence when the caller must check this pin again.
    #[doc(hidden)]
    pub async fn open_pin(&self, type_key: &str) -> Result<PinnedDataset> {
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
                        &entry.version_metadata,
                        &location,
                        Some(&caches.session),
                        caches.table_wrapper.clone(),
                    )
                    .await
            }
            None => Ok(
                open_fresh_dataset_entry(entry, &self.root_uri, &self.session)
                    .await?
                    .into_pin(),
            ),
        }
    }

    /// What `derive` computes from the dataset `type_key` pins. With read caches it is
    /// computed once per pinned version and shared, so `derive` must be a pure function
    /// of that immutable version. An error is never stored. Without read caches it runs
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
        if let Some(held) = caches.handles.derived::<T>(&key, &entry.version_metadata)? {
            return Ok(held);
        }
        let derived = Arc::new(derive(self.open_lance_dataset(type_key).await?).await?);
        caches.handles.set_derived(&key, Arc::clone(&derived));
        Ok(derived)
    }

    pub fn set_read_caches(&mut self, caches: SnapshotReadCaches) {
        self.read_caches = Some(caches);
    }

    pub fn graph_manifest_version(&self) -> u64 {
        self.version
    }

    pub fn root_uri(&self) -> &str {
        &self.root_uri
    }

    pub fn dataset(&self, type_key: &str) -> Option<&DatasetEntry> {
        self.entries.get(type_key)
    }

    pub fn datasets(&self) -> impl Iterator<Item = &DatasetEntry> {
        self.entries.values()
    }
}

impl HistoryRecord {
    /// The graph as of this commit, from the `table` rows the record carries. Its
    /// schema contract is read from the content the commit names under
    /// `__history/schemas/`, never from a `__manifest` version.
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
    /// The incarnation a catalog implementation names by a number alone (the
    /// log's position), with no e-tag and no timestamp: the number and the
    /// branch's identifier are its whole identity.
    #[cfg(any(test, feature = "dst"))]
    pub(crate) fn at_number(
        version: u64,
        branch_identifier: lance::dataset::refs::BranchIdentifier,
    ) -> Self {
        Self {
            version,
            e_tag: None,
            timestamp_nanos: None,
            branch_identifier,
        }
    }

    #[cfg(any(test, feature = "dst"))]
    pub(crate) fn branch_identifier(&self) -> &lance::dataset::refs::BranchIdentifier {
        &self.branch_identifier
    }

    /// Whether this incarnation and `other` belong to one branch lifetime.
    pub fn same_lifetime(&self, other: &Self) -> bool {
        self.branch_identifier == other.branch_identifier
    }

    /// Whether installing this incarnation over `installed` never moves the handle
    /// backwards within one lifetime. An equal version passes, because it can carry
    /// another image: the root was replaced underneath the handle. Lifetimes have no
    /// order, so `Omnigraph::install_coordinator` decides a lifetime change by the
    /// provenance of the clone instead.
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
                // Some object stores give neither an e-tag nor a manifest timestamp.
                // The version number is then the strongest identity available.
                _ => true,
            },
        }
    }
}

/// A probe of one captured manifest incarnation. It holds no graph head and no lineage,
/// so a caller cannot mistake it for publish authority.
#[derive(Debug, Clone)]
pub struct CapturedManifestProbe {
    dataset: Dataset,
    active_branch: Option<String>,
    captured: ManifestIncarnation,
    /// The main the branch resolved through, whose rows answer the lifetime with no
    /// request. `None` on main.
    main: Option<Dataset>,
    /// The selection of the coordinator this handle was captured from.
    selection: crate::reader_seam::Selection,
    /// Shared with the coordinator this probe was captured from.
    flights: Arc<ManifestProbeFlights>,
}

impl CapturedManifestProbe {
    pub async fn probe_latest_incarnation(&self) -> Result<ManifestIncarnation> {
        probe_latest_incarnation_shared(
            &self.flights,
            Arc::clone(&self.selection.reader),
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

/// [`ManifestRowsReader::newest`] through `flights`: callers that overlap on one
/// held view share a probe that started after each of them arrived (`read:2`),
/// so a commit acknowledged before a caller began is in its answer. Each probe
/// that runs is counted once.
async fn probe_latest_incarnation_shared(
    flights: &ManifestProbeFlights,
    reader: Arc<dyn crate::reader_seam::ManifestRowsReader>,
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
            let reader = Arc::clone(&reader);
            let dataset = dataset.clone();
            let active_branch = active_branch.clone();
            let main = main.clone();
            async move {
                crate::instrumentation::record_probe();
                reader
                    .newest(&dataset, active_branch.as_deref(), main.as_ref())
                    .await
            }
        })
        .await
}

/// The latest attached version of `dataset`'s location (main or the branch tree it is
/// checked out on), probed by name from the version it holds.
///
/// `latest_version_id` lists `_versions/`. On a store whose listing is ordered (S3,
/// GCS, Azure) that is one request returning up to a thousand keys however few are new,
/// and a warm read would pay it on every query.
///
/// The probe is sound because attached versions are contiguous. Lance writes version
/// `v + 1` only with a put-if-absent over a read of `v`, and nothing deletes a version
/// of a live branch's `__manifest`. So while the held version `v` exists, the first
/// absent name above it ends the history. A reclamation of old `__manifest` versions
/// must keep every version above one a live handle holds. (`cleanup` collects a retired
/// branch's whole tree; the identifier read of the named-branch probe catches that.)
///
/// `v` itself must answer: a removed or unreadable `__manifest` answers "not found" for
/// every name, and only the listing reports that as the failure it is. Two or more new
/// versions, a detached handle, an absent `v` or any error falls back to the listing,
/// which stays the authority. Like the listing, the probe relies on the store showing a
/// completed write to a later request.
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

/// The latest incarnation of `dataset`'s branch. Main cannot be deleted and recreated,
/// so its version number is enough. A named branch pairs its chain version with its
/// lifetime from the row on main.
pub(crate) async fn probe_dataset_latest_incarnation(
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
    let main =
        main.ok_or_else(|| OmniError::manifest_internal("named coordinator has no main manifest"))?;
    probe_latest_incarnation_by_rows(dataset, branch, main).await
}

/// The row arm of [`probe_dataset_latest_incarnation`]. A held chain that cannot be
/// listed is resolved again by name, through main's latest rows.
pub(crate) async fn probe_latest_incarnation_by_rows(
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
    let main = branch_base::checkout(main, latest)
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

/// The immutable identity of one physical table lifetime.
///
/// `stable_table_id` survives a type rename. Dropping a type and adding it again mints
/// a new `table_incarnation_id`, so an old row never aliases the replacement, even
/// under the same name. Zero means "no table" in external formats and is never
/// persisted.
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

/// A live branch's `__manifest` as the collector reads it. Every observation comes from
/// one open, so a publication is visible to all of them or to none.
#[derive(Clone)]
pub struct CollectorBranch {
    root_uri: String,
    branch: Option<String>,
    dataset: Dataset,
    /// The number the opened head stands at: the dataset's version on the chain.
    number: u64,
    identifier: lance::dataset::refs::BranchIdentifier,
    /// The reader the open selected, which every read of this branch goes through.
    reader: Arc<dyn crate::reader_seam::ManifestRowsReader>,
}

impl CollectorBranch {
    pub fn head_version(&self) -> u64 {
        self.number
    }

    pub fn identifier(&self) -> &lance::dataset::refs::BranchIdentifier {
        &self.identifier
    }

    /// Read identifiers afresh from main.
    pub async fn live_identifiers(&self) -> Result<Vec<lance::dataset::refs::BranchIdentifier>> {
        let main =
            open_manifest_dataset_with_session(&self.root_uri, None, &self.dataset.session())
                .await?;
        let mut identifiers = BranchRows::decode(main.manifest())?
            .live()
            .map(|row| row.identifier.clone())
            .collect::<Vec<_>>();
        identifiers.push(lance::dataset::refs::BranchIdentifier::main());
        Ok(identifiers)
    }

    pub fn dataset(&self) -> &Dataset {
        &self.dataset
    }

    /// The fork point of the not-ready branch `logical`, whose row on this
    /// main names the exact parent snapshot even if that parent has since
    /// been retired: the parent's rows pinned at the row's version.
    pub async fn fork_point_snapshot(
        &self,
        root_uri: &str,
        logical: &str,
    ) -> Result<crate::retention::PinnedGraphManifest> {
        let rows = BranchRows::decode(self.dataset.manifest())?;
        let row = rows.by_logical(logical).ok_or_else(|| {
            OmniError::manifest_conflict(format!("collector lost the fork point of '{logical}'"))
        })?;
        let dataset = crate::retention::open_exact_manifest_version(
            &self.dataset,
            (!row.parent_is_main()).then_some(row.parent.as_str()),
            row.parent_version,
        )
        .await?;
        crate::retention::PinnedGraphManifest::from_dataset(root_uri, dataset, &self.reader).await
    }

    pub async fn commit_graph(
        &self,
        history: &crate::commit_graph::HistoryCache,
    ) -> Result<crate::commit_graph::CommitGraph> {
        let at = self.reader.opened_at(&self.dataset).await?;
        let rows = self.reader.rows_projected(&self.dataset, at).await?;
        Ok(crate::commit_graph::CommitGraph::from_head(
            &self.root_uri,
            self.dataset.session(),
            rows.head,
            rows.buffer.commits(),
            history.clone(),
        )
        .with_registry(Arc::new(rows.registry), &self.dataset, &self.reader))
    }

    /// The attached version numbers up to the opened version, ascending. `version_refs`
    /// only lists `_versions/`, where `Dataset::versions` reads and decodes every
    /// manifest, one after another. A version published after the open is dropped here.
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

    /// The manifests of the listed `versions`, in the order given, as many at once as
    /// the store's I/O parallelism allows (8 on a local store, 64 on object storage). A
    /// manifest whose body names another version than its path is refused:
    /// `checkout_version` does not compare them, and a caller keyed by the body's
    /// number would lose the listed version.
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

    pub async fn snapshot(&self) -> Result<Snapshot> {
        let rows = self
            .reader
            .rows_projected(&self.dataset, self.number)
            .await?;
        let mut snapshot = ManifestCoordinator::snapshot_from_state(
            &self.root_uri,
            rows.state(self.number, self.dataset.manifest().branch.as_deref())?,
            self.dataset.session(),
        );
        snapshot.graph_branch = self.branch.clone();
        snapshot.native_branch = self.dataset.manifest().branch.clone();
        Ok(snapshot)
    }

    /// The snapshot at a retained version of this incarnation.
    pub async fn snapshot_at(&self, version: u64) -> Result<Snapshot> {
        let branch = self.branch.as_deref();
        // Checked out from the opened branch, not reopened from the root: the version
        // then belongs to the incarnation this run holds.
        let dataset = retention::open_exact_manifest_version(
            &self.dataset,
            self.dataset.manifest().branch.as_deref(),
            version,
        )
        .await?;
        let state = self
            .reader
            .rows_projected(&dataset, version)
            .await?
            .state(version, dataset.manifest().branch.as_deref())?;
        Ok(ManifestCoordinator::version_snapshot(
            &self.root_uri,
            branch,
            dataset,
            state,
        ))
    }
}

/// The rebinding of one live table identity to a new alias. The table's Lance version
/// does not change. `table_path` is the path the caller observed, and the publisher
/// requires it to equal the registered one.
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

/// What a publish expects of one table, keyed by its identity. `table_key` is checked
/// too, so a caller prepared before a metadata-only rename cannot publish against the
/// renamed table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableVersionExpectation {
    pub table_key: String,
    pub table_version: u64,
    pub native_ref: NativeRefPin,
}

/// The native ref a pinned data version was read on. `Exact(None)` is the root lineage.
/// `Unchecked` is for a producer that pins a data version without a registration in
/// hand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativeRefPin {
    Unchecked,
    Exact(Option<String>),
}

pub type ExpectedTableVersions = HashMap<TableIdentity, TableVersionExpectation>;

/// Reopen a possibly reclaimed or recreated pin. Lance puts small inline
/// transactions from the manifest tail in its session cache. Give that
/// handoff one block for this open, then release it before returning the
/// handle. The owner supplies only the registry and never sees these entries.
pub async fn open_fresh_dataset_entry(
    entry: &DatasetEntry,
    root_uri: &str,
    owner: &Arc<lance::session::Session>,
) -> Result<OpenedPin> {
    let session = crate::lance_access::statement_session(
        owner.store_registry(),
        0,
        crate::instrumentation::DETACHED_MANIFEST_TAIL_BYTES,
    );
    let pin = open_dataset_entry(entry, root_uri, Some(&session)).await?;
    session
        .set_metadata_cache_capacity(0)
        .map_err(OmniError::storage)?;
    Ok(pin)
}

/// Open `entry` at its pinned version by location. Lance keeps a branch's versions
/// under `{table_path}/tree/{branch}/_versions`, so the location must name the branch.
///
/// The Lance namespace is not used, because it would scan `__manifest` twice per open.
/// This is the uncached path; a handle cache miss calls the same opener, so both are
/// counted by the per-query `table_wrapper`.
pub async fn open_dataset_entry(
    entry: &DatasetEntry,
    root_uri: &str,
    session: Option<&Arc<lance::session::Session>>,
) -> Result<OpenedPin> {
    let location = table_uri_for_path(
        root_uri,
        &entry.dataset_path,
        entry.native_dataset_branch.as_deref(),
    )?;
    crate::instrumentation::open_pinned_dataset(
        &location,
        entry.published_dataset_version,
        &entry.version_metadata,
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

#[derive(Debug, Clone)]
pub struct DatasetUpdate {
    pub identity: TableIdentity,
    pub type_key: String,
    pub published_dataset_version: u64,
    pub native_dataset_branch: Option<String>,
    pub entity_count: u64,
    pub version_metadata: TableVersionMetadata,
}

pub struct PreparedManifestOpen {
    root_uri: String,
    dataset: Dataset,
}

/// What a refresh found at the branch's latest version (ADR "Branch existence in the
/// catalog" §Readers).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshOutcome {
    /// The held version is the latest.
    Unchanged,
    /// A later version with the same data files and schema. Only the dataset and the
    /// branch rows were swapped, so every row, pin and cache keyed on them stands.
    MetadataOnly,
    Reloaded,
}

impl RefreshOutcome {
    /// Whether the refresh replaced the table state a read cache is keyed on.
    pub fn reloaded_rows(self) -> bool {
        self == Self::Reloaded
    }
}

/// The coordinator of one branch's `__manifest`. A `table` row registers a table and
/// carries its current pin. The publish that replaces the rows is the graph publish
/// boundary, and the rows of one version are the graph snapshot.
pub struct ManifestCoordinator {
    captured_contract: Option<Arc<SchemaContractRow>>,
    root_uri: String,
    dataset: Dataset,
    pub known_state: ManifestState,
    active_branch: Option<String>,
    /// The native incarnation captured at open. Main has no native ref.
    /// A fork copies this name so recreated branches have distinct paths.
    native_branch: Option<String>,
    /// The lifetime captured with `dataset` and `known_state`. It survives ordinary
    /// commits and changes when a named branch is deleted and recreated, which the
    /// version, the e-tag and the timestamp can all miss when both lifetimes fork one
    /// source.
    branch_identifier: lance::dataset::refs::BranchIdentifier,
    /// The main `__manifest` a branch-bound coordinator resolved its branch through,
    /// whose rows hold the branch's existence and identifier (ADR "Branch existence in
    /// the catalog" §Readers). `None` when main-bound.
    main: Option<Dataset>,
    publisher: Arc<dyn ManifestBatchPublisher>,
    /// What the open selected in one lookup, by the process's format in a
    /// harness build: the reader of this graph's rows and what `publisher` was built from.
    selection: crate::reader_seam::Selection,
    /// A branch-bound coordinator's publisher of main, built on its first control fact
    /// and kept, so that its acknowledged image serves the next.
    main_publisher: std::sync::OnceLock<Arc<dyn ManifestBatchPublisher>>,
    /// The head commit's record with the `table` rows of the `__manifest` version
    /// `known_state` was read at.
    head: Arc<HistoryRecord>,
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
    /// Before publishing the tombstone, once the row and fence have been read
    /// and the tree's readiness is known. A failure leaves the branch as it was.
    pub static BRANCH_DELETE_PRE_TOMBSTONE = ("branch_delete.pre_tombstone", BranchDelete, [Fail]);
}

decide_seam! {
    /// After a delete's retired row landed on main and before the process
    /// releases its claim: the branch is gone; only the acknowledgement is lost.
    pub static BRANCH_DELETE_POST_RETIRED_ROW = ("branch_delete.post_retired_row", BranchDelete, [Fail]);
}

/// Refuse a delete that names the head it may drop when the branch has another, before
/// any effect.
fn refuse_moved_head(branch: &str, expected: Option<&str>, actual: Option<&str>) -> Result<()> {
    match expected {
        Some(expected) if actual != Some(expected) => Err(OmniError::PreconditionFailed {
            branch: branch.to_string(),
            expected: expected.to_string(),
            actual: actual.map(str::to_string),
        }
        .before_effect()),
        _ => Ok(()),
    }
}

/// Where a create takes its fork point. `MainAtAttempt` is the version of main each
/// attempt loads, so the row forks from the version it lands beside. `Fixed` is a
/// version of the source, whose schema contract main's must still be.
enum ForkPoint {
    MainAtAttempt,
    Fixed {
        version: u64,
        contract: Option<SchemaContractHead>,
        snapshot: cleanup_release::ReleaseSnapshot,
    },
}

/// What one create fixed before its first attempt, from which every attempt builds its
/// row.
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
    /// The row over what `attempt` loaded (ADR "Branch existence in the catalog"
    /// §Create): this create's own row when an earlier put of it landed, else every
    /// check of the create over the loaded rows.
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

fn unix_seconds() -> Result<u64> {
    Ok(u64::try_from(omnigraph_core::metadata::now_micros()? / 1_000_000).unwrap_or_default())
}

impl ManifestCoordinator {
    /// An operation-local copy of this exact view. The caller still checks its
    /// authority after it takes the operation's gates.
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
            selection: self.selection.clone(),
            main_publisher: self.shared_main_publisher(),
            head: Arc::clone(&self.head),
            buffer: Arc::clone(&self.buffer),
            registry: Arc::clone(&self.registry),
            history: self.history.clone(),
            probe_flights: Arc::clone(&self.probe_flights),
        }
    }

    /// The main-publisher cell, filled first on a branch-bound coordinator, so that a
    /// capture shares the publisher and the image its row commits leave behind.
    fn shared_main_publisher(&self) -> std::sync::OnceLock<Arc<dyn ManifestBatchPublisher>> {
        if self.active_branch.is_some() {
            self.main_publisher();
        }
        self.main_publisher.clone()
    }

    /// The select place (the catalog writer RFC, rule 1): the publisher of
    /// `active_branch` built from `selection`, the graph's one lookup, and
    /// handed to the publisher seam a harness build may decorate.
    fn default_batch_publisher(
        root_uri: &str,
        active_branch: Option<&str>,
        native: Option<&str>,
        control_session: Arc<lance::session::Session>,
        admission: Option<u64>,
        selection: &crate::reader_seam::Selection,
    ) -> Arc<dyn ManifestBatchPublisher> {
        let mut first = GraphNamespacePublisher::new_with_session(
            root_uri,
            active_branch,
            Arc::clone(&control_session),
        );
        first.admission = admission;
        first.captured_native = native.map(str::to_owned);
        #[cfg(any(test, feature = "dst"))]
        let publisher: Arc<dyn ManifestBatchPublisher> = match &selection.log {
            None => Arc::new(first),
            Some(store) => {
                let commit = graph_log::publisher::GraphLogCommit::new(
                    root_uri,
                    Arc::clone(&control_session),
                    active_branch.is_none(),
                    first.chain(),
                    Arc::clone(store),
                );
                Arc::new(first.with_commit_point(Arc::new(commit)))
            }
        };
        #[cfg(not(any(test, feature = "dst")))]
        let publisher: Arc<dyn ManifestBatchPublisher> = {
            let _ = selection;
            Arc::new(first)
        };
        publisher_seam::decorate(
            publisher,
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

    /// For a freshly opened coordinator, before any writer shares it. The publisher
    /// keeps the image the open read.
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
                    &self.selection,
                )
            });
        self.main_publisher = std::sync::OnceLock::new();
    }

    /// A coordinator of `active_branch` over one opened `__manifest` version,
    /// with the publisher `selection` builds and no settled commit read.
    fn from_opened(
        root_uri: &str,
        opened: OpenedManifest,
        active_branch: Option<String>,
        selection: crate::reader_seam::Selection,
    ) -> Self {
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
            &selection,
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
            selection,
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

    /// The two init halves in one call. Production calls them separately, so that the
    /// commit point is a boundary its caller sees (issue #495).
    #[cfg(any(test, feature = "test-util"))]
    pub async fn init(root_uri: &str, catalog: &Catalog) -> Result<Self> {
        let control_session = crate::lance_access::control_session();
        let attempt = GenesisManifestAttempt::mint(catalog.system_columns)?;
        let contract = SchemaContractRow::for_test_catalog(catalog)?;
        let dataset =
            Self::init_commit(root_uri, catalog, &contract, &control_session, &attempt).await?;
        Self::finish_init(root_uri, dataset).await
    }

    /// The half of manifest init that ends at the `__manifest` Create commit.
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
        self.selection
            .reader
            .schema_contract(
                &self.dataset,
                self.dataset.version().version,
                self.known_state.schema_contract.as_ref(),
            )
            .await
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
        crate::reader_seam::reader(&snapshot.root_uri, &snapshot.session)
            .schema_contract(
                &dataset,
                dataset.version().version,
                snapshot.schema_contract(),
            )
            .await
    }

    /// The stamp of the `__manifest` version a live snapshot captured, read from the
    /// snapshot's own manifest dataset. It describes the same version as the rest of
    /// the snapshot and costs no request when the snapshot carries the dataset.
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
        migrations::guard_stamp(&dataset).map(Some)
    }

    /// The `__manifest` at the exact native branch and version a live snapshot
    /// captured: the one it carries, or a fresh open. A named snapshot without native
    /// provenance fails rather than read another branch.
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
        let root = root_uri.trim_end_matches('/');
        crate::reader_seam::reader(root, &snapshot.session)
            .resolve_native(
                root,
                snapshot.native_branch(),
                snapshot.graph_manifest_version(),
                &snapshot.session,
            )
            .await
            .map(|resolved| resolved.dataset)
    }

    #[cfg(any(test, feature = "test-util"))]
    pub async fn read_schema_contract_at(
        root_uri: &str,
        branch: Option<&str>,
        version: u64,
    ) -> Result<SchemaContractRow> {
        let control_session = crate::lance_access::control_session();
        let root = root_uri.trim_end_matches('/');
        let reader = crate::reader_seam::reader(root, &control_session);
        let crate::reader_seam::Resolved { dataset, at } = reader
            .resolve(root, branch, version, &control_session)
            .await?;
        let rows = reader.rows_projected(&dataset, at).await?;
        let state = rows.state(at, dataset.manifest().branch.as_deref())?;
        reader
            .schema_contract(&dataset, at, state.schema_contract.as_ref())
            .await
    }

    pub fn validate_serving_format(&self) -> Result<()> {
        migrations::guard_stamp(&self.dataset).map(|_| ())
    }

    pub async fn prepare_open_with_contract(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<PreparedManifestOpen> {
        let root = root_uri.trim_end_matches('/');
        let dataset = layout::open_main_manifest_of_graph(root, control_session).await?;
        migrations::guard_stamp(&dataset)?;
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
                migrations::guard_stamp(&current)?;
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
        let selection = crate::reader_seam::select(root, &dataset.session());
        let reader = &selection.reader;
        let at = reader.opened_at(&dataset).await?;
        let (rows, contract, batch) = reader.rows_with_contract_and_batch(&dataset, at).await?;
        let known_state = rows.state(at, native_branch.as_deref())?;
        let opened = OpenedManifest {
            dataset,
            known_state,
            rows,
            branch_identifier,
            native_branch,
            main,
        };
        let coordinator = Self::from_opened(root, opened, branch.map(str::to_string), selection);
        if let Some(batch) = batch {
            coordinator
                .publisher
                .adopt_image(&coordinator.dataset, batch)
                .await;
        }
        Ok((coordinator, Vec::new(), Some(contract)))
    }

    /// Probe a manifest Create with an unknown acknowledgement, and accept only the
    /// exact genesis receipt of `attempt`. Every other result stays indeterminate to
    /// the caller: absence or ambiguity never authorizes cleanup.
    pub async fn open_exact_genesis(
        root_uri: &str,
        attempt: &GenesisManifestAttempt,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<Self> {
        let root = root_uri.trim_end_matches('/');
        let selection = crate::reader_seam::select(root, control_session);
        let opened =
            open_exact_genesis_manifest(root, attempt, control_session, selection.reader.as_ref())
                .await?;
        Ok(Self::from_opened(root, opened, None, selection))
    }

    /// The half of manifest init after the commit. See `init_post_commit_checks` for
    /// the caller contract.
    pub async fn finish_init(root_uri: &str, dataset: Dataset) -> Result<Self> {
        let root = root_uri.trim_end_matches('/');
        let opened = load_initial_manifest_state(dataset).await?;
        let selection = crate::reader_seam::select(root, &opened.dataset.session());
        Ok(Self::from_opened(root, opened, None, selection))
    }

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
        let selection = crate::reader_seam::select(root, control_session);
        let opened = Box::pin(open_manifest_graph(
            root,
            None,
            control_session,
            selection.reader.as_ref(),
        ))
        .await?;
        Ok(Self::from_opened(root, opened, None, selection))
    }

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
        let selection = crate::reader_seam::select(root, control_session);
        let opened = Box::pin(open_manifest_graph(
            root,
            Some(branch),
            control_session,
            selection.reader.as_ref(),
        ))
        .await?;
        Ok(Self::from_opened(
            root,
            opened,
            Some(branch.to_string()),
            selection,
        ))
    }

    #[cfg(any(test, feature = "test-util"))]
    pub async fn snapshot_at(
        root_uri: &str,
        branch: Option<&str>,
        version: u64,
    ) -> Result<Snapshot> {
        Self::snapshot_at_with_session(
            root_uri,
            branch,
            version,
            &crate::lance_access::control_session(),
        )
        .await
    }

    /// Read the rows of the exact version after checking its stamp.
    pub async fn snapshot_at_with_session(
        root_uri: &str,
        branch: Option<&str>,
        version: u64,
        session: &Arc<lance::session::Session>,
    ) -> Result<Snapshot> {
        let root = root_uri.trim_end_matches('/');
        let reader = crate::reader_seam::reader(root, session);
        let (dataset, state) =
            snapshot_state_at(root, branch, version, session, reader.as_ref()).await?;
        Ok(Self::version_snapshot(root, branch, dataset, state))
    }

    fn version_snapshot(
        root: &str,
        branch: Option<&str>,
        dataset: Dataset,
        state: ManifestState,
    ) -> Snapshot {
        let native = dataset.manifest().branch.clone();
        let mut snapshot = Self::snapshot_from_state(root, state, dataset.session());
        snapshot.native_branch = native;
        snapshot.manifest_dataset = Some(Arc::new(dataset));
        snapshot.graph_branch = branch
            .filter(|branch| *branch != "main")
            .map(str::to_string);
        snapshot
    }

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
        let selection = crate::reader_seam::select(root_uri, &dataset.session());
        let reader = selection.reader.clone();
        let number = reader.opened_at(&dataset).await?;
        #[cfg(any(test, feature = "dst"))]
        if selection.format() == catalog_format::CatalogFormat::Log {
            return Err(OmniError::manifest(format!(
                "cleanup of '{}' waits for the graph log's retention: the collector reads the \
                 chain's versions, and this process was told the log",
                root_uri.trim_end_matches('/'),
            )));
        }
        Ok(CollectorBranch {
            root_uri: root_uri.trim_end_matches('/').to_string(),
            branch: branch
                .filter(|branch| *branch != "main")
                .map(str::to_string),
            dataset,
            number,
            identifier,
            reader,
        })
    }

    /// The held state, with no storage I/O.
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
            selection: self.selection.clone(),
            flights: Arc::clone(&self.probe_flights),
        }
    }

    pub fn main_manifest(&self) -> &Dataset {
        self.main.as_ref().unwrap_or(&self.dataset)
    }

    /// The identifier of `branch`'s live row on the held main. `None` when no row is
    /// live.
    pub fn live_row_identifier(
        &self,
        branch: &str,
    ) -> Result<Option<lance::dataset::refs::BranchIdentifier>> {
        let main = self.main_manifest();
        Ok(BranchRows::decode(main.manifest())?
            .by_logical(branch)
            .map(|row| row.identifier.clone()))
    }

    /// This coordinator's own publisher: of its branch's chain, or of main when
    /// main-bound.
    pub fn publisher(&self) -> Arc<dyn ManifestBatchPublisher> {
        Arc::clone(&self.publisher)
    }

    /// The publisher this coordinator's control facts go through, the branch row and
    /// the retired row among them (ADR "Branch existence in the catalog" §Readers). Its
    /// epoch assertion reads the epochs this process holds.
    pub fn main_publisher(&self) -> Arc<dyn ManifestBatchPublisher> {
        match self.active_branch {
            None => Arc::clone(&self.publisher),
            Some(_) => Arc::clone(self.main_publisher.get_or_init(|| {
                self.publisher
                    .main_publisher(&self.root_uri, self.dataset.session())
            })),
        }
    }

    /// Whether this coordinator holds main's latest branch rows with no probe: its
    /// process holds main's writer epoch, which every branch row and retired row
    /// asserts, and the process's last publication there is installed.
    fn holds_current_main_rows(&self) -> bool {
        self.active_branch.is_none()
            && self
                .held_writer_version()
                .is_some_and(|landed| self.version() >= landed)
    }

    async fn latest_main(&self) -> Result<Dataset> {
        let main = self.main_manifest();
        let latest = latest_attached_version(main)
            .await
            .map_err(OmniError::storage)?;
        if latest == main.version().version {
            return Ok(main.clone());
        }
        branch_base::checkout(main, latest)
            .await
            .map_err(OmniError::storage)
    }

    fn adopt_main(&mut self, outcome: PublishOutcome) {
        match self.active_branch {
            None => {
                self.install_outcome(outcome, Vec::new());
            }
            Some(_) => self.main = Some(outcome.dataset),
        }
    }

    /// Install the latest version of the branch's `__manifest`: its rows and its schema
    /// contract, from one scan of that version, the scan an open takes. Every fallible
    /// read completes before a field is replaced, so a failure leaves the previous view
    /// coherent.
    ///
    /// The contract comes with the rows because the read that follows a refresh
    /// validates it, and would otherwise scan the same version again. An error in its
    /// content stays deferred to [`Self::read_schema_contract`], as on open.
    ///
    /// A branch recreated since the held version is a new lifetime, and so is a root
    /// replaced at the held version. Main's identifier and version number survive such
    /// a replacement, so the held view is kept only while the complete manifest image
    /// still matches. A replaced root also resets the history cache in place, for every
    /// handle and coordinator that shares it: no held commit or `__history` object
    /// describes the new root.
    pub async fn refresh(&mut self) -> Result<RefreshOutcome> {
        Box::pin(self.refresh_inner()).await
    }

    /// Whether `next` has the data files and the schema of `held`, whatever the
    /// fragment ids and version stamps. Then only its config map and version differ
    /// (ADR "Branch existence in the catalog" §Readers).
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

    /// The body of [`Self::refresh`], boxed there. A refresh is awaited deep inside the
    /// merge future, the engine's known stack-depth hazard, and the box keeps this
    /// layout out of every caller's generator frame.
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
        let reader = Arc::clone(&self.selection.reader);
        let at = reader.opened_at(&dataset).await?;
        if !recreated && at == self.version() {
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
            && at == dataset.version().version
            && Self::same_rows_image(self.dataset.manifest(), dataset.manifest())
        {
            let branch_rows = Arc::new(BranchRows::decode(dataset.manifest())?);
            fail(&READ_REFRESH_POST_STATE_PRE_LINEAGE)?;
            self.dataset = dataset;
            self.known_state.version = at;
            self.known_state.branch_rows = branch_rows;
            self.main = main;
            self.publisher.rekey_image(&self.dataset).await;
            return Ok(RefreshOutcome::MetadataOnly);
        }
        let (rows, _, batch) = reader.rows_with_contract_and_batch(&dataset, at).await?;
        let known_state = rows.state(at, native_branch.as_deref())?;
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
    /// coordinator held and `rows` does not are now in `__history`, and so is `merged`
    /// unless `rows` holds it. They enter the history cache, oldest first.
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

    /// The branch's effective head, which a fork that has not published inherited from
    /// its source.
    pub fn head(&self) -> &GraphLineageRow {
        &self.head.commit
    }

    pub fn head_record(&self) -> &HistoryRecord {
        &self.head
    }

    pub fn buffer(&self) -> &CommitBuffer {
        &self.buffer
    }

    pub fn held_commit(&self, graph_commit_id: &str) -> Option<&GraphLineageRow> {
        if self.head.commit.graph_commit_id == graph_commit_id {
            return Some(&self.head.commit);
        }
        self.buffer.get(graph_commit_id)
    }

    /// The held commit that `requested` names by its published id or by its intent
    /// nonce. Two held commits answering one request is a malformed manifest.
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

    /// With the `table` rows of the version that wrote the commit.
    pub fn held_record(&self, graph_commit_id: &str) -> Option<HistoryRecord> {
        if self.head.commit.graph_commit_id == graph_commit_id {
            return Some(self.head.as_ref().clone());
        }
        self.buffer
            .get(graph_commit_id)
            .map(|commit| self.buffer.record_of(commit, &self.head.tables))
    }

    /// The buffered commits, oldest first, and the head: what a merge of this branch
    /// appends to `__history`.
    pub fn branch_records(&self) -> BranchRecords {
        BranchRecords {
            buffer: self.buffer.as_ref().clone(),
            head: self.head.as_ref().clone(),
            merge_base: None,
            registry: self.registry.as_ref().clone(),
        }
    }

    pub fn registry(&self) -> &LineageRegistry {
        &self.registry
    }

    pub fn commit_graph(&self) -> CommitGraph {
        CommitGraph::from_head(
            &self.root_uri,
            self.dataset.session(),
            self.head.commit.clone(),
            self.buffer.commits(),
            self.history.clone(),
        )
        .with_registry(
            Arc::clone(&self.registry),
            &self.dataset,
            &self.selection.reader,
        )
    }

    pub fn history(&self) -> &HistoryCache {
        &self.history
    }

    /// Read settled commits through the cache of the handle that opened this
    /// coordinator.
    pub fn share_history(&mut self, history: HistoryCache) {
        self.history = history;
    }

    #[cfg(test)]
    pub async fn commit(&mut self, updates: &[DatasetUpdate]) -> Result<u64> {
        let changes = updates
            .iter()
            .cloned()
            .map(ManifestChange::Update)
            .collect::<Vec<_>>();
        self.commit_changes(&changes).await
    }

    /// A table whose pinned version is not the expected one fails with
    /// `ManifestConflictDetails::PublishedDatasetVersionMismatch`.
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

    /// Publish `changes` and the commit of `lineage` in one overwrite, so both land at
    /// one manifest version. Without `lineage` the head commit's record stays as it is
    /// while the `table` rows move, which no production writer does.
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

    /// The publisher checks `precondition` on every CAS attempt, against the state that
    /// attempt loaded.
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

    /// Claim this branch's writer epoch for this process, on the incarnation this
    /// coordinator captured. Returns the epoch held and whether this claim wrote a
    /// version.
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

    /// As [`ManifestBatchPublisher::held_writer_version`]. On `None` the caller probes
    /// for the head.
    #[doc(hidden)]
    pub fn held_writer_version(&self) -> Option<u64> {
        self.publisher
            .held_writer_version(self.native_branch.as_deref())
    }

    /// Returns the new head. `merged` is as for [`Self::install_head`].
    fn install_outcome(
        &mut self,
        outcome: PublishOutcome,
        merged: Vec<GraphLineageRow>,
    ) -> GraphLineageRow {
        let PublishOutcome {
            dataset,
            number: _,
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

    pub async fn read_head_at(
        root_uri: &str,
        branch: Option<&str>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<GraphLineageRow> {
        let dataset = open_manifest_dataset_with_session(root_uri, branch, control_session).await?;
        Ok({
            let reader = crate::reader_seam::reader(root_uri, &dataset.session());
            let at = reader.opened_at(&dataset).await?;
            reader.rows_projected(&dataset, at).await?
        }
        .head)
    }

    pub async fn read_held_at(
        root_uri: &str,
        branch: Option<&str>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<(GraphLineageRow, CommitBuffer)> {
        let (rows, ..) = Self::read_rows_at(root_uri, branch, control_session).await?;
        Ok((rows.head, rows.buffer))
    }

    /// The rows of the latest version of `branch`'s `__manifest`, beside the
    /// version they were read from and the reader that read them.
    pub(crate) async fn read_rows_at(
        root_uri: &str,
        branch: Option<&str>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<(
        ManifestRows,
        Dataset,
        Arc<dyn crate::reader_seam::ManifestRowsReader>,
    )> {
        let dataset = open_manifest_dataset_with_session(root_uri, branch, control_session).await?;
        let reader = crate::reader_seam::reader(root_uri, &dataset.session());
        let at = reader.opened_at(&dataset).await?;
        let rows = reader.rows_projected(&dataset, at).await?;
        Ok((rows, dataset, reader))
    }

    /// Find a commit that `__history` does not hold yet, in the head or the buffer of a
    /// live branch. It costs one open of `__manifest`, one listing of its branches and
    /// one scan per branch until the commit is found: the branch of this coordinator,
    /// then main, then the others, the one created last first. A live row whose tree is
    /// not written, the not-ready branch, holds no commit and is passed over.
    pub async fn record_in_live_branches(
        &self,
        graph_commit_id: &str,
    ) -> Result<Option<HistoryRecord>> {
        Ok(self
            .record_in_live_branches_with_buffer(graph_commit_id)
            .await?
            .map(|(record, _)| record))
    }

    /// Keep the first-parent buffer of the version that supplied the record.
    /// A reader proving ancestry can need commits not yet in `__history`.
    pub async fn record_in_live_branches_with_buffer(
        &self,
        graph_commit_id: &str,
    ) -> Result<Option<(HistoryRecord, CommitBuffer)>> {
        let session = self.dataset.session();
        let main = open_manifest_dataset_with_session(&self.root_uri, None, &session).await?;
        let lifetimes: Vec<(String, u64)> = BranchRows::decode(main.manifest())?
            .live()
            .map(|row| (row.native.clone(), row.created_at))
            .collect();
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
            let reader = &self.selection.reader;
            let at = reader.opened_at(&branch).await?;
            let rows = reader.rows_projected(&branch, at).await?;
            if let Some(record) = rows.record(graph_commit_id) {
                if let Some(block) = commit_block(graph_commit_id) {
                    self.history.remember_block_home(block, native);
                }
                return Ok(Some((record, rows.buffer)));
            }
        }
        Ok(None)
    }

    /// The record from the branch where a lookup through this coordinator's history
    /// cache last found a commit of the same history block. It costs one open and one
    /// scan, and is tried before `__history` and [`Self::record_in_live_branches`].
    ///
    /// `None` when no such branch is known, or when it no longer holds the commit; the
    /// hint is then dropped. A deleted branch keeps its hint until `cleanup` reclaims
    /// its tree and native ref. A stop-gap until a durable commit-to-branch address
    /// (#972) removes both the hint and the scan.
    pub async fn record_in_hinted_branch(
        &self,
        graph_commit_id: &str,
    ) -> Result<Option<HistoryRecord>> {
        Ok(self
            .record_in_hinted_branch_with_buffer(graph_commit_id)
            .await?
            .map(|(record, _)| record))
    }

    /// As [`Self::record_in_live_branches_with_buffer`] for a block-home hit.
    pub async fn record_in_hinted_branch_with_buffer(
        &self,
        graph_commit_id: &str,
    ) -> Result<Option<(HistoryRecord, CommitBuffer)>> {
        Box::pin(self.record_in_hinted_branch_inner(graph_commit_id)).await
    }

    /// Boxed for the reason [`Self::refresh_inner`] is. Here the callers are the commit
    /// lookups of the merge, snapshot and cluster futures, which already meet the
    /// compiler's query depth limit.
    async fn record_in_hinted_branch_inner(
        &self,
        graph_commit_id: &str,
    ) -> Result<Option<(HistoryRecord, CommitBuffer)>> {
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
            Some(native) => match branch_base::checkout(&main, (native.as_str(), None)).await {
                Ok(branch) => branch,
                // `cleanup` reclaimed the retired tree and its ref, which it does only
                // after the branch's commits reached `__history`.
                Err(lance::Error::RefNotFound { .. } | lance::Error::NotFound { .. }) => {
                    self.history.forget_block_home(block);
                    return Ok(None);
                }
                Err(error) => return Err(OmniError::storage(error)),
            },
        };
        let reader = &self.selection.reader;
        let at = reader.opened_at(&branch).await?;
        let rows = reader.rows_projected(&branch, at).await?;
        let record = rows.record(graph_commit_id);
        if record.is_none() {
            self.history.forget_block_home(block);
        }
        Ok(record.map(|record| (record, rows.buffer)))
    }

    /// Refuse `commit` unless the incarnation that wrote it is the live one of its
    /// branch. The tables a commit of a retired incarnation names are the collector's
    /// to reclaim, and a recreated branch reuses the name and the version numbers of
    /// the one it replaces.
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
        resolve_native_manifest_branch(&main, &branch)?;
        Err(OmniError::manifest(format!(
            "commit '{}' has no persisted native-branch incarnation witness: branch \
             '{branch}' was deleted and recreated after the commit was written",
            commit.graph_commit_id
        )))
    }

    /// A commit of main, or one with no recorded incarnation, counts as live.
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

    /// A native ref name carries its incarnation, so a retired one never names a
    /// recreated branch's history.
    pub async fn native_incarnation_is_live(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
        branch: &str,
        native: &str,
    ) -> Result<bool> {
        let main = open_manifest_dataset_with_session(root_uri, None, control_session).await?;
        match resolve_native_manifest_branch(&main, branch) {
            Ok(live) => Ok(live == native),
            Err(OmniError::BranchNotFound { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// The identifier of the live incarnation of `branch` now, unlike the captured
    /// [`Self::branch_identifier`]. A deleted branch is `BranchNotFound`.
    pub async fn live_branch_identifier(
        root_uri: &str,
        control_session: &Arc<lance::session::Session>,
        branch: &str,
    ) -> Result<lance::dataset::refs::BranchIdentifier> {
        let main = open_manifest_dataset_with_session(root_uri, None, control_session).await?;
        BranchRows::decode(main.manifest())?
            .by_logical(branch)
            .map(|row| row.identifier.clone())
            .ok_or_else(|| OmniError::BranchNotFound {
                branch: branch.to_string(),
            })
    }

    /// Open the exact manifest a commit of a retired incarnation names, through its
    /// live or retired native ref. A reclaimed manifest or table pin is the loud gap
    /// that open reports. The caller has already established that a live branch retains
    /// the commit.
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

    /// The number this coordinator's head stands at: the `__manifest` version
    /// on the chain, the position under the log.
    pub fn version(&self) -> u64 {
        self.known_state.version
    }

    #[cfg(test)]
    pub async fn probe_latest_version(&self) -> Result<u64> {
        self.dataset
            .latest_version_id()
            .await
            .map_err(OmniError::storage)
    }

    /// The captured identifier, not the live ref's: reading the ref again could pair
    /// the held state with the identifier of a branch that replaced it.
    pub async fn branch_identifier(&self) -> Result<lance::dataset::refs::BranchIdentifier> {
        Ok(self.branch_identifier.clone())
    }

    pub fn native_branch(&self) -> Option<&str> {
        self.native_branch.as_deref()
    }

    /// The active branch's head in the held manifest version, which is write authority.
    /// A head from `CommitGraph` could be stale beside the table snapshot, because a
    /// read can refresh the manifest alone.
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

    pub async fn probe_latest_incarnation(&self) -> Result<ManifestIncarnation> {
        probe_latest_incarnation_shared(
            &self.probe_flights,
            Arc::clone(&self.selection.reader),
            &self.dataset,
            self.active_branch.as_deref(),
            self.main.as_ref(),
        )
        .await
    }

    /// Create the logical branch `name` as a fresh native incarnation, `{name}.{ulid}`.
    ///
    /// The binding is the captured storage destination of the handle
    /// creating the branch, if any; the native create reaches only that destination.
    #[doc(hidden)]
    pub async fn create_branch(
        &mut self,
        name: &str,
        binding: Option<&crate::storage::CapturedStorageBinding>,
    ) -> Result<()> {
        crate::branch_names::ensure_new_branch_name(name).map_err(OmniError::before_effect)?;
        let version = self.version();
        let source = self.dataset.clone();
        let fork = match self.active_branch {
            None => ForkPoint::MainAtAttempt,
            Some(_) => ForkPoint::Fixed {
                version,
                contract: self.known_state.schema_contract.clone(),
                snapshot: cleanup_release::ReleaseSnapshot::from_lineage(self.head())?,
            },
        };
        self.create_branch_by_row(source, version, fork, name, binding)
            .await
    }

    /// Create the logical branch `name` as it would be had it been created while
    /// `graph_commit_id` was this branch's head. `version` is the version whose publish
    /// made it the head, and its clone gives the new branch that commit's table pins,
    /// lineage and schema contract. Every refusal here precedes any effect. `binding`
    /// is as for [`Self::create_branch`].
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
            self.selection
                .reader
                .resolve_from(&self.dataset, version, version)
                .await
                .map_err(OmniError::before_effect)?
                .dataset
        };
        let rows = self
            .selection
            .reader
            .rows_projected(&dataset, version)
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
        let fork = ForkPoint::Fixed {
            version,
            contract: rows.schema_contract_head.clone(),
            snapshot: cleanup_release::ReleaseSnapshot::from_lineage(&rows.head)?,
        };
        self.create_branch_by_row(dataset, version, fork, name, binding)
            .await
    }

    /// ADR "Branch existence in the catalog" §Create: the row on main, with every check
    /// run per attempt; the tree, a shallow clone of `source` (read at the number
    /// `source_at`) at its anchor version; then one probe of main.
    async fn create_branch_by_row(
        &mut self,
        source: Dataset,
        source_at: u64,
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
            None if source_at != row.parent_version => {
                self.selection
                    .reader
                    .resolve_from(self.main_manifest(), row.parent_version, row.parent_version)
                    .await?
                    .dataset
            }
            _ => source,
        };
        let fork_version = source.version().version;
        #[cfg(any(test, feature = "dst"))]
        {
            let (reader, fork_point, at) = (&self.selection.reader, &source, row.parent_version);
            let fork_rows: publisher::ForkRows<'_> = Box::new(move || {
                Box::pin(async move { Ok(reader.rows_with_contract(fork_point, at).await?.0) })
            });
            self.publisher
                .branch_started(&source, &native, at, fork_rows)
                .await?;
        }
        crate::branch_control::install_branch_ref(
            &source,
            &native,
            fork_version,
            &row.identifier,
            row.created_at,
        )
        .await
        .map_err(OmniError::storage)?;
        fail(&BRANCH_CREATE_POST_REF)?;
        // The new branch is read through a later open, which finds its files.
        crate::lance_clone::create_branch_tree(&source, &native, fork_version, binding)
            .await
            .map_err(OmniError::storage)?;
        fail(&BRANCH_CREATE_POST_TREE)?;
        self.refuse_if_row_retired(&native, name).await
    }

    /// Refuse when a delete overtook the row. The tree is left to
    /// the collector.
    async fn refuse_if_row_retired(&mut self, native: &str, name: &str) -> Result<()> {
        let main = self.main_manifest();
        let latest = latest_attached_version(main)
            .await
            .map_err(OmniError::storage)?;
        if latest == main.version().version {
            return Ok(());
        }
        let moved = branch_base::checkout(main, latest)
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

    /// Settle the commits this branch wrote before retiring its row.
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
        self.delete_branch_by_row(name, None, None, None)
            .await
            .map_err(OmniError::without_pre_effect_evidence)
    }

    /// Delete only the captured live incarnation and, if specified, its captured head.
    /// Use a held publisher for the tombstone when available.
    #[doc(hidden)]
    pub async fn delete_branch_through(
        &mut self,
        name: &str,
        expected_identifier: &lance::dataset::refs::BranchIdentifier,
        expected_head: Option<&str>,
        chain: Option<Arc<dyn ManifestBatchPublisher>>,
    ) -> Result<()> {
        self.delete_branch_by_row(name, Some(expected_identifier), expected_head, chain)
            .await
    }

    /// ADR "Branch existence in the catalog" §Delete: main's epoch checked up front,
    /// the tombstone on the chain unless the row has no tree, the history settled, the
    /// retired row on main, the claim released.
    async fn delete_branch_by_row(
        &mut self,
        name: &str,
        expected_identifier: Option<&lance::dataset::refs::BranchIdentifier>,
        expected_head: Option<&str>,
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
        if !ready {
            refuse_moved_head(name, expected_head, None)?;
        }
        fail(&BRANCH_DELETE_PRE_TOMBSTONE).map_err(OmniError::before_effect)?;
        self.publisher.withdraw_held_version(name, &row.native);
        let ended = if ready {
            let tombstone = TombstoneRow {
                attempt_id: attempt_id.clone(),
                deleted_at: unix_seconds().map_err(OmniError::before_effect)?,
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
                    &self.selection,
                ),
            };
            let ended = branch_publisher
                .publish_rows(&RowIntent::tombstone(
                    &row.native,
                    expected_head,
                    &tombstone,
                ))
                .await?;
            Some(ended)
        } else {
            None
        };
        let retirement = RowIntent::retired_row(&row.native, attempt_id);
        let published_tombstone = ended.as_ref().is_some_and(|ended| {
            ended
                .branch_rows
                .tombstone()
                .is_some_and(|landed| landed.attempt_id == retirement.attempt_id())
        });
        let retired = self
            .retire_branch(&row.native, &retirement, ended)
            .await
            .map_err(|error| {
                if published_tombstone {
                    error.after_earlier_publication()
                } else {
                    error
                }
            })?;
        self.publisher.release_writer_epoch(name, &row.native);
        self.adopt_main(retired);
        Ok(())
    }

    /// Every step of a delete that can fail once `ended`, the branch's tombstone, is
    /// durable, or at once for a row with no tree: the history settled, then
    /// `retirement` published on main.
    async fn retire_branch(
        &mut self,
        native: &str,
        retirement: &RowIntent,
        ended: Option<PublishOutcome>,
    ) -> Result<PublishOutcome> {
        if let Some(ended) = ended {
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
            if self.native_branch.as_deref() == Some(native) {
                self.install_outcome(ended, Vec::new());
            }
            self.settle_records(records, native)
                .await
                .map_err(OmniError::unpublished)?;
        }
        let retired = self.main_publisher().publish_rows(retirement).await?;
        fail(&BRANCH_DELETE_POST_RETIRED_ROW).map_err(OmniError::after_earlier_publication)?;
        Ok(retired)
    }

    /// Logical branch names, `main` first. A logical name with two live native
    /// incarnations fails loudly. A coordinator that holds main's current rows sends no
    /// request.
    pub async fn list_graph_branches(&self) -> Result<Vec<String>> {
        let main = if self.holds_current_main_rows() {
            self.main_manifest().clone()
        } else {
            self.latest_main().await?
        };
        let named = branch_detail::live_named_branches(&main)?;
        Ok(std::iter::once("main".to_string())
            .chain(named.into_iter().map(|branch| branch.name))
            .collect())
    }
}

#[cfg(test)]
#[path = "../../omnigraph-formats/tests/specimen/mod.rs"]
mod specimen;

#[cfg(test)]
mod tests;
