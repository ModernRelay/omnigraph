use std::fmt;
use std::sync::Arc;

use lance::Dataset;

use omnigraph_compiler::catalog::Catalog;

use crate::error::{OmniError, Result};
use crate::storage::{StorageAdapter, normalize_root_uri};

use super::commit_graph::{
    CommitGraph, FirstParentPage, GraphCommit, HistoryCache, Lineage,
    graph_commit_from_manifest_row,
};
#[cfg(any(test, feature = "failpoints"))]
use super::manifest::DatasetUpdate;
use super::manifest::{
    BranchRecords, CapturedManifestProbe, ClaimPublication, CommitBuffer, ExpectedTableVersions,
    GenesisManifestAttempt, GraphHeadExpectation, HistoryRecord, HistoryReleaseBytes,
    LineageIntent, ManifestChange, ManifestCoordinator, ManifestIncarnation, ManifestInitError,
    PublishPrecondition, RefreshOutcome, SchemaContractRow, UnattachedCommit, UnattachedIntent,
    UnattachedWriteBase, UnpublishedCommit, UnpublishedMergeInputs,
};
use super::omnigraph::normalize_branch_name;
use super::snapshot::Snapshot;
use crate::seams::{decide_seam, fail};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SnapshotId(String);

impl SnapshotId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn synthetic(branch: Option<&str>, version: u64, e_tag: Option<&str>) -> Self {
        let branch = branch.unwrap_or("main");
        match e_tag {
            Some(e_tag) => Self(format!("manifest:{}:v{}:etag:{}", branch, version, e_tag)),
            None => Self(format!("manifest:{}:v{}", branch, version)),
        }
    }
}

impl fmt::Display for SnapshotId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadTarget {
    Branch(String),
    Snapshot(SnapshotId),
}

impl ReadTarget {
    pub fn branch(name: impl Into<String>) -> Self {
        Self::Branch(name.into())
    }

    pub fn snapshot(id: impl Into<SnapshotId>) -> Self {
        Self::Snapshot(id.into())
    }
}

impl From<&str> for ReadTarget {
    fn from(value: &str) -> Self {
        Self::branch(value)
    }
}

impl From<String> for ReadTarget {
    fn from(value: String) -> Self {
        Self::Branch(value)
    }
}

impl From<SnapshotId> for ReadTarget {
    fn from(value: SnapshotId) -> Self {
        Self::Snapshot(value)
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedTarget {
    pub requested: ReadTarget,
    pub branch: Option<String>,
    pub snapshot_id: SnapshotId,
    /// Effective graph-lineage head of this exact snapshot. On a freshly
    /// forked named branch this is the inherited source commit even though the
    /// branch intentionally has no materialized `graph_head:<branch>` row yet.
    pub graph_commit_id: Option<String>,
    pub snapshot: Snapshot,
}

#[derive(Debug, Clone)]
pub(crate) struct PublishedSnapshot {
    pub graph_manifest_version: u64,
    pub _snapshot_id: SnapshotId,
    pub commit: GraphCommit,
}

pub(crate) struct GraphCoordinator {
    root_uri: String,
    storage: Arc<dyn StorageAdapter>,
    manifest: ManifestCoordinator,
    bound_branch: Option<String>,
}

/// An operation-local copy of the exact immutable view: table state and head
/// copied (O(tables)), history cache and Lance session shared; a publish or
/// refresh runs on the copy and installs it (`Omnigraph::install_coordinator`).
impl Clone for GraphCoordinator {
    fn clone(&self) -> Self {
        Self {
            root_uri: self.root_uri.clone(),
            storage: Arc::clone(&self.storage),
            manifest: self.manifest.capture(),
            bound_branch: self.bound_branch.clone(),
        }
    }
}

/// What a merge reads of one captured branch beside its write transaction: the
/// captured head's record, the buffer of the `__manifest` version that holds
/// it, and the commit graph that can load that exact head's lineage if needed.
pub(crate) struct CapturedLineage {
    head: HistoryRecord,
    buffer: CommitBuffer,
    /// The block registry of the captured version, hot rows and cold.
    registry: crate::db::manifest::LineageRegistry,
    pub graph: CommitGraph,
}

impl CapturedLineage {
    /// The records a merge of the captured branch appends to `__history`: its
    /// buffered commits after `merge_base`, oldest first, then its head, and
    /// the registry rows absent from the captured target.
    pub(crate) fn into_records(mut self, merge_base: &str, target: &Self) -> BranchRecords {
        self.registry.retain_missing(&target.registry);
        BranchRecords {
            buffer: self.buffer,
            head: self.head,
            merge_base: Some(merge_base.to_string()),
            registry: self.registry,
        }
    }
}

/// A graph commit with the snapshot of the graph as of it.
pub(crate) struct CommitState {
    pub commit: GraphCommit,
    pub snapshot: Snapshot,
    /// First parents held by another manifest version that supplied the
    /// record. Kept only for this read, never in the fingerprint cache.
    pub buffer: Option<CommitBuffer>,
}

decide_seam! {
    pub static GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT = ("graph_publish.after_manifest_commit", AnyWrite, [Fail]);
}

decide_seam! {
    pub static GRAPH_PUBLISH_BEFORE_COMMIT_APPEND = ("graph_publish.before_commit_append", AnyWrite, [Fail]);
}

impl GraphCoordinator {
    /// Commit half of coordinator init: ends at the `__manifest` Create
    /// commit (see `init_commit_phase` for the phase contract).
    pub(crate) async fn init_commit_with_session(
        root_uri: &str,
        catalog: &Catalog,
        contract: &SchemaContractRow,
        control_session: &Arc<lance::session::Session>,
        attempt: &GenesisManifestAttempt,
    ) -> std::result::Result<Dataset, ManifestInitError> {
        let root = normalize_root_uri(root_uri)?;
        // The genesis graph commit is folded into the manifest init write, so
        // `__manifest` is the single source of graph lineage from version one
        // (RFC-013).
        ManifestCoordinator::init_commit(&root, catalog, contract, control_session, attempt).await
    }

    /// Reopen an acknowledgement-unknown manifest Create and construct a
    /// coordinator only when the exact attempt-local genesis receipt is
    /// present.  The caller still owns schema-IR validation before it can
    /// return a graph handle.
    pub(crate) async fn open_exact_genesis_with_storage(
        root_uri: &str,
        attempt: &GenesisManifestAttempt,
        storage: Arc<dyn StorageAdapter>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<Self> {
        let root = normalize_root_uri(root_uri)?;
        let manifest =
            ManifestCoordinator::open_exact_genesis(&root, attempt, control_session).await?;
        Ok(Self {
            root_uri: root,
            storage,
            manifest,
            bound_branch: None,
        })
    }

    /// Post-commit half of coordinator init: builds the coordinator's view of
    /// the completed graph; see `init_post_commit_checks` for the caller
    /// contract.
    pub(crate) async fn finish_init_with_storage(
        root_uri: &str,
        dataset: Dataset,
        storage: Arc<dyn StorageAdapter>,
    ) -> Result<Self> {
        let root = normalize_root_uri(root_uri)?;
        let manifest = ManifestCoordinator::finish_init(&root, dataset).await?;
        Ok(Self {
            root_uri: root,
            storage,
            manifest,
            bound_branch: None,
        })
    }

    #[cfg(test)]
    pub async fn open(root_uri: &str, storage: Arc<dyn StorageAdapter>) -> Result<Self> {
        let control_session = crate::lance_access::control_session();
        Self::open_with_session(root_uri, storage, &control_session).await
    }

    pub(crate) async fn open_with_session(
        root_uri: &str,
        storage: Arc<dyn StorageAdapter>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<Self> {
        let root = normalize_root_uri(root_uri)?;
        let (manifest, _lineage_rows, _contract) =
            ManifestCoordinator::open_with_lineage_and_contract(&root, None, control_session)
                .await?;
        Ok(Self {
            root_uri: root,
            storage,
            manifest,
            bound_branch: None,
        })
    }

    #[cfg(test)]
    pub async fn open_branch(
        root_uri: &str,
        branch: &str,
        storage: Arc<dyn StorageAdapter>,
    ) -> Result<Self> {
        let control_session = crate::lance_access::control_session();
        Self::open_branch_with_session(root_uri, branch, storage, &control_session).await
    }

    pub(crate) async fn open_with_contract(
        root_uri: &str,
        storage: Arc<dyn StorageAdapter>,
        prepared: crate::db::manifest::PreparedManifestOpen,
    ) -> Result<(Self, SchemaContractRow)> {
        let root = normalize_root_uri(root_uri)?;
        let (manifest, _lineage_rows, contract) =
            ManifestCoordinator::open_prepared_with_lineage_and_contract(&root, prepared).await?;
        let mut coordinator = Self {
            root_uri: root,
            storage,
            manifest,
            bound_branch: None,
        };
        let contract = coordinator.refresh_contract_capture(contract).await?;
        Ok((coordinator, contract))
    }

    async fn refresh_contract_capture(
        &mut self,
        contract: Result<SchemaContractRow>,
    ) -> Result<SchemaContractRow> {
        let captured = self.snapshot();
        self.refresh().await?;
        self.manifest.validate_serving_format()?;
        if self.snapshot().same_manifest_image(&captured) {
            contract
        } else {
            self.read_schema_contract().await
        }
    }

    pub(crate) async fn open_branch_with_session(
        root_uri: &str,
        branch: &str,
        storage: Arc<dyn StorageAdapter>,
        control_session: &Arc<lance::session::Session>,
    ) -> Result<Self> {
        let branch = normalize_branch_name(branch)?;
        let Some(branch_name) = branch else {
            return Self::open_with_session(root_uri, storage, control_session).await;
        };

        let root = normalize_root_uri(root_uri)?;
        let (manifest, _lineage_rows, _contract) =
            ManifestCoordinator::open_with_lineage_and_contract(
                &root,
                Some(&branch_name),
                control_session,
            )
            .await?;

        Ok(Self {
            root_uri: root,
            storage,
            manifest,
            bound_branch: Some(branch_name),
        })
    }

    /// The coordinator of `branch` (`None` = main), opened from its
    /// `__manifest` and reading settled commits through this coordinator's
    /// history cache.
    async fn open_sibling(&self, branch: Option<&str>) -> Result<Self> {
        let session = self.manifest.control_session();
        let storage = Arc::clone(&self.storage);
        let sibling = match branch {
            Some(branch) => {
                Self::open_branch_with_session(self.root_uri(), branch, storage, &session).await?
            }
            None => Self::open_with_session(self.root_uri(), storage, &session).await?,
        };
        Ok(sibling
            .with_writer_admission(self.writer_admission())
            .sharing_history(self.history().clone()))
    }

    pub(crate) fn writer_admission(&self) -> Option<u64> {
        self.manifest.writer_admission()
    }

    pub(crate) fn with_writer_admission(mut self, generation: Option<u64>) -> Self {
        if let Some(generation) = generation {
            self.manifest.bind_writer_admission(generation);
        }
        self
    }

    /// This coordinator reading settled commits through `history`.
    pub(crate) fn sharing_history(mut self, history: HistoryCache) -> Self {
        self.manifest.share_history(history);
        self
    }

    pub(crate) fn history(&self) -> &HistoryCache {
        self.manifest.history()
    }

    /// An operation-local source for native branch controls. Current table
    /// state and the head are copied; the history cache and the Lance session
    /// are shared. Callers must first probe the complete manifest incarnation.
    pub(crate) fn capture_for_branch_control(&self) -> Self {
        self.clone()
    }

    pub fn root_uri(&self) -> &str {
        &self.root_uri
    }

    pub fn version(&self) -> u64 {
        self.manifest.version()
    }

    pub(crate) fn manifest_incarnation(&self) -> ManifestIncarnation {
        self.manifest.incarnation()
    }

    pub(crate) fn captured_manifest_probe(&self) -> CapturedManifestProbe {
        self.manifest.captured_probe()
    }

    /// Lance-native identity captured with this coordinator's active
    /// `__manifest` state. Stable across commits; changes when a named branch
    /// is deleted and recreated.
    pub(crate) async fn branch_identifier(&self) -> Result<lance::dataset::refs::BranchIdentifier> {
        self.manifest.branch_identifier().await
    }

    /// The identifier of `branch`'s live row on the main this coordinator
    /// holds, at or above the branch-row stamp; `None` when no row is live.
    pub(crate) fn live_row_identifier(
        &self,
        branch: &str,
    ) -> Result<Option<lance::dataset::refs::BranchIdentifier>> {
        self.manifest.live_row_identifier(branch)
    }

    /// The exact head of the active branch: the head commit when this branch
    /// incarnation wrote it, `None` on a fork that has not published. From the
    /// same `__manifest` version as [`Self::snapshot`].
    pub(crate) fn exact_graph_head(&self) -> Option<String> {
        self.manifest.exact_graph_head()
    }

    /// The head commit of the `__manifest` version this coordinator holds,
    /// which a fork that has not published inherited from its source.
    pub(crate) fn head_commit(&self) -> GraphCommit {
        graph_commit_from_manifest_row(self.manifest.head().clone())
    }

    /// The id of [`Self::head_commit`].
    pub(crate) async fn effective_graph_head(&self) -> Result<Option<String>> {
        Ok(Some(self.manifest.head().graph_commit_id.clone()))
    }

    pub fn snapshot(&self) -> Snapshot {
        Snapshot::wrap(self.manifest.snapshot())
    }

    /// Read the contract of the same pinned manifest image as [`Self::snapshot`],
    /// using captured content when available and a filtered scan otherwise.
    pub(crate) async fn read_schema_contract(&self) -> Result<SchemaContractRow> {
        self.manifest.read_schema_contract().await
    }

    pub fn current_branch(&self) -> Option<&str> {
        self.bound_branch.as_deref()
    }

    /// Install the latest version of the branch's `__manifest`: the table
    /// state and the head, from one read of that version.
    pub async fn refresh(&mut self) -> Result<RefreshOutcome> {
        self.manifest.refresh().await
    }

    /// Whether the main this coordinator holds keeps the branch set in its
    /// rows (at or above the branch-row stamp).
    pub(crate) fn has_branch_rows(&self) -> bool {
        omnigraph_catalog::has_branch_rows(self.manifest.main_manifest())
    }

    pub(crate) async fn probe_latest_incarnation(&self) -> Result<ManifestIncarnation> {
        crate::instrumentation::record_probe();
        self.manifest.probe_latest_incarnation().await
    }

    /// Whether the head this coordinator holds is the branch's latest: no
    /// request while this process holds the branch, whose head no other
    /// process can move, and the probe otherwise.
    pub(crate) async fn head_is_current(&self) -> Result<bool> {
        if let Some(landed) = self.manifest.held_writer_version() {
            return Ok(self.manifest.version() >= landed);
        }
        let held = self.manifest_incarnation();
        Ok(self.probe_latest_incarnation().await?.matches(&held))
    }

    /// The version of this process's last publication on this branch while
    /// it holds the branch with that publication on record, so
    /// [`Self::head_is_current`] answers without a probe.
    pub(crate) fn held_head(&self) -> Option<u64> {
        self.manifest.held_writer_version()
    }

    /// The lineage of the head this coordinator holds. Every operation that
    /// asks for history reads it here; the read of `__history` behind it is
    /// skipped while the history cache holds the head's parents.
    async fn lineage(&self) -> Result<Lineage> {
        self.manifest.commit_graph().lineage().await
    }

    /// The head this coordinator holds, as a merge captures it.
    pub(crate) async fn captured_lineage(&self) -> Result<CapturedLineage> {
        let graph = self.manifest.commit_graph();
        Ok(CapturedLineage {
            head: self.manifest.head_record().clone(),
            buffer: self.manifest.buffer().clone(),
            registry: graph.registry().await?,
            graph,
        })
    }

    /// The commits of the branch, oldest first.
    pub(crate) async fn load_commits(&self) -> Result<Vec<GraphCommit>> {
        self.manifest.commit_graph().load_commits().await
    }

    /// The head this coordinator holds and up to `limit` commits of the
    /// first-parent chain from `start` (that head when `None`), newest first;
    /// `None` when no commit `start` names is found.
    pub(crate) async fn first_parent_page(
        &self,
        start: Option<&str>,
        limit: usize,
    ) -> Result<(GraphCommit, Option<FirstParentPage>)> {
        let graph = self.manifest.commit_graph();
        let head = graph.head().clone();
        let start = start.unwrap_or(&head.graph_commit_id);
        let page = graph.first_parent_page(start, limit).await?;
        Ok((head, page))
    }

    /// The first commit of the first-parent chain from the head this
    /// coordinator holds whose generation is below `generation`; `None` when
    /// the chain ends first. Generation falls along the chain, so this walks
    /// every commit above it, a page of [`FIRST_PARENT_WALK_COMMITS`] at a
    /// time.
    pub(crate) async fn first_parent_below(&self, generation: u64) -> Result<Option<GraphCommit>> {
        let graph = self.manifest.commit_graph();
        let mut start = graph.head().graph_commit_id.clone();
        loop {
            // Each start is the head this coordinator holds or the first
            // parent of a commit just read: a miss is a gap in the lineage.
            let page = graph
                .first_parent_page(&start, FIRST_PARENT_WALK_COMMITS)
                .await?
                .ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "graph commit '{start}' is on this branch's first-parent chain and neither \
                         its `__manifest` nor `__history` holds it"
                    ))
                })?;
            if let Some(below) = page
                .commits
                .into_iter()
                .find(|commit| commit.generation < generation)
            {
                return Ok(Some(below));
            }
            match page.next {
                Some(next) => start = next,
                None => return Ok(None),
            }
        }
    }

    /// Whether the head or a commit the buffer holds is `commit_id`: those
    /// commits are the first-parent run that ends at the head.
    pub(crate) fn holds_commit(&self, commit_id: &str) -> bool {
        self.manifest.held_commit(commit_id).is_some()
    }

    /// Prove a bounded interval ending at the admitted commit. Use the
    /// buffer that supplied it, or the captured coordinator's for a held
    /// or settled commit. A merge can archive the source while its common
    /// base remains buffered on the target. Exact parent IDs connect them.
    pub(crate) async fn descends_in_interval(
        &self,
        commit: &GraphCommit,
        buffer: Option<&CommitBuffer>,
        ancestor: &str,
        generation: u64,
        max_distance: u64,
    ) -> Result<bool> {
        let distance = commit.generation.saturating_sub(generation);
        if !commit.published || distance == 0 || distance > max_distance {
            return Ok(false);
        }
        let parents = buffer.unwrap_or_else(|| self.manifest.buffer()).commits();
        let start = parents.partition_point(|row| row.generation < generation);
        let end = parents.partition_point(|row| row.generation < commit.generation);
        CommitGraph::from_commit(
            self.root_uri(),
            self.manifest.control_session(),
            commit.clone(),
            &parents[start..end],
            self.history().clone(),
        )
        .descends_linearly_from(
            &commit.graph_commit_id,
            ancestor,
            Some(generation),
            // Include the base itself, never a full page below it.
            distance as usize + 1,
        )
        .await
    }

    /// Whether `descendant`, a commit of this coordinator's branch, descends
    /// from `commit_id` through first parents with no merge commit after it:
    /// the head and the buffered commits answer with no read,
    /// [`descends_linearly_from_in`] walks the chain below them.
    pub(crate) async fn descends_linearly_from(
        &self,
        descendant: &str,
        commit_id: &str,
        generation: u64,
    ) -> Result<bool> {
        descends_linearly_from_in(
            &self.manifest.commit_graph(),
            descendant,
            commit_id,
            Some(generation),
        )
        .await
    }

    pub async fn branch_list(&self) -> Result<Vec<String>> {
        self.manifest.list_graph_branches().await
    }

    pub(crate) async fn all_branches(&self) -> Result<Vec<String>> {
        self.manifest.list_graph_branches().await
    }

    /// The native Lance ref this coordinator's branch resolved to; `None` on
    /// main. Every table fork of the branch carries exactly this name.
    pub(crate) fn native_branch(&self) -> Option<&str> {
        self.manifest.native_branch()
    }

    /// Create `name` from the `__manifest` version this coordinator holds and
    /// return the commit the new branch starts at: that version's head.
    pub(crate) async fn branch_create(&mut self, name: &str) -> Result<String> {
        let branch = normalize_branch_name(name)?
            .ok_or_else(|| OmniError::manifest("cannot create branch 'main'".to_string()))?;

        // Manifest BranchContents is the single branch authority. Lance creates
        // it in two physical phases (shallow clone, then BranchContents); the
        // manifest coordinator classifies/reclaims a clone-only zombie before
        // a bounded retry. No graph-lineage branch is created or rolled back.
        self.manifest
            .create_branch(&branch, self.storage.binding().as_ref())
            .await?;
        Ok(self.manifest.head().graph_commit_id.clone())
    }

    /// Create `name` at the published commit `record` names, which this
    /// coordinator's branch incarnation wrote: the new branch's first
    /// `__manifest` version is a clone of the version that published it.
    pub(crate) async fn branch_create_at(
        &mut self,
        name: &str,
        record: &HistoryRecord,
    ) -> Result<()> {
        let branch = normalize_branch_name(name)?
            .ok_or_else(|| OmniError::manifest("cannot create branch 'main'".to_string()))?;
        self.manifest
            .create_branch_at(
                &branch,
                record.commit.graph_manifest_version,
                &record.commit.graph_commit_id,
                self.storage.binding().as_ref(),
            )
            .await
    }

    /// Delete the branch represented by an operation-local post-gate capture.
    ///
    /// The disposable coordinator may be bound to `name`. Its captured BranchIdentifier fences
    /// delete/recreate ABA; the caller discards this coordinator after the
    /// native authority change.
    pub(crate) async fn branch_delete_captured(
        &mut self,
        name: &str,
        expected_identifier: &lance::dataset::refs::BranchIdentifier,
        expected_head: Option<&str>,
    ) -> Result<()> {
        let branch = normalize_branch_name(name)?
            .ok_or_else(|| OmniError::manifest("cannot delete branch 'main'".to_string()))?;
        self.manifest
            .delete_branch_with_expected(&branch, expected_identifier, expected_head)
            .await
    }

    /// [`Self::branch_delete_captured`] on main's coordinator at or above the
    /// branch-row stamp, `held` a coordinator this process holds on the
    /// branch, whose publisher's acknowledged image the tombstone loads from
    /// (RFC "Branch existence in the catalog" §Delete).
    pub(crate) async fn branch_delete_through_rows(
        &mut self,
        name: &str,
        expected_identifier: &lance::dataset::refs::BranchIdentifier,
        expected_head: Option<&str>,
        held: Option<&GraphCoordinator>,
    ) -> Result<()> {
        let branch = normalize_branch_name(name)?
            .ok_or_else(|| OmniError::manifest("cannot delete branch 'main'".to_string()))?;
        let chain = held.map(|held| held.manifest.publisher());
        self.manifest
            .delete_branch_through(&branch, expected_identifier, expected_head, chain)
            .await
    }

    pub async fn snapshot_at_graph_manifest_version(
        &self,
        graph_manifest_version: u64,
    ) -> Result<Snapshot> {
        ManifestCoordinator::snapshot_at_in_with_session(
            self.root_uri(),
            self.current_branch(),
            graph_manifest_version,
            self.history(),
            &self.manifest.control_session(),
        )
        .await
        .map(Snapshot::wrap)
    }

    pub async fn resolve_snapshot_id(&self, branch: &str) -> Result<SnapshotId> {
        let normalized = normalize_branch_name(branch)?;
        let opened;
        let coordinator =
            if normalized.as_deref() == self.current_branch() && self.head_is_current().await? {
                self
            } else {
                opened = self.open_sibling(normalized.as_deref()).await?;
                &opened
            };

        Ok(coordinator
            .effective_graph_head()
            .await?
            .map(SnapshotId::new)
            .unwrap_or_else(|| {
                SnapshotId::synthetic(
                    coordinator.current_branch(),
                    coordinator.version(),
                    coordinator.manifest_incarnation().e_tag.as_deref(),
                )
            }))
    }

    pub async fn resolve_target(&self, target: &ReadTarget) -> Result<ResolvedTarget> {
        match target {
            ReadTarget::Branch(branch) => {
                let normalized = normalize_branch_name(branch)?;
                let other = self.open_sibling(normalized.as_deref()).await?;
                let graph_commit_id = other.effective_graph_head().await?;
                let snapshot_id = graph_commit_id
                    .as_deref()
                    .map(SnapshotId::new)
                    .unwrap_or_else(|| {
                        SnapshotId::synthetic(
                            other.current_branch(),
                            other.version(),
                            other.manifest_incarnation().e_tag.as_deref(),
                        )
                    });
                Ok(ResolvedTarget {
                    requested: target.clone(),
                    branch: other.bound_branch.clone(),
                    snapshot_id,
                    graph_commit_id,
                    snapshot: other.snapshot(),
                })
            }
            ReadTarget::Snapshot(snapshot_id) => {
                let CommitState {
                    commit, snapshot, ..
                } = self.commit_state(snapshot_id).await?;
                Ok(ResolvedTarget {
                    requested: target.clone(),
                    branch: commit.graph_branch.clone(),
                    snapshot_id: snapshot_id.clone(),
                    graph_commit_id: Some(commit.graph_commit_id),
                    snapshot,
                })
            }
        }
    }

    /// The state of a settled commit, from the `table` rows of its record,
    /// admitted by [`admit_commit`] against every live branch.
    async fn settled_commit_state(
        &self,
        control_session: &Arc<lance::session::Session>,
        record: HistoryRecord,
        buffer: Option<CommitBuffer>,
        snapshot_id: &SnapshotId,
    ) -> Result<CommitState> {
        let root_uri = self.root_uri();
        let retired = Box::pin(admit_commit(
            root_uri,
            control_session,
            &record.commit,
            Retention::LiveBranches(self),
            snapshot_id.as_str(),
        ))
        .await?;
        let mut snapshot = Snapshot::wrap(record.snapshot(root_uri, control_session)?);
        if retired {
            snapshot = snapshot.retired_incarnation();
        }
        Ok(CommitState {
            commit: graph_commit_from_manifest_row(record.commit),
            snapshot,
            buffer,
        })
    }

    /// Whether the history of a live branch (main first) reaches `commit_id`
    /// through parents and merged parents. Read only when a commit's writing
    /// incarnation is gone, so the live-branch read pays nothing for it.
    async fn retained_by_live_branch(&self, commit_id: &str) -> Result<bool> {
        let mut branches = vec![None];
        branches.extend(self.all_branches().await?.into_iter().map(Some));
        for branch in branches {
            let other = self.open_sibling(branch.as_deref()).await?;
            let lineage = other.lineage().await?;
            let mut seen = std::collections::HashSet::new();
            let mut pending = vec![lineage.head().graph_commit_id.clone()];
            while let Some(id) = pending.pop() {
                if id == commit_id {
                    return Ok(true);
                }
                if !seen.insert(id.clone()) {
                    continue;
                }
                if let Some(commit) = lineage.get_commit(&id) {
                    pending.extend(commit.parent_commit_id.clone());
                    pending.extend(commit.merged_parent_commit_id.clone());
                }
            }
        }
        Ok(false)
    }

    /// The commit `snapshot_id` names and the graph as of it, from its record:
    /// held by this coordinator, else on the branch a lookup last found its
    /// block on, else in `__history`, else in a live branch. A retired
    /// writer incarnation is read only through [`admit_commit`].
    pub(crate) async fn commit_state(&self, snapshot_id: &SnapshotId) -> Result<CommitState> {
        let session = self.manifest.control_session();
        let id = snapshot_id.as_str();
        if self.exact_graph_head().as_deref() == Some(id) {
            // The captured head is retention only while this branch is still
            // that incarnation; a retired writer goes through the one door.
            let retired = Box::pin(admit_commit(
                self.root_uri(),
                &session,
                self.manifest.head(),
                Retention::LiveBranches(self),
                id,
            ))
            .await?;
            let mut snapshot = self.snapshot();
            if retired {
                snapshot = snapshot.retired_incarnation();
            }
            return Ok(CommitState {
                commit: self.head_commit(),
                buffer: None,
                snapshot,
            });
        }
        let located = match self.manifest.held_record(id) {
            Some(record) => Some((record, None)),
            // The order of `record_held_elsewhere`, written out: awaiting
            // that method here (or `published_record`), even boxed or behind
            // a trait object, overflows the compiler's query depth limit in
            // the cluster crate's `bootstrap_serving` from a clean build.
            // `resolve_commit` writes the same order; a new step goes in all
            // three.
            None => match self
                .manifest
                .record_in_hinted_branch_with_buffer(id)
                .await?
            {
                Some((record, buffer)) => Some((record, Some(buffer))),
                None => match self
                    .history()
                    .read_record(self.root_uri(), &session, id)
                    .await?
                {
                    Some(record) => Some((record, None)),
                    None => self.record_in_live_branches(id).await?,
                },
            },
        };
        match located {
            Some((record, buffer)) => {
                Box::pin(self.settled_commit_state(&session, record, buffer, snapshot_id)).await
            }
            None => {
                if let Some(candidate) = self.unpublished_commit(id).await? {
                    candidate.require_readable()?;
                    return Ok(CommitState {
                        commit: candidate.graph_commit(),
                        buffer: None,
                        snapshot: Snapshot::wrap(candidate.snapshot(self.root_uri(), &session)?),
                    });
                }
                match self.unattached_commit(id).await? {
                    Some(candidate) => {
                        candidate.require_readable()?;
                        Ok(CommitState {
                            commit: candidate.graph_commit(),
                            buffer: None,
                            snapshot: Snapshot::wrap(
                                candidate.snapshot(self.root_uri(), &session)?,
                            ),
                        })
                    }
                    None => Err(commit_not_found(snapshot_id)),
                }
            }
        }
    }

    /// The record of the published commit `id`: held by this coordinator,
    /// else on the branch a lookup last found its block on, else in
    /// `__history`, else in a live branch. `None` for an id no published
    /// commit has.
    pub(crate) async fn published_record(&self, id: &str) -> Result<Option<HistoryRecord>> {
        if let Some(record) = self.manifest.held_record(id) {
            return Ok(Some(record));
        }
        self.record_held_elsewhere(id).await
    }

    /// The record of a published commit this coordinator does not hold: on
    /// the branch a lookup last found a commit of its history block on, else
    /// in `__history`, else in a live branch. The first answers a branch's
    /// commits read one after another, as a history list or a review does,
    /// with one branch scan instead of a scan of every live branch each.
    /// `commit_state` and `resolve_commit` write the same order out; a new
    /// step goes in all three.
    async fn record_held_elsewhere(&self, id: &str) -> Result<Option<HistoryRecord>> {
        if let Some(record) = self.manifest.record_in_hinted_branch(id).await? {
            return Ok(Some(record));
        }
        let session = self.manifest.control_session();
        match self
            .history()
            .read_record(self.root_uri(), &session, id)
            .await?
        {
            Some(record) => Ok(Some(record)),
            None => Ok(self
                .record_in_live_branches(id)
                .await?
                .map(|(record, _)| record)),
        }
    }

    /// The unpublished commit `id` names, read after every published
    /// resolution missed: one tag read on a miss of a published id.
    async fn unpublished_commit(&self, id: &str) -> Result<Option<UnpublishedCommit>> {
        ManifestCoordinator::unpublished_commit(
            self.root_uri(),
            &self.manifest.control_session(),
            id,
        )
        .await
    }

    /// The unattached snapshot `id` names, read after the published and the
    /// proposal resolutions missed: one tag listing on a miss of a canonical
    /// ULID, nothing for any other id spelling.
    async fn unattached_commit(&self, id: &str) -> Result<Option<UnattachedCommit>> {
        ManifestCoordinator::unattached_commit(
            self.root_uri(),
            &self.manifest.control_session(),
            id,
        )
        .await
    }

    /// The record of a commit a read of `__history` did not find: held by the
    /// latest `__manifest` version of a live branch, the bound one first,
    /// else appended to `__history` since, which a second read finds.
    async fn record_in_live_branches(
        &self,
        id: &str,
    ) -> Result<Option<(HistoryRecord, Option<CommitBuffer>)>> {
        if let Some((record, buffer)) = self
            .manifest
            .record_in_live_branches_with_buffer(id)
            .await?
        {
            return Ok(Some((record, Some(buffer))));
        }
        Ok(self
            .history()
            .read_record(self.root_uri(), &self.manifest.control_session(), id)
            .await?
            .map(|record| (record, None)))
    }

    /// The commit `snapshot_id` names: the head of the active branch or a
    /// commit its `__manifest` buffers, a commit buffered on the branch a
    /// lookup last found its block on, a settled commit of `__history`, or
    /// what [`Self::record_in_live_branches`] finds. The order after the
    /// held commits is `record_held_elsewhere`'s, which `commit_state` also
    /// writes out; a new step goes in all three.
    pub async fn resolve_commit(&self, snapshot_id: &SnapshotId) -> Result<GraphCommit> {
        let id = snapshot_id.as_str();
        if let Some(commit) = self.manifest.held_commit(id) {
            return Ok(graph_commit_from_manifest_row(commit.clone()));
        }
        if let Some(commit) = self.history().get_commit(id) {
            return Ok(commit);
        }
        if let Some(record) = self.manifest.record_in_hinted_branch(id).await? {
            return Ok(graph_commit_from_manifest_row(record.commit));
        }
        let session = self.manifest.control_session();
        if let Some(commit) = self
            .history()
            .read_commit(self.root_uri(), &session, id)
            .await?
        {
            return Ok(graph_commit_from_manifest_row(commit));
        }
        if let Some((record, _)) = self.record_in_live_branches(id).await? {
            return Ok(graph_commit_from_manifest_row(record.commit));
        }
        if let Some(candidate) = self.unpublished_commit(id).await? {
            candidate.require_readable()?;
            return Ok(candidate.graph_commit());
        }
        match self.unattached_commit(id).await? {
            Some(candidate) => {
                candidate.require_readable()?;
                Ok(candidate.graph_commit())
            }
            None => Err(commit_not_found(snapshot_id)),
        }
    }

    /// The captured head, buffer and history cache only, with no read of
    /// `__history` and no branch fanout on a miss. `commit_id` names a held
    /// commit by its published ID or by its intent nonce.
    pub(crate) fn captured_commit(&self, commit_id: &str) -> Result<Option<GraphCommit>> {
        match self.manifest.held_commit_answering(commit_id)? {
            Some(held) => Ok(Some(graph_commit_from_manifest_row(held.clone()))),
            None => self.history().get_commit_answering(commit_id),
        }
    }

    pub(crate) async fn head_commit_id(&self) -> Result<Option<SnapshotId>> {
        Ok(Some(SnapshotId::new(
            self.manifest.head().graph_commit_id.clone(),
        )))
    }

    /// Capture a change-feed cut by COLD-opening the requested branch. Used
    /// only when the requested branch differs from this handle's warm
    /// coordinator; the common same-branch poll uses [`Self::build_change_feed_cut`]
    /// on the already-warm coordinator (no manifest re-open).
    pub(crate) async fn capture_change_cut(
        &self,
        branch: Option<&str>,
    ) -> Result<crate::changes::feed::ChangeFeedCut> {
        self.open_sibling(branch)
            .await?
            .build_change_feed_cut()
            .await
    }

    /// Build a change-feed cut from THIS coordinator's current state: the
    /// head and its snapshot, the branch identifier captured with them, and
    /// the lineage of that head, so a concurrent commit cannot split the head
    /// from the chain it tops and old lineage cannot be paired with a
    /// replacement witness. The lineage reads `__history` only while the
    /// history cache lacks the head's parents.
    pub(crate) async fn build_change_feed_cut(
        &self,
    ) -> Result<crate::changes::feed::ChangeFeedCut> {
        let lineage = self.lineage().await?;
        let head = lineage.head().graph_commit_id.clone();
        // Main cannot be deleted/recreated, so a fixed witness suffices; a
        // named ref's Lance-native identifier changes on delete/recreate and
        // fences cursor ABA. This is the identifier captured with the head and
        // lineage above, never a fresh ref read that could name a replacement.
        let witness = match self.current_branch() {
            None => branch_witness(None)?,
            Some(_) => branch_witness(Some(&self.branch_identifier().await?))?,
        };
        // One walk finds genesis AND builds the forward first-parent child
        // index (chain member → its unique on-chain child), so a poll can walk
        // FORWARD from its cursor bounded by its commit ceiling instead of
        // cloning the whole unread backlog, and on-chain validation is O(1).
        let mut first_parent_children = std::collections::HashMap::new();
        let mut genesis = head.clone();
        loop {
            let commit = lineage.get_commit(&genesis).ok_or_else(|| {
                OmniError::manifest_internal(format!("lineage chain is missing commit '{genesis}'"))
            })?;
            match &commit.parent_commit_id {
                Some(parent) => {
                    first_parent_children.insert(parent.clone(), genesis.clone());
                    genesis = parent.clone();
                }
                None => break,
            }
        }
        Ok(crate::changes::feed::ChangeFeedCut {
            branch: self.bound_branch.clone(),
            head,
            head_record: self.manifest.head_record().clone(),
            head_snapshot: self.snapshot(),
            buffer: self.manifest.buffer().clone(),
            control_session: self.manifest.control_session(),
            witness,
            genesis,
            lineage,
            first_parent_children,
        })
    }

    #[cfg(test)]
    pub(crate) async fn commit_updates_with_actor(
        &mut self,
        updates: &[DatasetUpdate],
        actor_id: Option<&str>,
    ) -> Result<PublishedSnapshot> {
        self.commit_updates_with_actor_with_expected(
            updates,
            &ExpectedTableVersions::new(),
            actor_id,
        )
        .await
    }

    /// Commit with publisher-level OCC fence. The `expected_table_versions` map
    /// asserts the manifest's current latest non-tombstoned `table_version` for
    /// each immutable table identity matches what the caller observed before
    /// writing; the diagnostic alias is checked as part of the expectation.
    /// Mismatches surface as `OmniError::Manifest` with
    /// `ManifestConflictDetails::PublishedDatasetVersionMismatch`. It publishes
    /// over whatever head the branch has (`PublishPrecondition::Any`), so no
    /// production writer uses it; tests and failpoint fixtures do.
    #[cfg(any(test, feature = "failpoints"))]
    pub(crate) async fn commit_updates_with_actor_with_expected(
        &mut self,
        updates: &[DatasetUpdate],
        expected_table_versions: &ExpectedTableVersions,
        actor_id: Option<&str>,
    ) -> Result<PublishedSnapshot> {
        let changes = updates_to_changes(updates);
        self.commit_changes_with_actor_with_expected(&changes, expected_table_versions, actor_id)
            .await
    }

    /// Publish `changes` and record one graph commit in the SAME manifest CAS
    /// (RFC-013). The lineage intent (a freshly minted commit id, the
    /// branch, the actor) rides the publish so the `graph_commit` + `graph_head`
    /// rows land atomically with the table-version rows — one manifest version,
    /// no separate write, no `commit_graph.refresh()` to pick a parent (the
    /// publisher resolves it under the CAS). The in-memory commit cache is then
    /// updated from the intent + the resolved parent without a re-read.
    #[cfg(any(test, feature = "failpoints"))]
    async fn commit_changes_with_actor_with_expected(
        &mut self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        actor_id: Option<&str>,
    ) -> Result<PublishedSnapshot> {
        let intent = self.new_lineage_intent(actor_id, None)?;
        self.commit_changes_with_intent_and_expected(
            changes,
            expected_table_versions,
            intent,
            &PublishPrecondition::Any,
        )
        .await
    }

    /// Publish a pre-minted lineage intent under an explicit authority
    /// precondition. The intent's nonce and timestamp remain stable across
    /// publisher retries.
    pub(crate) async fn commit_changes_with_intent_and_expected(
        &mut self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        intent: LineageIntent,
        precondition: &PublishPrecondition,
    ) -> Result<PublishedSnapshot> {
        fail(&GRAPH_PUBLISH_BEFORE_COMMIT_APPEND)?;
        let outcome = self
            .manifest
            .commit_changes_with_lineage_and_precondition(
                changes,
                expected_table_versions,
                Some(&intent),
                precondition,
            )
            .await?;
        fail(&GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT)?;
        let record = outcome.commit.ok_or_else(|| {
            OmniError::manifest_internal(
                "a publish with a lineage intent returned no graph commit record",
            )
        })?;
        let commit = graph_commit_from_manifest_row(record);
        Ok(PublishedSnapshot {
            graph_manifest_version: outcome.version,
            _snapshot_id: SnapshotId::new(commit.graph_commit_id.clone()),
            commit,
        })
    }

    /// Write `changes` as an unpublished commit under the exact `authority`
    /// (RFC "Unpublished graph commits"): the head and this coordinator's
    /// view stay as captured. The commit reports the detached version it
    /// lives at and `published: false`.
    pub(crate) async fn propose_changes(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        intent: &LineageIntent,
        authority: &GraphHeadExpectation,
        merge: Option<UnpublishedMergeInputs>,
    ) -> Result<GraphCommit> {
        fail(&GRAPH_PUBLISH_BEFORE_COMMIT_APPEND)?;
        let outcome = self
            .manifest
            .propose_changes(changes, expected_table_versions, intent, authority, merge)
            .await?;
        let mut commit = graph_commit_from_manifest_row(outcome.head);
        commit.graph_manifest_version = outcome.detached_version;
        commit.published = false;
        commit.kind = crate::db::GraphCommitKind::Unpublished;
        Ok(commit)
    }

    /// Write `changes` as an unattached snapshot (RFC "Unattached graph
    /// branches") under the exact `authority` the chain's root captured: a
    /// root over the live head or a child over the snapshot `base` names.
    /// The head and this coordinator's view stay as captured. The commit
    /// reports the detached version it lives at, its root and
    /// `published: false`.
    pub(crate) async fn propose_unattached(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        intent: &UnattachedIntent,
        authority: &GraphHeadExpectation,
        base: &UnattachedWriteBase,
    ) -> Result<GraphCommit> {
        fail(&GRAPH_PUBLISH_BEFORE_COMMIT_APPEND)?;
        let outcome = self
            .manifest
            .propose_unattached(changes, expected_table_versions, intent, authority, base)
            .await?;
        let mut commit = graph_commit_from_manifest_row(outcome.head);
        commit.graph_manifest_version = outcome.detached_version;
        commit.published = false;
        commit.kind = crate::db::GraphCommitKind::Unattached;
        commit.root_commit_id = Some(outcome.root_commit_id);
        Ok(commit)
    }

    /// Publish `candidate` on this coordinator's branch, its recorded target.
    /// The view must be a fresh open at the live head: the publication
    /// derives its changes from the view's rows.
    pub(crate) async fn publish_unpublished(
        &mut self,
        candidate: &UnpublishedCommit,
    ) -> Result<PublishedSnapshot> {
        fail(&GRAPH_PUBLISH_BEFORE_COMMIT_APPEND)?;
        let outcome = self.manifest.publish_unpublished(candidate).await?;
        fail(&GRAPH_PUBLISH_AFTER_MANIFEST_COMMIT)?;
        let record = outcome.commit.ok_or_else(|| {
            OmniError::manifest_internal(
                "the publication of an unpublished commit returned no graph commit record",
            )
        })?;
        let commit = graph_commit_from_manifest_row(record);
        Ok(PublishedSnapshot {
            graph_manifest_version: outcome.version,
            _snapshot_id: SnapshotId::new(commit.graph_commit_id.clone()),
            commit,
        })
    }

    /// Claim this coordinator's branch for the process, on the incarnation
    /// this view captured when it opened.
    pub(crate) async fn claim_writer_epoch(&mut self) -> Result<(u64, ClaimPublication)> {
        self.manifest.claim_writer_epoch().await
    }

    /// Check this handle's writer authority before cleanup starts any sweep.
    pub(crate) async fn check_main_writer(&self) -> Result<()> {
        self.manifest
            .main_publisher()
            .refuse_if_fenced()
            .await
            .map_err(OmniError::before_effect)
    }

    /// Publish the collector's control decision on the exact version of main
    /// whose roots it captured, using the same writer authority as ordinary
    /// main-row publications.
    pub(crate) async fn publish_cleanup_release(
        &self,
        current: &super::manifest::cleanup_release::CleanupRelease,
        version: u64,
        next: &super::manifest::cleanup_release::CleanupRelease,
    ) -> Result<()> {
        current
            .cas(self.manifest.main_publisher().as_ref(), version, next)
            .await?;
        Ok(())
    }

    /// Mint a [`LineageIntent`] for the next commit on the current branch: a
    /// fresh intent nonce (stable across CAS retries) and a timestamp. The returned
    /// publication carries the actual addressed graph commit ID.
    /// The parent is NOT chosen here — the publisher resolves it per attempt
    /// against the manifest it commits against.
    pub(crate) fn new_lineage_intent(
        &self,
        actor_id: Option<&str>,
        merged_parent: Option<BranchRecords>,
    ) -> Result<LineageIntent> {
        Self::new_lineage_intent_for_branch(
            self.current_branch(),
            actor_id,
            merged_parent,
            HistoryReleaseBytes::PRODUCTION,
        )
    }

    /// Mint identity for an explicitly captured branch without reading graph
    /// state. Parentage and branch authority are resolved by the publisher's
    /// precondition; minting an ID and timestamp does not need a coordinator.
    pub(crate) fn new_lineage_intent_for_branch(
        branch: Option<&str>,
        actor_id: Option<&str>,
        merged_parent: Option<BranchRecords>,
        history_release_bytes: HistoryReleaseBytes,
    ) -> Result<LineageIntent> {
        let branch = normalize_branch_name(branch.unwrap_or("main"))?;
        Ok(LineageIntent {
            graph_commit_id: crate::dst_ids::new_ulid().to_string(),
            branch,
            actor_id: actor_id.map(str::to_string),
            merged_parent,
            created_at: crate::db::now_micros()?,
            history_release_bytes,
        })
    }

    pub(crate) async fn list_commits(&self) -> Result<Vec<GraphCommit>> {
        self.load_commits().await
    }
}

/// Whether `descendant` descends from `commit_id` through first parents with
/// no merge commit after it, walked in `graph`
/// ([`CommitGraph::descends_linearly_from`]) a page of
/// [`FIRST_PARENT_WALK_COMMITS`] at a time; a commit `__history` no longer
/// holds answers `false`, and the caller takes the exact merge.
pub(crate) async fn descends_linearly_from_in(
    graph: &CommitGraph,
    descendant: &str,
    commit_id: &str,
    generation: Option<u64>,
) -> Result<bool> {
    graph
        .descends_linearly_from(descendant, commit_id, generation, FIRST_PARENT_WALK_COMMITS)
        .await
}

/// Commits one step of a whole-chain walk reads before the next.
const FIRST_PARENT_WALK_COMMITS: usize = 1024;

/// The change-feed witness of a branch: a hash of its Lance identifier
/// (`None`: main, which cannot be deleted or recreated).
pub(crate) fn branch_witness(
    identifier: Option<&lance::dataset::refs::BranchIdentifier>,
) -> Result<String> {
    let Some(identifier) = identifier else {
        return Ok(crate::changes::token::hashed_identity("branch:main"));
    };
    let encoded = serde_json::to_string(identifier).map_err(|error| {
        OmniError::manifest_internal(format!("failed to encode Lance branch identifier: {error}"))
    })?;
    Ok(crate::changes::token::hashed_identity(&encoded))
}

/// What retains a commit whose writing incarnation is gone.
pub(crate) enum Retention<'a> {
    /// Any live branch whose parents or merged parents reach it.
    LiveBranches(&'a GraphCoordinator),
    /// The polled branch (`None`: main), while it is still the incarnation
    /// `witness` names.
    PolledBranch {
        branch: Option<&'a str>,
        witness: &'a str,
    },
}

/// The one decision for reading a settled commit. `Ok(false)`: its writing
/// incarnation is live, the existing path. `Ok(true)`: the writer is retired,
/// something in `retention` still reaches the commit, and the retired native
/// ref matching that exact commit opens (a reclaimed manifest is that open's
/// loud gap); the caller marks its snapshot retired. Otherwise the commit is
/// the not-found of `spelling`, the id the caller used and never the deleted
/// branch, or the incarnation-witness refusal of a recreated name.
pub(crate) async fn admit_commit(
    root_uri: &str,
    control_session: &Arc<lance::session::Session>,
    commit: &omnigraph_catalog::GraphLineageRow,
    retention: Retention<'_>,
    spelling: &str,
) -> Result<bool> {
    if ManifestCoordinator::incarnation_is_live(root_uri, control_session, commit).await? {
        return Ok(false);
    }
    let retained = match retention {
        Retention::LiveBranches(coordinator) => {
            // Boxed: the walk's future would otherwise deepen every caller's
            // layout past the crate dependents' recursion limit.
            Box::pin(coordinator.retained_by_live_branch(&commit.graph_commit_id)).await?
        }
        Retention::PolledBranch {
            branch: None,
            witness: _,
        } => true,
        Retention::PolledBranch {
            branch: Some(branch),
            witness,
        } => {
            let fresh =
                ManifestCoordinator::live_branch_identifier(root_uri, control_session, branch)
                    .await;
            match fresh {
                Ok(identifier) => branch_witness(Some(&identifier))? == witness,
                Err(OmniError::BranchNotFound { .. }) => false,
                Err(error) => return Err(error),
            }
        }
    };
    if !retained {
        return match ManifestCoordinator::ensure_incarnation_live(root_uri, control_session, commit)
            .await
        {
            Ok(()) => Ok(false),
            Err(OmniError::BranchNotFound { .. }) => Err(OmniError::ReadTargetNotFound {
                target: spelling.to_string(),
            }),
            Err(error) => Err(error),
        };
    }
    ManifestCoordinator::ensure_retired_incarnation_opens(root_uri, control_session, commit)
        .await?;
    Ok(true)
}

pub(crate) fn commit_not_found(snapshot_id: &SnapshotId) -> OmniError {
    OmniError::manifest_not_found(format!("commit '{}' not found", snapshot_id))
}

/// Wrap each `DatasetUpdate` as a `ManifestChange::Update` for the publisher.
#[cfg(any(test, feature = "failpoints"))]
fn updates_to_changes(updates: &[DatasetUpdate]) -> Vec<ManifestChange> {
    updates
        .iter()
        .cloned()
        .map(ManifestChange::Update)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cold_open_refresh_uses_content_only_from_the_held_image() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        const CAPTURE_ERROR: &str = "captured contract content error";
        for advance in [false, true] {
            for captured_error in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let root = dir.path().to_str().unwrap();
                let _owner = crate::db::Omnigraph::init(root, "node Person { name: String }")
                    .await
                    .unwrap();
                let session = crate::lance_access::control_session();
                let (manifest, _lineage, captured) =
                    ManifestCoordinator::open_with_lineage_and_contract(root, None, &session)
                        .await
                        .unwrap();
                let mut expected = captured.unwrap();
                let old_head = expected.head.clone();
                let old_version = manifest.version();
                let mut reader = GraphCoordinator {
                    root_uri: normalize_root_uri(root).unwrap(),
                    storage: crate::storage::storage_for_uri(root).unwrap(),
                    manifest,
                    bound_branch: None,
                };
                let captured = if captured_error {
                    Err(OmniError::manifest_internal(CAPTURE_ERROR))
                } else {
                    Ok(expected.clone())
                };
                let expected_version = if advance {
                    expected.source = format!("\n{}\n", expected.source);
                    expected.ir = format!("\n{}\n", expected.ir);
                    assert_eq!(expected.head, old_head);
                    let mut writer = ManifestCoordinator::open_with_session(root, &session)
                        .await
                        .unwrap();
                    let version = writer
                        .commit_changes(&[ManifestChange::SchemaContract(expected.clone())])
                        .await
                        .unwrap();
                    assert!(version > old_version);
                    version
                } else {
                    old_version
                };
                let probes = crate::instrumentation::QueryIoProbes::default();
                let scans = Arc::clone(&probes.manifest_scan_count);
                let result = crate::instrumentation::with_query_io_probes(
                    probes,
                    reader.refresh_contract_capture(captured),
                )
                .await;
                assert_eq!(reader.version(), expected_version);
                assert_eq!(
                    reader.manifest.snapshot().schema_contract(),
                    Some(&old_head)
                );
                if captured_error && !advance {
                    match result.unwrap_err() {
                        OmniError::Manifest(error) => {
                            assert_eq!(error.kind, crate::error::ManifestErrorKind::Internal);
                            assert_eq!(error.message, CAPTURE_ERROR);
                            assert!(error.details.is_none());
                            assert!(error.publication_in_doubt.is_none());
                        }
                        error => panic!("unexpected capture error: {error:?}"),
                    }
                } else {
                    assert_eq!(result.unwrap(), expected);
                }
                let scans = scans.load(std::sync::atomic::Ordering::Relaxed);
                if advance {
                    assert!(scans > 0, "the replacement must read its pinned content");
                } else {
                    assert_eq!(scans, 0, "unchanged success/error must reuse the capture");
                }
            }
        }
    }

    #[tokio::test]
    async fn prepared_cold_open_refreshes_content_published_after_admission() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let _owner = crate::db::Omnigraph::init(root, "node Person { name: String }")
            .await
            .unwrap();
        let session = crate::lance_access::control_session();
        let prepared = ManifestCoordinator::prepare_open_with_contract(root, &session)
            .await
            .unwrap();
        let mut writer = ManifestCoordinator::open_with_session(root, &session)
            .await
            .unwrap();
        let mut expected = writer.read_schema_contract().await.unwrap();
        let old_head = expected.head.clone();
        expected.source = format!("\n{}\n", expected.source);
        expected.ir = format!("\n{}\n", expected.ir);
        let version = writer
            .commit_changes(&[ManifestChange::SchemaContract(expected.clone())])
            .await
            .unwrap();
        let (reader, contract) = GraphCoordinator::open_with_contract(
            root,
            crate::storage::storage_for_uri(root).unwrap(),
            prepared,
        )
        .await
        .unwrap();
        assert_eq!(reader.version(), version);
        assert_eq!(contract.head, old_head);
        assert_eq!(contract, expected);
    }

    /// A read by commit id of a commit made under an earlier schema takes that
    /// schema's text from `__history/schemas/`, with no open or scan of
    /// `__manifest`, so it survives the pruning of old `__manifest` versions.
    #[tokio::test]
    async fn commit_under_an_earlier_schema_reads_its_contract_from_the_archive() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let db = crate::db::Omnigraph::init(root, "node Person { name: String }")
            .await
            .unwrap();
        let session = crate::lance_access::control_session();
        let open = || async {
            let storage = crate::storage::storage_for_uri(root).unwrap();
            GraphCoordinator::open_with_session(root, storage, &session)
                .await
                .unwrap()
        };
        let at_genesis = open().await;
        let genesis = SnapshotId::new(at_genesis.exact_graph_head().unwrap());
        let genesis_contract = at_genesis.read_schema_contract().await.unwrap();
        db.apply_schema("node Person {\n    name: String\n    nickname: String?\n}\n")
            .await
            .unwrap();

        let reader = open().await;
        let applied_contract = reader.read_schema_contract().await.unwrap();
        assert_ne!(applied_contract, genesis_contract);
        let resolved = reader
            .resolve_target(&ReadTarget::Snapshot(genesis.clone()))
            .await
            .unwrap();
        let probes = crate::instrumentation::QueryIoProbes::default();
        let opens = Arc::clone(&probes.internal_open_count);
        let scans = Arc::clone(&probes.manifest_scan_count);
        let contract = crate::instrumentation::with_query_io_probes(
            probes,
            resolved.snapshot.read_schema_contract(root),
        )
        .await
        .unwrap();
        assert_eq!(contract, genesis_contract);
        assert_eq!(
            (
                opens.load(std::sync::atomic::Ordering::Relaxed),
                scans.load(std::sync::atomic::Ordering::Relaxed)
            ),
            (0, 0),
            "the contract of an earlier commit is read without `__manifest`"
        );

        let digest = omnigraph_catalog::history::schema_content_hash(&genesis_contract).unwrap();
        std::fs::remove_file(
            dir.path()
                .join(format!("__history/schemas/{digest}.schema")),
        )
        .unwrap();
        let error = resolved
            .snapshot
            .read_schema_contract(root)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("is missing"), "{error}");
    }

    /// `captured_commit` names a commit by its intent nonce after the commit
    /// left the buffer for `__history`, which holds it under its `hb1` id.
    #[tokio::test]
    async fn captured_commit_answers_the_nonce_of_a_released_commit() {
        use omnigraph_core::graph_commit_id::{intent_nonce, parse_history_block_id};
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let db = crate::db::Omnigraph::init(root, "node Person { name: String }")
            .await
            .unwrap();
        let settings = crate::settings::SessionSettings::default()
            .with("history_release_bytes", "2048")
            .unwrap();
        let lowered = crate::Session::from_defaults(Arc::new(db), settings);
        let slot_of = |id: &str| parse_history_block_id(id).unwrap().unwrap().slot;
        let mut published: Vec<String> = Vec::new();
        for load in 0..64 {
            let line = format!(r#"{{"type": "Person", "data": {{"name": "P{load}"}}}}"#);
            let receipt = lowered
                .load_as_with_receipt("main", None, &line, crate::loader::LoadMode::Insert, None)
                .await
                .unwrap();
            published.push(receipt.commit.graph_commit_id);
            if published.len() > 2 && slot_of(&published[published.len() - 2]) == 0 {
                break;
            }
        }
        assert!(
            published.len() > 2 && slot_of(&published[published.len() - 2]) == 0,
            "64 loads under 2048 bytes released no block: {published:?}"
        );
        let released = &published[0];
        let nonce = intent_nonce(released).unwrap();
        let storage = crate::storage::storage_for_uri(root).unwrap();
        let session = crate::lance_access::control_session();
        let coordinator = GraphCoordinator::open_with_session(root, storage, &session)
            .await
            .unwrap();
        assert!(
            coordinator
                .manifest
                .held_commit_answering(&nonce)
                .unwrap()
                .is_none(),
            "the first load's commit left the buffer"
        );
        coordinator.list_commits().await.unwrap();
        let found = coordinator
            .captured_commit(&nonce)
            .unwrap()
            .expect("a released commit answers its intent nonce");
        assert_eq!(&found.graph_commit_id, released);
    }

    #[tokio::test]
    async fn prepared_cold_open_refuses_a_legacy_stamp_published_after_admission() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let _owner = crate::db::Omnigraph::init(root, "node Person { name: String }")
            .await
            .unwrap();
        let session = crate::lance_access::control_session();
        let prepared = ManifestCoordinator::prepare_open_with_contract(root, &session)
            .await
            .unwrap();
        let mut dataset =
            crate::db::manifest::layout::open_manifest_dataset_with_session(root, None, &session)
                .await
                .unwrap();
        let captured_version = dataset.version().version;
        crate::db::manifest::migrations::set_stamp_for_test(&mut dataset, 12)
            .await
            .unwrap();
        assert!(dataset.version().version > captured_version);
        assert_eq!(
            crate::db::manifest::migrations::read_stamp(&dataset),
            Some(12)
        );
        let probes = crate::instrumentation::QueryIoProbes::default();
        let opens = Arc::clone(&probes.internal_open_count);
        let result = crate::instrumentation::with_query_io_probes(
            probes,
            GraphCoordinator::open_with_contract(
                root,
                crate::storage::storage_for_uri(root).unwrap(),
                prepared,
            ),
        )
        .await;
        assert_eq!(opens.load(std::sync::atomic::Ordering::Relaxed), 1);
        let error = result
            .err()
            .expect("final refreshed image must still be served format");
        let OmniError::Manifest(error) = error else {
            panic!("expected typed format refusal: {error:?}");
        };
        assert_eq!(error.kind, crate::error::ManifestErrorKind::BadRequest);
        assert!(
            error.message.contains("internal schema v12"),
            "{}",
            error.message
        );
        assert!(
            error.message.contains(&format!(
                "reads only v{} to v{}",
                crate::db::manifest::MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION,
                crate::db::manifest::INTERNAL_MANIFEST_SCHEMA_VERSION,
            )),
            "{}",
            error.message
        );
        assert!(error.details.is_none());
        assert!(error.publication_in_doubt.is_none());
    }
}
