use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::Write;
use std::sync::Arc;

use arc_swap::ArcSwap;
use arrow_array::{Array, RecordBatch, StringArray, StructArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::blob::blob_field;
use lance::datatypes::{LANCE_UNENFORCED_PRIMARY_KEY, LANCE_UNENFORCED_PRIMARY_KEY_POSITION};
use omnigraph_compiler::catalog::{Catalog, EdgeType, NodeType};
use omnigraph_compiler::schema::parser::parse_schema;
use omnigraph_compiler::settings::ChangeLineage;
use omnigraph_compiler::types::PropType;
use omnigraph_compiler::{
    SchemaIR, SchemaIdentityDomain, SchemaMigrationPlan, SchemaMigrationStep, SchemaShape,
    SchemaTypeKind, SystemColumns, build_catalog_from_ir, compile_schema_shape,
    initialize_schema_ir, plan_schema_migration,
};

use crate::db::graph_coordinator::{
    CapturedLineage, GraphCoordinator, PublishedSnapshot, commit_not_found,
    descends_linearly_from_in,
};
use crate::db::write_queue::observed;
use crate::error::{BranchStartRefusal, ManifestErrorKind, OmniError, Result, dataset_subject};
use crate::runtime_cache::RuntimeCache;
use crate::seams::{decide_seam, fail};
use crate::storage::{
    StorageAdapter, StorageKind, join_uri, normalize_root_uri, storage_for_uri,
    storage_kind_for_uri, write_queue_root_identity,
};
use crate::storage_layer::SnapshotHandle;
use crate::table_store::{ExternalSourceProbe, TableStore};

pub(crate) mod collector;
mod export;
pub(crate) mod optimize;
mod prepared_create;
pub(crate) mod promotion;
mod resolution;
pub(crate) mod schema_apply;
pub(crate) mod system_column_upgrade;
pub(crate) mod table_ops;

pub use collector::{
    CollectorCost, CollectorPathSnapshot, CollectorReport, CollectorRowSummary,
    RetainedManifestVersions, StagingVerdict, TableCollectionPlan, UnattachedTagRecord,
    UnpublishedManifest, unattached_release_order,
};
#[doc(hidden)]
pub use export::{EXPORT_CHUNK_MAX_BYTES, ExportCut};
pub(crate) use export::{
    LogicalBlobValue, RangedExternalBlobs, logical_row_image, row_blob_values,
};
pub use optimize::{
    ArtifactRefresh, ArtifactSkip, AuthorityCapture, CleanupPolicyOptions, ConfigurationClear,
    DatasetCleanupStats, DatasetOptimizeStats, DeferReason, OptimizeBeforePublish,
    OptimizeCancellation, OptimizeConcurrency, OptimizeLimits, OptimizePublication, OptimizeReport,
    OptimizeRequest, ResourceExceeded, ResourceMeasure, RunCancellation, TableCeilings,
    TableOptimizeOutcome,
};
use prepared_create::initial_schema_ir;
pub use prepared_create::{GraphCreateReconciliation, PreparedGraphCreate};
pub use resolution::PublicationLookup;
pub use schema_apply::{
    PreparedSchemaApply, PreparedSchemaSettlement, SchemaApplyReconciliation,
    SchemaApplySettlement, SchemaContractDigest, SchemaNonPublicationProof,
};
pub use system_column_upgrade::{
    SYSTEM_COLUMNS_PREFLIGHT, SystemColumnUpgradeFinding, SystemColumnUpgradeOptions,
    SystemColumnUpgradeOutcome, SystemColumnUpgradeReport,
};
pub(crate) use table_ops::OpenedForMutation;
pub(crate) use table_ops::Publication;
pub use table_ops::{
    BuiltIndex, BuiltIndexAction, BuiltIndexKind, FullTextIndexRebuildResult, IndexBuildResult,
    IndexRemedy, IndexState, IndexStateCounts, IndexStatus, IndexStatusReport, PendingIndex,
    RebuiltFullTextIndex,
};

use super::commit_graph::GraphCommit;
use super::manifest::{
    ClaimPublication, GenesisManifestAttempt, HistoryReleaseBytes, ManifestChange,
    SchemaContractRow, TableRegistration, TableTombstone,
};
use super::schema_state::{
    SchemaContractIdentity, render_schema_contract, snapshot_contract_identity,
    validate_schema_contract_row, validate_schema_ir_against_snapshot,
};
use super::snapshot::Snapshot;
use super::{ReadTarget, ResolvedTarget, SnapshotId};

/// Commits one page of a commit list holds when the caller sets no limit.
pub const COMMIT_LIST_DEFAULT_PAGE_COMMITS: usize = 100;
/// The most commits one page of a commit list may hold.
pub const COMMIT_LIST_MAX_PAGE_COMMITS: usize = 1000;

/// One page of a branch's commit list ([`Omnigraph::list_commits_page`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitListPage {
    /// The head the first page resolved; every page of the list answers for
    /// its first-parent chain.
    pub head_commit_id: String,
    /// Newest first.
    pub commits: Vec<GraphCommit>,
    /// Continues the list below `commits`; absent on its last page.
    pub next_page_token: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeOutcome {
    AlreadyUpToDate,
    FastForward,
    Merged,
}

/// What a graph commit id addresses for a control write: a proposal that is
/// not published, an unattached snapshot while its candidate tag stands
/// (whatever its lifetime), or the published commit a repeat answers.
pub(crate) enum AddressedCommit {
    Proposal(Box<super::manifest::UnpublishedCommit>),
    Unattached(Box<super::manifest::UnattachedCommit>),
    Published(GraphCommit),
}

impl AddressedCommit {
    /// The branch a control write on the commit addresses (`None` = main).
    pub(crate) fn target_branch(&self) -> Option<&str> {
        match self {
            Self::Proposal(candidate) => candidate.property.graph_branch.as_deref(),
            Self::Unattached(candidate) => candidate.property.graph_branch.as_deref(),
            Self::Published(published) => published.graph_branch.as_deref(),
        }
    }
}

/// What a branch create started from: the branch it forked and the commit
/// the new branch's head is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchCreated {
    /// The branch the new branch was forked off: the branch named, or for a
    /// start at a commit, the branch that wrote the commit.
    pub from: String,
    /// The graph commit the new branch starts at: the branch's head when the
    /// branch was created, or the named commit.
    pub from_commit_id: String,
}

/// Where `branch_create_from_impl` starts the new branch: a branch's head
/// when it is captured, or a published commit of the branch that wrote it.
enum CreateStart {
    Head(String),
    Commit(GraphCommit),
}

/// Table versions a commit start opens at once, and objects it probes at
/// once, to prove the commit is retained.
const BRANCH_START_RETENTION_PROBES: usize = 8;

/// A retained snapshot is missing the table data it promised its readers.
fn missing_branch_start_pin(commit_id: &str, entry: &crate::db::DatasetEntry) -> OmniError {
    OmniError::manifest_internal(format!(
        "retained commit '{commit_id}' is missing data for {} at version {}",
        entry.type_key, entry.published_dataset_version
    ))
}

/// A merge's disposition and the graph commit published by that invocation.
#[derive(Debug, Clone)]
pub struct MergeResult {
    pub outcome: MergeOutcome,
    /// `None` only when the merge was already up to date. This receipt is
    /// captured at publication, so later writers cannot replace its identity.
    pub commit: Option<GraphCommit>,
    /// The planner's document per candidate table the merge validated, in
    /// table order; empty when nothing needed validation.
    pub plans: Vec<omnigraph_planner::explain::Explain>,
}

#[derive(Debug, Clone)]
pub struct SchemaApplyResult {
    pub supported: bool,
    pub applied: bool,
    pub graph_manifest_version: u64,
    pub steps: Vec<SchemaMigrationStep>,
    /// The constructs this publication stored that a binary before this
    /// release refuses (`omnigraph_compiler::schema::one_way`); empty for a
    /// no-op, which stores nothing.
    pub one_way_constructs: Vec<omnigraph_compiler::schema::one_way::OneWayConstruct>,
    /// The exact commit published by this invocation; absent for an exact no-op.
    pub commit: Option<GraphCommit>,
    /// Accepted source and stable schema identity of this invocation's result.
    pub contract: SchemaContractDigest,
}

#[derive(Debug, Clone)]
pub struct SchemaApplyPreview {
    pub plan: SchemaMigrationPlan,
    pub catalog: Catalog,
}

/// A capture-once write transaction (RFC-013 step 3b). Pins the operation's read
/// base ONCE so the per-table opens reuse the pinned version instead of
/// re-resolving / re-validating per table. The schema contract is validated once
/// (when `base` is captured). NOT a general "no re-resolution" handle — the
/// commit-time OCC re-read (including a second schema-identity validation), the
/// live-HEAD drift probe, and the fork-authority reads stay fresh (correctness
/// machinery). Step 5 (PublishPlan unification) makes this
/// the non-optional publish carrier. (Write/maintenance opens attach the shared
/// per-graph `Session` via the `TableStore`-held handle — the dataset-opener
/// unification; the S3 cost gate for that term is still owed.)
///
/// Threaded as `Option<&WriteTxn>` through the mutate/load write chain
/// (`open_for_mutation_on_branch`, `commit_all`, `commit_updates_on_branch_with_expected`)
/// so a single write takes the contract identity of its captured manifest
/// version once and compares the live version's identity under the pre-effect
/// gates — never once per table. When
/// present, the per-table resolves source the pinned `base` entry instead of calling
/// `resolved_branch_target` / `snapshot_for_branch`
/// (each of which re-runs `ensure_schema_state_valid`). When absent (`None` — every
/// non-mutate/load caller), every threaded function behaves byte-identically to
/// before. The carrier never removes a version guard or changes which dataset version
/// the per-table open targets: strict ops keep `open_dataset_head` +
/// `ensure_expected_version`, and the commit-time OCC re-read still opens a fresh
/// manifest snapshot (via `fresh_snapshot_for_branch_unchecked`) — only the redundant
/// schema re-validation is dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WriteAuthorityToken {
    /// Lance-native branch identity. Stable across commits, different after
    /// delete+recreate even when the branch name and numeric version repeat.
    pub(crate) branch_identifier: lance::dataset::refs::BranchIdentifier,
    /// Exact materialized `graph_head:<branch>` value; absence is first-class
    /// for a fresh named branch.
    pub(crate) graph_head: Option<String>,
    /// Accepted schema identity used during preparation. Supported schema
    /// transitions also advance `graph_head`, which is the atomically
    /// contended authority row for this first coarse-OCC slice.
    pub(crate) schema_ir_hash: String,
    /// Opaque namespace for every stable numeric schema identity. It is read
    /// from the validated accepted IR, never reconstructed from names or copied
    /// from an unvalidated state marker.
    pub(crate) schema_identity_domain: String,
    pub(crate) schema_identity_version: u32,
}

impl WriteAuthorityToken {
    /// The witness every detached commit of this attempt records: the pair
    /// its publication compares and swaps on.
    pub(crate) fn staging_witness(&self) -> Result<crate::table_store::StagingWitness> {
        crate::table_store::StagingWitness::new(&self.branch_identifier, self.graph_head.as_deref())
    }
}

impl SchemaContractIdentity {
    /// The authority token of one captured branch view: the branch identity
    /// and head beside the contract identity of the same manifest version.
    fn write_authority(
        &self,
        branch_identifier: lance::dataset::refs::BranchIdentifier,
        graph_head: Option<String>,
    ) -> WriteAuthorityToken {
        WriteAuthorityToken {
            branch_identifier,
            graph_head,
            schema_ir_hash: self.schema_ir_hash.clone(),
            schema_identity_domain: self.schema_identity_domain.clone(),
            schema_identity_version: self.schema_identity_version,
        }
    }
}

/// A write's freshness probe of the bound branch's `__manifest`, taken beside
/// its staging puts instead of under its gates: the incarnation the handle
/// held when the probe left and the one the store answered.
#[derive(Debug, Clone)]
pub(crate) struct EarlyRevalidation {
    held: crate::db::manifest::ManifestIncarnation,
    latest: crate::db::manifest::ManifestIncarnation,
}

#[derive(Debug, Clone)]
pub(crate) struct WriteTxn {
    /// The resolved branch (`None` = main).
    pub(crate) branch: Option<String>,
    /// The pinned base snapshot (per-table location + version + e_tag), captured once.
    pub(crate) base: Snapshot,
    /// Complete coarse authority token for this prepared attempt.
    pub(crate) authority: WriteAuthorityToken,
    /// Effective lineage head of the captured branch snapshot. Unlike
    /// `authority.graph_head`, this includes an inherited head on a freshly
    /// forked named branch whose materialized `graph_head:<branch>` row is
    /// intentionally absent.
    pub(crate) effective_graph_head: Option<String>,
    /// Optional caller compare-and-swap token for this mutation attempt. Unlike
    /// the internal authority token, a mismatch is terminal (`PreconditionFailed`),
    /// judged against the revalidated authority under the pre-effect gates.
    pub(crate) caller_expected_graph_head: Option<String>,
    /// Catalog built from the exact accepted IR whose identity is recorded in
    /// `authority`. Mutation/load planning and validation must use this snapshot,
    /// never the handle-global catalog, which can lag a schema apply performed by
    /// another long-lived handle.
    pub(crate) catalog: Arc<Catalog>,
    /// Cheap freshness probe retained from the exact manifest handle that
    /// supplied `base` and `authority`. It is not publish authority: merge and
    /// write revalidation use it only to prove the captured view is still
    /// current and fall back to a full coherent capture on mismatch. The
    /// publisher still performs its own fresh CAS read.
    pub(crate) manifest_probe: crate::db::manifest::CapturedManifestProbe,
    /// Whether the open took the version this process holds on record for
    /// the branch's head in place of a probe.
    pub(crate) head_on_record: bool,
    /// Set on a child unattached write: `base` is then the base snapshot's
    /// view at its detached version, not the live head, while `authority`
    /// stays the live head the chain's root captured.
    pub(crate) unattached_base: Option<UnattachedTxnBase>,
}

/// What revalidating a prepared write under its gates found
/// ([`Omnigraph::revalidate_write_txn_carrying`]).
pub(crate) enum WriteRevalidation {
    /// The captured authority is the current one; the snapshot is current.
    Current(Box<Snapshot>),
    /// The head moved only through publications that changed no row: `txn`
    /// is the attempt re-anchored on the current head, schema contract and
    /// pins (its `base` is the current snapshot), and `tables` holds every
    /// table whose pin moved.
    RowPreserving {
        txn: Box<WriteTxn>,
        tables: HashMap<String, CarriedTable>,
    },
}

/// One table a row-preserving publication moved since a write's capture.
pub(crate) struct CarriedTable {
    /// The commits from the captured pin to the current one.
    pub(crate) chain: crate::table_store::RowPreservingChain,
    /// The table at its current pin.
    pub(crate) current: crate::storage_layer::SnapshotHandle,
    /// The current registration.
    pub(crate) entry: crate::db::DatasetEntry,
}

/// The base snapshot a child unattached write extends, as resolved before
/// the write was prepared; revalidated under the effect gates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UnattachedTxnBase {
    pub(crate) root_commit_id: String,
    pub(crate) base_commit_id: String,
    /// `D`, the detached `__manifest` version the base's candidate tag names.
    pub(crate) detached_version: u64,
    /// The root's captured effective head, which the live head must still be.
    pub(crate) captured_head_commit_id: String,
    pub(crate) tag_name: String,
}

impl UnattachedTxnBase {
    fn of(base: &super::manifest::UnattachedCommit) -> Self {
        Self {
            root_commit_id: base.property.root_commit_id.clone(),
            base_commit_id: base.property.graph_commit_id.clone(),
            detached_version: base.detached_version,
            captured_head_commit_id: base.property.captured_head_commit_id.clone(),
            tag_name: base.tag_name(),
        }
    }

    /// The publisher's description of the base: the chain and the
    /// coordinates the child's rows come from.
    pub(crate) fn write_base(&self) -> super::manifest::UnattachedWriteBase {
        super::manifest::UnattachedWriteBase::Snapshot {
            root_commit_id: self.root_commit_id.clone(),
            base_commit_id: self.base_commit_id.clone(),
            detached_version: self.detached_version,
            captured_head_commit_id: self.captured_head_commit_id.clone(),
        }
    }
}

/// One coherent handle-local projection of the durable schema contract.
/// Source and catalog move through one ArcSwap publication so readers never
/// combine an old source with a new identity-bearing catalog (or vice versa).
#[derive(Debug)]
struct HandleSchemaView {
    catalog: Arc<Catalog>,
    source: Arc<String>,
    schema_ir_hash: String,
    schema_identity_domain: String,
}

impl HandleSchemaView {
    fn contract_digest(&self) -> SchemaContractDigest {
        use sha2::Digest;
        SchemaContractDigest {
            source_hash: format!("{:x}", sha2::Sha256::digest(self.source.as_bytes())),
            schema_ir_hash: self.schema_ir_hash.clone(),
            schema_identity_domain: self.schema_identity_domain.clone(),
            schema_identity_version: super::schema_state::SCHEMA_IDENTITY_VERSION,
        }
    }
}

/// Top-level handle to an Omnigraph database.
///
/// An Omnigraph is a Lance-native graph database with git-style branching.
/// It stores typed property graphs as per-type Lance datasets coordinated
/// through a Lance manifest table.
pub struct Omnigraph {
    root_uri: String,
    storage: Arc<dyn StorageAdapter>,
    /// Split Lance access context: data tables receive a graph-scoped cached
    /// session, while mutable control metadata uses a zero-cache session. Both
    /// share one process-wide object-store registry/client pool.
    lance_access: crate::lance_access::LanceAccessContext,
    /// The installed state of the bound branch: an immutable value readers
    /// load with no lock, replaced whole by `install_coordinator` once a
    /// publish or refresh has done its storage round trips on a clone.
    coordinator: Arc<ArcSwap<GraphCoordinator>>,
    table_store: TableStore,
    runtime_cache: RuntimeCache,
    /// Warm change-feed cut for this handle's bound branch. A cut (head,
    /// witness, genesis, lineage projection, forward child index) is a PURE
    /// projection of `__manifest`, so it is exactly valid while the manifest
    /// incarnation is unchanged — including the named ref's captured
    /// BranchIdentifier, which distinguishes same-source delete/recreate — the
    /// same probe the warm poll already pays.
    /// Without this, every poll re-cloned the full commit map and re-walked to
    /// genesis: O(total history) CPU/allocation per poll even when caught up.
    /// Keyed by the incarnation; a stale entry misses and rebuilds, so this is
    /// a non-authoritative hint per invariant 15.
    feed_cut_cache: tokio::sync::RwLock<
        Option<(
            crate::db::manifest::ManifestIncarnation,
            Arc<crate::changes::feed::ChangeFeedCut>,
        )>,
    >,
    /// Per-graph read caches: one shared Lance `Session` plus the held-`Dataset`
    /// handle cache, handed to live-Branch-read snapshots (via
    /// `resolved_target`) so table opens reuse handles (0 IO on a warm repeat)
    /// and one session. Invalidated alongside `runtime_cache` on branch switch /
    /// refresh — hygiene only; version-in-key carries correctness.
    read_caches: Arc<crate::runtime_cache::ReadCaches>,
    /// Read-heavy source + catalog projection of the durable schema contract.
    /// One ArcSwap keeps both values coherent for concurrent readers. The
    /// accepted IR hash is the refresh fence: unlike source bytes, it changes
    /// when a drop/re-add returns to the same names with new identities.
    schema_view: Arc<ArcSwap<HandleSchemaView>>,
    /// Root-scoped writer queues shared by every `Omnigraph` handle for this
    /// canonical local root identity (or opaque remote URI) in the process.
    /// Reachable from engine internals
    /// (mutation finalize, schema_apply, branch_merge, ensure_indices, fork
    /// paths, and the open-time staged-contract pass). Sharing across
    /// independently opened handles is required because ref deletion is
    /// destructive.
    write_queue: Arc<crate::db::write_queue::WriteQueueManager>,
    /// One hot non-bound authority coordinator, shared by merge preparation
    /// and branch-source capture, so repeated operations stop paying a fresh
    /// open with a full O(history) `__manifest` scan.
    /// Each use revalidates with the
    /// manifest-incarnation probe (the same currency the bound-branch fast
    /// path trusts, including the BranchIdentifier delete/recreate fence)
    /// and refreshes via the incremental projection fold — provably current
    /// or full read. Entries are evicted on refresh failure and purged on
    /// branch delete. Capacity is deliberately one: the handle's bound
    /// coordinator is the common target and retaining one counterpart covers
    /// that hot shape without multiplying complete lineage by live branches.
    /// A merge between two non-bound branches temporarily references both
    /// complete maps through O(1)-to-clone immutable snapshots, but persists
    /// only the most recently used coordinator. A non-bound publisher
    /// may take the exact captured target view from this slot as its starting
    /// state; its independent fresh graph-head CAS remains authoritative. A
    /// successful publish returns the updated coordinator, while failure drops
    /// the taken view so the next capture starts fresh.
    /// The mutex serializes a capture's selection and read of the entry, but
    /// a miss opens the branch's coordinator with the mutex released: the
    /// schema gate is shared by merges and branch captures, so holding it
    /// across that open would make captures on different branches wait out
    /// each other's full open. Two captures that miss on the same branch
    /// open it twice; the entry is a hint either way.
    merge_authority_cache: tokio::sync::Mutex<Option<(String, GraphCoordinator)>>,
    /// The settled commits this handle has read from `__history`, shared by
    /// every coordinator it opens. Only an operation that asks for history
    /// fills it.
    history: crate::db::commit_graph::HistoryCache,
    /// Optional policy checker for engine-layer enforcement (MR-722).
    /// `None` = no enforcement; mutating methods are unconditionally
    /// allowed (this is the embedded/dev default). `Some` = every
    /// mutating method calls `self.enforce(action, scope, actor)` at
    /// entry; denial returns `OmniError::Policy`.
    ///
    /// Per chassis design (see `omnigraph_policy::PolicyChecker`), the
    /// trait surface is deliberately coarse — action × scope × actor.
    /// Per-row / per-type / per-column scope lives at the query layer
    /// (MR-725), which extends the same trait with a different method.
    /// Don't be tempted to add per-row enforcement here.
    ///
    /// Set via `with_policy(checker)` after construction: the server,
    /// cluster deployment and the CLI's writable opener of a cluster graph
    /// install the policy the applied revision binds to the graph.
    policy: Option<Arc<dyn omnigraph_policy::PolicyChecker>>,
    /// Lazily-built, reused-across-queries embedding client. Built on the first
    /// `nearest($v, "string")` that needs server-side embedding (so a graph that
    /// never embeds needs no provider key), then shared by every later query —
    /// avoids the per-query `from_env()` rebuild and keeps the provider HTTP
    /// connection pool warm. `OnceCell` guarantees a single initialization.
    embedding: Arc<tokio::sync::OnceCell<crate::embedding::EmbeddingClient>>,
    /// Optional pre-resolved embedding config (RFC-012 Phase 5), injected from an
    /// applied cluster `providers.embedding` profile via [`Omnigraph::with_embedding_config`].
    /// When set, the embedding cell builds its client from this instead of
    /// `EmbeddingClient::from_env()`; `None` keeps the env fallback.
    embedding_config: Option<Arc<crate::embedding::EmbeddingConfig>>,
}

/// Whether open checks write capability and refuses legacy recovery sidecars.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    /// Check write capability and legacy recovery. Default for `Omnigraph::open`.
    ReadWrite,
    /// Perform no open-time writes. Use for read-only consumers via
    /// [`Omnigraph::open_read_only`].
    ReadOnly,
}

/// Options for [`Omnigraph::init_with_options`].
/// Both modes refuse an existing `__manifest` and preserve orphan objects.
#[derive(Debug, Clone, Copy, Default)]
pub struct InitOptions {
    /// Request force-init admission; existing graph authority still refuses.
    pub force: bool,
}

decide_seam! {
    /// Branch delete holds the schema, target-branch, and fresh-catalog table
    /// envelope, before the native manifest-ref mutation.
    pub static BRANCH_DELETE_POST_TABLE_GATES = ("branch_delete.post_table_gates", BranchDelete, [Fail]);
}

decide_seam! {
    /// Before native branch control acquires its schema, branch and table gates.
    pub static BRANCH_CONTROL_PRE_GATES = ("branch_control.pre_gates", AnyWrite, [Fail]);
}

decide_seam! {
    /// A change-feed poll has captured its cut, but has not reopened any
    /// commit's per-branch manifest snapshot yet. Tests delete and recreate a
    /// named branch here to prove the poll fails closed rather than emitting the
    /// replacement branch's rows under the captured commit's label.
    pub static CHANGE_FEED_POST_CAPTURE = ("change_feed.post_capture", Unreachable, [Fail]);
}

decide_seam! {
    /// Reload owns the schema gate and is about to read/publish one contract view.
    pub static SCHEMA_RELOAD_BEFORE_CONTRACT_READ = ("schema_reload.before_contract_read", Unreachable, [Fail]);
}

decide_seam! {
    /// Open owns the schema gate, after reading the row and before validating it.
    pub static OPEN_BEFORE_SCHEMA_CONTRACT_READ = ("open.before_schema_contract_read", Unreachable, [Fail]);
}

decide_seam! {
    /// `install_coordinator` starts a compare-and-swap round on the handle's
    /// coordinator pointer; a round past the first is one lost to another
    /// install, a wait of the CAS kind (`write_queue` §Gates).
    pub static GATE_COORDINATOR_CAS_ACQUIRE = ("gate.coordinator_cas.acquire", Unreachable, [Fail]);
}

decide_seam! {
    /// `install_coordinator`'s swap won: the coordinator pointer is `next`.
    pub static GATE_COORDINATOR_CAS_HOLD = ("gate.coordinator_cas.hold", Unreachable, [Fail]);
}

decide_seam! {
    /// `install_coordinator` refused the install (the binding moved to another
    /// branch, or `derived_from` was replaced and `next` does not supersede the
    /// installed state): the round's `acquire` ends with no `hold`.
    pub static GATE_COORDINATOR_CAS_REFUSED = ("gate.coordinator_cas.refused", Unreachable, [Fail]);
}

impl Omnigraph {
    /// Create a new graph at `uri` from schema source.
    ///
    /// Strict mode errors with [`OmniError::AlreadyInitialized`] if `uri`
    /// already holds `__manifest` or any schema artifact. Force is
    /// intentionally limited to orphan artifacts and refuses a root with an
    /// existing `__manifest`.
    ///
    /// Schema artifacts are removed only for failures proven to precede any
    /// physical graph initialization. A confirmed commit preserves them and
    /// reports a typed [`OmniError::InitializationCommitted`] if final
    /// validation fails; an acknowledgement-unknown physical outcome that
    /// cannot be authenticated reports
    /// [`OmniError::InitializationIndeterminate`] and fails closed.
    pub async fn init(uri: &str, schema_source: &str) -> Result<Self> {
        Self::init_with_options(uri, schema_source, InitOptions::default()).await
    }

    /// Create a new graph at `uri`, with explicit init-time options.
    ///
    /// See [`InitOptions`] for the safety contract — by default this
    /// behaves identically to [`Self::init`].
    pub async fn init_with_options(
        uri: &str,
        schema_source: &str,
        options: InitOptions,
    ) -> Result<Self> {
        Self::init_with_storage_impl(uri, schema_source, storage_for_uri(uri)?, options).await
    }

    /// Create a graph using an explicit captured storage provider.
    ///
    /// Admission, control objects and Lance data access retain this binding.
    pub async fn init_with_storage(
        uri: &str,
        schema_source: &str,
        storage: Arc<dyn StorageAdapter>,
        options: InitOptions,
    ) -> Result<Self> {
        Self::init_with_storage_impl(uri, schema_source, storage, options).await
    }

    /// Test-only: create a graph whose schema authority records the legacy
    /// system column vintage, producing physically legacy-shaped tables
    /// (`id`/`src`/`dst`). Exists so integration suites can exercise a real
    /// pre-RFC-0040 graph end to end.
    #[cfg(any(test, feature = "failpoints"))]
    pub async fn init_with_legacy_system_columns_for_tests(
        uri: &str,
        schema_source: &str,
    ) -> Result<Self> {
        Self::init_with_storage_for_vintage(
            uri,
            schema_source,
            storage_for_uri(uri)?,
            InitOptions::default(),
            true,
            None,
        )
        .await
    }

    async fn init_with_storage_impl(
        uri: &str,
        schema_source: &str,
        storage: Arc<dyn StorageAdapter>,
        options: InitOptions,
    ) -> Result<Self> {
        Self::init_with_storage_for_vintage(uri, schema_source, storage, options, false, None).await
    }

    async fn init_with_storage_for_vintage(
        uri: &str,
        schema_source: &str,
        storage: Arc<dyn StorageAdapter>,
        options: InitOptions,
        legacy_system_columns: bool,
        prepared: Option<&PreparedGraphCreate>,
    ) -> Result<Self> {
        let lance_access = crate::lance_access::LanceAccessContext::with_storage(storage.as_ref());
        let storage = crate::storage::decorate(storage);
        let root = normalize_root_uri(uri)?;
        let write_queue_identity = write_queue_root_identity(&root)?;
        let write_queue =
            crate::db::write_queue::WriteQueueManager::for_root(&write_queue_identity);

        preflight_init_target(&root, storage.as_ref(), options).await?;

        let system_columns = if legacy_system_columns {
            omnigraph_compiler::SYSTEM_COLUMNS_LEGACY
        } else {
            omnigraph_compiler::SYSTEM_COLUMNS_V3
        };
        let schema_ir = match prepared {
            Some(prepared) => prepared.validated_schema_ir()?,
            None => initial_schema_ir(
                schema_source,
                system_columns,
                SchemaIdentityDomain::from_ulid(crate::dst_ids::new_ulid()),
                legacy_system_columns,
            )?,
        };
        let accepted_schema_ir_hash = omnigraph_compiler::schema_ir_hash(&schema_ir)
            .map_err(|error| OmniError::manifest(error.to_string()))?;
        let schema_identity_domain = schema_ir.schema_identity_domain.as_str().to_string();
        let mut catalog = build_catalog_from_ir(&schema_ir)?;
        fixup_physical_schemas(&mut catalog)?;
        let manifest_contract = render_schema_contract(&schema_ir, schema_source)?;
        if prepared.is_some() {
            prepared_create::require_empty_create_target(&root, storage.as_ref()).await?;
        }
        verify_local_create_if_absent(&root, storage.as_ref()).await?;
        let init_claim = acquire_init_claim(&root, storage.as_ref(), prepared).await?;
        if let Err(err) = preflight_init_target(&root, storage.as_ref(), options).await {
            best_effort_release_init_claim(&init_claim, storage.as_ref()).await;
            return Err(err);
        }

        let genesis_attempt = match prepared
            .map(|prepared| Ok(prepared.genesis().clone()))
            .unwrap_or_else(|| GenesisManifestAttempt::mint(catalog.system_columns))
        {
            Ok(attempt) => attempt,
            Err(err) => {
                best_effort_release_init_claim(&init_claim, storage.as_ref()).await;
                return Err(err);
            }
        };

        let coordinator = match init_commit_phase(
            &root,
            &manifest_contract,
            &catalog,
            &lance_access.control_session(),
            &genesis_attempt,
        )
        .await
        {
            Ok(dataset) => {
                let result = init_post_commit_checks(&root, dataset, &schema_ir, &storage).await;
                best_effort_release_init_claim(&init_claim, storage.as_ref()).await;
                match result {
                    Ok(coordinator) => coordinator,
                    Err(source) => {
                        return Err(OmniError::InitializationCommitted {
                            uri: root.clone(),
                            source: Box::new(source),
                        });
                    }
                }
            }
            Err(source) => {
                let probe = GraphCoordinator::open_exact_genesis_with_storage(
                    &root,
                    &genesis_attempt,
                    Arc::clone(&storage),
                    &lance_access.control_session(),
                )
                .await;
                let coordinator = match probe {
                    Ok(coordinator) => coordinator,
                    Err(probe) => {
                        // The claim deliberately remains durable. Releasing it
                        // would let force init overwrite a contract whose
                        // physical outcome is still unknown.
                        return Err(OmniError::InitializationIndeterminate {
                            uri: root.clone(),
                            source: Box::new(source),
                            probe: Box::new(probe),
                        });
                    }
                };

                let result = finish_init_coordinator(coordinator, &schema_ir).await;
                best_effort_release_init_claim(&init_claim, storage.as_ref()).await;
                match result {
                    Ok(coordinator) => coordinator,
                    Err(validation) => {
                        return Err(OmniError::InitializationCommitted {
                            uri: root.clone(),
                            source: Box::new(validation),
                        });
                    }
                }
            }
        };

        let session = lance_access.data_session();
        let catalog = Arc::new(catalog);
        let read_caches = Arc::new(crate::runtime_cache::ReadCaches {
            session: Arc::clone(&session),
            handles: Arc::new(crate::runtime_cache::TableHandleCache::default()),
            accepted_catalog: crate::runtime_cache::AcceptedCatalogMemo::default(),
            compiled_queries: crate::runtime_cache::CompiledQueryCache::default(),
        });
        read_caches.accepted_catalog.memoize(
            coordinator.snapshot(),
            manifest_contract,
            Arc::clone(&catalog),
        );
        Ok(Self {
            root_uri: root.clone(),
            storage,
            lance_access,
            history: coordinator.history().clone(),
            coordinator: Arc::new(ArcSwap::from_pointee(coordinator)),
            // The graph-scoped data session keeps table metadata/index caches
            // warm across reads, writes, and maintenance. Mutable control
            // metadata uses the context's separate zero-cache session; both
            // sessions reuse the process-wide object-store registry.
            table_store: TableStore::new(&root, session),
            runtime_cache: RuntimeCache::default(),
            feed_cut_cache: tokio::sync::RwLock::new(None), // forbidden-api-allow: a cache held across no round trip, not a gate (write_queue §Gates)
            read_caches,
            schema_view: Arc::new(ArcSwap::from_pointee(HandleSchemaView {
                catalog,
                source: Arc::new(schema_source.to_string()),
                schema_ir_hash: accepted_schema_ir_hash,
                schema_identity_domain,
            })),
            write_queue,
            merge_authority_cache: tokio::sync::Mutex::new(None), // forbidden-api-allow: a cache held across no round trip, not a gate (write_queue §Gates)
            policy: None,
            embedding: Arc::new(tokio::sync::OnceCell::new()),
            embedding_config: None,
        })
    }

    /// Open an existing graph (read-write).
    ///
    /// Opens `__manifest`, reads the `schema_contract` row of its version and
    /// builds the catalog from it. See [`OpenMode`] for admission checks.
    pub async fn open(uri: &str) -> Result<Self> {
        Self::open_with_storage_and_mode(uri, storage_for_uri(uri)?, OpenMode::ReadWrite).await
    }

    /// Bind a freshly opened graph to its cluster ledger generation. All branch
    /// coordinators and write attempts opened by this handle inherit the binding.
    /// The embedding host is trusted to own the graph's storage and supply its
    /// verified ledger generation. Cluster clients use `ClusterAdmission::bind_graph`;
    /// generations supplied in client requests confer no ownership.
    pub fn with_writer_admission(mut self, generation: u64) -> Self {
        let coordinator = self
            .coordinator
            .load()
            .capture_for_branch_control()
            .with_writer_admission(Some(generation));
        self.coordinator = Arc::new(ArcSwap::from_pointee(coordinator));
        *self.merge_authority_cache.get_mut() = None;
        self
    }

    /// The admission captured by a managed handle. Standalone opens have none.
    pub fn writer_admission(&self) -> Option<u64> {
        self.coordinator.load().writer_admission()
    }

    /// Open within a caller-owned storage lifetime, including all Lance writes.
    pub async fn open_with_io_scope(
        uri: &str,
        scope: crate::storage::StorageIoScope,
    ) -> Result<Self> {
        let storage = crate::storage::storage_for_uri_scoped(uri, scope)?;
        Self::open_with_storage_and_mode(uri, storage, OpenMode::ReadWrite).await
    }

    /// Open a shallow clone of the graph at `base_uri`, rooted at `root_uri`
    /// (`docs/rfcs/2026-11-10-graph-shallow-clone.md`): the clone starts with
    /// every branch, version, commit and index of the base, every write lands
    /// under `root_uri`, and the base is never written. Both are local
    /// directories or `s3://` prefixes of one endpoint, and `root_uri` is an
    /// empty root or a clone root a previous open built. A caller that wraps storage builds
    /// it with [`crate::storage::storage_read_through`] and opens with
    /// [`Self::open_with_storage`], as the benchmark harness does to count
    /// store calls.
    pub async fn open_clone(base_uri: &str, root_uri: &str) -> Result<Self> {
        let storage = crate::storage::storage_read_through(base_uri, root_uri).await?;
        Self::open_with_storage_and_mode(root_uri, storage, OpenMode::ReadWrite).await
    }

    /// Open an existing graph for read-only consumers (NDJSON export,
    /// `commit list`, etc.). Performs no open-time writes — see [`OpenMode`].
    pub async fn open_read_only(uri: &str) -> Result<Self> {
        Self::open_with_storage_and_mode(uri, storage_for_uri(uri)?, OpenMode::ReadOnly).await
    }

    /// Whether a graph exists at `uri`: `false` only when Lance finds no
    /// `__manifest` dataset at the root. Every other failure is the error, so
    /// a manifest that names a missing object or a missing ref never reads as
    /// an absent graph, although an open reports both with the same storage
    /// kind. Opens the latest `__manifest` version and drops it; it reads no
    /// graph state and writes nothing.
    ///
    /// This is a point-in-time observation: a graph created or removed
    /// afterwards changes what a later open finds.
    pub async fn exists(uri: &str) -> Result<bool> {
        Self::exists_with_storage(uri, storage_for_uri(uri)?).await
    }

    /// [`Self::exists`] through the caller's explicit storage binding, the
    /// binding a following [`Self::open_read_only_with_storage`] uses.
    pub async fn exists_with_storage(uri: &str, storage: Arc<dyn StorageAdapter>) -> Result<bool> {
        let lance_access = crate::lance_access::LanceAccessContext::with_storage(storage.as_ref());
        let root = normalize_root_uri(uri)?;
        let manifest = crate::instrumentation::open_dataset_if_present(
            &crate::db::manifest::manifest_uri(&root),
            Some(&lance_access.control_session()),
            crate::instrumentation::manifest_wrapper(),
        )
        .await?;
        Ok(manifest.is_some())
    }

    /// Observe that no legacy recovery sidecar is present.
    /// Performs no graph open, recovery, cleanup, or object-body reads. Any
    /// pending JSON, including malformed or unsupported sidecars, refuses.
    /// Listing refuses beyond one matching file, 1,024 unrelated entries or
    /// 128 KiB of URI bytes.
    ///
    /// This is a point-in-time observation under the process-local schema gate,
    /// not writer exclusion or a transferable recovery capability. Callers must
    /// retain their existing writer exclusion through any subsequent effect.
    pub async fn ensure_no_pending_recovery(uri: &str) -> Result<()> {
        Self::ensure_no_pending_recovery_with_storage(uri, storage_for_uri(uri)?).await
    }

    pub async fn ensure_no_pending_recovery_with_storage(
        uri: &str,
        storage: Arc<dyn StorageAdapter>,
    ) -> Result<()> {
        let root = normalize_root_uri(uri)?;
        let identity = write_queue_root_identity(&root)?;
        let queues = crate::db::write_queue::WriteQueueManager::for_root(&identity);
        let _schema_gate = queues.acquire_schema_shared().await?;
        crate::db::legacy_sidecars::refuse_pending_recovery(&root, storage.as_ref()).await
    }

    /// Whether the selected graph-manifest dataset references files outside
    /// its own root through Lance `base_paths`.
    ///
    /// This is relocation audit evidence. A copied graph is self-contained
    /// only when this returns false and every pinned user dataset reports
    /// [`SnapshotDataset::has_external_base_paths`](crate::db::SnapshotDataset::has_external_base_paths)
    /// as false.
    pub async fn manifest_has_external_base_paths(&self, branch: Option<&str>) -> Result<bool> {
        crate::db::manifest::manifest_has_external_base_paths_with_session(
            &self.root_uri,
            branch,
            &self.control_session(),
        )
        .await
    }

    /// Open with a caller-supplied [`StorageAdapter`]. Used by init/test paths
    /// and by embedding/test consumers that wrap storage (e.g. a counting
    /// decorator for IO-budget tests). Defaults to `OpenMode::ReadWrite`.
    pub async fn open_with_storage(uri: &str, storage: Arc<dyn StorageAdapter>) -> Result<Self> {
        Self::open_with_storage_and_mode(uri, storage, OpenMode::ReadWrite).await
    }

    /// Read-only open retaining the caller's explicit storage binding.
    pub async fn open_read_only_with_storage(
        uri: &str,
        storage: Arc<dyn StorageAdapter>,
    ) -> Result<Self> {
        Self::open_with_storage_and_mode(uri, storage, OpenMode::ReadOnly).await
    }

    pub(crate) async fn open_with_storage_and_mode(
        uri: &str,
        storage: Arc<dyn StorageAdapter>,
        mode: OpenMode,
    ) -> Result<Self> {
        let lance_access = crate::lance_access::LanceAccessContext::with_storage(storage.as_ref());
        let storage = crate::storage::decorate(storage);
        let root = normalize_root_uri(uri)?;
        let write_queue_identity = write_queue_root_identity(&root)?;
        let write_queue =
            crate::db::write_queue::WriteQueueManager::for_root(&write_queue_identity);
        // Refuse a `__manifest` this binary cannot serve before the coordinator
        // reads any branch state — newer than CURRENT (an old binary must not
        // silently misread a newer graph) or below MIN_SUPPORTED (an older
        // storage format this binary does not read — rebuild via export/import).
        // Both open modes refuse: there is no in-place migration, and the check is
        // a stamp read with no object-store writes, so it is safe under ReadOnly.
        let control_session = lance_access.control_session();
        let prepared = crate::db::manifest::ManifestCoordinator::prepare_open_with_contract(
            &root,
            &control_session,
        )
        .await?;
        let schema_contract_guard = write_queue.acquire_schema_exclusive().await?;
        let (coordinator, contract) =
            GraphCoordinator::open_with_contract(&root, Arc::clone(&storage), prepared).await?;
        crate::db::schema_state::refuse_unsupported_schema_versions(&contract.ir)?;
        validate_schema_contract_row(&contract)?;
        if matches!(mode, OpenMode::ReadWrite) {
            verify_local_create_if_absent(&root, storage.as_ref()).await?;
        }
        if matches!(mode, OpenMode::ReadWrite) {
            crate::db::legacy_sidecars::refuse_legacy_sidecars(
                &root,
                storage.as_ref(),
                "read-write open",
            )
            .await?;
        }
        fail(&OPEN_BEFORE_SCHEMA_CONTRACT_READ)?;
        let (accepted_ir, accepted_state) = validate_schema_contract_row(&contract)?;
        validate_schema_ir_against_snapshot(&accepted_ir, &coordinator.snapshot())?;
        let schema_identity_domain = accepted_ir.schema_identity_domain.as_str().to_string();
        let mut catalog = build_catalog_from_ir(&accepted_ir)?;
        fixup_physical_schemas(&mut catalog)?;

        let session = lance_access.data_session();
        let catalog = Arc::new(catalog);
        let schema_source = Arc::new(contract.source.clone());
        let read_caches = Arc::new(crate::runtime_cache::ReadCaches {
            session: Arc::clone(&session),
            handles: Arc::new(crate::runtime_cache::TableHandleCache::default()),
            accepted_catalog: crate::runtime_cache::AcceptedCatalogMemo::default(),
            compiled_queries: crate::runtime_cache::CompiledQueryCache::default(),
        });
        read_caches.accepted_catalog.memoize(
            coordinator.snapshot(),
            contract,
            Arc::clone(&catalog),
        );
        let db = Self {
            root_uri: root.clone(),
            storage,
            lance_access,
            history: coordinator.history().clone(),
            coordinator: Arc::new(ArcSwap::from_pointee(coordinator)),
            // The graph-scoped data session keeps table metadata/index caches
            // warm across reads, writes, and maintenance. Mutable control
            // metadata uses the context's separate zero-cache session; both
            // sessions reuse the process-wide object-store registry.
            table_store: TableStore::new(&root, session),
            runtime_cache: RuntimeCache::default(),
            feed_cut_cache: tokio::sync::RwLock::new(None), // forbidden-api-allow: a cache held across no round trip, not a gate (write_queue §Gates)
            read_caches,
            schema_view: Arc::new(ArcSwap::from_pointee(HandleSchemaView {
                catalog,
                source: schema_source,
                schema_ir_hash: accepted_state.schema_ir_hash,
                schema_identity_domain,
            })),
            write_queue,
            merge_authority_cache: tokio::sync::Mutex::new(None), // forbidden-api-allow: a cache held across no round trip, not a gate (write_queue §Gates)
            policy: None,
            embedding: Arc::new(tokio::sync::OnceCell::new()),
            embedding_config: None,
        };
        // The returned handle now owns one coherent schema source/catalog view.
        // Release only after both have been installed in the new object.
        drop(schema_contract_guard);
        Ok(db)
    }

    /// Returns an `Arc<Catalog>` snapshot. Cheap clone of the current
    /// catalog pointer; callers can hold the returned `Arc` across awaits
    /// without blocking concurrent `apply_schema`.
    pub fn catalog(&self) -> Arc<Catalog> {
        Arc::clone(&self.schema_view.load().catalog)
    }

    /// The catalog a read query on `target` type-checks against: the
    /// accepted one on a branch, and at an explicit commit the current
    /// schema as that commit holds it ([`Catalog::at_commit`]), whose
    /// [`Catalog::historical`] names the commit.
    pub async fn query_catalog(&self, target: impl Into<ReadTarget>) -> Result<Arc<Catalog>> {
        self.capture_query_view(target)
            .await
            .map(|(_, catalog)| catalog)
    }

    /// Returns an `Arc<String>` snapshot of the schema source.
    pub fn schema_source(&self) -> Arc<String> {
        Arc::clone(&self.schema_view.load().source)
    }

    /// Return the source and identity digest from one coherent handle-local
    /// accepted schema view, including when the graph has named branches.
    /// This does not refresh storage; callers comparing current durable
    /// authority must open or refresh under their writer-exclusion boundary.
    pub fn schema_contract_digest(&self) -> SchemaContractDigest {
        self.schema_view.load().contract_digest()
    }

    /// Publish one coherent handle-local projection after the durable schema
    /// contract is live. The catalog must be bound to the exact accepted IR;
    /// source, catalog, hash, and domain then move through one ArcSwap.
    pub(crate) fn store_schema_view(
        &self,
        catalog: Catalog,
        schema_source: String,
        accepted_ir: &SchemaIR,
    ) -> Result<()> {
        let schema_ir_hash = omnigraph_compiler::schema_ir_hash(accepted_ir)
            .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
        let catalog_ir = catalog.bound_schema_ir().ok_or_else(|| {
            OmniError::manifest_internal(
                "cannot publish an identity-unbound runtime catalog".to_string(),
            )
        })?;
        let catalog_ir_hash = omnigraph_compiler::schema_ir_hash(catalog_ir)
            .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
        if catalog_ir_hash != schema_ir_hash {
            return Err(OmniError::manifest_internal(
                "cannot publish a runtime catalog bound to a different accepted SchemaIR"
                    .to_string(),
            ));
        }
        self.schema_view.store(Arc::new(HandleSchemaView {
            catalog: Arc::new(catalog),
            source: Arc::new(schema_source),
            schema_ir_hash,
            schema_identity_domain: accepted_ir.schema_identity_domain.as_str().to_string(),
        }));
        Ok(())
    }

    pub fn uri(&self) -> &str {
        &self.root_uri
    }

    /// Install a policy checker for engine-layer enforcement (MR-722).
    /// Builder-style setter — consumes `self`, returns `Self`. Calling
    /// this on a `Omnigraph` previously without policy enables
    /// `enforce()` to fire at every mutating engine method that's been
    /// wired to call it (currently `apply_schema_as`; PR #3 fans out to
    /// the remaining writers).
    ///
    /// Embedded callers that don't care about authorization should
    /// just not call this. Server / CLI callers that have loaded a
    /// `PolicyEngine` from `policy.yaml` pass it here.
    pub fn with_policy(mut self, checker: Arc<dyn omnigraph_policy::PolicyChecker>) -> Self {
        self.policy = Some(checker);
        self
    }

    /// Install the immutable graph-level external Blob ingress policy.
    ///
    /// The default on every initialized or opened handle is deny. This
    /// consuming builder validates deserialized configuration before replacing
    /// that default, so no writer can observe a partially configured policy.
    /// A policy with a base that overlaps this handle's own graph root is
    /// refused at install: ingress would otherwise copy the graph's manifest
    /// and table bytes into cells readable as ordinary Blob values. This
    /// install checks no other root. Cluster `validate`, `plan` and `apply`
    /// compare every base in every scope with the cluster storage root, which
    /// holds every graph and the ledger. Serve boot compares only the
    /// server-safe projection of each applied policy with that root, so an
    /// applied `embedded_only` base is not checked at boot.
    pub fn with_external_blob_policy(
        mut self,
        policy: crate::blob::ExternalBlobPolicy,
    ) -> Result<Self> {
        self.table_store = self.table_store.with_external_blob_policy(policy)?;
        Ok(self)
    }

    /// Probe one `load csv` source under this handle's external Blob policy:
    /// the authorization, the `HEAD` and one `GET` of the first byte that a
    /// load of it would start with, as [`ExternalSourceProbe`] reports them.
    /// No payload is parsed and the graph is untouched.
    pub async fn probe_external_source(&self, uri: &str) -> ExternalSourceProbe {
        self.table_store.probe_external_source(uri).await
    }

    /// Policy-aware Blob materializer for internal rewrite/merge paths that
    /// must carry the graph policy and shared Lance object-store registry.
    pub(crate) fn blob_materializer(&self) -> crate::table_store::TableStore {
        self.table_store.clone()
    }

    /// The lazily-initialized, reused-across-queries embedding client cell
    /// (see the `embedding` field doc). The query executor resolves the client
    /// through this on the first `nearest($v, "string")` that needs embedding.
    pub(crate) fn embedding_cell(
        &self,
    ) -> &tokio::sync::OnceCell<crate::embedding::EmbeddingClient> {
        &self.embedding
    }

    /// Install a pre-resolved embedding config (RFC-012 Phase 5). Builder-style,
    /// mirroring [`Omnigraph::with_policy`]: a graph served from a cluster
    /// embedding provider profile injects it here; an embedded/CLI caller that doesn't
    /// call this keeps the `EmbeddingClient::from_env()` fallback.
    pub fn with_embedding_config(mut self, config: Arc<crate::embedding::EmbeddingConfig>) -> Self {
        self.embedding_config = Some(config);
        self
    }

    /// Prepare an immutable runtime view over this handle's existing owner.
    ///
    /// No storage is opened or written. The coordinator, schema authority,
    /// writer gates and Lance sessions remain shared; policy, embedding client
    /// and external Blob admission belong to the returned view. A serving
    /// caller must drain the old view before admitting requests on this one.
    /// Existing views deliberately retain their original authorization.
    pub fn with_runtime_bindings(
        &self,
        policy: Option<Arc<dyn omnigraph_policy::PolicyChecker>>,
        embedding_config: Option<Arc<crate::embedding::EmbeddingConfig>>,
        external_blob_policy: crate::blob::ExternalBlobPolicy,
    ) -> Result<Self> {
        let table_store = self
            .table_store
            .clone()
            .with_external_blob_policy(external_blob_policy)?;
        Ok(Self {
            root_uri: self.root_uri.clone(),
            storage: Arc::clone(&self.storage),
            lance_access: self.lance_access.clone(),
            coordinator: Arc::clone(&self.coordinator),
            table_store,
            runtime_cache: RuntimeCache::default(),
            feed_cut_cache: tokio::sync::RwLock::new(None), // forbidden-api-allow: a cache held across no round trip, not a gate (write_queue §Gates)
            read_caches: Arc::clone(&self.read_caches),
            schema_view: Arc::clone(&self.schema_view),
            write_queue: Arc::clone(&self.write_queue),
            merge_authority_cache: tokio::sync::Mutex::new(None), // forbidden-api-allow: a cache held across no round trip, not a gate (write_queue §Gates)
            history: self.history.clone(),
            policy,
            embedding: Arc::new(tokio::sync::OnceCell::new()),
            embedding_config,
        })
    }

    /// Whether two immutable runtime views share the same engine owner.
    /// Equal root strings alone do not establish this relationship.
    pub fn shares_runtime_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.coordinator, &other.coordinator)
            && Arc::ptr_eq(&self.write_queue, &other.write_queue)
    }

    /// The injected embedding config, if any (see the `embedding_config` field).
    pub(crate) fn embedding_config_ref(&self) -> Option<&crate::embedding::EmbeddingConfig> {
        self.embedding_config.as_deref()
    }

    /// Engine-layer policy enforcement gate (MR-722 chassis core).
    ///
    /// * If no policy is installed → no-op (returns `Ok(())`).
    /// * If policy is installed AND actor is None → denial naming the
    ///   action. A direct CLI write on a cluster graph with a policy and
    ///   no `--as` reaches this, as does any embedder that names no
    ///   actor: no actor is never a bypass.
    /// * If policy is installed AND actor is Some → call
    ///   `PolicyChecker::check(action, scope, actor)`; map denial /
    ///   internal failure to `OmniError::Policy(...)`.
    ///
    /// Before any of these, a branch name in `scope` that is not canonical is
    /// refused as a bad request: the decision judges the name as written, and
    /// the writer then opens that same name.
    pub(crate) fn enforce(
        &self,
        action: omnigraph_policy::PolicyAction,
        scope: &omnigraph_policy::ResourceScope,
        actor: Option<&str>,
    ) -> Result<()> {
        let (branch, target_branch) = scope.to_branch_pair();
        for name in [branch, target_branch].into_iter().flatten() {
            ensure_canonical_branch_name(name)?;
        }
        let Some(checker) = self.policy.as_ref() else {
            return Ok(());
        };
        let Some(actor) = actor else {
            return Err(OmniError::Policy(format!(
                "policy denied action '{action}': a policy is installed and the request names \
                 no actor"
            )));
        };
        checker
            .check(action, scope, actor)
            .map_err(|err| OmniError::Policy(err.to_string()))
    }

    /// Validate the contract of the manifest version this handle's coordinator
    /// holds: a memo hit is a contract validated when it was built; a miss reads
    /// the row once.
    pub(crate) async fn ensure_schema_state_valid(&self) -> Result<()> {
        let snapshot = self.coordinator.load_full().snapshot();
        self.accepted_catalog_for_snapshot(&snapshot)
            .await
            .map(|_| ())
    }

    /// Load one operation-local catalog for the manifest version this handle's
    /// coordinator holds while the caller holds the root schema gate.
    ///
    /// Long-lived handles intentionally keep a warm ArcSwap catalog, so this
    /// capture, not `self.catalog()`, is what maintenance plans against. The
    /// caller MUST already hold a schema permit (either side); this helper does
    /// not acquire one because the gate is non-reentrant on one task.
    pub(crate) async fn load_accepted_catalog_with_schema_gate_held(&self) -> Result<Arc<Catalog>> {
        Ok(self.load_accepted_view_with_schema_gate_held().await?.0)
    }

    /// The accepted catalog and the live view of the current branch it was
    /// accepted against.
    async fn load_accepted_view_with_schema_gate_held(&self) -> Result<(Arc<Catalog>, Snapshot)> {
        let current_branch = self
            .coordinator
            .load_full()
            .current_branch()
            .unwrap_or("main")
            .to_string();
        let snapshot = self
            .resolve_target_inner(&ReadTarget::branch(current_branch))
            .await?
            .snapshot;
        let (catalog, _) = self.accepted_catalog_for_snapshot(&snapshot).await?;
        validate_bound_catalog_against_snapshot(&catalog, &snapshot)?;
        Ok((catalog, snapshot))
    }

    /// Accept the contract bytes in this snapshot before reusing its catalog.
    pub(crate) async fn accepted_catalog_for_snapshot(
        &self,
        snapshot: &Snapshot,
    ) -> Result<(Arc<Catalog>, SchemaContractIdentity)> {
        let accepted = self.accepted_schema_for_snapshot(snapshot).await?;
        Ok((Arc::clone(&accepted.catalog), accepted.identity.clone()))
    }

    async fn accepted_schema_for_snapshot(
        &self,
        snapshot: &Snapshot,
    ) -> Result<Arc<crate::runtime_cache::AcceptedCatalogEntry>> {
        let identity = snapshot_contract_identity(snapshot)?;
        let previous = self.read_caches.accepted_catalog.current();
        if let Some(entry) = &previous
            && entry.identity == identity
            && entry.snapshot.same_manifest_image(snapshot)
        {
            return Ok(Arc::clone(entry));
        }
        let row = self.read_schema_contract_row_for(snapshot).await?;
        let catalog = if let Some(entry) = &previous
            && entry.identity == identity
            && entry.row == row
        {
            Arc::clone(&entry.catalog)
        } else {
            let (schema_ir, loaded_identity) = validate_schema_contract_row(&row)?;
            if loaded_identity != identity {
                return Err(OmniError::manifest(
                    "loaded schema contract differs from captured snapshot identity",
                ));
            }
            if let Some(entry) = &previous
                && entry.identity == identity
            {
                Arc::clone(&entry.catalog)
            } else {
                let mut catalog = build_catalog_from_ir(&schema_ir)?;
                fixup_physical_schemas(&mut catalog)?;
                crate::instrumentation::record_catalog_build();
                Arc::new(catalog)
            }
        };
        Ok(self
            .read_caches
            .accepted_catalog
            .memoize(snapshot.clone(), row, catalog))
    }

    /// Read the schema contract captured with this snapshot, using the bound
    /// coordinator only when it holds the same manifest image.
    /// A capture without retained content reads its pinned dataset.
    async fn read_schema_contract_row_for(&self, snapshot: &Snapshot) -> Result<SchemaContractRow> {
        {
            let coord = self.coordinator.load_full();
            if coord.snapshot().same_manifest_image(snapshot) {
                return coord.read_schema_contract().await;
            }
        }
        snapshot.read_schema_contract(self.uri()).await
    }

    /// Join a native branch control's catalog to its post-gate capture; a
    /// capture under another contract (an apply landed since the warm head)
    /// retakes the gates under that contract and must still probe current.
    async fn join_control_catalog_to_capture(
        &self,
        control_catalog: Arc<Catalog>,
        identity: &SchemaContractIdentity,
        branches: &[Option<String>],
        table_guards: Vec<crate::db::write_queue::QueueGuard>,
        captured: &GraphCoordinator,
        operation: &str,
    ) -> Result<(Arc<Catalog>, Vec<crate::db::write_queue::QueueGuard>)> {
        let captured_snapshot = captured.snapshot();
        let (captured_catalog, captured_identity) = self
            .accepted_catalog_for_snapshot(&captured_snapshot)
            .await?;
        validate_bound_catalog_against_snapshot(&captured_catalog, &captured_snapshot)?;
        if captured_identity == *identity {
            return Ok((control_catalog, table_guards));
        }
        drop(table_guards);
        let control_catalog = captured_catalog;
        let table_queue_keys = self.table_queue_keys_for_branches(branches, &control_catalog);
        let table_guards = self.write_queue().acquire_many(&table_queue_keys).await?;
        let held = captured.manifest_incarnation();
        if !captured.probe_latest_incarnation().await?.matches(&held) {
            return Err(OmniError::manifest_read_set_changed(
                format!("schema_contract:{operation}"),
                None,
                None,
            ));
        }
        Ok((control_catalog, table_guards))
    }

    /// The per-graph read caches (`ReadCaches`): table handles, the accepted
    /// catalog memo, and the compiled-query cache.
    pub(crate) fn read_caches(&self) -> &Arc<crate::runtime_cache::ReadCaches> {
        &self.read_caches
    }

    pub async fn plan_schema(&self, desired_schema_source: &str) -> Result<SchemaMigrationPlan> {
        schema_apply::plan_schema(self, desired_schema_source).await
    }

    /// Describe schema evolution from one exact handle-local accepted contract.
    /// This performs no storage I/O or gate acquisition. It is advisory: branch,
    /// physical and current durable eligibility are checked again before apply.
    pub fn plan_schema_at_contract(
        &self,
        desired_schema_source: &str,
        expected: &SchemaContractDigest,
    ) -> Result<SchemaMigrationPlan> {
        schema_apply::plan_schema_at_contract(self, desired_schema_source, expected)
    }

    pub async fn preview_schema_apply(
        &self,
        desired_schema_source: &str,
    ) -> Result<SchemaApplyPreview> {
        schema_apply::preview_schema_apply(self, desired_schema_source).await
    }

    pub async fn apply_schema(&self, desired_schema_source: &str) -> Result<SchemaApplyResult> {
        self.apply_schema_as(desired_schema_source, None).await
    }

    /// Capture a serializable, exact-base schema intent without graph effects.
    /// The caller must durably retain it before invoking effects if interrupted
    /// outcomes must be reconciled. This does not reserve or fence the graph.
    pub async fn prepare_schema_apply_as(
        &self,
        desired_schema_source: &str,
        actor: Option<&str>,
    ) -> Result<PreparedSchemaApply> {
        self.prepare_schema_apply_with_plan_as(desired_schema_source, actor)
            .await
            .map(|(intent, _)| intent)
    }

    /// Return the migration preview and exact intent from the same accepted
    /// schema capture. The plan is descriptive; execution revalidates the intent.
    pub async fn prepare_schema_apply_with_plan_as(
        &self,
        desired_schema_source: &str,
        actor: Option<&str>,
    ) -> Result<(PreparedSchemaApply, SchemaMigrationPlan)> {
        schema_apply::prepare_schema_apply(self, desired_schema_source, actor).await
    }

    /// Execute an engine-issued intent against its exact captured authority.
    /// A stale intent refuses before effects; it is never silently rebased.
    pub async fn apply_prepared_schema_as(
        &self,
        prepared: &PreparedSchemaApply,
        actor: Option<&str>,
    ) -> Result<SchemaApplyResult> {
        schema_apply::apply_prepared_schema(self, prepared, actor).await
    }

    /// Read exact retained publication evidence, or revalidate a no-op's live
    /// authority. Missing evidence is unknown and never permits replay. This
    /// performs no writes and may be used on an `open_read_only` handle.
    pub async fn reconcile_schema_apply_as(
        &self,
        prepared: &PreparedSchemaApply,
        actor: Option<&str>,
    ) -> Result<SchemaApplyReconciliation> {
        schema_apply::reconcile_schema_apply(self, prepared, actor).await
    }

    /// Issue a serializable neutral settlement intent without graph effects.
    /// Persist this token before settlement. Current policy authorizes its
    /// author independently from the actor of the original schema intent.
    pub async fn prepare_schema_settlement_as(
        &self,
        original: &PreparedSchemaApply,
        actor: Option<&str>,
    ) -> Result<PreparedSchemaSettlement> {
        schema_apply::prepare_schema_settlement(self, original, actor).await
    }

    /// Inspect the exact base and candidate of a stopped owner's persisted
    /// schema operation. Missing evidence returns `Unknown` without publishing.
    pub async fn inspect_prepared_schema_settlement_as(
        &self,
        original: &PreparedSchemaApply,
        settlement: &PreparedSchemaSettlement,
        actor: Option<&str>,
    ) -> Result<SchemaApplySettlement> {
        schema_apply::settle_prepared_schema(self, original, settlement, actor, false).await
    }

    /// Settle a stopped owner's original schema intent without replaying it.
    /// May publish the persisted neutral fence at the original candidate only.
    /// The caller must exclude cleanup/other writers and establish prior native
    /// and control-I/O quiescence. This grants no general runtime reuse proof.
    pub async fn settle_prepared_schema_as(
        &self,
        original: &PreparedSchemaApply,
        settlement: &PreparedSchemaSettlement,
        actor: Option<&str>,
    ) -> Result<SchemaApplySettlement> {
        schema_apply::settle_prepared_schema(self, original, settlement, actor, true).await
    }

    /// Apply a schema migration with an explicit actor for engine-layer
    /// policy enforcement (MR-722). When a `PolicyChecker` is installed
    /// via [`Self::with_policy`], this method calls `enforce(SchemaApply,
    /// Branch("main"), actor)` before any apply work happens. Denial
    /// returns `OmniError::Policy` and leaves the manifest untouched.
    ///
    /// The no-actor variant (`apply_schema`) passes `None` here. It works
    /// without a policy; if a policy IS installed and actor is None,
    /// enforcement intentionally fails to prevent
    /// silent-bypass-via-forgetting-the-actor footguns.
    pub async fn apply_schema_as(
        &self,
        desired_schema_source: &str,
        actor: Option<&str>,
    ) -> Result<SchemaApplyResult> {
        self.apply_schema_as_with_catalog_check(desired_schema_source, actor, |_| Ok(()))
            .await
    }

    /// Respell this graph's system columns in place; the storage layout is
    /// unchanged. The operation and its preflight live in `system_column_upgrade`
    /// (RFC 0040 step 3).
    pub async fn upgrade_system_columns(
        &self,
        options: SystemColumnUpgradeOptions,
    ) -> Result<SystemColumnUpgradeReport> {
        self.upgrade_system_columns_as(options, None).await
    }

    pub async fn upgrade_system_columns_as(
        &self,
        options: SystemColumnUpgradeOptions,
        actor: Option<&str>,
    ) -> Result<SystemColumnUpgradeReport> {
        system_column_upgrade::upgrade_system_columns(self, options, actor).await
    }

    pub async fn apply_schema_as_with_catalog_check<F>(
        &self,
        desired_schema_source: &str,
        actor: Option<&str>,
        validate_catalog: F,
    ) -> Result<SchemaApplyResult>
    where
        F: FnOnce(&Catalog) -> Result<()>,
    {
        schema_apply::apply_schema(self, desired_schema_source, actor, validate_catalog).await
    }

    /// Engine-facing trait surface around `TableStore`.
    ///
    /// This is the **only** accessor for engine code reaching into the
    /// storage layer. The trait's signatures use opaque `SnapshotHandle`
    /// / `StagedHandle` instead of leaking `lance::Dataset` /
    /// `lance::dataset::transaction::Transaction`, so newly-added engine
    /// call sites cannot drift the staged-write invariant by mistake
    /// (the trait's `stage_*` + `commit_staged` pair is the only way to
    /// land a write).
    pub(crate) fn storage(&self) -> &dyn crate::storage_layer::TableStorage {
        &self.table_store
    }

    pub(crate) fn control_session(&self) -> Arc<lance::session::Session> {
        self.lance_access.control_session()
    }

    /// Engine-level access to the object-store adapter (S3 / local fs).
    pub(crate) fn storage_adapter(&self) -> &dyn crate::storage::StorageAdapter {
        self.storage.as_ref()
    }

    /// A shared handle on the storage adapter, for work that must outlive the
    /// call that starts it.
    pub(crate) fn storage_adapter_handle(&self) -> Arc<dyn crate::storage::StorageAdapter> {
        Arc::clone(&self.storage)
    }

    /// Root-scoped writer queues (schema, branch, and `(table, branch)` gates).
    ///
    /// Engine-internal writers (mutation finalize, schema_apply,
    /// branch_merge, ensure_indices, and maintenance) reach the queue
    /// manager via this accessor. Independently
    /// opened handles whose local paths resolve to the same canonical root (or
    /// whose remote URIs match) return the same manager.
    /// Returns an `Arc` clone so callers can hold the manager across
    /// `&mut self` engine API boundaries.
    pub(crate) fn write_queue(&self) -> Arc<crate::db::write_queue::WriteQueueManager> {
        Arc::clone(&self.write_queue)
    }

    /// Engine-level access to the graph's normalized root URI.
    pub(crate) fn root_uri(&self) -> &str {
        &self.root_uri
    }

    /// The native Lance ref a logical branch currently resolves to.
    ///
    /// Served from the bound coordinator when it is on that branch; otherwise
    /// one branch-scoped open resolves it through the manifest ref registry.
    pub(crate) async fn native_branch_for(&self, branch: &str) -> Result<String> {
        {
            let coordinator = self.coordinator.load_full();
            if coordinator.current_branch() == Some(branch) {
                if let Some(native) = coordinator.native_branch() {
                    return Ok(native.to_string());
                }
            }
        }
        let coordinator = self.open_coordinator_for_branch(Some(branch)).await?;
        coordinator
            .native_branch()
            .map(str::to_string)
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "branch '{branch}' resolved without a native ref"
                ))
            })
    }

    /// The coordinator of `branch`, opened from its `__manifest` and reading
    /// settled commits through this handle's history cache.
    pub(crate) async fn open_coordinator_for_branch(
        &self,
        branch: Option<&str>,
    ) -> Result<GraphCoordinator> {
        let coordinator = match branch {
            Some(branch) => {
                GraphCoordinator::open_branch_with_session(
                    self.uri(),
                    branch,
                    Arc::clone(&self.storage),
                    &self.control_session(),
                )
                .await?
            }
            None => {
                GraphCoordinator::open_with_session(
                    self.uri(),
                    Arc::clone(&self.storage),
                    &self.control_session(),
                )
                .await?
            }
        };
        Ok(coordinator
            .with_writer_admission(self.writer_admission())
            .sharing_history(self.history.clone()))
    }

    /// Capture a source after the branch-control gates and schema-state checks.
    /// Reuse only a view whose complete manifest incarnation still matches;
    /// the returned coordinator belongs to this operation and never changes
    /// the handle's active branch. A miss uses the existing bounded authority
    /// cache, whose refresh keeps manifest and lineage state coherent.
    async fn capture_branch_control_source(
        &self,
        branch: Option<&str>,
    ) -> Result<GraphCoordinator> {
        {
            let coord = self.coordinator.load_full();
            if branch == coord.current_branch() {
                let held = coord.manifest_incarnation();
                if coord.probe_latest_incarnation().await?.matches(&held) {
                    return Ok(coord.capture_for_branch_control());
                }
            }
        }
        // Keep the large cold-open / incremental-refresh future out of every
        // native-create caller's frame, as the merge capture already does.
        let cache = Box::pin(self.validated_cached_coordinator(branch)).await?;
        Ok(cache
            .as_ref()
            .expect("validated authority cache entry is present")
            .1
            .capture_for_branch_control())
    }

    /// Open a capture-once write transaction (RFC-013 step 3b): pin the base
    /// snapshot and take the contract of that one manifest version (its
    /// `schema_contract` identity; the catalog from the memo or one row read).
    /// The per-table opens take `Option<&WriteTxn>` and, on the bound branch
    /// for the non-strict (Insert/Merge) path, source the pinned base entry —
    /// instead of re-resolving per table. Strict ops, the fork path, and the
    /// commit-time revalidation keep their own reads: `revalidate_write_txn`
    /// probes the manifest and reopens the branch only on a mismatch
    /// (correctness machinery — see the handoff doc).
    ///
    /// "Once" covers the table-touch hot path captured here (the cost gate
    /// permits no contract file read at all); it does
    /// NOT yet
    /// cover edge endpoint
    /// / cardinality RI validation (`ensure_node_id_exists`, the loader's RI/cardinality),
    /// which still resolve through `snapshot_for_branch` and re-validate. Those reads must
    /// observe LIVE committed state, so unifying them (validate-once + pinned + re-checked
    /// read-set) is step 4's §7.1 work — threading `txn.base` there would re-introduce the
    /// stale-read class the #298 cardinality fix removed. Write-side opens now attach the shared
    /// per-graph `Session` (the dataset-opener unification); the S3 cost gate
    /// for that term is still owed (handoff §1d).
    pub(crate) async fn open_write_txn(&self, branch: Option<&str>) -> Result<WriteTxn> {
        let branch = normalize_branch_name(branch.unwrap_or("main"))?;

        let head_on_record = self.holds_head_of(branch.as_deref());
        let (branch_identifier, graph_head, effective_graph_head, snapshot, manifest_probe) = self
            .write_authority_for_known_branch(branch.as_deref(), true)
            .await?;
        let (catalog, identity) = self.accepted_catalog_for_snapshot(&snapshot).await?;
        validate_bound_catalog_against_snapshot(&catalog, &snapshot)?;
        Ok(WriteTxn {
            branch,
            base: snapshot,
            authority: identity.write_authority(branch_identifier, graph_head),
            effective_graph_head,
            caller_expected_graph_head: None,
            catalog,
            manifest_probe,
            head_on_record,
            unattached_base: None,
        })
    }

    /// Whether `branch` is the handle's bound branch and this process holds
    /// it with its last publication on record, so a write's open and
    /// revalidation take that record for the head.
    fn holds_head_of(&self, branch: Option<&str>) -> bool {
        let coord = self.coordinator.load_full();
        branch == coord.current_branch() && coord.held_head().is_some()
    }

    /// Whether a write that staged nothing may answer from its view. No
    /// publication checks such a write, so a view its open took on record is
    /// probed: the head is the view's, or the version on record now.
    pub(crate) async fn unpublished_view_is_current(&self, txn: &WriteTxn) -> Result<bool> {
        if !txn.head_on_record {
            return Ok(true);
        }
        let captured = txn.manifest_probe.captured();
        let latest = txn.manifest_probe.probe_latest_incarnation().await?;
        if latest.matches(captured) {
            return Ok(true);
        }
        let coord = self.coordinator.load_full();
        Ok(latest.same_lifetime(captured)
            && txn.branch.as_deref() == coord.current_branch()
            && coord.held_head() == Some(latest.version))
    }

    /// The write transaction of a child unattached snapshot (RFC "Unattached
    /// graph branches"): the live authority of `target`, the recorded target
    /// the chain's root captured, beside the base snapshot `base` pins, which
    /// the per-table opens, the validation and the expected versions read.
    /// Refused once the live incarnation or effective head differs from what
    /// the root captured, or the live schema identity from the base's: the
    /// base has expired, or is about to.
    pub(crate) async fn open_write_txn_on_unattached(
        &self,
        target: Option<&str>,
        base: &super::manifest::UnattachedCommit,
    ) -> Result<WriteTxn> {
        let target = normalize_branch_name(target.unwrap_or("main"))?;
        if target != base.property.graph_branch {
            return Err(OmniError::manifest_internal(format!(
                "a child of unattached branch '{}' opens on branch '{}' but its recorded \
                 target is '{}'",
                base.property.graph_commit_id,
                target.as_deref().unwrap_or("main"),
                base.property.graph_branch.as_deref().unwrap_or("main"),
            )));
        }
        base.require_extendable()?;
        let head_on_record = self.holds_head_of(target.as_deref());
        let (branch_identifier, graph_head, effective_graph_head, live, manifest_probe) = self
            .write_authority_for_known_branch(target.as_deref(), true)
            .await?;
        if branch_identifier != base.property.branch_identifier
            || effective_graph_head.as_deref()
                != Some(base.property.captured_head_commit_id.as_str())
        {
            return Err(OmniError::manifest_not_found(format!(
                "unattached branch '{}' not found: it expired (branch '{}' moved past the \
                 captured head '{}' to '{}') and awaits cleanup",
                base.property.graph_commit_id,
                target.as_deref().unwrap_or("main"),
                base.property.captured_head_commit_id,
                effective_graph_head.as_deref().unwrap_or("<absent>"),
            )));
        }
        let snapshot = Snapshot::wrap(base.snapshot(self.uri(), &self.control_session())?);
        let (catalog, identity) = self.accepted_catalog_for_snapshot(&snapshot).await?;
        let (_, live_identity) = self.accepted_catalog_for_snapshot(&live).await?;
        if live_identity != identity {
            return Err(OmniError::manifest_read_set_changed(
                "schema_ir_hash".to_string(),
                Some(identity.schema_ir_hash),
                Some(live_identity.schema_ir_hash),
            ));
        }
        validate_bound_catalog_against_snapshot(&catalog, &snapshot)?;
        Ok(WriteTxn {
            branch: target,
            base: snapshot,
            authority: identity.write_authority(branch_identifier, graph_head),
            effective_graph_head,
            caller_expected_graph_head: None,
            catalog,
            manifest_probe,
            head_on_record,
            unattached_base: Some(UnattachedTxnBase::of(base)),
        })
    }

    /// Capture the source and target inputs for one branch merge under one
    /// accepted schema read.
    ///
    /// `branch_merge` already holds the process-local schema and both branch
    /// gates. External writers still require the same durable marker sandwich
    /// as [`Self::open_write_txn`], but parsing/building the identical schema
    /// contract twice adds no authority. Both snapshots are validated against
    /// the same IR and share one immutable catalog.
    pub(crate) async fn open_merge_write_txns(
        &self,
        source_branch: Option<&str>,
        target_branch: Option<&str>,
    ) -> Result<(WriteTxn, WriteTxn, CapturedLineage, CapturedLineage)> {
        let source_branch = normalize_branch_name(source_branch.unwrap_or("main"))?;
        let target_branch = normalize_branch_name(target_branch.unwrap_or("main"))?;
        let source_authority = self
            .merge_authority_for_known_branch(source_branch.as_deref())
            .await?;
        let target_authority = self
            .merge_authority_for_known_branch(target_branch.as_deref())
            .await?;

        let (catalog, identity) = self
            .accepted_catalog_for_snapshot(&source_authority.3)
            .await?;
        let (_, target_identity) = self
            .accepted_catalog_for_snapshot(&target_authority.3)
            .await?;
        if target_identity != identity {
            return Err(OmniError::manifest_read_set_changed(
                "schema_ir_hash".to_string(),
                Some(identity.schema_ir_hash),
                Some(target_identity.schema_ir_hash),
            ));
        }
        validate_bound_catalog_against_snapshot(&catalog, &source_authority.3)?;
        validate_bound_catalog_against_snapshot(&catalog, &target_authority.3)?;
        let (
            source_branch_identifier,
            source_graph_head,
            source_effective_graph_head,
            source_base,
            source_commits,
            source_manifest_probe,
        ) = source_authority;
        let (
            target_branch_identifier,
            target_graph_head,
            target_effective_graph_head,
            target_base,
            target_commits,
            target_manifest_probe,
        ) = target_authority;
        let make_txn =
            |branch: Option<String>,
             (branch_identifier, graph_head, effective_graph_head, base, manifest_probe): (
                lance::dataset::refs::BranchIdentifier,
                Option<String>,
                Option<String>,
                Snapshot,
                crate::db::manifest::CapturedManifestProbe,
            )| WriteTxn {
                branch,
                base,
                authority: identity.write_authority(branch_identifier, graph_head),
                effective_graph_head,
                caller_expected_graph_head: None,
                catalog: Arc::clone(&catalog),
                manifest_probe,
                head_on_record: false,
                unattached_base: None,
            };
        Ok((
            make_txn(
                source_branch.clone(),
                (
                    source_branch_identifier,
                    source_graph_head,
                    source_effective_graph_head,
                    source_base,
                    source_manifest_probe,
                ),
            ),
            make_txn(
                target_branch.clone(),
                (
                    target_branch_identifier,
                    target_graph_head,
                    target_effective_graph_head,
                    target_base,
                    target_manifest_probe,
                ),
            ),
            source_commits,
            target_commits,
        ))
    }

    /// Probe-first pre-effect source/target authority for branch merge.
    ///
    /// The common path proves the exact manifest handles retained by the
    /// capture are still current and reuses their immutable authority/snapshot.
    /// A mismatch falls back to a full coherent branch capture. Planning keeps
    /// its original commit ancestry and source head: a later source advance is
    /// allowed, while target movement and branch-incarnation/schema changes are
    /// rejected by the caller. The publisher remains independently fresh on
    /// every CAS attempt.
    pub(crate) async fn revalidate_merge_inputs(
        &self,
        source_txn: &WriteTxn,
        target_txn: &WriteTxn,
    ) -> Result<(WriteAuthorityToken, Snapshot, WriteAuthorityToken, Snapshot)> {
        let source_branch = source_txn.branch.as_deref();
        let target_branch = target_txn.branch.as_deref();
        let source_current = source_txn.manifest_probe.is_current().await?;
        let target_current = target_txn.manifest_probe.is_current().await?;
        let source = if source_current {
            (
                source_txn.authority.branch_identifier.clone(),
                source_txn.authority.graph_head.clone(),
                source_txn.base.clone(),
            )
        } else {
            let (branch_identifier, graph_head, _, snapshot, _) = self
                .write_authority_for_known_branch(source_branch, true)
                .await?;
            (branch_identifier, graph_head, snapshot)
        };
        let target = if target_current {
            (
                target_txn.authority.branch_identifier.clone(),
                target_txn.authority.graph_head.clone(),
                target_txn.base.clone(),
            )
        } else {
            let (branch_identifier, graph_head, _, snapshot, _) = self
                .write_authority_for_known_branch(target_branch, true)
                .await?;
            (branch_identifier, graph_head, snapshot)
        };

        let (source_catalog, source_identity) =
            self.accepted_catalog_for_snapshot(&source.2).await?;
        let (target_catalog, target_identity) =
            self.accepted_catalog_for_snapshot(&target.2).await?;
        validate_bound_catalog_against_snapshot(&source_catalog, &source.2)?;
        validate_bound_catalog_against_snapshot(&target_catalog, &target.2)?;
        Ok((
            source_identity.write_authority(source.0, source.1),
            source.2,
            target_identity.write_authority(target.0, target.1),
            target.2,
        ))
    }

    pub(crate) async fn resolved_branch_target(
        &self,
        branch: Option<&str>,
    ) -> Result<ResolvedTarget> {
        let resolved = self.resolved_branch_target_unchecked(branch).await?;
        let (catalog, _) = self
            .accepted_catalog_for_snapshot(&resolved.snapshot)
            .await?;
        validate_bound_catalog_against_snapshot(&catalog, &resolved.snapshot)?;
        Ok(resolved)
    }

    async fn resolved_branch_target_unchecked(
        &self,
        branch: Option<&str>,
    ) -> Result<ResolvedTarget> {
        let requested = ReadTarget::Branch(branch.unwrap_or("main").to_string());
        let normalized = normalize_branch_name(branch.unwrap_or("main"))?;
        let coord = self.coordinator.load_full();
        if normalized.as_deref() == coord.current_branch() {
            let graph_commit_id = coord.effective_graph_head().await?;
            let snapshot_id = graph_commit_id
                .as_deref()
                .map(SnapshotId::new)
                .unwrap_or_else(|| {
                    SnapshotId::synthetic(
                        coord.current_branch(),
                        coord.version(),
                        coord.manifest_incarnation().e_tag.as_deref(),
                    )
                });
            return Ok(ResolvedTarget {
                requested,
                branch: coord.current_branch().map(str::to_string),
                snapshot_id,
                graph_commit_id,
                snapshot: coord.snapshot(),
            });
        }
        coord.resolve_target(&requested).await
    }

    /// Read the branch authority used by coarse OCC. When `fresh` is true the
    /// warm coordinator is reused only after its cheap manifest-incarnation
    /// probe proves it current; otherwise a fresh branch coordinator is opened.
    async fn write_authority_for_known_branch(
        &self,
        branch: Option<&str>,
        fresh: bool,
    ) -> Result<(
        lance::dataset::refs::BranchIdentifier,
        Option<String>,
        Option<String>,
        Snapshot,
        crate::db::manifest::CapturedManifestProbe,
    )> {
        let bound = {
            let coord = self.coordinator.load_full();
            let bound = branch == coord.current_branch();
            if bound && (!fresh || coord.head_is_current().await?) {
                return Ok((
                    coord.branch_identifier().await?,
                    coord.exact_graph_head(),
                    coord.effective_graph_head().await?,
                    coord.snapshot(),
                    coord.captured_manifest_probe(),
                ));
            }
            bound
        };
        if !bound {
            return Box::pin(async {
                let cache = self.validated_cached_coordinator(branch).await?;
                let coord = &cache
                    .as_ref()
                    .expect("validated authority cache entry is present")
                    .1;
                Ok((
                    coord.branch_identifier().await?,
                    coord.exact_graph_head(),
                    coord.effective_graph_head().await?,
                    coord.snapshot(),
                    coord.captured_manifest_probe(),
                ))
            })
            .await;
        }

        let coord = self.open_coordinator_for_branch(branch).await?;
        Ok((
            coord.branch_identifier().await?,
            coord.exact_graph_head(),
            coord.effective_graph_head().await?,
            coord.snapshot(),
            coord.captured_manifest_probe(),
        ))
    }

    /// Merge-specific authority capture that also returns the lineage of the
    /// head it captured, so the merge base is searched over the ancestry of
    /// exactly that head.
    async fn merge_authority_for_known_branch(
        &self,
        branch: Option<&str>,
    ) -> Result<(
        lance::dataset::refs::BranchIdentifier,
        Option<String>,
        Option<String>,
        Snapshot,
        CapturedLineage,
        crate::db::manifest::CapturedManifestProbe,
    )> {
        {
            let coord = self.coordinator.load_full();
            if branch == coord.current_branch() {
                let held = coord.manifest_incarnation();
                if coord.probe_latest_incarnation().await?.matches(&held) {
                    return Ok((
                        coord.branch_identifier().await?,
                        coord.exact_graph_head(),
                        coord
                            .head_commit_id()
                            .await?
                            .map(|head| head.as_str().to_string()),
                        coord.snapshot(),
                        coord.captured_lineage().await?,
                        coord.captured_manifest_probe(),
                    ));
                }
            }
        }

        // Every other branch goes through the per-branch authority cache
        // (see the `merge_authority_cache` field doc). Boxed: the arm's
        // layout (lock guard, probe, refresh/open futures) rides inside the
        // already-deep merge future.
        Box::pin(self.merge_authority_from_cache(branch)).await
    }

    /// The cache arm of [`Self::merge_authority_for_known_branch`]; contract
    /// on the `merge_authority_cache` field.
    async fn merge_authority_from_cache(
        &self,
        branch: Option<&str>,
    ) -> Result<(
        lance::dataset::refs::BranchIdentifier,
        Option<String>,
        Option<String>,
        Snapshot,
        CapturedLineage,
        crate::db::manifest::CapturedManifestProbe,
    )> {
        let cache = self.validated_cached_coordinator(branch).await?;
        let coord = &cache
            .as_ref()
            .expect("validated authority cache entry is present")
            .1;
        Ok((
            coord.branch_identifier().await?,
            coord.exact_graph_head(),
            coord
                .head_commit_id()
                .await?
                .map(|head| head.as_str().to_string()),
            coord.snapshot(),
            coord.captured_lineage().await?,
            coord.captured_manifest_probe(),
        ))
    }

    /// Select and freshly validate the existing single-entry authority cache.
    /// Returning its guard keeps selection and capture in one critical section.
    async fn validated_cached_coordinator(
        &self,
        branch: Option<&str>,
    ) -> Result<tokio::sync::MutexGuard<'_, Option<(String, GraphCoordinator)>>> {
        let key = branch.unwrap_or("main").to_string();
        let mut cache = self.merge_authority_cache.lock().await;
        if cache
            .as_ref()
            .is_some_and(|(cached_key, _)| cached_key != &key)
        {
            *cache = None;
        }
        if let Some((_, coord)) = cache.as_mut() {
            let held = coord.manifest_incarnation();
            let current = match coord.probe_latest_incarnation().await {
                Ok(latest) => latest.matches(&held),
                Err(error) => {
                    // A branch that no longer probes (deleted, storage error)
                    // must not linger as a cache entry.
                    *cache = None;
                    return Err(error);
                }
            };
            if !current {
                if let Err(error) = coord.refresh().await {
                    *cache = None;
                    return Err(error);
                }
            }
        } else {
            // A miss reopens the branch's coordinator: many storage round
            // trips. Open it without the lock so captures on other branches
            // proceed meanwhile, then install it; the entry is a hint, and
            // the capture reads it under the returned guard.
            drop(cache);
            let coord = self.open_coordinator_for_branch(branch).await?;
            cache = self.merge_authority_cache.lock().await;
            *cache = Some((key, coord));
        }
        Ok(cache)
    }

    async fn cached_read_target(
        &self,
        branch: Option<&str>,
        target: &ReadTarget,
    ) -> Result<Option<ResolvedTarget>> {
        let cache = self.merge_authority_cache.lock().await;
        let Some((_, coordinator)) = cache.as_ref().filter(|(key, coordinator)| {
            key == branch.unwrap_or("main") && coordinator.current_branch() == branch
        }) else {
            return Ok(None);
        };
        let held = coordinator.manifest_incarnation();
        if !coordinator.probe_latest_incarnation().await?.matches(&held) {
            return Ok(None);
        }
        let graph_commit_id = coordinator.effective_graph_head().await?;
        let snapshot_id = graph_commit_id
            .as_deref()
            .map(SnapshotId::new)
            .unwrap_or_else(|| {
                SnapshotId::synthetic(
                    coordinator.current_branch(),
                    coordinator.version(),
                    held.e_tag.as_deref(),
                )
            });
        Ok(Some(ResolvedTarget {
            requested: target.clone(),
            branch: coordinator.current_branch().map(str::to_string),
            snapshot_id,
            graph_commit_id,
            snapshot: coordinator.snapshot(),
        }))
    }

    /// Probe the bound branch's `__manifest` head for a write before its
    /// gates are held, beside the staging puts: the answer serves
    /// [`Self::revalidate_write_txn_with`] under the gates when no publish
    /// installed on this handle in between. `None` when the write is not on
    /// the bound branch, when this process holds the branch and owes no
    /// probe, or when the probe failed, so the revalidation probes itself.
    pub(crate) async fn early_revalidation(&self, txn: &WriteTxn) -> Option<EarlyRevalidation> {
        let coord = self.coordinator.load_full();
        if txn.branch.as_deref() != coord.current_branch() || coord.held_head().is_some() {
            return None;
        }
        let held = coord.manifest_incarnation();
        let latest = coord.probe_latest_incarnation().await.ok()?;
        Some(EarlyRevalidation { held, latest })
    }

    /// Revalidate a prepared mutation/load attempt after its branch/table
    /// gates are held and before any table effect.
    pub(crate) async fn revalidate_write_txn(&self, txn: &WriteTxn) -> Result<Snapshot> {
        self.revalidate_write_txn_with(txn, None).await
    }

    /// [`Self::revalidate_write_txn`] with the probe taken beside staging:
    /// on the bound branch, a head still at the incarnation the probe saw,
    /// with the handle's installed coordinator unchanged since (a same-process
    /// publish installs a new incarnation), is current without a second
    /// probe; a foreign publish after the probe is the manifest CAS's to
    /// refuse, as one after an under-gate probe always was.
    pub(crate) async fn revalidate_write_txn_with(
        &self,
        txn: &WriteTxn,
        early: Option<EarlyRevalidation>,
    ) -> Result<Snapshot> {
        match self.revalidate_write_txn_inner(txn, early, false).await? {
            WriteRevalidation::Current(snapshot) => Ok(*snapshot),
            WriteRevalidation::RowPreserving { .. } => Err(OmniError::manifest_internal(
                "a revalidation that may not carry the write carried it",
            )),
        }
    }

    /// [`Self::revalidate_write_txn_with`] for a write that can carry its
    /// staged effects over publications that changed no row: when the branch
    /// head moved and every publication since the capture left the schema,
    /// the table set and every table's rows as they were (each moved pin
    /// reaches the captured one through `Rewrite` and `CreateIndex` commits
    /// alone, `table_store::row_preserving_chain`), the captured authority is
    /// still logically current, and the answer is a write transaction
    /// re-anchored on the current head and pins, with each moved table's chain
    /// and current handle. Anything else refuses exactly as the strict
    /// revalidation does. A caller's `--if-commit` head and an unattached base
    /// stay strict.
    pub(crate) async fn revalidate_write_txn_carrying(
        &self,
        txn: &WriteTxn,
        early: Option<EarlyRevalidation>,
    ) -> Result<WriteRevalidation> {
        self.revalidate_write_txn_inner(txn, early, true).await
    }

    async fn revalidate_write_txn_inner(
        &self,
        txn: &WriteTxn,
        early: Option<EarlyRevalidation>,
        carry: bool,
    ) -> Result<WriteRevalidation> {
        let installed = self.coordinator.load_full();
        let bound = txn.branch.as_deref() == installed.current_branch();
        let probed_current = bound
            && early.is_some_and(|early| {
                early.latest.matches(&early.held)
                    && installed.manifest_incarnation().matches(&early.held)
            });
        let (branch_identifier, graph_head, effective_graph_head, snapshot, probe) =
            if probed_current {
                self.write_authority_for_known_branch(txn.branch.as_deref(), false)
                    .await?
            } else if !bound && txn.manifest_probe.is_current().await? {
                (
                    txn.authority.branch_identifier.clone(),
                    txn.authority.graph_head.clone(),
                    txn.effective_graph_head.clone(),
                    txn.base.clone(),
                    txn.manifest_probe.clone(),
                )
            } else {
                self.write_authority_for_known_branch(txn.branch.as_deref(), true)
                    .await?
            };
        let (_, live) = self.accepted_catalog_for_snapshot(&snapshot).await?;
        if let Some(expected) = txn.caller_expected_graph_head.as_deref()
            && effective_graph_head.as_deref() != Some(expected)
        {
            return Err(OmniError::precondition_failed(
                txn.branch.as_deref().unwrap_or("main"),
                expected,
                effective_graph_head,
            ));
        }
        if branch_identifier != txn.authority.branch_identifier {
            return Err(OmniError::manifest_read_set_changed(
                format!(
                    "branch_identifier:{}",
                    txn.branch.as_deref().unwrap_or("main")
                ),
                Some(
                    serde_json::to_string(&txn.authority.branch_identifier).map_err(|error| {
                        OmniError::manifest_internal(format!(
                            "serialize branch identifier: {error}"
                        ))
                    })?,
                ),
                Some(serde_json::to_string(&branch_identifier).map_err(|error| {
                    OmniError::manifest_internal(format!("serialize branch identifier: {error}"))
                })?),
            ));
        }
        let carried = if graph_head != txn.authority.graph_head {
            let moved = OmniError::manifest_read_set_changed(
                format!("graph_head:{}", txn.branch.as_deref().unwrap_or("main")),
                txn.authority.graph_head.clone(),
                graph_head.clone(),
            );
            let same_schema = live.schema_ir_hash == txn.authority.schema_ir_hash
                && live.schema_identity_domain == txn.authority.schema_identity_domain
                && live.schema_identity_version == txn.authority.schema_identity_version;
            if !carry || !same_schema || txn.unattached_base.is_some() {
                return Err(moved);
            }
            match self.row_preserving_tables(&txn.base, &snapshot).await? {
                Some(tables) => Some(tables),
                None => return Err(moved),
            }
        } else {
            None
        };
        if live.schema_ir_hash != txn.authority.schema_ir_hash {
            return Err(OmniError::manifest_read_set_changed(
                "schema_ir_hash".to_string(),
                Some(txn.authority.schema_ir_hash.clone()),
                Some(live.schema_ir_hash),
            ));
        }
        if live.schema_identity_domain != txn.authority.schema_identity_domain {
            return Err(OmniError::manifest_read_set_changed(
                "schema_identity_domain".to_string(),
                Some(txn.authority.schema_identity_domain.clone()),
                Some(live.schema_identity_domain),
            ));
        }
        if live.schema_identity_version != txn.authority.schema_identity_version {
            return Err(OmniError::manifest_read_set_changed(
                "schema_identity_version".to_string(),
                Some(txn.authority.schema_identity_version.to_string()),
                Some(live.schema_identity_version.to_string()),
            ));
        }
        if let Some(pinned) = &txn.unattached_base {
            self.revalidate_unattached_base(pinned).await?;
        }
        validate_bound_catalog_against_snapshot(&txn.catalog, &snapshot)?;
        let Some(tables) = carried else {
            return Ok(WriteRevalidation::Current(Box::new(snapshot)));
        };
        tracing::debug!(
            branch = txn.branch.as_deref().unwrap_or("main"),
            moved_tables = tables.len(),
            "prepared write carried over publications that changed no row"
        );
        let mut carried_txn = txn.clone();
        carried_txn.base = snapshot;
        carried_txn.authority.graph_head = graph_head;
        carried_txn.effective_graph_head = effective_graph_head;
        carried_txn.manifest_probe = probe;
        Ok(WriteRevalidation::RowPreserving {
            txn: Box::new(carried_txn),
            tables,
        })
    }

    /// Every table whose pin differs between the captured and the current
    /// snapshot, with the row-preserving chain between them and the current
    /// handle, when each difference is such a chain; `None` when a table was
    /// added, removed, re-registered, moved to another location or native
    /// ref, changed its row count, or reached its current pin through any
    /// other commit.
    async fn row_preserving_tables(
        &self,
        captured: &Snapshot,
        current: &Snapshot,
    ) -> Result<Option<HashMap<String, CarriedTable>>> {
        if captured.datasets().count() != current.datasets().count() {
            return Ok(None);
        }
        let mut moved = Vec::new();
        for before in captured.datasets() {
            let Some(after) = current.dataset(&before.type_key) else {
                return Ok(None);
            };
            if after.identity != before.identity
                || after.dataset_path != before.dataset_path
                || after.native_dataset_branch != before.native_dataset_branch
            {
                return Ok(None);
            }
            let pin = |entry: &crate::db::DatasetEntry| {
                (
                    entry.published_dataset_version,
                    entry.version_metadata.staged_version(),
                )
            };
            if pin(after) == pin(before) {
                continue;
            }
            if after.entity_count != before.entity_count
                || after.published_dataset_version < before.published_dataset_version
            {
                return Ok(None);
            }
            moved.push((before, after));
        }
        let proofs =
            futures::future::try_join_all(moved.into_iter().map(|(before, after)| async move {
                let handle = self.storage().open_snapshot_at_entry(after).await?;
                let captured_version = before
                    .version_metadata
                    .staged_version()
                    .unwrap_or(before.published_dataset_version);
                let chain = self
                    .storage()
                    .row_preserving_chain(&handle, captured_version)
                    .await?;
                Ok::<_, OmniError>(chain.map(|chain| {
                    (
                        after.type_key.clone(),
                        CarriedTable {
                            chain,
                            current: handle,
                            entry: after.clone(),
                        },
                    )
                }))
            }))
            .await?;
        Ok(proofs.into_iter().collect::<Option<HashMap<_, _>>>())
    }

    /// Re-read a child write's base under the effect gates: a base dropped,
    /// retagged or expired since its resolution refuses the write before any
    /// detached table commit.
    async fn revalidate_unattached_base(&self, pinned: &UnattachedTxnBase) -> Result<()> {
        let base = self
            .unattached_commit(&pinned.base_commit_id)
            .await?
            .ok_or_else(|| {
                OmniError::manifest_not_found(format!(
                    "unattached branch '{}' not found: it was dropped before the write on \
                     it was committed",
                    pinned.base_commit_id
                ))
            })?;
        base.require_extendable()?;
        let live = UnattachedTxnBase::of(&base);
        if live != *pinned {
            return Err(OmniError::manifest_read_set_changed(
                format!("unattached_base:{}", pinned.base_commit_id),
                Some(format!("{}@{}", pinned.tag_name, pinned.detached_version)),
                Some(format!("{}@{}", live.tag_name, live.detached_version)),
            ));
        }
        Ok(())
    }

    pub(crate) async fn snapshot_for_branch(&self, branch: Option<&str>) -> Result<Snapshot> {
        self.resolved_branch_target(branch)
            .await
            .map(|resolved| resolved.snapshot)
    }

    /// Fresh per-branch manifest snapshot WITHOUT the schema-contract
    /// re-validation: a fresh manifest re-read from storage, never the warm
    /// cache. Used inside a single
    /// write once a `WriteTxn` has already validated the contract at capture: the
    /// commit-time drift re-read needs the live manifest, not a second contract
    /// read.
    ///
    /// Reads the manifest directly via `ManifestCoordinator` rather than
    /// `resolve_target`. The OCC re-read uses only the returned `Snapshot`
    /// (per-table location + version), which `ManifestCoordinator::open().snapshot()`
    /// produces identically to `GraphCoordinator::open(...).snapshot()` — but
    /// `resolve_target` additionally assembles the lineage projection the OCC
    /// read never consults. Skipping that work is a pure read-cost reduction,
    /// not a freshness change.
    ///
    /// The re-read goes through this handle's control session, so it observes
    /// the destination the handle is bound to rather than one the ambient
    /// provider configuration selects.
    ///
    /// Returns the snapshot with the branch's effective graph head at that
    /// same `__manifest` version (an unpublished fork's inherited head).
    pub(crate) async fn fresh_snapshot_for_branch_unchecked(
        &self,
        branch: Option<&str>,
    ) -> Result<(Snapshot, String)> {
        let session = self.control_session();
        let manifest = match branch {
            Some(branch) => {
                crate::db::manifest::ManifestCoordinator::open_at_branch_with_session(
                    self.uri(),
                    branch,
                    &session,
                )
                .await?
            }
            None => {
                crate::db::manifest::ManifestCoordinator::open_with_session(self.uri(), &session)
                    .await?
            }
        };
        let head = manifest.head().graph_commit_id.clone();
        Ok((Snapshot::wrap(manifest.snapshot()), head))
    }

    #[cfg(test)]
    pub(crate) async fn version(&self) -> u64 {
        self.coordinator.load_full().version()
    }

    /// Return an immutable Snapshot from the known manifest state. No storage I/O.
    #[cfg(test)]
    pub(crate) async fn snapshot(&self) -> Snapshot {
        self.coordinator.load_full().snapshot()
    }

    pub async fn snapshot_of(&self, target: impl Into<ReadTarget>) -> Result<Snapshot> {
        self.resolved_target(target)
            .await
            .map(|resolved| resolved.snapshot)
    }

    pub async fn graph_manifest_version_of(&self, target: impl Into<ReadTarget>) -> Result<u64> {
        self.snapshot_of(target)
            .await
            .map(|snapshot| snapshot.graph_manifest_version())
    }

    /// The on-disk internal-schema version of `target`'s branch (the storage-format
    /// version this graph is stamped at). Surfaced via `omnigraph snapshot`.
    pub async fn internal_schema_version_of(&self, target: impl Into<ReadTarget>) -> Result<u32> {
        let snapshot = self.snapshot_of(target).await?;
        self.internal_schema_version_at(&snapshot).await
    }

    /// The internal-schema version stamped on `snapshot`'s own `__manifest`
    /// version: the same version as the snapshot's tables and heads, read from
    /// the manifest dataset the snapshot captured.
    pub async fn internal_schema_version_at(&self, snapshot: &Snapshot) -> Result<u32> {
        snapshot
            .internal_schema_stamp(self.uri())
            .await?
            .ok_or_else(|| {
                // Unreachable through this handle: every open path runs the
                // stamp guard, which refuses unstamped manifests.
                OmniError::manifest_internal("opened graph has no internal-schema stamp")
            })
    }

    pub async fn resolved_branch_of(
        &self,
        target: impl Into<ReadTarget>,
    ) -> Result<Option<String>> {
        self.resolved_target(target)
            .await
            .map(|resolved| resolved.branch)
    }

    /// Synchronize this handle's write base to the latest head of the named branch.
    pub async fn sync_branch(&self, branch: &str) -> Result<()> {
        // Coordinator selection is handle-local. Join the root-shared schema
        // gate so sync cannot change the binding during a control or write
        // authority window. This also
        // captures the schema contract and target coordinator coherently across
        // a concurrent schema apply. Lock order remains schema -> coordinator.
        let _schema_permit = self.write_queue().acquire_schema_exclusive().await?;
        let branch = normalize_branch_name(branch)?;
        let next = self.open_coordinator_for_branch(branch.as_deref()).await?;
        let next_snapshot = next.snapshot();
        let (catalog, _) = self.accepted_catalog_for_snapshot(&next_snapshot).await?;
        validate_bound_catalog_against_snapshot(&catalog, &next_snapshot)?;
        self.coordinator.store(Arc::new(next));
        self.invalidate_read_caches().await;
        self.reload_schema_view_from_coordinator().await?;
        Ok(())
    }

    /// The installed coordinator and an operation-local copy of it: the pair
    /// a publish or refresh carries to `install_coordinator`, so the install
    /// can tell a clone of the installed state from a clone of a state since
    /// replaced.
    pub(crate) fn installed_coordinator_copy(&self) -> (Arc<GraphCoordinator>, GraphCoordinator) {
        let installed = self.coordinator.load_full();
        let copy = GraphCoordinator::clone(&installed);
        (installed, copy)
    }

    /// Install `next`, produced on a clone of `derived_from` with no lock
    /// held, as the bound coordinator: one pointer swap. Refused when the
    /// binding moved to another branch, or when `derived_from` is no longer
    /// the installed pointer and `next` does not supersede the installed
    /// state within its lifetime (`ManifestIncarnation::supersedes`): a clone
    /// of the installed state always installs, a clone of a replaced state
    /// installs only a newer version of the same lifetime, never a lifetime
    /// another install has already left. Returns whether the install happened.
    pub(crate) fn install_coordinator(
        &self,
        next: GraphCoordinator,
        derived_from: &Arc<GraphCoordinator>,
    ) -> bool {
        let next = Arc::new(next);
        let mut installed = self.coordinator.load();
        loop {
            observed(&GATE_COORDINATOR_CAS_ACQUIRE);
            let ordered = Arc::ptr_eq(&installed, derived_from)
                || next
                    .manifest_incarnation()
                    .supersedes(&installed.manifest_incarnation());
            if installed.current_branch() != next.current_branch() || !ordered {
                observed(&GATE_COORDINATOR_CAS_REFUSED);
                return false;
            }
            let previous = self
                .coordinator
                .compare_and_swap(&*installed, Arc::clone(&next));
            if Arc::ptr_eq(&previous, &installed) {
                observed(&GATE_COORDINATOR_CAS_HOLD);
                return true;
            }
            installed = previous;
        }
    }

    async fn invalidate_read_caches(&self) {
        self.runtime_cache.invalidate_all().await;
        self.read_caches.handles.invalidate_all().await;
        // `accepted_catalog` and `compiled_queries` are content-keyed: no invalidation.
        // Hygiene, like the caches above: the incarnation key already makes a
        // stale feed cut miss, but a same-branch refresh clears it so an
        // e_tag-less substrate cannot serve a recreated branch's projection
        // under a coincidentally-matching key.
        *self.feed_cut_cache.write().await = None;
    }

    /// Refresh the coordinator and its schema view from the published contract.
    pub async fn refresh(&self) -> Result<()> {
        let _serial = self.write_queue.acquire_schema_exclusive().await?;
        let (installed, mut next) = self.installed_coordinator_copy();
        let outcome = next.refresh().await?;
        self.install_coordinator(next, &installed);
        self.reload_schema_view_from_coordinator().await?;
        if outcome.reloaded_rows() {
            self.invalidate_read_caches().await;
        }
        Ok(())
    }

    /// Refresh the schema view while the exclusive schema permit is held.
    async fn reload_schema_view_from_coordinator(&self) -> Result<()> {
        fail(&SCHEMA_RELOAD_BEFORE_CONTRACT_READ)?;
        let live_snapshot = self.coordinator.load_full().snapshot();
        let accepted = self.accepted_schema_for_snapshot(&live_snapshot).await?;
        validate_bound_catalog_against_snapshot(&accepted.catalog, &live_snapshot)?;
        let identity = &accepted.identity;
        let current = self.schema_view.load_full();
        if identity.schema_ir_hash == current.schema_ir_hash
            && identity.schema_identity_domain == current.schema_identity_domain
            && identity.schema_identity_version == super::schema_state::SCHEMA_IDENTITY_VERSION
            && accepted.row.source == *current.source
        {
            return Ok(());
        }
        drop(current);
        let accepted_ir = accepted.catalog.bound_schema_ir().ok_or_else(|| {
            OmniError::manifest_internal("accepted catalog carries no bound SchemaIR")
        })?;
        self.store_schema_view(
            (*accepted.catalog).clone(),
            accepted.row.source.clone(),
            accepted_ir,
        )?;
        Ok(())
    }

    /// Refresh coordinator state while the caller owns the applicable schema permit.
    pub(crate) async fn refresh_coordinator_only(&self) -> Result<()> {
        let (installed, mut next) = self.installed_coordinator_copy();
        let outcome = next.refresh().await?;
        self.install_coordinator(next, &installed);
        if outcome.reloaded_rows() {
            self.invalidate_read_caches().await;
        }
        Ok(())
    }

    pub async fn resolve_snapshot(&self, branch: &str) -> Result<SnapshotId> {
        self.ensure_schema_state_valid().await?;
        self.coordinator
            .load_full()
            .resolve_snapshot_id(branch)
            .await
    }

    pub(crate) async fn resolved_target(
        &self,
        target: impl Into<ReadTarget>,
    ) -> Result<ResolvedTarget> {
        let target = target.into();
        let validate_live_snapshot = matches!(&target, ReadTarget::Branch(_));
        let resolved = self.resolve_target_after_schema_validation(target).await?;
        if validate_live_snapshot {
            let (catalog, _) = self
                .accepted_catalog_for_snapshot(&resolved.snapshot)
                .await?;
            validate_bound_catalog_against_snapshot(&catalog, &resolved.snapshot)?;
        } else {
            self.ensure_schema_state_valid().await?;
        }
        Ok(resolved)
    }

    /// Resolve a target after the caller has already validated/captured the
    /// accepted schema contract. Kept separate so coherent read capture can
    /// build one operation-local catalog and avoid a second full contract read.
    async fn resolve_target_after_schema_validation(
        &self,
        target: ReadTarget,
    ) -> Result<ResolvedTarget> {
        let mut resolved = self.resolve_target_inner(&target).await?;
        // Attach the read caches (shared Session + held-handle cache) for live
        // Branch reads so table opens reuse handles (0 IO on a warm repeat).
        // Snapshot-id reads are deliberately NOT cached: they pin a historical
        // version `cleanup` may GC, so bypassing the cache sidesteps the
        // cleanup-vs-cached-handle edge. Writes never reach here (they use
        // `resolved_branch_target`), so they never receive a pinned handle.
        if matches!(target, ReadTarget::Branch(_)) {
            resolved
                .snapshot
                .set_read_caches(crate::db::manifest::SnapshotReadCaches {
                    session: self.read_caches.session.clone(),
                    handles: self.read_caches.handles.clone(),
                    table_wrapper: None,
                });
        }
        Ok(resolved)
    }

    /// Capture one live/historical target snapshot and the accepted immutable
    /// catalog under the same process-local schema-publication gate.
    ///
    /// A live Branch read serves the contract of the manifest version it
    /// resolved (the freshness probe refreshes the coordinator, so a handle
    /// opened before another handle's SchemaApply sees that apply's row); a
    /// point-in-time read keeps the LIVE contract the handle's coordinator
    /// holds, rebinding the image's tables by identity. Neither reads this
    /// handle's ArcSwap view, which is stale until refresh.
    pub(crate) async fn capture_read_view(
        &self,
        target: impl Into<ReadTarget>,
    ) -> Result<(ResolvedTarget, Arc<Catalog>)> {
        let target = target.into();
        let validate_live_snapshot = matches!(&target, ReadTarget::Branch(_));
        let bind_historical_aliases = matches!(&target, ReadTarget::Snapshot(_));
        let _schema_permit = self.write_queue().acquire_schema_shared().await?;
        let mut resolved = self.resolve_target_after_schema_validation(target).await?;
        if validate_live_snapshot {
            let (catalog, _) = self
                .accepted_catalog_for_snapshot(&resolved.snapshot)
                .await?;
            validate_bound_catalog_against_snapshot(&catalog, &resolved.snapshot)?;
            return Ok((resolved, catalog));
        }
        let (catalog, live) = self.load_accepted_view_with_schema_gate_held().await?;
        if bind_historical_aliases {
            let catalog = self
                .catalog_for_image_vintage(&resolved.snapshot, catalog)
                .await?;
            resolved.snapshot.bind_catalog_aliases(&catalog, &live)?;
            return Ok((resolved, catalog));
        }
        Ok((resolved, catalog))
    }

    pub(crate) async fn capture_current_read_view(&self) -> Result<(ResolvedTarget, Arc<Catalog>)> {
        let _schema_permit = self.write_queue().acquire_schema_shared().await?;
        let current_branch = self
            .coordinator
            .load_full()
            .current_branch()
            .unwrap_or("main")
            .to_string();
        let resolved = self
            .resolve_target_after_schema_validation(ReadTarget::branch(current_branch))
            .await?;
        let (catalog, _) = self
            .accepted_catalog_for_snapshot(&resolved.snapshot)
            .await?;
        validate_bound_catalog_against_snapshot(&catalog, &resolved.snapshot)?;
        Ok((resolved, catalog))
    }

    pub(crate) async fn capture_historical_read_view(
        &self,
        version: u64,
    ) -> Result<(Snapshot, Arc<Catalog>)> {
        let _schema_permit = self.write_queue().acquire_schema_shared().await?;
        let (catalog, live) = self.load_accepted_view_with_schema_gate_held().await?;
        let branch = self
            .coordinator
            .load_full()
            .current_branch()
            .map(str::to_string);
        let mut snapshot = Snapshot::wrap(
            crate::db::manifest::ManifestCoordinator::snapshot_at_with_session(
                self.uri(),
                branch.as_deref(),
                version,
                &self.control_session(),
            )
            .await?,
        );
        let catalog = self.catalog_for_image_vintage(&snapshot, catalog).await?;
        snapshot.bind_catalog_aliases(&catalog, &live)?;
        let commit = snapshot
            .graph_head(branch.as_deref())
            .map_or_else(|| format!("manifest version {version}"), str::to_string);
        let catalog = self
            .bind_historical_schema(&mut snapshot, catalog, &commit)
            .await?;
        Ok((snapshot, catalog))
    }

    /// [`Self::capture_read_view`] for a read query: on an explicit
    /// historical target, the view is bound to the schema accepted at that
    /// commit ([`Self::bind_historical_schema`]).
    pub(crate) async fn capture_query_view(
        &self,
        target: impl Into<ReadTarget>,
    ) -> Result<(ResolvedTarget, Arc<Catalog>)> {
        let target = target.into();
        let historical = matches!(&target, ReadTarget::Snapshot(_));
        let (mut resolved, catalog) = self.capture_read_view(target).await?;
        if !historical {
            return Ok((resolved, catalog));
        }
        let commit = resolved
            .graph_commit_id
            .clone()
            .unwrap_or_else(|| resolved.snapshot_id.as_str().to_string());
        let catalog = self
            .bind_historical_schema(&mut resolved.snapshot, catalog, &commit)
            .await?;
        Ok((resolved, catalog))
    }

    /// The one place that decides the shape of a read query at an earlier
    /// commit (RFC GQ 3, A2): a snapshot is its data and the schema accepted
    /// at it. `catalog` is the current catalog, already bound to `snapshot`'s
    /// tables by type identity; the read sees each property the commit holds
    /// under its current name, through its stable identity, and no other.
    ///
    /// The catalog returned is the current one restricted to the property
    /// identities the commit's recorded schema declares
    /// ([`Catalog::at_commit`]), so the type checker refuses a property the
    /// commit does not hold, naming `commit`, and a whole node expands to
    /// the properties it holds; the shape is fixed before planning and the
    /// bound plan records it. A commit whose schema was not recorded (a
    /// version written before the contract lived in `__manifest`, or a
    /// commit converted with none) is planned against the current schema,
    /// as it was before. Either way every table opens under the property
    /// view of the catalog returned, so a property renamed since reads under
    /// its current name and a dropped property's column, even one sharing a
    /// current name, is unreachable.
    async fn bind_historical_schema(
        &self,
        snapshot: &mut Snapshot,
        catalog: Arc<Catalog>,
        commit: &str,
    ) -> Result<Arc<Catalog>> {
        let current = catalog.bound_schema_ir().ok_or_else(|| {
            OmniError::manifest_internal(
                "a historical read needs an identity-bound catalog".to_string(),
            )
        })?;
        let recorded = snapshot
            .schema_contract()
            .filter(|_| snapshot.records_schema());
        let catalog = match recorded {
            Some(identity) if identity != SchemaContractIdentity::from_ir(current)? => {
                let row = snapshot.read_schema_contract(self.uri()).await?;
                let (at, _) = validate_schema_contract_row(&row)?;
                Arc::new(catalog.at_commit(&at, commit)?)
            }
            _ => catalog,
        };
        snapshot.set_property_views(property_views(&catalog));
        Ok(catalog)
    }

    /// The catalog a pinned image plans against: the accepted one, or its
    /// re-rendering at the image's own vintage (RFC 0040 historical reads); one
    /// upgrade publication renames every table, so any retained table tells it.
    async fn catalog_for_image_vintage(
        &self,
        snapshot: &Snapshot,
        catalog: Arc<Catalog>,
    ) -> Result<Arc<Catalog>> {
        let mut image_vintage = None;
        for entry in snapshot.datasets() {
            match snapshot.open_dataset(&entry.type_key).await {
                Ok(image) => {
                    image_vintage = Some(crate::db::manifest::system_columns_at_image(
                        image.schema(),
                        &entry.type_key,
                    )?);
                    break;
                }
                Err(OmniError::HistoricalVersionReclaimed { .. }) => continue,
                Err(error) => return Err(error),
            }
        }
        let Some(image_vintage) = image_vintage else {
            return Ok(catalog);
        };
        if image_vintage == catalog.system_columns {
            return Ok(catalog);
        }
        let accepted_ir = catalog
            .bound_schema_ir()
            .ok_or_else(|| {
                OmniError::manifest_internal(
                    "runtime catalog is not bound to an accepted identity-bearing SchemaIR"
                        .to_string(),
                )
            })?
            .clone();
        let vintage_ir = if image_vintage == omnigraph_compiler::SYSTEM_COLUMNS_LEGACY {
            omnigraph_compiler::into_legacy_image_vintage(accepted_ir)
        } else {
            omnigraph_compiler::into_system_columns_vintage(accepted_ir)
        };
        omnigraph_compiler::validate_schema_ir(&vintage_ir).map_err(|error| {
            OmniError::manifest(format!(
                "the pinned image spells its system columns at another vintage than the accepted schema, which cannot be rendered there: {error}"
            ))
        })?;
        let mut rendered = build_catalog_from_ir(&vintage_ir)?;
        fixup_physical_schemas(&mut rendered)?;
        Ok(Arc::new(rendered))
    }

    /// Resolve a read target to its snapshot, without attaching read caches. A
    /// same-branch read reuses the warm coordinator behind a version probe and
    /// refreshes a stale one from the branch's `__manifest`.
    async fn resolve_target_inner(&self, target: &ReadTarget) -> Result<ResolvedTarget> {
        if let ReadTarget::Branch(branch) = target {
            let normalized = normalize_branch_name(branch)?;
            let (installed, mut next) = {
                let coord = self.coordinator.load_full();
                if normalized.as_deref() != coord.current_branch() {
                    drop(coord);
                    if let Some(resolved) = self
                        .cached_read_target(normalized.as_deref(), target)
                        .await?
                    {
                        return Ok(resolved);
                    }
                    return self.coordinator.load_full().resolve_target(target).await;
                }
                if coord.head_is_current().await? {
                    return warm_resolved_target(&coord, target).await;
                }
                let copy = GraphCoordinator::clone(&coord);
                (coord, copy)
            };
            let outcome = next.refresh().await?;
            let resolved = warm_resolved_target(&next, target).await?;
            if self.install_coordinator(next, &installed) && outcome.reloaded_rows() {
                self.invalidate_read_caches().await;
            }
            return Ok(resolved);
        }

        // Snapshot target: resolve through the commit graph as before.
        self.coordinator.load_full().resolve_target(target).await
    }

    // ─── Change detection ────────────────────────────────────────────────

    /// One bounded, deterministic page of the exact entity changes a graph
    /// commit made relative to its first parent, in graph vocabulary with
    /// exact before/after images. The parentless genesis commit has no diff;
    /// unprovable schema boundaries and reclaimed history return typed errors.
    pub async fn commit_changes_page(
        &self,
        commit_id: &str,
        scope: &crate::changes::ChangeFeedScope,
        page_token: Option<&str>,
        max_changes: Option<usize>,
        max_bytes: Option<u64>,
    ) -> Result<crate::changes::CommitChangesPage> {
        self.commit_changes_page_under(
            commit_id,
            scope,
            page_token,
            max_changes,
            max_bytes,
            crate::changes::default_change_lineage(),
        )
        .await
    }

    /// [`Self::commit_changes_page`] under one session's `change_lineage`,
    /// the door a [`crate::Session`] calls.
    pub async fn commit_changes_page_under(
        &self,
        commit_id: &str,
        scope: &crate::changes::ChangeFeedScope,
        page_token: Option<&str>,
        max_changes: Option<usize>,
        max_bytes: Option<u64>,
        lineage: ChangeLineage,
    ) -> Result<crate::changes::CommitChangesPage> {
        use crate::changes::token;

        let max_changes = max_changes.unwrap_or(crate::changes::COMMIT_CHANGES_DEFAULT_CHANGES);
        let max_bytes = max_bytes.unwrap_or(crate::changes::COMMIT_CHANGES_DEFAULT_BYTES);
        crate::changes::enumerate::validate_change_page_limits(max_changes, max_bytes)?;

        let map_gap = |error| match error {
            // A finite commit diff has no durable FEED cursor — recovery is the
            // baseline handshake — so `ChangeFeedGap.cursor` is None here. (It
            // previously carried the incoming `commit-page` page token, a
            // different token kind than the feed cursor this field holds
            // elsewhere; the kind-tagged decoder rejected it, but it was still a
            // wrong-typed value in the wire contract.)
            OmniError::HistoricalVersionReclaimed { .. } => OmniError::ChangeFeedGap {
                cursor: None,
                first_unreadable_commit_id: commit_id.to_string(),
            },
            error => error,
        };

        let coord = self.coordinator.load_full();
        let commit = coord.resolve_commit(&SnapshotId::new(commit_id)).await?;
        let Some(parent_id) = commit.parent_commit_id.clone() else {
            return Err(OmniError::CommitHasNoParent {
                graph_commit_id: commit.graph_commit_id,
            });
        };
        let child = coord
            .resolve_target(&ReadTarget::Snapshot(SnapshotId::new(
                commit.graph_commit_id.clone(),
            )))
            .await
            .map_err(&map_gap)?;
        let parent = coord
            .resolve_target(&ReadTarget::Snapshot(SnapshotId::new(parent_id)))
            .await
            .map_err(&map_gap)?;
        drop(coord);

        let graph_identity = self.schema_view.load().schema_identity_domain.clone();
        let filter_digest = token::filter_digest(scope);
        let resume = page_token
            .map(|encoded| {
                let decoded = token::decode_commit_page_token(encoded)?;
                if decoded.graph_identity != token::hashed_identity(&graph_identity)
                    || decoded.commit_id != commit_id
                {
                    return Err(token::cursor_rejected(
                        "commit changes page token does not match this graph and commit",
                    ));
                }
                if decoded.filter_digest != filter_digest {
                    return Err(token::cursor_rejected(
                        "commit changes page token was minted for a different filter scope",
                    ));
                }
                Ok(crate::changes::enumerate::ContinuationKey {
                    type_id: decoded.type_id,
                    position: decoded.position,
                    operation_rank: decoded.operation_rank,
                    change_index: decoded.change_index,
                })
            })
            .transpose()?;

        let mut budget = crate::changes::enumerate::PageBudget::new(max_changes, max_bytes);
        let mut changes = Vec::new();
        let outcome = crate::changes::enumerate::enumerate_commit_changes(
            &self.table_store,
            &parent.snapshot,
            &child.snapshot,
            &graph_identity,
            commit_id,
            crate::changes::enumerate::ChangeDiscovery::for_commit(lineage, &commit),
            scope,
            resume.as_ref(),
            &mut budget,
            &mut changes,
        )
        .await
        .map_err(map_gap)?;

        let next_page_token = match outcome {
            crate::changes::enumerate::CommitEnumeration::Complete => None,
            crate::changes::enumerate::CommitEnumeration::Truncated(key) => {
                Some(token::encode_token(&token::CommitPageTokenV1 {
                    version: token::TOKEN_VERSION,
                    kind: token::KIND_COMMIT_PAGE.to_string(),
                    graph_identity: token::hashed_identity(&graph_identity),
                    commit_id: commit_id.to_string(),
                    filter_digest,
                    type_id: key.type_id,
                    position: key.position,
                    operation_rank: key.operation_rank,
                    change_index: key.change_index,
                })?)
            }
            crate::changes::enumerate::CommitEnumeration::Exhausted { required_bytes } => {
                // A fresh page could not admit even one change: the single
                // change is larger than the byte ceiling. Never truncate the
                // image or fall back to keys-only output.
                return Err(OmniError::resource_limit(
                    "commit_changes_page_bytes",
                    max_bytes,
                    required_bytes,
                ));
            }
        };

        Ok(crate::changes::CommitChangesPage {
            block: crate::changes::GraphChangeBlock {
                cause: crate::changes::ChangeCause::from(&commit),
                changes,
            },
            next_page_token,
        })
    }

    /// One poll of the durable first-parent change feed. The durable cursor in
    /// the result advances only over complete commits; the server persists no
    /// consumer state, so any handle or process can resume from the caller's
    /// cursor.
    pub async fn poll_change_feed(
        &self,
        request: crate::changes::ChangeFeedRequest,
    ) -> Result<crate::changes::ChangeFeedPage> {
        self.poll_change_feed_under(request, crate::changes::default_change_lineage())
            .await
    }

    /// [`Self::poll_change_feed`] under one session's `change_lineage`, the
    /// door a [`crate::Session`] calls.
    pub async fn poll_change_feed_under(
        &self,
        request: crate::changes::ChangeFeedRequest,
        lineage: ChangeLineage,
    ) -> Result<crate::changes::ChangeFeedPage> {
        self.poll_change_feed_readable_under(request, &mut |_| true, lineage)
            .await
    }

    /// Poll after the caller has authorized the requested branch. Check each
    /// commit's authoring branch before deriving changes, including on resume.
    /// Return a completed prefix at a denial, or [`OmniError::Policy`] when
    /// the first pending commit is denied. The cursor never passes a denial.
    pub async fn poll_change_feed_readable_under(
        &self,
        request: crate::changes::ChangeFeedRequest,
        can_read: &mut ReadCheck<'_>,
        lineage: ChangeLineage,
    ) -> Result<crate::changes::ChangeFeedPage> {
        let branch = request
            .branch
            .as_deref()
            .filter(|branch| *branch != "main")
            .map(str::to_string);
        // Warm same-branch capture, mirroring `resolve_target_inner`: a poll of
        // the branch this handle is already bound to reuses the warm coordinator
        // (no cold manifest open, no lineage re-fold), so a caught-up poll's cost
        // does not grow with commit history. A different branch, or a stale
        // probe, falls back to the cold open / write-lock refresh.
        let requested = branch.as_deref();
        let cut =
            {
                let coord = self.coordinator.load_full();
                if requested == coord.current_branch() {
                    let held = coord.manifest_incarnation();
                    if coord.probe_latest_incarnation().await?.matches(&held) {
                        // The cut is a pure projection of the manifest, so while
                        // the incarnation (including the named BranchIdentifier)
                        // is unchanged the cached cut is exactly valid — a
                        // caught-up poll then pays O(1) CPU instead of re-cloning
                        // the whole lineage projection and re-walking to genesis
                        // on every poll.
                        let cached = self.feed_cut_cache.read().await.as_ref().and_then(
                            |(incarnation, cut)| {
                                (incarnation == &held && cut.branch.as_deref() == requested)
                                    .then(|| Arc::clone(cut))
                            },
                        );
                        match cached {
                            Some(cut) => cut,
                            None => {
                                let cut = Arc::new(coord.build_change_feed_cut().await?);
                                *self.feed_cut_cache.write().await = Some((held, Arc::clone(&cut)));
                                cut
                            }
                        }
                    } else {
                        let mut next = GraphCoordinator::clone(&coord);
                        let outcome = next.refresh().await?;
                        let refreshed_incarnation = next.manifest_incarnation();
                        let cut = Arc::new(next.build_change_feed_cut().await?);
                        if self.install_coordinator(next, &coord) && outcome.reloaded_rows() {
                            self.invalidate_read_caches().await;
                        }
                        *self.feed_cut_cache.write().await =
                            Some((refreshed_incarnation, Arc::clone(&cut)));
                        cut
                    }
                } else {
                    Arc::new(coord.capture_change_cut(requested).await?)
                }
            };
        // The cut is captured; every per-commit snapshot reopen inside `poll`
        // happens after this and lock-free. Tests delete/recreate the polled
        // branch here to prove `commit_snapshot`'s incarnation re-prove fails
        // closed instead of emitting a replacement branch's rows.
        fail(&CHANGE_FEED_POST_CAPTURE)?;
        let graph_identity = self.schema_view.load().schema_identity_domain.clone();
        crate::changes::feed::poll(
            self.uri(),
            &self.table_store,
            &graph_identity,
            &cut,
            &request,
            can_read,
            lineage,
        )
        .await
    }

    /// One bounded page of a graph diff (RFC 0030 §8): the net entity changes
    /// between two read targets, or between a source branch's merge base with
    /// a target and the source head, in the commit diff's entity shape and
    /// order, without a cause. The first page resolves both endpoints to
    /// exact graph commits; its page token keeps them, so later pages answer
    /// for the same commits whatever the named branches did since.
    pub async fn diff_page(
        &self,
        request: &crate::changes::GraphDiffRequest,
    ) -> Result<crate::changes::GraphDiffPage> {
        self.diff_page_under(request, crate::changes::default_change_lineage())
            .await
    }

    /// [`Self::diff_page`] under one session's `change_lineage`, the door a
    /// [`crate::Session`] calls.
    pub async fn diff_page_under(
        &self,
        request: &crate::changes::GraphDiffRequest,
        lineage: ChangeLineage,
    ) -> Result<crate::changes::GraphDiffPage> {
        let prepared = self.prepare_diff(request, None, lineage).await?;
        self.run_diff_page(prepared, lineage).await
    }

    /// [`Self::diff_page`] for a caller that may read only some branches.
    /// `can_read` answers for the branch each two-point side reads: a branch
    /// itself, or a commit's authored branch (an unpublished proposal's or
    /// unattached snapshot's recorded target). Each side is authorized as
    /// soon as it is classified, before the next side is looked at and before
    /// its snapshot opens, and a side `can_read` refuses is
    /// [`OmniError::ReadTargetNotFound`] naming it, exactly as a side that
    /// names nothing: the answer is not an existence oracle. A continuation
    /// classifies and authorizes its sides again, then reopens only the
    /// token's commits its sides reach: what a side resolves to now, or a
    /// commit `can_read` allows as a side of its own; any other is
    /// [`OmniError::ChangeCursorRejected`]. The branch form names its branches
    /// outright, so its caller authorizes them before the call, and
    /// `can_read` decides only a continuation's commits.
    pub async fn diff_page_readable(
        &self,
        request: &crate::changes::GraphDiffRequest,
        can_read: &mut ReadCheck<'_>,
    ) -> Result<crate::changes::GraphDiffPage> {
        self.diff_page_readable_under(request, can_read, crate::changes::default_change_lineage())
            .await
    }

    /// [`Self::diff_page_readable`] under one session's `change_lineage`.
    pub async fn diff_page_readable_under(
        &self,
        request: &crate::changes::GraphDiffRequest,
        can_read: &mut ReadCheck<'_>,
        lineage: ChangeLineage,
    ) -> Result<crate::changes::GraphDiffPage> {
        let prepared = self.prepare_diff(request, Some(can_read), lineage).await?;
        self.run_diff_page(prepared, lineage).await
    }

    /// Resolve a graph diff page request, reading lineage only: its endpoints
    /// and its continuation position. `ChangeLineage::Off` never pairs rows,
    /// so it skips the ancestry answer and its lineage reads.
    async fn prepare_diff(
        &self,
        request: &crate::changes::GraphDiffRequest,
        can_read: Option<&mut ReadCheck<'_>>,
        lineage: ChangeLineage,
    ) -> Result<PreparedDiffPage> {
        use crate::changes::token;

        let max_changes = request
            .max_changes
            .unwrap_or(crate::changes::COMMIT_CHANGES_DEFAULT_CHANGES);
        let max_bytes = request
            .max_bytes
            .unwrap_or(crate::changes::COMMIT_CHANGES_DEFAULT_BYTES);
        crate::changes::enumerate::validate_change_page_limits(max_changes, max_bytes)?;

        let graph_identity = self.schema_view.load().schema_identity_domain.clone();
        let filter_digest = token::filter_digest(&request.scope);
        let sides_digest = token::sides_digest(&request.sides);
        let (endpoints, resume) = match request.page_token.as_deref() {
            None => (
                self.resolve_diff_endpoints(&request.sides, can_read, lineage)
                    .await?,
                None,
            ),
            Some(encoded) => {
                let decoded = token::decode_diff_page_token(encoded)?;
                if decoded.graph_identity != token::hashed_identity(&graph_identity)
                    || decoded.sides != sides_digest
                {
                    return Err(token::cursor_rejected(
                        "diff page token does not match this graph and these sides",
                    ));
                }
                if decoded.filter_digest != filter_digest {
                    return Err(token::cursor_rejected(
                        "diff page token was minted for a different filter scope",
                    ));
                }
                // A caller with no read check reads every branch: its token
                // is held to the same sides, under an allow-all decision.
                let mut read_all = |_: &str| true;
                let can_read: &mut ReadCheck<'_> = match can_read {
                    Some(can_read) => can_read,
                    None => &mut read_all,
                };
                let endpoints = self
                    .reopen_diff_continuation(&request.sides, &decoded, can_read, lineage)
                    .await?;
                let resume = crate::changes::enumerate::ContinuationKey {
                    type_id: decoded.type_id,
                    position: decoded.position,
                    operation_rank: decoded.operation_rank,
                    change_index: decoded.change_index,
                };
                (endpoints, Some(resume))
            }
        };
        Ok(PreparedDiffPage {
            scope: request.scope.clone(),
            max_changes,
            max_bytes,
            graph_identity,
            filter_digest,
            sides_digest,
            endpoints,
            resume,
        })
    }

    /// Read one prepared graph diff page.
    async fn run_diff_page(
        &self,
        prepared: PreparedDiffPage,
        lineage: ChangeLineage,
    ) -> Result<crate::changes::GraphDiffPage> {
        use crate::changes::token;

        let PreparedDiffPage {
            scope,
            max_changes,
            max_bytes,
            graph_identity,
            filter_digest,
            sides_digest,
            endpoints,
            resume,
        } = prepared;
        // Reclaimed history under either endpoint is a typed gap naming the
        // diff's `to` commit; a diff has no feed cursor to resume.
        let to_commit_id = endpoints.to_commit_id.clone();
        let map_gap = |error| match error {
            OmniError::HistoricalVersionReclaimed { .. } => OmniError::ChangeFeedGap {
                cursor: None,
                first_unreadable_commit_id: to_commit_id.clone(),
            },
            error => error,
        };
        let mut budget = crate::changes::enumerate::PageBudget::new(max_changes, max_bytes);
        let mut changes = Vec::new();
        let outcome = crate::changes::enumerate::enumerate_commit_changes(
            &self.table_store,
            &endpoints.from_snapshot,
            &endpoints.to_snapshot,
            &graph_identity,
            &endpoints.to_commit_id,
            crate::changes::enumerate::ChangeDiscovery {
                lineage,
                linear_descent: endpoints.linear_descent,
            },
            &scope,
            resume.as_ref(),
            &mut budget,
            &mut changes,
        )
        .await
        .map_err(map_gap)?;

        let next_page_token = match outcome {
            crate::changes::enumerate::CommitEnumeration::Complete => None,
            crate::changes::enumerate::CommitEnumeration::Truncated(key) => {
                Some(token::encode_token(&token::DiffPageTokenV1 {
                    version: token::TOKEN_VERSION,
                    kind: token::KIND_DIFF_PAGE.to_string(),
                    graph_identity: token::hashed_identity(&graph_identity),
                    sides: sides_digest,
                    from_commit_id: endpoints.from_commit_id.clone(),
                    to_commit_id: endpoints.to_commit_id.clone(),
                    base_commit_id: endpoints.base_commit_id.clone(),
                    filter_digest,
                    type_id: key.type_id,
                    position: key.position,
                    operation_rank: key.operation_rank,
                    change_index: key.change_index,
                })?)
            }
            crate::changes::enumerate::CommitEnumeration::Exhausted { required_bytes } => {
                return Err(OmniError::resource_limit(
                    "commit_changes_page_bytes",
                    max_bytes,
                    required_bytes,
                ));
            }
        };

        Ok(crate::changes::GraphDiffPage {
            from_commit_id: endpoints.from_commit_id,
            to_commit_id: endpoints.to_commit_id,
            base_commit_id: endpoints.base_commit_id,
            changes,
            next_page_token,
        })
    }

    /// The merge base of `source` and `target` (RFC 0030 §8.4): the commit a
    /// merge of `source` into `target` would classify against, by the rule
    /// branch merge uses, with the two heads it was computed from. Reads
    /// lineage only.
    pub async fn merge_base(
        &self,
        source: &str,
        target: &str,
    ) -> Result<crate::changes::MergeBase> {
        let captured = self.capture_merge_base(source, target).await?;
        Ok(crate::changes::MergeBase {
            source_commit_id: captured.source_head,
            target_commit_id: captured.target_head,
            merge_base: captured.merge_base,
        })
    }

    /// Capture both branches from one view each and resolve their merge base.
    async fn capture_merge_base(&self, source: &str, target: &str) -> Result<CapturedMergeBase> {
        let source_branch = normalize_branch_name(source)?;
        let target_branch = normalize_branch_name(target)?;
        let (source_txn, target_txn, source_commits, target_commits) = self
            .open_merge_write_txns(source_branch.as_deref(), target_branch.as_deref())
            .await?;
        let source_head = source_txn
            .effective_graph_head
            .clone()
            .ok_or_else(|| OmniError::manifest("source branch has no head commit".to_string()))?;
        let target_head = target_txn
            .effective_graph_head
            .clone()
            .ok_or_else(|| OmniError::manifest("target branch has no head commit".to_string()))?;
        let merge_base = Self::resolve_merge_base(
            &source_commits.graph,
            &target_commits.graph,
            &source_head,
            &target_head,
        )
        .await?;
        Ok(CapturedMergeBase {
            source_head,
            target_head,
            merge_base,
            source_snapshot: source_txn.base,
            target_snapshot: target_txn.base,
            source_graph: source_commits.graph,
        })
    }

    /// Resolve a graph diff's sides to exact commits and their snapshots, each
    /// two-point side authorized by `can_read` before the next is looked at,
    /// and whether `to` descends linearly from `from` unless `lineage` is `Off`.
    async fn resolve_diff_endpoints(
        &self,
        sides: &crate::changes::GraphDiffSides,
        mut can_read: Option<&mut ReadCheck<'_>>,
        lineage: ChangeLineage,
    ) -> Result<DiffEndpoints> {
        match sides {
            crate::changes::GraphDiffSides::Between { from, to } => {
                let from_side = self
                    .authorized_diff_side(from, can_read.as_deref_mut())
                    .await?;
                let from_commit = match &from_side {
                    DiffReadTarget::Commit(commit) => Some(commit.clone()),
                    DiffReadTarget::Branch(_) => None,
                };
                let (from_commit_id, from_snapshot) = self.open_diff_side(from, from_side).await?;
                let to_side = self.authorized_diff_side(to, can_read).await?;
                let linear_descent = match to_side.commit_id() {
                    Some(to_commit_id) if lineage != ChangeLineage::Off => {
                        self.diff_descends_linearly(
                            &from_commit_id,
                            from_commit.as_ref(),
                            to_commit_id,
                            &to_side,
                        )
                        .await?
                    }
                    _ => false,
                };
                let (to_commit_id, to_snapshot) = self.open_diff_side(to, to_side).await?;
                Ok(DiffEndpoints {
                    from_commit_id,
                    to_commit_id,
                    base_commit_id: None,
                    linear_descent,
                    from_snapshot,
                    to_snapshot,
                })
            }
            crate::changes::GraphDiffSides::Branch { source, target } => {
                let captured = self.capture_merge_base(source, target).await?;
                let linear_descent = lineage != ChangeLineage::Off
                    && captured
                        .source_descends_linearly(
                            &captured.merge_base.graph_commit_id,
                            &captured.source_head,
                        )
                        .await?;
                let CapturedMergeBase {
                    source_head,
                    target_head,
                    merge_base,
                    source_snapshot,
                    target_snapshot,
                    ..
                } = captured;
                let base_commit_id = merge_base.graph_commit_id.clone();
                // The base is usually an ancestor neither head is at; when it
                // is one of the captured heads, its captured snapshot is the
                // base snapshot.
                let base_snapshot = if base_commit_id == source_head {
                    source_snapshot.clone()
                } else if base_commit_id == target_head {
                    target_snapshot
                } else {
                    self.diff_endpoint_snapshot(&base_commit_id, &base_commit_id)
                        .await?
                };
                Ok(DiffEndpoints {
                    from_commit_id: base_commit_id.clone(),
                    to_commit_id: source_head,
                    base_commit_id: Some(base_commit_id),
                    linear_descent,
                    from_snapshot: base_snapshot,
                    to_snapshot: source_snapshot,
                })
            }
        }
    }

    /// Whether a two-point diff page may pair rows by identity across the
    /// commits it opens: `to` descends from `from` through first parents with
    /// no merge commit after it, walked from `to` in the lineage of the branch
    /// the side `to_side` names. Every page asks for its own two commits: the
    /// first page for what its sides resolve to, a later one for what its
    /// token names, never the branch's head now. A side spelled as a commit,
    /// or a `from` of unknown generation, answers `false`.
    async fn diff_descends_linearly(
        &self,
        from: &str,
        from_commit: Option<&GraphCommit>,
        to: &str,
        to_side: &DiffReadTarget,
    ) -> Result<bool> {
        let DiffReadTarget::Branch(resolved) = to_side else {
            return Ok(false);
        };
        if to == from {
            return Ok(true);
        }
        let branch = resolved.branch.as_deref();
        {
            let coord = self.coordinator.load_full();
            if branch == coord.current_branch() {
                return Self::descends_linearly_from(&coord, from, from_commit, to).await;
            }
        }
        let cache = self.validated_cached_coordinator(branch).await?;
        let (_, coord) = cache
            .as_ref()
            .expect("validated authority cache entry is present");
        Self::descends_linearly_from(coord, from, from_commit, to).await
    }

    /// [`GraphCoordinator::descends_linearly_from`] for `from`, whose
    /// generation comes from its classified commit or from what the
    /// coordinator already holds.
    async fn descends_linearly_from(
        coord: &GraphCoordinator,
        from: &str,
        from_commit: Option<&GraphCommit>,
        to: &str,
    ) -> Result<bool> {
        let generation = match from_commit {
            Some(commit) => commit.generation,
            None => match coord.captured_commit(from)? {
                Some(commit) => commit.generation,
                None => return Ok(false),
            },
        };
        coord.descends_linearly_from(to, from, generation).await
    }

    /// Reopen the commits a diff page token names, once its sides reach them.
    /// The sides are classified and authorized as the first page did, then
    /// each commit is checked. A token is checksummed, not signed, so its
    /// commits are the caller's claim. A commit is reached when its side
    /// resolves to it now, or, for a side that moves (a branch head, a merge
    /// base), when it was an earlier head of the side's branch or the caller
    /// could name it as a side itself. A side spelled as a commit reaches only
    /// that commit. A commit the sides do not reach, unknown or unreadable
    /// alike, refuses the page before any snapshot opens. Each commit opens
    /// through what reached it, so a continuation reads what its first page
    /// read and never asks another branch for a commit its side holds.
    async fn reopen_diff_continuation(
        &self,
        sides: &crate::changes::GraphDiffSides,
        decoded: &crate::changes::token::DiffPageTokenV1,
        can_read: &mut ReadCheck<'_>,
        lineage: ChangeLineage,
    ) -> Result<DiffEndpoints> {
        use crate::changes::GraphDiffSides;
        let from = &decoded.from_commit_id;
        let to = &decoded.to_commit_id;
        let linear_descent;
        let (from_reach, to_reach) = match sides {
            GraphDiffSides::Between {
                from: from_side,
                to: to_side,
            } => {
                if decoded.base_commit_id.is_some() {
                    return Err(diff_token_unreached());
                }
                let from_now = self
                    .authorized_diff_side(from_side, Some(&mut *can_read))
                    .await?;
                let to_now = self
                    .authorized_diff_side(to_side, Some(&mut *can_read))
                    .await?;
                let from_commit = match &from_now {
                    DiffReadTarget::Commit(commit) if commit.graph_commit_id == *from => {
                        Some(commit.clone())
                    }
                    _ => None,
                };
                linear_descent = lineage != ChangeLineage::Off
                    && self
                        .diff_descends_linearly(from, from_commit.as_ref(), to, &to_now)
                        .await?;
                (
                    self.reach_side(from, from_side, from_now, can_read).await?,
                    self.reach_side(to, to_side, to_now, can_read).await?,
                )
            }
            GraphDiffSides::Branch { source, target } => {
                if decoded.base_commit_id.as_ref() != Some(from) {
                    return Err(diff_token_unreached());
                }
                let source_branch = normalize_branch_name(source)?;
                let target_branch = normalize_branch_name(target)?;
                let captured = self.capture_merge_base(source, target).await?;
                linear_descent = lineage != ChangeLineage::Off
                    && captured.source_descends_linearly(from, to).await?;
                let CapturedMergeBase {
                    source_head,
                    target_head,
                    merge_base: base,
                    source_snapshot,
                    target_snapshot,
                    ..
                } = captured;
                let from_reach = if *from == base.graph_commit_id {
                    if *from == source_head {
                        DiffReach::Resolved(Box::new(source_snapshot.clone()))
                    } else if *from == target_head {
                        DiffReach::Resolved(Box::new(target_snapshot))
                    } else {
                        DiffReach::ById(from.clone())
                    }
                } else {
                    self.reach_moved(from, &[source_branch.clone(), target_branch], can_read)
                        .await?
                };
                let to_reach = if *to == source_head {
                    DiffReach::Resolved(Box::new(source_snapshot))
                } else {
                    self.reach_moved(to, &[source_branch], can_read).await?
                };
                (from_reach, to_reach)
            }
        };
        Ok(DiffEndpoints {
            from_commit_id: from.clone(),
            to_commit_id: to.clone(),
            base_commit_id: decoded.base_commit_id.clone(),
            linear_descent,
            from_snapshot: self.open_reached(from, from_reach).await?,
            to_snapshot: self.open_reached(to, to_reach).await?,
        })
    }

    /// How the commit `named` is reached from the two-point side `spelling`,
    /// classified now as `side`.
    async fn reach_side(
        &self,
        named: &str,
        spelling: &str,
        side: DiffReadTarget,
        can_read: &mut ReadCheck<'_>,
    ) -> Result<DiffReach> {
        match side {
            DiffReadTarget::Branch(resolved)
                if resolved.graph_commit_id.as_deref() == Some(named) =>
            {
                Ok(DiffReach::Resolved(Box::new(resolved.snapshot)))
            }
            DiffReadTarget::Branch(resolved) => {
                self.reach_moved(named, &[resolved.branch], can_read).await
            }
            DiffReadTarget::Commit(commit) if commit.graph_commit_id == named => {
                Ok(DiffReach::ById(spelling.to_string()))
            }
            DiffReadTarget::Commit(_) => Err(diff_token_unreached()),
        }
    }

    /// How the commit `named` is reached from a side that moved since the
    /// first page and follows `branches`: as an earlier head of one of them,
    /// else as a commit the caller could name as a side itself.
    async fn reach_moved(
        &self,
        named: &str,
        branches: &[Option<String>],
        can_read: &mut ReadCheck<'_>,
    ) -> Result<DiffReach> {
        for branch in branches {
            if let Some(coordinator) = self.headed_by(branch.as_deref(), named).await? {
                return Ok(DiffReach::Head(Box::new(coordinator)));
            }
        }
        match self.authorized_diff_side(named, Some(can_read)).await {
            Ok(DiffReadTarget::Commit(commit)) if commit.graph_commit_id == named => {
                Ok(DiffReach::ById(named.to_string()))
            }
            Ok(_)
            | Err(OmniError::ReadTargetNotFound { .. })
            | Err(OmniError::AmbiguousReadTarget { .. }) => Err(diff_token_unreached()),
            Err(error) => Err(error),
        }
    }

    /// The coordinator of `branch` when `commit_id` was a head of it: walking
    /// first parents from the branch's head now, it is reached before any
    /// commit another branch published, within
    /// [`DIFF_CONTINUATION_WALK_COMMITS`] commits. A head another branch
    /// published, such as a fork's first head, is reached this way, though the
    /// caller may not read the branch that published it; a commit below it is
    /// not. The walk reads the commits the branch published since, which its
    /// `__manifest` usually still buffers.
    async fn headed_by(
        &self,
        branch: Option<&str>,
        commit_id: &str,
    ) -> Result<Option<GraphCoordinator>> {
        let coordinator = self.open_coordinator_for_branch(branch).await?;
        let branch = branch.unwrap_or("main");
        let mut next = coordinator
            .head_commit_id()
            .await?
            .map(|id| id.as_str().to_string());
        for _ in 0..DIFF_CONTINUATION_WALK_COMMITS {
            let Some(id) = next else {
                return Ok(None);
            };
            if id == commit_id {
                return Ok(Some(coordinator));
            }
            let commit = coordinator.resolve_commit(&SnapshotId::new(&id)).await?;
            if commit.graph_branch.as_deref().unwrap_or("main") != branch {
                return Ok(None);
            }
            next = commit.parent_commit_id;
        }
        Ok(None)
    }

    /// The graph as of `commit_id`, opened through what reached it.
    async fn open_reached(&self, commit_id: &str, reach: DiffReach) -> Result<Snapshot> {
        match reach {
            DiffReach::Resolved(snapshot) => Ok(*snapshot),
            DiffReach::ById(spelling) => self.diff_endpoint_snapshot(commit_id, &spelling).await,
            DiffReach::Head(coordinator) => coordinator
                .resolve_target(&ReadTarget::Snapshot(SnapshotId::new(commit_id)))
                .await
                .map(|resolved| resolved.snapshot)
                .map_err(|error| match error {
                    OmniError::BranchNotFound { .. } => OmniError::ReadTargetNotFound {
                        target: commit_id.to_string(),
                    },
                    error => error,
                }),
        }
    }

    /// The graph as of one commit, published or not.
    async fn commit_snapshot(&self, commit_id: &str) -> Result<Snapshot> {
        Ok(self
            .coordinator
            .load_full()
            .resolve_target(&ReadTarget::Snapshot(SnapshotId::new(commit_id)))
            .await?
            .snapshot)
    }

    /// The graph as of one diff endpoint commit. A commit whose writing
    /// branch is gone, or that a raced branch deletion hides mid-lookup, is
    /// no longer readable: it is the not-found of the spelling that named it,
    /// never the branch its record names, which the caller may not be allowed
    /// to learn.
    async fn diff_endpoint_snapshot(&self, commit_id: &str, spelling: &str) -> Result<Snapshot> {
        self.commit_snapshot(commit_id)
            .await
            .map_err(|error| match error {
                OmniError::BranchNotFound { .. } => OmniError::ReadTargetNotFound {
                    target: spelling.to_string(),
                },
                error => error,
            })
    }

    /// Open one classified and authorized diff endpoint: its commit and the
    /// graph as of it.
    async fn open_diff_side(
        &self,
        side: &str,
        classified: DiffReadTarget,
    ) -> Result<(String, Snapshot)> {
        match classified {
            DiffReadTarget::Branch(resolved) => {
                let commit_id = resolved.graph_commit_id.ok_or_else(|| {
                    OmniError::manifest(format!("branch '{side}' has no head commit"))
                })?;
                Ok((commit_id, resolved.snapshot))
            }
            DiffReadTarget::Commit(commit) => {
                let snapshot = self
                    .diff_endpoint_snapshot(&commit.graph_commit_id, side)
                    .await?;
                Ok((commit.graph_commit_id, snapshot))
            }
        }
    }

    /// Classify one diff side, then, when the caller may read only some
    /// branches, authorize the branch it reads before anything else is
    /// resolved: a refused side is the not-found of a side that names
    /// nothing.
    async fn authorized_diff_side(
        &self,
        side: &str,
        can_read: Option<&mut ReadCheck<'_>>,
    ) -> Result<DiffReadTarget> {
        let classified = self.classify_diff_read_target(side).await?;
        if let Some(can_read) = can_read
            && !can_read(&classified.read_branch())
        {
            return Err(OmniError::ReadTargetNotFound {
                target: side.to_string(),
            });
        }
        Ok(classified)
    }

    /// Classify one diff endpoint: a live branch (its head now) or a graph
    /// commit. A string naming both is refused, never resolved by precedence;
    /// one naming neither is a typed not-found carrying only the caller's
    /// spelling.
    async fn classify_diff_read_target(&self, target: &str) -> Result<DiffReadTarget> {
        if target.is_empty() {
            return Err(OmniError::manifest("a diff endpoint cannot be empty"));
        }
        // A branch name and a commit id are both taken as written, so a
        // spelling neither could be is refused rather than trimmed.
        ensure_canonical_branch_name(target)?;
        // A string the branch-name rules refuse cannot name a branch; that is
        // not an error here, since it may still name a commit.
        let as_branch = match normalize_branch_name(target) {
            Err(_) => None,
            Ok(_) => match self.resolved_target(ReadTarget::branch(target)).await {
                Ok(resolved) => Some(resolved),
                Err(OmniError::BranchNotFound { .. }) => None,
                Err(error) => return Err(error),
            },
        };
        // Every graph commit id is minted canonical, a ULID or an `hb1`
        // address, so any other spelling names no commit and needs no lookup.
        // The lookup is not free: on a miss it checks out every live branch's
        // `__manifest`, which a branch name like `main` would otherwise pay.
        let as_commit = if !omnigraph_core::graph_commit_id::is_valid_graph_commit_id(target) {
            None
        } else {
            match self
                .coordinator
                .load_full()
                .resolve_commit(&SnapshotId::new(target))
                .await
            {
                Ok(commit) => Some(commit),
                Err(OmniError::Manifest(error)) if error.kind == ManifestErrorKind::NotFound => {
                    None
                }
                Err(OmniError::BranchNotFound { .. }) => None,
                Err(error) => return Err(error),
            }
        };
        match (as_branch, as_commit) {
            (Some(_), Some(_)) => Err(OmniError::AmbiguousReadTarget {
                target: target.to_string(),
            }),
            (Some(resolved), None) => Ok(DiffReadTarget::Branch(Box::new(resolved))),
            (None, Some(commit)) => Ok(DiffReadTarget::Commit(commit)),
            (None, None) => Err(OmniError::ReadTargetNotFound {
                target: target.to_string(),
            }),
        }
    }

    pub async fn entity_at_target(
        &self,
        target: impl Into<ReadTarget>,
        type_key: &str,
        id: &str,
    ) -> Result<Option<serde_json::Value>> {
        export::entity_at_target(self, target, type_key, id).await
    }

    /// Read one entity of `type_key` at a specific graph-manifest version via
    /// time travel (on-demand enrichment).
    pub async fn entity_at(
        &self,
        type_key: &str,
        id: &str,
        graph_manifest_version: u64,
    ) -> Result<Option<serde_json::Value>> {
        export::entity_at(self, type_key, id, graph_manifest_version).await
    }

    /// Create a Snapshot at any historical graph-manifest version.
    pub async fn snapshot_at_graph_manifest_version(
        &self,
        graph_manifest_version: u64,
    ) -> Result<Snapshot> {
        self.ensure_schema_state_valid().await?;
        self.coordinator
            .load_full()
            .snapshot_at_graph_manifest_version(graph_manifest_version)
            .await
    }

    pub async fn export_jsonl(&self, branch: &str, type_names: &[String]) -> Result<String> {
        export::export_jsonl(self, ReadTarget::branch(branch), type_names).await
    }

    pub async fn export_jsonl_to_writer<W: Write>(
        &self,
        branch: &str,
        type_names: &[String],
        writer: &mut W,
    ) -> Result<()> {
        export::export_jsonl_to_writer(self, ReadTarget::branch(branch), type_names, writer).await
    }

    /// [`Self::export_jsonl`] at a read target, a branch head or a captured
    /// snapshot: the rows a query at that target reads. GQT's reference
    /// comparison reads a step's target through it.
    #[doc(hidden)]
    pub async fn export_jsonl_at(
        &self,
        target: impl Into<ReadTarget>,
        type_names: &[String],
    ) -> Result<String> {
        export::export_jsonl(self, target, type_names).await
    }

    /// Stream export rows without a defined physical row order.
    ///
    /// The logical row encoding and coherent branch cut match
    /// [`Self::export_jsonl_to_writer`]. This variant avoids ordered-scan work
    /// for commutative consumers; callers must not infer meaning from emission
    /// order.
    #[doc(hidden)]
    pub async fn export_jsonl_unordered_to_writer<W: Write>(
        &self,
        branch: &str,
        type_names: &[String],
        writer: &mut W,
    ) -> Result<()> {
        export::export_jsonl_unordered_to_writer(self, branch, type_names, writer).await
    }

    /// The change-feed baseline handshake: stream one exact data-only entity
    /// snapshot pinned at a coherently captured branch head into `writer` and
    /// return that head's commit id plus the cursor that resumes the feed
    /// immediately after it. A failed export returns `Err` — a usable cursor
    /// never outlives a broken snapshot.
    ///
    /// The snapshot uses export's line format, except that a ranged external
    /// Blob reference, which export refuses, is described as
    /// `{"uri", "offset", "length"}` as in change images: the consumer starts
    /// from exactly this state, and refusing would leave the graph with no
    /// baseline at all.
    pub async fn capture_change_baseline<W: Write>(
        &self,
        branch: &str,
        scope: &crate::changes::ChangeFeedScope,
        writer: &mut W,
    ) -> Result<crate::changes::ChangeBaseline> {
        export::capture_change_baseline(self, branch, scope, writer).await
    }

    // ─── Graph index ──────────────────────────────────────────────────────

    /// Get or build the graph index for the current snapshot.
    pub async fn graph_index(&self) -> Result<Arc<crate::graph_index::GraphIndex>> {
        table_ops::graph_index(self).await
    }

    /// The graph index of `edge_types` at `snapshot`, from this handle's
    /// cache: a live target and a historical version whose edge tables are
    /// the same share one index.
    pub(crate) async fn graph_index_for_snapshot(
        &self,
        snapshot: &Snapshot,
        edge_types: &std::collections::HashMap<String, (String, String)>,
        system_columns: SystemColumns,
    ) -> Result<Arc<crate::graph_index::GraphIndex>> {
        table_ops::graph_index_for_snapshot(self, snapshot, edge_types, system_columns).await
    }

    /// [`Self::ensure_indices_on_as`] on this handle's current branch,
    /// returning only what it left pending.
    pub async fn ensure_indices_as(&self, actor: Option<&str>) -> Result<Vec<PendingIndex>> {
        Ok(table_ops::ensure_indices_as(self, actor).await?.pending)
    }

    /// Bring the selected branch's declared indexes up to its rows: build
    /// every declared BTREE, full-text and vector index a table lacks, and
    /// rebuild whole every BTREE or vector index that leaves a current
    /// fragment uncovered. Each table's work stages as one detached
    /// `CreateIndex` on its pinned version, and every table publishes in one
    /// graph commit on the branch; other branches and historical snapshots
    /// keep their indexes. Idempotent: a branch with nothing to do publishes
    /// nothing.
    ///
    /// Requires `maintain` on the selected branch before any effect and
    /// records the actor in the publication. Plans from one graph-manifest
    /// and schema token and builds the artifacts before taking the schema →
    /// branch → sorted table gates, then revalidates that authority under
    /// them; a lost race publishes nothing.
    ///
    /// Pending, not errors, and reads stay correct meanwhile: a vector
    /// property with no trainable vectors yet, and full-text coverage, which
    /// only the explicit full rebuild ([`Self::rebuild_full_text_indices_on_as`])
    /// refreshes; the rows it does not cover are matched with the index's
    /// analyzer.
    pub async fn ensure_indices_on_as(
        &self,
        branch: &str,
        actor: Option<&str>,
    ) -> Result<IndexBuildResult> {
        table_ops::ensure_indices_on_as(self, branch, actor).await
    }

    /// The status of every declared index of `branch`'s types, from one pinned
    /// snapshot: for each, a state (`current`, `missing`, `lagging`,
    /// `incompatible`, `unbuildable` or `unsupported`), a reason, and the
    /// entities it covers and does not. A read built on the enumeration and
    /// segment rules `index build` plans with, and on the search gate's own
    /// verifier for `incompatible`, so the report and the build agree; it
    /// publishes nothing and starts nothing. A
    /// load builds no index, so a loaded type reports `missing` until `index
    /// build` (or a served `optimize`) runs. `only` restricts the report to
    /// those table keys (`node:Person`). Answers are correct in every state; the
    /// states differ in cost, and `incompatible` in whether a full-text search
    /// is served at all.
    pub async fn index_status(
        &self,
        branch: &str,
        only: Option<&std::collections::BTreeSet<String>>,
    ) -> Result<IndexStatusReport> {
        let branch = normalize_branch_name(branch)?;
        table_ops::index_status_on_branch(
            self,
            branch.as_deref(),
            only,
            table_ops::TrainabilityProbe::Probe,
        )
        .await
    }

    /// [`Self::index_status_unprobed`] read at the graph commit `commit_id`
    /// (a load's own commit) rather than at the branch head.
    pub async fn index_status_unprobed_at_commit(
        &self,
        branch: &str,
        commit_id: &str,
        only: Option<&std::collections::BTreeSet<String>>,
    ) -> Result<IndexStatusReport> {
        let branch = normalize_branch_name(branch)?;
        let snapshot = self
            .snapshot_of(ReadTarget::snapshot(SnapshotId::new(commit_id)))
            .await?;
        table_ops::index_status_on_snapshot(
            self,
            branch.as_deref(),
            snapshot,
            only,
            table_ops::TrainabilityProbe::Skip,
        )
        .await
    }

    /// [`Self::index_status`] without the trainability probe: a vector
    /// property whose index is absent reports `missing`, never `unbuildable`,
    /// because deciding it scans the column. For the paths that run after every
    /// load and on every readiness refresh, where the report must stay a
    /// metadata read.
    pub async fn index_status_unprobed(
        &self,
        branch: &str,
        only: Option<&std::collections::BTreeSet<String>>,
    ) -> Result<IndexStatusReport> {
        let branch = normalize_branch_name(branch)?;
        table_ops::index_status_on_branch(
            self,
            branch.as_deref(),
            only,
            table_ops::TrainabilityProbe::Skip,
        )
        .await
    }

    /// Fully rebuild all declared or existing supported full-text indexes from
    /// the selected branch's current rows, publishing all tables together.
    /// Inherited tables are first-touch forked; other branches and historical
    /// snapshots retain their original indexes. Scalar/vector indexes are kept.
    /// Rebuilt full-text indexes use each property's declared analyzer
    /// profile, or the engine's default analyzer where none is declared,
    /// including indexes originally created externally with custom tokenizer
    /// settings.
    ///
    /// Unlike [`Self::ensure_indices_on_as`], this replaces existing FTS
    /// indexes even when their row coverage is complete. It establishes the
    /// supported analyzer generation after an upgrade; it does not rewrite old
    /// history.
    ///
    /// Requires `maintain` on the selected branch before any effect and
    /// records the actor in the graph publication.
    pub async fn rebuild_full_text_indices_on_as(
        &self,
        branch: &str,
        actor: Option<&str>,
    ) -> Result<FullTextIndexRebuildResult> {
        table_ops::rebuild_full_text_indices_on_as(self, branch, actor).await
    }

    #[cfg(feature = "failpoints")]
    #[doc(hidden)]
    pub async fn failpoint_publish_table_head_without_index_rebuild_for_test(
        &self,
        branch: &str,
        type_key: &str,
        table_branch: Option<&str>,
    ) -> Result<u64> {
        table_ops::failpoint_publish_table_head_without_index_rebuild_for_test(
            self,
            branch,
            type_key,
            table_branch,
        )
        .await
    }

    /// Compact small Lance fragments into fewer larger ones across the
    /// backing datasets `request` selects on `main`, and catch up their
    /// indexes. See [`optimize`] for details. Requires `maintain` on `main`
    /// before any effect and records `actor` in the publication.
    pub async fn optimize_as(
        &self,
        actor: Option<&str>,
        request: optimize::OptimizeRequest,
    ) -> Result<optimize::OptimizeReport> {
        optimize::optimize_all_datasets(self, actor, request).await
    }

    /// Remove Lance manifests (and the fragments they uniquely own) per the
    /// given [`optimize::CleanupPolicyOptions`]. Destructive to version
    /// history. See [`optimize`] for details. Requires `reclaim` before any
    /// effect; a run covers every branch, so the check names none. If main
    /// is claimed, the handle must hold its current claim to start the sweep.
    pub async fn cleanup_as(
        &self,
        options: optimize::CleanupPolicyOptions,
        actor: Option<&str>,
    ) -> Result<Vec<optimize::DatasetCleanupStats>> {
        optimize::cleanup_all_datasets(self, options, actor).await
    }

    /// The tracing collector's plan for `options`, deleting nothing, writing
    /// nothing and taking no writer gate, so read access to the graph is
    /// enough: each live branch is judged from one `__manifest` snapshot, and
    /// a publication that lands during the run is judged by the next one.
    /// Unreferenced objects are dated by this host's clock, not the store's,
    /// so the plan estimates what a sweep starting now would collect; only a
    /// sweep (`cleanup_as`) reads the store's clock, which writes one object
    /// per store.
    pub async fn cleanup_plan(
        &self,
        options: optimize::CleanupPolicyOptions,
    ) -> Result<collector::CollectorReport> {
        let branches = optimize::cleanup_graph_branches(self).await?;
        let cutoff = options.cutoff(crate::dst_clock::now_utc)?;
        let mut clock = collector::OrphanClock::advisory(crate::dst_clock::now_utc());
        collector::plan_collection(self, options.keep_versions, cutoff, &branches, &mut clock).await
    }

    /// The marked paths of `report` that the tables' object stores do not
    /// hold, as `(location, path)`; empty when the collector's safety
    /// predicate holds.
    pub async fn cleanup_plan_missing_paths(
        &self,
        report: &collector::CollectorReport,
    ) -> Result<Vec<(String, String)>> {
        collector::missing_marked_paths(self, report).await
    }

    /// Capture exact retained object paths before cleanup, including inherited
    /// files and every legacy index member, for an independent later probe.
    pub async fn cleanup_plan_path_snapshot(
        &self,
        report: &collector::CollectorReport,
    ) -> Result<collector::CollectorPathSnapshot> {
        collector::capture_marked_paths(self, report).await
    }

    pub(crate) async fn active_branch(&self) -> Option<String> {
        self.coordinator
            .load_full()
            .current_branch()
            .map(str::to_string)
    }

    /// Conservative table-gate envelope for graph-level control/maintenance.
    ///
    /// Legacy writers acquire `(table_key, target_branch)` gates but do not
    /// all acquire the coarse schema/branch gates yet. A native branch
    /// operation or version-GC barrier therefore takes every catalog table key on
    /// each graph branch it can affect before its final authority recheck. This is
    /// intentionally broader than mutation/load's exact touched-dataset set.
    pub(crate) fn table_queue_keys_for_branches(
        &self,
        branches: &[Option<String>],
        catalog: &Catalog,
    ) -> Vec<crate::db::write_queue::TableQueueKey> {
        let table_keys = optimize::all_table_keys(catalog);
        let mut queue_keys = Vec::with_capacity(table_keys.len() * branches.len());
        for branch in branches {
            for table_key in &table_keys {
                queue_keys.push((table_key.clone(), branch.clone()));
            }
        }
        queue_keys
    }

    /// Remove the captured manifest branch authority; cleanup owns table forks.
    async fn delete_captured_branch_storage(
        &self,
        branch: &str,
        target: &mut GraphCoordinator,
    ) -> Result<()> {
        let active = self
            .coordinator
            .load_full()
            .current_branch()
            .map(str::to_string);
        if active.as_deref() == Some(branch) {
            return Err(OmniError::manifest_conflict(format!(
                "cannot delete currently active branch '{}'",
                branch
            )));
        }

        let expected_identifier = target
            .branch_identifier()
            .await
            .map_err(OmniError::before_effect)?;

        // Authority removal is the logical branch deletion. Lance tree cleanup
        // follows that ref removal. The disposable target capture supplies the
        // exact native ref identity, so delete/recreate ABA cannot substitute a
        // replacement branch underneath the validated snapshot.
        target
            .branch_delete_captured(branch, &expected_identifier)
            .await?;
        // No read cache is cleared: a branch control changes no cache key.
        // Graph tables never carry a branch's own ref, and a recreated
        // branch's writes get new random detached pins, so a dead branch's
        // handles and topology never match a later key; the LRUs drop them
        // (docs/dev/execution.md, "Graph index cache").
        Ok(())
    }

    pub(crate) fn normalize_branch_name(branch: &str) -> Result<Option<String>> {
        normalize_branch_name(branch)
    }

    /// Cooperatively exclude a live immutable export while a control may
    /// remove or reuse its exact path/version coordinates.
    pub(super) fn reserve_export_destructive_control(
        &self,
    ) -> Result<crate::db::write_queue::ExportDestructivePermit> {
        self.write_queue()
            .try_acquire_export_destructive()
            .ok_or_else(|| OmniError::ResourceLimitExceeded {
                resource: "stream_export_slots".to_string(),
                limit: 1,
                actual: 2,
            })
    }

    pub async fn branch_create(&self, name: &str) -> Result<()> {
        self.branch_create_as(name, None).await
    }

    /// Create from the bound branch. Use the same source and destination
    /// for authorization and capture as an explicit branch start.
    pub async fn branch_create_as(&self, name: &str, actor: Option<&str>) -> Result<()> {
        let source = self.active_branch().await;
        self.enforce_branch_create_from(source.as_deref().unwrap_or("main"), name, actor)?;
        let target = normalize_branch_name(name)?
            .ok_or_else(|| OmniError::manifest("cannot create branch 'main'".to_string()))?;
        let _export_exclusion = self.reserve_export_destructive_control()?;
        self.ensure_schema_state_valid()
            .await
            .map_err(OmniError::before_effect)?;
        fail(&BRANCH_CONTROL_PRE_GATES).map_err(OmniError::before_effect)?;
        let _schema_permit = self.write_queue().acquire_schema_exclusive().await?;
        let _branch_guards = self
            .write_queue()
            .acquire_branches(&[source.clone(), Some(target.clone())])
            .await?;
        let branches = [source.clone(), Some(target.clone())];
        let installed = self.coordinator.load_full();
        let warm_snapshot = installed.snapshot();
        let (control_catalog, identity) = self
            .accepted_catalog_for_snapshot(&warm_snapshot)
            .await
            .map_err(OmniError::before_effect)?;
        let table_queue_keys = self.table_queue_keys_for_branches(&branches, &control_catalog);
        let table_guards = self.write_queue().acquire_many(&table_queue_keys).await?;
        self.ensure_schema_state_valid()
            .await
            .map_err(OmniError::before_effect)?;
        let mut source_coord = self
            .capture_branch_control_source(source.as_deref())
            .await
            .map_err(OmniError::before_effect)?;
        let (_control_catalog, _table_guards) = self
            .join_control_catalog_to_capture(
                control_catalog,
                &identity,
                &branches,
                table_guards,
                &source_coord,
                "branch_create",
            )
            .await
            .map_err(OmniError::before_effect)?;
        // A create changes no read-cache key; see `delete_captured_branch_storage`.
        source_coord.branch_create(&target).await?;
        if installed.current_branch().is_none() && source_coord.current_branch().is_none() {
            self.install_coordinator(source_coord, &installed);
        }
        Ok(())
    }

    pub async fn branch_create_from(
        &self,
        from: impl Into<ReadTarget>,
        name: &str,
    ) -> Result<BranchCreated> {
        self.branch_create_from_as(from, name, None).await
    }

    pub(crate) fn enforce_branch_create_from(
        &self,
        source: &str,
        target: &str,
        actor: Option<&str>,
    ) -> Result<()> {
        self.enforce(
            omnigraph_policy::PolicyAction::BranchCreate,
            &omnigraph_policy::ResourceScope::BranchTransition {
                source: source.to_string(),
                target: target.to_string(),
            },
            actor,
        )
    }

    /// Create `name` from `from` with an explicit actor for engine-layer
    /// policy enforcement (MR-722 fan-out): a branch, whose head the new
    /// branch starts at, or a published graph commit
    /// ([`ReadTarget::Snapshot`]), which the new branch starts at with that
    /// commit's data and history. Returns the branch forked and the commit
    /// the new branch starts at.
    ///
    /// Scope is `BranchTransition { source, target }` — matches the
    /// HTTP-layer convention at `server_branch_create`
    /// (branch=Some(from), target_branch=Some(name)), so engine and
    /// HTTP fire the same Cedar decision. A commit start's source is the
    /// branch a control on the commit addresses
    /// ([`Self::commit_target_branch`]); a denial answers the not-found an
    /// unknown id answers, so the id discloses neither existence nor
    /// publication state. An unpublished commit and an unattached snapshot
    /// are refused: neither is any branch's history.
    pub async fn branch_create_from_as(
        &self,
        from: impl Into<ReadTarget>,
        name: &str,
        actor: Option<&str>,
    ) -> Result<BranchCreated> {
        let start = match from.into() {
            ReadTarget::Branch(branch) => {
                self.enforce_branch_create_from(&branch, name, actor)?;
                CreateStart::Head(branch)
            }
            ReadTarget::Snapshot(id) => {
                let addressed = self.addressed_commit(id.as_str()).await?;
                let source = addressed.target_branch().unwrap_or("main");
                match self.enforce_branch_create_from(source, name, actor) {
                    Err(OmniError::Policy(_)) if actor.is_some() => {
                        return Err(commit_not_found(&id));
                    }
                    decision => decision?,
                }
                match addressed {
                    AddressedCommit::Published(commit) => CreateStart::Commit(commit),
                    AddressedCommit::Proposal(_) => {
                        return Err(OmniError::branch_start_refused(
                            id.as_str(),
                            BranchStartRefusal::UnpublishedCommit,
                        )
                        .before_effect());
                    }
                    AddressedCommit::Unattached(_) => {
                        return Err(OmniError::branch_start_refused(
                            id.as_str(),
                            BranchStartRefusal::UnattachedSnapshot,
                        )
                        .before_effect());
                    }
                }
            }
        };
        // Keep the capture and the start proof out of every caller's frame.
        Box::pin(self.branch_create_from_impl(start, name)).await
    }

    async fn branch_create_from_impl(
        &self,
        start: CreateStart,
        name: &str,
    ) -> Result<BranchCreated> {
        // The source a commit start clones is the branch incarnation that
        // wrote the commit, where the version that published it lives.
        let branch = match &start {
            CreateStart::Head(branch) => normalize_branch_name(branch)?,
            CreateStart::Commit(commit) => match commit.graph_branch.as_deref() {
                Some(branch) => normalize_branch_name(branch)?,
                None => None,
            },
        };
        let target_branch = normalize_branch_name(name)?
            .ok_or_else(|| OmniError::manifest("cannot create branch 'main'".to_string()))?;
        let _export_exclusion = self.reserve_export_destructive_control()?;
        self.ensure_schema_state_valid()
            .await
            .map_err(OmniError::before_effect)?;
        fail(&BRANCH_CONTROL_PRE_GATES).map_err(OmniError::before_effect)?;
        let _schema_permit = self.write_queue().acquire_schema_exclusive().await?;
        let _branch_guards = self
            .write_queue()
            .acquire_branches(&[branch.clone(), Some(target_branch.clone())])
            .await?;
        let branches = [branch.clone(), Some(target_branch.clone())];
        let warm_snapshot = self.coordinator.load_full().snapshot();
        let (control_catalog, identity) = self
            .accepted_catalog_for_snapshot(&warm_snapshot)
            .await
            .map_err(OmniError::before_effect)?;
        let table_queue_keys = self.table_queue_keys_for_branches(&branches, &control_catalog);
        let table_guards = self.write_queue().acquire_many(&table_queue_keys).await?;
        self.ensure_schema_state_valid()
            .await
            .map_err(OmniError::before_effect)?;
        let (mut source_coord, start_record) = match &start {
            CreateStart::Head(_) => (
                self.capture_branch_control_source(branch.as_deref())
                    .await
                    .map_err(OmniError::before_effect)?,
                None,
            ),
            CreateStart::Commit(commit) => {
                let (source, record) =
                    Box::pin(self.capture_commit_start_source(branch.as_deref(), commit))
                        .await
                        .map_err(OmniError::before_effect)?;
                (source, Some(record))
            }
        };
        let (_control_catalog, _table_guards) = self
            .join_control_catalog_to_capture(
                control_catalog,
                &identity,
                &branches,
                table_guards,
                &source_coord,
                "branch_create_from",
            )
            .await
            .map_err(OmniError::before_effect)?;
        let installed = self.coordinator.load_full();
        let created = match (start, start_record) {
            (CreateStart::Head(from), _) => BranchCreated {
                from_commit_id: source_coord.branch_create(&target_branch).await?,
                from,
            },
            (CreateStart::Commit(commit), Some(record)) => {
                let point =
                    super::manifest::cleanup_release::ReleaseSnapshot::from_lineage(&record.commit)
                        .map_err(OmniError::before_effect)?;
                if let Err(error) = self.prove_commit_start(&source_coord, &record).await {
                    // A failed physical probe needs the latest completed decision
                    // to distinguish reclaimed data from a damaged retained pin.
                    // A successful probe goes straight to the registration CAS,
                    // which checks the release against every attempted main head.
                    source_coord
                        .captured_manifest_probe()
                        .current_cleanup_release()
                        .await
                        .map_err(OmniError::before_effect)?
                        .check_completed_snapshot(&point, None)
                        .map_err(OmniError::before_effect)?;
                    return Err(error.before_effect());
                }
                source_coord
                    .branch_create_at(&target_branch, &record)
                    .await?;
                BranchCreated {
                    from: commit.graph_branch.unwrap_or_else(|| "main".to_string()),
                    from_commit_id: commit.graph_commit_id,
                }
            }
            (CreateStart::Commit(_), None) => {
                unreachable!("a commit start captures the commit's record with its source")
            }
        };
        if installed.current_branch().is_none() && source_coord.current_branch().is_none() {
            self.install_coordinator(source_coord, &installed);
        }
        Ok(created)
    }

    /// The source a branch starting at the published `commit` clones, and
    /// the commit's record read from it, captured under the control gates.
    /// The branch incarnation that wrote the commit must still be the live
    /// one under its name. A deleted name and a name created again since
    /// are the same fact, so both answer `BranchDeleted`, before any effect
    /// and on every door.
    async fn capture_commit_start_source(
        &self,
        branch: Option<&str>,
        commit: &GraphCommit,
    ) -> Result<(GraphCoordinator, super::manifest::HistoryRecord)> {
        let commit_id = commit.graph_commit_id.as_str();
        let deleted = || {
            OmniError::branch_start_refused(
                commit_id,
                BranchStartRefusal::BranchDeleted {
                    branch: commit
                        .graph_branch
                        .clone()
                        .unwrap_or_else(|| "main".to_string()),
                },
            )
        };
        let source = match self.capture_branch_control_source(branch).await {
            Err(OmniError::BranchNotFound { .. }) => return Err(deleted()),
            captured => captured?,
        };
        match source.published_record(commit_id).await? {
            Some(record) if record.commit.native_branch.as_deref() == source.native_branch() => {
                Ok((source, record))
            }
            Some(_) => Err(deleted()),
            // Addressed as published, its record is held by no live
            // incarnation of its branch now: that branch was deleted.
            None if commit.graph_branch.is_some() => Err(deleted()),
            None => Err(commit_not_found(&SnapshotId::new(commit_id))),
        }
    }

    /// Prove under the control gates that a branch can start at `record`,
    /// which the captured `source` wrote: the commit is at or below the
    /// captured head; its schema is the accepted one; and every table
    /// version its snapshot pins still opens with every object it
    /// references, so the new branch's first manifest names a complete
    /// snapshot that its base keeps from cleanup from then on.
    async fn prove_commit_start(
        &self,
        source: &GraphCoordinator,
        record: &super::manifest::HistoryRecord,
    ) -> Result<()> {
        let commit_id = record.commit.graph_commit_id.as_str();
        if record.commit.graph_manifest_version > source.version() {
            return Err(OmniError::manifest_internal(format!(
                "commit '{commit_id}' names `__manifest` version {} above the captured head \
                 version {} of the branch that wrote it",
                record.commit.graph_manifest_version,
                source.version()
            )));
        }
        let snapshot = Snapshot::wrap(record.snapshot(self.root_uri(), &self.control_session())?);
        // Every record carries the contract its commit was written under:
        // the storage upgrade gives each converted commit one too. A commit
        // from before the upgrade is refused where its `__manifest` version
        // is cloned, which only the legacy history reads.
        let Some(contract) = snapshot.schema_contract() else {
            return Err(OmniError::manifest_internal(format!(
                "the record of commit '{commit_id}' carries no schema contract"
            )));
        };
        if Some(contract) != source.snapshot().schema_contract() {
            return Err(OmniError::branch_start_refused(
                commit_id,
                BranchStartRefusal::SchemaChanged,
            ));
        }
        // A pin the captured head also holds is a root of every collection,
        // and the collector never deletes a root's files. Any other pin may
        // be a version an interrupted cleanup already emptied: its sweep
        // deletes a version's files before its manifest, so the manifest
        // opening proves nothing about them, and each object it references
        // is probed. These requests run under the exclusive schema permit,
        // which every write in the process waits on, so the pins open and
        // their objects are probed with bounded concurrency, stopping at the
        // first missing object.
        use futures::StreamExt;
        let head = source.snapshot();
        let entries: std::collections::BTreeMap<_, _> = snapshot
            .datasets()
            .filter(|entry| {
                !head
                    .datasets()
                    .any(|held| held.same_physical_version(entry))
            })
            .map(|entry| (entry.type_key.clone(), entry.clone()))
            .collect();
        let mut opens = futures::stream::iter(entries.values().cloned())
            .map(|entry| async move {
                let dataset = match self.table_store.open_at_entry(&entry).await {
                    Ok(dataset) => dataset,
                    Err(OmniError::HistoricalVersionReclaimed { .. }) => {
                        return Err(missing_branch_start_pin(commit_id, &entry));
                    }
                    Err(error) => return Err(error),
                };
                let mut objects = collector::CollectorPathSnapshot::default();
                collector::capture_dataset_paths(&mut objects, &dataset, &entry.type_key).await?;
                Ok(objects)
            })
            .buffer_unordered(BRANCH_START_RETENTION_PROBES);
        let mut objects = collector::CollectorPathSnapshot::default();
        while let Some(opened) = opens.next().await {
            objects.absorb(opened?);
        }
        match objects
            .first_missing_location(BRANCH_START_RETENTION_PROBES)
            .await?
        {
            None => Ok(()),
            Some(type_key) => Err(missing_branch_start_pin(
                commit_id,
                entries.get(&type_key).ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "a branch start probe reported '{type_key}', which no probed pin names"
                    ))
                })?,
            )),
        }
    }

    pub async fn branch_list(&self) -> Result<Vec<String>> {
        self.ensure_schema_state_valid().await?;
        self.coordinator.load_full().branch_list().await
    }

    /// [`Self::branch_list`] with the details of each branch `can_read`
    /// admits: its head, the branch and commit its current lifetime started
    /// from, and when that lifetime was created. One listing of the branch
    /// refs; `can_read` is asked once per branch, before any read of that
    /// branch. Each admitted branch costs a read of its
    /// latest `__manifest` version and, when it has written a commit, of the
    /// version it was created from; never a read of its lineage. A branch
    /// deleted after the listing keeps its name and has no details.
    pub async fn branch_list_detailed(
        &self,
        can_read: &mut ReadCheck<'_>,
    ) -> Result<BranchListing> {
        self.ensure_schema_state_valid().await?;
        let listing = crate::db::manifest::list_graph_branches_detailed_for_admission(
            self.uri(),
            &self.control_session(),
            self.writer_admission(),
            can_read,
        )
        .await?;
        Ok(BranchListing {
            branches: listing.branches,
            details: listing
                .details
                .into_iter()
                .map(BranchDetail::from_catalog)
                .collect(),
        })
    }

    pub async fn branch_delete(&self, name: &str) -> Result<()> {
        self.branch_delete_as(name, None).await
    }

    /// Delete a branch with an explicit actor for engine-layer policy
    /// enforcement (MR-722 fan-out). Scope is `TargetBranch(name)` —
    /// matches the HTTP-layer convention at `server_branch_delete`
    /// (branch=None, target_branch=Some(name)). Cedar rules using
    /// `target_branch_scope: protected` therefore correctly gate
    /// deletion of protected branches (e.g. deny BranchDelete against
    /// `main`).
    ///
    /// Returns after the manifest authority flip. Per-table Lance forks remain
    /// available until explicit cleanup proves they are unused.
    pub async fn branch_delete_as(&self, name: &str, actor: Option<&str>) -> Result<()> {
        self.enforce(
            omnigraph_policy::PolicyAction::BranchDelete,
            &omnigraph_policy::ResourceScope::TargetBranch(name.to_string()),
            actor,
        )?;
        let branch = normalize_branch_name(name)?
            .ok_or_else(|| OmniError::manifest("cannot delete branch 'main'".to_string()))?;
        let _export_exclusion = self.reserve_export_destructive_control()?;
        self.ensure_schema_state_valid()
            .await
            .map_err(OmniError::before_effect)?;
        fail(&BRANCH_CONTROL_PRE_GATES).map_err(OmniError::before_effect)?;
        let _schema_permit = self.write_queue().acquire_schema_shared().await?;
        let _branch_guard = self.write_queue().acquire_branch(Some(&branch)).await?;
        let mut cache = self.merge_authority_cache.lock().await;
        let cached_target = if cache
            .as_ref()
            .is_some_and(|(cached_branch, _)| cached_branch == &branch)
        {
            cache.take().map(|(_, coordinator)| coordinator)
        } else {
            None
        };
        drop(cache);
        let branches = [Some(branch.clone())];
        let installed = self.coordinator.load_full();
        let warm_snapshot = installed.snapshot();
        let (control_catalog, identity) = self
            .accepted_catalog_for_snapshot(&warm_snapshot)
            .await
            .map_err(OmniError::before_effect)?;
        let table_queue_keys = self.table_queue_keys_for_branches(&branches, &control_catalog);
        let table_guards = self.write_queue().acquire_many(&table_queue_keys).await?;
        fail(&BRANCH_DELETE_POST_TABLE_GATES).map_err(OmniError::before_effect)?;
        self.ensure_schema_state_valid()
            .await
            .map_err(OmniError::before_effect)?;
        let cached_target = match cached_target {
            Some(coordinator)
                if coordinator.current_branch() == Some(branch.as_str())
                    && coordinator
                        .probe_latest_incarnation()
                        .await
                        .map_err(OmniError::before_effect)?
                        .matches(&coordinator.manifest_incarnation()) =>
            {
                Some(coordinator)
            }
            _ => None,
        };
        if installed.has_branch_rows() {
            let mut control = self
                .main_control_for_delete(&installed, &branch)
                .await
                .map_err(OmniError::before_effect)?;
            let identifier = control
                .live_row_identifier(&branch)
                .map_err(OmniError::before_effect)?
                .ok_or_else(|| {
                    OmniError::BranchNotFound {
                        branch: branch.clone(),
                    }
                    .before_effect()
                })?;
            let (_control_catalog, _table_guards) = self
                .join_control_catalog_to_capture(
                    control_catalog,
                    &identity,
                    &branches,
                    table_guards,
                    &control,
                    "branch_delete",
                )
                .await
                .map_err(OmniError::before_effect)?;
            control
                .branch_delete_through_rows(&branch, &identifier, cached_target.as_ref())
                .await?;
            if installed.current_branch().is_none() {
                self.install_coordinator(control, &installed);
            }
            return Ok(());
        }
        let mut target_control = match cached_target {
            Some(coordinator) => coordinator,
            None => match self
                .open_coordinator_for_branch(Some(branch.as_str()))
                .await
            {
                Ok(coordinator) => coordinator,
                Err(OmniError::BranchNotReady { .. } | OmniError::BranchDeleted { .. }) => {
                    return self.delete_unopenable_branch(&branch).await;
                }
                Err(error) => return Err(OmniError::before_effect(error)),
            },
        };
        let (_control_catalog, _table_guards) = self
            .join_control_catalog_to_capture(
                control_catalog,
                &identity,
                &branches,
                table_guards,
                &target_control,
                "branch_delete",
            )
            .await
            .map_err(OmniError::before_effect)?;
        self.delete_captured_branch_storage(&branch, &mut target_control)
            .await
    }

    /// RFC "Branch existence in the catalog" §Delete step 1: main at its
    /// latest version, where `branch`'s row is resolved; the handle's own main
    /// when it holds main (refreshed only if its head moved), one open otherwise.
    async fn main_control_for_delete(
        &self,
        installed: &Arc<GraphCoordinator>,
        branch: &str,
    ) -> Result<GraphCoordinator> {
        match installed.current_branch() {
            Some(active) if active == branch => Err(OmniError::manifest_conflict(format!(
                "cannot delete currently active branch '{branch}'"
            ))),
            Some(_) => self.open_coordinator_for_branch(None).await,
            None => {
                let mut control = GraphCoordinator::clone(installed);
                if !control.head_is_current().await? {
                    control.refresh().await?;
                }
                Ok(control)
            }
        }
    }

    /// RFC "Branch existence in the catalog" §Delete of a branch whose chain
    /// refuses a reader's open, not ready or tombstoned by an earlier attempt:
    /// main's coordinator completes the retirement under the row's identifier.
    async fn delete_unopenable_branch(&self, branch: &str) -> Result<()> {
        let mut control = self
            .open_coordinator_for_branch(None)
            .await
            .map_err(OmniError::before_effect)?;
        let identifier = control.live_row_identifier(branch)?.ok_or_else(|| {
            OmniError::BranchNotFound {
                branch: branch.to_string(),
            }
            .before_effect()
        })?;
        control.branch_delete_captured(branch, &identifier).await
    }

    pub async fn get_commit(&self, commit_id: &str) -> Result<GraphCommit> {
        self.ensure_schema_state_valid().await?;
        self.coordinator
            .load_full()
            .resolve_commit(&SnapshotId::new(commit_id))
            .await
    }

    /// The branch a control write on `commit_id` addresses: a proposal's or
    /// an unattached snapshot's recorded target while its tag stands,
    /// whatever its lifetime, else the branch of the published commit; an
    /// unknown id is not found.
    pub async fn commit_target_branch(&self, commit_id: &str) -> Result<String> {
        let addressed = self.addressed_commit(commit_id).await?;
        Ok(addressed.target_branch().unwrap_or("main").to_string())
    }

    /// List the branch's reachable graph lineage, **most recent first** (by
    /// [`GraphCommit::lineage_key`], the order head selection derives from,
    /// which along one first-parent chain is falling generation: the order
    /// [`Self::list_commits_page`] walks).
    ///
    /// `branch: None` (or `"main"`) lists main's lineage projection. A named
    /// branch lists the history reachable from that branch's head: the main
    /// commits inherited up to the fork plus the branch-authored commits.
    /// There is no cross-branch listing.
    ///
    /// This is the one public door for commit listings — the CLI's embedded
    /// arm, the HTTP server, and SDK consumers all call it — so the newest-
    /// first presentation contract lives here, not per transport. The internal
    /// projection (`CommitGraph::load_commits`) stays ascending.
    pub async fn list_commits(&self, branch: Option<&str>) -> Result<Vec<GraphCommit>> {
        self.ensure_schema_state_valid().await?;
        let branch = match branch {
            Some(branch) => normalize_branch_name(branch)?,
            None => None,
        };
        let coordinator = self.open_coordinator_for_branch(branch.as_deref()).await?;
        let mut commits = coordinator.list_commits().await?;
        commits.reverse();
        Ok(commits)
    }

    /// One page of [`Self::list_commits`]: up to `limit` commits
    /// ([`COMMIT_LIST_DEFAULT_PAGE_COMMITS`] when `None`), newest first, and
    /// a token that continues the list below them.
    ///
    /// The first page resolves the branch's head and names it; a continuation
    /// (`page_token`) answers for that head's first-parent chain, whatever
    /// the branch did since. The token carries a digest of the branch, never
    /// its name. A page reads the branch's `__manifest` and the `__history`
    /// extents its own commits occupy, so its cost follows the page, not the
    /// history below it.
    ///
    /// The token is checksummed, not signed. A continuation is refused for
    /// another graph or branch digest, but the commit it continues from, and
    /// the head it names, are the caller's claim: the walk starts at any
    /// commit this handle can find, on any branch. That is no authority for a
    /// caller who may read every commit by id; a caller who may read only some
    /// branches uses [`Self::list_commits_page_readable`].
    pub async fn list_commits_page(
        &self,
        branch: Option<&str>,
        page_token: Option<&str>,
        limit: Option<usize>,
    ) -> Result<CommitListPage> {
        self.commit_list_page(branch, page_token, limit, None).await
    }

    /// [`Self::list_commits_page`] for a caller who may read only some
    /// branches; `can_read` answers for a branch by name, as for
    /// [`Self::diff_page_readable`]. A continuation lists from its commit only
    /// when that commit is on `branch`'s history: held by the branch's
    /// `__manifest` (its head or a buffered commit), published on a branch
    /// `can_read` allows, or else the first commit below the token's
    /// generation on the branch's first-parent chain from its head, a walk
    /// that costs what [`Self::list_commits`] costs. Any other commit, unknown
    /// or unreadable alike, is [`OmniError::ChangeCursorRejected`].
    pub async fn list_commits_page_readable(
        &self,
        branch: Option<&str>,
        page_token: Option<&str>,
        limit: Option<usize>,
        can_read: &mut ReadCheck<'_>,
    ) -> Result<CommitListPage> {
        self.commit_list_page(branch, page_token, limit, Some(can_read))
            .await
    }

    /// One commit list page; with `can_read`, a continuation's commit is held
    /// to the branch's history.
    async fn commit_list_page(
        &self,
        branch: Option<&str>,
        page_token: Option<&str>,
        limit: Option<usize>,
        can_read: Option<&mut ReadCheck<'_>>,
    ) -> Result<CommitListPage> {
        use crate::changes::token;

        self.ensure_schema_state_valid().await?;
        let limit = limit.unwrap_or(COMMIT_LIST_DEFAULT_PAGE_COMMITS);
        if limit == 0 {
            return Err(OmniError::manifest(
                "commit list page limit must be greater than zero",
            ));
        }
        if limit > COMMIT_LIST_MAX_PAGE_COMMITS {
            return Err(OmniError::resource_limit(
                "commit_list_page_commits",
                COMMIT_LIST_MAX_PAGE_COMMITS as u64,
                limit as u64,
            ));
        }
        let branch = match branch {
            Some(branch) => normalize_branch_name(branch)?,
            None => None,
        };
        let graph_identity =
            token::hashed_identity(&self.schema_view.load().schema_identity_domain);
        let scope = token::BranchScopeV1::for_branch(branch.as_deref());
        let resume = page_token
            .map(token::decode_commit_list_page_token)
            .transpose()?;
        if let Some(resume) = &resume
            && (resume.graph_identity != graph_identity || resume.branch != scope)
        {
            return Err(token::cursor_rejected(
                "commit list page token does not match this graph and branch",
            ));
        }
        let coordinator = self.open_coordinator_for_branch(branch.as_deref()).await?;
        let start = resume.as_ref().map(|resume| resume.next_commit_id.as_str());
        let (head, page) = coordinator.first_parent_page(start, limit).await?;
        // A commit the branch's history does not reach is refused as an
        // unknown one is, so the refusal tells a caller nothing it may not read.
        let unreached = || {
            token::cursor_rejected(
                "commit list page token names a commit off this branch's history",
            )
        };
        let Some(page) = page else {
            return Err(match (&resume, &can_read) {
                (Some(_), Some(_)) => unreached(),
                (Some(_), None) => token::cursor_rejected(
                    "commit list page token names a commit this graph does not hold",
                ),
                (None, _) => OmniError::manifest_internal(format!(
                    "the head '{}' of the branch is not held",
                    head.graph_commit_id
                )),
            });
        };
        if let (Some(resume), Some(can_read)) = (&resume, can_read) {
            // The cheap proofs first: a commit the branch's `__manifest` holds
            // is on its first-parent run to the head, and one published on a
            // branch the caller may read lists that branch's history. Only a
            // commit neither covers, such as one an unreadable branch the
            // branch forked from published, is looked for down the chain.
            let first = &page.commits[0];
            let reached = coordinator.holds_commit(&first.graph_commit_id)
                || can_read(first.graph_branch.as_deref().unwrap_or("main"))
                || coordinator
                    .first_parent_below(resume.below_generation)
                    .await?
                    .is_some_and(|commit| commit.graph_commit_id == resume.next_commit_id);
            if !reached {
                return Err(unreached());
            }
        }
        if let Some(resume) = &resume
            && page
                .commits
                .first()
                .is_some_and(|first| first.generation >= resume.below_generation)
        {
            return Err(token::cursor_rejected(
                "commit list page token names a commit that is not below the page before it",
            ));
        }
        let head_commit_id = match resume {
            Some(resume) => resume.head_commit_id,
            None => head.graph_commit_id,
        };
        let next_page_token = match (page.next, page.commits.last()) {
            (Some(next_commit_id), Some(last)) => {
                Some(token::encode_token(&token::CommitListPageTokenV1 {
                    version: token::TOKEN_VERSION,
                    kind: token::KIND_COMMIT_LIST_PAGE.to_string(),
                    graph_identity,
                    branch: scope,
                    head_commit_id: head_commit_id.clone(),
                    next_commit_id,
                    below_generation: last.generation,
                })?)
            }
            _ => None,
        };
        Ok(CommitListPage {
            head_commit_id,
            commits: page.commits,
            next_page_token,
        })
    }

    /// The unpublished commits whose target is `branch` (`None` = main) and
    /// whose publication is still possible, newest first. One tag listing
    /// and one read per retained proposal.
    pub async fn list_unpublished_commits(&self, branch: Option<&str>) -> Result<Vec<GraphCommit>> {
        self.ensure_schema_state_valid().await?;
        let branch = match branch {
            Some(branch) => normalize_branch_name(branch)?,
            None => None,
        };
        let proposals = crate::db::manifest::ManifestCoordinator::list_unpublished(
            self.uri(),
            &self.control_session(),
            branch.as_deref(),
        )
        .await?;
        Ok(proposals
            .iter()
            .map(crate::db::manifest::UnpublishedCommit::graph_commit)
            .collect())
    }

    /// The live unattached snapshots whose recorded target is `branch`
    /// (`None` = main), newest first (RFC "Unattached graph branches"). One
    /// tag listing, one read per candidate tag and one target scan per
    /// distinct chain.
    pub async fn list_unattached_commits(&self, branch: Option<&str>) -> Result<Vec<GraphCommit>> {
        self.ensure_schema_state_valid().await?;
        let branch = match branch {
            Some(branch) => normalize_branch_name(branch)?,
            None => None,
        };
        let snapshots = crate::db::manifest::ManifestCoordinator::list_unattached(
            self.uri(),
            &self.control_session(),
            branch.as_deref(),
        )
        .await?;
        Ok(snapshots
            .iter()
            .map(crate::db::manifest::UnattachedCommit::graph_commit)
            .collect())
    }

    /// The unpublished commit `commit_id` names, judged against its target.
    async fn unpublished_commit(
        &self,
        commit_id: &str,
    ) -> Result<Option<crate::db::manifest::UnpublishedCommit>> {
        crate::db::manifest::ManifestCoordinator::unpublished_commit(
            self.uri(),
            &self.control_session(),
            commit_id,
        )
        .await
    }

    /// The unattached snapshot `commit_id` names, judged against its target.
    async fn unattached_commit(
        &self,
        commit_id: &str,
    ) -> Result<Option<crate::db::manifest::UnattachedCommit>> {
        crate::db::manifest::ManifestCoordinator::unattached_commit(
            self.uri(),
            &self.control_session(),
            commit_id,
        )
        .await
    }

    /// What `commit_id` addresses: the proposal its tag names while that is
    /// not published, else the unattached snapshot a candidate tag names,
    /// else the published commit; an unknown id is not found. The candidate
    /// tag listing costs nothing for an id that is not a canonical ULID.
    pub(crate) async fn addressed_commit(&self, commit_id: &str) -> Result<AddressedCommit> {
        use crate::db::manifest::{UnpublishedExpiry, UnpublishedLifetime};
        if let Some(candidate) = self.unpublished_commit(commit_id).await?
            && candidate.lifetime != UnpublishedLifetime::Expired(UnpublishedExpiry::Published)
        {
            return Ok(AddressedCommit::Proposal(Box::new(candidate)));
        }
        if let Some(candidate) = self.unattached_commit(commit_id).await? {
            return Ok(AddressedCommit::Unattached(Box::new(candidate)));
        }
        self.coordinator
            .load_full()
            .resolve_commit(&SnapshotId::new(commit_id))
            .await
            .map(AddressedCommit::Published)
    }

    /// `enforce` for an id-addressed control write on `target_branch`: a
    /// denial answers the not-found error an unknown id answers, so the id
    /// discloses neither existence nor publication state.
    fn enforce_commit_control(
        &self,
        action: omnigraph_policy::PolicyAction,
        target_branch: Option<&str>,
        commit_id: &str,
        actor: Option<&str>,
    ) -> Result<()> {
        let scope = omnigraph_policy::ResourceScope::TargetBranch(
            target_branch.unwrap_or("main").to_string(),
        );
        match self.enforce(action, &scope, actor) {
            Err(OmniError::Policy(_)) if actor.is_some() => {
                Err(commit_not_found(&SnapshotId::new(commit_id)))
            }
            decision => decision,
        }
    }

    /// Publish the unpublished commit `commit_id` onto its recorded target
    /// branch, under `commit_publish` on that branch. The publication is the
    /// ordinary publish of the proposal's recorded changes under the
    /// captured authority, so it is refused once the target moved. A commit
    /// already published is answered as it stands: a repeat never publishes
    /// twice.
    pub async fn publish_commit_as(
        &self,
        commit_id: &str,
        actor: Option<&str>,
    ) -> Result<GraphCommit> {
        self.ensure_schema_state_valid().await?;
        let candidate = match self.addressed_commit(commit_id).await? {
            AddressedCommit::Proposal(candidate) => *candidate,
            AddressedCommit::Unattached(candidate) => {
                self.enforce_commit_control(
                    omnigraph_policy::PolicyAction::CommitPublish,
                    candidate.property.graph_branch.as_deref(),
                    commit_id,
                    actor,
                )?;
                return Err(OmniError::unattached_cannot_publish(commit_id));
            }
            AddressedCommit::Published(published) => {
                self.enforce_commit_control(
                    omnigraph_policy::PolicyAction::CommitPublish,
                    published.graph_branch.as_deref(),
                    commit_id,
                    actor,
                )?;
                return Ok(published);
            }
        };
        let target = candidate.property.graph_branch.clone();
        let target_name = target.clone().unwrap_or_else(|| "main".to_string());
        self.enforce_commit_control(
            omnigraph_policy::PolicyAction::CommitPublish,
            target.as_deref(),
            commit_id,
            actor,
        )?;
        candidate.require_publishable()?;
        let _schema_permit = self.write_queue().acquire_schema_shared().await?;
        let _branch_guard = self.write_queue().acquire_branch(target.as_deref()).await?;
        let candidate = match self.addressed_commit(commit_id).await? {
            AddressedCommit::Proposal(candidate) => *candidate,
            AddressedCommit::Unattached(_) => return Err(changed_kind_under_gate(commit_id)),
            AddressedCommit::Published(published) => return Ok(published),
        };
        candidate.require_publishable()?;
        self.ensure_schema_state_valid().await?;
        let installed = self.coordinator.load_full();
        let published = if target.as_deref() == installed.current_branch() {
            let mut next = self.open_coordinator_for_branch(target.as_deref()).await?;
            let outcome = next.publish_unpublished(&candidate).await;
            self.install_coordinator(next, &installed);
            outcome?
        } else {
            let mut coordinator = self.open_coordinator_for_branch(target.as_deref()).await?;
            let published = coordinator.publish_unpublished(&candidate).await?;
            *self.merge_authority_cache.lock().await = Some((target_name, coordinator));
            published
        };
        self.invalidate_graph_index_for(
            candidate
                .record
                .tables
                .iter()
                .map(|table| table.registration.table_key.as_str())
                .filter(|table_key| table_key.starts_with("edge:")),
        )
        .await;
        Ok(published.commit)
    }

    /// [`Self::claim_branch_writer_as`] with no actor.
    pub async fn claim_branch_writer(&self, branch: &str) -> Result<u64> {
        self.claim_branch_writer_as(branch, None).await
    }

    /// Claim the writer epoch of `branch` for this process, under
    /// `branch_claim` on that branch, and answer the epoch the process holds
    /// from then on. The claim raises the branch's epoch by one in a
    /// `__manifest` version of its own, moving no head and recording no graph
    /// commit; from that version on, a publish on the branch by a process
    /// holding a lower epoch, or none, is refused `WriterFenced`. The process
    /// that already holds the branch gets its epoch back and nothing is
    /// written. Every claim is a takeover: the engine does not decide that
    /// the previous owner is gone.
    pub async fn claim_branch_writer_as(&self, branch: &str, actor: Option<&str>) -> Result<u64> {
        self.claim_branch_writer_with_outcome_as(branch, actor)
            .await
            .map(|(epoch, _)| epoch)
    }

    /// Claim the writer epoch as [`Self::claim_branch_writer_as`] does,
    /// returning the held epoch and whether this call published a new version.
    pub async fn claim_branch_writer_with_outcome_as(
        &self,
        branch: &str,
        actor: Option<&str>,
    ) -> Result<(u64, ClaimPublication)> {
        self.enforce(
            omnigraph_policy::PolicyAction::BranchClaim,
            &omnigraph_policy::ResourceScope::TargetBranch(branch.to_string()),
            actor,
        )?;
        let target = normalize_branch_name(branch)?;
        let _schema_permit = self.write_queue().acquire_schema_exclusive().await?;
        let _branch_guard = self.write_queue().acquire_branch(target.as_deref()).await?;
        let installed = self.coordinator.load_full();
        let mut claimed = self
            .open_coordinator_for_branch(target.as_deref())
            .await
            .map_err(OmniError::before_effect)?;
        let claim = claimed.claim_writer_epoch().await;
        if target.as_deref() == installed.current_branch()
            && self.install_coordinator(claimed, &installed)
        {
            // A schema publication can win the version the claim first tried,
            // so the handle serves the schema and tables of the head it now
            // holds, whether or not the claim landed.
            self.invalidate_read_caches().await;
            let reloaded = self.reload_schema_view_from_coordinator().await;
            if let Ok((_, publication)) = claim {
                reloaded.map_err(|error| match publication {
                    ClaimPublication::Published => {
                        error.before_effect().after_earlier_publication()
                    }
                    ClaimPublication::AlreadyHeld => error.before_effect(),
                })?;
            }
        }
        claim
    }

    /// Drop the unpublished commit `commit_id`, under `commit_drop` on its
    /// recorded target branch and that branch's write gate, which it shares
    /// with the publication: its tag is removed and its held merge inputs
    /// released. An unattached snapshot is dropped with every descendant,
    /// deepest first ([`Self::drop_unattached_as`]). A published commit is
    /// refused.
    pub async fn drop_commit_as(&self, commit_id: &str, actor: Option<&str>) -> Result<()> {
        self.ensure_schema_state_valid().await?;
        let published_conflict =
            || OmniError::manifest_conflict(format!("commit '{commit_id}' is published"));
        let candidate = match self.addressed_commit(commit_id).await? {
            AddressedCommit::Proposal(candidate) => *candidate,
            AddressedCommit::Unattached(candidate) => {
                return self.drop_unattached_as(*candidate, commit_id, actor).await;
            }
            AddressedCommit::Published(published) => {
                self.enforce_commit_control(
                    omnigraph_policy::PolicyAction::CommitDrop,
                    published.graph_branch.as_deref(),
                    commit_id,
                    actor,
                )?;
                return Err(published_conflict());
            }
        };
        let target = candidate.property.graph_branch.clone();
        self.enforce_commit_control(
            omnigraph_policy::PolicyAction::CommitDrop,
            target.as_deref(),
            commit_id,
            actor,
        )?;
        candidate.require_droppable()?;
        let _schema_permit = self.write_queue().acquire_schema_shared().await?;
        let _branch_guard = self.write_queue().acquire_branch(target.as_deref()).await?;
        let candidate = match self.addressed_commit(commit_id).await? {
            AddressedCommit::Proposal(candidate) => *candidate,
            AddressedCommit::Unattached(_) => return Err(changed_kind_under_gate(commit_id)),
            AddressedCommit::Published(_) => return Err(published_conflict()),
        };
        candidate.require_droppable()?;
        crate::db::manifest::ManifestCoordinator::drop_unpublished(
            self.uri(),
            &self.control_session(),
            &candidate,
        )
        .await
    }

    /// Drop `candidate` and every snapshot descending from it, deepest first,
    /// under `commit_drop` on its recorded target and that branch's write
    /// gate, under which the descendant set is captured.
    async fn drop_unattached_as(
        &self,
        candidate: crate::db::manifest::UnattachedCommit,
        commit_id: &str,
        actor: Option<&str>,
    ) -> Result<()> {
        let target = candidate.property.graph_branch.clone();
        self.enforce_commit_control(
            omnigraph_policy::PolicyAction::CommitDrop,
            target.as_deref(),
            commit_id,
            actor,
        )?;
        candidate.require_droppable()?;
        let _schema_permit = self.write_queue().acquire_schema_shared().await?;
        let _branch_guard = self.write_queue().acquire_branch(target.as_deref()).await?;
        let candidate = match self.addressed_commit(commit_id).await? {
            AddressedCommit::Unattached(candidate) => *candidate,
            AddressedCommit::Proposal(_) | AddressedCommit::Published(_) => {
                return Err(changed_kind_under_gate(commit_id));
            }
        };
        candidate.require_droppable()?;
        let descendants = crate::db::manifest::ManifestCoordinator::unattached_descendants(
            self.uri(),
            &self.control_session(),
            &candidate.property.root_commit_id,
            commit_id,
        )
        .await?;
        crate::db::manifest::ManifestCoordinator::drop_unattached(
            self.uri(),
            &self.control_session(),
            &candidate,
            &descendants,
        )
        .await
    }

    /// Legacy no-transaction opener retained only by the raw-write unit fixtures.
    #[cfg(test)]
    async fn open_for_mutation(
        &self,
        table_key: &str,
        op_kind: crate::db::MutationOpKind,
    ) -> Result<OpenedForMutation> {
        let branch = self.active_branch().await;
        self.open_for_mutation_on_branch(branch.as_deref(), table_key, op_kind, None)
            .await
    }

    pub(crate) async fn open_for_mutation_on_branch(
        &self,
        branch: Option<&str>,
        table_key: &str,
        op_kind: crate::db::MutationOpKind,
        txn: Option<&crate::db::WriteTxn>,
    ) -> Result<OpenedForMutation> {
        table_ops::open_for_mutation_on_branch(self, branch, table_key, op_kind, txn).await
    }

    /// RFC 0067: the pinned base a writer stages on; see
    /// `promotion::open_pinned_for_write`.
    pub(crate) async fn open_pinned_for_write(
        &self,
        full_path: &str,
        entry: &crate::db::DatasetEntry,
    ) -> Result<SnapshotHandle> {
        promotion::open_pinned_for_write(self, full_path, entry).await
    }

    // Used only by in-tree tests (`#[cfg(test)]`); the runtime path now
    // uses `commit_updates_on_branch_with_expected` exclusively.
    #[cfg(test)]
    pub(crate) async fn commit_updates(
        &mut self,
        updates: &[crate::db::DatasetUpdate],
    ) -> Result<u64> {
        table_ops::commit_updates(self, updates).await
    }

    pub(crate) async fn commit_updates_on_branch_with_expected(
        &self,
        branch: Option<&str>,
        updates: &[crate::db::DatasetUpdate],
        expected_table_versions: &crate::db::manifest::ExpectedTableVersions,
        actor_id: Option<&str>,
        txn: &crate::db::WriteTxn,
        lineage_intent: crate::db::manifest::LineageIntent,
        publication: Publication,
    ) -> Result<crate::db::GraphCommit> {
        table_ops::commit_updates_on_branch_with_expected(
            self,
            branch,
            updates,
            expected_table_versions,
            actor_id,
            txn,
            lineage_intent,
            publication,
            None,
        )
        .await
    }

    /// Mint the immutable lineage identity before the first table effect.
    /// Parentage remains publisher-resolved under the exact branch-head
    /// precondition.
    pub(crate) async fn new_lineage_intent_for_branch(
        &self,
        branch: Option<&str>,
        actor_id: Option<&str>,
        history_release_bytes: HistoryReleaseBytes,
    ) -> Result<crate::db::manifest::LineageIntent> {
        GraphCoordinator::new_lineage_intent_for_branch(
            branch,
            actor_id,
            None,
            history_release_bytes,
        )
    }

    /// Invalidate the cached graph indexes that cover a written edge table
    /// (`edge:<Name>`). Called after edge mutations and merges.
    pub(crate) async fn invalidate_graph_index_for<'a>(
        &self,
        edge_table_keys: impl IntoIterator<Item = &'a str>,
    ) {
        self.runtime_cache
            .invalidate_edge_tables(edge_table_keys)
            .await;
    }
}

/// A caller's branch name as the engine addresses it: `None` for main, the
/// name itself otherwise. The name is taken as written, the spelling a policy
/// decision judged; one that is not canonical is refused, never corrected.
pub(crate) fn normalize_branch_name(branch: &str) -> Result<Option<String>> {
    ensure_canonical_branch_name(branch)?;
    if branch == "main" {
        return Ok(None);
    }
    crate::branch_names::ensure_logical_branch_name(branch)?;
    Ok(Some(branch.to_string()))
}

/// Refuse a branch name that is not canonical as a bad request
/// ([`omnigraph_policy::ensure_canonical_branch_name`]).
pub(crate) fn ensure_canonical_branch_name(branch: &str) -> Result<()> {
    omnigraph_policy::ensure_canonical_branch_name(branch)
        .map_err(|error| OmniError::manifest(error.to_string()))
}

/// Build a `ResolvedTarget` from the warm coordinator without opening the commit
/// graph. The live branch snapshot is pinned by the manifest incarnation, so the
/// cache id is synthetic `(branch, version, e_tag when available)`. The effective
/// lineage head is derived separately from that same coordinator so a fresh fork
/// exposes its inherited source commit as a conditional-write token.
async fn warm_resolved_target(
    coord: &GraphCoordinator,
    requested: &ReadTarget,
) -> Result<ResolvedTarget> {
    Ok(ResolvedTarget {
        requested: requested.clone(),
        branch: coord.current_branch().map(str::to_string),
        snapshot_id: SnapshotId::synthetic(
            coord.current_branch(),
            coord.version(),
            coord.manifest_incarnation().e_tag.as_deref(),
        ),
        graph_commit_id: coord.effective_graph_head().await?,
        snapshot: coord.snapshot(),
    })
}

fn blob_properties_for_table_key<'a>(
    catalog: &'a Catalog,
    table_key: &str,
) -> Result<&'a std::collections::HashSet<String>> {
    if let Some(type_name) = table_key.strip_prefix("node:") {
        return catalog
            .node_types
            .get(type_name)
            .map(|node_type| &node_type.blob_properties)
            .ok_or_else(|| OmniError::manifest(format!("unknown node type '{}'", type_name)));
    }
    if let Some(type_name) = table_key.strip_prefix("edge:") {
        return catalog
            .edge_types
            .get(type_name)
            .map(|edge_type| &edge_type.blob_properties)
            .ok_or_else(|| OmniError::manifest(format!("unknown edge type '{}'", type_name)));
    }
    Err(OmniError::manifest(format!(
        "invalid table key '{}'",
        table_key
    )))
}

/// Convert compiler placeholders into the physical Lance schema contract.
///
/// The compiler crate deliberately has no Lance dependency, so it cannot
/// express either blob-v2 fields or Lance's unenforced-primary-key metadata.
/// Every engine catalog is therefore normalized at this single boundary before
/// it can create, overwrite, or rebuild a physical graph table:
///
/// - `ScalarType::Blob`'s `LargeBinary` placeholder becomes a blob-v2 field;
/// - every user property carries its authoritative stable-property ID;
/// - exactly the injected, non-null top-level `id` field is the Lance PK; and
/// - schema metadata and unrelated field metadata survive the reconstruction.
///
/// V6's exact-`id` primary-key fence remains unchanged. Starting in 0.10, every
/// newly initialized, added, or schema-rebuilt physical user field also carries
/// its graph property lifetime. Schema-preserving Append, Merge, and mutation
/// writes retain an earlier v6 image's unmarked schema; full-table Overwrite
/// carries the 0.10 catalog schema and adopts the marker on its replacement
/// fields. Blob reads admit a missing marker only at the exact current physical
/// table entry and refuse every older snapshot rather than inferring identity
/// from Lance field IDs or positions, even when no rename occurred.
pub(crate) fn fixup_physical_schemas(catalog: &mut Catalog) -> Result<()> {
    let system_columns = catalog.system_columns;
    // Canonically ordered walk (DST determinism: hash order must not leak
    // into schema fixups).
    let mut node_names = catalog.node_types.keys().cloned().collect::<Vec<_>>();
    node_names.sort();
    for name in node_names {
        let stable_property_ids = catalog.node_types[&name]
            .properties
            .keys()
            .map(|property| {
                catalog
                    .node_property_id(&name, property)
                    .map(|id| (property.clone(), id.get()))
                    .ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "node property '{name}.{property}' lacks stable identity"
                        ))
                    })
            })
            .collect::<Result<HashMap<_, _>>>()?;
        let node_type = catalog
            .node_types
            .get_mut(&name)
            .expect("node name came from catalog keys");
        node_type.arrow_schema = physical_table_schema(
            &node_type.arrow_schema,
            &node_type.blob_properties,
            &stable_property_ids,
            system_columns,
            &format!("node:{name}"),
        )?;
    }
    let mut edge_names = catalog.edge_types.keys().cloned().collect::<Vec<_>>();
    edge_names.sort();
    for name in edge_names {
        let stable_property_ids = catalog.edge_types[&name]
            .properties
            .keys()
            .map(|property| {
                catalog
                    .edge_property_id(&name, property)
                    .map(|id| (property.clone(), id.get()))
                    .ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "edge property '{name}.{property}' lacks stable identity"
                        ))
                    })
            })
            .collect::<Result<HashMap<_, _>>>()?;
        let edge_type = catalog
            .edge_types
            .get_mut(&name)
            .expect("edge name came from catalog keys");
        edge_type.arrow_schema = physical_table_schema(
            &edge_type.arrow_schema,
            &edge_type.blob_properties,
            &stable_property_ids,
            system_columns,
            &format!("edge:{name}"),
        )?;
    }
    Ok(())
}

fn physical_table_schema(
    schema: &Arc<Schema>,
    blob_properties: &HashSet<String>,
    stable_property_ids: &HashMap<String, u64>,
    system_columns: SystemColumns,
    table_key: &str,
) -> Result<Arc<Schema>> {
    let mut id_count = 0;
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            let mut physical = if blob_properties.contains(field.name()) {
                let mut blob = blob_field(field.name(), field.is_nullable());
                // Keep compiler-side annotations if any are added later while
                // letting the Lance blob extension metadata remain authoritative.
                let mut metadata = field.metadata().clone();
                metadata.extend(blob.metadata().clone());
                blob.set_metadata(metadata);
                blob
            } else {
                field.as_ref().clone()
            };

            let mut metadata = physical.metadata().clone();
            // The legacy boolean form is intentional. It is the form whose
            // conflict-filter behavior RFC-023 pins, and a PK is immutable once
            // a Lance dataset has been created.
            metadata.remove(LANCE_UNENFORCED_PRIMARY_KEY_POSITION);
            if physical.name() == system_columns.id {
                id_count += 1;
                metadata.insert(LANCE_UNENFORCED_PRIMARY_KEY.to_string(), "true".to_string());
            } else {
                metadata.remove(LANCE_UNENFORCED_PRIMARY_KEY);
                if let Some(stable_property_id) = stable_property_ids.get(physical.name()) {
                    metadata.insert(
                        crate::db::STABLE_PROPERTY_ID_METADATA_KEY.to_string(),
                        stable_property_id.to_string(),
                    );
                } else if physical.name() == system_columns.src
                    || physical.name() == system_columns.dst
                {
                    metadata.remove(crate::db::STABLE_PROPERTY_ID_METADATA_KEY);
                } else {
                    return Err(OmniError::manifest_internal(format!(
                        "physical property '{}.{}' lacks stable identity",
                        table_key,
                        physical.name()
                    )));
                }
            }
            physical.set_metadata(metadata);
            Ok(physical)
        })
        .collect::<Result<Vec<Field>>>()?;

    if id_count != 1 {
        return Err(OmniError::manifest_internal(format!(
            "physical schema for '{table_key}' must contain exactly one top-level `{}` field; found {id_count}",
            system_columns.id
        )));
    }
    let id = fields
        .iter()
        .find(|field| field.name() == system_columns.id)
        .expect("id_count == 1");
    if id.is_nullable() {
        return Err(OmniError::manifest_internal(format!(
            "physical schema for '{table_key}' has a nullable `{}` field",
            system_columns.id
        )));
    }

    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata.clone(),
    )))
}

/// A proposal id and an unattached id are distinct spellings, so a commit
/// that resolves to one kind before a branch gate and another under it is
/// an integrity failure, never a lifetime outcome.
fn changed_kind_under_gate(commit_id: &str) -> OmniError {
    OmniError::manifest_internal(format!(
        "commit '{commit_id}' resolved to a different kind under the branch gate"
    ))
}

/// Per table key, each property `catalog` declares, stable property id to
/// name: the names a historical read opens its tables under.
fn property_views(catalog: &Catalog) -> crate::db::snapshot::PropertyViews {
    let schemas = catalog
        .node_types
        .iter()
        .map(|(name, node)| (format!("node:{name}"), &node.arrow_schema))
        .chain(
            catalog
                .edge_types
                .iter()
                .map(|(name, edge)| (format!("edge:{name}"), &edge.arrow_schema)),
        );
    schemas
        .map(|(table_key, schema)| {
            let view = schema
                .fields()
                .iter()
                .filter_map(|field| {
                    field
                        .metadata()
                        .get(crate::db::STABLE_PROPERTY_ID_METADATA_KEY)
                        .map(|id| (id.clone(), field.name().clone()))
                })
                .collect();
            (table_key, view)
        })
        .collect()
}

fn validate_bound_catalog_against_snapshot(catalog: &Catalog, snapshot: &Snapshot) -> Result<()> {
    let schema_ir = catalog.bound_schema_ir().ok_or_else(|| {
        OmniError::manifest_internal(
            "runtime catalog is not bound to an accepted identity-bearing SchemaIR".to_string(),
        )
    })?;
    validate_schema_ir_against_snapshot(schema_ir, snapshot)
}

fn read_schema_shape_from_source(schema_source: &str) -> Result<SchemaShape> {
    let schema_ast = parse_schema(schema_source)?;
    compile_schema_shape(&schema_ast).map_err(|err| OmniError::manifest(err.to_string()))
}

/// Shape for a schema evolving an existing graph: property-name rules follow
/// the accepted graph's vintage (RFC 0040), so a legacy graph can restate
/// historically legal names such as `_row_id`.
pub(crate) fn read_schema_shape_for_vintage(
    schema_source: &str,
    system_columns: omnigraph_compiler::SystemColumns,
) -> Result<SchemaShape> {
    let schema_ast = omnigraph_compiler::schema::parser::parse_schema_for_vintage(
        schema_source,
        system_columns,
    )?;
    let shape =
        compile_schema_shape(&schema_ast).map_err(|err| OmniError::manifest(err.to_string()))?;
    Ok(shape
        .canonicalized_for_system_columns(system_columns)
        .into_owned())
}

/// Root-scoped durable ownership for graph initialization.
const INIT_CLAIM_FILENAME: &str = "__init_claim.json";
const INIT_CLAIM_PAYLOAD_VERSION: u32 = 1;

#[derive(Debug)]
#[must_use = "an acquired init claim must be retained through commit classification and released explicitly"]
struct InitClaim {
    uri: String,
}

fn init_claim_uri(root: &str) -> String {
    join_uri(root, INIT_CLAIM_FILENAME)
}

/// Acquire the one cross-process init claim with the same create-if-absent
/// primitive Lance relies on for manifest creation. A stale claim is never
/// stolen automatically: without a distributed lease, a stopped initializer
/// is indistinguishable from a slow live one.
async fn acquire_init_claim(
    root: &str,
    storage: &dyn StorageAdapter,
    prepared: Option<&PreparedGraphCreate>,
) -> Result<InitClaim> {
    let uri = init_claim_uri(root);
    let payload = match prepared {
        Some(prepared) => prepared.claim_payload()?,
        None => serde_json::json!({
            "version": INIT_CLAIM_PAYLOAD_VERSION,
            "attempt_id": crate::dst_ids::new_ulid().to_string(),
        })
        .to_string(),
    };
    if !storage.write_text_if_absent(&uri, &payload).await? {
        return Err(OmniError::InitializationClaimed {
            uri: root.to_string(),
        });
    }
    Ok(InitClaim { uri })
}

/// Delete a claim only after this attempt has no more schema mutations to
/// perform. A delete error may leave safe, blocking residue and is therefore
/// logged without masking the init result.
async fn best_effort_release_init_claim(claim: &InitClaim, storage: &dyn StorageAdapter) {
    if let Err(err) = storage.delete(&claim.uri).await {
        tracing::warn!(
            target: "omnigraph::init::claim",
            uri = %claim.uri,
            error = %err,
            "initialization finished but durable claim removal is indeterminate; if the claim remains, it must not be removed until every initializer is quiesced",
        );
    }
}

async fn preflight_init_target(
    root: &str,
    storage: &dyn StorageAdapter,
    options: InitOptions,
) -> Result<()> {
    if options.force {
        refuse_force_init_over_existing_manifest(root, storage).await
    } else {
        if storage
            .exists(&crate::db::manifest::manifest_uri(root))
            .await?
        {
            return Err(OmniError::AlreadyInitialized {
                uri: root.to_string(),
            });
        }
        Ok(())
    }
}

/// Prefix for transient objects a read-write bind owns while proving that the
/// local filesystem supports atomic create-if-absent.
const CREATE_IF_ABSENT_PROBE_FILENAME_PREFIX: &str = "__create_if_absent_probe";
const CREATE_IF_ABSENT_PROBE_CLAIM_ATTEMPTS: usize = 4;

decide_seam! {
    /// A read-write bind of a local graph root, before the create-if-absent
    /// probe writes its probe object. Injecting here simulates a filesystem
    /// without hard-link support (issue #453) for both `init` and
    /// read-write `open`.
    pub static LOCAL_CREATE_IF_ABSENT_PROBE = ("storage.local_create_if_absent_probe", AnyWrite, [Fail]);
}

/// Probe the local filesystem capability used by the init claim and Lance commits.
async fn verify_local_create_if_absent(root: &str, storage: &dyn StorageAdapter) -> Result<()> {
    if storage_kind_for_uri(root)? != StorageKind::Local {
        return Ok(());
    }
    fail(&LOCAL_CREATE_IF_ABSENT_PROBE)?;
    for _ in 0..CREATE_IF_ABSENT_PROBE_CLAIM_ATTEMPTS {
        let probe_name = format!(
            "{CREATE_IF_ABSENT_PROBE_FILENAME_PREFIX}_{}",
            crate::dst_ids::new_ulid()
        );
        let probe_uri = join_uri(root, &probe_name);
        if !storage.write_text_if_absent(&probe_uri, "").await? {
            // A prior or foreign writer owns this candidate. It proves
            // nothing about this bind and must not be deleted by it.
            continue;
        }
        return storage.delete(&probe_uri).await;
    }
    Err(OmniError::manifest_internal(format!(
        "local create-if-absent capability probe at '{root}' could not claim a unique object name after {CREATE_IF_ABSENT_PROBE_CLAIM_ATTEMPTS} attempts; refusing read-write bind"
    )))
}

/// Refuse rebinding existing graph authority to a fresh identity domain.
async fn refuse_force_init_over_existing_manifest(
    root: &str,
    storage: &dyn StorageAdapter,
) -> Result<()> {
    let manifest_uri = crate::db::manifest::manifest_uri(root);
    if storage.exists(&manifest_uri).await? {
        Err(OmniError::manifest_conflict(format!(
            "force init refuses graph root '{root}' because an existing __manifest would be rebound to a newly minted schema identity domain; initialize an empty root instead"
        )))
    } else {
        Ok(())
    }
}

async fn init_commit_phase(
    root: &str,
    manifest_contract: &SchemaContractRow,
    catalog: &Catalog,
    control_session: &Arc<lance::session::Session>,
    attempt: &GenesisManifestAttempt,
) -> Result<Dataset> {
    GraphCoordinator::init_commit_with_session(
        root,
        catalog,
        manifest_contract,
        control_session,
        attempt,
    )
    .await
    .map_err(|error| error.into_source())
}

/// Read the published genesis and validate its schema and table identity.
async fn init_post_commit_checks(
    root: &str,
    manifest_dataset: Dataset,
    schema_ir: &SchemaIR,
    storage: &Arc<dyn StorageAdapter>,
) -> Result<GraphCoordinator> {
    let coordinator =
        GraphCoordinator::finish_init_with_storage(root, manifest_dataset, Arc::clone(storage))
            .await?;
    finish_init_coordinator(coordinator, schema_ir).await
}

decide_seam! {
    /// Fires past init's commit point — the graph must survive errors
    /// injected here.
    pub static INIT_AFTER_COORDINATOR_INIT = ("init.after_coordinator_init", Unreachable, [Fail]);
}

async fn finish_init_coordinator(
    coordinator: GraphCoordinator,
    schema_ir: &SchemaIR,
) -> Result<GraphCoordinator> {
    validate_schema_ir_against_snapshot(schema_ir, &coordinator.snapshot())?;
    fail(&INIT_AFTER_COORDINATOR_INIT)?;
    Ok(coordinator)
}

pub(crate) fn schema_table_key(type_kind: SchemaTypeKind, name: &str) -> String {
    match type_kind {
        SchemaTypeKind::Node => format!("node:{}", name),
        SchemaTypeKind::Edge => format!("edge:{}", name),
        SchemaTypeKind::Interface => unreachable!("interfaces do not map to tables"),
    }
}

pub(crate) fn schema_for_table_key(catalog: &Catalog, table_key: &str) -> Result<Arc<Schema>> {
    if let Some(type_name) = table_key.strip_prefix("node:") {
        let node_type: &NodeType = catalog
            .node_types
            .get(type_name)
            .ok_or_else(|| OmniError::manifest(format!("unknown node type '{}'", type_name)))?;
        return Ok(node_type.arrow_schema.clone());
    }
    if let Some(type_name) = table_key.strip_prefix("edge:") {
        let edge_type: &EdgeType = catalog
            .edge_types
            .get(type_name)
            .ok_or_else(|| OmniError::manifest(format!("unknown edge type '{}'", type_name)))?;
        return Ok(edge_type.arrow_schema.clone());
    }
    Err(OmniError::manifest(format!(
        "invalid table key '{}'",
        table_key
    )))
}

/// A caller's answer to "may it read this branch?", asked once per two-point
/// graph diff side and, on a continuation, per commit the page token names
/// that its side no longer resolves to ([`Omnigraph::diff_page_readable`]),
/// per listed branch ([`Omnigraph::branch_list_detailed`]) and per feed
/// commit ([`Omnigraph::poll_change_feed_readable_under`]).
pub type ReadCheck<'a> = dyn FnMut(&str) -> bool + Send + 'a;

/// The live graph branches, as [`Omnigraph::branch_list_detailed`] lists them.
#[derive(Debug, Clone)]
pub struct BranchListing {
    /// Every branch with a live row, `main` first and the rest by name.
    pub branches: Vec<String>,
    /// One entry per branch the caller may read, in the order of `branches`.
    pub details: Vec<BranchDetail>,
}

/// One live graph branch, as [`Omnigraph::branch_list_detailed`] reports it.
/// `from` and `from_commit_id` name where the branch started, as its create
/// receipt ([`BranchCreated`]) did. A branch deleted and created again under
/// the same name is a new lifetime: its start and creation time are the new
/// lifetime's.
#[derive(Debug, Clone)]
pub struct BranchDetail {
    /// The epoch on the current branch incarnation's latest manifest.
    pub writer_epoch: u64,
    /// Whether this handle's admission holds that freshly observed epoch.
    pub held: bool,
    pub name: String,
    /// Opaque identity of this named branch within its graph, stable until
    /// deletion. Absent on `main` and for legacy branches without a stored ID.
    pub lifetime_id: Option<String>,
    /// Identity of the named source when this branch was created, even if
    /// that name has since been reused. Absent for `main` or an unknown ID.
    pub from_lifetime_id: Option<String>,
    /// The commit a read of the branch sees: its newest commit, or the commit
    /// it started at while it has written none. `None` while the branch has
    /// no tree to read: not ready, a create that wrote its row and no tree
    /// (RFC "Branch existence in the catalog" §Readers), or its retirement
    /// pending.
    pub head: Option<GraphCommit>,
    /// The branch this one started from, as that branch was named then; it
    /// may since have been deleted or recreated. `None` on `main`.
    pub from: Option<String>,
    /// The commit the branch started at. Fixed for the branch's lifetime:
    /// unlike the merge base, a later merge does not move it. `None` on
    /// `main` and with `head`.
    pub from_commit_id: Option<String>,
    /// When the branch was created, in Unix microseconds recorded to the
    /// second; `None` on `main`.
    pub created_at: Option<i64>,
    /// When the head last moved, in Unix microseconds: the time of the
    /// branch's newest commit, or `created_at` while it has written none;
    /// `None` with `head`.
    pub updated_at: Option<i64>,
    /// The branch's tree carries a tombstone: a delete crashed before its
    /// retired row, or finished after the rows were read. Reads refuse
    /// `branch_deleted`; the next `branch delete` finishes the retirement.
    pub retirement_pending: bool,
}

impl BranchDetail {
    fn from_catalog(detail: crate::db::manifest::GraphBranchDetail) -> Self {
        let head = detail
            .head
            .map(crate::db::commit_graph::graph_commit_from_manifest_row);
        let created_at = detail.created_at_seconds.map(|seconds| {
            i64::try_from(seconds)
                .unwrap_or(i64::MAX)
                .saturating_mul(1_000_000)
        });
        let updated_at = head.as_ref().map(|head| match created_at {
            Some(created_at) if detail.head_is_own == Some(false) => created_at,
            _ => head.created_at,
        });
        Self {
            name: detail.name,
            lifetime_id: detail.lifetime_id,
            from_lifetime_id: detail.from_lifetime_id,
            writer_epoch: detail.writer_epoch,
            held: detail.held,
            head,
            from: detail.from,
            from_commit_id: detail.from_commit_id,
            created_at,
            updated_at,
            retirement_pending: detail.retirement_pending,
        }
    }
}

/// How a diff continuation reached a commit its token names, which is how
/// it opens the commit.
enum DiffReach {
    /// Its side resolves to it now: the side's snapshot, already open.
    Resolved(Box<Snapshot>),
    /// Named as a side of its own, opened by id under this spelling.
    ById(String),
    /// An earlier head of a moved branch side, opened through that branch.
    Head(Box<GraphCoordinator>),
}

/// Commits a diff continuation walks down a moved branch side's first-parent
/// chain, from its head now, to find the head the first page resolved: the
/// commits the branch published between the two pages.
const DIFF_CONTINUATION_WALK_COMMITS: usize = 1024;

/// The one refusal of a diff page token naming a commit its sides do not
/// reach, whether the commit is unknown or the caller may not read it.
fn diff_token_unreached() -> OmniError {
    crate::changes::token::cursor_rejected("diff page token names a commit its sides do not reach")
}

/// What one graph diff endpoint names.
enum DiffReadTarget {
    Branch(Box<crate::db::graph_coordinator::ResolvedTarget>),
    Commit(GraphCommit),
}

impl DiffReadTarget {
    /// The commit this endpoint resolves to: a branch's head when the side was
    /// classified, or the named commit.
    fn commit_id(&self) -> Option<&str> {
        match self {
            Self::Branch(resolved) => resolved.graph_commit_id.as_deref(),
            Self::Commit(commit) => Some(&commit.graph_commit_id),
        }
    }

    /// The branch a caller authorizes `read` on: the branch itself, or the
    /// authored branch of the commit (an unpublished proposal's or unattached
    /// snapshot's recorded target).
    fn read_branch(&self) -> String {
        match self {
            Self::Branch(resolved) => resolved.branch.clone(),
            Self::Commit(commit) => commit.graph_branch.clone(),
        }
        .unwrap_or_else(|| "main".to_string())
    }
}

/// A graph diff page request resolved to its endpoints and continuation
/// position.
struct PreparedDiffPage {
    scope: crate::changes::ChangeFeedScope,
    max_changes: usize,
    max_bytes: u64,
    graph_identity: String,
    filter_digest: String,
    sides_digest: String,
    endpoints: DiffEndpoints,
    resume: Option<crate::changes::enumerate::ContinuationKey>,
}

/// Both branches of a branch diff or merge base, captured from one view each:
/// the heads, their merge base and snapshots, and the source's commit graph.
struct CapturedMergeBase {
    source_head: String,
    target_head: String,
    merge_base: crate::db::commit_graph::GraphCommit,
    source_snapshot: Snapshot,
    target_snapshot: Snapshot,
    source_graph: crate::db::commit_graph::CommitGraph,
}

impl CapturedMergeBase {
    /// Whether a branch review page may pair rows by identity across the
    /// commits it opens: the source's commit `to` descends from `from`
    /// through first parents with no merge commit above it, walked from `to`
    /// in the source's lineage. The first page asks for the merge base and
    /// the source head; a later page asks for the commits its token names,
    /// which the base and head now may have moved past. A source that merged
    /// its target holds the base as a merge commit's second parent, where
    /// sibling first commits stamp their rows alike; a merge above the base
    /// can take another branch's table pins, whose history never read the
    /// base's.
    async fn source_descends_linearly(&self, from: &str, to: &str) -> Result<bool> {
        let generation =
            (from == self.merge_base.graph_commit_id).then_some(self.merge_base.generation);
        descends_linearly_from_in(&self.source_graph, to, from, generation).await
    }
}

/// A graph diff's two endpoints, resolved to exact commits and their
/// snapshots.
struct DiffEndpoints {
    from_commit_id: String,
    to_commit_id: String,
    base_commit_id: Option<String>,
    /// `to` descends from `from` through first parents with no merge commit
    /// after it, decided for these two commits whether a first page resolved
    /// them or a token named them, and the session pairs rows: never under
    /// `change_lineage = off`.
    linear_descent: bool,
    from_snapshot: Snapshot,
    to_snapshot: Snapshot,
}

#[cfg(test)]
mod tests {
    use arrow_array::{Int32Array, new_null_array};

    use super::*;
    use crate::db::manifest::ManifestCoordinator;
    use async_trait::async_trait;
    use serde_json::Value;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use crate::storage::{ListDirBounds, ObjectStorageAdapter, StorageAdapter, join_uri};

    const TEST_SCHEMA: &str = r#"
node Person {
    name: String @key
    age: I32?
}
node Company {
    name: String @key
}
edge Knows: Person -> Person {
    since: Date?
}
edge WorksAt: Person -> Company
"#;

    #[derive(Debug)]
    struct RecordingStorageAdapter {
        inner: ObjectStorageAdapter,
        reads: Mutex<Vec<String>>,
        writes: Mutex<Vec<String>>,
        exists_checks: Mutex<Vec<String>>,
        renames: Mutex<Vec<(String, String)>>,
        deletes: Mutex<Vec<String>>,
        /// Answer a create that meets an object as an unscoped S3 or Azure
        /// adapter does: its client may have sent the request before, so
        /// equal bytes are read as this call's own copy.
        reads_back_creates: bool,
    }

    impl Default for RecordingStorageAdapter {
        fn default() -> Self {
            Self {
                inner: ObjectStorageAdapter::local(),
                reads: Mutex::default(),
                writes: Mutex::default(),
                exists_checks: Mutex::default(),
                renames: Mutex::default(),
                deletes: Mutex::default(),
                reads_back_creates: false,
            }
        }
    }

    impl RecordingStorageAdapter {
        fn reads(&self) -> Vec<String> {
            self.reads.lock().unwrap().clone()
        }

        fn writes(&self) -> Vec<String> {
            self.writes.lock().unwrap().clone()
        }

        fn exists_checks(&self) -> Vec<String> {
            self.exists_checks.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl StorageAdapter for RecordingStorageAdapter {
        async fn read_text(&self, uri: &str) -> Result<String> {
            self.reads.lock().unwrap().push(uri.to_string());
            self.inner.read_text(uri).await
        }

        async fn read_text_if_exists(&self, uri: &str) -> Result<Option<String>> {
            self.reads.lock().unwrap().push(uri.to_string());
            self.inner.read_text_if_exists(uri).await
        }

        async fn read_text_if_exists_bounded(
            &self,
            uri: &str,
            max_bytes: u64,
        ) -> Result<Option<String>> {
            self.reads.lock().unwrap().push(uri.to_string());
            self.inner.read_text_if_exists_bounded(uri, max_bytes).await
        }

        async fn read_bytes_if_exists_bounded(
            &self,
            uri: &str,
            max_bytes: u64,
        ) -> Result<Option<Vec<u8>>> {
            self.reads.lock().unwrap().push(uri.to_string());
            self.inner
                .read_bytes_if_exists_bounded(uri, max_bytes)
                .await
        }

        async fn write_text(&self, uri: &str, contents: &str) -> Result<()> {
            self.writes.lock().unwrap().push(uri.to_string());
            self.inner.write_text(uri, contents).await
        }

        async fn write_bytes(&self, uri: &str, contents: &[u8]) -> Result<()> {
            self.writes.lock().unwrap().push(uri.to_string());
            self.inner.write_bytes(uri, contents).await
        }

        async fn write_text_if_absent(&self, uri: &str, contents: &str) -> Result<bool> {
            self.writes.lock().unwrap().push(uri.to_string());
            let created = self.inner.write_text_if_absent(uri, contents).await?;
            if !created && self.reads_back_creates {
                return Ok(self.inner.read_text(uri).await? == contents);
            }
            Ok(created)
        }

        async fn exists(&self, uri: &str) -> Result<bool> {
            self.exists_checks.lock().unwrap().push(uri.to_string());
            self.inner.exists(uri).await
        }

        async fn rename_text(&self, from_uri: &str, to_uri: &str) -> Result<()> {
            self.renames
                .lock()
                .unwrap()
                .push((from_uri.to_string(), to_uri.to_string()));
            self.inner.rename_text(from_uri, to_uri).await
        }

        async fn delete(&self, uri: &str) -> Result<()> {
            self.deletes.lock().unwrap().push(uri.to_string());
            self.inner.delete(uri).await
        }

        async fn list_dir(&self, dir_uri: &str) -> Result<Vec<String>> {
            self.inner.list_dir(dir_uri).await
        }

        async fn list_dir_bounded(
            &self,
            dir_uri: &str,
            matching_suffix: &str,
            bounds: ListDirBounds,
        ) -> Result<Vec<String>> {
            self.inner
                .list_dir_bounded(dir_uri, matching_suffix, bounds)
                .await
        }

        async fn read_text_versioned(&self, uri: &str) -> Result<(String, String)> {
            self.inner.read_text_versioned(uri).await
        }

        async fn write_text_if_match(
            &self,
            uri: &str,
            contents: &str,
            expected_version: &str,
        ) -> Result<Option<String>> {
            self.inner
                .write_text_if_match(uri, contents, expected_version)
                .await
        }

        async fn delete_prefix(&self, prefix_uri: &str) -> Result<()> {
            self.inner.delete_prefix(prefix_uri).await
        }
    }

    #[derive(Debug)]
    struct InitRaceStorageAdapter {
        inner: ObjectStorageAdapter,
        root: String,
        initial_probe_barrier: Arc<tokio::sync::Barrier>,
        claim_before_barrier: Arc<tokio::sync::Barrier>,
        claim_after_barrier: Arc<tokio::sync::Barrier>,
        first_exists_seen: AtomicBool,
        schema_deletes: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl StorageAdapter for InitRaceStorageAdapter {
        async fn read_text(&self, uri: &str) -> Result<String> {
            self.inner.read_text(uri).await
        }

        async fn read_text_if_exists(&self, uri: &str) -> Result<Option<String>> {
            self.inner.read_text_if_exists(uri).await
        }

        async fn read_text_if_exists_bounded(
            &self,
            uri: &str,
            max_bytes: u64,
        ) -> Result<Option<String>> {
            self.inner.read_text_if_exists_bounded(uri, max_bytes).await
        }

        async fn read_bytes_if_exists_bounded(
            &self,
            uri: &str,
            max_bytes: u64,
        ) -> Result<Option<Vec<u8>>> {
            self.inner
                .read_bytes_if_exists_bounded(uri, max_bytes)
                .await
        }

        async fn write_text(&self, uri: &str, contents: &str) -> Result<()> {
            self.inner.write_text(uri, contents).await
        }

        async fn write_bytes(&self, uri: &str, contents: &[u8]) -> Result<()> {
            self.inner.write_bytes(uri, contents).await
        }

        async fn write_text_if_absent(&self, uri: &str, contents: &str) -> Result<bool> {
            if uri != init_claim_uri(&self.root) {
                return self.inner.write_text_if_absent(uri, contents).await;
            }

            // Both contenders must finish their atomic create before either
            // caller can advance and release the claim. A single rendezvous
            // before the create is insufficient: the scheduler could let the
            // winner complete init and release before the loser executes its
            // conditional write, producing two sequential winners instead of
            // exercising contention.
            self.claim_before_barrier.wait().await;
            let result = self.inner.write_text_if_absent(uri, contents).await;
            self.claim_after_barrier.wait().await;
            result
        }

        async fn exists(&self, uri: &str) -> Result<bool> {
            let exists = self.inner.exists(uri).await?;
            if !self.first_exists_seen.swap(true, Ordering::SeqCst) {
                // Get both callers through one initial read-only probe before
                // either can reach the claim. This is needed for force/strict:
                // their final preflight objects differ.
                self.initial_probe_barrier.wait().await;
            }
            Ok(exists)
        }

        async fn rename_text(&self, from_uri: &str, to_uri: &str) -> Result<()> {
            self.inner.rename_text(from_uri, to_uri).await
        }

        async fn delete(&self, uri: &str) -> Result<()> {
            if [
                join_uri(&self.root, "_schema.pg"),
                join_uri(&self.root, "_schema.ir.json"),
                join_uri(&self.root, "__schema_state.json"),
            ]
            .iter()
            .any(|candidate| candidate == uri)
            {
                self.schema_deletes.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.delete(uri).await
        }

        async fn list_dir(&self, dir_uri: &str) -> Result<Vec<String>> {
            self.inner.list_dir(dir_uri).await
        }

        async fn list_dir_bounded(
            &self,
            dir_uri: &str,
            matching_suffix: &str,
            bounds: ListDirBounds,
        ) -> Result<Vec<String>> {
            self.inner
                .list_dir_bounded(dir_uri, matching_suffix, bounds)
                .await
        }

        async fn read_text_versioned(&self, uri: &str) -> Result<(String, String)> {
            self.inner.read_text_versioned(uri).await
        }

        async fn write_text_if_match(
            &self,
            uri: &str,
            contents: &str,
            expected_version: &str,
        ) -> Result<Option<String>> {
            self.inner
                .write_text_if_match(uri, contents, expected_version)
                .await
        }

        async fn delete_prefix(&self, prefix_uri: &str) -> Result<()> {
            self.inner.delete_prefix(prefix_uri).await
        }
    }

    fn init_race_adapters(
        root: &str,
    ) -> (
        Arc<dyn StorageAdapter>,
        Arc<dyn StorageAdapter>,
        Arc<AtomicUsize>,
    ) {
        let initial_probe_barrier = Arc::new(tokio::sync::Barrier::new(2));
        let claim_before_barrier = Arc::new(tokio::sync::Barrier::new(2));
        let claim_after_barrier = Arc::new(tokio::sync::Barrier::new(2));
        let schema_deletes = Arc::new(AtomicUsize::new(0));

        let make = || -> Arc<dyn StorageAdapter> {
            Arc::new(InitRaceStorageAdapter {
                // Distinct concrete clients model independent processes. The
                // only shared state is the real filesystem plus test-only
                // rendezvous/counters.
                inner: ObjectStorageAdapter::local(),
                root: root.to_string(),
                initial_probe_barrier: Arc::clone(&initial_probe_barrier),
                claim_before_barrier: Arc::clone(&claim_before_barrier),
                claim_after_barrier: Arc::clone(&claim_after_barrier),
                first_exists_seen: AtomicBool::new(false),
                schema_deletes: Arc::clone(&schema_deletes),
            })
        };

        (make(), make(), schema_deletes)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_strict_init_does_not_delete_winning_schema_files() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let root = normalize_root_uri(&uri).unwrap();
        let (left_storage, right_storage, schema_deletes) = init_race_adapters(&root);

        let left = Omnigraph::init_with_storage_impl(
            &uri,
            TEST_SCHEMA,
            left_storage,
            InitOptions::default(),
        );
        let right = Omnigraph::init_with_storage_impl(
            &uri,
            TEST_SCHEMA,
            right_storage,
            InitOptions::default(),
        );
        let (left, right) = tokio::join!(left, right);
        let ok_count = usize::from(left.is_ok()) + usize::from(right.is_ok());
        assert_eq!(ok_count, 1, "exactly one concurrent init should win");
        let loser = if let Err(err) = left {
            err
        } else {
            match right {
                Ok(_) => panic!("both concurrent initializers unexpectedly succeeded"),
                Err(err) => err,
            }
        };
        assert!(matches!(loser, OmniError::InitializationClaimed { .. }));
        assert_eq!(schema_deletes.load(Ordering::SeqCst), 0);

        let reopened = Omnigraph::open(&uri).await.unwrap();
        assert_eq!(reopened.schema_source().as_str(), TEST_SCHEMA);
        assert!(
            !dir.path().join(INIT_CLAIM_FILENAME).exists(),
            "the completed winner must release its transient init claim"
        );
    }

    /// Two applies of one prepared token never both hold its init claim,
    /// though the storage adapter reads a create's conflict back by the
    /// stored bytes: each apply's claim names the apply. Settlement still
    /// recognizes any apply's claim of the token, and the exact claim an
    /// earlier release wrote, and no other token's.
    #[tokio::test]
    async fn one_prepared_token_has_one_init_claim_owner_issue_1067() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let prepared = Omnigraph::prepare_graph_create(uri, TEST_SCHEMA)
            .await
            .unwrap();
        let other_token = Omnigraph::prepare_graph_create(uri, TEST_SCHEMA)
            .await
            .unwrap();
        let storage = RecordingStorageAdapter {
            reads_back_creates: true,
            ..Default::default()
        };

        let _claim = acquire_init_claim(prepared.root(), &storage, Some(&prepared))
            .await
            .unwrap();
        assert!(
            matches!(
                acquire_init_claim(prepared.root(), &storage, Some(&prepared)).await,
                Err(OmniError::InitializationClaimed { .. })
            ),
            "a second apply of the token is refused the claim the first holds"
        );

        let held = std::fs::read_to_string(dir.path().join(INIT_CLAIM_FILENAME)).unwrap();
        assert!(prepared.holds_claim(&held).unwrap());
        let another_apply = prepared.claim_payload().unwrap();
        assert_ne!(another_apply, held, "each apply writes its own claim");
        assert!(prepared.holds_claim(&another_apply).unwrap());
        assert!(!other_token.holds_claim(&held).unwrap());

        let mut legacy: Value = serde_json::from_str(&held).unwrap();
        legacy["version"] = 2.into();
        legacy.as_object_mut().unwrap().remove("attempt_id");
        assert!(
            prepared.holds_claim(&legacy.to_string()).unwrap(),
            "the version-2 claim an earlier release wrote"
        );
        let mut mixed = legacy.clone();
        mixed["attempt_id"] = "01J00000000000000000000000".into();
        assert!(!prepared.holds_claim(&mixed.to_string()).unwrap());
        let mut unnamed: Value = serde_json::from_str(&held).unwrap();
        unnamed.as_object_mut().unwrap().remove("attempt_id");
        assert!(!prepared.holds_claim(&unnamed.to_string()).unwrap());
        assert!(!prepared.holds_claim("not a claim").unwrap());
    }

    const LEFT_RACE_SCHEMA: &str = "node Left { name: String @key }\n";
    const RIGHT_RACE_SCHEMA: &str = "node Right { name: String @key }\n";

    async fn assert_one_init_race_winner(
        uri: &str,
        left_options: InitOptions,
        right_options: InitOptions,
    ) {
        let root = normalize_root_uri(uri).unwrap();
        let (left_storage, right_storage, schema_deletes) = init_race_adapters(&root);

        let left =
            Omnigraph::init_with_storage_impl(uri, LEFT_RACE_SCHEMA, left_storage, left_options);
        let right =
            Omnigraph::init_with_storage_impl(uri, RIGHT_RACE_SCHEMA, right_storage, right_options);
        let (left, right) = tokio::join!(left, right);

        let winning_schema = match (left, right) {
            (Ok(_), Err(OmniError::InitializationClaimed { .. })) => LEFT_RACE_SCHEMA,
            (Err(OmniError::InitializationClaimed { .. }), Ok(_)) => RIGHT_RACE_SCHEMA,
            (left, right) => panic!(
                "exactly one init claim must win; left={}, right={}",
                result_label(&left),
                result_label(&right),
            ),
        };

        assert_eq!(
            schema_deletes.load(Ordering::SeqCst),
            0,
            "the claim loser must never delete the winner's schema artifacts"
        );
        assert!(
            !dir_path_from_uri(uri).join(INIT_CLAIM_FILENAME).exists(),
            "the completed winner must release its transient init claim"
        );

        let reopened = Omnigraph::open(uri)
            .await
            .expect("the winning graph must reopen with a coherent schema identity contract");
        assert_eq!(reopened.schema_source().as_str(), winning_schema);
    }

    fn result_label(result: &Result<Omnigraph>) -> &'static str {
        match result {
            Ok(_) => "ok",
            Err(OmniError::InitializationClaimed { .. }) => "claimed",
            Err(_) => "other-error",
        }
    }

    fn dir_path_from_uri(uri: &str) -> std::path::PathBuf {
        std::path::PathBuf::from(uri.strip_prefix("file://").unwrap_or(uri))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_force_init_has_one_contract_owner() {
        let dir = tempfile::tempdir().unwrap();
        assert_one_init_race_winner(
            dir.path().to_str().unwrap(),
            InitOptions { force: true },
            InitOptions { force: true },
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_force_and_strict_init_have_one_contract_owner() {
        let dir = tempfile::tempdir().unwrap();
        assert_one_init_race_winner(
            dir.path().to_str().unwrap(),
            InitOptions { force: true },
            InitOptions::default(),
        )
        .await;
    }

    #[tokio::test]
    async fn force_refuses_stale_init_claim_without_touching_orphan_schema() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let root = normalize_root_uri(uri).unwrap();
        let storage = ObjectStorageAdapter::local();
        let artifacts = [
            (join_uri(&root, "_schema.pg"), "orphan source"),
            (join_uri(&root, "_schema.ir.json"), "orphan ir"),
            (join_uri(&root, "__schema_state.json"), "orphan state"),
        ];
        for (artifact_uri, contents) in &artifacts {
            storage.write_text(artifact_uri, contents).await.unwrap();
        }
        storage
            .write_text(&init_claim_uri(&root), "stale init owner")
            .await
            .unwrap();

        let err = match Omnigraph::init_with_storage_impl(
            uri,
            TEST_SCHEMA,
            Arc::new(ObjectStorageAdapter::local()),
            InitOptions { force: true },
        )
        .await
        {
            Ok(_) => panic!("force init must refuse a root with an existing init claim"),
            Err(err) => err,
        };
        assert!(matches!(err, OmniError::InitializationClaimed { .. }));
        for (artifact_uri, contents) in &artifacts {
            assert_eq!(storage.read_text(artifact_uri).await.unwrap(), *contents);
        }
        assert_eq!(
            storage.read_text(&init_claim_uri(&root)).await.unwrap(),
            "stale init owner"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_symlink_alias_handles_share_write_queue_manager() {
        use std::os::unix::fs::symlink;

        let parent = tempfile::tempdir().unwrap();
        let real_parent = parent.path().join("real");
        let alias_parent = parent.path().join("alias");
        std::fs::create_dir(&real_parent).unwrap();
        symlink(&real_parent, &alias_parent).unwrap();

        // `init` computes the manager identity while this suffix is absent;
        // `open_read_only` computes it again through the symlink after creation.
        let real_root = real_parent.join("graph.omni");
        let alias_root = alias_parent.join("graph.omni");
        let initialized = Omnigraph::init(real_root.to_str().unwrap(), TEST_SCHEMA)
            .await
            .unwrap();
        let reopened = Omnigraph::open_read_only(alias_root.to_str().unwrap())
            .await
            .unwrap();

        assert!(Arc::ptr_eq(
            &initialized.write_queue(),
            &reopened.write_queue()
        ));
    }

    #[tokio::test]
    async fn test_init_and_open_route_graph_metadata_through_storage_adapter() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let adapter = Arc::new(RecordingStorageAdapter::default());

        Omnigraph::init_with_storage_impl(
            uri,
            TEST_SCHEMA,
            adapter.clone(),
            InitOptions::default(),
        )
        .await
        .unwrap();
        for file in ["_schema.pg", "_schema.ir.json", "__schema_state.json"] {
            assert!(!adapter.writes().contains(&join_uri(uri, file)));
        }
        let reads_before_open = adapter.reads().len();
        let exists_before_open = adapter.exists_checks().len();
        Omnigraph::open_with_storage(uri, adapter.clone())
            .await
            .unwrap();
        let open_reads = adapter.reads().split_off(reads_before_open);
        let open_exists = adapter.exists_checks().split_off(exists_before_open);
        for file in ["_schema.pg", "_schema.ir.json", "__schema_state.json"] {
            assert!(
                !open_reads.contains(&join_uri(uri, file)),
                "open must not read {file}"
            );
            assert!(
                !open_exists.contains(&join_uri(uri, file)),
                "open must not probe {file}"
            );
        }
        // (Phase B retired `_graph_commits.lance`: open no longer probes for it.)
    }

    async fn table_rows_json(db: &Omnigraph, table_key: &str) -> Vec<Value> {
        let snapshot = db.snapshot().await;
        let ds = db
            .storage()
            .open_snapshot_at_table(&snapshot, table_key)
            .await
            .unwrap();
        let batches = db.storage().scan_batches(&ds).await.unwrap();
        batches
            .into_iter()
            .flat_map(|batch| {
                let rows =
                    omnigraph_compiler::result::QueryResult::new(batch.schema(), vec![batch])
                        .to_rust_json()
                        .unwrap();
                match rows {
                    Value::Array(rows) => rows,
                    other => vec![other],
                }
            })
            .collect()
    }

    async fn seed_person_row(db: &mut Omnigraph, name: &str, age: Option<i32>) {
        // No-txn entry, so the handle is always `Some` (collapse #1's skip is
        // gated on `txn.is_some()`).
        let identity = db.snapshot().await.dataset("node:Person").unwrap().identity;
        let (ds, full_path, table_branch) = db
            .open_for_mutation("node:Person", crate::db::MutationOpKind::Insert)
            .await
            .unwrap()
            .require_handle("seed_person_row test");
        let schema: Arc<Schema> = Arc::new(ds.dataset().schema().into());
        let columns: Vec<Arc<dyn Array>> = schema
            .fields()
            .iter()
            .map(|field| match field.name().as_str() {
                "id" | "__id" => Arc::new(StringArray::from(vec![name])) as Arc<dyn Array>,
                "name" => Arc::new(StringArray::from(vec![name])) as Arc<dyn Array>,
                "age" => Arc::new(Int32Array::from(vec![age])) as Arc<dyn Array>,
                _ => new_null_array(field.data_type(), 1),
            })
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
        let staged = db.storage().stage_append(&ds, batch, &[]).await.unwrap();
        let committed = db.storage().commit_staged(ds, staged).await.unwrap();
        let state = db
            .storage()
            .table_state(&full_path, &committed)
            .await
            .unwrap();
        db.commit_updates(&[crate::db::DatasetUpdate {
            identity,
            type_key: "node:Person".to_string(),
            published_dataset_version: state.version,
            native_dataset_branch: table_branch,
            entity_count: state.row_count,
            version_metadata: state
                .version_metadata
                .with_table_fork_owner(db.snapshot().await.native_branch()),
        }])
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_apply_schema_adds_nullable_property_and_preserves_rows() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
        seed_person_row(&mut db, "Alice", Some(30)).await;

        let desired = TEST_SCHEMA.replace(
            "    age: I32?\n}",
            "    age: I32?\n    nickname: String?\n}",
        );
        let result = db.apply_schema(&desired).await.unwrap();
        assert!(result.applied);

        let reopened = Omnigraph::open(uri).await.unwrap();
        let rows = table_rows_json(&reopened, "node:Person").await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["name"], "Alice");
        assert_eq!(rows[0]["age"], 30);
        assert!(rows[0]["nickname"].is_null());
        assert!(
            reopened.catalog().node_types["Person"]
                .properties
                .contains_key("nickname")
        );
        assert!(!dir.path().join("_schema.pg").exists());
    }

    #[tokio::test]
    async fn test_apply_schema_renames_property_and_preserves_values() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
        seed_person_row(&mut db, "Alice", Some(30)).await;

        let desired =
            TEST_SCHEMA.replace("    age: I32?\n}", "    years: I32? @rename_from(age)\n}");
        db.apply_schema(&desired).await.unwrap();

        let reopened = Omnigraph::open(uri).await.unwrap();
        let rows = table_rows_json(&reopened, "node:Person").await;
        assert_eq!(rows[0]["name"], "Alice");
        assert_eq!(rows[0]["years"], 30);
        assert!(rows[0].get("age").is_none());
    }

    #[tokio::test]
    async fn test_write_revalidation_admits_changed_contract_content() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        for corruption in ["source", "ir", "formatting"] {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            let db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
            let txn = db.open_write_txn(None).await.unwrap();
            let mut foreign = omnigraph_catalog::ManifestCoordinator::open(uri)
                .await
                .unwrap();
            let mut row = foreign.read_schema_contract().await.unwrap();
            match corruption {
                "source" => row.source = "node Different { age: String }".to_string(),
                "ir" => row.ir = "not valid JSON".to_string(),
                _ => row.source = format!("\n{}\n", row.source),
            }
            foreign
                .commit_changes(&[omnigraph_catalog::ManifestChange::SchemaContract(row)])
                .await
                .unwrap();
            let before = foreign.version();
            let result = db.revalidate_write_txn(&txn).await;
            if corruption == "formatting" {
                let snapshot = result.unwrap();
                assert_eq!(snapshot.graph_manifest_version(), before);
                let accepted = db.accepted_catalog_for_snapshot(&snapshot).await.unwrap().0;
                assert!(Arc::ptr_eq(&accepted, &txn.catalog));
            } else {
                let error = result.unwrap_err().to_string();
                let expected = if corruption == "source" {
                    "source no longer matches"
                } else {
                    "schema contract in the schema_contract row is invalid"
                };
                assert!(error.contains(expected), "{error}");
            }
            foreign.refresh().await.unwrap();
            assert_eq!(foreign.version(), before);
        }
    }

    #[tokio::test]
    async fn test_schema_contract_sync_uses_recreated_native_branch_at_same_version() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let owner = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
        owner.branch_create("dev").await.unwrap();
        let mut reader = Omnigraph::open(uri).await.unwrap();
        reader.sync_branch("dev").await.unwrap();
        for name in ["Alice", "Bob", "Carol"] {
            seed_person_row(&mut reader, name, Some(30)).await;
        }
        let old = reader.snapshot().await;
        owner.branch_delete("dev").await.unwrap();
        let desired = TEST_SCHEMA
            .replace("node Person {\n", "node Human @rename_from(Person) {\n")
            .replace("edge Knows: Person -> Person", "edge Knows: Human -> Human")
            .replace(
                "edge WorksAt: Person -> Company",
                "edge WorksAt: Human -> Company",
            );
        owner.apply_schema(&desired).await.unwrap();
        owner.branch_create("dev").await.unwrap();
        let fresh = Omnigraph::open(uri).await.unwrap();
        fresh.sync_branch("dev").await.unwrap();
        let replacement = fresh.snapshot().await;
        assert_eq!(
            old.graph_manifest_version(),
            replacement.graph_manifest_version(),
            "three writes on dev bring its retired version to the recreated start: the retired \
             row, the apply and the new row each advance main by one"
        );
        assert_ne!(old.native_branch(), replacement.native_branch());
        assert_ne!(old.schema_contract(), replacement.schema_contract());
        reader.sync_branch("dev").await.unwrap();
        assert!(reader.snapshot().await.dataset("node:Human").is_some());
        assert!(reader.snapshot().await.dataset("node:Person").is_none());
        assert!(reader.catalog().node_type_id("Human").is_some());
    }

    #[tokio::test]
    async fn test_schema_contract_retired_snapshot_cannot_poison_catalog_memo() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let owner = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
        owner.branch_create("dev").await.unwrap();
        let mut old_reader = Omnigraph::open(uri).await.unwrap();
        old_reader.sync_branch("dev").await.unwrap();
        for name in ["Alice", "Bob", "Carol"] {
            seed_person_row(&mut old_reader, name, Some(30)).await;
        }
        let old = old_reader.snapshot().await;
        let old_identity = snapshot_contract_identity(&old).unwrap();
        owner.branch_delete("dev").await.unwrap();
        let desired = TEST_SCHEMA.replace("age: I32?", "age: I32?\n    nickname: String?");
        owner.apply_schema(&desired).await.unwrap();
        owner.branch_create("dev").await.unwrap();
        let reader = Omnigraph::open(uri).await.unwrap();
        let current = reader.snapshot_for_branch(Some("dev")).await.unwrap();
        let current_identity = snapshot_contract_identity(&current).unwrap();
        assert_eq!(
            old.graph_manifest_version(),
            current.graph_manifest_version()
        );
        assert_ne!(old.native_branch(), current.native_branch());
        assert_ne!(old_identity, current_identity);
        assert!(
            reader
                .read_caches
                .accepted_catalog
                .get(&old_identity)
                .is_none()
        );
        match reader.accepted_catalog_for_snapshot(&old).await {
            Ok((catalog, identity)) => {
                assert_eq!(identity, old_identity);
                assert!(catalog.node_property_id("Person", "nickname").is_none());
                let memo = reader
                    .read_caches
                    .accepted_catalog
                    .get(&old_identity)
                    .unwrap();
                assert!(memo.node_property_id("Person", "nickname").is_none());
            }
            Err(_) => {
                assert!(
                    reader
                        .read_caches
                        .accepted_catalog
                        .get(&old_identity)
                        .is_none()
                );
                assert!(
                    reader
                        .read_caches
                        .accepted_catalog
                        .get(&current_identity)
                        .is_some()
                );
            }
        }
    }

    #[tokio::test]
    async fn test_apply_schema_renames_type_and_preserves_historical_snapshot() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
        seed_person_row(&mut db, "Alice", Some(30)).await;
        let before_version = db.snapshot().await.graph_manifest_version();

        let desired = TEST_SCHEMA
            .replace("node Person {\n", "node Human @rename_from(Person) {\n")
            .replace("edge Knows: Person -> Person", "edge Knows: Human -> Human")
            .replace(
                "edge WorksAt: Person -> Company",
                "edge WorksAt: Human -> Company",
            );
        db.apply_schema(&desired).await.unwrap();

        let head = db.snapshot().await;
        assert!(head.dataset("node:Person").is_none());
        assert!(head.dataset("node:Human").is_some());
        let historical = ManifestCoordinator::snapshot_at(uri, None, before_version)
            .await
            .unwrap();
        assert!(historical.dataset("node:Person").is_some());
        assert!(historical.dataset("node:Human").is_none());
    }

    #[tokio::test]
    async fn test_apply_schema_succeeds_after_load() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        // Historical: schema apply used to be blocked by leftover
        // `__run__` branches. The Run state machine was removed in
        // MR-771, so a fresh graph never creates a `__run__` branch;
        // legacy ones are swept by the v2→v3 manifest migration. This
        // asserts the invariant a current graph upholds: publish leaves
        // no `__run__` branch behind, so schema apply proceeds.
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = crate::Session::from_defaults(
            std::sync::Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            omnigraph_compiler::settings::SessionSettings::default(),
        );

        db.load_jsonl(
            r#"{"type": "Person", "data": {"name": "Alice", "age": 30}}"#,
            crate::loader::LoadMode::Overwrite,
        )
        .await
        .unwrap();

        let all_branches = db.coordinator.load_full().all_branches().await.unwrap();
        assert!(
            !all_branches.iter().any(|b| b.starts_with("__run__")),
            "no __run__ branch should exist after publish, got: {:?}",
            all_branches
        );

        let desired = TEST_SCHEMA.replace(
            "    age: I32?\n}",
            "    age: I32?\n    nickname: String?\n}",
        );
        let result = db.apply_schema(&desired).await.unwrap();
        assert!(result.applied, "schema apply should have applied");
    }

    /// The coordinator CAS is a gate: a winning install crosses `acquire` once
    /// per round, here one, then `hold`; a refused install (a clone bound to a
    /// branch the handle has since left) crosses `acquire`, then `refused`.
    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn a_winning_coordinator_install_crosses_acquire_then_hold() {
        let _scenario = crate::seams::FailScenario::setup();
        let crossings: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let note = |name: &'static str| {
            let crossings = Arc::clone(&crossings);
            move || crossings.lock().unwrap().push(name)
        };
        let _acquire = GATE_COORDINATOR_CAS_ACQUIRE.observe(note("acquire"));
        let _hold = GATE_COORDINATOR_CAS_HOLD.observe(note("hold"));
        let _refused = GATE_COORDINATOR_CAS_REFUSED.observe(note("refused"));
        let dir = tempfile::tempdir().unwrap();
        let db = Omnigraph::init(dir.path().to_str().unwrap(), TEST_SCHEMA)
            .await
            .unwrap();
        crossings.lock().unwrap().clear();

        let (installed, mut next) = db.installed_coordinator_copy();
        next.refresh().await.unwrap();
        assert!(db.install_coordinator(next, &installed));
        assert_eq!(*crossings.lock().unwrap(), ["acquire", "hold"]);

        db.branch_create("feature").await.unwrap();
        db.sync_branch("feature").await.unwrap();
        let (feature_pointer, feature_clone) = db.installed_coordinator_copy();
        db.sync_branch("main").await.unwrap();
        crossings.lock().unwrap().clear();
        assert!(!db.install_coordinator(feature_clone, &feature_pointer));
        assert_eq!(*crossings.lock().unwrap(), ["acquire", "refused"]);
    }

    /// A clone of an installed pointer that another install has since replaced
    /// with another branch lifetime is refused: lifetimes have no order, so
    /// only provenance tells a late refresh of the dead lifetime apart.
    #[tokio::test]
    async fn late_install_of_a_dead_branch_lifetime_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
        db.branch_create("feature").await.unwrap();
        db.sync_branch("feature").await.unwrap();
        let (dead_pointer, dead_clone) = db.installed_coordinator_copy();
        let dead = dead_clone.manifest_incarnation();

        let other = Omnigraph::open(uri).await.unwrap();
        other.branch_delete("feature").await.unwrap();
        other.branch_create("feature").await.unwrap();

        db.snapshot_of(ReadTarget::branch("feature")).await.unwrap();
        let recreated = db.coordinator.load().manifest_incarnation();
        assert!(
            !recreated.same_lifetime(&dead),
            "the probing read installed the recreated lifetime"
        );

        assert!(
            !db.install_coordinator(dead_clone, &dead_pointer),
            "a clone of a replaced pointer carrying another lifetime is refused"
        );
        assert!(
            db.coordinator
                .load()
                .manifest_incarnation()
                .same_lifetime(&recreated),
            "the handle stays on the recreated lifetime"
        );
    }

    #[tokio::test]
    async fn test_apply_schema_defers_index_then_reconciler_builds_it() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        // iss-848: schema apply records the @index intent but builds nothing
        // inline; a later ensure_indices materializes it once the table has
        // rows. (Use `age`, which is unindexed in TEST_SCHEMA — `name @key` is
        // already FTS-indexed at seed, so it can't show the deferral.)
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
        seed_person_row(&mut db, "Alice", Some(30)).await;

        let desired = TEST_SCHEMA.replace("age: I32?", "age: I32? @index");
        db.apply_schema(&desired).await.unwrap();

        // Apply built nothing — the BTREE on `age` is deferred.
        let snapshot = db.snapshot().await;
        let ds = db
            .storage()
            .open_snapshot_at_table(&snapshot, "node:Person")
            .await
            .unwrap();
        assert!(
            !db.storage().has_btree_index(&ds, "age").await.unwrap(),
            "apply must not build the index inline (deferred to the reconciler)"
        );

        // The reconciler materializes it (Person has a row).
        db.ensure_indices_as(None).await.unwrap();
        let snapshot = db.snapshot().await;
        let ds = db
            .storage()
            .open_snapshot_at_table(&snapshot, "node:Person")
            .await
            .unwrap();
        assert!(
            db.storage().has_btree_index(&ds, "age").await.unwrap(),
            "ensure_indices must build the deferred index"
        );
    }

    #[tokio::test]
    async fn test_apply_schema_rewrite_defers_index_then_reconciler_restores() {
        #[cfg(feature = "failpoints")]
        let _scenario = crate::seams::FailScenario::setup();
        // iss-848: an AddProperty rewrite writes a new dataset version without
        // rebuilding indexes inline (deferred); ensure_indices restores them.
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let initial_schema =
            TEST_SCHEMA.replace("name: String @key", "name: String @key @index(fulltext)");
        let mut db = Omnigraph::init(uri, &initial_schema).await.unwrap();
        seed_person_row(&mut db, "Alice", Some(30)).await;

        let desired = initial_schema.replace(
            "    age: I32?\n}",
            "    age: I32?\n    nickname: String?\n}",
        );
        db.apply_schema(&desired).await.unwrap();

        // After the rewrite the reconciler restores index coverage.
        db.ensure_indices_as(None).await.unwrap();
        let snapshot = db.snapshot().await;
        let ds = db
            .storage()
            .open_snapshot_at_table(&snapshot, "node:Person")
            .await
            .unwrap();
        assert!(db.storage().has_btree_index(&ds, "__id").await.unwrap());
        assert!(db.storage().has_fts_index(&ds, "name").await.unwrap());
    }
}
