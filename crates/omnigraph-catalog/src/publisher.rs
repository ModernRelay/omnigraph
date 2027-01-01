//! Graph-level batch publish over the namespace `__manifest` table.
//!
//! Lance now owns most of the table/version control plane for Omnigraph:
//! table storage, table-local versioning, namespace lookup, and native table
//! history. This module exists for the remaining graph-specific gap:
//! Omnigraph needs one atomic publish point across multiple tables and the
//! current Rust namespace surface does not expose a branch-aware
//! `BatchCreateTableVersions` path for `DirectoryNamespace`.
//!
//! Until Lance exposes that operation directly, this publisher owns only:
//! - validating batch publish invariants against the current `__manifest` state
//! - appending the commits a full buffer holds, and the records of a merged
//!   branch, to `__history`
//! - atomically replacing the `table` rows, the head commit's record and the
//!   buffer in `__manifest`
//! - returning the refreshed manifest dataset that defines the visible graph
//!
//! This module should disappear once Lance Rust can do branch-aware batch table
//! version publication against a managed namespace manifest.

use arrow_array::RecordBatch;
use lance_core::deepsize::DeepSizeOf;
use lance_table::format::Manifest;
use lance_table::io::commit::ManifestLocation;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use async_trait::async_trait;
use lance::Dataset;
use lance::Error as LanceError;
use lance_namespace::NamespaceError;
#[cfg(any(test, feature = "test-util"))]
use lance_namespace::models::CreateTableVersionRequest;
use omnigraph_core::graph_commit_id::{
    HISTORY_BLOCK_SLOTS, HistoryBlockId, canonical_ulid, parse_history_block_id,
};

use crate::branch_rows::{BranchRow, TombstoneRow, retired_entry};
use crate::error::{CompletionEvidence, OmniError, Result};
use crate::manifest_request::{FailedRequest, classify_failed_request};

#[cfg(any(test, feature = "test-util"))]
use super::DatasetUpdate;
use super::commit;
use super::history;
use super::metadata::parse_namespace_version_request;
use super::migrations::guard_stamp;
use super::state::{
    BranchRecords, CommitBuffer, GraphLineageRow, HeldRecord, ManifestRows, ManifestState,
    ReplacedRow, ReplacedTable, TablePin, TableRow, TableState, WriterEpochRow, exact_head,
    manifest_state, read_manifest_rows,
};
use super::writer_epoch::{
    EpochAssertion, EpochVerdict, HolderKey, UnansweredPublication, WriterEpochHolders,
    check_writer_epoch, settle_unanswered, settle_unanswered_claim,
};
use super::{
    ExpectedTableVersions, HistoryReleaseBytes, MAIN_BRANCH_HEAD_KEY, ManifestChange, NativeRefPin,
    TableIdentity, TableRename, TableTombstone,
};
use crate::seams::{contention, decide_seam, fail};

/// Retries around the version CAS of `commit::overwrite`, whose own Lance
/// retries are 0 (a rebase would be transparent merge, wrong for OCC); each
/// attempt re-runs `load_publish_state` and the expected-version pre-check.
const PUBLISHER_RETRY_BUDGET: u32 = 5;

/// The graph-lineage commit to record atomically with a manifest publish
/// (RFC-013). One logical intent per publish: its nonce is minted once
/// by the caller. The physical commit ID is allocated against each CAS attempt's
/// captured head and returned by publication. [`PublishPrecondition::Any`] publishes re-resolve the parent
/// per attempt. An exact-head publish instead rejects a retry once that authority
/// changed, so a prepared write can never be silently re-parented.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LineageIntent {
    /// Stable intent nonce. A canonical ULID is wrapped in the attempted block
    /// address; explicit opaque test identities remain singleton records.
    pub graph_commit_id: String,
    /// The branch this commit lands on (`None` = main).
    pub branch: Option<String>,
    /// Authoring actor, or `None` for unauthored / system writes.
    pub actor_id: Option<String>,
    /// The records of the merged-in source branch, `Some` only for a
    /// branch-merge commit: the commits its `__manifest` buffers and its head.
    /// The publish appends them to `__history` before its CAS, so a reader of
    /// the target finds the merge commit's second parent and its ancestors in
    /// `__history` whatever the source branch does next. A serialized intent
    /// names the merged head only, and one that names any does not read back.
    #[serde(
        rename = "merged_parent_commit_id",
        serialize_with = "serialize_merged_head",
        deserialize_with = "deserialize_no_merged_head"
    )]
    pub merged_parent: Option<BranchRecords>,
    /// Commit timestamp (microseconds since the UNIX epoch).
    pub created_at: i64,
    /// The byte budget of the target's buffer for this publish:
    /// [`crate::HISTORY_RELEASE_BYTES`] unless the session lowered it with
    /// `history_release_bytes`. Every attempt of one publish reads the same
    /// value, so the slot the commit id records, the records appended and the
    /// buffer emptied agree. Not serialized: a prepared token reads the
    /// production budget back.
    #[serde(skip, default)]
    pub history_release_bytes: HistoryReleaseBytes,
}

fn serialize_merged_head<S: serde::Serializer>(
    merged_parent: &Option<BranchRecords>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    serde::Serialize::serialize(
        &merged_parent
            .as_ref()
            .map(|records| records.head.commit.graph_commit_id.as_str()),
        serializer,
    )
}

fn deserialize_no_merged_head<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<BranchRecords>, D::Error> {
    match <Option<String> as serde::Deserialize>::deserialize(deserializer)? {
        None => Ok(None),
        Some(_) => Err(serde::de::Error::custom(
            "a serialized lineage intent cannot carry the records of a merged branch",
        )),
    }
}

/// The exact graph-head authority a prepared write observed. An absent head is
/// first-class: a freshly-created named branch holds the head its source wrote
/// and has no head of its own until its first graph commit.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GraphHeadExpectation {
    /// `None` means main; `Some("main")` is normalized to `None` by [`new`].
    pub branch: Option<String>,
    /// Lance-native stable branch identity. This detects delete/recreate ABA;
    /// manifest versions/eTags are deliberately not branch identity.
    pub branch_identifier: lance::dataset::refs::BranchIdentifier,
    /// The id of the branch's exact head commit, or `None` when absent.
    pub head_commit_id: Option<String>,
}

impl GraphHeadExpectation {
    pub fn new(
        branch: Option<&str>,
        branch_identifier: lance::dataset::refs::BranchIdentifier,
        head_commit_id: Option<String>,
    ) -> Self {
        Self {
            branch: branch
                .filter(|branch| *branch != "main")
                .map(ToOwned::to_owned),
            branch_identifier,
            head_commit_id,
        }
    }

    /// The name a changed head carries in a `ReadSetChanged` conflict.
    fn read_set_member(&self) -> String {
        format!(
            "graph_head:{}",
            self.branch.as_deref().unwrap_or(MAIN_BRANCH_HEAD_KEY)
        )
    }
}

/// Authority checked by the manifest publisher on every CAS attempt.
///
/// `Any` preserves the legacy dispatcher semantics: version-CAS contention may
/// retry and re-parent a lineage intent. `ExactGraphHead` is the RFC-022
/// foundation for prepared writes: after contention, any head movement becomes
/// `ReadSetChanged` rather than a transparent re-parent. Its native branch-id
/// check detects delete/recreate ABA on every attempt; it is not a distributed
/// ref-control fence (Lance branch create/delete still lacks conditional CAS),
/// so branch control remains within the documented single-writer-process bound.
/// `ExactGraphVersion` additionally fixes the numeric base on every retry,
/// including metadata-only contention that preserves graph HEAD.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PublishPrecondition {
    Any,
    ExactGraphHead(GraphHeadExpectation),
    /// A prepared schema publication or its settlement fence may consume only
    /// `version + 1`. Even head-preserving metadata contention must not rebase it.
    ExactGraphVersion {
        authority: GraphHeadExpectation,
        version: u64,
    },
    /// The publication of an unpublished commit: the captured authority as
    /// `ExactGraphHead`, and the attempt must allocate `graph_commit_id`, the
    /// id the proposal was inspected under, or it is refused before the CAS.
    ExactCandidate {
        authority: GraphHeadExpectation,
        graph_commit_id: String,
    },
    /// The claim of a writer epoch: the branch incarnation alone, by its name
    /// and Lance-native identifier. A moved head does not refuse it and a
    /// branch recreated under its name does.
    ExactBranchIdentity {
        /// `None` means main.
        branch: Option<String>,
        branch_identifier: lance::dataset::refs::BranchIdentifier,
    },
}

/// What writing a candidate version established: the proposal's identity
/// and the physical coordinates its tag names.
#[derive(Debug, Clone)]
pub struct CandidateOutcome {
    pub graph_commit_id: String,
    /// The detached `__manifest` version holding the candidate rows.
    pub detached_version: u64,
    /// The linear version the candidate was captured over.
    pub captured_manifest_version: u64,
    pub head: GraphLineageRow,
    pub tables: Vec<TableRow>,
}

/// The authorship of an unattached snapshot. It carries no nonce: the
/// snapshot's id `C` is minted by the writer per effectful attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnattachedIntent {
    /// The recorded target (`None` = main), which must be the publisher's
    /// bound branch.
    pub branch: Option<String>,
    pub actor_id: Option<String>,
    /// Snapshot timestamp (microseconds since the UNIX epoch).
    pub created_at: i64,
}

/// Where an unattached snapshot's rows come from: the recorded target's live
/// head for a root, an earlier snapshot's detached version for a child.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnattachedWriteBase {
    Head,
    Snapshot {
        /// The chain's root, repeated on the child record.
        root_commit_id: String,
        /// The base snapshot's `C`; the head row of `detached_version` must
        /// carry it.
        base_commit_id: String,
        /// The base snapshot's `D` on the recorded target's native branch.
        detached_version: u64,
        /// The root's captured effective head, which the live head must
        /// still be.
        captured_head_commit_id: String,
    },
}

/// What writing an unattached snapshot established: its identity, its chain
/// and the physical coordinate its candidate tag names.
#[derive(Debug, Clone)]
pub struct UnattachedOutcome {
    /// `C`, a bare canonical ULID.
    pub graph_commit_id: String,
    /// Equal to `graph_commit_id` on a root.
    pub root_commit_id: String,
    /// `D`, the detached `__manifest` version holding the snapshot rows.
    pub detached_version: u64,
    pub head: GraphLineageRow,
    pub tables: Vec<TableRow>,
}

/// The result of a manifest publish that may have folded in a graph commit.
#[derive(Debug)]
pub struct PublishOutcome {
    /// The `__manifest` dataset the publication is answered with: the advanced
    /// version on the chain, where it is the published version; the branch's
    /// anchor on a catalog whose commit point is not a version of it.
    pub dataset: Dataset,
    /// The number the publication is named by, the one `known_state.version`
    /// carries: the `__manifest` version on the chain, the position on a
    /// catalog that names commits otherwise.
    pub number: u64,
    /// The parent the publisher resolved for the recorded commit, if a
    /// [`LineageIntent`] was supplied. `None` when no lineage was recorded.
    pub parent_commit_id: Option<String>,
    /// The new visible per-table state, reduced in memory from the rows the
    /// publish wrote by the reduction a read of `dataset` applies, so the
    /// caller skips that read.
    pub known_state: ManifestState,
    /// The head commit's record in `dataset`: the commit this publish recorded
    /// when a [`LineageIntent`] was supplied, else the head the publish read.
    pub head: GraphLineageRow,
    /// The `table` rows of `dataset`'s version.
    pub tables: Vec<TableRow>,
    /// The buffer of `dataset`'s version.
    pub buffer: CommitBuffer,
    pub schema_contract: Option<crate::SchemaContractRow>,
    /// The block registry rows `dataset`'s version keeps in its hot fragment.
    pub registry: crate::state::LineageRegistry,
    /// The `writer_epoch` row of `dataset`'s version: as a publish read it, or
    /// as the claim that put the version wrote it.
    pub writer_epoch: Option<crate::state::WriterEpochRow>,
    /// The branch rows of `dataset`'s version: as the publish read them, since
    /// a strict overwrite carries the loaded version's config map.
    pub branch_rows: Arc<crate::BranchRows>,
}

/// Whether this claim wrote a manifest version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimPublication {
    Published,
    AlreadyHeld,
}

/// What a writer epoch claim established.
#[derive(Debug)]
pub struct WriterEpochClaim {
    /// The epoch this process holds for the branch from here on.
    pub epoch: u64,
    pub publication: ClaimPublication,
    /// The version the claim wrote, or the one it loaded when this process
    /// already held the branch.
    pub published: PublishOutcome,
}

#[async_trait]
pub trait ManifestBatchPublisher: Send + Sync {
    /// The cluster generation captured by this publisher, when managed.
    fn writer_admission(&self) -> Option<u64> {
        None
    }

    /// This publisher asserting the cluster admission `generation` on the
    /// native tree `native`, with the image and the holders it has. `None`
    /// from a publisher that binds no admission.
    fn bound_to_admission(
        &self,
        _native: Option<&str>,
        _generation: u64,
    ) -> Option<Arc<dyn ManifestBatchPublisher>> {
        None
    }

    fn cached_rows(&self, _dataset: &Dataset) -> Option<RecordBatch> {
        None
    }

    /// Hold `batch`, the hot fragment's rows the coordinator read from
    /// `dataset` at its open or refresh, as the acknowledged image, so the
    /// first publish after an open rereads nothing it already read.
    async fn adopt_image(&self, _dataset: &Dataset, _batch: RecordBatch) {}

    /// Carry the held image over to `dataset` when its hot fragment is the
    /// one the image was read from: a metadata-only refresh changed the
    /// version file and no row, so the next publish rereads nothing.
    async fn rekey_image(&self, _dataset: &Dataset) {}

    /// The publisher of main on `root_uri` a branch-bound coordinator writes
    /// its control facts through (ADR "Branch existence in the catalog"
    /// §Readers), holding the writer epochs this publisher's process holds.
    fn main_publisher(
        &self,
        root_uri: &str,
        control_session: Arc<lance::session::Session>,
    ) -> Arc<dyn ManifestBatchPublisher> {
        Arc::new(GraphNamespacePublisher::new_with_session(
            root_uri,
            None,
            control_session,
        ))
    }

    /// Publish without a graph-head precondition. Every production writer
    /// calls `publish_with_precondition`; only the publisher's own tests use
    /// this shorthand.
    #[cfg(any(test, feature = "test-util"))]
    async fn publish(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        lineage: Option<&LineageIntent>,
    ) -> Result<PublishOutcome> {
        self.publish_with_precondition(
            changes,
            expected_table_versions,
            lineage,
            &PublishPrecondition::Any,
        )
        .await
    }

    async fn publish_with_precondition(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        lineage: Option<&LineageIntent>,
        precondition: &PublishPrecondition,
    ) -> Result<PublishOutcome>;

    /// Write `changes` as an unpublished commit: a detached version of the
    /// bound branch's `__manifest` addressed by its proposal tag, under the
    /// exact `authority`. Nothing the branch reads changes.
    async fn write_candidate(
        &self,
        _changes: &[ManifestChange],
        _expected_table_versions: &ExpectedTableVersions,
        _intent: &LineageIntent,
        _authority: &GraphHeadExpectation,
        _merge: Option<super::unpublished::UnpublishedMergeInputs>,
    ) -> Result<CandidateOutcome> {
        Err(OmniError::manifest_internal(
            "this manifest publisher writes no unpublished commits",
        ))
    }

    /// Write `changes` over `base` as an unattached snapshot: a detached version
    /// of the bound branch's `__manifest` addressed by its candidate tag, under
    /// the exact `authority` the chain's root captured; the branch is unchanged.
    async fn write_unattached_candidate(
        &self,
        _changes: &[ManifestChange],
        _expected_table_versions: &ExpectedTableVersions,
        _intent: &UnattachedIntent,
        _authority: &GraphHeadExpectation,
        _base: &UnattachedWriteBase,
    ) -> Result<UnattachedOutcome> {
        Err(OmniError::manifest_internal(
            "this manifest publisher writes no unattached branches",
        ))
    }

    /// Claim the bound branch's writer epoch for this process on the
    /// incarnation `branch_identifier` names: one version whose only change is
    /// the `writer_epoch` row, or none when this process already holds it.
    async fn claim_writer_epoch(
        &self,
        _branch_identifier: &lance::dataset::refs::BranchIdentifier,
    ) -> Result<WriterEpochClaim> {
        Err(OmniError::manifest_internal(
            "this manifest publisher claims no writer epoch",
        ))
    }

    /// Publish `intent` as a control fact on the bound branch: one version
    /// whose only change is the intent's entries in the config map, or none
    /// when the loaded version already settles it.
    async fn publish_rows(&self, _intent: &RowIntent) -> Result<PublishOutcome> {
        Err(OmniError::manifest_internal(
            "this manifest publisher publishes no branch rows",
        ))
    }

    /// Refuse `writer_fenced` when the bound branch's rows stand at a writer
    /// epoch this process does not hold: a publish's check, with nothing
    /// published.
    async fn refuse_if_fenced(&self) -> Result<()> {
        Ok(())
    }

    /// The latest confirmed version on this claim, or `None` if a put is
    /// pending, the record has been withdrawn or the process holds no claim.
    fn held_writer_version(&self, _native: Option<&str>) -> Option<u64> {
        None
    }

    /// This process is about to delete `branch`: the version it holds there
    /// stops standing for the head, so a handle bound to the branch probes.
    fn withdraw_held_version(&self, _branch: &str, _native: &str) {}

    /// This process deleted the incarnation `native` of `branch`: it holds
    /// nothing there from here on.
    fn release_writer_epoch(&self, _branch: &str, _native: &str) {}

    /// The branch `native` is about to fork at `source`'s version, its number
    /// `fork_point`; `rows` reads the fork point's. A second catalog records the
    /// start before the ref exists, so a reachable tree has it; nothing on the chain.
    #[cfg(any(test, feature = "dst"))]
    async fn branch_started<'a>(
        &self,
        _source: &'a Dataset,
        _native: &'a str,
        _fork_point: u64,
        _rows: ForkRows<'a>,
    ) -> Result<()> {
        Ok(())
    }
}

pub struct GraphNamespacePublisher {
    root_uri: String,
    branch: Option<String>,
    control_session: Arc<lance::session::Session>,
    /// The chain's storage of the bound branch: its opens, its version
    /// writes and the acknowledged image they share.
    chain: Arc<ChainCommit>,
    holders: Arc<WriterEpochHolders>,
    holder_key: OnceLock<HolderKey>,
    pub(crate) admission: Option<u64>,
    /// The coordinator's native tree before a publish first resolves the logical name.
    pub(crate) captured_native: Option<String>,
    /// The implementation this writer commits through: the chain's own
    /// unless the select place installed another.
    commit: Arc<dyn CommitPoint>,
}

/// A publication as its attempt hands it to the commit point: `next` to
/// commit at `number` over `dataset`, the loaded state's anchor.
pub(crate) struct Publication<'a> {
    pub(crate) dataset: &'a Dataset,
    pub(crate) next: &'a ManifestRows,
    pub(crate) number: u64,
    pub(crate) cold: Option<&'a crate::state::LineageRegistry>,
    #[cfg(any(test, feature = "dst"))]
    pub(crate) seen_contract: bool,
    /// Whether the loop has another attempt, so a lost number is retried.
    pub(crate) retry_left: bool,
    /// Whether the rows carry a lineage intent, which a read-back identifies.
    pub(crate) has_lineage: bool,
}

/// The fork point's rows with the contract's text, read when a commit point
/// records a branch's start; the chain's never asks.
#[cfg(any(test, feature = "dst"))]
pub type ForkRows<'a> =
    Box<dyn FnOnce() -> futures::future::BoxFuture<'a, Result<ManifestRows>> + Send + 'a>;

/// One record a commit point commits.
pub(crate) enum Record<'a> {
    /// The next rows of the bound branch at their number.
    Publication(&'a Publication<'a>),
    /// A writer epoch claim: `rows` with the raised epoch over `dataset`;
    /// `cold` is the registry's cold push.
    Claim {
        claim: &'a ClaimIntent,
        dataset: Dataset,
        rows: &'a ManifestRows,
        cold: Option<&'a crate::state::LineageRegistry>,
    },
    /// A row intent: its `entries` over `dataset` with `rows` kept, whose
    /// branch rows become the landed version's.
    Row {
        intent: &'a RowIntent,
        dataset: Dataset,
        rows: &'a mut ManifestRows,
        entries: &'a [(String, String)],
    },
    /// The start of the branch `native`, about to fork at `source`'s version,
    /// the number `fork_point` of its source, before its ref exists; `rows`
    /// reads the fork point's catalog rows.
    #[cfg(any(test, feature = "dst"))]
    BranchStart {
        source: &'a Dataset,
        native: &'a str,
        fork_point: u64,
        rows: ForkRows<'a>,
    },
}

/// What a committed record is answered with: the number it is named by and a
/// version, the one it stands on or the checkpoint written after it.
pub(crate) struct Controlled {
    pub(crate) dataset: Dataset,
    pub(crate) number: u64,
}

/// What a commit point answered for a record.
pub(crate) enum Committed {
    /// The record is durable at its number over its anchor.
    Landed(Box<Controlled>),
    /// A publication's number was taken by another writer: load again and retry.
    Lost,
    /// A claim's attempted number holds another publication. The claim checks
    /// its fence against that historical version's `writer_epoch` row, which
    /// is no fresh read of the branch, before it returns `error`.
    LostClaim {
        writer_epoch: Option<WriterEpochRow>,
        error: OmniError,
    },
}

impl Committed {
    pub(crate) fn at(dataset: Dataset, number: u64) -> Self {
        Self::Landed(Box::new(Controlled { dataset, number }))
    }

    /// The landed record of a kind whose lost number its commit point
    /// returns as an error itself.
    pub(crate) fn landed(self) -> Result<Controlled> {
        match self {
            Self::Landed(controlled) => Ok(*controlled),
            Self::LostClaim { error, .. } => Err(error),
            Self::Lost => Err(OmniError::manifest_internal(
                "a commit point answered a lost number for a record its caller does not retry",
            )),
        }
    }
}

/// The commit point of a catalog implementation (the catalog writer RFC's
/// implementations: the chain, the graph log): the publish loop asks it where
/// it would load, number, commit and probe, so the loop holds no arm of any
/// implementation's own. Four things cross it, the number, the rows, the
/// anchor dataset the rows stand on and the branch; nothing of an
/// implementation's storage does.
#[async_trait]
pub(crate) trait CommitPoint: Send + Sync {
    /// The bound branch's state a publication loads: the chain's open, or
    /// what the implementation holds of the branch with no request.
    async fn load(&self) -> Result<LoadedPublishState>;

    /// The number the next publication takes; `floor` is the chain's next
    /// version, which a number never falls below.
    async fn allocate(&self, floor: u64) -> Result<u64>;

    /// Commit `record`: a publication at its number, a claim, a row intent's
    /// config-only version, or a branch's start before its ref exists.
    async fn commit(&self, record: Record<'_>) -> Result<Committed>;

    /// The newest incarnation of the bound branch: the freshness probe.
    async fn newest(
        &self,
        dataset: &Dataset,
        active_branch: Option<&str>,
        main: Option<&Dataset>,
    ) -> Result<crate::ManifestIncarnation>;

    /// The head commit at `number` of the branch `native`, read from the
    /// implementation's storage or checked out from `dataset`.
    async fn head_at(
        &self,
        dataset: &Dataset,
        native: Option<&str>,
        number: u64,
    ) -> Result<GraphLineageRow>;

    /// Drop what this implementation holds of the branch after a retryable
    /// conflict, so the next attempt reads the store.
    fn forget(&self);

    /// This process deleted the branch `native`: drop what the implementation
    /// keeps of that branch for the process.
    fn released(&self, native: &str);

    /// The commit point of main on the same graph over `chain`, main's
    /// storage, for the publisher a branch-bound coordinator writes main's
    /// control facts through.
    fn for_main(&self, chain: Arc<ChainCommit>) -> Arc<dyn CommitPoint>;

    /// This commit point over `chain`, the bound branch's storage as a
    /// publisher bound to an admission holds it.
    fn rebound(&self, chain: Arc<ChainCommit>) -> Arc<dyn CommitPoint>;
}

pub(crate) const PUBLISHED_ROWS_CACHE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug)]
struct PublishedRows {
    manifest: Manifest,
    location: ManifestLocation,
    batch: RecordBatch,
    acknowledged: Option<Dataset>,
}

impl PublishedRows {
    async fn new(dataset: &Dataset, batch: RecordBatch) -> Option<Self> {
        let manifest = dataset.manifest();
        let location = dataset.manifest_location();
        let bytes = batch
            .get_array_memory_size()
            .saturating_add(manifest.deep_size_of())
            .saturating_add(location.path.as_ref().len())
            .saturating_add(location.e_tag.as_ref().map_or(0, String::capacity))
            .saturating_add(std::mem::size_of::<Self>());
        if bytes > PUBLISHED_ROWS_CACHE_BYTES
            || guard_stamp(dataset).is_err()
            || manifest
                .schema
                .fields_pre_order()
                .any(|field| field.dictionary.is_some())
        {
            return None;
        }
        let acknowledged = crate::instrumentation::retain_control_dataset(
            dataset,
            PUBLISHED_ROWS_CACHE_BYTES - bytes,
        )
        .await;
        Some(Self {
            manifest: manifest.clone(),
            location: location.clone(),
            batch,
            acknowledged,
        })
    }

    fn matches(&self, dataset: &Dataset) -> bool {
        manifest_image_matches(&self.manifest, &self.location, dataset)
    }
}

pub(crate) fn manifest_image_matches(
    manifest: &Manifest,
    location: &ManifestLocation,
    dataset: &Dataset,
) -> bool {
    let other = dataset.manifest_location();
    location.path == other.path
        && location.version == other.version
        && location.naming_scheme == other.naming_scheme
        && !matches!((&location.e_tag, &other.e_tag), (Some(a), Some(b)) if a != b)
        && !matches!((location.size, other.size), (Some(a), Some(b)) if a != b)
        && manifest == dataset.manifest()
        // Lance Schema equality compares fields but omits schema metadata.
        && manifest.schema.metadata == dataset.schema().metadata
}

/// Everything one CAS attempt needs, from one `__manifest` scan: the open
/// dataset, its rows, the main a branch was resolved through, whose rows
/// hold its identifier (`None` on main and under the acknowledged image), and
/// the number the head stands at (the dataset's version on the chain, the
/// position under a commit point).
pub(crate) struct LoadedPublishState {
    pub(crate) dataset: Dataset,
    pub(crate) rows: ManifestRows,
    pub(crate) main: Option<Dataset>,
    pub(crate) number: u64,
}

type TableRows = BTreeMap<TableIdentity, TableRow>;

/// The rows one CAS attempt read and its overwrite replaces.
pub(crate) struct HeldRows<'a> {
    pub(crate) tables: &'a [TableRow],
    pub(crate) head: &'a GraphLineageRow,
    pub(crate) buffer: &'a CommitBuffer,
}

/// The version the process holds on a publisher's branch, across one publish.
/// Dropped before the publish settles it, the version is withdrawn: an error,
/// or a future dropped after its request landed, may have moved the head.
struct HeldVersion<'a> {
    publisher: &'a GraphNamespacePublisher,
    native: Option<String>,
    claim_order: Option<u64>,
}

impl HeldVersion<'_> {
    /// Revalidate the holder after loading the live branch. A write can find
    /// the logical name on a new native tree, leaving the old tree's cached
    /// version unusable even if the new tree has no claim of its own.
    fn loaded(&mut self, native: Option<&str>, epoch: u64) -> Option<u64> {
        let claim = self.publisher.captured_claim_order(native, Some(epoch));
        if self.native.as_deref() != native {
            self.withdraw();
            self.native = native.map(str::to_owned);
        } else if self.claim_order != claim {
            // These rows may predate the current claim. The fencing check
            // decides whether the holder was displaced before this load.
            self.keep();
        }
        claim
    }

    fn withdraw(&mut self) {
        if let Some(order) = self.claim_order.take() {
            let key = self
                .publisher
                .holder_key
                .get()
                .expect("captured claim has a key");
            self.publisher.holders.withdraw_claim_version(key, order);
        }
    }

    fn keep(&mut self) {
        self.claim_order = None;
    }
}

impl Drop for HeldVersion<'_> {
    fn drop(&mut self) {
        self.withdraw();
    }
}

decide_seam! {
    /// The publisher's `load_publish_state` read, inside the CAS retry loop.
    /// Contention here proves the outer retry re-runs the load.
    pub static PUBLISH_LOAD_STATE = ("publish.load_state", AnyWrite, [Contention]);
}

decide_seam! {
    /// Before the `__manifest` overwrite is issued: nothing has landed, and
    /// the failure carries no conflict details, so the publish loop's ambiguity
    /// arm must prove the attempted version absent instead of reporting doubt.
    pub static PUBLISH_PRE_MERGE = ("publish.pre_merge", AnyWrite, [Fail]);
}

decide_seam! {
    /// After the `__manifest` overwrite committed durably and before the
    /// publisher acknowledges it: the graph is already published and visible,
    /// only the caller's acknowledgement is at risk (the lost-ack window). A
    /// failure here models a dropped acknowledgement of a durable commit; the
    /// publisher's ambiguity read-back must recognize it as success (ADR 0067).
    pub static PUBLISH_POST_MERGE_PRE_ACK = ("publish.post_merge_pre_ack", AnyWrite, [Fail]);
}

decide_seam! {
    /// Readback may be unavailable after a lost acknowledgement. This cannot
    /// turn an indeterminate commit into permission to replay the mutation.
    pub static PUBLISH_READ_BACK = ("publish.read_back", AnyWrite, [Fail]);
}

decide_seam! {
    /// After the candidate `__manifest` version of a write `as commit` is
    /// committed detached and before its proposal tag names it: the branch is
    /// unchanged and nothing addresses the version, so a failure here leaves
    /// reclaimable garbage and no unpublished commit.
    pub static PROPOSE_POST_CANDIDATE_PRE_TAG = ("propose.post_candidate_pre_tag", AnyWrite, [Fail]);
}

decide_seam! {
    /// After the proposal tag of a write `as commit` names its candidate
    /// version and before the target authority is probed: the unpublished
    /// commit is addressable. A failure here releases the tag, but remains
    /// in doubt: deletion cannot fence an earlier tag create that a remote
    /// client retried. A plain error would release a merge's input holds
    /// while the proposal could become publishable again.
    pub static PROPOSE_POST_TAG_PRE_PROBE = ("propose.post_tag_pre_probe", AnyWrite, [Fail]);
}

/// The chain's storage of one branch: where its `__manifest` is opened and
/// its next version written, with the acknowledged image both share. It is
/// the chain's commit point (`chain_commit.rs`) and a second one's anchor.
pub(crate) struct ChainCommit {
    root_uri: String,
    branch: Option<String>,
    control_session: Arc<lance::session::Session>,
    published_rows: Mutex<Option<PublishedRows>>,
}

impl ChainCommit {
    pub(crate) fn new(
        root_uri: &str,
        branch: Option<&str>,
        control_session: Arc<lance::session::Session>,
    ) -> Self {
        Self {
            root_uri: root_uri.trim_end_matches('/').to_string(),
            branch: branch
                .filter(|branch| *branch != "main")
                .map(ToOwned::to_owned),
            control_session,
            published_rows: Mutex::new(None),
        }
    }

    /// This storage with the acknowledged image moved out of it and into the
    /// one returned.
    fn moved(&self) -> Self {
        let image = self
            .published_rows
            .lock()
            .expect("published rows cache lock poisoned")
            .take();
        Self {
            root_uri: self.root_uri.clone(),
            branch: self.branch.clone(),
            control_session: Arc::clone(&self.control_session),
            published_rows: Mutex::new(image),
        }
    }

    /// The bound branch at its latest version and the main it was resolved
    /// through: the acknowledged image when this storage holds one on
    /// main, else one open.
    async fn dataset(&self) -> Result<(Dataset, Option<Dataset>)> {
        if self.branch.is_none() {
            let held = self
                .published_rows
                .lock()
                .expect("published rows cache lock poisoned")
                .as_ref()
                .and_then(|rows| rows.acknowledged.clone());
            if let Some(held) = held
                && let Some(current) = crate::instrumentation::current_control_dataset(
                    &held,
                    crate::instrumentation::manifest_wrapper(),
                )
                .await?
            {
                return Ok((current, None));
            }
        }
        crate::layout::open_manifest_dataset_through_main(
            &self.root_uri,
            self.branch.as_deref(),
            &self.control_session,
        )
        .await
    }

    /// The chain's open of the bound branch: its latest `__manifest` version,
    /// the stamp guarded, the rows from the acknowledged image or one read.
    pub(crate) async fn open_publish_state(&self) -> Result<LoadedPublishState> {
        let (dataset, main) = self.dataset().await?;
        guard_stamp(&dataset)?;
        let rows = match self.cached_rows(&dataset) {
            Some(batch) => {
                let mut rows = super::state::rows_of_batch(&batch)?;
                rows.branch_rows = Arc::new(crate::BranchRows::decode(dataset.manifest())?);
                rows
            }
            None => {
                let (rows, batch) = super::state::read_manifest_rows_and_batch(&dataset).await?;
                self.remember(&dataset, batch).await;
                rows
            }
        };
        Ok(LoadedPublishState {
            number: dataset.version().version,
            dataset,
            rows,
            main,
        })
    }

    /// Hold `batch`, the hot fragment's rows read from `dataset`, as the
    /// acknowledged image, so the next load of this image serves from it: one
    /// hot-fragment read per foreign version (ADR "Branch existence in the catalog" §Readers).
    pub(crate) async fn remember(&self, dataset: &Dataset, batch: RecordBatch) {
        let cached = PublishedRows::new(dataset, batch).await;
        if cached.is_some() {
            *self
                .published_rows
                .lock()
                .expect("published rows cache lock poisoned") = cached;
        }
    }

    pub(crate) fn cached_rows(&self, dataset: &Dataset) -> Option<RecordBatch> {
        self.published_rows
            .lock()
            .expect("published rows cache lock poisoned")
            .as_ref()
            .filter(|rows| rows.matches(dataset))
            .map(|rows| rows.batch.clone())
    }

    pub(crate) async fn rekey_image(&self, dataset: &Dataset) {
        let batch = self
            .published_rows
            .lock()
            .expect("published rows cache lock poisoned")
            .as_ref()
            .filter(|rows| {
                !rows.matches(dataset)
                    && crate::ManifestCoordinator::same_rows_image(
                        &rows.manifest,
                        dataset.manifest(),
                    )
            })
            .map(|rows| rows.batch.clone());
        if let Some(batch) = batch {
            self.remember(dataset, batch).await;
        }
    }
}

impl GraphNamespacePublisher {
    #[cfg(any(test, feature = "test-util"))]
    pub fn new(root_uri: &str, branch: Option<&str>) -> Self {
        Self::new_with_session(root_uri, branch, crate::lance_access::control_session())
    }

    pub(crate) fn new_with_session(
        root_uri: &str,
        branch: Option<&str>,
        control_session: Arc<lance::session::Session>,
    ) -> Self {
        let chain = Arc::new(ChainCommit::new(
            root_uri,
            branch,
            Arc::clone(&control_session),
        ));
        Self {
            root_uri: chain.root_uri.clone(),
            branch: chain.branch.clone(),
            control_session,
            commit: Arc::clone(&chain) as Arc<dyn CommitPoint>,
            chain,
            holders: WriterEpochHolders::of_process(),
            holder_key: OnceLock::new(),
            admission: None,
            captured_native: None,
        }
    }

    /// This writer with `commit` as its commit point: the select place hands
    /// it the implementation the process's format selected.
    #[cfg(any(test, feature = "dst"))]
    pub(crate) fn with_commit_point(mut self, commit: Arc<dyn CommitPoint>) -> Self {
        self.commit = commit;
        self
    }

    /// The chain's storage of the bound branch, which a second commit point
    /// writes its `__manifest` versions through.
    #[cfg(any(test, feature = "dst"))]
    pub(crate) fn chain(&self) -> Arc<ChainCommit> {
        Arc::clone(&self.chain)
    }

    /// A publisher whose process is `holders`: a registry of its own stands
    /// for a second process on the root.
    #[cfg(test)]
    pub(crate) fn new_holding(
        root_uri: &str,
        branch: Option<&str>,
        holders: Arc<WriterEpochHolders>,
    ) -> Self {
        Self {
            holders,
            ..Self::new(root_uri, branch)
        }
    }

    /// A publisher of main on this root with this publisher's holders.
    fn main_sibling(&self, control_session: Arc<lance::session::Session>) -> Self {
        let main = Self::new_with_session(&self.root_uri, None, control_session);
        let commit = self.commit.for_main(Arc::clone(&main.chain));
        Self {
            holders: Arc::clone(&self.holders),
            admission: self.admission,
            commit,
            ..main
        }
    }

    async fn load_publish_state(&self) -> Result<LoadedPublishState> {
        contention(&PUBLISH_LOAD_STATE)?;
        self.commit.load().await
    }

    /// ADR "Branch existence in the catalog" §Readers: an ordinary publication
    /// on a chain whose loaded head carries a tombstone is refused
    /// `branch_deleted`; a tombstone intent settles on it instead.
    fn refuse_tombstoned_chain(&self, branch_rows: &crate::BranchRows) -> Result<()> {
        match (&self.branch, branch_rows.tombstone()) {
            (Some(branch), Some(_)) => Err(OmniError::BranchDeleted {
                branch: branch.clone(),
            }),
            _ => Ok(()),
        }
    }

    /// A publish's writer epoch check on the bound branch with no
    /// publication: `writer_fenced` when another process claimed it (ADR
    /// "Branch existence in the catalog" §Delete).
    async fn refuse_if_fenced_inner(&self) -> Result<()> {
        let before_load = self.captured_claim_order(self.captured_native.as_deref(), None);
        let LoadedPublishState { dataset, rows, .. } = self.load_publish_state().await?;
        let native = dataset.manifest().branch.clone();
        self.assert_writer_epoch(
            rows.writer_epoch.as_ref(),
            native.as_deref(),
            EpochAssertion::Publish,
            before_load,
        )?;
        Ok(())
    }

    /// This publisher's branch in the holder registry, resolved once.
    fn holder_key(&self) -> Result<&HolderKey> {
        if let Some(key) = self.holder_key.get() {
            return Ok(key);
        }
        let key = HolderKey::resolve(&self.root_uri, self.branch.as_deref())?;
        Ok(self.holder_key.get_or_init(|| key))
    }

    fn captured_claim_order(&self, native: Option<&str>, epoch: Option<u64>) -> Option<u64> {
        if self.holders.holds_nothing() {
            return None;
        }
        self.holders
            .claim_order_for(self.holder_key().ok()?, native, self.admission, epoch)
    }

    /// The registry key of `branch` on this publisher's root, which may not
    /// be its own branch; `None` while this process holds no branch at all.
    fn held_key_of(&self, branch: &str) -> Option<HolderKey> {
        if self.holders.holds_nothing() {
            return None;
        }
        HolderKey::resolve(&self.root_uri, Some(branch)).ok()
    }

    /// The writer epoch check of one attempt whose load read `current` on the
    /// chain `native` names; a refusal clears what the process held there, and
    /// a process holding nothing, or an assertion checking nothing, reads none.
    fn assert_writer_epoch(
        &self,
        row: Option<&WriterEpochRow>,
        native: Option<&str>,
        assertion: EpochAssertion,
        before_load: Option<u64>,
    ) -> Result<EpochVerdict> {
        let row = row.filter(|row| row.native.as_deref() == native);
        let current = row.map_or(0, |row| row.epoch);
        let recorded_admission = row.and_then(|row| row.admission);
        let held = match self.holders.holds_nothing() || assertion == EpochAssertion::None {
            true => None,
            false => self
                .holders
                .held(self.holder_key()?, native, self.admission),
        };
        // A managed claim can only advance a generation. A raw, unadmitted
        // publisher cannot claim a chain that a cluster admission owns.
        if let Some(current_admission) = recorded_admission
            && assertion != EpochAssertion::None
            && self.admission < Some(current_admission)
        {
            if let (Some(key), Some(held)) = (self.holder_key.get(), held) {
                self.holders
                    .release(key, native, self.admission, Some(held));
            }
            let branch = self.branch.as_deref().unwrap_or("main");
            let read = match assertion {
                EpochAssertion::Claim { read } => Some(read),
                _ => None,
            };
            return Err(OmniError::manifest_writer_admission_superseded(
                branch,
                held,
                read,
                current,
                self.admission,
                current_admission,
            ));
        }
        check_writer_epoch(
            held.filter(|_| self.admission == recorded_admission),
            current,
            assertion,
        )
        .map_err(|fenced| {
            if let Some(key) = self.holder_key.get() {
                self.holders
                    .release_fenced(key, native, self.admission, fenced, before_load);
            }
            OmniError::manifest_writer_fenced(
                self.branch.as_deref().unwrap_or("main"),
                fenced.held,
                fenced.read,
                fenced.current,
            )
        })
    }

    /// The `table` rows after `changes`, and whether `changes` wrote any row.
    /// Registrations and renames apply first, so an update or a drop in the
    /// same batch resolves through the binding the batch leaves.
    fn apply_changes(
        changes: &[ManifestChange],
        tables: &TableRows,
        new_manifest_version: u64,
    ) -> Result<(TableRows, bool)> {
        let mut claimed_identities = HashSet::<TableIdentity>::new();
        let mut binding_changes = HashSet::<TableIdentity>::new();
        let mut tables = tables.clone();
        let mut wrote = false;

        for change in changes {
            match change {
                ManifestChange::RegisterTable(registration) => {
                    registration.identity.validate()?;
                    let canonical_path = super::table_path_for_identity(
                        &registration.table_key,
                        registration.identity,
                    )?;
                    if canonical_path != registration.table_path {
                        return Err(OmniError::storage_namespace(
                            NamespaceError::ConcurrentModification {
                                message: format!(
                                    "table {} identity {} must use canonical path {}, got {}",
                                    registration.table_key,
                                    registration.identity,
                                    canonical_path,
                                    registration.table_path,
                                ),
                            },
                        ));
                    }
                    if let Some(existing) = tables.get(&registration.identity) {
                        let existing = &existing.registration;
                        if existing == registration {
                            continue;
                        }
                        return Err(OmniError::storage_namespace(
                            NamespaceError::ConcurrentModification {
                                message: format!(
                                    "table identity {} is already registered as {} at {}",
                                    registration.identity, existing.table_key, existing.table_path,
                                ),
                            },
                        ));
                    }
                    if !binding_changes.insert(registration.identity) {
                        return Err(OmniError::manifest(format!(
                            "manifest batch changes table binding {} more than once",
                            registration.identity
                        )));
                    }
                    tables.insert(
                        registration.identity,
                        TableRow {
                            registration: registration.clone(),
                            state: TableState::Registered,
                        },
                    );
                    wrote = true;
                }
                ManifestChange::RenameTable(TableRename {
                    identity,
                    expected_table_key,
                    table_key,
                    table_path,
                }) => {
                    identity.validate()?;
                    if !binding_changes.insert(*identity) {
                        return Err(OmniError::manifest(format!(
                            "manifest batch changes table binding {identity} more than once"
                        )));
                    }
                    let existing = tables.get_mut(identity).ok_or_else(|| {
                        OmniError::storage_namespace(NamespaceError::TableNotFound {
                            message: format!("table identity {identity} not found"),
                        })
                    })?;
                    if !matches!(existing.state, TableState::Pinned(_)) {
                        return Err(OmniError::storage_namespace(
                            NamespaceError::TableNotFound {
                                message: format!(
                                    "live table identity {identity} not found for rename"
                                ),
                            },
                        ));
                    }
                    let registration = &mut existing.registration;
                    if registration.table_key != *expected_table_key
                        || registration.table_path != *table_path
                    {
                        return Err(OmniError::manifest_read_set_changed(
                            format!("dataset_binding:{identity}"),
                            Some(format!("{expected_table_key}@{table_path}")),
                            Some(format!(
                                "{}@{}",
                                registration.table_key, registration.table_path
                            )),
                        ));
                    }
                    let canonical_path = super::table_path_for_identity(table_key, *identity)?;
                    if canonical_path != *table_path {
                        return Err(OmniError::manifest(format!(
                            "rename of table identity {identity} must preserve physical path \
                             {table_path}; alias '{table_key}' implies {canonical_path}"
                        )));
                    }
                    if table_key == expected_table_key {
                        continue;
                    }
                    registration.table_key = table_key.clone();
                    wrote = true;
                }
                ManifestChange::Update(_)
                | ManifestChange::Tombstone(_)
                | ManifestChange::SchemaContract(_) => {}
            }
        }

        for change in changes {
            match change {
                ManifestChange::RegisterTable(_)
                | ManifestChange::RenameTable(_)
                | ManifestChange::SchemaContract(_) => {}
                ManifestChange::Update(update) => {
                    update.identity.validate()?;
                    let request = update.to_create_table_version_request();
                    let (table_key, table_version, row_count, table_branch, metadata) =
                        parse_namespace_version_request(&request).map_err(OmniError::storage)?;
                    let table = Self::claim(
                        &mut tables,
                        &mut claimed_identities,
                        update.identity,
                        &table_key,
                    )?;
                    if matches!(table.state, TableState::Dropped { .. }) {
                        return Err(OmniError::manifest(format!(
                            "table identity {} ({}) is tombstoned; a dropped table is never \
                             re-registered (re-adding a type mints a new incarnation)",
                            update.identity, table_key
                        )));
                    }
                    table.state = TableState::Pinned(TablePin {
                        table_version,
                        table_branch,
                        row_count,
                        metadata,
                        manifest_version: new_manifest_version,
                    });
                    wrote = true;
                }
                ManifestChange::Tombstone(TableTombstone {
                    identity,
                    table_key,
                    tombstone_version,
                }) => {
                    identity.validate()?;
                    let table =
                        Self::claim(&mut tables, &mut claimed_identities, *identity, table_key)?;
                    if matches!(table.state, TableState::Dropped { .. }) {
                        return Err(OmniError::manifest(format!(
                            "table identity {identity} ({table_key}) is already tombstoned"
                        )));
                    }
                    table.state = TableState::Dropped {
                        dropped_at: new_manifest_version,
                        sealed_version: *tombstone_version,
                    };
                    wrote = true;
                }
            }
        }

        Ok((tables, wrote))
    }

    /// The row of `identity` for the one update or drop a publish may carry
    /// for it, bound to the alias the change names.
    fn claim<'a>(
        tables: &'a mut TableRows,
        claimed_identities: &mut HashSet<TableIdentity>,
        identity: TableIdentity,
        table_key: &str,
    ) -> Result<&'a mut TableRow> {
        let table = tables.get_mut(&identity).ok_or_else(|| {
            OmniError::storage_namespace(NamespaceError::TableNotFound {
                message: format!("table identity {identity} not found"),
            })
        })?;
        if table.registration.table_key != table_key {
            return Err(OmniError::storage_namespace(
                NamespaceError::ConcurrentModification {
                    message: format!(
                        "table identity {identity} is bound to {}, not {table_key}",
                        table.registration.table_key
                    ),
                },
            ));
        }
        if !claimed_identities.insert(identity) {
            return Err(OmniError::manifest(format!(
                "table identity {identity} ({table_key}) is claimed twice in one publish request"
            )));
        }
        Ok(table)
    }

    /// The commit `intent` records on top of `parent`, the head this attempt
    /// read, at the `__manifest` version this attempt writes.
    fn next_head(
        intent: &LineageIntent,
        parent: &GraphLineageRow,
        buffer: &CommitBuffer,
        tables: &TableRows,
        native_branch: Option<String>,
        new_manifest_version: u64,
    ) -> Result<GraphLineageRow> {
        let generation = intent
            .merged_parent
            .as_ref()
            .map_or(parent.generation, |merged| {
                merged.head.commit.generation.max(parent.generation)
            })
            .checked_add(1)
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "generation of graph commit {} overflows",
                    intent.graph_commit_id
                ))
            })?;
        Ok(GraphLineageRow {
            graph_commit_id: Self::attempt_commit_id(
                intent,
                parent,
                buffer,
                tables,
                native_branch.as_deref(),
            )?,
            schema_contract: parent.schema_contract.clone(),
            schema_content_hash: parent.schema_content_hash.clone(),
            graph_branch: intent.branch.clone(),
            native_branch,
            graph_manifest_version: new_manifest_version,
            generation,
            parent_commit_id: Some(parent.graph_commit_id.clone()),
            merged_parent_commit_id: intent
                .merged_parent
                .as_ref()
                .map(|merged| merged.head.commit.graph_commit_id.clone()),
            actor_id: intent.actor_id.clone(),
            created_at: intent.created_at,
        })
    }

    /// The block id of this attempt's commit. Slot 0 is the release decision: the
    /// commit that reaches the byte budget or the slot ceiling opens a new block, and
    /// the publish after it reads that off the id and archives the buffered block whole.
    fn attempt_commit_id(
        intent: &LineageIntent,
        parent: &GraphLineageRow,
        buffer: &CommitBuffer,
        tables: &TableRows,
        native_branch: Option<&str>,
    ) -> Result<String> {
        if intent.graph_commit_id == "hb1" || intent.graph_commit_id.starts_with("hb1.") {
            return Err(OmniError::manifest_internal(
                "a publication intent must contain a nonce, not a history block commit id",
            ));
        }
        let Some(nonce) = canonical_ulid(&intent.graph_commit_id) else {
            return Ok(intent.graph_commit_id.clone());
        };
        let slot = if buffer.is_full_under(parent, tables.values(), intent.history_release_bytes)? {
            1
        } else if buffer.closes_with_under(parent, tables.values(), intent.history_release_bytes) {
            0
        } else {
            buffer.commits().len() + 1
        };
        let slot = u16::try_from(slot)
            .ok()
            .filter(|slot| *slot < HISTORY_BLOCK_SLOTS)
            .ok_or_else(|| OmniError::manifest_internal("history block slot overflow"))?;
        let block = parse_history_block_id(&parent.graph_commit_id)?
            .filter(|id| parent.native_branch.as_deref() == native_branch && id.slot + 1 == slot)
            .map_or(nonce, |id| id.block);
        Ok(HistoryBlockId::new(block, slot, nonce)?.to_string())
    }

    /// What the publish of version `replaced_at` read for each identity whose
    /// row it writes changed: the row of `read`, or its absence.
    fn replaced_tables(read: &TableRows, next: &TableRows, replaced_at: u64) -> Vec<ReplacedTable> {
        next.iter()
            .filter_map(|(identity, table)| {
                let before = match read.get(identity) {
                    None => ReplacedRow::Unregistered(table.registration.clone()),
                    Some(before) if before != table => ReplacedRow::Table(Box::new(before.clone())),
                    Some(_) => return None,
                };
                Some(ReplacedTable {
                    replaced_at,
                    before,
                })
            })
            .collect()
    }

    /// The records this publish appends to `__history`, oldest first: the full buffer,
    /// then the merged records after the merge base and the last one a held merge
    /// commit names, less the commits `read`, the branch `native_branch`, wrote or holds.
    fn records_to_append<'a>(
        read: &HeldRows<'a>,
        native_branch: Option<&str>,
        intent: &'a LineageIntent,
    ) -> Result<(Vec<HeldRecord<'a>>, history::ClosedBlocks)> {
        let mut closed = history::ClosedBlocks::default();
        let released: Vec<HeldRecord<'a>> =
            if read
                .buffer
                .is_full_under(read.head, read.tables, intent.history_release_bytes)?
            {
                let held = read.buffer.commits().iter().chain([read.head]);
                history::closed_blocks(held, &mut closed)?;
                let (buffer, current) = (read.buffer, read.tables);
                let held = |commit| HeldRecord {
                    commit,
                    buffer,
                    current,
                };
                buffer.commits().iter().map(held).collect()
            } else {
                Vec::new()
            };
        let Some(merged) = &intent.merged_parent else {
            return Ok((released, closed));
        };
        history::closed_blocks(merged.commits(), &mut closed)?;
        let kept_by_target = |commit: &GraphLineageRow| {
            commit.native_branch.as_deref() == native_branch
                || commit.graph_commit_id == read.head.graph_commit_id
                || read.buffer.get(&commit.graph_commit_id).is_some()
        };
        let merged_by_held_commits: HashSet<&str> = read
            .buffer
            .commits()
            .iter()
            .chain([read.head])
            .filter_map(|held| held.merged_parent_commit_id.as_deref())
            .collect();
        let source_run: Vec<HeldRecord<'a>> = merged.held().collect();
        let archived_through = source_run.iter().rposition(|source| {
            let id = source.commit.graph_commit_id.as_str();
            merged_by_held_commits.contains(id) || merged.merge_base.as_deref() == Some(id)
        });
        let merged = source_run
            .into_iter()
            .skip(archived_through.map_or(0, |at| at + 1))
            .filter(|merged| !kept_by_target(merged.commit));
        Ok((released.into_iter().chain(merged).collect(), closed))
    }

    /// The registry rows of the runs `records` release. A run whose commits
    /// are not the chain their ids claim gets no row: the merge-base walk
    /// reads its block instead, and the publish goes on.
    fn released_registry(records: &[HeldRecord<'_>]) -> crate::state::LineageRegistry {
        match crate::state::LineageRegistry::of_released(records.iter().map(|held| held.commit)) {
            Ok(registry) => registry,
            Err(error) => {
                tracing::warn!(
                    %error,
                    "released commits are not the chain their ids claim; the merge-base walk \
                     reads their blocks"
                );
                crate::state::LineageRegistry::default()
            }
        }
    }

    /// The records [`Self::records_to_append`] chooses, for a test of what choosing them builds.
    #[cfg(test)]
    pub(crate) fn chosen_records_to_append<'a>(
        read: &HeldRows<'a>,
        native_branch: Option<&str>,
        intent: &'a LineageIntent,
    ) -> Result<Vec<HeldRecord<'a>>> {
        Ok(Self::records_to_append(read, native_branch, intent)?.0)
    }

    /// Check each expectation against the table's row: the version first
    /// (`PublishedDatasetVersionMismatch`, `actual = 0` when the table is
    /// absent), then an `Exact` pin's ref (`ReadSetChanged`).
    fn check_expected_table_versions(
        tables: &TableRows,
        expected: &ExpectedTableVersions,
    ) -> Result<()> {
        let mut __dst_ex: Vec<_> = expected.iter().collect();
        __dst_ex.sort_by(|a, b| a.0.cmp(b.0));
        for (identity, expectation) in __dst_ex {
            identity.validate()?;
            let table = tables.get(identity);
            if let Some(TableRow { registration, .. }) = table
                && registration.table_key != expectation.table_key
            {
                return Err(OmniError::manifest_read_set_changed(
                    format!("dataset_binding:{identity}"),
                    Some(expectation.table_key.clone()),
                    Some(registration.table_key.clone()),
                ));
            }
            let (actual, pinned_ref) = match table.map(|table| &table.state) {
                Some(TableState::Pinned(pin)) => (pin.table_version, Some(&pin.table_branch)),
                Some(TableState::Dropped { sealed_version, .. }) => (*sealed_version, None),
                Some(TableState::Registered) | None => (0, None),
            };
            if actual != expectation.table_version {
                return Err(OmniError::published_dataset_version_mismatch(
                    expectation.table_key.clone(),
                    expectation.table_version,
                    actual,
                ));
            }
            if let NativeRefPin::Exact(pinned) = &expectation.native_ref
                && let Some(winner_ref) = pinned_ref
                && winner_ref != pinned
            {
                return Err(OmniError::manifest_read_set_changed(
                    format!("native_ref:{}", expectation.table_key),
                    Some(format!("{pinned:?}")),
                    Some(format!("{winner_ref:?}")),
                ));
            }
        }
        Ok(())
    }

    /// Check authority against this attempt's own scan (graph head, at the
    /// number `current`) and the branch's lifetime on main, so a CAS loser
    /// cannot re-parent on its next attempt.
    fn check_publish_precondition(
        &self,
        dataset: &Dataset,
        main: Option<&Dataset>,
        head: &GraphLineageRow,
        precondition: &PublishPrecondition,
        current: u64,
    ) -> Result<()> {
        let (branch, branch_identifier, expected) = match precondition {
            PublishPrecondition::Any => return Ok(()),
            PublishPrecondition::ExactGraphHead(expected)
            | PublishPrecondition::ExactCandidate {
                authority: expected,
                ..
            } => (
                &expected.branch,
                &expected.branch_identifier,
                Some(expected),
            ),
            PublishPrecondition::ExactGraphVersion { authority, version } => {
                if current != *version {
                    return Err(OmniError::manifest_read_set_changed(
                        "prepared_schema_manifest_version",
                        Some(version.to_string()),
                        Some(current.to_string()),
                    ));
                }
                (
                    &authority.branch,
                    &authority.branch_identifier,
                    Some(authority),
                )
            }
            PublishPrecondition::ExactBranchIdentity {
                branch,
                branch_identifier,
            } => (branch, branch_identifier, None),
        };

        let expected_branch = branch.as_deref().filter(|branch| *branch != "main");
        if expected_branch != self.branch.as_deref() {
            return Err(OmniError::manifest_internal(format!(
                "publish graph-head precondition targets branch '{}' but publisher is bound to '{}'",
                expected_branch.unwrap_or("main"),
                self.branch.as_deref().unwrap_or("main"),
            )));
        }

        let branch_identity_member =
            format!("branch_identifier:{}", expected_branch.unwrap_or("main"));
        let expected_branch_identifier = serde_json::to_string(branch_identifier).map_err(|e| {
            OmniError::manifest_internal(format!(
                "failed to encode expected Lance branch identifier: {e}"
            ))
        })?;
        let observed_identifier = match (dataset.manifest().branch.as_deref(), main) {
            (Some(native), Some(main)) => {
                crate::BranchRows::decode(main.manifest()).and_then(|rows| {
                    rows.branch(native)
                        .map(|row| row.identifier.clone())
                        .ok_or_else(|| OmniError::BranchNotFound {
                            branch: crate::branch_names::logical_branch_name(native).to_string(),
                        })
                })
            }
            (Some(_), None) => Err(OmniError::manifest_internal(
                "named publisher has no main manifest",
            )),
            (None, _) => Ok(lance::dataset::refs::BranchIdentifier::main()),
        };
        let actual_branch_identifier = match observed_identifier {
            Ok(identifier) => identifier,
            Err(OmniError::BranchNotFound { .. }) => {
                return Err(OmniError::manifest_read_set_changed(
                    branch_identity_member,
                    Some(expected_branch_identifier),
                    None,
                ));
            }
            Err(err) => return Err(err),
        };
        if actual_branch_identifier != *branch_identifier {
            let actual = serde_json::to_string(&actual_branch_identifier).map_err(|e| {
                OmniError::manifest_internal(format!(
                    "failed to encode current Lance branch identifier: {e}"
                ))
            })?;
            return Err(OmniError::manifest_read_set_changed(
                branch_identity_member,
                Some(expected_branch_identifier),
                Some(actual),
            ));
        }

        let Some(expected) = expected else {
            return Ok(());
        };
        let actual = exact_head(head, dataset.manifest().branch.as_deref())
            .map(|head| head.graph_commit_id.clone());
        if actual != expected.head_commit_id {
            return Err(OmniError::manifest_read_set_changed(
                expected.read_set_member(),
                expected.head_commit_id.clone(),
                actual,
            ));
        }
        Ok(())
    }
}

impl ChainCommit {
    pub(crate) async fn merge_rows(
        &self,
        dataset: Dataset,
        rows: &ManifestRows,
        cold: Option<&crate::state::LineageRegistry>,
        metadata: &[(String, String)],
    ) -> std::result::Result<Dataset, PublishAttemptFailure> {
        self.merge_through(commit::overwrite_with_metadata(
            dataset, rows, cold, metadata,
        ))
        .await
    }

    /// The config-only sibling of `merge_rows`: `entries` over `rows`, which
    /// the new version keeps.
    async fn merge_config(
        &self,
        dataset: Dataset,
        rows: &ManifestRows,
        entries: HashMap<String, String>,
        properties: Option<Arc<HashMap<String, String>>>,
    ) -> std::result::Result<Dataset, PublishAttemptFailure> {
        self.merge_through(commit::overwrite_config(dataset, rows, entries, properties))
            .await
    }

    /// Run `commit`, the one `__manifest` version CAS of an attempt, between
    /// the two seams of the lost-acknowledgement window, and cache what it
    /// landed.
    async fn merge_through(
        &self,
        commit: impl std::future::Future<Output = Result<(Dataset, RecordBatch)>>,
    ) -> std::result::Result<Dataset, PublishAttemptFailure> {
        fail(&PUBLISH_PRE_MERGE).map_err(PublishAttemptFailure::BeforeAck)?;
        let (new_dataset, batch) = commit.await.map_err(PublishAttemptFailure::BeforeAck)?;
        // The commit is durable and the graph is published; a failure here
        // models the acknowledgement being lost after that (ADR 0067), so
        // the publish loop's ambiguity arm reads the manifest back rather
        // than reporting failure.
        fail(&PUBLISH_POST_MERGE_PRE_ACK).map_err(PublishAttemptFailure::AfterAck)?;
        let cached = PublishedRows::new(&new_dataset, batch).await;
        *self
            .published_rows
            .lock()
            .expect("published rows cache lock poisoned") = cached;
        Ok(new_dataset)
    }

    /// The chain's commit of `publication` with `metadata` on the version's
    /// schema: the landed version, or `None` when another writer took it and
    /// the loop has an attempt left. A put with no answer is read back.
    pub(crate) async fn write_version(
        &self,
        publication: &Publication<'_>,
        metadata: &[(String, String)],
    ) -> Result<Option<Dataset>> {
        let &Publication {
            dataset,
            next,
            cold,
            retry_left,
            has_lineage,
            ..
        } = publication;
        let failure = match self.merge_rows(dataset.clone(), next, cold, metadata).await {
            Ok(landed) => return Ok(Some(landed)),
            Err(failure) => failure,
        };
        let after_ack = matches!(failure, PublishAttemptFailure::AfterAck(_));
        let err = match failure {
            PublishAttemptFailure::BeforeAck(err) => {
                if retry_left && is_retryable_publish_conflict(&err) {
                    return Ok(None);
                }
                if err.completion_evidence().is_some() || !err.outcome_opaque() {
                    return Err(err);
                }
                err
            }
            PublishAttemptFailure::AfterAck(err) => err,
        };
        if !has_lineage {
            return Err(err.with_completion_evidence(CompletionEvidence::Uncertain));
        }
        if let Err(readback_err) = fail(&PUBLISH_READ_BACK) {
            return Err(publish_outcome_in_doubt(
                &err,
                &next.head.graph_commit_id,
                readback_err,
            ));
        }
        let attempted_version = dataset.version().version + 1;
        let attempted = match crate::branch_base::checkout(dataset, attempted_version).await {
            Ok(attempted) => attempted,
            Err(readback_err) => {
                return Err(publish_outcome_in_doubt(
                    &err,
                    &next.head.graph_commit_id,
                    readback_err,
                ));
            }
        };
        let rows = match read_manifest_rows(&attempted).await {
            Ok(rows) => rows,
            Err(scan_err) => {
                return Err(publish_outcome_in_doubt(
                    &err,
                    &next.head.graph_commit_id,
                    scan_err,
                ));
            }
        };
        let landed = rows.head == next.head;
        if !landed && rows.head.graph_commit_id == next.head.graph_commit_id {
            return Err(publish_outcome_in_doubt(
                &err,
                &next.head.graph_commit_id,
                "attempted commit identity has inconsistent lineage",
            ));
        }
        match settle_unanswered(landed, after_ack) {
            UnansweredPublication::Landed => Ok(Some(attempted)),
            UnansweredPublication::InDoubt => Err(publish_outcome_in_doubt(
                &err,
                &next.head.graph_commit_id,
                "the acknowledged version holds another commit",
            )),
            UnansweredPublication::Lost => Err(err),
        }
    }

    /// A second catalog implementation's checkpoint: `rows`, which its log
    /// already holds, as `dataset`'s next version with `metadata`. A copy and
    /// no commit, so it crosses no publish seam and has no read-back.
    #[cfg(any(test, feature = "dst"))]
    pub(crate) async fn write_checkpoint(
        &self,
        dataset: Dataset,
        rows: &ManifestRows,
        metadata: &[(String, String)],
    ) -> Result<Dataset> {
        let (landed, batch) =
            commit::overwrite_with_metadata(dataset, rows, None, metadata).await?;
        self.remember(&landed, batch).await;
        Ok(landed)
    }

    /// The chain's config-only version for `intent`: `entries` over `rows`,
    /// which the version keeps; a put with no answer is read back by them.
    pub(crate) async fn write_row(
        &self,
        intent: &RowIntent,
        dataset: Dataset,
        rows: &ManifestRows,
        entries: &[(String, String)],
    ) -> Result<Dataset> {
        let upserts = entries.iter().cloned().collect();
        match self
            .merge_config(dataset.clone(), rows, upserts, intent.properties.clone())
            .await
        {
            Ok(landed) => Ok(landed),
            Err(failure) => self.read_back_row(intent, entries, &dataset, failure).await,
        }
    }

    /// Settle a claim whose put returned no answer from the version it
    /// attempted: the row with this claim's attempt id is the claim landed,
    /// answered with that version.
    pub(crate) async fn read_back_claim(
        &self,
        claim: &ClaimIntent,
        dataset: &Dataset,
        failure: PublishAttemptFailure,
    ) -> Result<Committed> {
        let after_ack = matches!(failure, PublishAttemptFailure::AfterAck(_));
        let err = match failure {
            PublishAttemptFailure::BeforeAck(err)
                if err.completion_evidence().is_some() || !err.outcome_opaque() =>
            {
                return Err(err);
            }
            PublishAttemptFailure::BeforeAck(err) | PublishAttemptFailure::AfterAck(err) => err,
        };
        let in_doubt = |cause: &dyn std::fmt::Display| {
            Err(claim_outcome_in_doubt(&err, &claim.attempt_id, cause))
        };
        if let Err(readback_err) = fail(&PUBLISH_READ_BACK) {
            return in_doubt(&readback_err);
        }
        let attempted =
            match crate::branch_base::checkout(dataset, dataset.version().version + 1).await {
                Ok(attempted) => attempted,
                Err(readback_err) => return in_doubt(&readback_err),
            };
        let rows = match read_manifest_rows(&attempted).await {
            Ok(rows) => rows,
            Err(scan_err) => return in_doubt(&scan_err),
        };
        match settle_unanswered_claim(rows.writer_epoch.as_ref(), &claim.attempt_id, after_ack) {
            UnansweredPublication::Landed => {
                let number = attempted.version().version;
                Ok(Committed::at(attempted, number))
            }
            UnansweredPublication::InDoubt => {
                in_doubt(&"the acknowledged version holds another publication")
            }
            UnansweredPublication::Lost => Ok(Committed::LostClaim {
                writer_epoch: rows.writer_epoch,
                error: err,
            }),
        }
    }

    /// Settle a row whose put returned no answer from the version it
    /// attempted: the entries there are the row landed, answered with that
    /// version; another publication there is the version lost.
    async fn read_back_row(
        &self,
        intent: &RowIntent,
        entries: &[(String, String)],
        dataset: &Dataset,
        failure: PublishAttemptFailure,
    ) -> Result<Dataset> {
        let after_ack = matches!(failure, PublishAttemptFailure::AfterAck(_));
        let err = match failure {
            PublishAttemptFailure::BeforeAck(err)
                if err.completion_evidence().is_some() || !err.outcome_opaque() =>
            {
                return Err(err);
            }
            PublishAttemptFailure::BeforeAck(err) | PublishAttemptFailure::AfterAck(err) => err,
        };
        let in_doubt =
            |cause: &dyn std::fmt::Display| Err(row_outcome_in_doubt(&err, intent, cause));
        if let Err(readback_err) = fail(&PUBLISH_READ_BACK) {
            return in_doubt(&readback_err);
        }
        let attempted =
            match crate::branch_base::checkout(dataset, dataset.version().version + 1).await {
                Ok(attempted) => attempted,
                Err(readback_err) => return in_doubt(&readback_err),
            };
        let landed = entries_landed_in(entries, &attempted.manifest().config);
        match settle_unanswered(landed, after_ack) {
            UnansweredPublication::Landed => {
                if intent.kind == RowKind::CleanupRelease
                    && let Err(error) =
                        crate::cleanup_release::CleanupRelease::read(&attempted).await
                {
                    return in_doubt(&error);
                }
                Ok(attempted)
            }
            UnansweredPublication::InDoubt => {
                in_doubt(&"the acknowledged version holds another publication")
            }
            UnansweredPublication::Lost => Err(err),
        }
    }
}

impl GraphNamespacePublisher {
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) async fn publish_requests(
        &self,
        requests: &[CreateTableVersionRequest],
    ) -> Result<Dataset> {
        let tables = self.load_publish_state().await?.rows.tables;
        let changes = requests
            .iter()
            .map(|request| {
                let (table_key, table_version, row_count, table_branch, version_metadata) =
                    parse_namespace_version_request(request).map_err(OmniError::storage)?;
                let identity = tables
                    .iter()
                    .map(|table| &table.registration)
                    .find(|registration| registration.table_key == table_key)
                    .map(|registration| registration.identity)
                    .ok_or_else(|| {
                        OmniError::manifest(format!(
                            "test namespace request references unknown table alias {table_key}"
                        ))
                    })?;
                Ok(ManifestChange::Update(DatasetUpdate {
                    identity,
                    type_key: table_key,
                    published_dataset_version: table_version,
                    native_dataset_branch: table_branch,
                    entity_count: row_count,
                    version_metadata,
                }))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(self
            .publish(&changes, &ExpectedTableVersions::new(), None)
            .await?
            .dataset)
    }
}

/// The conflict vocabulary of the `__manifest` version CAS (`commit::overwrite`,
/// a zero-retry Lance commit): the attempted version already exists, so this
/// attempt landed nothing. Lance reports that as `CommitConflict`,
/// `RetryableCommitConflict` or `TooMuchWriteContention`; each becomes the typed
/// `RowLevelCasContention` the publish loop re-prepares on, so callers match
/// without parsing strings. Everything else is opaque storage.
pub fn map_lance_publish_error(err: LanceError) -> OmniError {
    if matches!(
        err,
        LanceError::CommitConflict { .. }
            | LanceError::RetryableCommitConflict { .. }
            | LanceError::TooMuchWriteContention { .. }
    ) {
        return OmniError::manifest_row_level_cas_contention(format!(
            "manifest publish lost the version CAS: {err}"
        ));
    }
    OmniError::storage(err)
}

/// Construct the typed in-doubt outcome for an ambiguous manifest publish: an
/// opaque error whose read-back could not itself complete, so whether the
/// commit is durable is genuinely unknown. Distinct from an opaque storage
/// error so a caller does not blindly retry a possibly-durable write; kind
/// Internal, so the server surfaces it as a server-side unknown rather than a
/// definitive conflict (ADR 0067).
pub(crate) fn publish_outcome_in_doubt(
    original: &OmniError,
    graph_commit_id: &str,
    cause: impl std::fmt::Display,
) -> OmniError {
    OmniError::manifest_publish_in_doubt(
        graph_commit_id,
        format!(
            "manifest publish outcome is in doubt: graph commit {graph_commit_id} may be durable \
             but it could not be confirmed ({cause}); reopen the graph and look that commit up \
             before retrying a non-idempotent write. original error: {original}"
        ),
    )
}

/// The in-doubt outcome of a claim, which records no graph commit: keyed by
/// the attempt id its `writer_epoch` row would carry. A later claim settles
/// it, landing above this one if this one landed.
pub(crate) fn claim_outcome_in_doubt(
    original: &OmniError,
    attempt_id: &str,
    cause: &dyn std::fmt::Display,
) -> OmniError {
    OmniError::manifest_publish_in_doubt(
        attempt_id,
        format!(
            "writer epoch claim outcome is in doubt: the claim with attempt id {attempt_id} may \
             be durable but it could not be confirmed ({cause}); a new claim settles it, landing \
             above this one if it is. original error: {original}"
        ),
    )
}

/// Where a publication attempt failed, relative to the store's
/// acknowledgement of its conditional manifest request.
pub(crate) enum PublishAttemptFailure {
    /// Before the acknowledgement. `commit::overwrite` marks the error
    /// `Unpublished` when no request for the version can land, and leaves an
    /// opaque error without evidence when one may have.
    BeforeAck(OmniError),
    /// After the acknowledgement: the version is durable and only the result
    /// was lost.
    AfterAck(OmniError),
}

#[async_trait]
impl ManifestBatchPublisher for GraphNamespacePublisher {
    fn writer_admission(&self) -> Option<u64> {
        self.admission
    }

    fn bound_to_admission(
        &self,
        native: Option<&str>,
        generation: u64,
    ) -> Option<Arc<dyn ManifestBatchPublisher>> {
        // The image moves: a coordinator binds before it shares its publisher,
        // so nothing else reads it here, and the first publish under the
        // admission rereads none of the rows the open read.
        let chain = Arc::new(self.chain.moved());
        let commit = self.commit.rebound(Arc::clone(&chain));
        Some(Arc::new(Self {
            root_uri: self.root_uri.clone(),
            branch: self.branch.clone(),
            control_session: Arc::clone(&self.control_session),
            chain,
            holders: Arc::clone(&self.holders),
            holder_key: self.holder_key.clone(),
            admission: Some(generation),
            captured_native: native.map(str::to_owned),
            commit,
        }))
    }

    #[cfg(any(test, feature = "dst"))]
    async fn branch_started<'a>(
        &self,
        source: &'a Dataset,
        native: &'a str,
        fork_point: u64,
        rows: ForkRows<'a>,
    ) -> Result<()> {
        self.commit
            .commit(Record::BranchStart {
                source,
                native,
                fork_point,
                rows,
            })
            .await?
            .landed()
            .map(|_| ())
    }

    fn cached_rows(&self, dataset: &Dataset) -> Option<RecordBatch> {
        self.chain.cached_rows(dataset)
    }

    async fn adopt_image(&self, dataset: &Dataset, batch: RecordBatch) {
        self.chain.remember(dataset, batch).await;
    }

    async fn rekey_image(&self, dataset: &Dataset) {
        self.chain.rekey_image(dataset).await;
    }

    fn main_publisher(
        &self,
        root_uri: &str,
        control_session: Arc<lance::session::Session>,
    ) -> Arc<dyn ManifestBatchPublisher> {
        assert_eq!(
            root_uri, self.root_uri,
            "a branch publisher's main publisher serves the same root"
        );
        Arc::new(self.main_sibling(control_session))
    }

    /// Every failure carries what it establishes about the publication. A
    /// failure that may have published is marked in doubt, or uncertain, by
    /// the attempt that knows it; everything else, the reads, preparation,
    /// history archiving and a manifest request that cannot land, is
    /// `Unpublished`. A step added after the conditional manifest request
    /// must mark its own evidence.
    async fn publish_with_precondition(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        lineage: Option<&LineageIntent>,
        precondition: &PublishPrecondition,
    ) -> Result<PublishOutcome> {
        let mut held = HeldVersion {
            publisher: self,
            native: self.captured_native.clone(),
            claim_order: self.captured_claim_order(self.captured_native.as_deref(), None),
        };
        self.publish_attempts(
            changes,
            expected_table_versions,
            lineage,
            precondition,
            &mut held,
        )
        .await
        .map_err(OmniError::unpublished)
    }

    async fn write_candidate(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        intent: &LineageIntent,
        authority: &GraphHeadExpectation,
        merge: Option<super::unpublished::UnpublishedMergeInputs>,
    ) -> Result<CandidateOutcome> {
        // The proposal tag is the commit's only address, so every failure
        // that cannot leave the tag behind is `Unpublished`; one that can is
        // marked in doubt where it happens.
        self.write_candidate_attempt(changes, expected_table_versions, intent, authority, merge)
            .await
            .map_err(OmniError::unpublished)
    }

    async fn write_unattached_candidate(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        intent: &UnattachedIntent,
        authority: &GraphHeadExpectation,
        base: &UnattachedWriteBase,
    ) -> Result<UnattachedOutcome> {
        // The candidate tag is the snapshot's only address, so every failure
        // that cannot leave the tag behind is `Unpublished`; one that can is
        // marked in doubt where it happens.
        async {
            let staged = self
                .stage_unattached(changes, expected_table_versions, intent, authority, base)
                .await?;
            self.confirm_unattached(staged).await
        }
        .await
        .map_err(OmniError::unpublished)
    }

    fn held_writer_version(&self, native: Option<&str>) -> Option<u64> {
        if self.holders.holds_nothing() {
            return None;
        }
        self.holders
            .landed_version(self.holder_key().ok()?, native, self.admission)
    }

    fn withdraw_held_version(&self, branch: &str, native: &str) {
        if let Some(key) = self.held_key_of(branch) {
            self.holders
                .withdraw_version(&key, Some(native), self.admission);
        }
    }

    fn release_writer_epoch(&self, branch: &str, native: &str) {
        if let Some(key) = self.held_key_of(branch) {
            self.holders
                .release(&key, Some(native), self.admission, None);
        }
        self.commit.released(native);
    }

    /// A claim's one durable effect is its version, so an opaque failure is
    /// marked `Unpublished` unless the attempt that put it marked it in
    /// doubt; a typed refusal is returned as it is.
    async fn claim_writer_epoch(
        &self,
        branch_identifier: &lance::dataset::refs::BranchIdentifier,
    ) -> Result<WriterEpochClaim> {
        self.claim_attempts(&mut self.claim_intent(branch_identifier))
            .await
            .map_err(OmniError::unpublished)
    }

    /// A row's one durable effect is its version, as a claim's: an opaque
    /// failure is marked `Unpublished` unless the attempt that put it marked
    /// it in doubt; a typed refusal is returned as it is.
    async fn publish_rows(&self, intent: &RowIntent) -> Result<PublishOutcome> {
        self.row_attempts(intent)
            .await
            .map_err(OmniError::unpublished)
    }

    async fn refuse_if_fenced(&self) -> Result<()> {
        let mut attempt = 0;
        loop {
            match self.refuse_if_fenced_inner().await {
                Err(err)
                    if attempt < PUBLISHER_RETRY_BUDGET && is_retryable_publish_conflict(&err) =>
                {
                    attempt += 1;
                }
                checked => return checked,
            }
        }
    }
}

/// The two candidate kinds one detached `__manifest` version can carry, as
/// the tag arms name them.
#[derive(Debug, Clone, Copy)]
enum CandidateKind {
    Unpublished,
    Unattached,
}

impl CandidateKind {
    fn tag_noun(self) -> &'static str {
        match self {
            Self::Unpublished => "proposal tag",
            Self::Unattached => "candidate tag",
        }
    }

    fn noun(self) -> &'static str {
        match self {
            Self::Unpublished => "unpublished commit",
            Self::Unattached => "unattached branch",
        }
    }
}

/// Name `detached_version` of `native_branch` by the put-if-absent tag
/// `name`; a conflict is read back, so this attempt's own coordinates are
/// the completed outcome and another attempt's are refused.
async fn create_candidate_tag(
    dataset: &Dataset,
    name: &str,
    native_branch: &Option<String>,
    detached_version: u64,
    kind: CandidateKind,
    graph_commit_id: &str,
) -> Result<()> {
    use lance::dataset::refs::Ref;

    let reference = Ref::Version(native_branch.clone(), Some(detached_version));
    let Err(error) = dataset.tags().create(name, reference).await else {
        return Ok(());
    };
    match dataset.tags().get(name).await {
        Ok(contents)
            if contents.branch == *native_branch && contents.version == detached_version =>
        {
            Ok(())
        }
        Ok(contents) => Err(OmniError::manifest_internal(format!(
            "{} '{name}' names version {} of {:?}; this attempt wrote version \
             {detached_version} of {native_branch:?}",
            kind.tag_noun(),
            contents.version,
            contents.branch
        ))),
        // The tag is absent now. A create the store refused cannot land; an
        // ambiguous one still can, and would address the candidate.
        Err(LanceError::RefNotFound { .. }) => match classify_failed_request(&error) {
            FailedRequest::Refused => Err(OmniError::storage(error).unpublished()),
            FailedRequest::Ambiguous => Err(OmniError::manifest_publish_in_doubt(
                graph_commit_id,
                format!(
                    "the {} of {} '{graph_commit_id}' may still appear: its creation failed \
                     ({error}) and the tag is not there yet",
                    kind.tag_noun(),
                    kind.noun()
                ),
            )),
        },
        Err(readback) => Err(OmniError::manifest_publish_in_doubt(
            graph_commit_id,
            format!(
                "the {} of {} '{graph_commit_id}' may exist: its creation failed ({error}) and \
                 the readback failed ({readback})",
                kind.tag_noun(),
                kind.noun()
            ),
        )),
    }
}

/// A failed post-tag probe proves expiry only when the target authority
/// moved or its branch disappeared. Deleting the tag cannot settle any other
/// failure: a remote client's earlier conditional create may still land once
/// the key is absent again. Keep the publication in doubt so callers also
/// retain any merge-input holds that a recreated proposal would need.
fn candidate_probe_failed_after_release(
    error: OmniError,
    kind: CandidateKind,
    graph_commit_id: &str,
) -> OmniError {
    if error.is_read_set_changed() || matches!(&error, OmniError::BranchNotFound { .. }) {
        return error;
    }
    OmniError::manifest_publish_in_doubt(
        graph_commit_id,
        format!(
            "{} '{graph_commit_id}' may remain addressable: its authority probe failed \
             ({error}); deleting its tag cannot rule out a delayed create",
            kind.noun()
        ),
    )
}

impl GraphNamespacePublisher {
    async fn write_candidate_attempt(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        intent: &LineageIntent,
        authority: &GraphHeadExpectation,
        merge: Option<super::unpublished::UnpublishedMergeInputs>,
    ) -> Result<CandidateOutcome> {
        use super::unpublished::{UnpublishedCommitProperty, unpublished_tag_name};

        let LoadedPublishState {
            dataset,
            rows:
                ManifestRows {
                    tables,
                    head,
                    buffer,
                    schema_contract,
                    registry,
                    writer_epoch,
                    branch_rows,
                    ..
                },
            main,
            number,
        } = self.load_publish_state().await?;
        self.refuse_tombstoned_chain(&branch_rows)?;
        let native_branch = dataset.manifest().branch.clone();
        let precondition = PublishPrecondition::ExactGraphHead(authority.clone());
        self.check_publish_precondition(&dataset, main.as_ref(), &head, &precondition, number)?;
        let tables: TableRows = tables
            .into_iter()
            .map(|table| (table.registration.identity, table))
            .collect();
        Self::check_expected_table_versions(&tables, expected_table_versions)?;
        if changes
            .iter()
            .any(|change| matches!(change, ManifestChange::SchemaContract(_)))
        {
            return Err(OmniError::manifest(
                "a schema contract change cannot be written as an unpublished commit".to_string(),
            ));
        }

        let captured_manifest_version = number;
        let candidate_clock = captured_manifest_version + 1;
        let (next_tables, wrote) = Self::apply_changes(changes, &tables, candidate_clock)?;
        if !wrote {
            return Err(OmniError::manifest_internal(
                "an unpublished commit records at least one table change",
            ));
        }
        let next_head = Self::next_head(
            intent,
            &head,
            &buffer,
            &tables,
            native_branch.clone(),
            candidate_clock,
        )?;
        let next_tables: Vec<TableRow> = next_tables.into_values().collect();
        history::check_head_record(&next_head, &next_tables)?;
        let property = UnpublishedCommitProperty::new(
            &next_head,
            intent,
            authority,
            captured_manifest_version,
            expected_table_versions,
            merge,
        )?;
        let rows = ManifestRows {
            schema_contract_head: schema_contract.as_ref().map(|row| row.head.clone()),
            tables: next_tables,
            head: next_head,
            buffer: CommitBuffer::default(),
            schema_contract,
            registry,
            writer_epoch,
            branch_rows,
        };
        let (detached, _) =
            commit::overwrite_detached(dataset.clone(), &rows, property.encode()?).await?;
        let detached_version = detached.version().version;
        let graph_commit_id = rows.head.graph_commit_id.clone();
        let name = unpublished_tag_name(&graph_commit_id);
        fail(&PROPOSE_POST_CANDIDATE_PRE_TAG)?;
        create_candidate_tag(
            &dataset,
            &name,
            &native_branch,
            detached_version,
            CandidateKind::Unpublished,
            &graph_commit_id,
        )
        .await?;
        let probe = async {
            fail(&PROPOSE_POST_TAG_PRE_PROBE)?;
            self.probe_newest(&dataset, main.as_ref()).await
        }
        .await;
        let latest = match probe {
            Ok(latest) => latest,
            Err(error) => {
                return Err(
                    match super::unpublished::release_unpublished_tag(&dataset, &name).await {
                        Ok(()) => candidate_probe_failed_after_release(
                            error,
                            CandidateKind::Unpublished,
                            &graph_commit_id,
                        ),
                        Err(release) => OmniError::manifest_publish_in_doubt(
                            &graph_commit_id,
                            format!(
                                "unpublished commit '{graph_commit_id}' may remain addressable: \
                                 its authority probe failed ({error}) and the tag release \
                                 failed ({release})"
                            ),
                        ),
                    },
                );
            }
        };
        if latest.version != captured_manifest_version
            || latest.branch_identifier != authority.branch_identifier
        {
            if let Err(release) = super::unpublished::release_unpublished_tag(&dataset, &name).await
            {
                tracing::warn!(%release, "expired proposal tag left for cleanup");
            }
            return Err(OmniError::manifest_read_set_changed(
                authority.read_set_member(),
                Some(captured_manifest_version.to_string()),
                Some(latest.version.to_string()),
            ));
        }
        Ok(CandidateOutcome {
            graph_commit_id,
            detached_version,
            captured_manifest_version,
            head: rows.head,
            tables: rows.tables,
        })
    }

    /// A put can become visible anywhere inside the commit point. Keep
    /// readers probing until all puts on this claim have settled. A new
    /// claim replaces the holder, and a tombstone ends the chain, so
    /// neither confirms a new head for this claim.
    async fn commit_on_claim(&self, order: Option<u64>, record: Record<'_>) -> Result<Committed> {
        let pending = match order {
            Some(order) => self.holders.begin_publication(self.holder_key()?, order),
            None => None,
        };
        let advances = match &record {
            Record::Publication(_) => true,
            Record::Row { intent, .. } => intent.assertion() == EpochAssertion::Publish,
            Record::Claim { .. } => false,
            #[cfg(any(test, feature = "dst"))]
            Record::BranchStart { .. } => false,
        };
        let committed = self.commit.commit(record).await?;
        if advances && let (Some(pending), Committed::Landed(landed)) = (pending, &committed) {
            pending.confirm(landed.number);
        }
        Ok(committed)
    }

    async fn publish_attempts(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        lineage: Option<&LineageIntent>,
        precondition: &PublishPrecondition,
        held: &mut HeldVersion<'_>,
    ) -> Result<PublishOutcome> {
        for attempt in 0..=PUBLISHER_RETRY_BUDGET {
            // Route a retryable `load_publish_state` error through the SAME retry
            // path as a retryable `merge_rows` conflict below, so typed contention
            // composes with the publisher retry instead of aborting the publish.
            let before_load = held.claim_order;
            let loaded = match self.load_publish_state().await {
                Ok(loaded) => loaded,
                Err(err)
                    if attempt < PUBLISHER_RETRY_BUDGET && is_retryable_publish_conflict(&err) =>
                {
                    self.forget_commit_point();
                    continue;
                }
                Err(err) => return Err(err),
            };
            let LoadedPublishState {
                dataset,
                rows:
                    ManifestRows {
                        tables,
                        head,
                        buffer,
                        schema_contract,
                        registry,
                        writer_epoch,
                        branch_rows,
                        ..
                    },
                main,
                number: current,
            } = loaded;
            let native_branch = dataset.manifest().branch.clone();
            self.refuse_tombstoned_chain(&branch_rows)?;

            self.assert_writer_epoch(
                writer_epoch.as_ref(),
                native_branch.as_deref(),
                EpochAssertion::Publish,
                before_load,
            )?;
            // Capture after the epoch check. The claim that allowed it to
            // pass may have been recorded while this attempt was loading.
            let read_epoch =
                WriterEpochRow::resolved(writer_epoch.as_ref(), native_branch.as_deref());
            let loaded_claim = held.loaded(native_branch.as_deref(), read_epoch);
            self.check_publish_precondition(&dataset, main.as_ref(), &head, precondition, current)?;

            held.claim_order = loaded_claim;

            let tables: TableRows = tables
                .into_iter()
                .map(|table| (table.registration.identity, table))
                .collect();
            // Pre-check on every attempt against freshly loaded state so a
            // concurrent commit that broke the caller's expectation is
            // surfaced as `PublishedDatasetVersionMismatch` rather than retried.
            Self::check_expected_table_versions(&tables, expected_table_versions)?;

            let new_manifest_version = self.commit.allocate(dataset.version().version + 1).await?;
            let (next_tables, mut wrote) =
                Self::apply_changes(changes, &tables, new_manifest_version)?;
            let mut next_contract = schema_contract;
            let mut seen_contract = false;
            for change in changes {
                if let ManifestChange::SchemaContract(contract) = change {
                    if seen_contract {
                        return Err(OmniError::manifest(
                            "schema_contract row cannot be replaced twice in one publish"
                                .to_string(),
                        ));
                    }
                    seen_contract = true;
                    next_contract = Some(contract.clone());
                    wrote = true;
                }
            }

            let Some(mut next_head) = lineage
                .map(|intent| {
                    Self::next_head(
                        intent,
                        &head,
                        &buffer,
                        &tables,
                        native_branch.clone(),
                        new_manifest_version,
                    )
                })
                .transpose()?
                .or_else(|| wrote.then(|| head.clone()))
            else {
                let rows = ManifestRows {
                    schema_contract_head: next_contract.as_ref().map(|row| row.head.clone()),
                    tables: tables.into_values().collect(),
                    head,
                    buffer,
                    schema_contract: next_contract,
                    registry,
                    writer_epoch,
                    branch_rows,
                };
                let known_state =
                    rows.state(dataset.version().version, native_branch.as_deref())?;
                held.keep();
                return Ok(PublishOutcome {
                    dataset,
                    number: known_state.version,
                    parent_commit_id: None,
                    known_state,
                    head: rows.head,
                    tables: rows.tables,
                    buffer: rows.buffer,
                    schema_contract: rows.schema_contract,
                    registry: rows.registry,
                    writer_epoch: rows.writer_epoch,
                    branch_rows: rows.branch_rows,
                });
            };
            if lineage.is_none() && !cfg!(any(test, feature = "test-util")) {
                return Err(OmniError::manifest_internal(
                    "a publish that changes `table` rows or the schema contract records a graph \
                     commit, so that the `table` rows of every version are the state as of its \
                     head commit, and only a control fact is written without one; this publish \
                     carries changes and no lineage intent"
                        .to_string(),
                ));
            }
            if let PublishPrecondition::ExactCandidate {
                graph_commit_id, ..
            } = precondition
                && next_head.graph_commit_id != *graph_commit_id
            {
                return Err(OmniError::manifest_internal(format!(
                    "publishing unpublished commit '{graph_commit_id}' would allocate '{}' \
                     instead; the candidate is not published",
                    next_head.graph_commit_id
                )));
            }
            let changed = Self::replaced_tables(&tables, &next_tables, new_manifest_version);
            let tables: Vec<TableRow> = tables.into_values().collect();
            let next_tables: Vec<TableRow> = next_tables.into_values().collect();
            if lineage.is_some() {
                next_head.schema_contract = next_contract.as_ref().map(|row| row.head.clone());
                let content_unchanged = !seen_contract
                    && head.schema_content_hash.is_some()
                    && head.schema_contract == next_head.schema_contract;
                if !content_unchanged {
                    next_head.schema_content_hash = next_contract
                        .as_ref()
                        .map(history::schema_content_hash)
                        .transpose()?;
                }
                history::check_head_record(&next_head, &next_tables)?;
                if let Some(contract) = &next_contract
                    && next_head.schema_content_hash != head.schema_content_hash
                {
                    history::archive_schema(&self.root_uri, &self.control_session, contract)
                        .await?;
                }
            }
            let parent_commit_id = lineage.map(|_| head.graph_commit_id.clone());
            let mut known_state = manifest_state(
                &next_tables,
                &next_head,
                writer_epoch.as_ref(),
                &branch_rows,
                new_manifest_version,
                native_branch.as_deref(),
            )?;
            known_state.schema_contract = next_contract.as_ref().map(|row| row.head.clone());
            let mut registry = registry;
            let appended = match lineage {
                Some(intent) => {
                    let read = HeldRows {
                        tables: &tables,
                        head: &head,
                        buffer: &buffer,
                    };
                    let (records, closed) =
                        Self::records_to_append(&read, native_branch.as_deref(), intent)?;
                    registry.merge(&Self::released_registry(&records));
                    if let Some(merged) = &intent.merged_parent {
                        registry.merge(&merged.registry);
                    }
                    match records.is_empty() {
                        true => None,
                        false => Some(
                            history::settle_closed(
                                &self.root_uri,
                                &self.control_session,
                                &records,
                                &closed,
                            )
                            .await?,
                        ),
                    }
                }
                None => None,
            };
            let mut next = ManifestRows {
                schema_contract_head: next_contract.as_ref().map(|row| row.head.clone()),
                buffer: buffer.after_publish(
                    lineage.map(|_| &head),
                    changed,
                    &next_head,
                    appended.as_ref(),
                    &tables,
                    lineage.map_or(HistoryReleaseBytes::PRODUCTION, |intent| {
                        intent.history_release_bytes
                    }),
                )?,
                tables: next_tables,
                head: next_head,
                schema_contract: next_contract,
                registry,
                writer_epoch,
                branch_rows,
            };
            let cold = next.registry.cold_push();

            let (landed, number) = match self
                .commit_on_claim(
                    held.claim_order,
                    Record::Publication(&Publication {
                        dataset: &dataset,
                        next: &next,
                        number: new_manifest_version,
                        cold: cold.as_ref(),
                        #[cfg(any(test, feature = "dst"))]
                        seen_contract,
                        retry_left: attempt < PUBLISHER_RETRY_BUDGET,
                        has_lineage: lineage.is_some(),
                    }),
                )
                .await?
            {
                Committed::Landed(landed) => (landed.dataset, landed.number),
                Committed::LostClaim { error, .. } => return Err(error),
                Committed::Lost => {
                    if attempt < PUBLISHER_RETRY_BUDGET {
                        continue;
                    }
                    return Err(OmniError::manifest_read_set_changed(
                        "commit_number",
                        Some(new_manifest_version.to_string()),
                        None,
                    ));
                }
            };
            known_state.version = number;
            held.keep();
            return Ok(PublishOutcome {
                dataset: landed,
                number,
                parent_commit_id,
                known_state,
                head: next.head,
                tables: next.tables,
                buffer: next.buffer,
                schema_contract: next.schema_contract,
                registry: next.registry,
                writer_epoch: next.writer_epoch,
                branch_rows: next.branch_rows,
            });
        }

        Err(OmniError::manifest_conflict(format!(
            "manifest publish exhausted {} retries against concurrent writers",
            PUBLISHER_RETRY_BUDGET
        )))
    }
}

/// What a claim carries across its attempts: the identity of its control
/// fact, the epoch its first load read, and the incarnation it claims.
pub(crate) struct ClaimIntent {
    local_order: u64,
    pub(crate) attempt_id: String,
    read: Option<u64>,
    identity: PublishPrecondition,
}

/// One claim attempt after its load and its checks.
enum PreparedClaim {
    /// This process holds the rows' epoch, so the claim writes nothing.
    Held(WriterEpochClaim),
    /// `rows`, holding the row at `read + 1`, go in as the version after
    /// `dataset`. `held_before` is the claim this process held on the branch
    /// when the attempt began its load.
    Put {
        dataset: Dataset,
        rows: ManifestRows,
        read: u64,
        known_state: ManifestState,
        held_before: Option<u64>,
    },
}

impl GraphNamespacePublisher {
    fn claim_intent(
        &self,
        branch_identifier: &lance::dataset::refs::BranchIdentifier,
    ) -> ClaimIntent {
        ClaimIntent {
            local_order: self.holders.next_claim_order(),
            attempt_id: crate::dst_ids::new_ulid().to_string(),
            read: None,
            identity: PublishPrecondition::ExactBranchIdentity {
                branch: self.branch.clone(),
                branch_identifier: branch_identifier.clone(),
            },
        }
    }

    /// The outcome of a version that records no graph commit: `rows` as
    /// `dataset`'s version holds them.
    fn control_fact_outcome(
        dataset: Dataset,
        rows: ManifestRows,
        known_state: ManifestState,
    ) -> PublishOutcome {
        PublishOutcome {
            dataset,
            number: known_state.version,
            parent_commit_id: None,
            known_state,
            head: rows.head,
            tables: rows.tables,
            buffer: rows.buffer,
            schema_contract: rows.schema_contract,
            registry: rows.registry,
            writer_epoch: rows.writer_epoch,
            branch_rows: rows.branch_rows,
        }
    }

    /// Load the branch and run one claim attempt's checks: the stamp, the
    /// writer epoch against what the claim first read, and the incarnation.
    async fn prepare_claim(&self, claim: &mut ClaimIntent) -> Result<PreparedClaim> {
        self.holder_key()?;
        let before_load = self.captured_claim_order(self.captured_native.as_deref(), None);
        let LoadedPublishState {
            dataset,
            mut rows,
            main,
            number: version,
        } = self.load_publish_state().await?;
        let native = dataset.manifest().branch.clone();
        let current = WriterEpochRow::resolved(rows.writer_epoch.as_ref(), native.as_deref());
        let read = *claim.read.get_or_insert(current);
        let verdict = self.assert_writer_epoch(
            rows.writer_epoch.as_ref(),
            native.as_deref(),
            EpochAssertion::Claim { read },
            before_load,
        )?;
        self.check_publish_precondition(
            &dataset,
            main.as_ref(),
            &rows.head,
            &claim.identity,
            version,
        )?;
        if verdict == EpochVerdict::AlreadyHeld {
            let known_state = rows.state(version, native.as_deref())?;
            return Ok(PreparedClaim::Held(WriterEpochClaim {
                epoch: current,
                publication: ClaimPublication::AlreadyHeld,
                published: Self::control_fact_outcome(dataset, rows, known_state),
            }));
        }
        let epoch = read
            .checked_add(1)
            .ok_or_else(|| OmniError::manifest_internal("writer epoch overflows"))?;
        rows.writer_epoch = Some(WriterEpochRow {
            epoch,
            admission: self.admission,
            native: native.clone(),
            attempt_id: claim.attempt_id.clone(),
        });
        let known_state = rows.state(version + 1, native.as_deref())?;
        Ok(PreparedClaim::Put {
            dataset,
            rows,
            read,
            known_state,
            held_before: before_load,
        })
    }

    /// Put a prepared claim and record what the process holds from here on.
    /// The version held before it is withdrawn first: the put moves the head,
    /// and one that is dropped or stays in doubt leaves no record.
    async fn put_claim(
        &self,
        claim: &ClaimIntent,
        dataset: Dataset,
        mut rows: ManifestRows,
        read: u64,
        mut known_state: ManifestState,
        held_before: Option<u64>,
    ) -> Result<WriterEpochClaim> {
        let key = self.holder_key()?;
        let native = dataset.manifest().branch.clone();
        let cold = rows.registry.cold_push();
        let prior = self
            .captured_claim_order(native.as_deref(), None)
            .filter(|order| *order < claim.local_order);
        let Controlled {
            dataset: landed,
            number,
        } = match self
            .commit_on_claim(
                prior,
                Record::Claim {
                    claim,
                    dataset,
                    rows: &rows,
                    cold: cold.as_ref(),
                },
            )
            .await?
        {
            Committed::Landed(controlled) => *controlled,
            Committed::LostClaim {
                writer_epoch,
                error,
            } => {
                self.assert_writer_epoch(
                    writer_epoch.as_ref(),
                    native.as_deref(),
                    EpochAssertion::Claim { read },
                    None,
                )?;
                return Err(error);
            }
            lost @ Committed::Lost => lost.landed()?,
        };
        known_state.version = number;
        let epoch = WriterEpochRow::resolved(rows.writer_epoch.as_ref(), native.as_deref());
        self.holders.record_claim(
            key,
            native.as_deref(),
            self.admission,
            epoch,
            known_state.version,
            claim.local_order,
            held_before,
        );
        Ok(WriterEpochClaim {
            epoch,
            publication: ClaimPublication::Published,
            published: Self::control_fact_outcome(landed, rows, known_state),
        })
    }

    /// The claim's attempts: a put that lost its version to another
    /// publication loads again and asserts the epoch the first load read.
    async fn claim_attempts(&self, claim: &mut ClaimIntent) -> Result<WriterEpochClaim> {
        let mut attempt = 0;
        loop {
            let attempted = match self.prepare_claim(claim).await {
                Ok(PreparedClaim::Held(claimed)) => return Ok(claimed),
                Ok(PreparedClaim::Put {
                    dataset,
                    rows,
                    read,
                    known_state,
                    held_before,
                }) => {
                    self.put_claim(claim, dataset, rows, read, known_state, held_before)
                        .await
                }
                Err(err) => Err(err),
            };
            match attempted {
                Err(err)
                    if attempt < PUBLISHER_RETRY_BUDGET && is_retryable_publish_conflict(&err) =>
                {
                    self.forget_commit_point();
                    attempt += 1;
                }
                attempted => return attempted,
            }
        }
    }

    /// The claim with `between` run after its first attempt's load and checks
    /// and before its put, so a test lands a racing publication there.
    #[cfg(test)]
    pub(crate) async fn claim_writer_epoch_interleaved<Between>(
        &self,
        branch_identifier: &lance::dataset::refs::BranchIdentifier,
        between: Between,
    ) -> Result<WriterEpochClaim>
    where
        Between: std::future::Future<Output = ()>,
    {
        let mut claim = self.claim_intent(branch_identifier);
        let first = match self.prepare_claim(&mut claim).await? {
            PreparedClaim::Held(claimed) => return Ok(claimed),
            PreparedClaim::Put {
                dataset,
                rows,
                read,
                known_state,
                held_before,
            } => {
                between.await;
                self.put_claim(&claim, dataset, rows, read, known_state, held_before)
                    .await
            }
        };
        match first {
            Err(err) if is_retryable_publish_conflict(&err) => {
                self.claim_attempts(&mut claim).await
            }
            first => first,
        }
    }
}

/// What a branch-row publication carries across its attempts (ADR "Branch
/// existence in the catalog" §The publication): the identity of its control
/// fact, the entries it writes, built from the loaded version on every attempt
/// so a create's row forks from the version it lands beside and its name
/// checks run on every attempt, and the epoch assertion of its kind: a branch
/// row and a retired row assert main's epoch as a publish does, with no bump;
/// the tombstone asserts none.
pub struct RowIntent {
    attempt_id: String,
    kind: RowKind,
    entries: RowEntries,
    properties: Option<Arc<HashMap<String, String>>>,
    /// The native chain a tombstone ends, the lifetime its delete resolved.
    chain: Option<String>,
    /// The head commit the chain must still have, for a delete that must drop no
    /// later commit.
    head: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowKind {
    CleanupRelease,
    Branch,
    Retired,
    Tombstone,
}

/// What one attempt of a branch row's publication loaded from main, for the
/// create's checks and its row (ADR "Branch existence in the catalog" §Create).
pub struct RowAttempt<'a> {
    /// The cleanup decision at the exact loaded main version.
    pub release: &'a crate::cleanup_release::CleanupRelease,
    /// The branch rows of the loaded version.
    pub branch_rows: &'a crate::BranchRows,
    /// The schema contract the loaded version pins.
    pub schema_contract: Option<&'a crate::state::SchemaContractHead>,
    /// The number main is loaded at, its `__manifest` version on the chain:
    /// the fork point of a branch created from main.
    pub version: u64,
}

type EntriesOf =
    Box<dyn Fn(&RowAttempt<'_>, &Dataset) -> Result<Vec<(String, String)>> + Send + Sync>;

enum RowEntries {
    Fixed(Vec<(String, String)>),
    PerAttempt(EntriesOf),
}

impl RowIntent {
    pub(crate) fn cleanup_release(
        predecessor: crate::cleanup_release::CleanupRelease,
        version: u64,
        successor: &crate::cleanup_release::CleanupRelease,
    ) -> Result<Self> {
        use sha2::{Digest, Sha256};

        let attempt_id = successor.identity()?.to_owned();
        let successor = successor.clone();
        let target = version
            .checked_add(1)
            .ok_or_else(|| OmniError::manifest_conflict("cleanup release version overflow"))?;
        let body = successor.encode()?;
        let digest = format!("{:x}", Sha256::digest(body.as_bytes()));
        Ok(Self {
            attempt_id,
            kind: RowKind::CleanupRelease,
            chain: None,
            head: None,
            properties: Some(Arc::new(
                [(crate::cleanup_release::BODY_KEY.to_owned(), body)].into(),
            )),
            entries: RowEntries::PerAttempt(Box::new(move |loaded, main| {
                // Readback after a lost acknowledgement is conclusive at the
                // attempted version. Later versions require a new root capture.
                let key = crate::cleanup_release::RELEASE_KEY;
                let expected = successor.descriptor(main, target, &digest)?;
                if loaded.version == version && loaded.release == &predecessor {
                    let value = if loaded.release == &successor {
                        main.config().get(key).cloned().ok_or_else(|| {
                            OmniError::manifest_internal(
                                "a prepared release must have a descriptor",
                            )
                        })?
                    } else {
                        expected
                    };
                    return Ok(vec![(key.to_owned(), value)]);
                }
                if loaded.version == target
                    && loaded.release == &successor
                    && main.config().get(key) == Some(&expected)
                {
                    return Ok(vec![(key.to_owned(), expected)]);
                }
                Err(OmniError::manifest_read_set_changed(
                    "cleanup_release",
                    Some(version.to_string()),
                    Some(loaded.version.to_string()),
                ))
            })),
        })
    }
    /// The row of a branch being created, on main: `row_of` builds it from
    /// what the attempt loaded, on every attempt, and refuses the attempt with
    /// the create's own error.
    pub fn branch_row<RowOf>(attempt_id: String, row_of: RowOf) -> Self
    where
        RowOf: Fn(&RowAttempt<'_>) -> Result<BranchRow> + Send + Sync + 'static,
    {
        Self {
            attempt_id,
            kind: RowKind::Branch,
            properties: None,
            entries: RowEntries::PerAttempt(Box::new(move |attempt, _| {
                Ok(vec![row_of(attempt)?.entry()])
            })),
            chain: None,
            head: None,
        }
    }

    /// The retired row of `native`, on main, by the delete that minted
    /// `attempt_id`.
    pub fn retired_row(native: &str, attempt_id: String) -> Self {
        Self {
            attempt_id,
            kind: RowKind::Retired,
            properties: None,
            entries: RowEntries::Fixed(vec![retired_entry(native)]),
            chain: None,
            head: None,
        }
    }

    /// The tombstone that ends the chain of `native`, the lifetime its delete
    /// resolved: an attempt that loads another chain under the name is refused, and
    /// so is one that loads another head than `head`, when the delete names one.
    pub fn tombstone(native: &str, head: Option<&str>, row: &TombstoneRow) -> Self {
        Self {
            attempt_id: row.attempt_id.clone(),
            kind: RowKind::Tombstone,
            properties: None,
            entries: RowEntries::Fixed(vec![row.entry()]),
            chain: Some(native.to_string()),
            head: head.map(str::to_string),
        }
    }

    /// Refuse an attempt that loaded the chain `loaded` when this intent names
    /// another: the name was deleted and created again since the delete
    /// resolved its row, and nothing was written.
    fn refuse_replaced_lifetime(&self, loaded: Option<&str>) -> Result<()> {
        match self.chain.as_deref() {
            Some(chain) if loaded != Some(chain) => Err(OmniError::manifest_conflict(format!(
                "branch '{}' changed before retirement",
                crate::branch_names::logical_branch_name(chain)
            ))
            .before_effect()),
            _ => Ok(()),
        }
    }

    /// Refuse an attempt whose loaded head is not the one this intent requires.
    fn refuse_moved_head(&self, loaded: &str) -> Result<()> {
        match self.chain.as_deref() {
            Some(chain) => crate::refuse_moved_head(
                crate::branch_names::logical_branch_name(chain),
                self.head.as_deref(),
                Some(loaded),
            ),
            None => Ok(()),
        }
    }

    pub fn attempt_id(&self) -> &str {
        &self.attempt_id
    }

    fn assertion(&self) -> EpochAssertion {
        match self.kind {
            RowKind::CleanupRelease | RowKind::Branch | RowKind::Retired => EpochAssertion::Publish,
            RowKind::Tombstone => EpochAssertion::None,
        }
    }

    fn should_retry(&self, error: &OmniError) -> bool {
        is_retryable_publish_conflict(error)
            || (self.kind == RowKind::Branch
                && matches!(error, OmniError::Manifest(manifest)
                    if matches!(&manifest.details,
                        Some(crate::error::ManifestConflictDetails::ReadSetChanged { member, .. })
                        if member == "cleanup_release")))
    }

    /// The entries of one attempt over the rows it loaded at the number `version`.
    async fn entries_for(
        &self,
        rows: &ManifestRows,
        dataset: &Dataset,
        version: u64,
    ) -> Result<Vec<(String, String)>> {
        match &self.entries {
            RowEntries::Fixed(entries) => Ok(entries.clone()),
            RowEntries::PerAttempt(build) => build(
                &RowAttempt {
                    release: &crate::cleanup_release::CleanupRelease::read(dataset).await?,
                    branch_rows: &rows.branch_rows,
                    schema_contract: rows.schema_contract_head.as_ref(),
                    version,
                },
                dataset,
            ),
        }
    }

    /// Whether `config`, the map of a loaded version, already settles this
    /// intent so nothing is put: every entry holds its value, or any tombstone
    /// for a tombstone, since two deletes converge.
    fn settled_by(&self, entries: &[(String, String)], config: &HashMap<String, String>) -> bool {
        entries.iter().all(|(key, value)| match self.kind {
            RowKind::Tombstone => config.contains_key(key),
            RowKind::CleanupRelease | RowKind::Branch | RowKind::Retired => {
                config.get(key) == Some(value)
            }
        })
    }
}

/// Whether the version an attempt put holds its `entries`: the read-back of
/// a lost acknowledgement.
fn entries_landed_in(entries: &[(String, String)], config: &HashMap<String, String>) -> bool {
    entries
        .iter()
        .all(|(key, value)| config.get(key) == Some(value))
}

/// One row attempt after its load and its checks.
enum PreparedRow {
    /// The loaded version already settles the intent, so nothing is put.
    Settled(PublishOutcome),
    /// `entries` go in as the version after `dataset`, over `rows` unchanged.
    Put {
        dataset: Dataset,
        rows: ManifestRows,
        entries: Vec<(String, String)>,
        known_state: ManifestState,
    },
}

/// The in-doubt outcome of a row publication, which records no graph commit:
/// keyed by the attempt id its entry carries. A reload of the chain settles
/// it by the entry under the key.
fn row_outcome_in_doubt(
    original: &OmniError,
    intent: &RowIntent,
    cause: &dyn std::fmt::Display,
) -> OmniError {
    let attempt_id = intent.attempt_id();
    let kind = if intent.kind == RowKind::CleanupRelease {
        "cleanup release"
    } else {
        "branch row"
    };
    OmniError::manifest_publish_in_doubt(
        attempt_id,
        format!(
            "{kind} publication outcome is in doubt: the row with attempt id {attempt_id} \
             may be durable but it could not be confirmed ({cause}); reload the graph and look \
             the entry up before retrying. original error: {original}"
        ),
    )
}

impl GraphNamespacePublisher {
    /// Load the bound branch and run one row attempt's checks: the stamp for
    /// a row on main (a tombstone's chain carries its fork point's), the
    /// writer epoch under the intent's assertion, the intent's own entries.
    async fn prepare_row(&self, intent: &RowIntent) -> Result<PreparedRow> {
        self.holder_key()?;
        let before_load = self.captured_claim_order(self.captured_native.as_deref(), None);
        let LoadedPublishState {
            dataset,
            rows,
            number: version,
            ..
        } = self.load_publish_state().await?;
        let native = dataset.manifest().branch.clone();
        intent.refuse_replaced_lifetime(native.as_deref())?;
        intent.refuse_moved_head(&rows.head.graph_commit_id)?;
        self.assert_writer_epoch(
            rows.writer_epoch.as_ref(),
            native.as_deref(),
            intent.assertion(),
            before_load,
        )?;
        let entries = intent.entries_for(&rows, &dataset, version).await?;
        if intent.settled_by(&entries, &dataset.manifest().config) {
            let known_state = rows.state(version, native.as_deref())?;
            return Ok(PreparedRow::Settled(Self::control_fact_outcome(
                dataset,
                rows,
                known_state,
            )));
        }
        let known_state = rows.state(version + 1, native.as_deref())?;
        Ok(PreparedRow::Put {
            dataset,
            rows,
            entries,
            known_state,
        })
    }

    /// Put a prepared row, the held version withdrawn first as a claim's is;
    /// a row or a retired row that lands raises what the process holds on
    /// main, a tombstone records nothing, since it ends the chain.
    async fn put_row(
        &self,
        intent: &RowIntent,
        dataset: Dataset,
        mut rows: ManifestRows,
        entries: Vec<(String, String)>,
        mut known_state: ManifestState,
    ) -> Result<PublishOutcome> {
        let native = dataset.manifest().branch.clone();
        let epoch = WriterEpochRow::resolved(rows.writer_epoch.as_ref(), native.as_deref());
        let claim = self.captured_claim_order(native.as_deref(), Some(epoch));
        let Controlled {
            dataset: landed,
            number,
        } = self
            .commit_on_claim(
                claim,
                Record::Row {
                    intent,
                    dataset,
                    rows: &mut rows,
                    entries: &entries,
                },
            )
            .await
            .and_then(Committed::landed)
            .inspect_err(|_| self.forget_commit_point())?;
        known_state.branch_rows = Arc::clone(&rows.branch_rows);
        known_state.version = number;
        Ok(Self::control_fact_outcome(landed, rows, known_state))
    }

    /// Drop what the commit point holds of the branch after a retryable
    /// conflict, so the next attempt reads the store.
    fn forget_commit_point(&self) {
        self.commit.forget();
    }

    /// The newest incarnation of the bound branch: the commit point's probe.
    async fn probe_newest(
        &self,
        dataset: &Dataset,
        main: Option<&Dataset>,
    ) -> Result<crate::ManifestIncarnation> {
        self.commit
            .newest(dataset, self.branch.as_deref(), main)
            .await
    }

    /// The row's attempts: a put that lost its version to another publication
    /// loads again and runs every check again, the intent's own among them.
    async fn row_attempts(&self, intent: &RowIntent) -> Result<PublishOutcome> {
        let mut attempt = 0;
        loop {
            let attempted = match self.prepare_row(intent).await {
                Ok(PreparedRow::Settled(outcome)) => return Ok(outcome),
                Ok(PreparedRow::Put {
                    dataset,
                    rows,
                    entries,
                    known_state,
                }) => {
                    self.put_row(intent, dataset, rows, entries, known_state)
                        .await
                }
                Err(err) => Err(err),
            };
            match attempted {
                Err(err) if attempt < PUBLISHER_RETRY_BUDGET && intent.should_retry(&err) => {
                    // A competing release preparation may complete between main reads.
                    attempt += 1;
                    tokio::task::yield_now().await;
                }
                attempted => return attempted,
            }
        }
    }

    /// The row with `between` run after its first attempt's load and checks
    /// and before its put, so a test lands a racing publication there.
    #[cfg(test)]
    pub(crate) async fn publish_rows_interleaved<Between>(
        &self,
        intent: &RowIntent,
        between: Between,
    ) -> Result<PublishOutcome>
    where
        Between: std::future::Future<Output = ()>,
    {
        let first = match self.prepare_row(intent).await? {
            PreparedRow::Settled(outcome) => return Ok(outcome),
            PreparedRow::Put {
                dataset,
                rows,
                entries,
                known_state,
            } => {
                between.await;
                self.put_row(intent, dataset, rows, entries, known_state)
                    .await
            }
        };
        match first {
            Err(err) if intent.should_retry(&err) => self.row_attempts(intent).await,
            first => first,
        }
    }
}

/// An unattached snapshot written and tagged, awaiting the revalidation of
/// its root's authority that acknowledges it.
struct StagedUnattached {
    dataset: Dataset,
    /// The main the load resolved the branch through, for the probe.
    main: Option<Dataset>,
    property: super::unattached::UnattachedCommitProperty,
    rows: ManifestRows,
    detached_version: u64,
    /// `M`, the linear version the snapshot was captured over; a probe that
    /// finds it unchanged needs no head read.
    captured_manifest_version: u64,
    /// The target's effective head as captured: the exact head, or the
    /// inherited one when the authority holds none.
    captured_head_commit_id: String,
}

impl GraphNamespacePublisher {
    async fn stage_unattached(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        intent: &UnattachedIntent,
        authority: &GraphHeadExpectation,
        base: &UnattachedWriteBase,
    ) -> Result<StagedUnattached> {
        use super::unattached::{UNATTACHED_PROPERTY_VERSION, UnattachedCommitProperty};

        let LoadedPublishState {
            dataset,
            rows: live,
            main,
            number,
        } = self.load_publish_state().await?;
        self.refuse_tombstoned_chain(&live.branch_rows)?;
        let native_branch = dataset.manifest().branch.clone();
        let precondition = PublishPrecondition::ExactGraphHead(authority.clone());
        self.check_publish_precondition(
            &dataset,
            main.as_ref(),
            &live.head,
            &precondition,
            number,
        )?;
        let branch = intent.branch.as_deref().filter(|branch| *branch != "main");
        if branch != self.branch.as_deref() {
            return Err(OmniError::manifest_internal(format!(
                "an unattached intent targets branch '{}' but the publisher is bound to '{}'",
                branch.unwrap_or("main"),
                self.branch.as_deref().unwrap_or("main"),
            )));
        }
        let captured_manifest_version = number;
        let captured_head_commit_id = live.head.graph_commit_id.clone();
        let (source, root_commit_id, parent_commit_id, captured) = match base {
            UnattachedWriteBase::Head => (
                live,
                None,
                captured_head_commit_id.clone(),
                captured_head_commit_id.clone(),
            ),
            UnattachedWriteBase::Snapshot {
                root_commit_id,
                base_commit_id,
                detached_version,
                captured_head_commit_id: captured,
            } => {
                if *captured != captured_head_commit_id {
                    return Err(OmniError::manifest_internal(format!(
                        "the base of a child of unattached branch '{root_commit_id}' captured \
                         head '{captured}' but the target's effective head is \
                         '{captured_head_commit_id}'"
                    )));
                }
                let detached = crate::branch_base::checkout(
                    &dataset,
                    (native_branch.as_deref(), Some(*detached_version)),
                )
                .await
                .map_err(OmniError::storage)?;
                let rows = read_manifest_rows(&detached).await?;
                if rows.head.graph_commit_id != *base_commit_id {
                    return Err(OmniError::manifest_internal(format!(
                        "detached `__manifest` version {detached_version} heads '{}', not the \
                         base unattached branch '{base_commit_id}'",
                        rows.head.graph_commit_id
                    )));
                }
                (
                    rows,
                    Some(root_commit_id.clone()),
                    base_commit_id.clone(),
                    captured.clone(),
                )
            }
        };
        let ManifestRows {
            tables,
            head: parent,
            schema_contract,
            registry,
            writer_epoch,
            branch_rows,
            ..
        } = source;
        let tables: TableRows = tables
            .into_iter()
            .map(|table| (table.registration.identity, table))
            .collect();
        Self::check_expected_table_versions(&tables, expected_table_versions)?;
        if changes
            .iter()
            .any(|change| matches!(change, ManifestChange::SchemaContract(_)))
        {
            return Err(OmniError::manifest(
                "a schema contract change cannot be written as an unattached branch".to_string(),
            ));
        }
        let filler = captured_manifest_version + 1;
        let (next_tables, wrote) = Self::apply_changes(changes, &tables, filler)?;
        if !wrote {
            return Err(OmniError::manifest_internal(
                "an unattached branch records at least one table change",
            ));
        }
        let graph_commit_id = omnigraph_core::dst_ids::new_ulid().to_string();
        let next_head = Self::unattached_head(
            intent,
            &parent,
            branch.map(ToOwned::to_owned),
            native_branch.clone(),
            graph_commit_id.clone(),
            filler,
        )?;
        let next_tables: Vec<TableRow> = next_tables.into_values().collect();
        history::check_head_record(&next_head, &next_tables)?;
        let property = UnattachedCommitProperty {
            version: UNATTACHED_PROPERTY_VERSION,
            graph_commit_id: graph_commit_id.clone(),
            root_commit_id: root_commit_id.unwrap_or_else(|| graph_commit_id.clone()),
            parent_commit_id,
            captured_head_commit_id: captured,
            graph_branch: next_head.graph_branch.clone(),
            native_branch: next_head.native_branch.clone(),
            branch_identifier: authority.branch_identifier.clone(),
            inherited_head: authority.head_commit_id.is_none(),
            actor_id: next_head.actor_id.clone(),
            created_at: next_head.created_at,
        };
        let rows = ManifestRows {
            schema_contract_head: schema_contract.as_ref().map(|row| row.head.clone()),
            tables: next_tables,
            head: next_head,
            buffer: CommitBuffer::default(),
            schema_contract,
            registry,
            writer_epoch,
            branch_rows,
        };
        let (detached, _) =
            commit::overwrite_detached(dataset.clone(), &rows, property.encode()?).await?;
        let detached_version = detached.version().version;
        let name = property.tag_name();
        fail(&PROPOSE_POST_CANDIDATE_PRE_TAG)?;
        create_candidate_tag(
            &dataset,
            &name,
            &native_branch,
            detached_version,
            CandidateKind::Unattached,
            &graph_commit_id,
        )
        .await?;
        Ok(StagedUnattached {
            dataset,
            main,
            property,
            rows,
            detached_version,
            captured_manifest_version,
            captured_head_commit_id,
        })
    }

    /// Revalidate the root's authority once the tag names the snapshot: the
    /// incarnation identifier and the effective head, never the linear version
    /// number. A refusal releases the tag; a failed release is reported in doubt.
    async fn confirm_unattached(&self, staged: StagedUnattached) -> Result<UnattachedOutcome> {
        use super::unattached::release_unattached_tag;

        let StagedUnattached {
            dataset,
            main,
            property,
            rows,
            detached_version,
            captured_manifest_version,
            captured_head_commit_id,
        } = staged;
        let name = property.tag_name();
        let authority = property.authority();
        let probe = async {
            fail(&PROPOSE_POST_TAG_PRE_PROBE)?;
            let latest = self.probe_newest(&dataset, main.as_ref()).await?;
            if latest.branch_identifier != authority.branch_identifier {
                return Err(OmniError::manifest_read_set_changed(
                    format!(
                        "branch_identifier:{}",
                        authority.branch.as_deref().unwrap_or("main")
                    ),
                    Some(format!("{:?}", authority.branch_identifier)),
                    Some(format!("{:?}", latest.branch_identifier)),
                ));
            }
            if latest.version == captured_manifest_version {
                return Ok(());
            }
            let head = self
                .commit
                .head_at(&dataset, property.native_branch.as_deref(), latest.version)
                .await?;
            if head.graph_commit_id != captured_head_commit_id {
                return Err(OmniError::manifest_read_set_changed(
                    authority.read_set_member(),
                    Some(captured_head_commit_id.clone()),
                    Some(head.graph_commit_id),
                ));
            }
            Ok(())
        }
        .await;
        if let Err(refusal) = probe {
            return Err(match release_unattached_tag(&dataset, &name).await {
                Ok(()) => candidate_probe_failed_after_release(
                    refusal,
                    CandidateKind::Unattached,
                    &property.graph_commit_id,
                ),
                Err(release) => OmniError::manifest_publish_in_doubt(
                    &property.graph_commit_id,
                    format!(
                        "unattached branch '{}' may remain addressable: its authority \
                         revalidation refused it ({refusal}) and the tag release failed \
                         ({release})",
                        property.graph_commit_id
                    ),
                ),
            });
        }
        Ok(UnattachedOutcome {
            graph_commit_id: property.graph_commit_id,
            root_commit_id: property.root_commit_id,
            detached_version,
            head: rows.head,
            tables: rows.tables,
        })
    }

    /// The head row of an unattached snapshot on top of `parent`, the base's
    /// head row: `graph_commit_id` is the minted `C`, never a history block
    /// id, and `filler` is the row clock readers overwrite with `D`.
    fn unattached_head(
        intent: &UnattachedIntent,
        parent: &GraphLineageRow,
        graph_branch: Option<String>,
        native_branch: Option<String>,
        graph_commit_id: String,
        filler: u64,
    ) -> Result<GraphLineageRow> {
        let generation = parent.generation.checked_add(1).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "generation of graph commit {graph_commit_id} overflows"
            ))
        })?;
        Ok(GraphLineageRow {
            graph_commit_id,
            schema_contract: parent.schema_contract.clone(),
            schema_content_hash: parent.schema_content_hash.clone(),
            graph_branch,
            native_branch,
            graph_manifest_version: filler,
            generation,
            parent_commit_id: Some(parent.graph_commit_id.clone()),
            merged_parent_commit_id: None,
            actor_id: intent.actor_id.clone(),
            created_at: intent.created_at,
        })
    }

    /// The writer with `between` run after the candidate tag names the
    /// snapshot and before the authority probe, so a test plants the linear
    /// version the probe must judge.
    #[cfg(test)]
    pub(crate) async fn write_unattached_candidate_interleaved<Between>(
        &self,
        changes: &[ManifestChange],
        expected_table_versions: &ExpectedTableVersions,
        intent: &UnattachedIntent,
        authority: &GraphHeadExpectation,
        base: &UnattachedWriteBase,
        between: Between,
    ) -> Result<UnattachedOutcome>
    where
        Between: std::future::Future<Output = ()>,
    {
        let staged = self
            .stage_unattached(changes, expected_table_versions, intent, authority, base)
            .await?;
        between.await;
        self.confirm_unattached(staged).await
    }
}

/// A retryable conflict here means: the `__manifest` version CAS rejected our
/// commit because another writer landed the version we attempted (mapped by
/// `map_lance_publish_error` to
/// `ManifestConflictDetails::RowLevelCasContention`). This is transparent
/// contention; if the caller's `expected_table_versions` still holds against
/// the new manifest state, we re-attempt. Other conflict variants (notably
/// `PublishedDatasetVersionMismatch`) propagate so the caller learns immediately.
pub fn is_retryable_publish_conflict(err: &OmniError) -> bool {
    matches!(
        err,
        OmniError::Manifest(m)
            if matches!(
                m.details,
                Some(crate::error::ManifestConflictDetails::RowLevelCasContention)
            )
    )
}
