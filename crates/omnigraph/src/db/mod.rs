#[cfg(test)]
mod catalog_tests;
pub mod commit_graph;
pub(crate) mod graph_coordinator;
pub(crate) mod legacy_sidecars;
pub mod manifest;
pub(crate) mod omnigraph;
pub(crate) mod reprepare;
mod schema_state;
pub(crate) mod snapshot;
#[cfg(test)]
mod system_roles_tests;
pub(crate) mod upgrade;
pub(crate) mod write_queue;

pub use commit_graph::{GraphCommit, GraphCommitKind};
pub use graph_coordinator::{ReadTarget, ResolvedTarget, SnapshotId};
pub use manifest::{ClaimPublication, DatasetEntry, DatasetUpdate};
pub use omnigraph::fingerprint::{
    FingerprintBranch, FingerprintMode, FingerprintStats, GraphFingerprint, TypeFingerprint,
};
pub use omnigraph::{
    ArtifactRefresh, ArtifactSkip, AuthorityCapture, BranchCreated, BranchDetail, BranchListing,
    BuiltIndex, BuiltIndexAction, BuiltIndexKind, COMMIT_LIST_DEFAULT_PAGE_COMMITS,
    COMMIT_LIST_MAX_PAGE_COMMITS, CleanupPolicyOptions, CollectorCost, CollectorPathSnapshot,
    CollectorReport, CollectorRowSummary, CommitListPage, ConfigurationClear, DatasetCleanupStats,
    DatasetOptimizeStats, DeferReason, EXPORT_CHUNK_MAX_BYTES, ExportCut,
    FullTextIndexRebuildResult, GraphCreateReconciliation, IndexBuildResult, IndexRemedy,
    IndexState, IndexStateCounts, IndexStatus, IndexStatusReport, InitOptions, MergeOutcome,
    MergeResult, Omnigraph, OpenMode, OptimizeBeforePublish, OptimizeCancellation,
    OptimizeConcurrency, OptimizeLimits, OptimizePublication, OptimizeReport, OptimizeRequest,
    PendingIndex, PreparedGraphCreate, PreparedSchemaApply, PreparedSchemaSettlement,
    PublicationLookup, ReadCheck, RebuiltFullTextIndex, ResourceExceeded, ResourceMeasure,
    RetainedManifestVersions, RunCancellation, SYSTEM_COLUMNS_PREFLIGHT, SchemaApplyReconciliation,
    SchemaApplyResult, SchemaApplySettlement, SchemaContractDigest, SchemaNonPublicationProof,
    StagingVerdict, SystemColumnUpgradeFinding, SystemColumnUpgradeOptions,
    SystemColumnUpgradeOutcome, SystemColumnUpgradeReport, TableCeilings, TableCollectionPlan,
    TableOptimizeOutcome, UnattachedTagRecord, UnpublishedManifest, unattached_release_order,
};
pub(crate) use omnigraph::{EarlyRevalidation, WriteAuthorityToken, WriteRevalidation, WriteTxn};
pub(crate) use omnigraph::{
    LogicalBlobValue, RangedExternalBlobs, logical_row_image, row_blob_values,
};
pub(crate) use omnigraph_core::metadata::now_micros;
pub(crate) use schema_state::SchemaContractIdentity;
pub use snapshot::{Snapshot, SnapshotDataset, SnapshotScanner};
pub use upgrade::{
    UpgradeFinding, UpgradeMode, UpgradeOptions, UpgradeOutcome, UpgradeRecovery, UpgradeReport,
    UpgradeWork, upgrade_storage, upgrade_storage_as, upgrade_storage_as_with_storage,
};

use crate::error::{OmniError, Result};

/// Process-local exclusion shared by immutable export cuts and cooperative
/// whole-root destructive control. It grants no storage or graph authority.
#[doc(hidden)]
#[must_use = "dropping the guard releases destructive root control"]
pub struct ExportRootExclusion {
    _permit: write_queue::ExportDestructivePermit,
}

/// Nonwaitingly reserve one graph root against a live immutable export cut.
#[doc(hidden)]
pub fn reserve_export_root_exclusion(graph_uri: &str) -> Result<ExportRootExclusion> {
    let normalized = crate::storage::normalize_root_uri(graph_uri)?;
    let identity = crate::storage::write_queue_root_identity(&normalized)?;
    let manager = write_queue::WriteQueueManager::for_root(&identity);
    let permit = manager.try_acquire_export_destructive().ok_or_else(|| {
        OmniError::ResourceLimitExceeded {
            resource: "stream_export_slots".to_string(),
            limit: 1,
            actual: 2,
        }
    })?;
    Ok(ExportRootExclusion { _permit: permit })
}

/// Persisted graph-level property identity carried by each user property's
/// physical Lance field.  Historical consumers compare this authority rather
/// than inferring property lifetime from a Lance field id or field position.
pub(crate) const STABLE_PROPERTY_ID_METADATA_KEY: &str = "omnigraph.stable_property_id";

/// Mutation kind, threaded through the early table-version checks so the
/// engine can apply an op-kind-aware staging policy. This check is not the
/// RFC-022 publish authority: enrolled mutation/load attempts additionally
/// capture an exact branch-wide `WriteTxn`, then revalidate it while holding
/// the root-shared schema → branch → sorted-table gates.
///
/// - `Insert` / `Merge`: skip the strict pre-stage `ensure_expected_version`
///   check because their staged files are reclaimable and the complete prepared
///   attempt is checked later against the exact branch authority. On a
///   pre-effect `ReadSetChanged`, mutation Insert and load Append/Merge discard
///   the whole attempt and reprepare with a bounded retry; they never patch
///   table pins beneath an already-validated plan.
///
/// - `Update` / `Delete`: keep the strict early check because these are
///   read-modify-write effects computed from a pinned image. Enrolled attempts
///   still perform the later branch-wide revalidation; a mismatch is strict
///   `ReadSetChanged` (HTTP 409), not a transparent replay.
///
/// - `SchemaRewrite`: keep the strict early check for overwrite/rewrite effects.
///   An enrolled load Overwrite also uses the exact branch-wide gate and
///   surfaces `ReadSetChanged`; schema apply has its own schema/table protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MutationOpKind {
    Insert,
    Merge,
    Update,
    Delete,
    SchemaRewrite,
}

impl MutationOpKind {
    /// Whether the strict pre-stage `ensure_expected_version` check should
    /// fire for this op kind. See [`MutationOpKind`] for the rationale per
    /// kind.
    pub(crate) fn strict_pre_stage_version_check(self) -> bool {
        match self {
            MutationOpKind::Insert | MutationOpKind::Merge => false,
            MutationOpKind::Update | MutationOpKind::Delete | MutationOpKind::SchemaRewrite => true,
        }
    }
}
