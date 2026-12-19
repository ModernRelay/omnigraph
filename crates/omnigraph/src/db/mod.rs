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
pub(crate) mod write_queue;

use crate::error::{OmniError, Result};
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
    RetainedManifestVersions, RunCancellation, SchemaApplyReconciliation, SchemaApplyResult,
    SchemaApplySettlement, SchemaContractDigest, SchemaNonPublicationProof, StagingVerdict,
    TableCeilings, TableCollectionPlan, TableOptimizeOutcome, UnattachedTagRecord,
    UnpublishedManifest, unattached_release_order,
};
pub(crate) use omnigraph::{EarlyRevalidation, WriteAuthorityToken, WriteRevalidation, WriteTxn};
pub(crate) use omnigraph::{
    LogicalBlobValue, RangedExternalBlobs, logical_row_image, row_blob_values,
};
pub(crate) use omnigraph_core::metadata::now_micros;
pub(crate) use schema_state::SchemaContractIdentity;
pub use snapshot::{Snapshot, SnapshotDataset, SnapshotScanner};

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
