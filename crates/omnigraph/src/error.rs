//! Public surface of omnigraph_core::error as the engine exposes it.

pub(crate) use omnigraph_core::error::*;
pub use omnigraph_core::error::{
    BranchStartRefusal, CompletionEvidence, FULL_TEXT_REBUILD_COMMAND, INDEX_BUILD_COMMAND,
    ManifestConflictDetails, ManifestError, ManifestErrorKind, MergeConflict, MergeConflictKind,
    OmniError, Result, StorageFailure, StorageFailureKind, format_resource_limit,
};
