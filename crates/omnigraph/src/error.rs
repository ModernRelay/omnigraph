//! Public surface of omnigraph_core::error as the engine exposes it.

pub(crate) use omnigraph_core::error::*;
pub use omnigraph_core::error::{
    BranchStartRefusal, CompletionEvidence, FULL_TEXT_REBUILD_COMMAND, INDEX_BUILD_COMMAND,
    LOAD_SOURCE_BYTES_RESOURCE, ManifestConflictDetails, ManifestError, ManifestErrorKind,
    MergeConflict, MergeConflictKind, OmniError, Result, StorageFailure, StorageFailureKind,
    resource_limit_origin,
};
