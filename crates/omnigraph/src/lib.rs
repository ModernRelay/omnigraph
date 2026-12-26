// Lance 6's trait surface (heavier futures/streams nesting around the
// staged-write API in `storage_layer.rs`) pushes us past the default
// trait-resolution recursion limit of 128 on Linux builds. Raising to
// 256 here is the upstream-suggested fix from rustc itself
// ("consider increasing the recursion limit"). macOS happens to short-
// circuit before tripping the limit; CI on Linux does not. Revisit if
// future Lance bumps stop needing this.
#![recursion_limit = "256"]

pub(crate) mod blob;
pub(crate) use omnigraph_core::branch_control;
use omnigraph_core::branch_names;
pub mod catalogue;
pub mod changes;
#[cfg(test)]
mod core_tests;
pub mod db;
#[cfg(test)]
#[path = "../../omnigraph-formats/tests/specimen/mod.rs"]
mod specimen;
#[cfg(feature = "dst")]
pub use omnigraph_core::dst_clock;
#[cfg(not(feature = "dst"))]
pub(crate) use omnigraph_core::dst_clock;
#[cfg(feature = "dst")]
pub use omnigraph_core::dst_gate;
#[cfg(not(feature = "dst"))]
pub(crate) use omnigraph_core::dst_gate;
#[cfg(feature = "dst")]
pub use omnigraph_core::dst_ids;
#[cfg(not(feature = "dst"))]
pub(crate) use omnigraph_core::dst_ids;
/// Each analyzer profile's measured fingerprints in this engine: with the
/// certificate format, the terms of the storage format a frozen benchmark
/// fixture is keyed by (ADR 0039 §Fixture), beside the internal schema version
/// it writes, since a full-text index certificate records them.
pub use omnigraph_core::fts_analysis::measured as fts_measured_analysis;
/// The format of the full-text index certificate this engine writes.
pub use omnigraph_core::fts_compat::CERTIFICATE_FORMAT_VERSION as FTS_CERTIFICATE_FORMAT_VERSION;
#[cfg(feature = "dst")]
pub mod catalog_format;
pub mod embedding;
pub(crate) mod engine;
pub mod error;
pub(crate) mod exec;
pub mod graph_index;
#[cfg(feature = "dst")]
pub mod graph_log;
#[cfg(test)]
pub(crate) use omnigraph_core::handle_cache;
pub mod instrumentation;
pub(crate) use omnigraph_core::lance_access;
pub(crate) use omnigraph_core::lance_commit;
pub(crate) use omnigraph_core::{dataset_index, staging};
pub mod loader;
pub(crate) mod ordered_cursor;
#[cfg(feature = "dst")]
pub mod publisher_seam;
#[cfg(feature = "dst")]
pub mod reader_seam;
pub(crate) mod runtime_cache;
pub mod seams;
pub mod session;
pub mod storage;
pub(crate) mod storage_layer;
pub(crate) mod table_store;
pub(crate) mod validate;

pub use blob::{
    BLOB_READ_RANGE_MAX_BYTES, BLOB_WRITE_MAX_BYTES, BLOB_WRITE_PAYLOAD_RESOURCE, BlobCell,
    BlobContent, BlobEtag, BlobPrecondition, BlobRead, BlobReader, BlobWriteOutcome,
    EXTERNAL_BLOB_URI_MAX_BYTES, ExternalBlobBase, ExternalBlobExecutionScope, ExternalBlobPolicy,
    ExternalBlobRef, RangedExternalBlob, StorageRootConflict,
};
pub use changes::EntityKind;
pub use omnigraph_compiler::settings;
pub use session::Session;
pub use table_store::{ExternalSourceProbe, IndexCoverage};

/// Result of one mutation together with the exact commit published by it.
/// `commit` is absent when the mutation changed no entities and published nothing.
#[derive(Debug, Clone)]
pub struct MutationReceipt {
    pub result: omnigraph_compiler::result::MutationResult,
    pub commit: Option<db::GraphCommit>,
    /// The branch the write addressed: the request branch, or on a child
    /// unattached write the recorded target its base inherits (`"main"` for
    /// main).
    pub branch: String,
    /// The planner's document per table the write validated, in table order;
    /// empty when the mutation staged nothing.
    pub plans: Vec<omnigraph_planner::explain::Explain>,
    /// The base the request named for `branch`, whether or not it was read.
    pub base_branch: Option<String>,
    /// True when this mutation created `branch` from `base_branch`.
    pub branch_created: bool,
}

// DST seam: registry access for the harness's Lance-realm fault injector.
// Mutable process-wide authority, so it exists only under the `dst`
// feature — and doc(hidden), unlike the documented dst_* seam modules:
// the modules are the designed test API, this re-export is raw internal
// authority kept greppable but out of the docs.
#[cfg(feature = "dst")]
#[doc(hidden)]
pub use lance_access::store_registry as dst_lance_store_registry;

/// How many times a manifest request with an ambiguous answer is re-issued;
/// see `omnigraph_core::manifest_request`.
#[cfg(feature = "dst")]
pub fn manifest_request_reissues() -> usize {
    omnigraph_core::manifest_request::CONDITIONAL_REQUEST_REISSUES as usize
}

/// The Lance-realm object-store seam; see `lance_access::object_store_seam`.
#[cfg(feature = "dst")]
pub use lance_access::object_store_seam;
