//! Table pins and their detached chains (ADR 0067, detached-only tables).
//! Writers stage on the pin (`open_pinned_for_write`) and never promote it;
//! `table_location` and `open_at` resolve a pin's versions.

use crate::db::manifest::DatasetEntry;
use crate::db::omnigraph::Omnigraph;
use crate::error::{OmniError, Result};
use crate::instrumentation::{VersionResolution, open_dataset_to_retain, table_wrapper};
use crate::storage_layer::SnapshotHandle;

/// Where a table's versions live: the dataset root for main, the native
/// branch tree otherwise.
pub(crate) fn table_location(full_path: &str, table_branch: Option<&str>) -> String {
    match table_branch.filter(|branch| *branch != "main") {
        Some(branch) => {
            let mut location = crate::storage::join_uri(full_path, "tree");
            for segment in branch.split('/') {
                location = crate::storage::join_uri(&location, segment);
            }
            location
        }
        None => full_path.to_string(),
    }
}

/// Open the latest version of a table for `cleanup`, whoever wrote it.
pub(crate) async fn open_latest(db: &Omnigraph, location: &str) -> Result<SnapshotHandle> {
    open_dataset_to_retain(
        location,
        VersionResolution::Latest,
        Some(&db.read_caches().session),
        table_wrapper(),
    )
    .await
    .map(SnapshotHandle::new)
}

/// Open one version of a table for `cleanup`, whoever wrote it, or `None` when that
/// version is reclaimed.
pub(crate) async fn open_at(
    db: &Omnigraph,
    location: &str,
    version: u64,
) -> Result<Option<SnapshotHandle>> {
    let session = db.read_caches().session.clone();
    match open_dataset_to_retain(
        location,
        VersionResolution::At(version),
        Some(&session),
        table_wrapper(),
    )
    .await
    {
        Ok(dataset) => Ok(Some(SnapshotHandle::new(dataset))),
        Err(OmniError::HistoricalVersionReclaimed { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

/// Open the pinned base a writer stages on: a held handle costs no request,
/// otherwise one pinned open. The linear HEAD is never consulted; a foreign
/// commit above the pin is the collector's `foreign_versions`, not the
/// writer's.
pub(crate) async fn open_pinned_for_write(
    db: &Omnigraph,
    full_path: &str,
    entry: &DatasetEntry,
) -> Result<SnapshotHandle> {
    let caches = db.read_caches();
    let table_branch = entry.native_dataset_branch.as_deref();
    let location = table_location(full_path, table_branch);
    caches
        .handles
        .get_or_open(
            &entry.dataset_path,
            table_branch,
            entry.published_dataset_version,
            &entry.version_metadata,
            &location,
            Some(&caches.session),
            None,
        )
        .await
        .map(|pin| SnapshotHandle::new(pin.into_dataset()))
}
