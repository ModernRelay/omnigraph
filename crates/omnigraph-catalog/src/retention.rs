//! Durable input lifetimes for a merge that may outlive its source HEAD.
//!
//! A native tag roots one exact graph manifest. Its immutable name carries
//! the target publication witness, so a crashed attempt remains protected
//! until the target moves or retires. No table version or graph head changes.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::refs::{Ref, TagContents};
use sha2::{Digest, Sha256};

use super::{CapturedManifestProbe, ManifestCoordinator, Snapshot};
use crate::branch_names::{MERGE_INPUT_PREFIX, encode_head, is_merge_input_tag};
pub use crate::branch_names::{MergeInputOwner, merge_input_owner};
use crate::cleanup_release::{CleanupRelease, ReleaseSnapshot};
use crate::commit_graph::{CommitGraph, GraphCommit, HistoryCache};
use crate::error::{OmniError, Result};
use crate::reader_seam::{ManifestRowsReader, OnBranch};
use crate::staging::StagingWitness;

pub fn incarnation_digest(incarnation: &str) -> String {
    format!("{:x}", Sha256::digest(incarnation.as_bytes()))
}

/// Exact native manifest coordinates and their reduced graph snapshot. The
/// anchor dataset stays inside: a caller reads the number and the branch.
pub struct PinnedGraphManifest {
    dataset: Dataset,
    pub snapshot: Snapshot,
    /// The number the rows are read at: the dataset's version on the chain,
    /// the commit's position under the log, where the dataset is its anchor.
    at: u64,
    /// The reader of the graph this manifest was opened from.
    reader: Arc<dyn ManifestRowsReader>,
}

impl PinnedGraphManifest {
    /// The number this manifest's rows are read at.
    pub fn number(&self) -> u64 {
        self.at
    }

    /// The native ref of the branch the anchor is checked out on; `None` on main.
    pub fn native_branch(&self) -> Option<&str> {
        self.dataset.manifest().branch.as_deref()
    }

    /// The commit graph of the head this manifest version holds, over the
    /// settled commits `history` has read.
    pub async fn commit_graph(
        &self,
        root_uri: &str,
        history: &HistoryCache,
    ) -> Result<CommitGraph> {
        let rows = self.reader.rows_projected(&self.dataset, self.at).await?;
        let graph = CommitGraph::from_head(
            root_uri,
            self.dataset.session(),
            rows.head,
            rows.buffer.commits(),
            history.clone(),
        );
        Ok(graph.with_registry(Arc::new(rows.registry), &self.dataset, &self.reader))
    }

    /// Open graph contents from an exact native dataset version already
    /// captured, read through `reader`, its graph's.
    pub(crate) async fn from_dataset(
        root_uri: &str,
        dataset: Dataset,
        reader: &Arc<dyn ManifestRowsReader>,
    ) -> Result<Self> {
        let at = dataset.version().version;
        Self::from_resolved(root_uri, dataset, at, reader).await
    }

    /// [`Self::from_dataset`] at the number `at` a commit resolved to: under
    /// the log its position, read over `dataset`, the entry's anchor.
    async fn from_resolved(
        root_uri: &str,
        dataset: Dataset,
        at: u64,
        reader: &Arc<dyn ManifestRowsReader>,
    ) -> Result<Self> {
        let native = dataset.manifest().branch.clone();
        let state = match at == dataset.version().version {
            true => super::read_manifest_state(&dataset).await?,
            false => reader
                .rows_projected(&dataset, at)
                .await?
                .state(at, native.as_deref())?,
        };
        let mut snapshot =
            ManifestCoordinator::snapshot_from_state(root_uri, state, dataset.session());
        snapshot.graph_branch = native
            .as_deref()
            .map(crate::branch_names::logical_branch_name)
            .map(str::to_string);
        snapshot.native_branch = native;
        Ok(Self {
            dataset,
            snapshot,
            at,
            reader: Arc::clone(reader),
        })
    }
}

impl CapturedManifestProbe {
    /// Resolve the latest main manifest from storage through this handle's
    /// Lance store and commit handler, including when captured on another branch.
    pub async fn current_cleanup_release(&self) -> Result<CleanupRelease> {
        let main = crate::branch_base::checkout(&self.dataset, Ref::Version(None, None))
            .await
            .map_err(OmniError::storage)?;
        CleanupRelease::read(&main).await
    }

    /// The guard that pins a merge's inputs on this handle's graph, owned by
    /// the target's `witness`.
    pub fn merge_input_guard(&self, witness: &StagingWitness) -> MergeInputGuard {
        MergeInputGuard::new(&self.dataset, witness, Arc::clone(&self.selection.reader))
    }
}

/// A cancellation can leave these tags behind. Cleanup uses the immutable
/// owner witness, never age, to release that abandoned protection.
pub struct MergeInputGuard {
    dataset: Dataset,
    owner: MergeInputOwner,
    acknowledged_names: Vec<String>,
    /// The reader of the graph `dataset` belongs to.
    reader: Arc<dyn ManifestRowsReader>,
}

fn merge_input_name(owner: &MergeInputOwner, nonce: ulid::Ulid) -> Result<String> {
    omnigraph_formats::catalog::merge_input_tag::FORMAT
        .select(
            omnigraph_formats::Purpose("merge"),
            omnigraph_formats::catalog::merge_input_tag::V1,
        )
        .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
    Ok(format!(
        "{MERGE_INPUT_PREFIX}{}_{}_{}",
        owner.incarnation_digest,
        encode_head(owner.graph_head.as_deref()),
        nonce,
    ))
}

impl MergeInputGuard {
    pub(crate) fn new(
        dataset: &Dataset,
        witness: &StagingWitness,
        reader: Arc<dyn ManifestRowsReader>,
    ) -> Self {
        Self {
            dataset: dataset.clone(),
            owner: MergeInputOwner {
                incarnation_digest: incarnation_digest(witness.branch_incarnation()),
                graph_head: witness.graph_head().map(str::to_string),
            },
            acknowledged_names: Vec::new(),
            reader,
        }
    }

    pub async fn pin(&mut self, snapshot: &ReleaseSnapshot) -> Result<()> {
        let name = merge_input_name(&self.owner, crate::dst_ids::new_ulid())?;
        let native = match snapshot.physical_version() {
            Ref::Version(native, _) => native,
            Ref::VersionNumber(_) | Ref::Tag(_) => None,
        };
        let on = OnBranch::native(native.as_deref());
        let pinned = match self.reader.locate(on, snapshot.version).await? {
            Some(positioned) => Ref::Version(
                positioned.dataset.manifest().branch.clone(),
                Some(positioned.dataset.version().version),
            ),
            None => snapshot.physical_version(),
        };
        self.dataset
            .tags()
            .create(&name, pinned)
            .await
            .map_err(OmniError::storage)?;
        self.acknowledged_names.push(name);
        Ok(())
    }

    pub async fn release(&self) -> Result<()> {
        release_merge_input_tags(&self.dataset, &self.acknowledged_names).await
    }

    /// The tags this guard created, in creation order.
    pub fn tag_names(&self) -> &[String] {
        &self.acknowledged_names
    }
}

/// Delete only nonce-owned, immutable engine tags. No existence HEAD is
/// necessary: absence is the idempotent completed release outcome.
pub async fn release_merge_input_tags(dataset: &Dataset, names: &[String]) -> Result<()> {
    let root = dataset
        .branch_location()
        .find_main()
        .map_err(OmniError::storage)?;
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    for name in names {
        if !is_merge_input_tag(name) {
            return Err(OmniError::manifest_internal(
                "refusing to release an unowned native tag",
            ));
        }
        if let Err(error) = store
            .delete(&lance::dataset::refs::tag_path(&root.path, name))
            .await
            && !error.is_not_found()
        {
            return Err(OmniError::storage(error));
        }
    }
    Ok(())
}

/// The names of main's `__manifest` native tags from one directory listing,
/// no tag opened. Lance's `tags().list()` reads every tag's contents before
/// returning, so a reader that needs a few tags selects names here and reads
/// only those with [`read_native_tag`].
pub async fn list_native_tag_names(dataset: &Dataset) -> Result<Vec<String>> {
    let root = dataset
        .branch_location()
        .find_main()
        .map_err(OmniError::storage)?;
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let files = store
        .read_dir(lance::dataset::refs::base_tags_path(&root.path))
        .await
        .map_err(OmniError::storage)?;
    let mut names: Vec<String> = files
        .iter()
        .filter_map(|file| file.strip_suffix(".json"))
        .map(str::to_string)
        .collect();
    names.sort();
    Ok(names)
}

/// One native tag's contents by name, one object read; `None` when the tag
/// is gone, since a listing races a release.
pub async fn read_native_tag(dataset: &Dataset, name: &str) -> Result<Option<TagContents>> {
    let root = dataset
        .branch_location()
        .find_main()
        .map_err(OmniError::storage)?;
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    match TagContents::from_path(&lance::dataset::refs::tag_path(&root.path, name), &store).await {
        Ok(tag) => Ok(Some(tag)),
        Err(lance::Error::RefNotFound { .. }) => Ok(None),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(OmniError::storage(error)),
    }
}

/// Lance's tag listing materializes every tag body. For a release, bound the
/// names and stored bytes while listing, before opening any body. Reading
/// exactly the listed ranges also bounds a read racing a replaced user tag.
async fn manifest_tag_contents(dataset: &Dataset) -> Result<BTreeMap<String, TagContents>> {
    crate::migrations::guard_stamp(dataset)?;
    let root = dataset
        .branch_location()
        .find_main()
        .map_err(OmniError::storage)?;
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let directory = lance::dataset::refs::base_tags_path(&root.path);
    let prefix = format!("{directory}/");
    let mut listing = store.list(Some(directory));
    let mut bytes = 0_u64;
    let mut listed = Vec::new();
    while let Some(object) = listing.try_next().await.map_err(OmniError::storage)? {
        let Some(name) = object
            .location
            .as_ref()
            .strip_prefix(&prefix)
            .and_then(|path| path.strip_suffix(".json"))
            .filter(|path| !path.contains('/'))
        else {
            continue;
        };
        bytes = bytes
            .saturating_add(name.len() as u64)
            .saturating_add(object.size);
        let limit = crate::cleanup_release::MAX_CLEANUP_RELEASE_BYTES as u64;
        if bytes > limit {
            return Err(OmniError::resource_limit(
                "cleanup_tag_inventory_bytes",
                limit,
                bytes,
            ));
        }
        listed.push((name.to_owned(), object.location, object.size as usize));
    }
    futures::stream::iter(listed)
        .map(|(name, path, size)| {
            let store = &store;
            async move {
                let reader = store
                    .open_with_size(&path, size)
                    .await
                    .map_err(OmniError::storage)?;
                let body = reader
                    .get_range(0..size)
                    .await
                    .map_err(|error| OmniError::storage(error.into()))?;
                let tag = serde_json::from_slice(&body).map_err(|error| {
                    OmniError::manifest_conflict(format!("invalid native tag '{name}': {error}"))
                })?;
                Ok((name, tag))
            }
        })
        .buffer_unordered(10)
        .try_collect()
        .await
}

/// Open the exact physical version that supplies a retained root. Lance
/// verifies the manifest's branch, but its body can carry another version.
pub(crate) async fn open_exact_manifest_version(
    manifest: &Dataset,
    native: Option<&str>,
    version: u64,
) -> Result<Dataset> {
    let dataset = crate::branch_base::checkout(manifest, (native, Some(version)))
        .await
        .map_err(OmniError::storage)?;
    let body = dataset.manifest().version;
    if body != version {
        return Err(OmniError::manifest_internal(format!(
            "__manifest version {version} holds a manifest of version {body}"
        )));
    }
    crate::migrations::guard_stamp(&dataset)?;
    Ok(dataset)
}

/// One immutable inventory boundary around all graph snapshots a collector
/// combines. User tags may be updated, so both names and contents must match.
pub struct ManifestTagInventory {
    dataset: Dataset,
    pub tags: BTreeMap<String, TagContents>,
}

impl ManifestTagInventory {
    pub async fn capture(dataset: &Dataset) -> Result<Self> {
        let tags = manifest_tag_contents(dataset).await?;
        for name in tags.keys() {
            merge_input_owner(name)?;
            crate::branch_names::unpublished_tag_commit_id(name)?;
            crate::branch_names::unattached_tag_parts(name)?;
        }
        Ok(Self {
            dataset: dataset.clone(),
            tags,
        })
    }

    pub(crate) fn dataset(&self) -> &Dataset {
        &self.dataset
    }

    pub async fn snapshot(&self, tag: &TagContents, root_uri: &str) -> Result<PinnedGraphManifest> {
        let reader = crate::reader_seam::reader(root_uri, &self.dataset.session());
        let dataset =
            open_exact_manifest_version(&self.dataset, tag.branch.as_deref(), tag.version).await?;
        PinnedGraphManifest::from_dataset(root_uri, dataset, &reader).await
    }

    pub async fn validate(&self) -> Result<()> {
        let current = manifest_tag_contents(&self.dataset).await?;
        let matches = current.len() == self.tags.len()
            && self.tags.iter().all(|(name, old)| {
                current.get(name).is_some_and(|new| {
                    old.branch == new.branch
                        && old.version == new.version
                        && old.manifest_size == new.manifest_size
                        && old.created_at == new.created_at
                        && old.updated_at == new.updated_at
                        && old.metadata == new.metadata
                })
            });
        if !matches {
            return Err(OmniError::manifest_conflict(
                "collector native tag inventory changed during capture; retry cleanup",
            ));
        }
        Ok(())
    }
}

/// Native names of the retired lifetimes main still names.
pub async fn retired_native_names(main: &Dataset) -> Result<Vec<String>> {
    Ok(crate::BranchRows::decode(main.manifest())?
        .retired()
        .map(str::to_string)
        .collect())
}

impl ManifestCoordinator {
    /// Open the physical lifetime and version recorded by a published commit.
    /// Test-only: production reads pass the reading handle's control session.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn pinned_graph_commit(
        root_uri: &str,
        commit: &GraphCommit,
    ) -> Result<PinnedGraphManifest> {
        Self::pinned_graph_commit_with_session(
            root_uri,
            commit,
            &crate::lance_access::control_session(),
        )
        .await
    }

    pub async fn pinned_graph_commit_with_session(
        root_uri: &str,
        commit: &GraphCommit,
        session: &Arc<lance::session::Session>,
    ) -> Result<PinnedGraphManifest> {
        let main =
            super::open_manifest_dataset_native_with_session(root_uri, None, session).await?;
        crate::migrations::guard_stamp(&main)?;
        let missing = || {
            OmniError::manifest_not_found(format!(
                "commit '{}' has no matching retained native manifest at version {}",
                commit.graph_commit_id, commit.graph_manifest_version,
            ))
        };
        let origin = ReleaseSnapshot::from_commit(commit)?;
        let reader = &crate::reader_seam::reader(root_uri, &main.session());
        let native = match origin.physical_version() {
            Ref::Version(native, _) => native,
            Ref::VersionNumber(_) | Ref::Tag(_) => None,
        };
        let positioned = reader
            .locate(
                OnBranch::native(native.as_deref()),
                commit.graph_manifest_version,
            )
            .await
            .map_err(|error| match error {
                OmniError::HistoricalVersionReclaimed { .. } => missing(),
                error if error.storage_failure().is_some() => missing(),
                error => error,
            })?;
        let (dataset, at) = match positioned {
            Some(positioned) => (positioned.dataset, positioned.at),
            None => {
                let dataset = crate::branch_base::checkout(&main, origin.physical_version())
                    .await
                    .map_err(|error| {
                        if matches!(error, lance::Error::DatasetNotFound { .. })
                            || error.is_not_found()
                        {
                            missing()
                        } else {
                            OmniError::storage(error)
                        }
                    })?;
                let at = dataset.version().version;
                (dataset, at)
            }
        };
        let head = reader.rows_projected(&dataset, at).await?.head;
        if crate::commit_graph::graph_commit_from_manifest_row(head) != *commit {
            return Err(missing());
        }
        PinnedGraphManifest::from_resolved(root_uri, dataset, at, reader).await
    }

    /// The commit graph of every retired branch incarnation by native ref,
    /// over the settled commits `history` has read. Test-only: production
    /// reads pass the reading handle's control session.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn retired_commit_graphs(
        root_uri: &str,
        history: &HistoryCache,
    ) -> Result<Vec<(String, CommitGraph)>> {
        Self::retired_commit_graphs_with_session(
            root_uri,
            history,
            &crate::lance_access::control_session(),
        )
        .await
    }

    /// The commit graph of every retired lifetime whose tree holds a head,
    /// the name retired last first. A retired name whose tree holds no
    /// version, as the delete of a not-ready branch leaves, holds no history
    /// and is passed over.
    pub async fn retired_commit_graphs_with_session(
        root_uri: &str,
        history: &HistoryCache,
        session: &Arc<lance::session::Session>,
    ) -> Result<Vec<(String, CommitGraph)>> {
        let main =
            super::open_manifest_dataset_native_with_session(root_uri, None, session).await?;
        let mut names = retired_native_names(&main).await?;
        names.sort();
        let reader = crate::reader_seam::reader(root_uri, &main.session());
        let mut graphs = Vec::new();
        for native in names.into_iter().rev() {
            let dataset = match crate::layout::checkout_manifest_branch(
                &main,
                &native,
                crate::instrumentation::VersionResolution::Latest,
            )
            .await
            {
                Ok(dataset) => dataset,
                Err(error) if crate::layout::tree_has_no_head(&error) => continue,
                Err(error) => return Err(OmniError::storage(error)),
            };
            let at = reader.opened_at(&dataset).await?;
            let rows = reader.rows_projected(&dataset, at).await?;
            let graph = CommitGraph::from_head(
                root_uri,
                dataset.session(),
                rows.head,
                rows.buffer.commits(),
                history.clone(),
            )
            .with_registry(Arc::new(rows.registry), &dataset, &reader);
            graphs.push((native, graph));
        }
        Ok(graphs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use omnigraph_core::graph_commit_id::HISTORY_BLOCK_SLOTS;

    #[test]
    fn merge_input_tags_require_canonical_authority() {
        let digest = "ab".repeat(32);
        let head = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let nonce = "01ARZ3NDEKTSV4RRFFQ69G5FAW";
        let owner = MergeInputOwner {
            incarnation_digest: digest.clone(),
            graph_head: Some(head.to_owned()),
        };
        let tag = merge_input_name(&owner, nonce.parse().unwrap()).unwrap();
        let valid = String::from_utf8(crate::tests::current_specimen(
            &omnigraph_formats::catalog::merge_input_tag::FORMAT,
            omnigraph_formats::catalog::merge_input_tag::V1,
            "tag.txt",
            tag.as_bytes(),
            "Incarnation digest of 32 ab bytes, head 01ARZ3NDEKTSV4RRFFQ69G5FAV and nonce 01ARZ3NDEKTSV4RRFFQ69G5FAW.",
            "Retention recovers the exact incarnation digest and graph head.",
        )).unwrap();
        assert_eq!(merge_input_owner(&valid).unwrap(), Some(owner));
        let block_head = format!("hb1.{head}.15.{nonce}");
        let block_tag = format!(
            "{MERGE_INPUT_PREFIX}{digest}_{}_{nonce}",
            encode_head(Some(&block_head))
        );
        assert_eq!(
            merge_input_owner(&block_tag)
                .unwrap()
                .unwrap()
                .graph_head
                .as_deref(),
            Some(block_head.as_str())
        );
        for bad in [
            format!(
                "{MERGE_INPUT_PREFIX}{digest}_{}_{nonce}",
                encode_head(Some(&format!("hb1.{head}.{HISTORY_BLOCK_SLOTS}.{nonce}")))
            ),
            valid.replacen(&digest, &digest.to_uppercase(), 1),
            valid.replace(nonce, &nonce.to_lowercase()),
            format!(
                "{MERGE_INPUT_PREFIX}{digest}_{}_{nonce}",
                encode_head(Some("not-a-commit"))
            ),
            format!(
                "{MERGE_INPUT_PREFIX}{digest}_{}_{nonce}",
                encode_head(Some(&head.to_lowercase()))
            ),
            valid.replace("s3031", "s3A31"),
        ] {
            assert!(
                merge_input_owner(&bad).is_err(),
                "accepted malformed ownership: {bad}"
            );
            assert!(!is_merge_input_tag(&bad));
        }
    }
}
