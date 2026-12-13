//! Durable input lifetimes for a merge that may outlive its source HEAD.
//!
//! A native tag roots one exact graph manifest. Its immutable name carries
//! the target publication witness, so a crashed attempt remains protected
//! until the target moves or retires. No table version or graph head changes.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::refs::{BranchContents, Ref, TagContents};
use sha2::{Digest, Sha256};

use super::{CapturedManifestProbe, ManifestCoordinator, Snapshot};
use crate::branch_names::{MERGE_INPUT_PREFIX, encode_head, is_merge_input_tag};
pub use crate::branch_names::{MergeInputOwner, merge_input_owner};
use crate::cleanup_release::{CleanupRelease, ReleaseSnapshot};
use crate::commit_graph::{CommitGraph, GraphCommit, HistoryCache};
use crate::error::{OmniError, Result};
use crate::history::{ExtentCache, HistoryRecord};
use crate::legacy::{LegacyAt, RetiredHead};
use crate::staging::StagingWitness;

pub fn incarnation_digest(incarnation: &str) -> String {
    format!("{:x}", Sha256::digest(incarnation.as_bytes()))
}

/// Where the head of a pinned manifest version is read: the rows of the
/// version, or the record the legacy history of an upgraded root holds for it.
enum PinnedHead {
    Manifest,
    Legacy(Box<HistoryRecord>),
}

/// Exact native manifest coordinates and their reduced graph snapshot.
pub struct PinnedGraphManifest {
    pub dataset: Dataset,
    pub snapshot: Snapshot,
    head: PinnedHead,
}

impl PinnedGraphManifest {
    /// The commit graph of the head this manifest version holds, over the
    /// settled commits `history` has read.
    pub async fn commit_graph(
        &self,
        root_uri: &str,
        history: &HistoryCache,
    ) -> Result<CommitGraph> {
        let (head, buffer, registry) = match &self.head {
            PinnedHead::Manifest => {
                let rows = crate::state::read_manifest_rows_projected(&self.dataset).await?;
                (rows.head, rows.buffer, Some(rows.registry))
            }
            PinnedHead::Legacy(record) => (record.commit.clone(), Default::default(), None),
        };
        let graph = CommitGraph::from_head(
            root_uri,
            self.dataset.session(),
            head,
            buffer.commits(),
            history.clone(),
        );
        Ok(match registry {
            Some(registry) => graph.with_registry(Arc::new(registry), &self.dataset),
            None => graph,
        })
    }

    /// Open graph contents from an exact native dataset version already captured.
    pub async fn from_dataset(root_uri: &str, dataset: Dataset) -> Result<Self> {
        let located = crate::legacy::at_version(
            root_uri,
            &dataset.session(),
            &ExtentCache::default(),
            &dataset,
        )
        .await?;
        let Some(located) = located else {
            let native = dataset.manifest().branch.clone();
            let mut snapshot = ManifestCoordinator::snapshot_from_state(
                root_uri,
                super::read_manifest_state(&dataset).await?,
                dataset.session(),
            );
            snapshot.graph_branch = native
                .as_deref()
                .map(crate::branch_names::logical_branch_name)
                .map(str::to_string);
            snapshot.native_branch = native;
            return Ok(Self {
                dataset,
                snapshot,
                head: PinnedHead::Manifest,
            });
        };
        let version = dataset.version().version;
        let record = located.served(dataset.manifest().branch.as_deref(), version)?;
        Self::legacy(root_uri, dataset, record)
    }

    fn legacy(root_uri: &str, dataset: Dataset, record: HistoryRecord) -> Result<Self> {
        let snapshot = record.snapshot_as(
            root_uri,
            dataset.version().version,
            dataset.manifest().branch.as_deref(),
            &dataset.session(),
        )?;
        Ok(Self {
            dataset,
            snapshot,
            head: PinnedHead::Legacy(Box::new(record)),
        })
    }
}

impl CapturedManifestProbe {
    /// Resolve the latest main manifest from storage through this handle's
    /// Lance store and commit handler, including when captured on another branch.
    pub async fn current_cleanup_release(&self) -> Result<CleanupRelease> {
        let main = self
            .dataset
            .checkout_version(Ref::Version(None, None))
            .await
            .map_err(OmniError::storage)?;
        CleanupRelease::read(&main).await
    }

    pub fn dataset(&self) -> &Dataset {
        &self.dataset
    }
}

/// A cancellation can leave these tags behind. Cleanup uses the immutable
/// owner witness, never age, to release that abandoned protection.
pub struct MergeInputGuard {
    dataset: Dataset,
    owner: MergeInputOwner,
    acknowledged_names: Vec<String>,
}

impl MergeInputGuard {
    pub fn new(dataset: &Dataset, witness: &StagingWitness) -> Self {
        Self {
            dataset: dataset.clone(),
            owner: MergeInputOwner {
                incarnation_digest: incarnation_digest(witness.branch_incarnation()),
                graph_head: witness.graph_head().map(str::to_string),
            },
            acknowledged_names: Vec::new(),
        }
    }

    pub async fn pin(&mut self, snapshot: &ReleaseSnapshot) -> Result<()> {
        let name = format!(
            "{MERGE_INPUT_PREFIX}{}_{}_{}",
            self.owner.incarnation_digest,
            encode_head(self.owner.graph_head.as_deref()),
            crate::dst_ids::new_ulid(),
        );
        self.dataset
            .tags()
            .create(&name, snapshot.physical_version())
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
    if crate::migrations::guard_stamp(dataset)? < crate::migrations::CLEANUP_RELEASE_STAMP {
        return Ok(dataset
            .tags()
            .list()
            .await
            .map_err(OmniError::storage)?
            .into_iter()
            .collect());
    }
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
pub async fn open_exact_manifest_version(
    manifest: &Dataset,
    native: Option<&str>,
    version: u64,
) -> Result<Dataset> {
    let dataset = manifest
        .checkout_version(Ref::Version(native.map(str::to_owned), Some(version)))
        .await
        .map_err(OmniError::storage)?;
    let body = dataset.manifest().version;
    if body != version {
        return Err(OmniError::manifest_internal(format!(
            "__manifest version {version} holds a manifest of version {body}"
        )));
    }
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
        let dataset =
            open_exact_manifest_version(&self.dataset, tag.branch.as_deref(), tag.version).await?;
        PinnedGraphManifest::from_dataset(root_uri, dataset).await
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

/// Retired lifetimes known from the native marker or its immutable archive.
/// A converter also needs a native address to open each historical tree.
pub struct RetiredManifestBranches {
    pub contents: HashMap<String, BranchContents>,
    pub first_archive_without_ref: Option<String>,
}

pub async fn retired_manifest_branch_inventory(
    dataset: &Dataset,
) -> Result<RetiredManifestBranches> {
    let mut contents =
        crate::branch_control::list_retired_manifest_branch_contents(dataset).await?;
    let mut first_archive_without_ref = None;
    for (name, archive) in crate::branch_control::list_archived_manifest_branches(dataset).await? {
        if let Some(active) = contents.get(&name) {
            if !crate::branch_control::same_branch_contents(active, &archive) {
                return Err(OmniError::manifest_conflict(format!(
                    "retired ref and archive disagree for '{name}'"
                )));
            }
        } else {
            if first_archive_without_ref
                .as_ref()
                .is_none_or(|first| &name < first)
            {
                first_archive_without_ref = Some(name.clone());
            }
            contents.insert(name, archive);
        }
    }
    Ok(RetiredManifestBranches {
        contents,
        first_archive_without_ref,
    })
}

pub async fn retired_manifest_branches(
    dataset: &Dataset,
) -> Result<HashMap<String, BranchContents>> {
    Ok(retired_manifest_branch_inventory(dataset).await?.contents)
}

/// The native names of the retired lifetimes whose trees `main` still names:
/// its retired rows at or above the branch-row stamp, the retired refs and
/// archives below it.
pub async fn retired_native_names(main: &Dataset) -> Result<Vec<String>> {
    if crate::layout::has_branch_rows(main) {
        return Ok(crate::BranchRows::decode(main.manifest())?
            .retired()
            .map(str::to_string)
            .collect());
    }
    Ok(retired_manifest_branches(main).await?.into_keys().collect())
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
        let missing = || {
            OmniError::manifest_not_found(format!(
                "commit '{}' has no matching retained native manifest at version {}",
                commit.graph_commit_id, commit.graph_manifest_version,
            ))
        };
        let origin = ReleaseSnapshot::from_commit(commit)?;
        let dataset = main
            .checkout_version(origin.physical_version())
            .await
            .map_err(|error| {
                if matches!(error, lance::Error::DatasetNotFound { .. }) || error.is_not_found() {
                    missing()
                } else {
                    OmniError::storage(error)
                }
            })?;
        let located = crate::legacy::at_version(
            root_uri,
            &dataset.session(),
            &ExtentCache::default(),
            &dataset,
        )
        .await?;
        let head = match &located {
            None => {
                crate::state::read_manifest_rows_projected(&dataset)
                    .await?
                    .head
            }
            Some(LegacyAt::Exact(record)) => record.commit.clone(),
            Some(LegacyAt::Nearest(_) | LegacyAt::PreGenesis) => return Err(missing()),
        };
        if crate::commit_graph::graph_commit_from_manifest_row(head) != *commit {
            return Err(missing());
        }
        match located {
            Some(LegacyAt::Exact(record)) => PinnedGraphManifest::legacy(root_uri, dataset, record),
            _ => PinnedGraphManifest::from_dataset(root_uri, dataset).await,
        }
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
            let session = dataset.session();
            let (head, buffer, registry) =
                match crate::legacy::retired_head(root_uri, &session, history.objects(), &dataset)
                    .await?
                {
                    RetiredHead::Rows => {
                        let rows = crate::state::read_manifest_rows_projected(&dataset).await?;
                        (rows.head, rows.buffer, Some(rows.registry))
                    }
                    RetiredHead::Commit(head) => (*head, Default::default(), None),
                    RetiredHead::Commitless => continue,
                };
            let graph =
                CommitGraph::from_head(root_uri, session, head, buffer.commits(), history.clone());
            let graph = match registry {
                Some(registry) => graph.with_registry(Arc::new(registry), &dataset),
                None => graph,
            };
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
        let valid = format!(
            "{MERGE_INPUT_PREFIX}{digest}_{}_{nonce}",
            encode_head(Some(head))
        );
        assert_eq!(
            merge_input_owner(&valid)
                .unwrap()
                .unwrap()
                .graph_head
                .as_deref(),
            Some(head)
        );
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
