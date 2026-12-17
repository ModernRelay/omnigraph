//! Crash classification for Lance's public native branch controls.
//!
//! Catalog registrations supply the immutable native identity of a graph branch.
//! Its ref and tree remain addressable until dependency-aware cleanup.

use std::collections::HashMap;
use std::future::Future;

use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::refs::{
    BranchContents, BranchIdentifier, branch_contents_path, check_valid_branch,
};
use object_store::ObjectStoreExt;

use crate::error::{OmniError, Result};

const BRANCH_REF_READ_MAX_ATTEMPTS: usize = 3;

/// Retry a read-only branch ref read across Lance's two ref races: a ref
/// deleted between list and read (`NotFound`) and a ref rewritten between
/// `head` and `get_range` (a torn prefix: `Arrow`, or `CorruptFile` mid-char).
async fn read_branch_refs<T, F, Fut>(read: F, raced: fn(&lance::Error) -> bool) -> lance::Result<T>
where
    F: Fn() -> Fut,
    Fut: Future<Output = lance::Result<T>>,
{
    for attempt in 1..BRANCH_REF_READ_MAX_ATTEMPTS {
        match read().await {
            Err(error) if raced(&error) => {
                tracing::debug!(attempt, %error, "branch ref read raced a concurrent ref change; rereading");
                tokio::task::yield_now().await;
            }
            result => return result,
        }
    }
    read().await
}

fn is_torn_ref_read(error: &lance::Error) -> bool {
    matches!(
        error,
        lance::Error::Arrow { .. } | lance::Error::CorruptFile { .. }
    )
}

fn is_raced_ref_read(error: &lance::Error) -> bool {
    matches!(error, lance::Error::NotFound { .. }) || is_torn_ref_read(error)
}

/// List Lance's authoritative named-branch refs through the bounded read-only
/// retry boundary. Relisting is safe: it has no durable effect and does not
/// replay the enclosing graph operation; churn beyond the bound keeps the error.
pub async fn list_branch_contents(dataset: &Dataset) -> Result<HashMap<String, BranchContents>> {
    let root = dataset
        .branch_location()
        .find_main()
        .map_err(OmniError::storage)?;
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    read_branch_refs(
        || async {
            let refs = list_branch_ref_paths(&store, &root.path).await?;
            futures::stream::iter(refs)
                .map(|(name, path)| {
                    let store = &store;
                    async move {
                        let contents = read_ref_contents(store, &path, &name).await?;
                        Ok((name, contents))
                    }
                })
                .buffer_unordered(10)
                .try_collect()
                .await
        },
        is_raced_ref_read,
    )
    .await
    .map_err(OmniError::storage)
}

/// Read one physical ref through the same bounded retry boundary; the caller
/// maps `RefNotFound` to its own public miss.
pub async fn get_branch_contents(dataset: &Dataset, branch: &str) -> lance::Result<BranchContents> {
    check_valid_branch(branch)?;
    let root = dataset.branch_location().find_main()?;
    let store = dataset.object_store(None).await?;
    let path = branch_contents_path(&root.path, branch);
    let (path, store) = (&path, &store);
    read_branch_refs(
        || async move {
            match read_ref_contents(store, path, branch).await {
                Err(lance::Error::NotFound { .. }) => Err(lance::Error::RefNotFound {
                    message: format!("branch {branch} does not exist"),
                }),
                result => result,
            }
        },
        is_raced_ref_read,
    )
    .await
}

/// Read one ref object in a single GET. Lance's `BranchContents::from_path`
/// heads the object for its size, then reads that range. A rewrite between
/// the two requests can produce a partial record. One GET returns one whole
/// object version.
/// A missing identifier or a retired-ref marker is not a current registration.
pub(crate) async fn read_ref_contents(
    store: &lance::io::ObjectStore,
    path: &object_store::path::Path,
    name: &str,
) -> lance::Result<BranchContents> {
    let bytes = store
        .inner
        .get(path)
        .await
        .map_err(lance::Error::from)?
        .bytes()
        .await
        .map_err(lance::Error::from)?;
    let contents: BranchContents = serde_json::from_slice(&bytes)
        .map_err(|error| lance::Error::corrupt_file(path.clone(), error.to_string()))?;
    if contents.identifier == BranchIdentifier::missing_identifier_sentinel()
        || contents
            .metadata
            .contains_key(omnigraph_formats::catalog::RETIRED_BRANCH_KEY)
    {
        return Err(lance::Error::RefConflict {
            message: format!(
                "unsupported native branch metadata for '{name}'. Preserve the graph and use a compatible Omnigraph build."
            ),
        });
    }
    Ok(contents)
}

/// Read one physical ref's exact lifetime identity; same boundary and
/// `RefNotFound` contract as `get_branch_contents`.
pub async fn get_branch_identifier(
    dataset: &Dataset,
    native: &str,
) -> lance::Result<BranchIdentifier> {
    get_branch_contents(dataset, native)
        .await
        .map(|contents| contents.identifier)
}

/// The identity of the ref a dataset handle is checked out on, through the
/// same boundary; every engine read of `Dataset::branch_identifier` goes here.
pub async fn dataset_branch_identifier(dataset: &Dataset) -> lance::Result<BranchIdentifier> {
    match dataset.manifest().branch.as_deref() {
        // `Dataset::branch_identifier` answers main without a read.
        None => Ok(BranchIdentifier::main()),
        Some(native) => get_branch_identifier(dataset, native).await,
    }
}

/// Every native ref name under `_refs/branches/`, live or retired; no ref is
/// read.
pub async fn branch_ref_names(dataset: &Dataset) -> Result<Vec<String>> {
    let root = dataset
        .branch_location()
        .find_main()
        .map_err(OmniError::storage)?;
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    Ok(list_branch_ref_paths(&store, &root.path)
        .await
        .map_err(OmniError::storage)?
        .into_iter()
        .map(|(name, _)| name)
        .collect())
}

/// Preserve each listed path: adapters may expose an encoded slash as a path
/// separator. Lance's native listing skips a listed ref that returns NotFound;
/// complete graph inventories must relist before accepting its disappearance.
async fn list_branch_ref_paths(
    store: &lance::io::ObjectStore,
    root: &object_store::path::Path,
) -> lance::Result<Vec<(String, object_store::path::Path)>> {
    use object_store::path::Path;
    let directory = lance::dataset::refs::base_branches_contents_path(root);
    let mut entries = store.list(Some(directory.clone()));
    let mut refs = Vec::new();
    while let Some(meta) = entries.try_next().await? {
        let Some(parts) = meta.location.prefix_match(&directory) else {
            continue;
        };
        let relative = Path::from_iter(parts);
        let Some(encoded) = relative.as_ref().strip_suffix(".json") else {
            continue;
        };
        let name = Path::from_url_path(encoded).map_err(|error| lance::Error::InvalidRef {
            message: format!("branch ref name '{encoded}' does not decode: {error}"),
        })?;
        refs.push((name.to_string(), meta.location));
    }
    Ok(refs)
}

/// Enumerate physical native lifetimes, including retired graph manifests.
pub async fn list_all_branch_contents(
    dataset: &Dataset,
) -> Result<HashMap<String, BranchContents>> {
    list_branch_contents(dataset).await
}

/// Whether two receipts record the exact same Lance branch history and metadata.
pub fn same_branch_contents(left: &BranchContents, right: &BranchContents) -> bool {
    left.identifier == right.identifier
        && left.parent_branch == right.parent_branch
        && left.parent_version == right.parent_version
        && left.create_at == right.create_at
        && left.manifest_size == right.manifest_size
        && left.metadata == right.metadata
}

/// Install the Lance address of a graph branch from the registration that won
/// main's CAS. Lance's native reservation chooses a new identifier of its own;
/// retrying this projection instead preserves the exact accepted lifetime.
pub async fn install_branch_ref(
    source: &Dataset,
    native: &str,
    parent_version: u64,
    identifier: &BranchIdentifier,
    created_at: u64,
) -> lance::Result<()> {
    if source.version().version != parent_version {
        return Err(lance::Error::invalid_input(
            "branch source differs from its registered version",
        ));
    }
    let store = source.object_store(None).await?;
    let manifest = source.manifest_location();
    let size = match manifest.size {
        Some(size) => size,
        None => store.size(&manifest.path).await?,
    };
    let contents = BranchContents {
        identifier: identifier.clone(),
        parent_branch: source.manifest().branch.clone(),
        parent_version,
        create_at: created_at,
        manifest_size: usize::try_from(size).map_err(|_| {
            lance::Error::invalid_input("branch source manifest size exceeds usize")
        })?,
        metadata: HashMap::new(),
    };
    let path = branch_contents_path(&source.branch_location().find_main()?.path, native);
    if let Err(error) = store
        .put_if_absent(&path, serde_json::to_vec(&contents)?.into())
        .await
    {
        match get_branch_contents(source, native).await {
            Ok(found) if same_branch_contents(&found, &contents) => {}
            Ok(_) => {
                return Err(lance::Error::RefConflict {
                    message: format!("branch ref '{native}' differs from its catalog registration"),
                });
            }
            Err(lance::Error::RefNotFound { .. }) => return Err(error.into()),
            Err(read_error) => return Err(read_error),
        }
    }
    Ok(())
}

/// Delete the ref file of `branch` under `_refs/branches/` and nothing else:
/// the tree stays. An absent ref is done; a failed delete is one only while
/// the ref is still there.
pub async fn unlink_branch_ref(dataset: &Dataset, branch: &str) -> Result<()> {
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let root = dataset
        .branch_location()
        .find_main()
        .map_err(OmniError::storage)?
        .path;
    match store
        .inner
        .delete(&branch_contents_path(&root, branch))
        .await
    {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(error) => match get_branch_contents(dataset, branch).await {
            Err(lance::Error::RefNotFound { .. }) => Ok(()),
            Ok(_) => Err(OmniError::storage(error.into())),
            Err(read_error) => Err(OmniError::storage(read_error)),
        },
    }
}

/// Pinned Lance treats an already-absent target tree as success. OmniGraph
/// still normalizes `RefNotFound` / `NotFound` around the whole call because
/// Lance's branch-contents existence check and delete are separate operations,
/// so a concurrent cleanup can win between them. The live path-descendant
/// precheck remains ours because Lance deliberately retains an ancestor tree
/// while a child branch shares that physical path.
pub async fn force_delete_branch_idempotent(dataset: &mut Dataset, branch: &str) -> Result<()> {
    let branches = list_branch_contents(dataset).await?;
    if let Some(child) = path_descendant(&branches, branch) {
        return Err(OmniError::manifest_conflict(format!(
            "cannot reclaim branch '{branch}' while live branch '{child}' shares its physical \
             Lance path; delete the child branch first"
        )));
    }
    force_delete_branch_tree_unchecked(dataset, branch).await
}

async fn force_delete_branch_tree_unchecked(dataset: &mut Dataset, branch: &str) -> Result<()> {
    match dataset.force_delete_branch(branch).await {
        Ok(()) | Err(lance::Error::RefNotFound { .. }) | Err(lance::Error::NotFound { .. }) => {
            Ok(())
        }
        Err(error) => Err(OmniError::storage(error)),
    }
}

pub fn path_descendant<'a>(
    branches: &'a HashMap<String, BranchContents>,
    branch: &str,
) -> Option<&'a str> {
    let prefix = format!("{branch}/");
    branches
        .keys()
        .map(String::as_str)
        .filter(|candidate| candidate.starts_with(&prefix))
        .min()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use async_trait::async_trait;
    use futures::stream::BoxStream;
    use lance::dataset::{WriteMode, WriteParams};
    use lance::io::WrappingObjectStore;
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
        Result as ObjectStoreResult,
    };

    fn is_branch_ref_directory(path: &Path) -> bool {
        path.filename() == Some("branches")
            && path
                .parent()
                .is_some_and(|parent| parent.filename() == Some("_refs"))
    }

    fn is_target_branch_ref(path: &Path, target_file: &str) -> bool {
        path.filename() == Some(target_file)
            && path
                .parent()
                .is_some_and(|parent| is_branch_ref_directory(&parent))
    }

    /// What one injected read of the target ref observes.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum InjectedRefRead {
        /// The ref is deleted first, so the real read answers `NotFound`: the
        /// delete race.
        DeleteThenRead,
        /// A synthetic `NotFound`; the ref itself stays intact.
        NotFound,
        /// `head` reports two bytes less than the object holds, so the
        /// following `get_range` returns a prefix. Whole-object GETs avoid
        /// this race and never consume the injection.
        StaleHeadSize,
        /// The returned body ends inside the first multibyte UTF-8 character.
        TruncatedBodyMidChar,
        /// A whole-object GET answers the object less its last two bytes:
        /// an unreadable ref for a reader that sends no HEAD.
        TruncatedBody,
    }

    impl InjectedRefRead {
        fn injects_on_head_only(self) -> bool {
            matches!(self, Self::StaleHeadSize)
        }
    }

    #[derive(Debug, Clone)]
    struct VanishingBranchRefFault {
        remaining_failures: Arc<AtomicUsize>,
        injected_failures: Arc<AtomicUsize>,
        branch_lists: Arc<AtomicUsize>,
        read: InjectedRefRead,
        target_file: Arc<str>,
    }

    impl VanishingBranchRefFault {
        fn delete_once(target_file: &str) -> Self {
            Self::new(target_file, 1, InjectedRefRead::DeleteThenRead)
        }

        fn always_not_found(target_file: &str) -> Self {
            Self::new(target_file, usize::MAX, InjectedRefRead::NotFound)
        }

        fn stale_head_size_once(target_file: &str) -> Self {
            Self::new(target_file, 1, InjectedRefRead::StaleHeadSize)
        }

        fn truncated_body_mid_char_once(target_file: &str) -> Self {
            Self::new(target_file, 1, InjectedRefRead::TruncatedBodyMidChar)
        }

        fn new(target_file: &str, failures: usize, read: InjectedRefRead) -> Self {
            Self {
                remaining_failures: Arc::new(AtomicUsize::new(failures)),
                injected_failures: Arc::new(AtomicUsize::new(0)),
                branch_lists: Arc::new(AtomicUsize::new(0)),
                read,
                target_file: Arc::from(target_file),
            }
        }

        fn injected_failures(&self) -> usize {
            self.injected_failures.load(Ordering::SeqCst)
        }

        fn branch_lists(&self) -> usize {
            self.branch_lists.load(Ordering::SeqCst)
        }
    }

    impl WrappingObjectStore for VanishingBranchRefFault {
        fn wrap(&self, _store_prefix: &str, target: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
            Arc::new(VanishingBranchRefStore {
                target,
                fault: self.clone(),
            })
        }

        fn wrap_paginated(
            &self,
            _store_prefix: &str,
            _original: Arc<dyn object_store::list::PaginatedListStore>,
        ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
            // Listings must pass through the fault store and its accounting.
            None
        }
    }

    #[derive(Debug)]
    struct VanishingBranchRefStore {
        target: Arc<dyn ObjectStore>,
        fault: VanishingBranchRefFault,
    }

    impl fmt::Display for VanishingBranchRefStore {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "VanishingBranchRefStore({})", self.target)
        }
    }

    #[async_trait]
    impl ObjectStore for VanishingBranchRefStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            options: PutOptions,
        ) -> ObjectStoreResult<PutResult> {
            self.target.put_opts(location, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            options: PutMultipartOptions,
        ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.target.put_multipart_opts(location, options).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> ObjectStoreResult<GetResult> {
            let targets_ref = is_target_branch_ref(location, &self.fault.target_file)
                && (options.head || !self.fault.read.injects_on_head_only());
            let injected = targets_ref
                && self
                    .fault
                    .remaining_failures
                    .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                        remaining.checked_sub(1)
                    })
                    .is_ok();
            if injected {
                self.fault.injected_failures.fetch_add(1, Ordering::SeqCst);
                match self.fault.read {
                    InjectedRefRead::DeleteThenRead => {
                        self.target.delete(location).await?;
                    }
                    InjectedRefRead::NotFound => {
                        return Err(object_store::Error::NotFound {
                            path: location.to_string(),
                            source: Box::new(std::io::Error::new(
                                std::io::ErrorKind::NotFound,
                                "injected branch-ref deletion race",
                            )),
                        });
                    }
                    InjectedRefRead::StaleHeadSize => {
                        let mut result = self.target.get_opts(location, options).await?;
                        result.meta.size -= 2;
                        return Ok(result);
                    }
                    InjectedRefRead::TruncatedBody | InjectedRefRead::TruncatedBodyMidChar
                        if !options.head =>
                    {
                        let result = self.target.get_opts(location, options).await?;
                        let (meta, range, attributes, extensions) = (
                            result.meta.clone(),
                            result.range.clone(),
                            result.attributes.clone(),
                            result.extensions.clone(),
                        );
                        let bytes = result.bytes().await?;
                        let cut_at = if self.fault.read == InjectedRefRead::TruncatedBodyMidChar {
                            bytes
                                .iter()
                                .position(|b| *b >= 0x80)
                                .expect("multibyte fixture")
                                + 1
                        } else {
                            bytes.len().saturating_sub(2)
                        };
                        let cut = bytes.slice(..cut_at);
                        return Ok(GetResult {
                            payload: object_store::GetResultPayload::Stream(Box::pin(
                                futures::stream::once(async move { Ok(cut) }),
                            )),
                            meta,
                            range,
                            attributes,
                            extensions,
                        });
                    }
                    InjectedRefRead::TruncatedBody | InjectedRefRead::TruncatedBodyMidChar => {}
                }
            }
            self.target.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, ObjectStoreResult<Path>>,
        ) -> BoxStream<'static, ObjectStoreResult<Path>> {
            self.target.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            if prefix.is_some_and(is_branch_ref_directory) {
                self.fault.branch_lists.fetch_add(1, Ordering::SeqCst);
            }
            self.target.list(prefix)
        }

        fn list_with_offset(
            &self,
            prefix: Option<&Path>,
            offset: &Path,
        ) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.target.list_with_offset(prefix, offset)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> ObjectStoreResult<ListResult> {
            if prefix.is_some_and(is_branch_ref_directory) {
                self.fault.branch_lists.fetch_add(1, Ordering::SeqCst);
            }
            self.target.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> ObjectStoreResult<()> {
            self.target.copy_opts(from, to, options).await
        }
    }

    async fn test_dataset(dir: &tempfile::TempDir) -> Dataset {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .unwrap();
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
        let path = dir.path().to_str().unwrap().replace('\\', "/");
        let path_prefix = if path.starts_with('/') { "" } else { "/" };
        let uri = format!("file-object-store://{path_prefix}{path}");
        // forbidden-api-allow: test-only raw Lance fixture for native branch-control truth cells
        Dataset::write(
            reader,
            &uri,
            Some(WriteParams {
                mode: WriteMode::Create,
                auto_cleanup: None,
                skip_auto_cleanup: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn branch_enumeration_relists_after_ref_vanishes_between_list_and_read() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = test_dataset(&dir).await;
        let version = dataset.version().version;
        dataset
            .create_branch("vanish", version, None)
            .await
            .unwrap();
        dataset
            .create_branch("survivor", version, None)
            .await
            .unwrap();

        let fault = Arc::new(VanishingBranchRefFault::delete_once("vanish.json"));
        let wrapped = dataset
            .with_object_store_wrappers(vec![Arc::clone(&fault) as Arc<dyn WrappingObjectStore>]);

        let branches = list_branch_contents(&wrapped).await.unwrap();
        assert!(!branches.contains_key("vanish"));
        assert!(branches.contains_key("survivor"));
        assert_eq!(fault.injected_failures(), 1);
        assert_eq!(fault.branch_lists(), 2);
    }

    #[tokio::test]
    async fn branch_enumeration_stops_after_the_fixed_retry_bound() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = test_dataset(&dir).await;
        let version = dataset.version().version;
        dataset
            .create_branch("feature", version, None)
            .await
            .unwrap();

        let fault = Arc::new(VanishingBranchRefFault::always_not_found("feature.json"));
        let wrapped = dataset
            .with_object_store_wrappers(vec![Arc::clone(&fault) as Arc<dyn WrappingObjectStore>]);

        let error = list_branch_contents(&wrapped)
            .await
            .expect_err("persistent branch churn must escape after the fixed bound");
        assert!(matches!(
            error,
            OmniError::Storage(ref failure)
                if failure.kind == crate::error::StorageFailureKind::NotFound
        ));
        assert_eq!(fault.branch_lists(), BRANCH_REF_READ_MAX_ATTEMPTS);
        assert!(
            fault.injected_failures() >= BRANCH_REF_READ_MAX_ATTEMPTS,
            "every branch-list attempt must observe the injected missing ref"
        );
    }

    #[tokio::test]
    async fn branch_enumeration_relists_after_a_truncated_ref_read() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = test_dataset(&dir).await;
        let version = dataset.version().version;
        dataset
            .create_branch("retiring", version, None)
            .await
            .unwrap();
        dataset
            .create_branch("survivor", version, None)
            .await
            .unwrap();

        let fault = Arc::new(VanishingBranchRefFault::new(
            "retiring.json",
            1,
            InjectedRefRead::TruncatedBody,
        ));
        let wrapped = dataset
            .with_object_store_wrappers(vec![Arc::clone(&fault) as Arc<dyn WrappingObjectStore>]);

        let branches = list_branch_contents(&wrapped).await.unwrap();
        assert!(branches.contains_key("retiring"));
        assert!(branches.contains_key("survivor"));
        assert_eq!(fault.injected_failures(), 1);
        assert_eq!(fault.branch_lists(), 2);
    }

    #[tokio::test]
    async fn branch_get_rereads_after_a_ref_rewrite_between_head_and_get() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = test_dataset(&dir).await;
        let version = dataset.version().version;
        dataset
            .create_branch("retiring", version, None)
            .await
            .unwrap();

        let fault = Arc::new(VanishingBranchRefFault::stale_head_size_once(
            "retiring.json",
        ));
        let wrapped = dataset
            .with_object_store_wrappers(vec![Arc::clone(&fault) as Arc<dyn WrappingObjectStore>]);

        let contents = get_branch_contents(&wrapped, "retiring").await.unwrap();
        assert_eq!(contents.parent_version, version);
        // An exact ref read is one GET of the whole object: it sends no HEAD,
        // so the stale size this fault answers a HEAD with is never observed
        // and the rewrite race between a HEAD and a ranged GET cannot occur.
        assert_eq!(fault.injected_failures(), 0);
    }

    #[tokio::test]
    async fn branch_enumeration_relists_after_a_prefix_cut_inside_a_multibyte_character() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = test_dataset(&dir).await;
        let version = dataset.version().version;
        dataset
            .create_branch("retiring", version, None)
            .await
            .unwrap();
        dataset
            .branches()
            .replace_metadata(
                "retiring",
                HashMap::from([("note".to_string(), "équipe".to_string())]),
            )
            .await
            .unwrap();

        let fault = Arc::new(VanishingBranchRefFault::truncated_body_mid_char_once(
            "retiring.json",
        ));
        let wrapped = dataset
            .with_object_store_wrappers(vec![Arc::clone(&fault) as Arc<dyn WrappingObjectStore>]);

        let branches = list_branch_contents(&wrapped).await.unwrap();
        assert_eq!(branches["retiring"].metadata["note"], "équipe");
        assert_eq!(fault.injected_failures(), 1);
        assert_eq!(fault.branch_lists(), 2);
    }

    #[tokio::test]
    async fn branch_identifier_rereads_after_a_ref_rewrite_between_head_and_get() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = test_dataset(&dir).await;
        let version = dataset.version().version;
        dataset
            .create_branch("retiring", version, None)
            .await
            .unwrap();
        let expected = dataset.branches().get("retiring").await.unwrap().identifier;

        let fault = Arc::new(VanishingBranchRefFault::stale_head_size_once(
            "retiring.json",
        ));
        let wrapped = dataset
            .with_object_store_wrappers(vec![Arc::clone(&fault) as Arc<dyn WrappingObjectStore>]);

        let identifier = get_branch_identifier(&wrapped, "retiring").await.unwrap();
        assert_eq!(identifier, expected);
        // One GET, no HEAD: the stale-size answer is never requested.
        assert_eq!(fault.injected_failures(), 0);
    }

    /// Replaying a lost create-only receipt can adopt exactly the projection
    /// of the row that already landed, without overwriting a differing ref.
    #[tokio::test]
    async fn replay_branch_ref_requires_the_original_catalog_registration() {
        let dir = tempfile::tempdir().unwrap();
        let source = test_dataset(&dir).await;
        let version = source.version().version;
        let id = BranchIdentifier::new(&BranchIdentifier::main(), version);
        let created_at = 100;
        let name = "feature";
        install_branch_ref(&source, name, version, &id, created_at)
            .await
            .unwrap();
        let original = get_branch_contents(&source, name).await.unwrap();
        install_branch_ref(&source, name, version, &id, created_at)
            .await
            .unwrap();
        let other_id = BranchIdentifier::new(&BranchIdentifier::main(), version);
        for (id, time) in [(&other_id, created_at), (&id, created_at + 1)] {
            let error = install_branch_ref(&source, name, version, id, time)
                .await
                .unwrap_err();
            assert!(matches!(error, lance::Error::RefConflict { .. }), "{error}");
        }
        assert!(same_branch_contents(
            &original,
            &get_branch_contents(&source, name).await.unwrap()
        ));
    }

    #[tokio::test]
    async fn refuses_obsolete_ref_metadata_without_interpreting_it_as_authority() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = test_dataset(&dir).await;
        let version = dataset.version().version;
        dataset
            .create_branch("feature", version, None)
            .await
            .unwrap();
        let mut metadata = HashMap::new();
        metadata.insert(
            omnigraph_formats::catalog::RETIRED_BRANCH_KEY.to_string(),
            "{}".to_string(),
        );
        dataset
            .branches()
            .replace_metadata("feature", metadata)
            .await
            .unwrap();
        let error = get_branch_contents(&dataset, "feature").await.unwrap_err();
        assert!(matches!(error, lance::Error::RefConflict { .. }), "{error}");
        assert!(list_branch_contents(&dataset).await.is_err());
    }

    #[tokio::test]
    async fn force_reclaim_reports_lexically_first_live_physical_path_child() {
        let dir = tempfile::tempdir().unwrap();
        let mut dataset = test_dataset(&dir).await;
        let version = dataset.version().version;
        dataset
            .create_branch("feature/zeta", version, None)
            .await
            .unwrap();
        dataset
            .create_branch("feature/alpha", version, None)
            .await
            .unwrap();
        dataset
            .create_branch("feature", version, None)
            .await
            .unwrap();

        let error = force_delete_branch_idempotent(&mut dataset, "feature")
            .await
            .expect_err("ancestor reclaim must not report success while a path-child is live");
        assert!(error.to_string().contains("feature/alpha"));
        assert!(
            dataset
                .list_branches()
                .await
                .unwrap()
                .contains_key("feature"),
            "preflight refusal must preserve ancestor authority"
        );
    }
}
