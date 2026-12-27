use std::sync::Arc;

use lance::Dataset;
use lance::dataset::refs::BranchIdentifier;
#[cfg(any(test, feature = "test-util"))]
use lance_namespace::Error as LanceNamespaceError;

use crate::error::{OmniError, Result};
use crate::instrumentation::VersionResolution;
use crate::storage::{join_uri, storage_kind_for_uri};

use super::TableIdentity;

pub(crate) use crate::branch_base::MANIFEST_DIR;
const HISTORY_DIR: &str = "__history";
/// Whether a failed checkout of a tree's latest version found no version
/// under its `_versions/`: Lance answers that listing with `NotFound`, and a
/// version it listed whose manifest object is missing with `DatasetNotFound`.
pub(crate) fn tree_never_written(error: &lance::Error) -> bool {
    matches!(error, lance::Error::NotFound { .. })
}

/// Whether a failed checkout leaves a delete no head to end with a tombstone:
/// a tree never written, or a listed version whose manifest object is gone.
pub(crate) fn tree_has_no_head(error: &lance::Error) -> bool {
    tree_never_written(error) || matches!(error, lance::Error::DatasetNotFound { .. })
}

/// A failed read of the tree a live row names (ADR "Branch existence in the
/// catalog" §Readers): no version under its `_versions/` is the not-ready
/// verdict, a row whose create wrote no tree; the rest is the read's own.
pub(crate) fn branch_tree_error(error: lance::Error, branch: &str) -> OmniError {
    match tree_never_written(&error) {
        true => OmniError::BranchNotReady {
            branch: branch.to_string(),
        },
        false => OmniError::storage(error),
    }
}

/// A missing known version is a storage miss. A new branch may still lack a tree.
pub(crate) fn branch_open_error(
    main: &Dataset,
    resolution: VersionResolution,
    error: lance::Error,
    branch: &str,
) -> OmniError {
    if let Err(error) = crate::migrations::guard_stamp(main) {
        return error;
    }
    match resolution {
        VersionResolution::Latest => branch_tree_error(error, branch),
        VersionResolution::At(_) => OmniError::storage(error),
    }
}

pub fn manifest_uri(root: &str) -> String {
    format!("{}/{}", root.trim_end_matches('/'), MANIFEST_DIR)
}

/// The graph root of a `__manifest` dataset: its URI less `__manifest` and,
/// on a branch, less `tree/<native>` after it; `None` for another dataset.
#[cfg(test)]
pub(crate) fn graph_root_of(dataset: &Dataset) -> Option<String> {
    let uri = dataset.uri().trim_end_matches('/');
    let marker = format!("/{MANIFEST_DIR}");
    let at = uri.rfind(&marker)?;
    let rest = &uri[at + marker.len()..];
    (rest.is_empty() || rest.starts_with("/tree/")).then(|| uri[..at].to_string())
}

/// The `__history` dataset of the graph at `root`, a sibling of `__manifest`
/// that every graph branch shares.
pub fn history_uri(root: &str) -> String {
    format!("{}/{}", root.trim_end_matches('/'), HISTORY_DIR)
}

/// Resolve a logical graph branch to its live native manifest ref.
pub(crate) fn resolve_native_manifest_branch(dataset: &Dataset, logical: &str) -> Result<String> {
    crate::BranchRows::decode(dataset.manifest())?
        .by_logical(logical)
        .map(|row| row.native.clone())
        .ok_or_else(|| OmniError::BranchNotFound {
            branch: logical.to_string(),
        })
}

#[cfg(any(test, feature = "test-util"))]
pub async fn open_manifest_dataset(root_uri: &str, branch: Option<&str>) -> Result<Dataset> {
    let control_session = crate::lance_access::control_session();
    open_manifest_dataset_with_session(root_uri, branch, &control_session).await
}

pub async fn open_manifest_dataset_with_session(
    root_uri: &str,
    branch: Option<&str>,
    control_session: &Arc<lance::session::Session>,
) -> Result<Dataset> {
    open_manifest_branch(root_uri, branch, VersionResolution::Latest, control_session).await
}

/// [`open_manifest_dataset_with_session`] keeping the main the branch was
/// resolved through. No separate main is needed on main itself.
pub(crate) async fn open_manifest_dataset_through_main(
    root_uri: &str,
    branch: Option<&str>,
    control_session: &Arc<lance::session::Session>,
) -> Result<(Dataset, Option<Dataset>)> {
    let Some(branch) = branch.filter(|branch| *branch != "main") else {
        let main = open_main_manifest(root_uri, VersionResolution::Latest, control_session).await?;
        return Ok((main, None));
    };
    let main = open_main_manifest(root_uri, VersionResolution::Latest, control_session).await?;
    let native = resolve_native_manifest_branch(&main, branch)?;
    let dataset = checkout_manifest_branch(&main, &native, VersionResolution::Latest)
        .await
        .map_err(|error| branch_open_error(&main, VersionResolution::Latest, error, branch))?;
    Ok((dataset, Some(main)))
}

/// Open one manifest branch at a `version` the caller already knows,
/// resolving only that version. Main opens at the version directly; a named
/// branch is resolved to its native ref from main as
/// [`open_manifest_dataset_with_session`] does, then checked out at the
/// version, never at its latest first. Lance's checkout still refuses a
/// manifest that belongs to another branch.
pub async fn open_manifest_dataset_at_with_session(
    root_uri: &str,
    branch: Option<&str>,
    version: u64,
    control_session: &Arc<lance::session::Session>,
) -> Result<Dataset> {
    open_manifest_branch(
        root_uri,
        branch,
        VersionResolution::At(version),
        control_session,
    )
    .await
}

/// Open one manifest branch by its NATIVE ref name, skipping resolution.
/// For callers that already hold a fresh listing (branch-delete's per-branch
/// dependency probe) and must not pay another per-branch listing.
pub async fn open_manifest_dataset_native_with_session(
    root_uri: &str,
    native: Option<&str>,
    control_session: &Arc<lance::session::Session>,
) -> Result<Dataset> {
    open_manifest_native(root_uri, native, VersionResolution::Latest, control_session).await
}

/// [`open_manifest_dataset_at_with_session`] for a caller that already holds
/// the branch's NATIVE ref name, as [`open_manifest_dataset_native_with_session`].
pub async fn open_manifest_dataset_native_at_with_session(
    root_uri: &str,
    native: Option<&str>,
    version: u64,
    control_session: &Arc<lance::session::Session>,
) -> Result<Dataset> {
    open_manifest_native(
        root_uri,
        native,
        VersionResolution::At(version),
        control_session,
    )
    .await
}

/// The one body of the logical-name opens: main at `resolution`, or the named
/// branch's native ref, resolved from main's latest, checked out at
/// `resolution`.
async fn open_manifest_branch(
    root_uri: &str,
    branch: Option<&str>,
    resolution: VersionResolution,
    control_session: &Arc<lance::session::Session>,
) -> Result<Dataset> {
    let Some(branch) = branch.filter(|branch| *branch != "main") else {
        return open_main_manifest(root_uri, resolution, control_session).await;
    };
    let main = open_main_manifest(root_uri, VersionResolution::Latest, control_session).await?;
    let native = resolve_native_manifest_branch(&main, branch)?;
    checkout_manifest_branch(&main, &native, resolution)
        .await
        .map_err(|error| branch_open_error(&main, resolution, error, branch))
}

/// The one body of the native-name opens: [`open_manifest_branch`] without
/// resolving the native ref.
async fn open_manifest_native(
    root_uri: &str,
    native: Option<&str>,
    resolution: VersionResolution,
    control_session: &Arc<lance::session::Session>,
) -> Result<Dataset> {
    let Some(native) = native.filter(|native| *native != "main") else {
        return open_main_manifest(root_uri, resolution, control_session).await;
    };
    let main = open_main_manifest(root_uri, VersionResolution::Latest, control_session).await?;
    crate::migrations::guard_stamp(&main)?;
    checkout_manifest_branch(&main, native, resolution)
        .await
        .map_err(|error| {
            branch_open_error(
                &main,
                resolution,
                error,
                crate::branch_names::logical_branch_name(native),
            )
        })
}

/// Main's `__manifest` at `resolution`. A version the caller already holds
/// opens through [`crate::instrumentation::open_dataset_at_version`], so a
/// miss stays the storage error it is rather than reclaimed table history.
async fn open_main_manifest(
    root_uri: &str,
    resolution: VersionResolution,
    control_session: &Arc<lance::session::Session>,
) -> Result<Dataset> {
    let uri = manifest_uri(root_uri.trim_end_matches('/'));
    let wrapper = crate::instrumentation::manifest_wrapper();
    match resolution {
        VersionResolution::Latest => {
            crate::instrumentation::open_dataset(&uri, resolution, Some(control_session), wrapper)
                .await
        }
        VersionResolution::At(version) => {
            crate::instrumentation::open_dataset_at_version(
                &uri,
                version,
                Some(control_session),
                wrapper,
            )
            .await
        }
    }
}

/// Main's latest `__manifest`, refusing a root that holds no graph. Only
/// Lance's typed dataset miss, the absence `Omnigraph::exists` also reads,
/// proves there is no graph: the refusal is a typed not-found that names the
/// root. Any other miss, such as a live manifest naming a missing object,
/// stays the storage error it is, so a damaged graph never reads as a
/// missing one.
pub(crate) async fn open_main_manifest_of_graph(
    root_uri: &str,
    control_session: &Arc<lance::session::Session>,
) -> Result<Dataset> {
    let root = root_uri.trim_end_matches('/');
    crate::instrumentation::open_dataset_if_present(
        &manifest_uri(root),
        Some(control_session),
        crate::instrumentation::manifest_wrapper(),
    )
    .await?
    .ok_or_else(|| {
        OmniError::manifest_not_found(format!(
            "no graph at '{}': it holds no __manifest; create one with `omnigraph init`",
            crate::storage::redacted_storage_uri(root)
        ))
    })
}

/// A native branch of the opened `main`, at its latest or at a known version.
pub async fn checkout_manifest_branch(
    main: &Dataset,
    native: &str,
    resolution: VersionResolution,
) -> lance::Result<Dataset> {
    match resolution {
        VersionResolution::Latest => {
            let result = crate::branch_base::checkout(main, (native, None)).await;
            if matches!(&result, Err(lance::Error::RefNotFound { .. })) {
                // Registration precedes both the native ref and the clone. A
                // missing ref on a tree with existing versions is damage.
                use futures::TryStreamExt;
                let versions = main
                    .branch_location()
                    .find_branch(Some(native))?
                    .path
                    .join("_versions");
                let store = main.object_store(None).await?;
                if store
                    .read_dir_all(&versions, None)
                    .try_next()
                    .await?
                    .is_none()
                {
                    return Err(lance::Error::not_found(versions.to_string()));
                }
                return Err(lance::Error::RefConflict {
                    message: format!(
                        "branch '{native}' has stored versions but its native ref could not be verified. \
                         Restore the graph from a matching backup, or export a graph created without refs \
                         with the binary that wrote it"
                    ),
                });
            }
            result
        }
        VersionResolution::At(version) => {
            crate::branch_base::checkout(main, (native, version)).await
        }
    }
}

/// One manifest branch opened at its latest version with the lifetime that
/// selected it: the identifier, the native name the logical branch resolved
/// to (`None` for main), and the main the branch resolved through (`None` for
/// main), whose rows answer branch existence without a request.
pub(crate) struct OpenedBranch {
    pub(crate) dataset: Dataset,
    pub(crate) branch_identifier: BranchIdentifier,
    pub(crate) native_branch: Option<String>,
    pub(crate) main: Option<Dataset>,
}

impl OpenedBranch {
    /// Main itself, opened at `dataset`.
    pub(crate) fn main(dataset: Dataset) -> Self {
        Self {
            dataset,
            branch_identifier: BranchIdentifier::main(),
            native_branch: None,
            main: None,
        }
    }
}

/// ADR "Branch existence in the catalog" §Readers: a chain whose head carries
/// a tombstone refuses a reader's open and refresh with `branch_deleted`; the
/// delete's own open and the collector's inventory read the row and go on.
pub(crate) fn refuse_tombstoned(opened: &OpenedBranch, branch: Option<&str>) -> Result<()> {
    let Some(branch) = branch.filter(|branch| *branch != "main") else {
        return Ok(());
    };
    if crate::BranchRows::decode(opened.dataset.manifest())?
        .tombstone()
        .is_some()
    {
        return Err(OmniError::BranchDeleted {
            branch: branch.to_string(),
        });
    }
    Ok(())
}

/// Open one manifest branch together with the exact Lance branch lifetime
/// that selected it and the native name the logical branch resolved to.
///
/// The lifetime is captured from main’s row, then checked out by its native name.
pub(crate) async fn open_manifest_branch_with_identifier(
    root_uri: &str,
    branch: Option<&str>,
    control_session: &Arc<lance::session::Session>,
) -> Result<OpenedBranch> {
    let uri = manifest_uri(root_uri.trim_end_matches('/'));
    let dataset = crate::instrumentation::open_dataset(
        &uri,
        crate::instrumentation::VersionResolution::Latest,
        Some(control_session),
        crate::instrumentation::manifest_wrapper(),
    )
    .await?;
    crate::migrations::guard_stamp(&dataset)?;
    let Some(branch) = branch.filter(|branch| *branch != "main") else {
        return Ok(OpenedBranch::main(dataset));
    };
    let row = crate::BranchRows::decode(dataset.manifest())?
        .by_logical(branch)
        .cloned()
        .ok_or_else(|| OmniError::BranchNotFound {
            branch: branch.to_string(),
        })?;
    let branch_dataset = checkout_manifest_branch(&dataset, &row.native, VersionResolution::Latest)
        .await
        .map_err(|error| branch_tree_error(error, branch))?;
    crate::migrations::guard_stamp(&branch_dataset)?;
    Ok(OpenedBranch {
        dataset: branch_dataset,
        branch_identifier: row.identifier,
        native_branch: Some(row.native),
        main: Some(dataset),
    })
}

pub(crate) fn table_object_id(identity: TableIdentity) -> String {
    format!(
        "table:{:016x}:{:016x}",
        identity.stable_table_id, identity.table_incarnation_id
    )
}

/// Row key of a `replaced_table` row: the identity and the `__manifest`
/// version whose publish replaced the row.
pub(crate) fn replaced_table_object_id(identity: TableIdentity, replaced_at: u64) -> String {
    format!("{}@{replaced_at}", table_object_id(identity))
}

/// Row key of a `history_block` row: the block and the run of slots it describes.
pub fn history_block_object_id(block: ulid::Ulid, first_slot: u16, last_slot: u16) -> String {
    format!("history_block:{block}:{first_slot}-{last_slot}")
}

/// Row key of a `history_merge` row: the block and the slot of the merge commit.
pub fn history_merge_object_id(block: ulid::Ulid, slot: u16) -> String {
    format!("history_merge:{block}:{slot}")
}

pub(crate) fn table_uri_for_path(
    root_uri: &str,
    table_path: &str,
    branch: Option<&str>,
) -> Result<String> {
    let mut dataset_location = join_uri(root_uri, table_path);
    if let Some(branch) = branch.filter(|branch| *branch != "main") {
        dataset_location = join_uri(&dataset_location, "tree");
        for segment in branch.split('/') {
            dataset_location = join_uri(&dataset_location, segment);
        }
    }
    if storage_kind_for_uri(root_uri)?.is_object_store()
        || !omnigraph_storage::names_local_path(&dataset_location)
    {
        return Ok(dataset_location);
    }
    Ok(omnigraph_storage::LocalRoot::parse_as_written(&dataset_location)?.to_file_uri())
}

#[cfg(any(test, feature = "test-util"))]
pub(crate) fn namespace_internal_error(message: impl Into<String>) -> LanceNamespaceError {
    LanceNamespaceError::namespace_source(Box::new(std::io::Error::other(message.into())))
}
