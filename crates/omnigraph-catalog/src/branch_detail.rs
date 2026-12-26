//! What a detailed branch listing reports about each live graph branch: its
//! head, the branch and commit its current lifetime started from, and when
//! that lifetime was created. Read main’s branch rows and each branch’s own manifest.

use std::sync::Arc;

use crate::branch_rows::BranchRow;
use crate::error::{OmniError, Result};
use crate::instrumentation::VersionResolution;
use crate::layout::{
    branch_open_error, checkout_manifest_branch, open_manifest_dataset_with_session,
};
use crate::reader_seam::ManifestRowsReader;
use crate::retention::incarnation_digest;
use crate::staging::StagingWitness;
use crate::state::{GraphLineageRow, exact_head};
use futures::StreamExt;
use lance::Dataset;
use lance::dataset::refs::BranchIdentifier;

/// One branch lifetime as recorded on main.
pub(crate) struct BranchLifetime {
    identifier: BranchIdentifier,
    /// The native name of the source branch; `None` for main.
    pub(crate) parent: Option<String>,
    pub(crate) parent_version: u64,
    pub(crate) created_at: u64,
}

impl BranchLifetime {
    fn of_row(row: &BranchRow) -> Self {
        Self {
            identifier: row.identifier.clone(),
            parent: (!row.parent_is_main()).then(|| row.parent.clone()),
            parent_version: row.parent_version,
            created_at: row.created_at,
        }
    }

    /// Lance appends one (parent version, UUID) to the source's identifier.
    /// Its prefix still identifies that exact source after deletion or name reuse.
    fn lifetime_ids(mut self) -> Result<(Option<String>, Option<String>)> {
        let lifetime_id = named_lifetime_id(&self.identifier)?;
        let from_lifetime_id = match self.identifier.version_mapping.pop() {
            Some((version, _)) if self.parent.is_some() && version == self.parent_version => {
                named_lifetime_id(&self.identifier)?
            }
            _ => None,
        };
        Ok((lifetime_id, from_lifetime_id))
    }
}

/// The branch registration supplies the persisted lifetime. Main has no pair.
pub fn named_lifetime_id(identifier: &BranchIdentifier) -> Result<Option<String>> {
    if identifier.version_mapping.is_empty() {
        return Ok(None);
    }
    let witness = StagingWitness::new(identifier, None)?;
    Ok(Some(incarnation_digest(witness.branch_incarnation())))
}

/// One live named graph branch: its logical name and the native name, with
/// the record, of its current lifetime.
pub(crate) struct LiveBranch {
    pub(crate) name: String,
    pub(crate) native: String,
    pub(crate) lifetime: BranchLifetime,
}

/// The live named graph branches of a `__manifest`, sorted by name: each live
/// lifetime mapped to its one logical name, `main` excluded. A name with
/// more than one live incarnation fails loudly. The one enumeration both
/// branch listings use, so names and details agree on what is live. `main`
/// holds the live set, read with no request.
pub(crate) fn live_named_branches(main: &Dataset) -> Result<Vec<LiveBranch>> {
    let mut named: Vec<_> = crate::BranchRows::decode(main.manifest())?
        .live()
        .map(|row| LiveBranch {
            name: row.logical().to_string(),
            native: row.native.clone(),
            lifetime: BranchLifetime::of_row(row),
        })
        .collect();
    named.sort_by(|left, right| left.name.cmp(&right.name));
    if let Some(pair) = named.windows(2).find(|pair| pair[0].name == pair[1].name) {
        return Err(OmniError::manifest_conflict(format!(
            "branch '{}' has more than one live native incarnation; run cleanup before using it",
            pair[0].name
        )));
    }
    Ok(named)
}

/// How many branches a listing reads at once.
const BRANCH_DETAIL_READ_CONCURRENCY: usize = 8;

#[derive(Debug, Clone)]
pub struct GraphBranchListing {
    /// Every branch with a live row, `main` first and the rest by name.
    pub branches: Vec<String>,
    /// One entry per branch the caller admitted, in the order of `branches`.
    pub details: Vec<GraphBranchDetail>,
}

/// One live graph branch as a detailed listing reports it.
#[derive(Debug, Clone)]
pub struct GraphBranchDetail {
    pub writer_epoch: u64,
    pub held: bool,
    pub name: String,
    /// Opaque identity of this named lifetime, absent on main.
    pub lifetime_id: Option<String>,
    /// The source's identity at creation, when it was a known named lifetime.
    pub from_lifetime_id: Option<String>,
    /// The head record of the branch's latest `__manifest` version: its newest
    /// commit, or the commit it was created at while it has written none.
    /// `None` while the branch has no tree to read: not ready (ADR "Branch
    /// existence in the catalog" §Readers), or its retirement pending.
    pub head: Option<GraphLineageRow>,
    /// Whether the branch's current lifetime wrote `head`; `None` with it.
    pub head_is_own: Option<bool>,
    /// The logical name of the branch the current lifetime was created from,
    /// as that branch was named then; it may since have been deleted or
    /// recreated. `None` on main.
    pub from: Option<String>,
    /// The head commit of the `__manifest` version the lifetime was created
    /// from: the commit it started at. `None` on main and with `head`.
    pub from_commit_id: Option<String>,
    /// The lifetime's creation time in Unix seconds; `None` on main.
    pub created_at_seconds: Option<u64>,
    /// The tree carries a tombstone: a delete crashed before its retired row
    /// or finished after the rows were read, and the next delete finishes it.
    pub retirement_pending: bool,
}

/// Every live graph branch, with details of those `can_read` admits. One open
/// of main supplies the branch registrations. Each admitted branch needs
/// a checkout of its latest version and
/// one scan of its rows, and when the branch has written a commit, the
/// checkout and scan of the version it was created from. A branch gone
/// before its own reads keeps its name and has no details: it was deleted
/// after the listing.
pub async fn list_graph_branches_detailed(
    root_uri: &str,
    control_session: &Arc<lance::session::Session>,
    can_read: &mut (dyn FnMut(&str) -> bool + Send + '_),
) -> Result<GraphBranchListing> {
    list_graph_branches_detailed_for_admission(root_uri, control_session, None, can_read).await
}

/// Read the current branch claims in the same scan as each head. The row on
/// the live incarnation and the holder recorded by this admission must agree.
pub async fn list_graph_branches_detailed_for_admission(
    root_uri: &str,
    control_session: &Arc<lance::session::Session>,
    admission: Option<u64>,
    can_read: &mut (dyn FnMut(&str) -> bool + Send + '_),
) -> Result<GraphBranchListing> {
    let root = root_uri.trim_end_matches('/');
    let main = open_manifest_dataset_with_session(root, None, control_session).await?;
    let named = live_named_branches(&main)?;
    let branches = std::iter::once("main".to_string())
        .chain(named.iter().map(|branch| branch.name.clone()))
        .collect();
    let mut details = Vec::with_capacity(named.len() + 1);
    let reader = crate::reader_seam::reader(root, &main.session());
    let reader = reader.as_ref();
    if can_read("main") {
        let at = reader.opened_at(&main).await?;
        let rows = reader.rows_projected(&main, at).await?;
        let (writer_epoch, held) =
            current_claim(root, None, None, rows.writer_epoch.as_ref(), admission)?;
        let head = rows.head;
        details.push(GraphBranchDetail {
            name: "main".to_string(),
            lifetime_id: None,
            from_lifetime_id: None,
            writer_epoch,
            held,
            head_is_own: Some(exact_head(&head, None).is_some()),
            head: Some(head),
            from: None,
            from_commit_id: None,
            created_at_seconds: None,
            retirement_pending: false,
        });
    }
    let admitted: Vec<_> = named
        .into_iter()
        .filter(|branch| can_read(&branch.name))
        .collect();
    let mut reads = futures::stream::iter(admitted)
        .map(|branch| branch_detail(root, &main, branch, admission, reader))
        .buffered(BRANCH_DETAIL_READ_CONCURRENCY);
    while let Some(detail) = reads.next().await {
        details.extend(detail?);
    }
    Ok(GraphBranchListing { branches, details })
}

async fn branch_detail(
    root: &str,
    main: &Dataset,
    branch: LiveBranch,
    admission: Option<u64>,
    reader: &dyn ManifestRowsReader,
) -> Result<Option<GraphBranchDetail>> {
    let tree = read_branch(root, main, &branch, admission, reader).await;
    let LiveBranch {
        name: logical,
        native,
        lifetime,
    } = branch;
    match tree {
        Ok(TreeRead::NotReady) if lifetime_is_gone(main, &native).await? => Ok(None),
        Ok(tree) => detail_of(logical, lifetime, tree).map(Some),
        Err(error) => match lifetime_is_gone(main, &native).await {
            Ok(true) => Ok(None),
            _ => Err(error),
        },
    }
}

/// What a read of a live row's tree found.
enum TreeRead {
    Ready(Box<ReadyTree>),
    NotReady,
    RetirementPending,
}

/// A tree with a head: the head, whether the lifetime wrote it, and the
/// commit the lifetime started at.
struct ReadyTree {
    writer_epoch: u64,
    held: bool,
    head: GraphLineageRow,
    head_is_own: bool,
    started_at: String,
}

fn detail_of(name: String, lifetime: BranchLifetime, tree: TreeRead) -> Result<GraphBranchDetail> {
    let from = Some(
        lifetime
            .parent
            .as_deref()
            .map(crate::branch_names::logical_branch_name)
            .unwrap_or("main")
            .to_string(),
    );
    let created_at_seconds = Some(lifetime.created_at);
    let (lifetime_id, from_lifetime_id) = lifetime.lifetime_ids()?;
    let (head, head_is_own, from_commit_id, retirement_pending, writer_epoch, held) = match tree {
        TreeRead::Ready(ready) => {
            let ReadyTree {
                head,
                head_is_own,
                started_at,
                writer_epoch,
                held,
            } = *ready;
            (
                Some(head),
                Some(head_is_own),
                Some(started_at),
                false,
                writer_epoch,
                held,
            )
        }
        TreeRead::NotReady => (None, None, None, false, 0, false),
        TreeRead::RetirementPending => (None, None, None, true, 0, false),
    };
    Ok(GraphBranchDetail {
        name,
        lifetime_id,
        from_lifetime_id,
        writer_epoch,
        held,
        head,
        head_is_own,
        from,
        from_commit_id,
        created_at_seconds,
        retirement_pending,
    })
}

/// Whether the lifetime `native` the listing saw live is gone since, which a
/// failed read of it then reports as a branch deleted after the listing:
/// check the latest rows of main.
async fn lifetime_is_gone(main: &Dataset, native: &str) -> Result<bool> {
    let latest = main.latest_version_id().await.map_err(OmniError::storage)?;
    let latest = crate::branch_base::checkout(main, latest)
        .await
        .map_err(OmniError::storage)?;
    Ok(crate::BranchRows::decode(latest.manifest())?
        .branch(native)
        .is_none())
}

/// The latest head of the lifetime `native`, whether the lifetime wrote it,
/// and the commit the lifetime started at: the head of the version it was
/// created from, which is still its head while it has written none.
async fn read_branch(
    root: &str,
    main: &Dataset,
    branch: &LiveBranch,
    admission: Option<u64>,
    reader: &dyn ManifestRowsReader,
) -> Result<TreeRead> {
    let (logical, native, lifetime) = (
        branch.name.as_str(),
        branch.native.as_str(),
        &branch.lifetime,
    );
    let branch = match checkout_manifest_branch(main, native, VersionResolution::Latest).await {
        Ok(branch) => branch,
        Err(error) => {
            return match branch_open_error(main, VersionResolution::Latest, error, logical) {
                OmniError::BranchNotReady { .. } => Ok(TreeRead::NotReady),
                error => Err(error),
            };
        }
    };
    if crate::BranchRows::decode(branch.manifest())?
        .tombstone()
        .is_some()
    {
        return Ok(TreeRead::RetirementPending);
    }
    let at = reader.opened_at(&branch).await?;
    let rows = reader.rows_projected(&branch, at).await?;
    let (writer_epoch, held) = current_claim(
        root,
        Some(logical),
        Some(native),
        rows.writer_epoch.as_ref(),
        admission,
    )?;
    let head = rows.head;
    if exact_head(&head, Some(native)).is_none() {
        let started_at = head.graph_commit_id.clone();
        return Ok(TreeRead::Ready(Box::new(ReadyTree {
            writer_epoch,
            held,
            head,
            head_is_own: false,
            started_at,
        })));
    }
    let crate::reader_seam::Resolved {
        dataset: created,
        at,
    } = reader
        .resolve_from(&branch, lifetime.parent_version, lifetime.parent_version)
        .await?;
    let started_at = reader.rows_projected(&created, at).await?.head;
    Ok(TreeRead::Ready(Box::new(ReadyTree {
        writer_epoch,
        held,
        head,
        head_is_own: true,
        started_at: started_at.graph_commit_id,
    })))
}

fn current_claim(
    root: &str,
    branch: Option<&str>,
    native: Option<&str>,
    row: Option<&crate::state::WriterEpochRow>,
    admission: Option<u64>,
) -> Result<(u64, bool)> {
    let Some(row) = row.filter(|row| row.native.as_deref() == native) else {
        return Ok((0, false));
    };
    let held = row.admission == admission
        && crate::writer_epoch::WriterEpochHolders::of_process().held(
            &crate::writer_epoch::HolderKey::resolve(root, branch)?,
            native,
            admission,
        ) == Some(row.epoch);
    Ok((row.epoch, held))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identical_fork_points_and_creation_seconds_do_not_identify_a_lifetime() {
        let ids = |identifier| {
            BranchLifetime {
                identifier,
                parent: Some("source".into()),
                parent_version: 5,
                created_at: 10,
            }
            .lifetime_ids()
            .unwrap()
        };
        let parent = BranchIdentifier::new(&BranchIdentifier::main(), 3);
        let first = ids(BranchIdentifier::new(&parent, 5));
        let second = ids(BranchIdentifier::new(&parent, 5));
        assert_ne!(first.0.unwrap(), second.0.unwrap());
        let parent_id = named_lifetime_id(&parent).unwrap().unwrap();
        assert_eq!(first.1.as_ref(), Some(&parent_id));
        assert_eq!(second.1.as_ref(), Some(&parent_id));
    }
}
