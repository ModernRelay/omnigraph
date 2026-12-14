//! Writable embedded commands share one root admission per CLI invocation.
//! Read-only commands observe authority without a lock; HTTP uses its server.

use std::io::Write;
use std::{future::Future, sync::Arc};

use color_eyre::eyre::{Result, eyre};
use omnigraph::storage::{
    CapturedStorageBinding, StorageIoScope, storage_for_binding, storage_for_binding_scoped,
};
use omnigraph_api_types::DispositionEffects;
use omnigraph_cluster::{
    AdmissionLock, ClusterAdmission, DirectGraphAdmissions, LeftAdmissionLock,
};
use tokio::sync::Mutex;

use crate::command_outcome::{EngineWrite, PriorWrite, record_prior_write};

#[derive(Default)]
struct CommandAdmission {
    owners: Arc<Mutex<DirectGraphAdmissions>>,
    explicit_claim: bool,
}

tokio::task_local! {
    static COMMAND: CommandAdmission;
}

/// Run one CLI invocation, returning its output and the cluster admissions
/// its writable opens took or left, which [`Admissions::settle`] then settles.
pub(crate) async fn scope<F: Future>(explicit_claim: bool, future: F) -> (F::Output, Admissions) {
    let owners = Arc::<Mutex<DirectGraphAdmissions>>::default();
    let command = CommandAdmission {
        owners: Arc::clone(&owners),
        explicit_claim,
    };
    let output = COMMAND.scope(command, future).await;
    // The scope has dropped the command's own reference, and every graph
    // handle the command opened went with its future.
    let owners = match Arc::try_unwrap(owners) {
        Ok(owners) => owners.into_inner(),
        Err(shared) => std::mem::take(&mut *shared.lock().await),
    };
    let (held, left) = owners.into_parts();
    (output, Admissions { held, left })
}

/// The cluster admissions one invocation holds at its end, and the locks its
/// failed acquisitions left.
#[derive(Default)]
#[must_use = "an invocation's admissions are released or reported by `settle`"]
pub(crate) struct Admissions {
    held: Vec<ClusterAdmission>,
    left: Vec<LeftAdmissionLock>,
}

impl Admissions {
    /// Admissions that hold nothing and record the locks failed acquisitions
    /// left, as an invocation whose every acquisition failed ends.
    #[cfg(test)]
    pub(crate) fn left(left: Vec<LeftAdmissionLock>) -> Self {
        Self {
            held: Vec::new(),
            left,
        }
    }

    /// Settle the invocation's admissions before its outcome is reported, and
    /// return what they leave on their roots as effects of the command: none
    /// when no lock of the command remains, partial when one is held, and
    /// unknown when one is unconfirmed ([`AdmissionLock`]).
    ///
    /// `release` says the command failed with `effects: none`: it changed
    /// nothing, so each admission it holds is released as soon as its storage
    /// has settled, and the next writer is admitted without `cluster
    /// force-unlock`. Release proves that settlement itself
    /// ([`ClusterAdmission::release_after_settlement`]): it closes the
    /// command's storage scope, waits for every accepted request, and keeps
    /// the lock (`cluster_admission_io_uncertain`) while any is uncertain. A
    /// backend with no tracked scope (Azure) keeps its lock, and so does every
    /// other outcome. A lock a failed acquisition left stays as it is.
    ///
    /// Each admission's end is reported on `stderr` by its exact lock ID:
    /// released, retained, or unconfirmed. A write error there is ignored;
    /// the returned effects carry the same account into the disposition.
    pub(crate) async fn settle(self, release: bool, stderr: &mut dyn Write) -> DispositionEffects {
        let mut ends: Vec<(String, AdmissionEnd)> = Vec::new();
        for left in self.left {
            ends.push((
                left.root,
                AdmissionEnd::Left(left.lock, "its acquisition failed".to_owned()),
            ));
        }
        for owner in self.held {
            let root = owner.canonical_root().to_owned();
            let lock_id = owner.lock_id().to_owned();
            let end = if !release {
                AdmissionEnd::Left(
                    AdmissionLock::Held { lock_id },
                    "only a refusal that changed nothing releases a direct writer's admission"
                        .to_owned(),
                )
            } else if owner.io_scope().is_none() {
                AdmissionEnd::Left(
                    AdmissionLock::Held { lock_id },
                    "this storage tracks no settlement".to_owned(),
                )
            } else {
                match owner.release_after_settlement().await {
                    Ok(()) => AdmissionEnd::Released(lock_id),
                    // A release error names what it left; one that names
                    // nothing is taken as unconfirmed, never as held.
                    Err(error) => AdmissionEnd::Left(
                        error
                            .admission_lock
                            .unwrap_or(AdmissionLock::Unconfirmed { lock_id }),
                        format!("[{}] {}", error.code, error.message),
                    ),
                }
            };
            ends.push((root, end));
        }
        let mut effects = DispositionEffects::None;
        for (root, end) in ends {
            let root = omnigraph::storage::redacted_storage_uri(&root);
            let line = match &end {
                AdmissionEnd::Released(lock_id) => format!(
                    "cluster admission released: root={root} lock_id={lock_id}. No unlock is needed for this lock_id."
                ),
                AdmissionEnd::Left(AdmissionLock::Held { lock_id }, reason) => format!(
                    "cluster admission retained: root={root} lock_id={lock_id}: {reason}. After stopping the owner and establishing graph/control I/O quiescence, use exact-ID cluster force-unlock with this lock_id."
                ),
                AdmissionEnd::Left(AdmissionLock::Unconfirmed { lock_id }, reason) => format!(
                    "cluster admission unconfirmed: root={root} lock_id={lock_id}: {reason}. Compare this lock_id with lock_id in cluster status --json; only if they match, stop the owner, establish graph/control I/O quiescence and use exact-ID cluster force-unlock with it. Take no action for any other lock_id."
                ),
            };
            let left = match &end {
                AdmissionEnd::Released(_) => None,
                AdmissionEnd::Left(lock, _) => Some(lock),
            };
            effects = crate::command_outcome::stronger(effects, left_effects(left));
            let _ = writeln!(stderr, "{line}").and_then(|()| stderr.flush());
        }
        effects
    }
}

/// How one admission of an invocation ended on its root.
enum AdmissionEnd {
    /// Released: the root holds no lock of it. Carries the released lock ID.
    Released(String),
    /// A lock it left, and why it was not released.
    Left(AdmissionLock, String),
}

/// The effect a lock an admission leaves has on its command's outcome: a
/// held lock is a partial effect, the caller knows exactly what remains; an
/// unconfirmed one is an unknown effect.
fn left_effects(lock: Option<&AdmissionLock>) -> DispositionEffects {
    match lock {
        None => DispositionEffects::None,
        Some(AdmissionLock::Held { .. }) => DispositionEffects::Partial,
        Some(AdmissionLock::Unconfirmed { .. }) => DispositionEffects::Unknown,
    }
}

pub(crate) fn explicit_claim() -> bool {
    COMMAND
        .try_with(|command| command.explicit_claim)
        .unwrap_or(false)
}

/// Reject a claim before opening the graph when the requested operation leaves
/// its target unpublished.
pub(crate) fn require_publishing(publishes: bool) -> Result<()> {
    if explicit_claim() && !publishes {
        return Err(eyre!(
            "--claim requires a command that publishes on its target branch"
        ));
    }
    Ok(())
}

/// Use the same admitted, policy-bound handle for the claim and the command.
pub(crate) async fn claim_for_write(
    db: &omnigraph::db::Omnigraph,
    branch: &str,
    actor: Option<&str>,
) -> Result<()> {
    claim_for_writes(db, &[branch], actor).await
}

/// Under `--claim`, claim each branch a publication of the command moves, in
/// the order given. A cluster graph takes a claim on `main` only, since no
/// command or route takes over one of its named branches: a named branch
/// beside `main` is left as it is, and a command that publishes on named
/// branches alone has nothing to claim and is refused.
pub(crate) async fn claim_for_writes(
    db: &omnigraph::db::Omnigraph,
    branches: &[&str],
    actor: Option<&str>,
) -> Result<()> {
    if !explicit_claim() {
        return Ok(());
    }
    let mut targets = Vec::with_capacity(branches.len());
    for branch in branches {
        if !targets.contains(branch) {
            targets.push(*branch);
        }
    }
    if db.writer_admission().is_some() {
        if let Some(branch) = targets.first().filter(|_| !targets.contains(&"main")) {
            return Err(eyre!(
                "explicit takeover of managed branch '{branch}' is unavailable; --claim on a cluster graph currently supports main"
            ));
        }
        targets.retain(|branch| *branch == "main");
    }
    for branch in targets {
        let (_, publication) = db
            .claim_branch_writer_with_outcome_as(branch, actor)
            .await
            .engine_write()?;
        if publication == omnigraph::db::ClaimPublication::Published {
            record_prior_write(PriorWrite::PublishedClaim);
        }
    }
    Ok(())
}

/// Under `--claim`, claim the branch a direct load publishes on first: `main`
/// when the load forks its destination, whose branch row is a publication on
/// `main`, and the destination otherwise. The forked branch starts at epoch 0
/// and takes no claim.
pub(crate) async fn claim_for_load(
    db: &omnigraph::db::Omnigraph,
    branch: &str,
    from: Option<&str>,
    actor: Option<&str>,
) -> Result<()> {
    if !explicit_claim() {
        return Ok(());
    }
    let target = db
        .load_claim_branch(branch, from, actor)
        .await
        .engine_write()?;
    claim_for_write(db, target, actor).await
}

/// The storage an embedded command opens its graph with: the captured
/// binding's own, or, under `--base`, read-through storage over `base`
/// (the graph shallow clone RFC), built from the two root URIs; an S3 pair
/// takes its clients from the standard `AWS_*` environment, as the engine's
/// `open_clone` does. A root that holds a clone's `__clone/created` marker
/// is a clone, and opening it without its base is refused by name.
///
/// `scope`, when given, is the storage lifetime of the admission the command
/// writes under; every request the opened handle makes, its Lance writes
/// included, is accounted to it.
pub(crate) async fn embedded_storage(
    binding: &CapturedStorageBinding,
    base: Option<&str>,
    scope: Option<StorageIoScope>,
) -> Result<Arc<dyn omnigraph::storage::StorageAdapter>> {
    match base {
        None => {
            let storage = bound_storage(binding, scope)?;
            let root = binding.uri();
            if storage.exists(&clone_marker(root)).await? {
                return Err(crate::targets::refusal(
                    "target_invalid",
                    format!(
                        "{root} is a graph shallow clone; open it with --base <the base it was cloned from>"
                    ),
                ));
            }
            Ok(storage)
        }
        Some(base) => {
            // The build writes the marker when the clone root has none,
            // before the engine opens the graph, so the open's own refusal
            // no longer says that the command took no effect.
            let marker = clone_marker(binding.uri());
            if !storage_for_binding(binding)?.exists(&marker).await? {
                record_prior_write(PriorWrite::StorageSetup);
            }
            Ok(match scope {
                Some(scope) => {
                    omnigraph::storage::storage_read_through_scoped(base, binding.uri(), scope)
                        .await?
                }
                None => omnigraph::storage::storage_read_through(base, binding.uri()).await?,
            })
        }
    }
}

/// The binding's own storage, accounted to `scope` when given.
pub(crate) fn bound_storage(
    binding: &CapturedStorageBinding,
    scope: Option<StorageIoScope>,
) -> Result<Arc<dyn omnigraph::storage::StorageAdapter>> {
    Ok(match scope {
        Some(scope) => storage_for_binding_scoped(binding, scope)?,
        None => storage_for_binding(binding)?,
    })
}

/// The object whose presence makes `root` a graph shallow clone's root.
fn clone_marker(root: &str) -> String {
    format!("{}/__clone/created", root.trim_end_matches('/'))
}

/// Read commands never acquire writer admission or run the writable capability
/// probe. Cluster authority is observed around the open, not held as a lease.
pub(crate) async fn open_read_only_with_binding(
    binding: &CapturedStorageBinding,
    base: Option<&str>,
    expected_state_cas: Option<&str>,
) -> Result<omnigraph::db::Omnigraph> {
    let authority =
        omnigraph_cluster::GraphReadAuthority::capture_with_binding(binding, expected_state_cas)
            .await
            .map_err(report)?;
    let db = omnigraph::db::Omnigraph::open_read_only_with_storage(
        binding.uri(),
        embedded_storage(binding, base, None).await?,
    )
    .await?;
    if let Some(authority) = authority {
        authority.validate_opened(&db).await.map_err(report)?;
    }
    Ok(db)
}

/// The one writable opener of an embedded command. A graph inside a cluster
/// is admitted first (before the opener's capability probe), and the policy
/// the applied revision binds to it is installed on the handle, so every
/// `_as` writer judges the declared actor as a server judges a served one. A
/// standalone graph has no policy. `storage` builds the adapter the caller
/// opens the graph with, within the admission's storage scope when it has
/// one, so the admission's release can prove the command's writes settled
/// ([`Admissions::settle`]); it runs only once the graph is admitted, since
/// building a read-through adapter under `--base` writes the clone marker.
/// `external_blob_policy`, when given, is installed on the opened handle as
/// part of the open. A base over the storage root that holds the graph is
/// refused first: the cluster's root for a cluster graph, which holds every
/// graph root, the ledger and the policies, as `cluster validate` judges a
/// configured Blob base, or the graph's own root for a standalone graph. The check
/// runs before the command takes a cluster's admission, which it would retain,
/// so that refusal leaves nothing behind; the handle refuses a base over the
/// graph's root again at install. Either refusal, like the open's own, is the
/// engine's typed error, which says the write did not start.
pub(crate) async fn open_writable<
    S: Future<Output = Result<Arc<dyn omnigraph::storage::StorageAdapter>>>,
>(
    binding: &CapturedStorageBinding,
    storage: impl FnOnce(Option<StorageIoScope>) -> S,
    external_blob_policy: Option<omnigraph::ExternalBlobPolicy>,
    stderr: &mut dyn Write,
) -> Result<omnigraph::db::Omnigraph> {
    let cluster_root = omnigraph_cluster::cluster_root_for_graph_binding(binding)
        .await
        .map_err(report)?;
    if let Some(policy) = &external_blob_policy {
        refuse_source_over_root(policy, cluster_root.as_deref().unwrap_or(binding.uri()))?;
    }
    let owner = ensure_graph_with_binding(binding, cluster_root.as_deref(), stderr).await?;
    let policy = match &owner {
        Some(owner) => owner.graph_policy(binding.uri()).await.map_err(report)?,
        None => None,
    };
    crate::command_outcome::writable_open();
    let storage = storage(owner.as_ref().and_then(ClusterAdmission::io_scope)).await?;
    // The open's own error says what the open did: a typed refusal, such as
    // a root that holds no graph, precedes every write the open makes, while
    // an untyped storage failure stays one whose effects are unknown.
    let db = omnigraph::db::Omnigraph::open_with_storage(binding.uri(), storage)
        .await
        .and_then(|db| match external_blob_policy {
            Some(policy) => db.with_external_blob_policy(policy),
            None => Ok(db),
        })
        .engine_write()?;
    let db = match owner {
        Some(owner) => owner.bind_graph(db).await.map_err(report)?,
        None => db,
    };
    Ok(match policy {
        Some(policy) => db.with_policy(policy),
        None => db,
    })
}

/// Refuse an external source policy with a base over the storage root that
/// holds the graph at `binding`: the cluster's root for a cluster graph, or
/// the graph's own root for a standalone graph. `explain load csv` judges its
/// source here, as the load it explains does in [`open_writable`].
pub(crate) async fn refuse_source_over_holding_root(
    binding: &CapturedStorageBinding,
    policy: &omnigraph::ExternalBlobPolicy,
) -> Result<()> {
    let cluster_root = omnigraph_cluster::cluster_root_for_graph_binding(binding)
        .await
        .map_err(report)?;
    refuse_source_over_root(policy, cluster_root.as_deref().unwrap_or(binding.uri()))
}

/// `policy`'s refusal of a base over `root`, as the engine's typed error.
fn refuse_source_over_root(policy: &omnigraph::ExternalBlobPolicy, root: &str) -> Result<()> {
    policy
        .ensure_disjoint_from_storage_root(root)
        .map_err(omnigraph::StorageRootConflict::into_error)
        .engine_write()
}

/// Acquire before the writable opener (including its capability probe), and
/// reuse only the same canonical root's admission during this command. The
/// admission a cluster graph is under, or `None` for a standalone graph.
async fn ensure_graph_with_binding(
    binding: &CapturedStorageBinding,
    cluster_root: Option<&str>,
    stderr: &mut dyn Write,
) -> Result<Option<ClusterAdmission>> {
    let Some(root) = cluster_root else {
        return Ok(None);
    };
    let owners = COMMAND
        .try_with(|command| Arc::clone(&command.owners))
        .unwrap_or_default();
    let mut owners = owners.lock().await;
    let (owner, acquired) = owners.acquire(binding, root).await.map_err(report)?;
    if acquired {
        // Report before dispatch as well as before any command-local exit or
        // lost output: a process that stops before its end leaves the lock,
        // and this line is then the only record of its ID. Success of an
        // arbitrary CLI command is not a qualified native settlement proof;
        // its persisted lock deliberately survives. Only a refusal that
        // changed nothing is released ([`Admissions::settle`]).
        let custody = format!(
            "cluster admission acquired: root={} lock_id={}. Unless this command ends by reporting this lock_id released, recover the root by this lock_id: once cluster status --json names it, stop the owner, establish graph/control I/O quiescence and use exact-ID cluster force-unlock with it.",
            omnigraph::storage::redacted_storage_uri(owner.canonical_root()),
            owner.lock_id(),
        );
        writeln!(stderr, "{custody}")
            .and_then(|()| stderr.flush())
            .map_err(|error| color_eyre::Report::from(error).wrap_err(custody))?;
    }
    Ok(Some(owner))
}

fn report(diagnostic: omnigraph_cluster::Diagnostic) -> color_eyre::Report {
    eyre!(
        "[{}] {}: {}",
        diagnostic.code,
        diagnostic.path,
        diagnostic.message
    )
}
