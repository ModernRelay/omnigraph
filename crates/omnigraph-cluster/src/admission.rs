//! Root-wide ownership of the deployment ledger and operation record.
//!
//! The persisted lock is exclusion among participating storage-owner doors;
//! it is not native-I/O fencing or permission to reclaim an abandoned owner.

mod command;
mod stamps;

#[cfg(any(test, feature = "test-util"))]
pub use command::StorageDecorator;
pub use command::{DirectGraphAdmissions, LeftAdmissionLock};

use stamps::{StampBudget, check_lock, check_record};
pub(crate) use stamps::{
    claim_bootstrap_stamp, refused_for_version, require_current_version, superseded,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use crate::types::{AdmissionStamp, ClusterState};

use omnigraph::db::SchemaContractDigest;

use crate::state_lock::StateLockGuard;
use crate::store::ClusterStore;
use crate::{AdmissionLock, CLUSTER_STATE_FILE, Diagnostic};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterAdmissionPurpose {
    Serve,
    GraphOperation,
    Deployment,
    Reconcile { deployment_id: String },
}

impl ClusterAdmissionPurpose {
    fn operation(&self) -> &'static str {
        match self {
            Self::Serve => "serve",
            Self::GraphOperation => "graph_operation",
            Self::Deployment => "deployment",
            Self::Reconcile { .. } => "deployment_reconcile",
        }
    }
}

/// Lifetime admission to a stamped cluster. Clones share the same persisted lock.
///
/// Dropping this value never unlocks. In particular, returning from a command,
/// draining HTTP owners, or stopping a runtime is not a native settlement proof.
#[derive(Debug, Clone)]
pub struct ClusterAdmission(Option<Arc<AdmissionOwner>>);

/// The held operation-record gate ([`ClusterAdmission::lock_operations`]).
pub struct OperationsLock {
    gate: Arc<tokio::sync::Mutex<()>>,
    _held: tokio::sync::OwnedMutexGuard<()>,
}

/// What [`ClusterAdmission::update_operations`] leaves: the record as
/// written (or as read, when nothing changed), its version, the outstanding
/// deployment's id, and the change's own value.
pub struct OperationsUpdate<T> {
    pub record: crate::OperationRecord,
    pub version: Option<String>,
    pub outstanding_deployment: Option<String>,
    pub value: T,
}

#[derive(Debug)]
struct AdmissionOwner {
    changed: Arc<tokio::sync::Notify>,
    /// The in-process gate over the operation record: every read that a write
    /// follows, and every write, holds it, so the record's conditional put
    /// never races another writer in this process.
    operations: Arc<tokio::sync::Mutex<()>>,
    store: ClusterStore,
    guard: StateLockGuard,
    canonical_root: String,
    graph_roots: BTreeMap<String, String>,
    schema_contracts: BTreeMap<String, SchemaContractDigest>,
    serving_deployment: Option<crate::DeploymentResult>,
    purpose: ClusterAdmissionPurpose,
    stamp: AdmissionStamp,
    ledger_id: String,
    operation_budget: Mutex<StampBudget>,
}

impl ClusterAdmission {
    fn owner(&self) -> &Arc<AdmissionOwner> {
        self.0.as_ref().expect("admission has not been consumed")
    }

    /// Only the private policy-only bootstrap protocol can transfer an
    /// already-held lock into an admission. Neither owner is ever unlocked.
    pub(crate) fn from_bootstrap_lock(
        store: ClusterStore,
        guard: StateLockGuard,
        serving_deployment: Option<crate::DeploymentResult>,
        stamp: AdmissionStamp,
        ledger_id: String,
    ) -> Self {
        let purpose = if serving_deployment.is_some() {
            ClusterAdmissionPurpose::Serve
        } else {
            ClusterAdmissionPurpose::Deployment
        };
        Self(Some(Arc::new(AdmissionOwner {
            changed: Arc::new(tokio::sync::Notify::new()),
            operations: Arc::default(),
            canonical_root: store
                .canonical_root()
                .expect("bootstrap has a validated S3 root"),
            store,
            guard,
            graph_roots: BTreeMap::new(),
            schema_contracts: BTreeMap::new(),
            stamp,
            ledger_id,
            operation_budget: Mutex::default(),
            serving_deployment,
            purpose,
        })))
    }

    pub fn canonical_root(&self) -> &str {
        &self.owner().canonical_root
    }

    pub fn lock_id(&self) -> &str {
        self.owner().guard.lock_id()
    }

    /// Generation issued to this lock by the cluster ledger. Bind a managed
    /// graph handle to it before claiming or publishing on a branch.
    pub fn writer_generation(&self) -> u64 {
        self.stamp().generation
    }

    /// Bind a newly opened managed graph to the generation captured by this
    /// admission. Online activation may add graphs after the boot inventory.
    /// The caller supplies the achieved contract for that activation.
    pub async fn bind_graph(
        &self,
        db: omnigraph::db::Omnigraph,
    ) -> Result<omnigraph::db::Omnigraph, Diagnostic> {
        self.validate_graph_uri(db.uri()).await?;
        self.bind_validated_graph(db)
    }

    /// Bind the exact target of an executor holding this stamped revision.
    /// A creation becomes applied only at completion; before that point its
    /// accepted intent names the only root the executor may use.
    pub(crate) fn bind_deployment_graph(
        &self,
        db: omnigraph::db::Omnigraph,
        state: &ClusterState,
    ) -> Result<omnigraph::db::Omnigraph, Diagnostic> {
        self.verify_ledger_stamp(state)?;
        graph_id_for_root(
            self.canonical_root(),
            db.uri(),
            |graph, name, root| match state.applied_revision.graph_roots.get(graph) {
                Some(applied) => Some(applied == name),
                None => {
                    let create = state.outstanding.as_ref()?.graphs.get(graph)?;
                    Some(create.create.as_ref()?.root() == root)
                }
            },
        )?;
        self.bind_validated_graph(db)
    }

    fn bind_validated_graph(
        &self,
        db: omnigraph::db::Omnigraph,
    ) -> Result<omnigraph::db::Omnigraph, Diagnostic> {
        match db.writer_admission() {
            None => Ok(db.with_writer_admission(self.writer_generation())),
            Some(generation) if generation == self.writer_generation() => Ok(db),
            Some(_) => Err(Diagnostic::error(
                "cluster_admission_mismatch",
                omnigraph_storage::redacted_storage_uri(db.uri()),
                "open a fresh graph handle under the active writer admission",
            )),
        }
    }

    /// A watch on this admission's lease. It holds no reference to the
    /// admission, so a holder can wait on it without delaying release.
    pub fn lease_fence(&self) -> crate::lease::LeaseFence {
        crate::lease::LeaseFence(self.owner().guard.lease_fenced())
    }

    /// Explicit storage lifetime acquired before the first native lock request.
    pub fn io_scope(&self) -> Option<omnigraph_storage::StorageIoScope> {
        self.owner().store.io_scope()
    }

    /// Provider authority captured before admission; descendant graph opens reuse it.
    pub fn storage_binding(&self) -> Option<&omnigraph_storage::CapturedStorageBinding> {
        self.owner().store.storage_binding()
    }

    /// The base's root of the graph at `uri` when this admission's cluster
    /// root is read through a base; a descendant graph open reads through it.
    pub fn graph_base(&self, uri: &str) -> Option<String> {
        self.owner().store.graph_base(uri)
    }

    /// Whether this admission's cluster root is read through a base. Such a
    /// root serves the cluster its base holds and takes no deployment.
    pub fn reads_through_base(&self) -> bool {
        self.owner().store.reads_through_base()
    }

    pub(crate) fn store(&self) -> ClusterStore {
        self.owner().store.clone()
    }

    /// The running server and direct deployment executor use the same durable
    /// root ownership. Check the exact persisted owner before control effects.
    pub(crate) async fn validate_deployment(&self) -> Result<(), Diagnostic> {
        if !matches!(
            self.owner().purpose,
            ClusterAdmissionPurpose::Serve | ClusterAdmissionPurpose::Deployment
        ) {
            return Err(crate::deployment::refusal(
                "cluster_admission_purpose_mismatch",
                "this owner cannot deploy",
            ));
        }
        self.validate_current_lock().await
    }

    /// Completion uses the accepted deployment's current base, not the graph
    /// inventory captured when a long-lived server first acquired this owner.
    pub(crate) async fn validate_completion(&self, deployment_id: &str) -> Result<(), Diagnostic> {
        match &self.owner().purpose {
            ClusterAdmissionPurpose::Serve | ClusterAdmissionPurpose::Deployment => {}
            ClusterAdmissionPurpose::Reconcile {
                deployment_id: original,
            } if original == deployment_id => {}
            _ => {
                return Err(crate::deployment::refusal(
                    "cluster_admission_purpose_mismatch",
                    "this owner cannot complete the accepted deployment",
                ));
            }
        }
        self.validate_current_lock().await
    }

    async fn validate_current_lock(&self) -> Result<(), Diagnostic> {
        check_lock(&self.owner().store, self.lock_id()).await
    }

    pub(crate) fn stamp(&self) -> &AdmissionStamp {
        &self.owner().stamp
    }

    pub(crate) fn verify_ledger_stamp(&self, state: &ClusterState) -> Result<(), Diagnostic> {
        if state.admission_stamp.as_ref() != Some(self.stamp())
            || state.ledger_id.as_deref() != Some(self.owner().ledger_id.as_str())
        {
            return Err(superseded(CLUSTER_STATE_FILE, self.lock_id()));
        }
        Ok(())
    }

    /// The cluster ledger id and the outstanding deployment's id, for the
    /// admission of a recorded operation. Reading them needs no configuration
    /// grant: they decide whether an operation may start, and say nothing
    /// about the deployment beyond its id.
    pub async fn operations_context(&self) -> Result<(String, Option<String>), Diagnostic> {
        let snapshot = self
            .owner()
            .store
            .read_state(&mut self.owner().store.observations())
            .await?;
        let state = snapshot.state.ok_or_else(|| {
            Diagnostic::error(
                "state_missing",
                CLUSTER_STATE_FILE,
                "a served cluster has a ledger",
            )
        })?;
        self.verify_ledger_stamp(&state)?;
        Ok((
            self.owner().ledger_id.clone(),
            state
                .outstanding
                .as_ref()
                .map(|outstanding| outstanding.id.clone()),
        ))
    }

    /// Take the operation record's in-process gate. A caller holds it from the
    /// read it bases a write on through that write; the deletion's settlement
    /// and every server route write under it, so there is one writer at a time
    /// in this process and the conditional put's precondition is the version
    /// the holder read.
    pub async fn lock_operations(&self) -> OperationsLock {
        let gate = Arc::clone(&self.owner().operations);
        OperationsLock {
            _held: Arc::clone(&gate).lock_owned().await,
            gate,
        }
    }

    /// The operation record as it stands, for a read no write follows: the
    /// history walk that settles a publication starts from it, and its result
    /// is applied under the gate only where the record still matches.
    pub async fn peek_operations(
        &self,
    ) -> Result<Option<(crate::OperationRecord, String)>, Diagnostic> {
        let record = self.owner().store.read_operations().await?;
        if let Some((record, _)) = &record {
            check_record(record, &self.owner().ledger_id, self.stamp())?;
        }
        Ok(record)
    }

    /// The operation record and its version token, under the gate.
    pub async fn read_operations(
        &self,
        lock: &OperationsLock,
    ) -> Result<Option<(crate::OperationRecord, String)>, Diagnostic> {
        debug_assert!(
            Arc::ptr_eq(&lock.gate, &self.owner().operations),
            "an operation-record gate is read under the admission that gave it"
        );
        self.peek_operations().await
    }

    /// One conditional put of the operation record, under the gate. Only this
    /// admission's exact lock holder writes it, so the cluster lock is checked
    /// first.
    pub async fn write_operations(
        &self,
        lock: &OperationsLock,
        record: &crate::OperationRecord,
        expected_version: Option<&str>,
    ) -> Result<crate::OperationWrite, Diagnostic> {
        debug_assert!(
            Arc::ptr_eq(&lock.gate, &self.owner().operations),
            "an operation-record gate is written under the admission that gave it"
        );
        check_record(record, &self.owner().ledger_id, self.stamp())?;
        if expected_version.is_none() {
            return Err(missing_operation_record());
        }
        self.validate_current_lock().await?;
        self.owner()
            .store
            .write_operations(record, expected_version)
            .await
    }

    /// Read this admission's stamped record, apply `change`, and put it once
    /// when the change reports it moved something. A record naming another ledger is refused
    /// (`operation_record_foreign`) and never merged. A put the store refuses
    /// as a conflict is unexpected under the gate and reported as such; one
    /// with no definite answer is `operation_record_outcome_unknown`.
    pub async fn update_operations<T>(
        &self,
        lock: &OperationsLock,
        change: impl FnOnce(&mut crate::OperationRecord) -> Result<(bool, T), Diagnostic>,
    ) -> Result<OperationsUpdate<T>, Diagnostic> {
        let (_, outstanding_deployment) = self.operations_context().await?;
        let (mut record, version) = self
            .read_operations(lock)
            .await?
            .ok_or_else(missing_operation_record)?;
        let version = Some(version);
        let (changed, value) = change(&mut record)?;
        let version = if changed {
            match self
                .write_operations(lock, &record, version.as_deref())
                .await?
            {
                crate::OperationWrite::Written { version } => Some(version),
                crate::OperationWrite::Conflict => {
                    return Err(Diagnostic::error(
                        "operation_record_changed",
                        crate::CLUSTER_OPERATIONS_FILE,
                        "the operation record changed under this process's gate; another writer holds the root",
                    ));
                }
                crate::OperationWrite::Refused { error } => {
                    return Err(Diagnostic::error(
                        "operation_record_refused",
                        crate::CLUSTER_OPERATIONS_FILE,
                        format!(
                            "the operation record write was refused and applied nothing: {error}"
                        ),
                    ));
                }
                crate::OperationWrite::InDoubt { error } => {
                    return Err(Diagnostic::error(
                        "operation_record_outcome_unknown",
                        crate::CLUSTER_OPERATIONS_FILE,
                        format!("the operation record write has no definite answer: {error}"),
                    ));
                }
            }
        } else {
            version
        };
        Ok(OperationsUpdate {
            record,
            version,
            outstanding_deployment,
            value,
        })
    }

    /// A recovery/deployment owner cannot be reinterpreted as a serving owner.
    pub fn validate_serving(&self) -> Result<(), Diagnostic> {
        if self.owner().purpose != ClusterAdmissionPurpose::Serve {
            return Err(Diagnostic::error(
                "cluster_admission_purpose_mismatch",
                "__cluster/lock.json",
                "serving requires its own lifetime admission captured before the serving snapshot",
            ));
        }
        Ok(())
    }

    /// Validate the graph ID and physical root supplied to a server at boot.
    /// Both belong to the captured applied revision.
    pub fn validate_serving_graph(&self, graph: &str, uri: &str) -> Result<(), Diagnostic> {
        self.validate_serving()?;
        if self.admitted_graph_id(uri)? != graph {
            return Err(Diagnostic::error(
                "cluster_graph_root_mismatch",
                graph,
                "the server's graph ID differs from the graph bound to this storage root",
            ));
        }
        Ok(())
    }

    /// The exact achieved contract captured with this serving admission.
    /// This lookup opens no engine. Startup compares it with each opened graph
    /// independently, so an unavailable graph does not block healthy peers.
    pub fn expected_serving_schema_contract(
        &self,
        graph_uri: &str,
    ) -> Result<&SchemaContractDigest, Diagnostic> {
        self.validate_serving()?;
        let graph_id = self.admitted_graph_id(graph_uri)?;
        Ok(self
            .owner()
            .schema_contracts
            .get(&graph_id)
            .expect("admitted graph"))
    }

    /// The current converged receipt captured under this admission. This is
    /// startup input, not evidence that this process has installed its bindings.
    pub fn serving_deployment(&self) -> Option<&crate::DeploymentResult> {
        self.owner().serving_deployment.as_ref()
    }

    /// Wait until every other admission handle has actually been dropped.
    ///
    /// This only drains process-local ownership; it is not storage settlement
    /// or permission to release the native lock. The caller must keep its
    /// existing shutdown deadline in force and still use the checked release.
    /// Cancellation leaves this admission and its persisted lock unchanged.
    pub async fn wait_for_exclusive_owner(&self) {
        let owner = self.owner();
        loop {
            let changed = owner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if Arc::strong_count(owner) == 1 {
                return;
            }
            changed.await;
        }
    }

    /// Explicitly release a uniquely owned admission.
    ///
    /// With a tracked storage scope this method proves storage settlement
    /// itself: it closes the scope, waits until every accepted request has
    /// finished and refuses `cluster_admission_io_uncertain` while any is
    /// uncertain. The caller must still prove the logical outcome, that its
    /// work ended in a state the next owner may take over (a converged
    /// deployment, a drained server), and, without a tracked scope, that its
    /// graph/native effects and control I/O settled. Error, cancellation, an
    /// outstanding clone, or abandonment never authorizes release. On S3 the
    /// held version becomes a unique released marker by CAS; the key remains
    /// present so a delayed release or original bootstrap create cannot
    /// replace a successor. A lost release acknowledgement remains an error,
    /// never a reason to delete or retry against a newer version. Operators
    /// must still exclude concurrent administrative force-unlock.
    pub async fn release_after_settlement(mut self) -> Result<(), Diagnostic> {
        let mut owner = match Arc::try_unwrap(self.0.take().expect("admission not consumed")) {
            Ok(owner) => owner,
            Err(owner) => {
                let error = Diagnostic::error(
                    "cluster_admission_in_use",
                    "__cluster/lock.json",
                    format!(
                        "admission {} still has live owners; retaining its lock",
                        owner.guard.lock_id()
                    ),
                )
                .leaving(Some(AdmissionLock::Held {
                    lock_id: owner.guard.lock_id().to_owned(),
                }));
                drop_owner(owner);
                return Err(error);
            }
        };
        // Renewal stops and its beats go first: if the release then fails,
        // the lock is a silent leased lock a successor takes over.
        if let Some(dir) = owner.guard.stop_lease().await {
            owner.store.remove_lease_dir(&dir).await;
        }
        owner.store.release_settled(owner.guard.lock_id()).await
    }

    /// Verify a graph's current membership while this root remains excluded.
    /// Alias spellings are accepted only when they resolve inside this root's
    /// canonical graph layout; graph symlinks escaping that layout are refused.
    pub async fn validate_graph_uri(&self, graph_uri: &str) -> Result<(), Diagnostic> {
        if self.owner().purpose == ClusterAdmissionPurpose::GraphOperation {
            return self.admitted_graph_id(graph_uri).map(drop);
        }
        let store = self.store();
        let state = store
            .read_state(&mut store.observations())
            .await?
            .state
            .ok_or_else(missing_state)?;
        self.verify_ledger_stamp(&state)?;
        admitted_graph_id(
            self.canonical_root(),
            &state.applied_revision.graph_roots,
            graph_uri,
        )
        .map(drop)
    }

    /// The policy the applied revision binds to the admitted graph at
    /// `graph_uri`, or `None` when it binds none. A storage owner's handle
    /// installs it as a server's does, so a direct writer is refused what a
    /// served one is. It is read from the state under this admission's lock,
    /// which a deployment needs to change it, so it holds for the admission's
    /// life. Only the bundles bound to the graph are read; one that does not
    /// load refuses.
    pub async fn graph_policy(
        &self,
        graph_uri: &str,
    ) -> Result<Option<Arc<omnigraph_policy::PolicyEngine>>, Diagnostic> {
        let store = self.store();
        let state = store
            .read_state(&mut store.observations())
            .await?
            .state
            .ok_or_else(missing_state)?;
        self.verify_ledger_stamp(&state)?;
        let graph = admitted_graph_id(
            self.canonical_root(),
            &state.applied_revision.graph_roots,
            graph_uri,
        )?;
        crate::authorization::AppliedPolicies::load_graph(&store, &state, &graph).await
    }

    fn admitted_graph_id(&self, graph_uri: &str) -> Result<String, Diagnostic> {
        admitted_graph_id(self.canonical_root(), &self.owner().graph_roots, graph_uri)
    }

    /// An admitted owner has already written its ledger stamp. A later input
    /// refusal is not a read-only preflight and cannot release this lock.
    pub(crate) fn retain_after_stamp(self, refusal: Diagnostic) -> Diagnostic {
        Diagnostic {
            message: format!(
                "{}; retaining admission {} after its ledger stamp",
                refusal.message,
                self.lock_id()
            ),
            admission_lock: Some(AdmissionLock::Held {
                lock_id: self.lock_id().to_owned(),
            }),
            ..refusal
        }
    }
}

impl Drop for ClusterAdmission {
    fn drop(&mut self) {
        if let Some(owner) = self.0.take() {
            drop_owner(owner);
        }
    }
}

fn drop_owner(owner: Arc<AdmissionOwner>) {
    let changed = Arc::clone(&owner.changed);
    // Notification must follow the actual reference-count decrement. A
    // transport can report completion before dropping its service state.
    drop(owner);
    changed.notify_waiters();
}

/// Shared membership semantics for exclusive admission and read-only captures.
pub(crate) fn admitted_graph_id(
    canonical_root: &str,
    graph_roots: &BTreeMap<String, String>,
    graph_uri: &str,
) -> Result<String, Diagnostic> {
    graph_id_for_root(canonical_root, graph_uri, |graph, name, _| {
        graph_roots.get(graph).map(|recorded| recorded == name)
    })
}

/// The graph a URI addresses in this cluster's layout. `recorded` is given
/// the graph, the root's name under `graphs/` and the canonical root, and
/// answers whether the ledger records that incarnation, or `None` when it
/// records none for the graph.
fn graph_id_for_root(
    canonical_root: &str,
    graph_uri: &str,
    recorded: impl FnOnce(&str, &str, &str) -> Option<bool>,
) -> Result<String, Diagnostic> {
    let canonical = canonical_graph_uri(graph_uri)?;
    let mismatch = || {
        Diagnostic::error(
            "cluster_graph_root_mismatch",
            omnigraph_storage::redacted_storage_uri(graph_uri),
            "graph root differs from the incarnation recorded in the admitted cluster",
        )
    };
    let name = canonical
        .strip_prefix(crate::store::root_location(canonical_root).trim_end_matches('/'))
        .and_then(|path| path.strip_prefix("/graphs/"))
        .ok_or_else(mismatch)?;
    let graph = crate::graph_id::managed_graph_id(name).ok_or_else(mismatch)?;
    match recorded(graph, name, &canonical) {
        Some(true) => Ok(graph.to_string()),
        Some(false) => Err(mismatch()),
        None => Err(Diagnostic::error(
            "graph_not_applied",
            format!("graph.{graph}"),
            "graph is not in the admitted cluster's applied inventory",
        )),
    }
}

fn release_failure(refusal: Diagnostic, lock_id: &str, error: Diagnostic) -> Diagnostic {
    crate::deployment::refusal(
        "cluster_preflight_release_failed",
        format!(
            "admission {lock_id}: release could not be confirmed; {}: {}; release error: {}",
            refusal.code, refusal.message, error.message
        ),
    )
    .leaving(error.admission_lock)
}

/// The caller has completed a read-only phase after confirmed lock creation.
/// This is deliberately not a destructor or a general error-unlock mechanism.
pub(crate) async fn release_refused_preflight(
    store: &ClusterStore,
    lock_id: &str,
    refusal: Diagnostic,
) -> Diagnostic {
    match store.release_settled(lock_id).await {
        Ok(()) => refusal,
        Err(error) => release_failure(refusal, lock_id, error),
    }
}

/// Admit a storage-owner operation addressed directly to its storage root.
/// Serving and writing require a cluster bootstrapped with admission stamps.
pub async fn acquire_cluster_admission(
    storage_root: &str,
    purpose: ClusterAdmissionPurpose,
) -> Result<Option<ClusterAdmission>, Diagnostic> {
    let mut store = ClusterStore::for_storage_root(storage_root)?;
    if purpose == ClusterAdmissionPurpose::Serve {
        store = store.with_io_scope(omnigraph_storage::StorageIoScope::new())?;
    }
    acquire_with_store(&store, purpose).await
}

/// Admit an embedded graph door before any writable open or native control.
/// Standalone graphs retain their existing admission contract.
pub async fn acquire_graph_admission(
    graph_uri: &str,
    purpose: ClusterAdmissionPurpose,
) -> Result<Option<ClusterAdmission>, Diagnostic> {
    let Some(root) = crate::serve::cluster_root_for_graph_uri(graph_uri).await? else {
        return Ok(None);
    };
    let store = ClusterStore::for_storage_root(&root)?;
    acquire_for_graph(store, graph_uri, purpose, crate::store::log_lock_request)
        .await
        .map(Some)
}

/// Admit a graph using the same fixed provider authority for its cluster probe and lock.
pub async fn acquire_graph_admission_with_binding(
    binding: &omnigraph_storage::CapturedStorageBinding,
    purpose: ClusterAdmissionPurpose,
) -> Result<Option<ClusterAdmission>, Diagnostic> {
    let Some(root) = crate::serve::cluster_root_for_graph_binding(binding).await? else {
        return Ok(None);
    };
    let root_binding = binding
        .for_uri(&root)
        .map_err(|error| Diagnostic::error("storage_root_invalid", "storage", error.to_string()))?;
    acquire_for_graph(
        ClusterStore::for_storage_binding(&root_binding)?,
        binding.uri(),
        purpose,
        crate::store::log_lock_request,
    )
    .await
    .map(Some)
}

/// `announce` receives the requested lock's ID before the request that could
/// install it ([`acquire_with_store_checked`]).
async fn acquire_for_graph(
    mut store: ClusterStore,
    graph_uri: &str,
    purpose: ClusterAdmissionPurpose,
    announce: impl FnOnce(&str) -> std::io::Result<()>,
) -> Result<ClusterAdmission, Diagnostic> {
    if purpose == ClusterAdmissionPurpose::Serve {
        store = store.with_io_scope(omnigraph_storage::StorageIoScope::new())?;
    }
    let canonical = store.canonical_root()?;
    acquire_with_store_checked(&store, purpose.clone(), announce, async |state, _| {
        require_ordinary_purpose(&purpose)?;
        admitted_graph_id(&canonical, &state.applied_revision.graph_roots, graph_uri).map(drop)
    })
    .await?
    .map(|(owner, _)| owner)
    .ok_or_else(missing_state)
}

fn require_ordinary_purpose(purpose: &ClusterAdmissionPurpose) -> Result<(), Diagnostic> {
    if matches!(purpose, ClusterAdmissionPurpose::Reconcile { .. }) {
        return Err(crate::deployment::refusal(
            "cluster_recovery_authorization_required",
            "enter exact-ID recovery with the deployment caller and stopped-writer evidence",
        ));
    }
    Ok(())
}

pub(crate) async fn acquire_with_store(
    store: &ClusterStore,
    purpose: ClusterAdmissionPurpose,
) -> Result<Option<ClusterAdmission>, Diagnostic> {
    acquire_with_store_checked(
        store,
        purpose.clone(),
        crate::store::log_lock_request,
        async |_, _| require_ordinary_purpose(&purpose),
    )
    .await
    .map(|acquired| acquired.map(|(owner, _)| owner))
}

/// The authorization callback evaluates the exact ledger snapshot whose version
/// will condition the stamp, including the winner of every definite conflict.
///
/// `announce` receives the ID of the lock this acquisition requests before
/// the request that could install it, so an owner that stops anywhere after
/// that, during its ledger stamp included, has already reported the lock it
/// may leave. Every acquirer names where it reports: a command's stderr, or a
/// server's log ([`crate::store::log_lock_request`]).
pub(crate) async fn acquire_with_store_checked(
    store: &ClusterStore,
    purpose: ClusterAdmissionPurpose,
    announce: impl FnOnce(&str) -> std::io::Result<()>,
    authorize: impl AsyncFnMut(&ClusterState, &str) -> Result<(), Diagnostic>,
) -> Result<Option<(ClusterAdmission, String)>, Diagnostic> {
    let mut observations = store.observations();
    let Some(state) = store.read_state(&mut observations).await?.state else {
        return Ok(None);
    };
    stamps::require_current_version(&state)?;
    let canonical_root = store.canonical_root()?;
    let mut guard = store
        .acquire_lock(purpose.operation(), &mut observations, announce)
        .await?;
    guard.hold_on_drop();
    let mut budget = StampBudget::default();
    let transferred = stamps::transfer_ledger(
        store,
        guard.lock_id(),
        &purpose,
        None,
        &mut budget,
        authorize,
    )
    .await;
    let (state, stamped_cas) = match transferred {
        Ok(state) => state,
        Err(error)
            if budget.may_release_refused_capture()
                && !matches!(
                    error.code.as_str(),
                    "cluster_admission_lost"
                        | "cluster_admission_superseded"
                        | "cluster_stamp_contention"
                ) =>
        {
            // No ledger PUT took effect. A winner that now refuses this
            // admission is definitive, so release the exact lock after
            // settling I/O, including any heartbeat renewal.
            if let Some(dir) = guard.stop_lease().await {
                store.remove_lease_dir(&dir).await;
            }
            return Err(release_refused_preflight(store, guard.lock_id(), error).await);
        }
        Err(error) => {
            let left = left_lock(guard.lock_id(), &budget, &error);
            return Err(error.leaving(left));
        }
    };
    let serving_deployment = state.deployment_results.as_ref().and_then(|results| {
        results
            .iter()
            .rev()
            .find(|result| {
                result.converged
                    && Some(result.result_revision) == state.applied_revision.result_revision
                    && result.config_digest.is_some()
                    && result.config_digest == state.applied_revision.config_digest
            })
            .cloned()
    });
    let admission = ClusterAdmission(Some(Arc::new(AdmissionOwner {
        changed: Arc::new(tokio::sync::Notify::new()),
        operations: Arc::default(),
        store: store.clone(),
        guard,
        canonical_root,
        graph_roots: state.applied_revision.graph_roots,
        schema_contracts: state
            .applied_revision
            .schema_contracts
            .expect("validated ledger"),
        serving_deployment,
        stamp: state.admission_stamp.expect("transferred ledger"),
        ledger_id: state.ledger_id.expect("validated ledger"),
        operation_budget: Mutex::default(),
        purpose,
    })));
    if admission.owner().purpose == ClusterAdmissionPurpose::Serve
        && let Err(error) = admission.stamp_for_startup().await
    {
        let left = left_lock(
            admission.lock_id(),
            &admission
                .owner()
                .operation_budget
                .lock()
                .expect("stamp budget"),
            &error,
        );
        return Err(error.leaving(left));
    }
    Ok(Some((admission, stamped_cas)))
}

/// The lock a failed acquisition leaves after its lock was created and not
/// released: held as created unless its owner was observed to have lost it,
/// and unconfirmed while a stamp it sent (`budget`) has no settled outcome.
fn left_lock(lock_id: &str, budget: &StampBudget, error: &Diagnostic) -> Option<AdmissionLock> {
    let lock_id = lock_id.to_owned();
    if budget.unresolved() {
        Some(AdmissionLock::Unconfirmed { lock_id })
    } else if error.code == "cluster_admission_lost" {
        None
    } else {
        Some(AdmissionLock::Held { lock_id })
    }
}

/// Canonical process-owner identity for a graph URI, including local aliases.
pub fn canonical_graph_uri(graph_uri: &str) -> Result<String, Diagnostic> {
    omnigraph_storage::normalize_root_uri(graph_uri)
        .and_then(|root| omnigraph_storage::write_queue_root_identity(&root))
        .map_err(|error| {
            Diagnostic::error(
                "storage_root_invalid",
                omnigraph_storage::redacted_storage_uri(graph_uri),
                format!("could not resolve graph storage identity: {error}"),
            )
        })
}

fn missing_operation_record() -> Diagnostic {
    Diagnostic::error(
        "operation_record_missing",
        crate::CLUSTER_OPERATIONS_FILE,
        "the stamped operation record is missing; inspect cluster storage before restarting",
    )
}

fn missing_state() -> Diagnostic {
    Diagnostic::error(
        "cluster_state_missing",
        CLUSTER_STATE_FILE,
        "the admitted cluster no longer has applied state",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const KNOWLEDGE_ROOT: &str = "graphs/knowledge.01K00000000000000000000025.omni";

    fn state_fixture(version: u32, outstanding: bool) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("__cluster")).unwrap();
        std::fs::create_dir_all(dir.path().join(KNOWLEDGE_ROOT)).unwrap();
        let mut state = json!({
            "version": 1,
            "state_revision": 1,
            "applied_revision": {"resources": {
                "graph.knowledge": {"digest": "a".repeat(64)},
                "schema.knowledge": {"digest": "c".repeat(64)}
            }}
        });
        if version >= 2 {
            state["version"] = json!(version);
            if version == crate::types::STAMPED_LEDGER_VERSION {
                state["applied_revision"]["graph_roots"] =
                    json!({"knowledge": KNOWLEDGE_ROOT.strip_prefix("graphs/").unwrap()});
            } else if version == 4 {
                // v4 recorded the location of each root.
                state["applied_revision"]["graph_roots"] = json!({
                    "knowledge": dir.path().canonicalize().unwrap().join(KNOWLEDGE_ROOT)
                });
            }
            if version >= 3 {
                state["admission_stamp"] =
                    json!({"lock_id":"01K00000000000000000000003","generation":1});
            }
            state["ledger_id"] = json!("01K00000000000000000000000");
            state["next_sequence"] = json!(if outstanding { 2 } else { 1 });
            state["deployment_results"] = json!([]);
            state["applied_revision"]["result_revision"] = json!(0);
            state["applied_revision"]["schema_contracts"] = json!({
                "knowledge": {
                    "source_hash": "c".repeat(64),
                    "schema_ir_hash": format!("sha256:{}", "e".repeat(64)),
                    "schema_identity_domain": "01K00000000000000000000010",
                    "schema_identity_version": 2
                }
            });
            if outstanding {
                state["outstanding"] = json!({
                    "id": "01K00000000000000000000000:1:01K00000000000000000000001",
                    "input_digest": "b".repeat(64),
                    "authorization": {
                        "version": 2,
                        "ledger_id": "01K00000000000000000000000",
                        "authority": {"kind": "storage_owner", "actor": null},
                        "base": {"result_revision": 0, "resource_digests": {}, "schema_contracts": {}, "capture_cas": format!("sha256:{}", "d".repeat(64))},
                        "input_digest": "b".repeat(64),
                        "policy_digests": {},
                        "effects": []
                    },
                    "graphs": {},
                    "reserved_ledger_bytes": 4096,
                    "reserved_result_bytes": 1024
                });
            }
        }
        let mut state: crate::types::ClusterState = serde_json::from_value(state).unwrap();
        let digest = crate::expected_state_graph_resource_digest(
            &state,
            "knowledge",
            &state.applied_revision.resources["graph.knowledge"],
        );
        state
            .applied_revision
            .resources
            .get_mut("graph.knowledge")
            .unwrap()
            .digest = digest;
        let resource_digests = crate::config::state_resource_digests(&state);
        if let Some(pending) = &mut state.outstanding {
            pending.authorization.base.graph_roots = state.applied_revision.graph_roots.clone();
            pending.authorization.base.resource_digests = resource_digests;
            pending.authorization.base.schema_contracts =
                state.applied_revision.schema_contracts.clone().unwrap();
        }
        std::fs::write(
            dir.path().join(CLUSTER_STATE_FILE),
            serde_json::to_vec(&state).unwrap(),
        )
        .unwrap();
        dir
    }

    #[tokio::test]
    async fn other_ledger_versions_refuse_writers_and_standalone_keeps_existing_admission() {
        // 6 stands for a version a later build wrote.
        for version in [1, 2, 3, 4, 6] {
            let dir = state_fixture(version, false);
            let graph = dir.path().join(KNOWLEDGE_ROOT);
            assert_eq!(
                acquire_graph_admission(graph.to_str().unwrap(), ClusterAdmissionPurpose::Serve)
                    .await
                    .unwrap_err()
                    .code,
                "unsupported_state_version"
            );
            assert!(!dir.path().join("__cluster/lock.json").exists());
            // The ledger's refusal says which build operates the root, so it
            // is the answer however the graph is selected: by the cluster
            // target and graph ID, and by the path an earlier layout gave it.
            let by_id = crate::resolve_graph_storage_uri(dir.path().to_str().unwrap(), "knowledge")
                .await
                .unwrap_err();
            assert_eq!(by_id.code, "unsupported_state_version", "v{version}");
            let earlier_layout = dir.path().join("graphs/knowledge.omni");
            std::fs::create_dir_all(&earlier_layout).unwrap();
            let by_path = crate::cluster_root_for_graph_uri(earlier_layout.to_str().unwrap())
                .await
                .unwrap_err();
            assert_eq!(by_path, by_id, "v{version}");
            assert!(
                acquire_graph_admission(
                    dir.path().join("standalone.omni").to_str().unwrap(),
                    ClusterAdmissionPurpose::GraphOperation
                )
                .await
                .unwrap()
                .is_none()
            );
        }
    }

    #[tokio::test]
    async fn managed_graph_cannot_fall_back_to_standalone_after_its_ledger_disappears_issue_1589() {
        let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
        let graph = dir.path().join(KNOWLEDGE_ROOT);
        let uri = graph.to_str().unwrap();
        let identified = crate::serve::cluster_root_for_graph_uri(uri)
            .await
            .unwrap()
            .unwrap();
        let store = ClusterStore::for_storage_root(&identified).unwrap();
        std::fs::remove_file(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
        assert_eq!(
            acquire_for_graph(
                store,
                uri,
                ClusterAdmissionPurpose::GraphOperation,
                crate::store::log_lock_request
            )
            .await
            .unwrap_err()
            .code,
            "cluster_state_missing"
        );
    }

    #[tokio::test]
    async fn direct_reads_and_writes_refuse_another_incarnation_of_an_applied_graph() {
        let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
        let active = dir.path().join(KNOWLEDGE_ROOT);
        let retired = dir
            .path()
            .join("graphs/knowledge.01K00000000000000000000024.omni");
        // Simulate a late write leaving an old physical root behind.
        std::fs::create_dir(&retired).unwrap();
        std::fs::write(retired.join("late-write"), "retired").unwrap();
        let old_layout = dir.path().join("graphs/knowledge.omni");
        for refused in [&retired, &old_layout] {
            let uri = refused.to_str().unwrap();
            assert_eq!(
                crate::GraphReadAuthority::capture(uri, None)
                    .await
                    .unwrap_err()
                    .code,
                "cluster_graph_root_mismatch",
            );
            assert_eq!(
                acquire_graph_admission(uri, ClusterAdmissionPurpose::GraphOperation)
                    .await
                    .unwrap_err()
                    .code,
                "cluster_graph_root_mismatch",
            );
            assert!(!dir.path().join("__cluster/lock.json").exists());
        }
        let uri = active.to_str().unwrap();
        assert!(
            crate::GraphReadAuthority::capture(uri, None)
                .await
                .unwrap()
                .is_some()
        );
        let owner = acquire_graph_admission(uri, ClusterAdmissionPurpose::GraphOperation)
            .await
            .unwrap()
            .unwrap();
        owner.validate_graph_uri(uri).await.unwrap();
        assert_eq!(
            owner
                .validate_graph_uri(retired.to_str().unwrap())
                .await
                .unwrap_err()
                .code,
            "cluster_graph_root_mismatch",
        );
    }

    #[tokio::test]
    async fn empty_serving_snapshot_requires_the_owner_of_its_captured_revision() {
        let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
        let root = dir.path().to_str().unwrap();
        let path = dir.path().join(CLUSTER_STATE_FILE);
        let mut state: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        let revision = &mut state["applied_revision"];
        revision["resources"] = json!({});
        revision["graph_roots"] = json!({});
        revision["schema_contracts"] = json!({});
        revision["config_digest"] = json!("b".repeat(64));
        std::fs::write(path, serde_json::to_vec(&state).unwrap()).unwrap();

        let owner = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
            .await
            .unwrap()
            .unwrap();
        assert!(
            owner
                .capture_serving_snapshot()
                .await
                .unwrap()
                .graphs
                .is_empty()
        );
        crate::force_unlock_storage_root(root, owner.lock_id())
            .await
            .unwrap();
        let successor = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            owner.capture_serving_snapshot().await.unwrap_err()[0].code,
            "cluster_admission_superseded",
        );
        assert!(
            successor
                .capture_serving_snapshot()
                .await
                .unwrap()
                .graphs
                .is_empty()
        );
        successor.release_after_settlement().await.unwrap();
    }

    #[tokio::test]
    async fn stamped_admission_is_exclusive_and_abandonment_never_unlocks() {
        let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
        let root = dir.path().to_str().unwrap();
        let owner = acquire_cluster_admission(root, ClusterAdmissionPurpose::GraphOperation)
            .await
            .unwrap()
            .unwrap();
        let lock_id = owner.lock_id().to_string();
        let clone = owner.clone();
        let error = owner.release_after_settlement().await.unwrap_err();
        assert_eq!(error.code, "cluster_admission_in_use");
        assert_eq!(clone.lock_id(), lock_id);
        let blocked = acquire_cluster_admission(root, ClusterAdmissionPurpose::Deployment)
            .await
            .unwrap_err();
        assert_eq!(blocked.code, "state_lock_held");
        drop(clone);
        assert!(dir.path().join("__cluster/lock.json").exists());
        let blocked = acquire_graph_admission(
            dir.path().join(KNOWLEDGE_ROOT).to_str().unwrap(),
            ClusterAdmissionPurpose::GraphOperation,
        )
        .await
        .unwrap_err();
        assert_eq!(blocked.code, "state_lock_held");
    }

    #[tokio::test]
    async fn explicit_settled_release_allows_the_next_owner() {
        let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
        let root = dir.path().to_str().unwrap();
        let owner = acquire_cluster_admission(root, ClusterAdmissionPurpose::GraphOperation)
            .await
            .unwrap()
            .unwrap();
        let graph = dir.path().join(KNOWLEDGE_ROOT);
        assert_eq!(
            owner
                .expected_serving_schema_contract(graph.to_str().unwrap())
                .unwrap_err()
                .code,
            "cluster_admission_purpose_mismatch"
        );
        owner.release_after_settlement().await.unwrap();
        assert!(!dir.path().join("__cluster/lock.json").exists());
        let next = acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
            .await
            .unwrap()
            .unwrap();
        let expected = next
            .expected_serving_schema_contract(graph.to_str().unwrap())
            .unwrap();
        assert_eq!(expected.source_hash, "c".repeat(64));
        // The admitted contract is metadata. Even an absent manifest does not
        // prevent its capture; graph-open errors belong to per-graph startup.
        assert!(!graph.join("__manifest").exists());
        next.release_after_settlement().await.unwrap();
    }

    /// A direct command's acquisition announces the lock it requests while
    /// the root holds no lock yet, and an acquisition whose ledger stamp then
    /// fails keeps the lock it left beside the admissions it holds, by that
    /// announced ID: held after a refused stamp, unconfirmed after an
    /// unresolved one. The command's end reads exactly this
    /// (`DirectGraphAdmissions::into_parts`).
    #[tokio::test]
    async fn a_failed_direct_acquisition_keeps_the_lock_it_announced() {
        use crate::storage_faults::{LedgerStampFault, ledger_stamp_fault};
        for fault in [LedgerStampFault::Refused, LedgerStampFault::Unresolved] {
            let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
            let root = dir.path().to_str().unwrap();
            let lock_path = dir.path().join("__cluster/lock.json");
            let graph = dir.path().join(KNOWLEDGE_ROOT);
            let binding = omnigraph_storage::CapturedStorageBinding::capture(
                graph.to_str().unwrap(),
                &omnigraph_storage::StorageDestination::Local,
            )
            .unwrap();
            let mut owners = DirectGraphAdmissions::decorating_storage(ledger_stamp_fault(fault));
            let mut announced = None;
            let error = owners
                .acquire(&binding, root, |_, lock_id| {
                    assert!(!lock_path.exists(), "announced before the lock request");
                    announced = Some(lock_id.to_owned());
                    Ok(())
                })
                .await
                .unwrap_err();
            let announced = announced.expect("the acquisition announced its lock");
            let lock: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&lock_path).unwrap()).unwrap();
            assert_eq!(lock["lock_id"], announced.as_str(), "{fault:?}");
            let expected = match fault {
                LedgerStampFault::Refused => AdmissionLock::Held { lock_id: announced },
                LedgerStampFault::Unresolved => AdmissionLock::Unconfirmed { lock_id: announced },
            };
            assert_eq!(error.admission_lock.as_ref(), Some(&expected), "{error:?}");
            let (held, left) = owners.into_parts();
            assert!(held.is_empty());
            assert_eq!(
                left,
                vec![LeftAdmissionLock {
                    root: binding.for_uri(root).unwrap().uri().to_owned(),
                    lock: expected,
                }],
                "{fault:?}"
            );
        }
    }

    /// A converged direct apply (#1359) relies on the release itself to refuse
    /// uncertain storage: unlike the server, it checks nothing before the call.
    #[tokio::test]
    async fn uncertain_scope_keeps_the_lock_through_a_settled_release_issue_1359() {
        let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
        let root = dir.path().to_str().unwrap();
        let store = crate::store::ClusterStore::for_storage_root(root)
            .unwrap()
            .with_io_scope(omnigraph_storage::StorageIoScope::new())
            .unwrap();
        let owner = acquire_with_store(&store, ClusterAdmissionPurpose::Deployment)
            .await
            .unwrap()
            .unwrap();
        let lock_id = owner.lock_id().to_owned();
        let graph = dir.path().join(KNOWLEDGE_ROOT);
        let adapter = owner
            .store()
            .graph_storage(graph.to_str().unwrap())
            .await
            .unwrap();
        // A write to a mutable key, abandoned in flight: the payload is large
        // enough that the local write cannot finish within its first poll.
        let payload = "x".repeat(64 << 20);
        let target = graph.join("_refs/probe.json");
        let write = adapter.write_text(target.to_str().unwrap(), &payload);
        let _ = tokio::time::timeout(std::time::Duration::ZERO, write).await;
        let error = owner.release_after_settlement().await.unwrap_err();
        assert_eq!(error.code, "cluster_admission_io_uncertain");
        // No release request was sent, so the error names the lock as held.
        assert_eq!(
            error.admission_lock,
            Some(AdmissionLock::Held {
                lock_id: lock_id.clone()
            })
        );
        let lock = std::fs::read_to_string(dir.path().join("__cluster/lock.json")).unwrap();
        assert!(lock.contains(&lock_id), "{lock}");
    }

    #[tokio::test]
    async fn exclusive_wait_observes_actual_clone_drop_and_cancellation_keeps_lock() {
        use std::{future::Future, task::Poll, time::Duration};

        for refused_release in [false, true] {
            let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
            let owner = acquire_cluster_admission(
                dir.path().to_str().unwrap(),
                ClusterAdmissionPurpose::Serve,
            )
            .await
            .unwrap()
            .unwrap();
            let held = owner.clone();
            let lock = dir.path().join("__cluster/lock.json");
            let before = std::fs::read(&lock).unwrap();
            {
                let mut cancelled = std::pin::pin!(owner.wait_for_exclusive_owner());
                std::future::poll_fn(|cx| {
                    assert!(cancelled.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            }
            assert_eq!(std::fs::read(&lock).unwrap(), before);
            {
                let mut waiting = std::pin::pin!(owner.wait_for_exclusive_owner());
                std::future::poll_fn(|cx| {
                    assert!(waiting.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                if refused_release {
                    assert_eq!(
                        held.release_after_settlement().await.unwrap_err().code,
                        "cluster_admission_in_use"
                    );
                } else {
                    drop(held);
                }
                tokio::time::timeout(Duration::from_secs(1), waiting)
                    .await
                    .expect("the actual final clone drop must wake the waiter");
            }
            assert_eq!(std::fs::read(&lock).unwrap(), before);
            owner.release_after_settlement().await.unwrap();
            assert!(!lock.exists());
        }
    }

    #[tokio::test]
    async fn outstanding_allows_only_exact_original_reconciliation() {
        let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, true);
        let root = dir.path().to_str().unwrap();
        let state_before = std::fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap();
        let graph = dir.path().join(KNOWLEDGE_ROOT);
        let refused = crate::GraphReadAuthority::capture(graph.to_str().unwrap(), None)
            .await
            .unwrap_err();
        assert_eq!(refused.code, "cluster_deployment_outstanding");
        assert!(!dir.path().join("__cluster/lock.json").exists());
        assert_eq!(
            std::fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
            state_before
        );
        for purpose in [
            ClusterAdmissionPurpose::Serve,
            ClusterAdmissionPurpose::GraphOperation,
            ClusterAdmissionPurpose::Deployment,
            ClusterAdmissionPurpose::Reconcile {
                deployment_id: "01K00000000000000000000000:1:01K00000000000000000000002".into(),
            },
        ] {
            let error = acquire_cluster_admission(root, purpose).await.unwrap_err();
            assert_eq!(error.code, "cluster_deployment_outstanding");
            assert!(!dir.path().join("__cluster/lock.json").exists());
        }
        let purpose = ClusterAdmissionPurpose::Reconcile {
            deployment_id: "01K00000000000000000000000:1:01K00000000000000000000001".into(),
        };
        assert_eq!(
            acquire_cluster_admission(root, purpose.clone())
                .await
                .unwrap_err()
                .code,
            "cluster_recovery_authorization_required"
        );
        let refused = acquire_with_store_checked(
            &ClusterStore::for_storage_root(root).unwrap(),
            purpose.clone(),
            crate::store::log_lock_request,
            async |_, _| {
                Err(crate::deployment::refusal(
                    "authorization_denied",
                    "test grant",
                ))
            },
        )
        .await
        .unwrap_err();
        assert_eq!(refused.code, "authorization_denied");
        assert_eq!(
            std::fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap(),
            state_before
        );
        let (owner, _) = acquire_with_store_checked(
            &ClusterStore::for_storage_root(root).unwrap(),
            purpose,
            crate::store::log_lock_request,
            async |_, _| Ok(()),
        )
        .await
        .unwrap()
        .unwrap();
        let mut after: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.path().join(CLUSTER_STATE_FILE)).unwrap())
                .unwrap();
        let mut before: serde_json::Value = serde_json::from_slice(&state_before).unwrap();
        assert_eq!(
            after["admission_stamp"],
            json!({"lock_id":owner.lock_id(),"generation":2})
        );
        after.as_object_mut().unwrap().remove("admission_stamp");
        before.as_object_mut().unwrap().remove("admission_stamp");
        assert_eq!(after, before);
        owner.release_after_settlement().await.unwrap();
        assert_eq!(
            acquire_cluster_admission(root, ClusterAdmissionPurpose::Serve)
                .await
                .unwrap_err()
                .code,
            "cluster_deployment_outstanding"
        );
    }

    #[tokio::test]
    async fn admission_preserves_unusable_operation_record_and_serves_graph_issue_1589() {
        let foreign = crate::OperationRecord::new("01K00000000000000000000005");
        for (code, bytes) in [
            (
                "operation_record_foreign",
                crate::operations::encode(&foreign).unwrap(),
            ),
            ("operation_record_invalid", "{broken".to_owned()),
        ] {
            let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
            let record = dir.path().join(crate::CLUSTER_OPERATIONS_FILE);
            std::fs::write(&record, &bytes).unwrap();
            let owner = acquire_cluster_admission(
                dir.path().to_str().unwrap(),
                ClusterAdmissionPurpose::Serve,
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                owner
                    .expected_serving_schema_contract(
                        dir.path().join(KNOWLEDGE_ROOT).to_str().unwrap()
                    )
                    .is_ok()
            );
            let uri = dir.path().join(KNOWLEDGE_ROOT);
            let uri = uri.to_str().unwrap();
            owner.validate_serving_graph("knowledge", uri).unwrap();
            assert_eq!(
                owner.validate_serving_graph("other", uri).unwrap_err().code,
                "cluster_graph_root_mismatch"
            );
            let error = owner.peek_operations().await.unwrap_err();
            assert_eq!(error.code, code);
            assert_eq!(std::fs::read_to_string(record).unwrap(), bytes);
            owner.release_after_settlement().await.unwrap();
        }
    }

    #[tokio::test]
    async fn retired_admission_cannot_write_or_release_the_successor_issue_1589() {
        let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
        let store = ClusterStore::for_storage_root(dir.path().to_str().unwrap()).unwrap();
        let a = acquire_with_store(&store, ClusterAdmissionPurpose::Serve)
            .await
            .unwrap()
            .unwrap();
        let (old, old_version) = a.peek_operations().await.unwrap().unwrap();
        // Complete an external ownership transfer while retaining the old
        // handle so its delayed read, PUT and cleanup can all be exercised.
        store.release_settled(a.lock_id()).await.unwrap();
        let b = acquire_with_store(&store, ClusterAdmissionPurpose::Serve)
            .await
            .unwrap()
            .unwrap();
        let (new, new_version) = b.peek_operations().await.unwrap().unwrap();
        assert_eq!(b.stamp().generation, a.stamp().generation + 1);
        let gate = a.lock_operations().await;
        let graph = dir.path().join(KNOWLEDGE_ROOT);
        assert_eq!(
            a.graph_policy(graph.to_str().unwrap())
                .await
                .err()
                .expect("old admission cannot borrow current policy")
                .code,
            "cluster_admission_superseded"
        );
        assert_eq!(
            a.peek_operations().await.unwrap_err().code,
            "cluster_admission_superseded"
        );
        assert_eq!(
            a.write_operations(&gate, &new, Some(&new_version))
                .await
                .unwrap_err()
                .code,
            "cluster_admission_superseded"
        );
        assert_eq!(
            a.write_operations(&gate, &old, Some(&old_version))
                .await
                .unwrap_err()
                .code,
            "cluster_admission_lost"
        );
        assert!(a.release_after_settlement().await.is_err());
        assert_eq!(
            b.peek_operations().await.unwrap().unwrap(),
            (new, new_version)
        );
        b.release_after_settlement().await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn graph_aliases_share_admission_and_inventory_cannot_escape_it() {
        let dir = state_fixture(crate::types::STAMPED_LEDGER_VERSION, false);
        let alias_dir = tempfile::tempdir().unwrap();
        let alias = alias_dir.path().join("any-name");
        std::os::unix::fs::symlink(dir.path().join(KNOWLEDGE_ROOT), &alias).unwrap();
        let owner = acquire_graph_admission(
            alias.to_str().unwrap(),
            ClusterAdmissionPurpose::GraphOperation,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            acquire_cluster_admission(dir.path().to_str().unwrap(), ClusterAdmissionPurpose::Serve)
                .await
                .unwrap_err()
                .code,
            "state_lock_held"
        );
        // Execution uses the destination frozen at capture. Retargeting the
        // original alias must not make that managed destination look standalone.
        let binding = omnigraph_storage::CapturedStorageBinding::capture(
            alias.to_str().unwrap(),
            &omnigraph_storage::StorageDestination::Local,
        )
        .unwrap();
        let standalone = alias_dir.path().join("standalone.omni");
        std::fs::create_dir(&standalone).unwrap();
        std::fs::remove_file(&alias).unwrap();
        std::os::unix::fs::symlink(&standalone, &alias).unwrap();
        assert_eq!(
            acquire_graph_admission_with_binding(&binding, ClusterAdmissionPurpose::GraphOperation)
                .await
                .unwrap_err()
                .code,
            "state_lock_held"
        );
        owner.release_after_settlement().await.unwrap();
        let unknown = dir
            .path()
            .join("graphs/unknown.01K00000000000000000000025.omni");
        assert_eq!(
            acquire_graph_admission(
                unknown.to_str().unwrap(),
                ClusterAdmissionPurpose::GraphOperation
            )
            .await
            .unwrap_err()
            .code,
            "graph_not_applied"
        );
        assert!(!dir.path().join("__cluster/lock.json").exists());

        std::fs::remove_dir(dir.path().join(KNOWLEDGE_ROOT)).unwrap();
        std::os::unix::fs::symlink(alias_dir.path(), dir.path().join(KNOWLEDGE_ROOT)).unwrap();
        assert_eq!(
            acquire_graph_admission(
                dir.path().join(KNOWLEDGE_ROOT).to_str().unwrap(),
                ClusterAdmissionPurpose::GraphOperation
            )
            .await
            .unwrap_err()
            .code,
            "cluster_graph_root_mismatch"
        );
        let escaped = omnigraph_storage::CapturedStorageBinding::capture(
            dir.path().join(KNOWLEDGE_ROOT).to_str().unwrap(),
            &omnigraph_storage::StorageDestination::Local,
        )
        .unwrap();
        assert_eq!(
            acquire_graph_admission_with_binding(&escaped, ClusterAdmissionPurpose::GraphOperation)
                .await
                .unwrap_err()
                .code,
            "cluster_graph_root_mismatch"
        );
        assert!(!dir.path().join("__cluster/lock.json").exists());
    }
}
