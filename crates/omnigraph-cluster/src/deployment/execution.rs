//! Deployment execution: acceptance, per-graph invocation, settlement and
//! recovery of the deployment ledger.
//!
//! A graph-birth claim binds the canonical root, the exact source and IR
//! contract and the genesis identity, and reconciliation accepts only that
//! birth, never matching text. Under explicit prior-owner quiescence,
//! settlement may abandon an exact owned, unpublished, empty birth and leave a
//! successor free to create a new identity. Graph creation records its
//! authenticated initiator in the deployment result; engine genesis stays
//! actorless, and later schema commits record their actor in the engine
//! receipt. Foreign, committed or advanced roots are kept and refused. The
//! durable claim remains until cleanup completes, and interrupted cleanup
//! resumes. A later creation may reuse a bounded empty local directory tree
//! that cleanup left, with engine preparation still proving an empty target;
//! files, symlinks and cloud markers refuse.

use super::*;
use crate::authorization::AppliedPolicies;
use omnigraph_policy::PolicyAction;
use omnigraph_seams::decide_seam;

pub(super) async fn read_existing(
    store: &ClusterStore,
) -> Result<(ClusterState, String), Diagnostic> {
    let snapshot = store.read_state(&mut store.observations()).await?;
    Ok((
        snapshot
            .state
            .ok_or_else(|| refusal("state_missing", "cluster ledger is missing"))?,
        snapshot
            .state_cas
            .ok_or_else(|| refusal("state_missing", "cluster ledger is missing"))?,
    ))
}

fn require_deployment_ledger(state: &ClusterState) -> Result<(), Diagnostic> {
    if !matches!(state.version, 2 | crate::types::STAMPED_LEDGER_VERSION) {
        return Err(refusal(
            "ledger_upgrade_required",
            format!(
                "deployment inspection requires ledger v2 or v{}; for a v1 root, stop writers and run cluster upgrade-ledger --writers-stopped for read-only inspection",
                crate::types::STAMPED_LEDGER_VERSION
            ),
        ));
    }
    validate_state(state)
}

async fn policies(
    store: &ClusterStore,
    state: &ClusterState,
    caller: &DeploymentCaller,
) -> Result<AppliedPolicies, Diagnostic> {
    caller.authority()?;
    let policies = match caller {
        DeploymentCaller::StorageOwner { .. } => {
            AppliedPolicies::load_optional(store, state).await?
        }
        DeploymentCaller::AuthenticatedIdentity(identity) => {
            let policies = AppliedPolicies::load(store, state).await?;
            // Configuration management includes ledger/receipt metadata. Graph
            // Read gates graph data, not unrelated cluster inventory; schema
            // effects enforce their graph actions separately during preflight.
            policies.check_cluster(identity.actor())?;
            policies
        }
    };
    Ok(policies)
}

pub(super) fn authorize_bootstrap_bundle(
    bundle: &DeploymentBundle,
    caller: &DeploymentCaller,
) -> Result<(), Diagnostic> {
    if let DeploymentCaller::AuthenticatedIdentity(identity) = caller {
        identity.check_bootstrap_input(
            &bundle.config_digest,
            &bundle
                .resources
                .iter()
                .map(|(address, resource)| (address.clone(), resource.digest.clone()))
                .collect(),
        )?;
        let address = bundle
            .resources
            .iter()
            .find(|(_, resource)| {
                resource
                    .applies_to
                    .as_ref()
                    .is_some_and(|bindings| bindings.iter().any(|binding| binding == "cluster"))
            })
            .map(|(address, _)| address)
            .ok_or_else(|| {
                refusal(
                    "bootstrap_policy_required",
                    "initialization must install a cluster management policy",
                )
            })?;
        let policy =
            omnigraph_policy::PolicyEngine::load_cluster_from_source(source_for(bundle, address)?)
                .map_err(|error| refusal("bootstrap_policy_required", error.to_string()))?;
        let decision = policy
            .authorize(
                identity.actor(),
                &omnigraph_policy::PolicyRequest {
                    action: PolicyAction::ConfigManage,
                    branch: None,
                    target_branch: None,
                },
            )
            .map_err(|error| refusal("policy_evaluation_failed", error.to_string()))?;
        if !decision.allowed {
            return Err(refusal("policy_denied", decision.message));
        }
    }
    Ok(())
}

async fn deployment_policies(
    store: &ClusterStore,
    state: &ClusterState,
    bundle: &DeploymentBundle,
    caller: &DeploymentCaller,
) -> Result<AppliedPolicies, Diagnostic> {
    if let DeploymentCaller::AuthenticatedIdentity(identity) = caller {
        if identity.has_bootstrap_authority() {
            authorize_bootstrap_bundle(bundle, caller)?;
            if !pristine_bootstrap_state(state) {
                return Err(refusal(
                    "bootstrap_already_initialized",
                    "bootstrap authority cannot operate on an initialized cluster",
                ));
            }
            return AppliedPolicies::load_optional(store, state).await;
        }
    }
    let applied = match caller {
        DeploymentCaller::StorageOwner { .. } => {
            AppliedPolicies::load_optional(store, state).await?
        }
        DeploymentCaller::AuthenticatedIdentity(identity) => {
            let policies = AppliedPolicies::load(store, state).await?;
            policies.check_deployment(identity.actor(), state, bundle)?;
            policies
        }
    };
    if !pristine_bootstrap_state(state) {
        policy_analysis::enforce_captured(bundle, Some((state, &applied)))?;
    }
    Ok(applied)
}

/// A failed first installation can install the cluster freeze before
/// creating all graphs. Only fresh attempts at the exact same input can
/// finish that baseline. Losing any receipt or admitting another input
/// ends the exception. No receipt conveys authority to deploy.
pub(crate) fn unfinished_initial_graphs<'a>(
    state: &'a ClusterState,
    bundle: &CapturedDeployment,
) -> Result<BTreeSet<&'a str>, Diagnostic> {
    let results = state.deployment_results.as_deref().unwrap_or_default();
    let Some(first) = results.first() else {
        return Ok(BTreeSet::new());
    };
    if state.outstanding.is_some()
        || state.applied_revision.config_digest.is_some()
        || state.next_sequence != Some(results.len() as u64 + 1)
        || !first.base.resource_digests.is_empty()
        || !first.base.schema_contracts.is_empty()
        || !first.base.graph_roots.is_empty()
    {
        return Ok(BTreeSet::new());
    }
    let mut revision = 0;
    for (index, result) in results.iter().enumerate() {
        if DeploymentId::parse(&result.id)?.sequence != index as u64 + 1
            || result.base.result_revision != revision
            || result.converged
            || result.config_digest.is_some()
            || result.input_digest != first.input_digest
        {
            return Ok(BTreeSet::new());
        }
        revision = result.result_revision;
    }
    if state.applied_revision.result_revision != Some(revision)
        || bundle.input_digest()? != first.input_digest
    {
        return Ok(BTreeSet::new());
    }
    Ok(first
        .graphs
        .keys()
        .filter(|graph| {
            !state
                .applied_revision
                .resources
                .contains_key(&graph_address(graph))
                && results.iter().all(|result| {
                    matches!(
                        result.graphs.get(*graph),
                        Some(
                            GraphDeploymentResult::NotAttempted
                                | GraphDeploymentResult::Refused { .. }
                        )
                    )
                })
        })
        .map(String::as_str)
        .collect())
}

// Before first convergence there is no applied management policy. Only the
// exact trusted bootstrap capability may inspect or settle its own accepted
// original invocation; an empty ledger by itself grants no authority.
async fn lookup_policies(
    store: &ClusterStore,
    state: &ClusterState,
    caller: &DeploymentCaller,
    id: Option<&str>,
) -> Result<AppliedPolicies, Diagnostic> {
    if let DeploymentCaller::AuthenticatedIdentity(identity) = caller {
        if identity.has_bootstrap_authority() && state.applied_revision.resources.is_empty() {
            let pending = state
                .outstanding
                .as_ref()
                .filter(|pending| {
                    Some(pending.id.as_str()) == id
                        && pending.authorization.base.resource_digests.is_empty()
                        && pending.authorization.authority.actor.as_deref()
                            == Some(identity.actor())
                })
                .ok_or_else(|| {
                    refusal(
                        "bootstrap_authority_mismatch",
                        "bootstrap capability may observe only its original accepted invocation",
                    )
                })?;
            let bundle = store.read_deployment_bundle(&pending.input_digest).await?;
            authorize_bootstrap_bundle(&bundle, caller)?;
            validate_accepted_bundle(&bundle, pending, &store.canonical_root()?)?;
            return AppliedPolicies::load_optional(store, state).await;
        }
    }
    policies(store, state, caller).await
}

/// A deployer needs the target and sequence before submitting, and may
/// observe its own retries. Recovery separately requires owner authority.
async fn authorize_observation(
    store: &ClusterStore,
    state: &ClusterState,
    caller: &DeploymentCaller,
    id: Option<&str>,
) -> Result<(), Diagnostic> {
    if let DeploymentCaller::AuthenticatedIdentity(identity) = caller
        && !identity.has_bootstrap_authority()
    {
        let policy = AppliedPolicies::load(store, state).await?;
        if policy.deployment_authority(identity.actor())? == PolicyAction::Deploy
            && let Some(id) = id
            && !initiated_by(state, id, identity)
            // A poll may race acceptance or lose the sequence to another
            // submitter. Only an exact retained match carries a payload.
            && !matches!(
                lookup(state, id)?,
                DeploymentLookup::NotRecorded
                    | DeploymentLookup::DifferentLedger
                    | DeploymentLookup::IdentityMismatch
                    | DeploymentLookup::ResultExpired { .. }
            )
        {
            return Err(refusal(
                "policy_denied",
                "only a cluster owner or the authenticated initiator may inspect a recorded deployment",
            ));
        }
    } else {
        lookup_policies(store, state, caller, id).await?;
    }
    Ok(())
}

fn graph_ids(state: &ClusterState) -> Vec<String> {
    state
        .applied_revision
        .resources
        .keys()
        .filter_map(|address| match resource_kind(address) {
            ResourceKind::Graph(graph) => Some(graph),
            _ => None,
        })
        .collect()
}

/// Ledger-only lookup. Missing/expired evidence never authorizes replay.
pub async fn deployment_status(
    root: &str,
    id: Option<&str>,
    caller: &DeploymentCaller,
) -> Result<DeploymentStatus, Diagnostic> {
    deployment_status_in_store(ClusterStore::for_storage_root(root)?, id, caller).await
}

/// Ledger lookup against an already captured storage destination.
pub async fn deployment_status_with_binding(
    binding: &omnigraph_storage::CapturedStorageBinding,
    id: Option<&str>,
    caller: &DeploymentCaller,
) -> Result<DeploymentStatus, Diagnostic> {
    deployment_status_in_store(ClusterStore::for_storage_binding(binding)?, id, caller).await
}

/// [`deployment_status`] through an admission's own store. A cluster root
/// read through a base keeps its catalog payloads in the base, which a store
/// rebuilt from the root's URI does not read.
pub async fn deployment_status_under_admission(
    admission: &ClusterAdmission,
    id: Option<&str>,
    caller: &DeploymentCaller,
) -> Result<DeploymentStatus, Diagnostic> {
    deployment_status_in_store(admission.store(), id, caller).await
}

async fn deployment_status_in_store(
    store: ClusterStore,
    id: Option<&str>,
    caller: &DeploymentCaller,
) -> Result<DeploymentStatus, Diagnostic> {
    let (state, _) = read_existing(&store).await?;
    require_deployment_ledger(&state)?;
    authorize_observation(&store, &state, caller, id).await?;
    let mut observations = store.observations();
    let mut diagnostics = Vec::new();
    store
        .observe_lock(&mut observations, &mut diagnostics)
        .await;
    if let Some(error) = diagnostics.into_iter().next() {
        return Err(error);
    }
    Ok(DeploymentStatus {
        canonical_root: store.canonical_root()?,
        ledger_id: state.ledger_id.clone().unwrap(),
        state_revision: state.state_revision,
        result_revision: state.applied_revision.result_revision.unwrap(),
        next_sequence: state.next_sequence.unwrap(),
        lock_id: observations.lock_id,
        outstanding_id: state.outstanding_deployment_id().map(str::to_owned),
        lookup: id.map(|id| lookup(&state, id)).transpose()?,
    })
}

/// Read one durable invocation without disclosing the current cluster status.
/// Only an owner or the authenticated initiator may read a retained payload.
/// A current deployer may also observe outcomes without a payload. Expired
/// evidence and storage-owner attribution never prove who initiated a request.
pub async fn deployment_receipt(
    root: &str,
    id: &str,
    identity: &IdentityAuthorization,
) -> Result<(DeploymentLookup, u64), Diagnostic> {
    deployment_receipt_in_store(ClusterStore::for_storage_root(root)?, id, identity).await
}

/// [`deployment_receipt`] through an admission's own store, for a cluster
/// root read through a base.
pub async fn deployment_receipt_under_admission(
    admission: &ClusterAdmission,
    id: &str,
    identity: &IdentityAuthorization,
) -> Result<(DeploymentLookup, u64), Diagnostic> {
    deployment_receipt_in_store(admission.store(), id, identity).await
}

async fn deployment_receipt_in_store(
    store: ClusterStore,
    id: &str,
    identity: &IdentityAuthorization,
) -> Result<(DeploymentLookup, u64), Diagnostic> {
    let (state, _) = read_existing(&store).await?;
    require_deployment_ledger(&state)?;
    // The original initiator can still fetch this exact retained receipt
    // after revocation. All other polls require current authority.
    if !initiated_by(&state, id, identity) {
        authorize_observation(
            &store,
            &state,
            &DeploymentCaller::AuthenticatedIdentity(identity.clone()),
            Some(id),
        )
        .await?;
    }
    Ok((
        lookup(&state, id)?,
        state.applied_revision.result_revision.unwrap(),
    ))
}

fn initiated_by(state: &ClusterState, id: &str, identity: &IdentityAuthorization) -> bool {
    let authority = state
        .outstanding
        .as_ref()
        .filter(|pending| pending.id == id)
        .map(|pending| &pending.authorization.authority)
        .or_else(|| {
            state
                .deployment_results
                .as_ref()?
                .iter()
                .find(|result| result.id == id)
                .map(|result| &result.authority)
        });
    authority.is_some_and(|authority| {
        authority.kind == AuthorityKind::AuthenticatedIdentity
            && authority.actor.as_deref() == Some(identity.actor())
    })
}

fn lookup(state: &ClusterState, requested: &str) -> Result<DeploymentLookup, Diagnostic> {
    let id = DeploymentId::parse(requested)?;
    if Some(id.ledger.as_str()) != state.ledger_id.as_deref() {
        return Ok(DeploymentLookup::DifferentLedger);
    }
    if let Some(pending) = &state.outstanding {
        if pending.id == requested {
            return Ok(DeploymentLookup::Outstanding {
                id: requested.to_owned(),
                input_digest: pending.input_digest.clone(),
                graphs: pending
                    .graphs
                    .iter()
                    .map(|(graph, entry)| {
                        (
                            graph.clone(),
                            match entry.state {
                                GraphDeploymentState::NotStarted => "not_started",
                                GraphDeploymentState::Started => "started",
                                GraphDeploymentState::Settled { .. } => "settled",
                            }
                            .to_owned(),
                        )
                    })
                    .collect(),
            });
        }
        if DeploymentId::parse(&pending.id)?.sequence == id.sequence {
            return Ok(DeploymentLookup::IdentityMismatch);
        }
    }
    for result in state.deployment_results.as_ref().unwrap() {
        if result.id == requested {
            return Ok(DeploymentLookup::Complete {
                result: result.clone(),
            });
        }
        if DeploymentId::parse(&result.id)?.sequence == id.sequence {
            return Ok(DeploymentLookup::IdentityMismatch);
        }
    }
    Ok(if id.sequence < state.next_sequence.unwrap() {
        DeploymentLookup::ResultExpired {
            acceptance: "unknown".into(),
            outcome: "unknown".into(),
        }
    } else {
        DeploymentLookup::NotRecorded
    })
}

/// Exact-ID emergency unlock. The operator must exclude new admissions and
/// other releases and establish prior native/control-I/O quiescence first.
pub async fn force_unlock_storage_root(root: &str, lock_id: &str) -> Result<(), Diagnostic> {
    let store = ClusterStore::for_storage_root(root)?;
    store.force_unlock(lock_id, &mut store.observations()).await
}

/// Exact-ID unlock with fixed provider authority.
pub async fn force_unlock_storage_binding(
    binding: &omnigraph_storage::CapturedStorageBinding,
    lock_id: &str,
) -> Result<(), Diagnostic> {
    let store = ClusterStore::for_storage_binding(binding)?;
    store.force_unlock(lock_id, &mut store.observations()).await
}

async fn capture_applied_graph_contracts(
    store: &ClusterStore,
    state: &ClusterState,
) -> Result<BTreeMap<String, omnigraph::db::SchemaContractDigest>, Diagnostic> {
    let mut diagnostics = Vec::new();
    if !validate_state_graph_resource_digests(state, &mut diagnostics) {
        return Err(diagnostics.remove(0));
    }
    let mut contracts = BTreeMap::new();
    for graph in graph_ids(state) {
        let uri = store.legacy_graph_root(&graph)?;
        Omnigraph::ensure_no_pending_recovery_with_storage(&uri, store.graph_storage(&uri).await?)
            .await
            .map_err(|e| refusal("graph_recovery_required", e.to_string()))?;
        let db = Omnigraph::open_read_only_with_storage(&uri, store.graph_storage(&uri).await?)
            .await
            .map_err(|e| refusal("graph_unavailable", e.to_string()))?;
        if state
            .applied_revision
            .resources
            .get(&schema_address(&graph))
            .is_none_or(|schema| sha256_hex(db.schema_source().as_bytes()) != schema.digest)
            || state
                .applied_revision
                .schema_contracts
                .as_ref()
                .is_some_and(|contracts| {
                    contracts.get(&graph) != Some(&db.schema_contract_digest())
                })
        {
            return Err(refusal(
                "applied_schema_drift",
                format!("graph {graph} differs from its achieved schema"),
            ));
        }
        contracts.insert(graph, db.schema_contract_digest());
    }
    Ok(contracts)
}

/// Convert v1 to v2 or normalize historical v2 receipts, independent of mutable configuration.
/// `writers_stopped` attests external exclusion and settled prior control I/O.
///
/// It converts a v1 cluster to v2 keeping its resources, identities and
/// history, without resetting graphs or migrating their storage format. On a
/// v2 ledger it removes obsolete runtime fields from completed receipts after
/// validating their prior shape, keeping ledger identity, deployment sequence,
/// exact outcomes and applied resources, in one conditional replacement.
/// Ordinary decoding runs the same validation only to report
/// `ledger_upgrade_required`; malformed or unknown state stays invalid, and
/// outstanding work must finish under the build that accepted it.
pub async fn upgrade_deployment_ledger(
    root: &str,
    writers_stopped: bool,
    caller: &DeploymentCaller,
) -> Result<DeploymentStatus, Diagnostic> {
    upgrade_deployment_ledger_in_store(
        ClusterStore::for_storage_root(root)?,
        writers_stopped,
        caller,
    )
    .await
}

/// Ledger conversion with the selected target's captured provider authority.
pub async fn upgrade_deployment_ledger_with_binding(
    binding: &omnigraph_storage::CapturedStorageBinding,
    writers_stopped: bool,
    caller: &DeploymentCaller,
) -> Result<DeploymentStatus, Diagnostic> {
    upgrade_deployment_ledger_in_store(
        ClusterStore::for_storage_binding(binding)?,
        writers_stopped,
        caller,
    )
    .await
}

async fn upgrade_deployment_ledger_in_store(
    store: ClusterStore,
    writers_stopped: bool,
    caller: &DeploymentCaller,
) -> Result<DeploymentStatus, Diagnostic> {
    if !writers_stopped {
        return Err(refusal(
            "writers_stopped_required",
            "conversion requires --writers-stopped",
        ));
    }
    let (before, conversion) = store.read_state_for_ledger_upgrade().await?;
    let before = before
        .state
        .ok_or_else(|| refusal("state_missing", "cluster ledger is missing"))?;
    if before.outstanding.is_some() {
        return Err(refusal(
            "ledger_upgrade_pending",
            "complete the outstanding deployment with its originating build before ledger conversion",
        ));
    }
    if before.version >= 2 && !conversion {
        return deployment_status_in_store(store, None, caller).await;
    }
    // Refuse unauthorized conversion before acquiring durable admission; a
    // denied caller must not strand a lock. Recheck current policy under it.
    policies(&store, &before, caller).await?;
    let mut observations = store.observations();
    let mut guard = store
        .acquire_lock("upgrade_ledger", &mut observations)
        .await?;
    // Lost conversion acknowledgement must not silently release v2 admission.
    guard.hold_on_drop();
    // All work in this phase is awaited control reads and read-only graph
    // validation. Only the later replacement may write converted state.
    let preflight = async {
        let (snapshot, conversion) = store.read_state_for_ledger_upgrade().await?;
        let mut state = snapshot
            .state
            .ok_or_else(|| refusal("state_missing", "cluster ledger is missing"))?;
        let cas = snapshot
            .state_cas
            .ok_or_else(|| refusal("state_missing", "cluster ledger is missing"))?;
        if state.version != before.version
            || state.outstanding.is_some()
            || (state.version == 2 && !conversion)
        {
            return Err(refusal(
                "ledger_changed",
                "ledger changed during conversion; inspect original root",
            ));
        }
        policies(&store, &state, caller).await?;
        if state.version == 1 {
            authorization::refuse_pending_recovery(&store).await?;
            serve::read_snapshot_for_ledger_upgrade(&store)
                .await
                .map_err(|mut diagnostics| diagnostics.remove(0))?;
            state.applied_revision.schema_contracts =
                Some(capture_applied_graph_contracts(&store, &state).await?);
            state.version = 2;
            state.ledger_id = Some(Ulid::new().to_string());
            state.next_sequence = Some(1);
            state.applied_revision.result_revision = Some(0);
            state.deployment_results = Some(Vec::new());
        }
        state.state_revision = state
            .state_revision
            .checked_add(1)
            .ok_or_else(|| refusal("revision_exhausted", "ledger revision exhausted"))?;
        validate_state(&state)?;
        if encoded_size(&state)? > MAX_LEDGER_BYTES {
            return Err(refusal(
                "deployment_bounds",
                "converted ledger exceeds its encoded byte limit",
            ));
        }
        Ok::<_, Diagnostic>((state, cas))
    }
    .await;
    let (state, cas) = match preflight {
        Ok(prepared) => prepared,
        Err(error) => {
            return Err(admission::release_refused_preflight(&store, guard.lock_id(), error).await);
        }
    };
    store
        .write_state_for_ledger_upgrade(&state, &cas)
        .await
        .map_err(|error| retained_error(error, guard.lock_id()))?;
    store.release_settled(guard.lock_id()).await?;
    deployment_status_in_store(store, None, caller).await
}

pub(super) fn empty_ledger() -> ClusterState {
    ClusterState {
        version: 2,
        admission_stamp: None,
        ledger_id: Some(Ulid::new().to_string()),
        next_sequence: Some(1),
        outstanding: None,
        deployment_results: Some(Vec::new()),
        state_revision: 1,
        applied_revision: AppliedRevisionState {
            schema_contracts: Some(BTreeMap::new()),
            graph_roots: BTreeMap::new(),
            result_revision: Some(0),
            config_digest: None,
            resources: BTreeMap::new(),
        },
        resource_statuses: BTreeMap::new(),
        approval_records: BTreeMap::new(),
        recovery_records: BTreeMap::new(),
        observations: BTreeMap::new(),
    }
}

/// Only a confirmed fresh root may create a ledger. The create itself fences
/// older creates and records its owner before any deployment effect.
pub(super) fn bootstrap_state(stamp: crate::types::AdmissionStamp) -> ClusterState {
    ClusterState {
        version: crate::types::STAMPED_LEDGER_VERSION,
        admission_stamp: Some(stamp),
        ..empty_ledger()
    }
}

/// A missing ledger cannot authorize adopting any surviving graph lifetime.
async fn require_empty_graph_namespace(store: &ClusterStore) -> Result<(), Diagnostic> {
    let graphs = omnigraph_storage::join_uri(&store.canonical_root()?, crate::CLUSTER_GRAPHS_DIR);
    if store
        .graph_root_exists(&graphs)
        .await
        .map_err(|error| refusal("graph_unavailable", error.to_string()))?
        && !store
            .graph_root_is_empty_local_directory(&graphs)
            .map_err(|error| refusal("graph_unavailable", error.to_string()))?
    {
        return Err(refusal(
            "graph_root_exists",
            "the ledger is missing and graph storage remains; inspect the original cluster before applying",
        ));
    }
    Ok(())
}

/// Initialize only an empty root; all graph effects then use the same
/// deployment protocol as updates. Existing roots require a stamped ledger.
pub(super) async fn bootstrap_ledger(
    store: &ClusterStore,
    bundle: &DeploymentBundle,
    caller: &DeploymentCaller,
) -> Result<(), Diagnostic> {
    caller.authority()?;
    if let Some(state) = store.read_state(&mut store.observations()).await?.state {
        return crate::admission::require_current_version(&state);
    }
    authorize_bootstrap_bundle(bundle, caller)?;
    let mut observations = store.observations();
    let mut guard = store.acquire_lock("bootstrap", &mut observations).await?;
    guard.hold_on_drop();
    let checked = async {
        if store
            .read_state(&mut store.observations())
            .await?
            .state
            .is_some()
        {
            return Err(refusal(
                "ledger_changed",
                "cluster initialized while acquiring bootstrap ownership",
            ));
        }
        // Validate the captured input before the first ledger write. Existing
        // unmanaged roots refuse, including after a lost cluster ledger.
        require_empty_graph_namespace(store).await?;
        let state = bootstrap_state(crate::types::AdmissionStamp::first(guard.lock_id()));
        let id = format!("{}:1:{}", state.ledger_id.as_ref().unwrap(), Ulid::new());
        let input_digest = bundle.input_digest()?;
        Box::pin(prepare_deployment(
            store,
            bundle,
            caller,
            (state.clone(), format!("sha256:{}", sha256_hex(b""))),
            &BTreeMap::new(),
            &id,
            &input_digest,
            None,
        ))
        .await?;
        Ok::<_, Diagnostic>(state)
    }
    .await;
    let state = match checked {
        Ok(state) => state,
        Err(error) => {
            return Err(admission::release_refused_preflight(store, guard.lock_id(), error).await);
        }
    };
    store
        .write_state(&state, None, &mut observations)
        .await
        .map_err(|error| retained_error(error, guard.lock_id()))?;
    // Only awaited control writes happened. No graph/native operation started.
    // A failed release states its own outcome; the lock may already be free.
    store.release_settled(guard.lock_id()).await
}

async fn replace(
    store: &ClusterStore,
    state: &mut ClusterState,
    cas: &str,
) -> Result<String, Diagnostic> {
    state.state_revision = state
        .state_revision
        .checked_add(1)
        .ok_or_else(|| refusal("revision_exhausted", "ledger revision exhausted"))?;
    if let Some(pending) = &state.outstanding {
        if encoded_size(state)? > pending.reserved_ledger_bytes {
            return Err(refusal(
                "deployment_reservation_exceeded",
                "progress exceeds reserved completion capacity",
            ));
        }
    }
    let mut observations = store.observations();
    store
        .write_state(state, Some(cas), &mut observations)
        .await?;
    Ok(observations
        .state_cas
        .expect("confirmed write records its CAS"))
}

fn bundle_from_capture(
    desired: &DesiredCluster,
    sources: BTreeMap<String, std::sync::Arc<str>>,
    root: String,
) -> DeploymentBundle {
    let mut resources = BTreeMap::new();
    for (address, digest) in &desired.resource_digests {
        let mut resource = StateResource {
            digest: digest.clone(),
            applies_to: None,
            embedding_provider: None,
            embedding_profile: None,
            external_blob_policy: None,
        };
        match resource_kind(address) {
            ResourceKind::Policy(_) => {
                resource.applies_to = desired.policy_bindings.get(address).cloned()
            }
            ResourceKind::Graph(graph) => {
                let graph = desired
                    .graphs
                    .iter()
                    .find(|entry| entry.id == graph)
                    .unwrap();
                resource.embedding_provider = graph.embedding_provider.clone();
                resource.external_blob_policy =
                    persisted_external_blob_policy(&graph.external_blob_policy);
            }
            ResourceKind::EmbeddingProvider(_) => {
                resource.embedding_profile = desired.embedding_providers.get(address).cloned()
            }
            _ => {}
        }
        resources.insert(address.clone(), resource);
    }
    DeploymentBundle {
        version: 2,
        canonical_root: root,
        config_digest: desired.config_digest.clone(),
        config_semantics: desired.config_semantics.clone(),
        resources,
        sources: sources
            .into_iter()
            .map(|(digest, source)| (digest, source.to_string()))
            .collect(),
    }
}

async fn accepted_bundle(
    store: &ClusterStore,
    pending: &OutstandingDeployment,
    root: &str,
) -> Result<DeploymentBundle, Diagnostic> {
    let bundle = store.read_deployment_bundle(&pending.input_digest).await?;
    validate_accepted_bundle(&bundle, pending, root)?;
    Ok(bundle)
}

/// The caller must be authorized to see the root that accepted this deployment.
fn validate_accepted_bundle(
    bundle: &DeploymentBundle,
    pending: &OutstandingDeployment,
    root: &str,
) -> Result<(), Diagnostic> {
    if bundle.canonical_root != root {
        return Err(refusal(
            "deployment_root_mismatch",
            format!(
                "deployment {id} was accepted at {accepted}. First check cluster status at that root with --deployment-id {id}. \
                 Reconcile it there if it is still outstanding. Only if the original root is missing, \
                 restore the backup there with writers stopped and prior I/O settled, then check the same ID",
                id = pending.id,
                accepted = omnigraph_storage::redacted_storage_uri(&bundle.canonical_root),
            ),
        ));
    }
    validate_bundle(bundle, root)
}

pub(super) fn validate_bundle(bundle: &DeploymentBundle, root: &str) -> Result<(), Diagnostic> {
    validate_bundle_with_root(bundle, root, |declared| {
        crate::store::canonical_storage_root(declared)
    })
}

fn validate_bundle_with_root(
    bundle: &DeploymentBundle,
    root: &str,
    root_identity: impl Fn(&str) -> Result<String, Diagnostic>,
) -> Result<(), Diagnostic> {
    if bundle.version != 2
        || bundle.canonical_root != root
        || root.len() > 4096
        || bundle.resources.len() > MAX_RESOURCES
        || encoded_size(bundle)? > MAX_BUNDLE_BYTES
        || bundle
            .sources
            .values()
            .any(|source| source.len() > config::MAX_CONFIG_SOURCE_BYTES)
        || bundle.sources.values().map(String::len).sum::<usize>() > config::MAX_CONFIG_TOTAL_BYTES
        || bundle
            .sources
            .iter()
            .any(|(digest, source)| sha256_hex(source.as_bytes()) != *digest)
        || bundle.resources.iter().any(|(address, resource)| {
            address.len() > 512 || !authorization::valid_digest(&resource.digest)
        })
        || desired_config_digest_from_semantics(
            &bundle.config_semantics,
            &bundle
                .resources
                .iter()
                .map(|(address, resource)| (address.clone(), resource.digest.clone()))
                .collect(),
        ) != bundle.config_digest
    {
        return Err(refusal(
            "deployment_input_invalid",
            "immutable deployment input has invalid bounds or identities",
        ));
    }
    // CapturedDeployment is deserializable request data, not trusted output of
    // capture_deployment. Reparse semantic configuration and compare its exact
    // normalized runtime bindings with the submitted resource projection.
    let raw: RawClusterConfig = serde_json::from_str(&bundle.config_semantics)
        .map_err(|error| refusal("deployment_input_invalid", error.to_string()))?;
    if serde_json::to_string(&raw)
        .map_err(|error| refusal("deployment_encode", error.to_string()))?
        != bundle.config_semantics
    {
        return Err(refusal(
            "deployment_input_invalid",
            "configuration semantics must use the canonical captured representation",
        ));
    }
    let mut diagnostics = Vec::new();
    let settings = config::validate_cluster_header(&raw, &mut diagnostics);
    if !settings.state_lock {
        return Err(refusal(
            "deployment_requires_lock",
            "deployment requires cluster admission",
        ));
    }
    if let Some(declared_root) = settings.storage_root {
        if root_identity(&declared_root)? != root {
            return Err(refusal(
                "deployment_input_invalid",
                "declared storage differs from captured root",
            ));
        }
    }
    let graph_ids: BTreeSet<_> = bundle.graph_ids().into_iter().collect();
    if graph_ids != raw.graphs.keys().cloned().collect() {
        return Err(refusal(
            "deployment_input_invalid",
            "graph inventory differs from configuration semantics",
        ));
    }
    let mut bound_scopes = BTreeSet::new();
    for (name, provider) in &raw.providers.embedding {
        let address = config::embedding_provider_address(name);
        provider.validate(address.clone(), &mut diagnostics);
        if bundle
            .resources
            .get(&address)
            .and_then(|resource| resource.embedding_profile.as_ref())
            != Some(provider)
        {
            return Err(refusal(
                "deployment_input_invalid",
                "embedding provider differs from configuration semantics",
            ));
        }
    }
    for (graph, declaration) in &raw.graphs {
        let resource = &bundle.resources[&graph_address(graph)];
        let provider = declaration
            .embedding_provider
            .as_deref()
            .map(config::normalize_embedding_provider_target)
            .map(|target| match target {
                config::EmbeddingProviderTarget::Provider(name) => {
                    Ok(config::embedding_provider_address(&name))
                }
                config::EmbeddingProviderTarget::WrongKind(_) => Err(refusal(
                    "deployment_input_invalid",
                    "invalid provider binding",
                )),
            })
            .transpose()?;
        let policy = config::validate_external_blob_policy(
            graph,
            &declaration.external_blobs,
            Some(root),
            &mut diagnostics,
        );
        if resource.embedding_provider != provider
            || resource.external_blob_policy != persisted_external_blob_policy(&policy)
        {
            return Err(refusal(
                "deployment_input_invalid",
                "graph runtime binding differs from configuration semantics",
            ));
        }
    }
    for (name, declaration) in &raw.policies {
        let mut bindings = declaration
            .applies_to
            .iter()
            .map(|binding| match config::normalize_policy_target(binding) {
                config::PolicyTarget::Cluster => Ok("cluster".to_owned()),
                config::PolicyTarget::Graph(graph) => Ok(graph_address(&graph)),
                config::PolicyTarget::WrongKind(_) => Err(refusal(
                    "deployment_input_invalid",
                    "invalid policy binding",
                )),
            })
            .collect::<Result<Vec<_>, _>>()?;
        bindings.sort();
        bindings.dedup();
        if (bindings.iter().any(|binding| binding == "cluster") && bindings.len() != 1)
            || bindings
                .iter()
                .any(|binding| !bound_scopes.insert(binding.clone()))
            || bundle
                .resources
                .get(&config::policy_address(name))
                .and_then(|resource| resource.applies_to.as_ref())
                != Some(&bindings)
        {
            return Err(refusal(
                "deployment_input_invalid",
                "policy scopes differ from configuration semantics or overlap",
            ));
        }
    }
    if bundle
        .resources
        .keys()
        .any(|address| match resource_kind(address) {
            ResourceKind::Policy(name) => !raw.policies.contains_key(&name),
            ResourceKind::EmbeddingProvider(name) => !raw.providers.embedding.contains_key(&name),
            _ => false,
        })
    {
        return Err(refusal(
            "deployment_input_invalid",
            "undeclared runtime binding resource",
        ));
    }
    if let Some(error) = diagnostics
        .into_iter()
        .find(|error| error.severity == DiagnosticSeverity::Error)
    {
        return Err(error);
    }
    let mut projection = empty_ledger();
    projection.applied_revision.resources = bundle.resources.clone();
    validate_projection(&projection)?;
    for graph in bundle.graph_ids() {
        let schema = parse_schema(source_for(bundle, &schema_address(&graph))?)
            .map_err(|error| refusal("schema_preflight_failed", error.to_string()))?;
        let catalog = build_catalog(&schema)
            .map_err(|error| refusal("schema_preflight_failed", error.to_string()))?;
        for address in bundle.resources.keys() {
            if let ResourceKind::Query { graph: owner, name } = resource_kind(address) {
                if owner == graph {
                    let mut diagnostics = Vec::new();
                    config::validate_query_source(
                        &graph,
                        &name,
                        source_for(bundle, address)?,
                        Some(&catalog),
                        &mut diagnostics,
                    );
                    if let Some(error) = diagnostics
                        .into_iter()
                        .find(|error| error.severity == DiagnosticSeverity::Error)
                    {
                        return Err(error);
                    }
                }
            }
        }
    }
    for (address, resource) in &bundle.resources {
        if matches!(resource_kind(address), ResourceKind::Policy(_)) {
            for binding in resource.applies_to.as_ref().unwrap() {
                let source = source_for(bundle, address)?;
                let checked = if binding == "cluster" {
                    omnigraph_policy::PolicyEngine::load_cluster_from_source(source)
                } else {
                    omnigraph_policy::PolicyEngine::load_graph_from_source(
                        source,
                        binding.strip_prefix("graph.").unwrap(),
                    )
                };
                checked.map_err(|error| refusal("policy_invalid", error.to_string()))?;
            }
        }
    }
    // Source-only validation cannot compare two deployments, but it can
    // reject an unsafe initial configuration or an untrusted captured bundle.
    policy_analysis::enforce_captured(bundle, None)
}

pub(crate) fn preview_deployment_scope(
    state: &ClusterState,
    bundle: &DeploymentBundle,
) -> Result<Vec<AuthorizedEffect>, Diagnostic> {
    let before = &state.applied_revision.resources;
    let addresses: BTreeSet<_> = before.keys().chain(bundle.resources.keys()).collect();
    let mut effects = Vec::new();
    for address in addresses {
        let old = before.get(address);
        let new = bundle.resources.get(address);
        let unchanged = serde_json::to_value(old).unwrap() == serde_json::to_value(new).unwrap();
        if unchanged {
            continue;
        }
        if matches!(resource_kind(address), ResourceKind::Unknown) {
            return Err(refusal(
                "deployment_scope",
                format!("unsupported resource {address}"),
            ));
        }
        effects.push(AuthorizedEffect {
            resource: address.clone(),
            operation: if old.is_none() {
                "create"
            } else if new.is_none() {
                "delete"
            } else {
                "update"
            }
            .into(),
            before_digest: old.map(|entry| entry.digest.clone()),
            after_digest: new.map(|entry| entry.digest.clone()),
            binding_change: false,
            metadata_change: None,
        });
    }
    Ok(effects)
}

fn affected_graphs(
    state: &ClusterState,
    bundle: &DeploymentBundle,
    effects: &[AuthorizedEffect],
) -> BTreeSet<String> {
    let mut graphs = BTreeSet::new();
    for effect in effects {
        match resource_kind(&effect.resource) {
            ResourceKind::Graph(graph)
            | ResourceKind::Schema(graph)
            | ResourceKind::Query { graph, .. } => {
                graphs.insert(graph);
            }
            ResourceKind::Policy(_) => {
                let old = state.applied_revision.resources.get(&effect.resource);
                let new = bundle.resources.get(&effect.resource);
                let old_bindings: BTreeSet<_> = old
                    .and_then(|entry| entry.applies_to.as_ref())
                    .into_iter()
                    .flatten()
                    .collect();
                let new_bindings: BTreeSet<_> = new
                    .and_then(|entry| entry.applies_to.as_ref())
                    .into_iter()
                    .flatten()
                    .collect();
                let source_unchanged = old
                    .zip(new)
                    .is_some_and(|(old, new)| old.digest == new.digest);
                let bindings: BTreeSet<_> = if source_unchanged {
                    old_bindings
                        .symmetric_difference(&new_bindings)
                        .copied()
                        .collect()
                } else {
                    old_bindings.union(&new_bindings).copied().collect()
                };
                for binding in bindings {
                    if let Some(graph) = binding.strip_prefix("graph.")
                        && graph != omnigraph_compiler::CATALOGUE_SCOPE
                    {
                        graphs.insert(graph.to_owned());
                    }
                }
            }
            ResourceKind::EmbeddingProvider(_) => {
                for (address, resource) in state
                    .applied_revision
                    .resources
                    .iter()
                    .chain(bundle.resources.iter())
                {
                    if resource.embedding_provider.as_deref() == Some(&effect.resource) {
                        if let ResourceKind::Graph(graph) = resource_kind(address) {
                            graphs.insert(graph);
                        }
                    }
                }
            }
            ResourceKind::Unknown => {}
        }
    }
    graphs
}

pub(super) fn source_for<'a>(
    bundle: &'a DeploymentBundle,
    address: &str,
) -> Result<&'a str, Diagnostic> {
    bundle
        .resources
        .get(address)
        .and_then(|resource| bundle.sources.get(&resource.digest))
        .map(String::as_str)
        .ok_or_else(|| {
            refusal(
                "deployment_input_invalid",
                format!("missing captured source for {address}"),
            )
        })
}

fn validate_live_graph(
    store: &ClusterStore,
    state: &ClusterState,
    graph: &str,
    uri: &str,
) -> Result<(), Diagnostic> {
    if admission::canonical_graph_uri(uri)? != store.applied_graph_root(state, graph)? {
        return Err(refusal(
            "cluster_graph_root_mismatch",
            format!("serving handle for graph {graph} differs from the applied graph root"),
        ));
    }
    Ok(())
}

async fn open_graph_read_only(
    store: &ClusterStore,
    state: &ClusterState,
    graph: &str,
    policies: &AppliedPolicies,
) -> Result<Omnigraph, Diagnostic> {
    let db = open_graph_engine(store, &store.applied_graph_root(state, graph)?, true).await?;
    Ok(match policies.graph(graph) {
        Some(policy) => db.with_policy(policy),
        None => db,
    })
}

async fn open_graph_engine(
    store: &ClusterStore,
    uri: &str,
    read_only: bool,
) -> Result<Omnigraph, Diagnostic> {
    let storage = store.graph_storage(uri).await?;
    Omnigraph::ensure_no_pending_recovery_with_storage(uri, storage.clone())
        .await
        .map_err(|error| refusal("graph_recovery_required", error.to_string()))?;
    if read_only {
        Omnigraph::open_read_only_with_storage(uri, storage).await
    } else {
        Omnigraph::open_with_storage(uri, storage).await
    }
    .map_err(|error| refusal("graph_unavailable", error.to_string()))
}

/// Claims made by the admitted deployment executor use its cluster authority.
/// Install graph policy on the returned handle for subsequent actor-owned work.
async fn claim_schema_graph(
    store: &ClusterStore,
    state: &ClusterState,
    graph: &str,
    admission: &ClusterAdmission,
    policy: &AppliedPolicies,
    achieved: &omnigraph::db::SchemaContractDigest,
) -> Result<Omnigraph, Diagnostic> {
    let root = store.applied_graph_root(state, graph)?;
    let db =
        admission.bind_deployment_graph(open_graph_engine(store, &root, false).await?, state)?;
    if db.schema_contract_digest() != *achieved {
        return Err(refusal(
            "applied_schema_drift",
            format!("graph {graph} differs from its achieved contract before claim"),
        ));
    }
    db.claim_branch_writer("main").await.map_err(|error| {
        let code = if error.is_writer_admission_superseded() {
            "cluster_admission_superseded"
        } else {
            "graph_claim_failed"
        };
        refusal(
            code,
            format!("could not claim main of graph {graph}: {error}"),
        )
    })?;
    // A predecessor may have won the manifest version the claim first tried.
    if db.schema_contract_digest() != *achieved {
        return Err(refusal(
            "applied_schema_drift",
            format!("graph {graph} differs from its achieved contract after claim"),
        ));
    }
    Ok(match policy.graph(graph) {
        Some(policy) => db.with_policy(policy),
        None => db,
    })
}

fn result_from_pending(state: &ClusterState, pending: &OutstandingDeployment) -> DeploymentResult {
    DeploymentResult {
        id: pending.id.clone(),
        input_digest: pending.input_digest.clone(),
        authority: pending.authorization.authority.clone(),
        base: pending.authorization.base.clone(),
        result_revision: state.applied_revision.result_revision.unwrap(),
        config_digest: None,
        graphs: pending
            .graphs
            .iter()
            .map(|(graph, entry)| {
                (
                    graph.clone(),
                    match &entry.state {
                        GraphDeploymentState::Settled { result } => result.as_ref().clone(),
                        _ => GraphDeploymentResult::NotAttempted,
                    },
                )
            })
            .collect(),
        recovery_executors: pending
            .graphs
            .iter()
            .filter_map(|(graph, entry)| {
                entry
                    .recovery_executor
                    .clone()
                    .map(|executor| (graph.clone(), executor))
            })
            .collect(),
        converged: false,
    }
}

pub(crate) fn reserve_completion(
    state: &mut ClusterState,
    bundle: &DeploymentBundle,
) -> Result<(), Diagnostic> {
    let pending = state.outstanding.as_ref().unwrap();
    let counts = |resources: &BTreeMap<String, StateResource>| {
        let mut counts = BTreeMap::<Option<String>, usize>::new();
        for address in resources.keys() {
            let graph = match resource_kind(address) {
                ResourceKind::Graph(graph)
                | ResourceKind::Schema(graph)
                | ResourceKind::Query { graph, .. } => Some(graph),
                _ => None,
            };
            *counts.entry(graph).or_default() += 1;
        }
        counts
    };
    let old_counts = counts(&state.applied_revision.resources);
    let new_counts = counts(&bundle.resources);
    // Each graph's whole schema/query projection advances together. A partial
    // result may keep the larger of its old/new projections independently.
    if old_counts
        .keys()
        .chain(new_counts.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|graph| {
            (*old_counts.get(graph).unwrap_or(&0)).max(*new_counts.get(graph).unwrap_or(&0))
        })
        .sum::<usize>()
        > MAX_RESOURCES
    {
        return Err(refusal(
            "deployment_bounds",
            "partial convergence could exceed the applied resource limit",
        ));
    }
    // Reserve enough counter space for admission, invocation, persisted
    // settlement and terminal recording before allowing the first effect.
    if state
        .state_revision
        .checked_add(
            (pending.graphs.len() as u64)
                .saturating_mul(4)
                .saturating_add(3),
        )
        .is_none()
        || state.applied_revision.result_revision == Some(u64::MAX)
    {
        return Err(refusal(
            "revision_exhausted",
            "deployment cannot reserve its progress revisions",
        ));
    }
    // Each bounded graph outcome contains fixed-width identities, at most three
    // 256-byte actors, one fixed-shape contract and one settlement token. 8 KiB
    // includes worst-case JSON escaping and integer widths. Source-bearing
    // prepared intents are counted from their actual encoding separately.
    let growth = pending
        .graphs
        .len()
        .checked_mul(GRAPH_COMPLETION_RESERVE_BYTES)
        .ok_or_else(|| refusal("deployment_bounds", "completion capacity overflow"))?;
    let result_bytes = encoded_size(&result_from_pending(state, pending))?
        .saturating_add(growth)
        .saturating_add(MAX_DIAGNOSTIC_BYTES);
    if result_bytes > MAX_RESULT_BYTES {
        return Err(refusal(
            "deployment_bounds",
            "deployment result cannot fit its reserved record",
        ));
    }
    state.outstanding.as_mut().unwrap().reserved_result_bytes = result_bytes;
    loop {
        let progress_bytes = encoded_size(state)?
            .saturating_add(growth)
            .saturating_add(128);
        // A terminal partial projection can keep any old graph's resources and
        // adopt any successful graph's desired resources/statuses. Count their
        // union, taking the larger encoding for replaced entries. Query names
        // occur in both the achieved resource map and resource status map.
        let mut terminal = state.clone();
        for (graph, entry) in &state.outstanding.as_ref().unwrap().graphs {
            if let Some(create) = &entry.create {
                let name = ClusterStore::managed_graph_root_name(create.root());
                terminal
                    .applied_revision
                    .graph_roots
                    .insert(graph.clone(), name.to_owned());
                terminal
                    .applied_revision
                    .schema_contracts
                    .as_mut()
                    .unwrap()
                    .insert(graph.clone(), create.desired_contract().clone());
            }
        }
        terminal.outstanding = None;
        for (address, desired) in &bundle.resources {
            if terminal
                .applied_revision
                .resources
                .get(address)
                .map(encoded_size)
                .transpose()?
                .unwrap_or(0)
                < encoded_size(desired)?
            {
                terminal
                    .applied_revision
                    .resources
                    .insert(address.clone(), desired.clone());
            }
            let prior_status = terminal.resource_statuses.get(address).cloned();
            set_resource_status_applied(&mut terminal, address);
            if let Some(prior) = prior_status {
                if encoded_size(&prior)? > encoded_size(&terminal.resource_statuses[address])? {
                    terminal.resource_statuses.insert(address.clone(), prior);
                }
            }
        }
        terminal.applied_revision.config_digest = Some(bundle.config_digest.clone());
        let ledger_bytes = progress_bytes.max(
            encoded_size(&terminal)?
                .saturating_add(result_bytes)
                .saturating_add(128),
        );
        let retained = state.deployment_results.as_ref().unwrap();
        if ledger_bytes <= MAX_LEDGER_BYTES
            && retained.len() < MAX_RESULTS
            && encoded_size(retained)?
                .saturating_add(result_bytes)
                .saturating_add(1)
                <= MAX_RESULTS_BYTES
        {
            state.outstanding.as_mut().unwrap().reserved_ledger_bytes = ledger_bytes;
            return Ok(());
        }
        if retained.is_empty() {
            return Err(refusal(
                "deployment_bounds",
                "deployment cannot reserve ledger completion capacity",
            ));
        }
        state.deployment_results.as_mut().unwrap().remove(0);
    }
}

/// Capture all source bytes once, resolving storage identity on this host.
pub fn capture_deployment(config_dir: impl AsRef<Path>) -> Result<CapturedDeployment, Diagnostic> {
    capture_deployment_input(config_dir.as_ref(), None)
}

/// Capture source files for a separately selected direct storage root.
/// An optional declared root is checked against this destination, never selected.
pub fn capture_deployment_at_root(
    config_dir: impl AsRef<Path>,
    root: &str,
) -> Result<CapturedDeployment, Diagnostic> {
    let captured = config::capture_desired_at_root(config_dir.as_ref(), root);
    finish_captured_input(captured, None)
}

/// Capture local sources for the root advertised by an authenticated server.
/// No storage backend is constructed and no server path is opened on this host.
/// Omitted storage selects that server; an explicit storage root must match its
/// canonical spelling without guessing symlinks or resolving relative paths.
/// The receiving executor still verifies canonical identity on the server.
pub fn capture_deployment_for_server(
    config_dir: impl AsRef<Path>,
    server_canonical_root: &str,
) -> Result<CapturedDeployment, Diagnostic> {
    if remote_root_identity(server_canonical_root)? != server_canonical_root {
        return Err(refusal(
            "storage_root_invalid",
            "the server must advertise a canonical storage root",
        ));
    }
    capture_deployment_input(config_dir.as_ref(), Some(server_canonical_root))
}

fn remote_root_identity(root: &str) -> Result<String, Diagnostic> {
    let normalized = omnigraph_storage::normalize_root_uri(root)
        .map_err(|error| refusal("storage_root_invalid", error.to_string()))?;
    let kind = omnigraph_storage::storage_kind_for_uri(&normalized)
        .map_err(|error| refusal("storage_root_invalid", error.to_string()))?;
    if kind.is_object_store() {
        return Ok(normalized);
    }
    if !Path::new(&normalized).is_absolute() {
        return Err(refusal(
            "storage_root_invalid",
            "remote deployment requires an absolute storage root; omit storage to select the server's root",
        ));
    }
    omnigraph_storage::LocalRoot::parse_as_written(&normalized)
        .map(|root| root.to_file_uri())
        .map_err(|error| refusal("storage_root_invalid", error.to_string()))
}

fn capture_deployment_input(
    config_dir: &Path,
    server_canonical_root: Option<&str>,
) -> Result<CapturedDeployment, Diagnostic> {
    let captured = match server_canonical_root {
        Some(_) => config::capture_desired_source(config_dir),
        None => config::capture_desired(config_dir),
    };
    finish_captured_input(captured, server_canonical_root)
}

fn finish_captured_input(
    captured: config::CapturedDesired,
    server_canonical_root: Option<&str>,
) -> Result<CapturedDeployment, Diagnostic> {
    if let Some(error) = captured
        .outcome
        .diagnostics
        .into_iter()
        .find(|error| error.severity == DiagnosticSeverity::Error)
    {
        return Err(error);
    }
    let desired = captured
        .outcome
        .desired
        .ok_or_else(|| refusal("configuration_invalid", "configuration unavailable"))?;
    capture_desired_deployment(&desired, captured.sources, server_canonical_root)
}

pub(crate) fn capture_desired_deployment(
    desired: &DesiredCluster,
    sources: BTreeMap<String, std::sync::Arc<str>>,
    server_canonical_root: Option<&str>,
) -> Result<CapturedDeployment, Diagnostic> {
    if !desired.state_lock {
        return Err(refusal(
            "deployment_requires_lock",
            "deployment requires cluster admission",
        ));
    }
    let root = match server_canonical_root {
        Some(root) => root.to_owned(),
        None => crate::store::canonical_storage_root(
            desired
                .storage_root
                .as_deref()
                .unwrap_or(&desired.config_dir.to_string_lossy()),
        )?,
    };
    let bundle = bundle_from_capture(desired, sources, root.clone());
    if server_canonical_root.is_some() {
        validate_bundle_with_root(&bundle, &root, remote_root_identity)?;
    } else {
        validate_bundle(&bundle, &root)?;
    }
    Ok(bundle)
}

fn verify_recorded_input(
    state: &ClusterState,
    id: &str,
    bundle: &CapturedDeployment,
) -> Result<(), Diagnostic> {
    let digest = bundle.input_digest()?;
    let recorded = state
        .outstanding
        .as_ref()
        .filter(|entry| entry.id == id)
        .map(|entry| &entry.input_digest)
        .or_else(|| {
            state
                .deployment_results
                .as_ref()
                .unwrap()
                .iter()
                .find(|entry| entry.id == id)
                .map(|entry| &entry.input_digest)
        });
    if recorded.is_some_and(|recorded| recorded != &digest) {
        return Err(refusal(
            "deployment_input_mismatch",
            "original deployment identity has different immutable input",
        ));
    }
    Ok(())
}

/// Runtime preview derived from captured control metadata, without graph opens
/// or schema-gate acquisition. Full engine preparation follows request drainage.
pub struct DeploymentPreview {
    pub affected_graphs: Vec<String>,
    pub serving: ServingSnapshot,
}

pub async fn prepare_deployment_preview(
    bundle: &CapturedDeployment,
    admission: &ClusterAdmission,
    caller: &DeploymentCaller,
) -> Result<DeploymentPreview, Diagnostic> {
    let (store, state, cas, affected_graphs, _) =
        capture_deployment_preview(bundle, admission, caller).await?;
    let serving = serve::preview_snapshot_with_store(&store, bundle, &affected_graphs, state, cas)
        .await
        .map_err(|mut diagnostics| diagnostics.remove(0))?;
    Ok(DeploymentPreview {
        affected_graphs,
        serving,
    })
}

async fn capture_deployment_preview(
    bundle: &CapturedDeployment,
    admission: &ClusterAdmission,
    caller: &DeploymentCaller,
) -> Result<
    (
        ClusterStore,
        ClusterState,
        String,
        Vec<String>,
        AppliedPolicies,
    ),
    Diagnostic,
> {
    if bundle.canonical_root() != admission.canonical_root() {
        return Err(refusal(
            "cluster_admission_root_mismatch",
            "deployment root differs from writer admission",
        ));
    }
    validate_bundle(bundle, admission.canonical_root())?;
    admission.validate_deployment().await?;
    let store = admission.store();
    let (state, cas) = read_existing(&store).await?;
    admission.verify_ledger_stamp(&state)?;
    require_deployment_ledger(&state)?;
    let policy = deployment_policies(&store, &state, bundle, caller).await?;
    if state.outstanding.is_some() {
        return Err(refusal(
            "cluster_deployment_outstanding",
            "original deployment remains outstanding",
        ));
    }
    authorization::refuse_pending_recovery(&store).await?;
    let effects = preview_deployment_scope(&state, bundle)?;
    let affected_graphs: Vec<_> = affected_graphs(&state, bundle, &effects)
        .into_iter()
        .collect();
    for graph in &affected_graphs {
        authorize_graph_change(&state, bundle, caller, &policy, graph)?;
    }
    Ok((store, state, cas, affected_graphs, policy))
}

/// Observe a captured deployment through the serving owner's existing handles.
/// No graph is opened, no admission is closed, and no execution intent or
/// sequence is reserved. Apply repeats physical eligibility after drainage.
pub async fn plan_captured_deployment(
    bundle: &CapturedDeployment,
    admission: &ClusterAdmission,
    caller: &DeploymentCaller,
    live_graphs: &BTreeMap<String, std::sync::Arc<Omnigraph>>,
) -> Result<PlanOutput, Diagnostic> {
    let (store, state, cas, affected, policy) =
        capture_deployment_preview(bundle, admission, caller).await?;
    // Verify the same control payloads and candidate bindings used by preview.
    // This projection reads no graph datasets or source paths on the client.
    serve::preview_snapshot_with_store(&store, bundle, &affected, state.clone(), cas.clone())
        .await
        .map_err(|mut diagnostics| diagnostics.remove(0))?;
    let mut changes =
        crate::diff::diff_state_resources(&state.applied_revision.resources, &bundle.resources);
    let mut diagnostics = Vec::new();
    let mut review = policy_analysis::PolicyReview::new(&policy, &state, bundle, caller);
    for graph in &affected {
        if !state
            .applied_revision
            .resources
            .contains_key(&graph_address(graph))
        {
            continue;
        }
        let Some(db) = live_graphs.get(graph) else {
            if !bundle.resources.contains_key(&graph_address(graph)) {
                // Deletion can remove a blocked or missing graph. Its ledger
                // identity is enough to describe the change; apply verifies
                // the physical root after draining affected work.
                continue;
            }
            return Err(refusal(
                "graph_unavailable",
                format!("graph {graph} has no ready serving handle for an observed plan"),
            ));
        };
        validate_live_graph(&store, &state, graph, db.uri())?;
        let expected = &state.applied_revision.schema_contracts.as_ref().unwrap()[graph];
        if &db.schema_contract_digest() != expected {
            return Err(refusal(
                "applied_schema_drift",
                format!("graph {graph} differs from its achieved contract"),
            ));
        }
        let address = schema_address(graph);
        if let Some(change) = changes
            .iter_mut()
            .find(|change| change.resource == address && change.operation == PlanOperation::Update)
        {
            let migration = db
                .plan_schema_at_contract(source_for(bundle, &address)?, expected)
                .map_err(|error| refusal("schema_preview_unavailable", error.to_string()))?;
            if !migration.supported {
                diagnostics.push(refusal(
                    "schema_preflight_failed",
                    "observed schema migration is unsupported",
                ));
            }
            if db
                .branch_list()
                .await
                .map_err(|error| refusal("schema_preview_unavailable", error.to_string()))?
                .iter()
                .any(|branch| branch != "main")
            {
                diagnostics.push(refusal(
                    "schema_preflight_failed",
                    format!("graph {graph} schema apply requires only main"),
                ));
            }
            change.migration = Some(migration);
        }
        if bundle.resources.contains_key(&graph_address(graph)) {
            review.observe(graph, db).await;
        }
    }
    annotate_plan_changes(&store, Some(&state), &mut changes, diagnostics.first())?;
    if !has_errors(&diagnostics) {
        review.finish(&mut diagnostics);
        // Cedar compilation and evaluation are CPU work. Keep the serving
        // executor available while the bounded, already captured input is checked.
        let bundle = bundle.clone();
        diagnostics.extend(
            tokio::task::spawn_blocking(move || {
                let mut findings = Vec::new();
                policy_analysis::captured(&bundle, &mut findings);
                findings
            })
            .await
            .map_err(|e| refusal("policy_analysis_failed", e.to_string()))?,
        );
    }
    let mut dependencies = BTreeSet::new();
    for (address, resource) in &bundle.resources {
        match resource_kind(address) {
            ResourceKind::Schema(graph) => {
                dependencies.insert(Dependency {
                    from: address.clone(),
                    to: graph_address(&graph),
                });
            }
            ResourceKind::Query { graph, .. } => {
                dependencies.insert(Dependency {
                    from: address.clone(),
                    to: graph_address(&graph),
                });
                dependencies.insert(Dependency {
                    from: address.clone(),
                    to: schema_address(&graph),
                });
            }
            ResourceKind::Policy(_) => {
                for target in resource.applies_to.iter().flatten().filter(|target| {
                    target
                        .strip_prefix("graph.")
                        .is_some_and(|graph| graph != omnigraph_compiler::CATALOGUE_SCOPE)
                }) {
                    dependencies.insert(Dependency {
                        from: address.clone(),
                        to: target.clone(),
                    });
                }
            }
            ResourceKind::Graph(_) => {
                if let Some(provider) = &resource.embedding_provider {
                    dependencies.insert(Dependency {
                        from: address.clone(),
                        to: provider.clone(),
                    });
                }
            }
            _ => {}
        }
    }
    let dependencies: Vec<_> = dependencies.into_iter().collect();
    let mut observations = store.observations();
    observations.state_found = true;
    observations.state_revision = state.state_revision;
    observations.state_cas = Some(cas);
    observations.applied_config_digest = state.applied_revision.config_digest;
    observations.resource_count = state.applied_revision.resources.len();
    // The lifetime admission is already held. A plan does not acquire it.
    observations.locked = true;
    observations.lock_id = Some(admission.lock_id().to_owned());
    Ok(PlanOutput {
        ok: !has_errors(&diagnostics),
        authority: LedgerAuthority::Observed,
        config_dir: bundle.canonical_root.clone(),
        desired_revision: DesiredRevision {
            config_digest: Some(bundle.config_digest.clone()),
        },
        input_digest: Some(bundle.input_digest()?),
        resource_digests: bundle
            .resources
            .iter()
            .map(|(address, resource)| (address.clone(), resource.digest.clone()))
            .collect(),
        blast_radius: compute_blast_radius(&changes, &dependencies),
        dependencies,
        state_observations: observations,
        changes,
        diagnostics,
    })
}

pub(crate) fn annotate_plan_changes(
    store: &ClusterStore,
    state: Option<&ClusterState>,
    changes: &mut [PlanChange],
    error: Option<&Diagnostic>,
) -> Result<(), Diagnostic> {
    for change in changes {
        change.disposition = Some(if error.is_some() {
            ApplyDisposition::Blocked
        } else if matches!(resource_kind(&change.resource), ResourceKind::Graph(_))
            && change.operation == PlanOperation::Update
        {
            ApplyDisposition::Derived
        } else {
            ApplyDisposition::Applied
        });
        change.reason = error.map(|error| error.code.clone());
        if let ResourceKind::Graph(graph) = resource_kind(&change.resource)
            && change.operation == PlanOperation::Delete
        {
            let state = state.ok_or_else(|| {
                refusal(
                    "state_missing",
                    "graph deletion requires an applied graph root",
                )
            })?;
            change.delete_root = Some(store.applied_graph_root(state, &graph)?);
        }
    }
    Ok(())
}

/// Authorize from applied control metadata before any graph gate or open.
/// The executor repeats the same check at its fresh accepted-base capture.
fn authorize_graph_change(
    state: &ClusterState,
    bundle: &DeploymentBundle,
    caller: &DeploymentCaller,
    policy: &AppliedPolicies,
    graph: &str,
) -> Result<(), Diagnostic> {
    if !state
        .applied_revision
        .resources
        .contains_key(&graph_address(graph))
    {
        return Ok(());
    }
    if !bundle.resources.contains_key(&graph_address(graph)) {
        return authorize_graph_deletion(policy, caller, graph);
    }
    let schema = schema_address(graph);
    if state.applied_revision.resources[&schema].digest != bundle.resources[&schema].digest
        && let DeploymentCaller::AuthenticatedIdentity(identity) = caller
    {
        policy.check_graph(identity.actor(), graph, PolicyAction::Read)?;
        policy.check_graph(identity.actor(), graph, PolicyAction::SchemaApply)?;
    }
    Ok(())
}

/// Submit a frozen deployment under direct writer admission. `report_id` runs before acceptance and
/// graph effects, so a severed caller can later look up the original identity.
/// Resubmission with an existing ID only observes; it never executes again.
pub async fn apply_deployment(
    config_dir: impl AsRef<Path>,
    requested_id: Option<&str>,
    caller: &DeploymentCaller,
    report_id: impl FnOnce(&str, &str, &str),
) -> Result<DeploymentLookup, Diagnostic> {
    let bundle = capture_deployment(config_dir)?;
    apply_direct_bundle(
        ClusterStore::for_storage_root(bundle.canonical_root())?,
        bundle,
        requested_id,
        caller,
        report_id,
    )
    .await
}

/// Submit source against a separately selected direct storage root. The ordinary
/// owner retains capture, same-ID nonexecution, admission, and publication rules.
pub async fn apply_deployment_at_root(
    config_dir: impl AsRef<Path>,
    root: &str,
    requested_id: Option<&str>,
    caller: &DeploymentCaller,
    report_id: impl FnOnce(&str, &str, &str),
) -> Result<DeploymentLookup, Diagnostic> {
    let bundle = capture_deployment_at_root(config_dir, root)?;
    apply_direct_bundle(
        ClusterStore::for_storage_root(bundle.canonical_root())?,
        bundle,
        requested_id,
        caller,
        report_id,
    )
    .await
}

/// Apply source to a target without re-reading provider endpoint settings.
pub async fn apply_deployment_with_binding(
    config_dir: impl AsRef<Path>,
    binding: &omnigraph_storage::CapturedStorageBinding,
    requested_id: Option<&str>,
    caller: &DeploymentCaller,
    report_id: impl FnOnce(&str, &str, &str),
) -> Result<DeploymentLookup, Diagnostic> {
    let bundle = capture_deployment_at_root(config_dir, binding.uri())?;
    apply_direct_bundle(
        ClusterStore::for_storage_binding(binding)?,
        bundle,
        requested_id,
        caller,
        report_id,
    )
    .await
}

async fn apply_direct_bundle(
    store: ClusterStore,
    bundle: CapturedDeployment,
    requested_id: Option<&str>,
    caller: &DeploymentCaller,
    report_id: impl FnOnce(&str, &str, &str),
) -> Result<DeploymentLookup, Diagnostic> {
    bootstrap_ledger(&store, &bundle, caller).await?;
    if let Some(id) = requested_id {
        let (state, _) = read_existing(&store).await?;
        let found = lookup(&state, id)?;
        if !matches!(found, DeploymentLookup::NotRecorded) {
            authorize_observation(&store, &state, caller, Some(id)).await?;
            verify_recorded_input(&state, id, &bundle)?;
            return Ok(found);
        }
    }
    // Every control and graph write of this deployment runs in one storage
    // scope, so a converged result can prove them settled before release.
    let store = store.with_io_scope(omnigraph_storage::StorageIoScope::new())?;
    // A completed submission can become visible between lookup and acquiring
    // the lock. Check again on each candidate version, before writing a stamp.
    validate_bundle(&bundle, &store.canonical_root()?)?;
    let input_digest = bundle.input_digest()?;
    let mut prepared = None;
    let (admission, stamped_cas) = Box::pin(admission::acquire_with_store_checked(
        &store,
        ClusterAdmissionPurpose::Deployment,
        async |state: &ClusterState, cas: &str| {
            if let Some(id) = requested_id
                && !matches!(lookup(state, id)?, DeploymentLookup::NotRecorded)
            {
                authorize_observation(&store, state, caller, Some(id)).await?;
                verify_recorded_input(state, id, &bundle)?;
                return Err(refusal(
                    "deployment_changed",
                    format!("the ledger acquired a disposition for {id}; look up that exact deployment ID"),
                ));
            }
            let id = deployment_id_at(state, requested_id)?;
            prepared = Some(Box::pin(prepare_deployment(
                &store, &bundle, caller, (state.clone(), cas.to_owned()),
                &BTreeMap::new(), &id, &input_digest, None,
            )).await?);
            Ok(())
        },
    ))
    .await?
    .ok_or_else(|| refusal("state_missing", "cluster ledger is missing"))?;
    // Preparation ran against the exact ledger version the transfer replaced.
    // Only the stamp moved. Bind acceptance to that PUT's resulting CAS.
    let mut prepared = prepared.expect("successful transfer completed the deployment preflight");
    prepared.state.admission_stamp = Some(admission.stamp().clone());
    let pending = prepared
        .state
        .outstanding
        .as_mut()
        .expect("prepared deployment");
    pending.authorization.base.capture_cas = stamped_cas.clone();
    prepared.cas = stamped_cas;
    admission.validate_deployment().await?;
    report_id(&pending.id, admission.canonical_root(), admission.lock_id());
    let result = Box::pin(execute_prepared_deployment(
        &store,
        &bundle,
        caller,
        &admission,
        &BTreeMap::new(),
        prepared,
        |_| {},
    ))
    .await;
    // A writable deployment can hand the root to a successor only after
    // convergence on a backend with tracked I/O. Azure retains admission.
    match result {
        Ok(DeploymentLookup::Complete { result })
            if result.converged && admission.io_scope().is_some() =>
        {
            release_converged_deployment(admission, &result.id).await?;
            Ok(DeploymentLookup::Complete { result })
        }
        other => other,
    }
}

pub(super) async fn release_converged_deployment(
    admission: ClusterAdmission,
    deployment_id: &str,
) -> Result<(), Diagnostic> {
    admission
        .release_after_settlement()
        .await
        .map_err(|mut error| {
            error.message = bounded_message(format!(
                "deployment {deployment_id} converged; {}",
                error.message
            ));
            error
        })
}

/// Execute under the existing sole writer. The server supplies its paused live
/// handles; direct execution opens graphs under the same root admission.
/// Every affected live handle must be drained with healthy native operations
/// before invocation. Root admission excludes participating writers; it does
/// not fence excluded/raw writers or prove remote I/O settlement after failure.
/// `on_accepted` receives the confirmed outstanding receipt after its ledger
/// CAS, before graph effects. Lookup and pre-acceptance refusal never call it.
#[allow(clippy::too_many_arguments)] // Distinct identity-report and durable-acceptance boundaries.
pub async fn apply_captured_deployment(
    bundle: &CapturedDeployment,
    requested_id: Option<&str>,
    caller: &DeploymentCaller,
    admission: &ClusterAdmission,
    live_graphs: &BTreeMap<String, std::sync::Arc<Omnigraph>>,
    report_id: impl FnOnce(&str, &str, &str),
    on_accepted: impl FnOnce(DeploymentLookup),
    effects_started: &mut bool,
) -> Result<DeploymentLookup, Diagnostic> {
    execute_captured_deployment(
        bundle,
        requested_id,
        caller,
        admission,
        live_graphs,
        report_id,
        on_accepted,
        effects_started,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Shared executor for direct and served acceptance observers.
async fn execute_captured_deployment(
    bundle: &CapturedDeployment,
    requested_id: Option<&str>,
    caller: &DeploymentCaller,
    admission: &ClusterAdmission,
    live_graphs: &BTreeMap<String, std::sync::Arc<Omnigraph>>,
    report_id: impl FnOnce(&str, &str, &str),
    on_accepted: impl FnOnce(DeploymentLookup),
    effects_started: &mut bool,
) -> Result<DeploymentLookup, Diagnostic> {
    let store = admission.store();
    execute_captured_deployment_in_store(
        &store,
        bundle,
        requested_id,
        caller,
        admission,
        live_graphs,
        report_id,
        on_accepted,
        effects_started,
    )
    .await
}

#[allow(clippy::too_many_arguments)] // Same executor under the private bootstrap store/owner.
pub(super) async fn execute_captured_deployment_in_store(
    store: &ClusterStore,
    bundle: &CapturedDeployment,
    requested_id: Option<&str>,
    caller: &DeploymentCaller,
    admission: &ClusterAdmission,
    live_graphs: &BTreeMap<String, std::sync::Arc<Omnigraph>>,
    report_id: impl FnOnce(&str, &str, &str),
    on_accepted: impl FnOnce(DeploymentLookup),
    effects_started: &mut bool,
) -> Result<DeploymentLookup, Diagnostic> {
    let root = store.canonical_root()?;
    validate_bundle(bundle, &root)?;
    if admission.canonical_root() != root {
        return Err(refusal(
            "cluster_admission_root_mismatch",
            "deployment root differs from writer admission",
        ));
    }
    admission.validate_deployment().await?;
    let input_digest = bundle.input_digest()?;
    // Existing identities are lookup-only, including while their owner holds
    // the lock. Input equality is required before exposing the original result.
    let (before, before_cas) = read_existing(store).await?;
    admission.verify_ledger_stamp(&before)?;
    require_deployment_ledger(&before)?;
    if let Some(id) = requested_id {
        let existing = lookup(&before, id)?;
        if !matches!(existing, DeploymentLookup::NotRecorded) {
            authorize_observation(store, &before, caller, Some(id)).await?;
            let recorded_digest = before
                .outstanding
                .as_ref()
                .filter(|entry| entry.id == id)
                .map(|entry| entry.input_digest.as_str())
                .or_else(|| {
                    before
                        .deployment_results
                        .as_ref()
                        .unwrap()
                        .iter()
                        .find(|entry| entry.id == id)
                        .map(|entry| entry.input_digest.as_str())
                });
            if recorded_digest.is_some_and(|digest| digest != input_digest) {
                return Err(refusal(
                    "deployment_input_mismatch",
                    "original deployment identity has different immutable input",
                ));
            }
            return Ok(existing);
        }
    }
    deployment_policies(store, &before, bundle, caller).await?;
    let id = deployment_id_at(&before, requested_id)?;
    report_id(&id, admission.canonical_root(), admission.lock_id());
    let prepared = prepare_deployment(
        store,
        bundle,
        caller,
        (before, before_cas),
        live_graphs,
        &id,
        &input_digest,
        None,
    )
    .await?;
    *effects_started = true;
    Box::pin(execute_prepared_deployment(
        store,
        bundle,
        caller,
        admission,
        live_graphs,
        prepared,
        on_accepted,
    ))
    .await
}

fn deployment_id_at(
    state: &ClusterState,
    requested_id: Option<&str>,
) -> Result<String, Diagnostic> {
    let sequence = state.next_sequence.unwrap();
    let id = requested_id.map(str::to_owned).unwrap_or_else(|| {
        format!(
            "{}:{sequence}:{}",
            state.ledger_id.as_ref().unwrap(),
            Ulid::new()
        )
    });
    let parsed_id = DeploymentId::parse(&id)?;
    if Some(parsed_id.ledger.as_str()) != state.ledger_id.as_deref()
        || parsed_id.sequence != sequence
    {
        return Err(refusal(
            "deployment_id_stale",
            "new deployment must use this ledger's exact next sequence",
        ));
    }
    Ok(id)
}

async fn execute_prepared_deployment(
    store: &ClusterStore,
    bundle: &DeploymentBundle,
    caller: &DeploymentCaller,
    admission: &ClusterAdmission,
    live_graphs: &BTreeMap<String, std::sync::Arc<Omnigraph>>,
    prepared: PreparedDeployment,
    on_accepted: impl FnOnce(DeploymentLookup),
) -> Result<DeploymentLookup, Diagnostic> {
    let PreparedDeployment {
        mut state,
        mut cas,
        policy,
        ..
    } = prepared;
    // Read-only preflight authorized every effect and validated the candidate
    // before any claim. Only an unaccepted schema intent may be prepared again.
    let mut executors = BTreeMap::new();
    let mut pending = state.outstanding.take().expect("prepared deployment");
    for (graph, entry) in &mut pending.graphs {
        let Some(intent) = entry.intent.as_ref() else {
            continue;
        };
        let achieved = intent.base_contract();
        if live_graphs
            .get(graph)
            .is_some_and(|db| db.writer_admission() != Some(admission.writer_generation()))
        {
            return Err(refusal(
                "cluster_admission_mismatch",
                format!("the live schema handle for {graph} belongs to another admission"),
            ));
        }
        let claimed =
            claim_schema_graph(store, &state, graph, admission, &policy, achieved).await?;
        let db = live_graphs
            .get(graph)
            .cloned()
            .unwrap_or_else(|| std::sync::Arc::new(claimed));
        let version = db
            .graph_manifest_version_of(ReadTarget::branch("main"))
            .await
            .map_err(|error| refusal("graph_unavailable", error.to_string()))?;
        if version != intent.base_manifest_version() {
            let intent = db
                .prepare_schema_apply_as(
                    source_for(bundle, &schema_address(graph))?,
                    caller.actor(),
                )
                .await
                .map_err(|error| refusal("schema_preflight_failed", error.to_string()))?;
            if intent.base_contract() != achieved {
                return Err(refusal(
                    "applied_schema_drift",
                    format!("graph {graph} changed during schema preparation"),
                ));
            }
            entry.observed_manifest_version = intent.base_manifest_version();
            entry.intent = Some(intent);
        }
        executors.insert(graph.clone(), db);
    }
    state.outstanding = Some(pending);
    if !executors.is_empty() {
        reserve_completion(&mut state, bundle)?;
        validate_state(&state)?;
    }
    let pending = state.outstanding.as_ref().expect("prepared deployment");
    let id = pending.id.clone();
    let input_digest = &pending.input_digest;
    // Claims may already have landed. The ledger replacement below is the
    // first durable acceptance of this prepared deployment.
    if store.write_deployment_bundle(bundle).await? != *input_digest {
        return Err(refusal(
            "deployment_input_invalid",
            "bundle encoding identity changed",
        ));
    }
    seams::fail(&DEPLOYMENT_BEFORE_ACCEPTANCE)?;
    cas = replace(store, &mut state, &cas).await?;
    on_accepted(lookup(&state, &id)?);
    seams::fail(&DEPLOYMENT_AFTER_ACCEPTANCE)?;
    install_catalog_payloads(store, &state, bundle).await?;
    for (graph, entry) in state.outstanding.as_ref().unwrap().graphs.clone() {
        let result = if let Some(delete) = &entry.delete {
            state
                .outstanding
                .as_mut()
                .unwrap()
                .graphs
                .get_mut(&graph)
                .unwrap()
                .state = GraphDeploymentState::Started;
            cas = replace(store, &mut state, &cas).await?;
            seams::fail(&DEPLOYMENT_AFTER_STARTED)?;
            complete_graph_deletion(store, &graph, delete, &id, admission).await?;
            seams::fail(&DEPLOYMENT_AFTER_SCHEMA)?;
            GraphDeploymentResult::Deleted {
                contract: delete.contract.clone(),
            }
        } else if let Some(create) = &entry.create {
            state
                .outstanding
                .as_mut()
                .unwrap()
                .graphs
                .get_mut(&graph)
                .unwrap()
                .state = GraphDeploymentState::Started;
            cas = replace(store, &mut state, &cas).await?;
            seams::fail(&DEPLOYMENT_AFTER_STARTED)?;
            store.validate_managed_graph_root(&graph, create.root())?;
            let db = Omnigraph::apply_prepared_graph_create_with_storage(create, store.graph_storage(create.root()).await?).await
                .map_err(|error| refusal("deployment_outcome_unknown", format!("deployment {id} graph creation remains outstanding under admission {}: {error}", admission.lock_id())))?;
            let snapshot = db
                .snapshot_of(ReadTarget::branch("main"))
                .await
                .map_err(|error| refusal("deployment_outcome_unknown", error.to_string()))?;
            seams::fail(&DEPLOYMENT_AFTER_SCHEMA)?;
            GraphDeploymentResult::Created {
                graph_manifest_version: snapshot.graph_manifest_version(),
                contract: db.schema_contract_digest(),
            }
        } else if let Some(intent) = &entry.intent {
            let db = &executors[&graph];
            state
                .outstanding
                .as_mut()
                .unwrap()
                .graphs
                .get_mut(&graph)
                .unwrap()
                .state = GraphDeploymentState::Started;
            cas = replace(store, &mut state, &cas).await?;
            seams::fail(&DEPLOYMENT_AFTER_STARTED)?;
            let applied = db.apply_prepared_schema_as(intent, caller.actor()).await
                .map_err(|error| refusal("deployment_outcome_unknown", format!("deployment {id} remains outstanding under admission {}; schema invocation failed: {error}; establish quiescence and reconcile its original identity", admission.lock_id())))?;
            seams::fail(&DEPLOYMENT_AFTER_SCHEMA)?;
            GraphDeploymentResult::Schema {
                result: match applied.commit {
                    Some(commit) => SchemaApplySettlement::Committed {
                        commit,
                        contract: applied.contract,
                    },
                    None => SchemaApplySettlement::NoOp {
                        graph_manifest_version: applied.graph_manifest_version,
                        head_commit_id: intent.base_head_commit_id().map(str::to_owned),
                        contract: applied.contract,
                    },
                },
            }
        } else {
            GraphDeploymentResult::QueryOnly {
                graph_manifest_version: entry.observed_manifest_version,
                schema_digest: bundle.resources[&schema_address(&graph)].digest.clone(),
            }
        };
        state
            .outstanding
            .as_mut()
            .unwrap()
            .graphs
            .get_mut(&graph)
            .unwrap()
            .state = GraphDeploymentState::Settled {
            result: Box::new(result),
        };
        cas = replace(store, &mut state, &cas).await?;
    }
    let result = finish(store, &mut state, &cas, bundle).await?;
    // Admission still belongs to the caller, who owns storage settlement.
    Ok(DeploymentLookup::Complete { result })
}

struct PreparedDeployment {
    state: ClusterState,
    cas: String,
    policy: AppliedPolicies,
    migrations: BTreeMap<String, SchemaMigrationPlan>,
}

/// Awaited read-only preflight. Engine preparation only reads accepted
/// authority and plans the migration; all opened handles are read-only and
/// dropped before this returns. No payload, ledger or native write is issued.
async fn prepare_deployment(
    store: &ClusterStore,
    bundle: &DeploymentBundle,
    caller: &DeploymentCaller,
    captured_state: (ClusterState, String),
    live_graphs: &BTreeMap<String, std::sync::Arc<Omnigraph>>,
    id: &str,
    input_digest: &str,
    plan_diagnostics: Option<&mut Vec<Diagnostic>>,
) -> Result<PreparedDeployment, Diagnostic> {
    let (mut state, cas) = captured_state;
    require_deployment_ledger(&state)?;
    let policy = deployment_policies(store, &state, bundle, caller).await?;
    if state.outstanding.is_some() {
        return Err(refusal(
            "cluster_deployment_outstanding",
            "original deployment remains outstanding",
        ));
    }
    authorization::refuse_pending_recovery(store).await?;
    let effects = preview_deployment_scope(&state, bundle)?;
    let sequence = state.next_sequence.unwrap();
    let next = sequence
        .checked_add(1)
        .ok_or_else(|| refusal("sequence_exhausted", "deployment sequence exhausted"))?;
    let parsed_id = DeploymentId::parse(id)?;
    if Some(parsed_id.ledger.as_str()) != state.ledger_id.as_deref()
        || parsed_id.sequence != sequence
    {
        return Err(refusal(
            "deployment_id_stale",
            "new deployment must use this ledger's exact next sequence",
        ));
    }
    // Only a plan inspects live forks. Keep observations private until
    // every affected graph and the complete preparation have succeeded.
    let mut review = plan_diagnostics
        .as_ref()
        .map(|_| policy_analysis::PolicyReview::new(&policy, &state, bundle, caller));
    let (graphs, migrations) = Box::pin(prepare_graphs(
        store,
        &state,
        bundle,
        caller,
        &policy,
        live_graphs,
        &effects,
        review.as_mut(),
    ))
    .await?;
    let authorization = DeploymentAuthorization {
        version: 2,
        ledger_id: state.ledger_id.clone().unwrap(),
        authority: caller.authority()?,
        base: AchievedDeploymentBase {
            result_revision: state.applied_revision.result_revision.unwrap(),
            resource_digests: state_resource_digests(&state),
            graph_roots: state.applied_revision.graph_roots.clone(),
            schema_contracts: state.applied_revision.schema_contracts.clone().unwrap(),
            capture_cas: cas.clone(),
        },
        input_digest: input_digest.to_owned(),
        policy_digests: policy.digests.clone(),
        effects,
    };
    state.next_sequence = Some(next);
    state.outstanding = Some(OutstandingDeployment {
        id: id.to_owned(),
        input_digest: input_digest.to_owned(),
        authorization,
        graphs,
        reserved_ledger_bytes: 0,
        reserved_result_bytes: 0,
    });
    reserve_completion(&mut state, bundle)?;
    validate_state(&state)?;
    if let (Some(review), Some(diagnostics)) = (review, plan_diagnostics) {
        review.finish(diagnostics);
    }
    Ok(PreparedDeployment {
        state,
        cas,
        policy,
        migrations,
    })
}

/// Full read-only deployment preflight. It acquires no writer admission and
/// never grants authority to execute; apply repeats it under the sole writer.
pub async fn preflight_deployment(
    bundle: &CapturedDeployment,
    caller: &DeploymentCaller,
) -> Result<BTreeMap<String, SchemaMigrationPlan>, Diagnostic> {
    let store = ClusterStore::for_storage_root(bundle.canonical_root())?;
    validate_bundle(bundle, &store.canonical_root()?)?;
    let snapshot = store.read_state(&mut store.observations()).await?;
    preflight_deployment_at(bundle, caller, snapshot, &store, None).await
}

pub(crate) async fn preflight_deployment_at(
    bundle: &CapturedDeployment,
    caller: &DeploymentCaller,
    snapshot: crate::store::StateSnapshot,
    store: &ClusterStore,
    plan_diagnostics: Option<&mut Vec<Diagnostic>>,
) -> Result<BTreeMap<String, SchemaMigrationPlan>, Diagnostic> {
    validate_bundle(bundle, &store.canonical_root()?)?;
    let state = match snapshot.state {
        Some(state) => state,
        None => {
            authorize_bootstrap_bundle(bundle, caller)?;
            require_empty_graph_namespace(store).await?;
            empty_ledger()
        }
    };
    require_deployment_ledger(&state)?;
    let id = format!(
        "{}:{}:{}",
        state.ledger_id.as_ref().unwrap(),
        state.next_sequence.unwrap(),
        Ulid::new()
    );
    let cas = snapshot
        .state_cas
        .unwrap_or_else(|| format!("sha256:{}", sha256_hex(b"")));
    let input_digest = bundle.input_digest()?;
    let prepared = prepare_deployment(
        store,
        bundle,
        caller,
        (state, cas),
        &BTreeMap::new(),
        &id,
        &input_digest,
        plan_diagnostics,
    )
    .await?;

    Ok(prepared.migrations)
}

async fn prepare_graphs(
    store: &ClusterStore,
    state: &ClusterState,
    bundle: &DeploymentBundle,
    caller: &DeploymentCaller,
    policy: &AppliedPolicies,
    live_graphs: &BTreeMap<String, std::sync::Arc<Omnigraph>>,
    effects: &[AuthorizedEffect],
    mut review: Option<&mut policy_analysis::PolicyReview>,
) -> Result<
    (
        BTreeMap<String, GraphDeployment>,
        BTreeMap<String, SchemaMigrationPlan>,
    ),
    Diagnostic,
> {
    let affected = affected_graphs(state, bundle, effects);
    // Validate the applied payload even when this deployment replaces or removes
    // it. New desired bytes cannot grant an implicit catalog-repair capability.
    let mut checked = BTreeSet::new();
    for (address, resource, applied) in state
        .applied_revision
        .resources
        .iter()
        .map(|(address, resource)| (address, resource, true))
        .chain(
            bundle
                .resources
                .iter()
                .map(|(address, resource)| (address, resource, false)),
        )
    {
        let kind = resource_kind(address);
        let relevant = match &kind {
            ResourceKind::Query { graph, .. } => affected.contains(graph),
            ResourceKind::Policy(_) => true,
            _ => false,
        };
        if !relevant || !checked.insert((address, &resource.digest)) {
            continue;
        }
        let prior = store
            .read_payload(&kind, &resource.digest)
            .await
            .map_err(|error| {
                refusal(
                    "resource_payload_read_error",
                    format!("could not read the catalog payload of {address}: {error}"),
                )
                .with_storage_failure(&error)
            })?;
        let invalid = prior
            .as_ref()
            .is_some_and(|source| sha256_hex(source.as_bytes()) != resource.digest)
            || (prior.is_none() && applied);
        if invalid {
            return Err(refusal(
                "catalog_payload_invalid",
                format!(
                    "{address} is missing or corrupt; restore its exact recorded payload before deployment"
                ),
            ));
        }
    }
    let mut graphs = BTreeMap::new();
    let mut migrations = BTreeMap::new();
    for graph in affected {
        authorize_graph_change(state, bundle, caller, policy, &graph)?;
        let existing = state
            .applied_revision
            .resources
            .contains_key(&graph_address(&graph));
        let schema_address = schema_address(&graph);
        let mut entry = GraphDeployment {
            create: None,
            delete: None,
            intent: None,
            observed_manifest_version: 0,
            state: GraphDeploymentState::NotStarted,
            settlement: None,
            recovery_executor: None,
        };
        if !existing {
            if graph.starts_with(omnigraph_compiler::SYSTEM_GRAPH_ID_PREFIX) {
                return Err(refusal(
                    "reserved_graph_id",
                    format!(
                        "graph id `{graph}` uses the reserved system prefix `{}`; `{}` is the engine catalogue every server serves",
                        omnigraph_compiler::SYSTEM_GRAPH_ID_PREFIX,
                        omnigraph_compiler::CATALOGUE_SCOPE
                    ),
                ));
            }
            let uri = store.new_managed_graph_root(&graph)?;
            if store
                .graph_root_exists(&uri)
                .await
                .map_err(|error| refusal("graph_unavailable", error.to_string()))?
            {
                return Err(refusal(
                    "graph_root_exists",
                    format!(
                        "graph {graph} already has unmanaged storage; ordinary deployment never adopts or overwrites it"
                    ),
                ));
            }
            let create = Omnigraph::prepare_graph_create_with_storage(
                &uri,
                source_for(bundle, &schema_address)?,
                store.graph_storage(&uri).await?,
            )
            .await
            .map_err(|error| refusal("graph_create_preflight_failed", error.to_string()))?;
            if create.root() != uri {
                return Err(refusal(
                    "cluster_graph_root_mismatch",
                    format!("graph {graph} resolved to a different root during creation preflight"),
                ));
            }
            entry.create = Some(create);
            graphs.insert(graph, entry);
            continue;
        }
        if !bundle.resources.contains_key(&graph_address(&graph)) {
            let root = store.applied_graph_root(state, &graph)?;
            let contract =
                state.applied_revision.schema_contracts.as_ref().unwrap()[&graph].clone();
            if store
                .graph_root_exists(&root)
                .await
                .map_err(|error| refusal("graph_unavailable", error.to_string()))?
            {
                let db = match live_graphs.get(&graph) {
                    Some(db) => db.clone(),
                    None => std::sync::Arc::new(
                        open_graph_read_only(store, state, &graph, policy).await?,
                    ),
                };
                validate_live_graph(store, state, &graph, db.uri())?;
                if db.schema_contract_digest() != contract {
                    return Err(refusal(
                        "applied_schema_drift",
                        format!("graph {graph} differs from the managed identity being deleted"),
                    ));
                }
                entry.observed_manifest_version = db
                    .snapshot_of(ReadTarget::branch("main"))
                    .await
                    .map_err(|error| refusal("graph_unavailable", error.to_string()))?
                    .graph_manifest_version();
            }
            entry.delete = Some(GraphDeletion { root, contract });
            graphs.insert(graph, entry);
            continue;
        }
        let schema_changed = state.applied_revision.resources[&schema_address].digest
            != bundle.resources[&schema_address].digest;
        let db = match live_graphs.get(&graph) {
            Some(db) => db.clone(),
            None => std::sync::Arc::new(open_graph_read_only(store, state, &graph, policy).await?),
        };
        validate_live_graph(store, state, &graph, db.uri())?;
        let snapshot = db
            .snapshot_of(ReadTarget::branch("main"))
            .await
            .map_err(|error| refusal("graph_unavailable", error.to_string()))?;
        let observed = db.schema_contract_digest();
        let achieved = &state.applied_revision.schema_contracts.as_ref().unwrap()[&graph];
        if &observed != achieved {
            return Err(refusal(
                "applied_schema_drift",
                format!(
                    "graph {graph} differs from its achieved contract; restore the recorded graph before deployment"
                ),
            ));
        }
        if schema_changed {
            let (intent, migration) = db
                .prepare_schema_apply_with_plan_as(
                    source_for(bundle, &schema_address)?,
                    caller.actor(),
                )
                .await
                .map_err(|error| refusal("schema_preflight_failed", error.to_string()))?;
            if intent.base_contract() != achieved {
                return Err(refusal(
                    "applied_schema_drift",
                    format!("graph {graph} changed during schema preparation"),
                ));
            }
            entry.observed_manifest_version = intent.base_manifest_version();
            entry.intent = Some(intent);
            migrations.insert(graph.clone(), migration);
        } else {
            entry.observed_manifest_version = snapshot.graph_manifest_version();
        }
        if let Some(review) = review.as_deref_mut() {
            review.observe(&graph, &db).await;
        }
        graphs.insert(graph, entry);
    }
    Ok((graphs, migrations))
}

fn authorize_graph_deletion(
    policy: &AppliedPolicies,
    caller: &DeploymentCaller,
    graph: &str,
) -> Result<(), Diagnostic> {
    if matches!(caller, DeploymentCaller::AuthenticatedIdentity(_)) || policy.graph(graph).is_some()
    {
        let actor = caller.actor().ok_or_else(|| {
            refusal(
                "policy_denied",
                format!(
                    "deleting graph '{graph}' runs under its applied policy and needs an actor; \
                     pass --as with an actor that policy permits read and schema_apply"
                ),
            )
        })?;
        policy.check_graph(actor, graph, PolicyAction::Read)?;
        policy.check_graph(actor, graph, PolicyAction::SchemaApply)?;
    }
    Ok(())
}

/// Who may recover each graph of an outstanding deployment: the one decision
/// recovery makes, before admission so a refusal takes no lock and changes
/// nothing, and again under admission against the re-read policy. A deletion
/// needs what forward deletion needs. Settling a started schema change acts as
/// the caller: an identity needs `read` and `schema_apply`, and a storage owner
/// on a graph with an applied policy needs an actor that policy permits
/// `schema_apply` on `main`, the check the engine makes when it settles. Other
/// work runs no graph action as the caller. The engine keeps its own gate.
/// The check under admission can refuse only if the outstanding record changed
/// after the first check (a changed policy is refused first, as
/// `deployment_base_changed`). That refusal keeps the lock, as every recovery
/// exit after admission does.
fn authorize_recovery(
    policy: &AppliedPolicies,
    caller: &DeploymentCaller,
    pending: &OutstandingDeployment,
) -> Result<(), Diagnostic> {
    for (graph, entry) in &pending.graphs {
        if entry.delete.is_some() {
            authorize_graph_deletion(policy, caller, graph)?;
            continue;
        }
        if !matches!(entry.state, GraphDeploymentState::Started) || entry.create.is_some() {
            continue;
        }
        match caller {
            DeploymentCaller::AuthenticatedIdentity(identity) => {
                policy.check_graph(identity.actor(), graph, PolicyAction::Read)?;
                policy.check_graph(identity.actor(), graph, PolicyAction::SchemaApply)?;
            }
            DeploymentCaller::StorageOwner { actor } => {
                if policy.graph(graph).is_none() {
                    continue;
                }
                let actor = actor.as_deref().ok_or_else(|| {
                    refusal(
                        "policy_denied",
                        format!(
                            "recovering graph '{graph}' runs under its applied policy and needs \
                             an actor; pass --as with an actor that policy permits schema_apply"
                        ),
                    )
                })?;
                policy.check_graph(actor, graph, PolicyAction::SchemaApply)?;
            }
        }
    }
    Ok(())
}

/// The caller owns the cluster writer and has drained all affected work. The
/// durable Started record is the completion authority if prefix deletion stops
/// after removing only part of the root.
async fn complete_graph_deletion(
    store: &ClusterStore,
    graph: &str,
    delete: &GraphDeletion,
    deployment_id: &str,
    admission: &ClusterAdmission,
) -> Result<(), Diagnostic> {
    admission.validate_completion(deployment_id).await?;
    store.validate_managed_graph_root(graph, &delete.root)?;
    let operations = {
        let lock = admission.lock_operations().await;
        admission
            .stamp_operations_for_deletion(&lock, deployment_id)
            .await?
    };
    // Nothing can settle the graph's recorded operations once its history is
    // gone, so the deletion settles them itself: by the history rule while
    // the root still answers, and as `graph_deleted` once its absence is
    // verified. A resume that finds the root already absent takes the second
    // step alone.
    if operations {
        settle_graph_operations(
            store,
            admission,
            graph,
            &delete.root,
            &delete.contract.schema_identity_domain,
            true,
        )
        .await
        .map_err(|error| retained_error(error, admission.lock_id()))?;
    }
    store
        .delete_managed_graph_root(graph, &delete.root)
        .await
        .map_err(|error| retained_error(error, admission.lock_id()))?;
    if operations {
        settle_graph_operations(
            store,
            admission,
            graph,
            &delete.root,
            &delete.contract.schema_identity_domain,
            false,
        )
        .await
        .map_err(|error| retained_error(error, admission.lock_id()))?;
    }
    Ok(())
}

/// The recorded operations of the graph lifetime being deleted. With the
/// root readable, every non-terminal record of the lifetime leaves the active
/// slot and its publication is judged by the settlement branch's history, the
/// walk run to its end; once the root is verifiably absent, every record still
/// non-terminal becomes `unsettled` with reason `graph_deleted`. One
/// conditional write under the record's gate when anything changed. A record
/// the server already refuses (unreadable, or naming another ledger) is
/// logged and left alone: it gates admission, never the deletion.
pub(super) async fn settle_graph_operations(
    store: &ClusterStore,
    admission: &ClusterAdmission,
    graph: &str,
    root: &str,
    schema_identity_domain: &str,
    root_readable: bool,
) -> Result<(), Diagnostic> {
    // The history walks read only, from the record as it stands with the
    // lifetime's active records released; the gate is taken afterwards and
    // each answer applied only where the record's cursor is still the one the
    // walk started from, so no writer waits for a walk.
    let record = match admission.peek_operations().await {
        Ok(Some((record, _))) => record,
        Ok(None) => return Ok(()),
        Err(error)
            if matches!(
                error.code.as_str(),
                "operation_record_invalid"
                    | "operation_record_foreign"
                    | "operation_record_read_error"
            ) =>
        {
            tracing::warn!(graph, error = %error.message, "graph deletion leaves an unreadable or foreign operation record alone");
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    if record
        .non_terminal_of(graph, schema_identity_domain)
        .is_empty()
        && (root_readable || !record.kind_state.optimize.contains_key(graph))
    {
        return Ok(());
    }
    let mut resolutions = Vec::new();
    if root_readable {
        let mut released = record.clone();
        released.orphan_lifetime(graph, schema_identity_domain);
        let opened = match store.graph_storage(root).await {
            Ok(storage) => Omnigraph::open_read_only_with_storage(root, storage)
                .await
                .ok(),
            Err(_) => None,
        };
        if let Some(db) = opened {
            for operation in released.non_terminal_of(graph, schema_identity_domain) {
                let (Some(nonce), Some(input_version)) =
                    (&operation.nonce, operation.input_manifest_version)
                else {
                    continue;
                };
                let started_at = operation.resolution.clone();
                let mut cursor = started_at
                    .as_ref()
                    .and_then(|progress| progress.cursor.clone());
                let resolution = loop {
                    match db
                        .resolve_publication(
                            Some(&operation.settlement_branch),
                            nonce,
                            operation.input_commit.as_deref(),
                            input_version,
                            cursor.as_deref(),
                            DELETION_RESOLUTION_WALK_LIMIT,
                        )
                        .await
                    {
                        Ok(omnigraph::db::PublicationLookup::Walking { next, .. }) => {
                            cursor = Some(next);
                        }
                        Ok(omnigraph::db::PublicationLookup::Committed { commit_id }) => {
                            break crate::Resolution::Committed {
                                published_commit: commit_id,
                            };
                        }
                        Ok(omnigraph::db::PublicationLookup::NotCommitted) => {
                            break crate::Resolution::NotCommitted;
                        }
                        Ok(omnigraph::db::PublicationLookup::HeadUnchanged) => {
                            break crate::Resolution::InDoubt {
                                reason: "the graph head is still the input head at its deletion"
                                    .to_string(),
                            };
                        }
                        Ok(omnigraph::db::PublicationLookup::Unproven { reason }) => {
                            break crate::Resolution::InDoubt { reason };
                        }
                        Ok(other) => {
                            break crate::Resolution::InDoubt {
                                reason: format!("{other:?}"),
                            };
                        }
                        Err(error) => {
                            break crate::Resolution::InDoubt {
                                reason: format!(
                                    "reading the history of {}: {error}",
                                    operation.settlement_branch
                                ),
                            };
                        }
                    }
                };
                resolutions.push((operation.operation_id.clone(), started_at, resolution));
            }
        }
    }
    let lock = admission.lock_operations().await;
    let outcome =
        admission
            .update_operations(&lock, |record| {
                let mut changed = false;
                if root_readable {
                    changed |= record.orphan_lifetime(graph, schema_identity_domain);
                    for (operation_id, started_at, resolution) in resolutions {
                        if record.unresolved.iter().any(|op| {
                            op.operation_id == operation_id && op.resolution == started_at
                        }) {
                            changed |= record.settle(&operation_id, resolution);
                        }
                    }
                } else {
                    changed |= record.settle_graph_deleted(graph, schema_identity_domain);
                }
                Ok((changed, ()))
            })
            .await;
    match outcome {
        Ok(_) => Ok(()),
        Err(error) if error.code == "operation_record_foreign" => {
            tracing::warn!(graph, error = %error.message, "graph deletion leaves a foreign operation record alone");
            Ok(())
        }
        Err(error) => Err(error),
    }
}

/// Commits one page of a deletion's resolution walk reads; the walk runs to
/// its end, so the page size bounds memory, not the walk.
const DELETION_RESOLUTION_WALK_LIMIT: usize = 256;

async fn install_catalog_payloads(
    store: &ClusterStore,
    state: &ClusterState,
    bundle: &DeploymentBundle,
) -> Result<(), Diagnostic> {
    for (address, resource) in &bundle.resources {
        let kind = resource_kind(address);
        if matches!(kind, ResourceKind::Query { .. } | ResourceKind::Policy(_)) {
            if state
                .applied_revision
                .resources
                .get(address)
                .is_some_and(|old| old.digest == resource.digest)
            {
                continue;
            }
            let source = source_for(bundle, address)?;
            store
                .write_payload(&kind, &resource.digest, source)
                .await
                .map_err(|error| refusal("resource_payload_write_error", error))?;
        }
    }
    Ok(())
}

fn retained_error(error: Diagnostic, lock_id: &str) -> Diagnostic {
    if matches!(
        error.code.as_str(),
        "cluster_admission_lost" | "cluster_admission_superseded"
    ) {
        return error;
    }
    refusal(
        &error.code,
        format!(
            "admission {lock_id} remains held pending settlement; {}",
            error.message
        ),
    )
}

fn validate_pending_input(
    store: &ClusterStore,
    state: &ClusterState,
    pending: &OutstandingDeployment,
    bundle: &DeploymentBundle,
) -> Result<(), Diagnostic> {
    let effects = preview_deployment_scope(state, bundle)?;
    let affected = affected_graphs(state, bundle, &effects);
    if effects != pending.authorization.effects
        || affected != pending.graphs.keys().cloned().collect()
    {
        return Err(refusal(
            "deployment_authority_changed",
            "stored graph effects differ from immutable input",
        ));
    }
    for (graph, entry) in &pending.graphs {
        let address = schema_address(graph);
        if let Some(create) = &entry.create {
            store.validate_managed_graph_root(graph, create.root())?;
            if create.desired_contract().source_hash != bundle.resources[&address].digest
                || entry.intent.is_some()
                || pending
                    .authorization
                    .base
                    .resource_digests
                    .contains_key(&graph_address(graph))
            {
                return Err(refusal(
                    "deployment_authority_changed",
                    "prepared graph creation differs from original input",
                ));
            }
            continue;
        }
        if let Some(delete) = &entry.delete {
            if bundle.resources.contains_key(&graph_address(graph))
                || pending.authorization.base.schema_contracts.get(graph) != Some(&delete.contract)
                || store.applied_graph_root(state, graph)? != delete.root
                || entry.create.is_some()
                || entry.intent.is_some()
            {
                return Err(refusal(
                    "deployment_authority_changed",
                    "graph deletion differs from original input and managed identity",
                ));
            }
            continue;
        }
        if !bundle.resources.contains_key(&graph_address(graph)) {
            return Err(refusal(
                "deployment_authority_changed",
                "removed graph has no accepted deletion authority",
            ));
        }
        let schema_changed =
            state.applied_revision.resources[&address].digest != bundle.resources[&address].digest;
        if schema_changed != entry.intent.is_some()
            || entry.intent.as_ref().is_some_and(|intent| {
                intent.actor() != pending.authorization.authority.actor.as_deref()
                    || intent.base_contract() != &pending.authorization.base.schema_contracts[graph]
                    || intent.desired_contract().source_hash != bundle.resources[&address].digest
            })
        {
            return Err(refusal(
                "deployment_authority_changed",
                "prepared schema is not bound to original input and actor",
            ));
        }
    }
    Ok(())
}

decide_seam! { pub static DEPLOYMENT_BEFORE_ACCEPTANCE = ("deployment.before_acceptance", Unreachable, [Fail]); }
decide_seam! { pub static DEPLOYMENT_AFTER_RESULT = ("deployment.after_result", Unreachable, [Fail]); }
decide_seam! { pub static DEPLOYMENT_AFTER_ACCEPTANCE = ("deployment.after_acceptance", Unreachable, [Fail]); }
decide_seam! { pub static DEPLOYMENT_AFTER_STARTED = ("deployment.after_started", Unreachable, [Fail]); }
decide_seam! { pub static DEPLOYMENT_AFTER_SCHEMA = ("deployment.after_schema", Unreachable, [Fail]); }
decide_seam! { pub static DEPLOYMENT_AFTER_SETTLEMENT_INTENT = ("deployment.after_settlement_intent", Unreachable, [Fail]); }
decide_seam! { pub static DEPLOYMENT_BEFORE_RESULT = ("deployment.before_result", Unreachable, [Fail]); }

async fn finish(
    store: &ClusterStore,
    state: &mut ClusterState,
    cas: &str,
    bundle: &DeploymentBundle,
) -> Result<DeploymentResult, Diagnostic> {
    let pending = state.outstanding.as_ref().unwrap().clone();
    if pending.graphs.values().any(|entry| !matches!(&entry.state, GraphDeploymentState::Settled { result } if result.terminal())) {
        return Err(refusal("deployment_outcome_unknown", "deployment has unresolved graph effects"));
    }
    if pending.graphs.values().any(|entry| entry.delete.is_some() && !matches!(&entry.state, GraphDeploymentState::Settled { result } if matches!(result.as_ref(), GraphDeploymentResult::Deleted { .. }))) {
        return Err(refusal("deployment_outcome_unknown", "accepted graph deletions must complete before deployment settlement"));
    }
    let before_resources = serde_json::to_value(&state.applied_revision.resources).unwrap();
    let mut result = result_from_pending(state, &pending);
    for (graph, outcome) in &result.graphs {
        if !outcome.accepted() {
            continue;
        }
        if let GraphDeploymentResult::Schema {
            result:
                SchemaApplySettlement::Committed { contract, .. }
                | SchemaApplySettlement::NoOp { contract, .. },
        }
        | GraphDeploymentResult::Created { contract, .. } = outcome
        {
            state
                .applied_revision
                .schema_contracts
                .as_mut()
                .unwrap()
                .insert(graph.clone(), contract.clone());
        }
        if matches!(outcome, GraphDeploymentResult::Created { .. }) {
            let create = pending.graphs[graph].create.as_ref().ok_or_else(|| {
                refusal(
                    "invalid_state",
                    "created graph has no recorded creation intent",
                )
            })?;
            let name = ClusterStore::managed_graph_root_name(create.root());
            state
                .applied_revision
                .graph_roots
                .insert(graph.clone(), name.to_owned());
        }
        if matches!(outcome, GraphDeploymentResult::Deleted { .. }) {
            state.applied_revision.graph_roots.remove(graph);
            state
                .applied_revision
                .schema_contracts
                .as_mut()
                .unwrap()
                .remove(graph);
        }
        let belongs = |address: &str| match resource_kind(address) {
            ResourceKind::Graph(id) | ResourceKind::Schema(id) => id == *graph,
            ResourceKind::Query { graph: id, .. } => id == *graph,
            _ => false,
        };
        state
            .applied_revision
            .resources
            .retain(|address, _| !belongs(address));
        state
            .resource_statuses
            .retain(|address, _| !belongs(address));
        for (address, resource) in &bundle.resources {
            if belongs(address) {
                state
                    .applied_revision
                    .resources
                    .insert(address.clone(), resource.clone());
                set_resource_status_applied(state, address);
            }
        }
    }
    // Runtime configuration has no engine publication. Once every graph effect
    // is terminal, publish its desired projection in this same ledger CAS.
    // A failed schema retains its old schema/query catalog; runtime bindings
    // still converge for that surviving graph. Never bind a not-created graph.
    let achieved_graphs = graph_ids(state);
    for graph in &achieved_graphs {
        if let Some(desired) = bundle.resources.get(&graph_address(graph)) {
            let resource = state
                .applied_revision
                .resources
                .get_mut(&graph_address(graph))
                .unwrap();
            resource.embedding_provider = desired.embedding_provider.clone();
            resource.external_blob_policy = desired.external_blob_policy.clone();
        }
    }
    state.applied_revision.resources.retain(|address, _| {
        !matches!(
            resource_kind(address),
            ResourceKind::Policy(_) | ResourceKind::EmbeddingProvider(_)
        )
    });
    state.resource_statuses.retain(|address, _| {
        !matches!(
            resource_kind(address),
            ResourceKind::Policy(_) | ResourceKind::EmbeddingProvider(_)
        )
    });
    for (address, resource) in &bundle.resources {
        match resource_kind(address) {
            ResourceKind::EmbeddingProvider(_) => {
                state
                    .applied_revision
                    .resources
                    .insert(address.clone(), resource.clone());
                set_resource_status_applied(state, address);
            }
            ResourceKind::Policy(_) => {
                let mut resource = resource.clone();
                if let Some(bindings) = resource.applies_to.as_mut() {
                    bindings.retain(|binding| {
                        binding == "cluster"
                            || binding.strip_prefix("graph.").is_some_and(|graph| {
                                graph == omnigraph_compiler::CATALOGUE_SCOPE
                                    || achieved_graphs.iter().any(|id| id == graph)
                            })
                    });
                    if bindings.is_empty() {
                        continue;
                    }
                }
                state
                    .applied_revision
                    .resources
                    .insert(address.clone(), resource);
                set_resource_status_applied(state, address);
            }
            _ => {}
        }
    }
    for graph in &achieved_graphs {
        let address = graph_address(graph);
        let digest = expected_state_graph_resource_digest(
            state,
            graph,
            &state.applied_revision.resources[&address],
        );
        state
            .applied_revision
            .resources
            .get_mut(&address)
            .unwrap()
            .digest = digest;
    }
    let achieved_resources = serde_json::to_value(&state.applied_revision.resources).unwrap();
    result.converged = result.graphs.values().all(GraphDeploymentResult::accepted)
        && achieved_resources == serde_json::to_value(&bundle.resources).unwrap();
    if achieved_resources != before_resources
        || state.applied_revision.graph_roots != pending.authorization.base.graph_roots
        || state.applied_revision.schema_contracts.as_ref()
            != Some(&pending.authorization.base.schema_contracts)
        || (result.converged
            && state.applied_revision.config_digest.as_deref() != Some(&bundle.config_digest))
    {
        state.applied_revision.result_revision = Some(
            state
                .applied_revision
                .result_revision
                .unwrap()
                .checked_add(1)
                .ok_or_else(|| refusal("revision_exhausted", "achieved revision exhausted"))?,
        );
    }
    state.applied_revision.config_digest = result.converged.then(|| bundle.config_digest.clone());
    result.result_revision = state.applied_revision.result_revision.unwrap();
    result.config_digest = state.applied_revision.config_digest.clone();
    if encoded_size(&result)? > pending.reserved_result_bytes {
        return Err(refusal(
            "deployment_reservation_exceeded",
            "terminal result exceeds its acceptance reservation",
        ));
    }
    state
        .deployment_results
        .as_mut()
        .unwrap()
        .push(result.clone());
    state.outstanding = None;
    if encoded_size(state)?.saturating_add(20) > pending.reserved_ledger_bytes {
        return Err(refusal(
            "deployment_reservation_exceeded",
            "terminal ledger exceeds its acceptance reservation",
        ));
    }
    seams::fail(&DEPLOYMENT_BEFORE_RESULT)?;
    replace(store, state, cas).await?;
    seams::fail(&DEPLOYMENT_AFTER_RESULT)?;
    Ok(result)
}

/// Exact achieved contracts for a runtime activation candidate. The caller
/// must bind all installed graph handles to this map before activation.
pub async fn applied_deployment_contracts(
    admission: &ClusterAdmission,
    result_revision: u64,
) -> Result<BTreeMap<String, omnigraph::db::SchemaContractDigest>, Diagnostic> {
    Ok(activation_state(admission, result_revision)
        .await?
        .0
        .applied_revision
        .schema_contracts
        .unwrap())
}

pub(crate) async fn activation_state(
    admission: &ClusterAdmission,
    result_revision: u64,
) -> Result<(ClusterState, String), Diagnostic> {
    admission.validate_deployment().await?;
    let store = admission.store();
    let (state, cas) = read_existing(&store).await?;
    admission.verify_ledger_stamp(&state)?;
    require_deployment_ledger(&state)?;
    if state.outstanding.is_some()
        || state.applied_revision.result_revision != Some(result_revision)
    {
        return Err(refusal(
            "activation_stale",
            "achieved revision changed while capturing activation contracts",
        ));
    }
    Ok((state, cas))
}

/// Reconcile only the original accepted invocation. Never resumes its schema
/// execution and never reads local desired configuration.
pub async fn reconcile_deployment(
    root: &str,
    id: &str,
    writers_stopped: bool,
    caller: &DeploymentCaller,
) -> Result<DeploymentLookup, Diagnostic> {
    reconcile_deployment_in_store(
        ClusterStore::for_storage_root(root)?,
        id,
        writers_stopped,
        caller,
    )
    .await
}

/// Reconcile one accepted invocation with the selected provider binding.
pub async fn reconcile_deployment_with_binding(
    binding: &omnigraph_storage::CapturedStorageBinding,
    id: &str,
    writers_stopped: bool,
    caller: &DeploymentCaller,
) -> Result<DeploymentLookup, Diagnostic> {
    reconcile_deployment_in_store(
        ClusterStore::for_storage_binding(binding)?,
        id,
        writers_stopped,
        caller,
    )
    .await
}

fn authorized_recovery_base<'a>(
    state: &'a ClusterState,
    policy: &AppliedPolicies,
    caller: &DeploymentCaller,
    id: &str,
) -> Result<&'a OutstandingDeployment, Diagnostic> {
    let pending = state
        .outstanding
        .as_ref()
        .ok_or_else(|| refusal("deployment_changed", "original outstanding record changed"))?;
    if pending.id != id
        || pending.authorization.base.result_revision
            != state.applied_revision.result_revision.unwrap()
        || pending.authorization.base.resource_digests != state_resource_digests(state)
        || Some(&pending.authorization.base.schema_contracts)
            != state.applied_revision.schema_contracts.as_ref()
        || pending.authorization.base.graph_roots != state.applied_revision.graph_roots
        || pending.authorization.policy_digests != policy.digests
    {
        return Err(refusal(
            "deployment_base_changed",
            "outstanding achieved authority changed",
        ));
    }
    authorize_recovery(policy, caller, pending)?;
    Ok(pending)
}

async fn settle_claimed_schema(
    target: (&ClusterState, &str),
    admission: &ClusterAdmission,
    policy: &AppliedPolicies,
    db: &Omnigraph,
    original: &PreparedSchemaApply,
    settlement: &PreparedSchemaSettlement,
    caller: &DeploymentCaller,
) -> Result<SchemaApplySettlement, Diagnostic> {
    let (state, graph) = target;
    let unknown = |error: omnigraph::error::OmniError| {
        refusal(
            "deployment_outcome_unknown",
            format!(
                "original deployment remains unresolved under admission {}: {error}",
                admission.lock_id()
            ),
        )
    };
    let inspect = async |db: &Omnigraph| {
        db.inspect_prepared_schema_settlement_as(original, settlement, caller.actor())
            .await
            .map_err(unknown)
    };
    let result = inspect(db).await?;
    if result != SchemaApplySettlement::Unknown {
        return Ok(result);
    }
    let mut claimed = None;
    if db
        .graph_manifest_version_of(ReadTarget::branch("main"))
        .await
        .map_err(unknown)?
        == original.base_manifest_version()
    {
        // The original can still consume its candidate. A claim either occupies
        // that version or follows the earlier winner. A schema drift discovered
        // during the claim can therefore be the original authorized publication.
        match claim_schema_graph(
            &admission.store(),
            state,
            graph,
            admission,
            policy,
            original.base_contract(),
        )
        .await
        {
            Ok(db) => claimed = Some(db),
            Err(error) if error.code == "applied_schema_drift" => {}
            Err(error) => return Err(error),
        }
    }
    let result = inspect(claimed.as_ref().unwrap_or(db)).await?;
    if result == SchemaApplySettlement::Unknown {
        return Err(refusal(
            "deployment_outcome_unknown",
            "protected publication evidence is unavailable",
        ));
    }
    Ok(result)
}

async fn reconcile_deployment_in_store(
    store: ClusterStore,
    id: &str,
    writers_stopped: bool,
    caller: &DeploymentCaller,
) -> Result<DeploymentLookup, Diagnostic> {
    let (before, _) = read_existing(&store).await?;
    require_deployment_ledger(&before)?;
    let preflight_policy = lookup_policies(&store, &before, caller, Some(id)).await?;
    let existing = lookup(&before, id)?;
    if !matches!(existing, DeploymentLookup::Outstanding { .. }) {
        return Ok(existing);
    }
    if !writers_stopped {
        return Err(refusal(
            "writers_stopped_required",
            "recovery requires --writers-stopped and settled prior graph/control I/O",
        ));
    }
    if let Some(pending) = before.outstanding.as_ref() {
        authorize_recovery(&preflight_policy, caller, pending)?;
    }
    let (admission, _) = Box::pin(admission::acquire_with_store_checked(
        &store,
        ClusterAdmissionPurpose::Reconcile {
            deployment_id: id.to_owned(),
        },
        async |state: &ClusterState, _: &str| {
            let policy = lookup_policies(&store, state, caller, Some(id)).await?;
            let pending = authorized_recovery_base(state, &policy, caller, id)?;
            let bundle = accepted_bundle(&store, pending, &store.canonical_root()?).await?;
            validate_pending_input(&store, state, pending, &bundle)
        },
    ))
    .await?
    .ok_or_else(|| {
        refusal(
            "state_missing",
            "cluster ledger disappeared before recovery admission; inspect the original cluster root and deployment ID",
        )
    })?;
    let (mut state, mut cas) = read_existing(&store).await?;
    admission.verify_ledger_stamp(&state)?;
    let policy = lookup_policies(&store, &state, caller, Some(id)).await?;
    let pending = authorized_recovery_base(&state, &policy, caller, id)?.clone();
    let bundle = accepted_bundle(&store, &pending, admission.canonical_root()).await?;
    validate_pending_input(&store, &state, &pending, &bundle)?;
    install_catalog_payloads(&store, &state, &bundle).await?;
    for (graph, entry) in pending.graphs {
        let result = if let Some(delete) = &entry.delete {
            if matches!(entry.state, GraphDeploymentState::Settled { .. }) {
                continue;
            }
            if store.applied_graph_root(&state, &graph)? != delete.root {
                return Err(refusal(
                    "cluster_graph_root_mismatch",
                    "graph deletion root differs from original authority",
                ));
            }
            // Before Started, a readable complete managed graph is still required.
            // Afterwards a partial root is expected and only durable root authority
            // can authorize completion; never recreate it to perform this check.
            if store
                .graph_root_exists(&delete.root)
                .await
                .map_err(|error| refusal("deployment_outcome_unknown", error.to_string()))?
            {
                let opened = if matches!(entry.state, GraphDeploymentState::NotStarted) {
                    open_graph_read_only(&store, &state, &graph, &policy).await
                } else {
                    // A partial purge need not have a complete recovery catalog.
                    // Still reject a readable foreign manifest before deleting it.
                    Omnigraph::open_read_only_with_storage(
                        &delete.root,
                        store.graph_storage(&delete.root).await?,
                    )
                    .await
                    .map_err(|error| refusal("graph_unavailable", error.to_string()))
                };
                match opened {
                    Ok(db) => {
                        let observed = db.schema_contract_digest();
                        let matches_authority =
                            if matches!(entry.state, GraphDeploymentState::NotStarted) {
                                observed == delete.contract
                            } else {
                                // A partial purge may remove newer manifests before old
                                // ones. An older schema of this lifetime is still owned
                                // by the accepted deletion; a replacement lifetime is not.
                                observed.schema_identity_domain
                                    == delete.contract.schema_identity_domain
                            };
                        if !matches_authority {
                            return Err(refusal(
                                "deployment_outcome_unknown",
                                "graph deletion root contains a foreign schema identity",
                            ));
                        }
                    }
                    Err(error) if matches!(entry.state, GraphDeploymentState::NotStarted) => {
                        return Err(error);
                    }
                    _ => {}
                }
            }
            let current = state
                .outstanding
                .as_mut()
                .unwrap()
                .graphs
                .get_mut(&graph)
                .unwrap();
            current.state = GraphDeploymentState::Started;
            current.recovery_executor = Some(caller.authority()?);
            cas = replace(&store, &mut state, &cas).await?;
            seams::fail(&DEPLOYMENT_AFTER_STARTED)?;
            complete_graph_deletion(&store, &graph, delete, id, &admission).await?;
            seams::fail(&DEPLOYMENT_AFTER_SCHEMA)?;
            GraphDeploymentResult::Deleted {
                contract: delete.contract.clone(),
            }
        } else {
            match entry.state {
                GraphDeploymentState::Settled { .. } => continue,
                GraphDeploymentState::NotStarted
                    if entry.create.is_none() && entry.intent.is_none() =>
                {
                    admission
                        .validate_graph_uri(&store.applied_graph_root(&state, &graph)?)
                        .await?;
                    let db = open_graph_read_only(&store, &state, &graph, &policy).await?;
                    let snapshot = db
                        .snapshot_of(ReadTarget::branch("main"))
                        .await
                        .map_err(|error| refusal("graph_unavailable", error.to_string()))?;
                    let observed = db.schema_contract_digest();
                    if pending.authorization.base.schema_contracts.get(&graph) != Some(&observed) {
                        return Err(refusal(
                            "deployment_outcome_unknown",
                            "graph identity changed before original catalog settlement",
                        ));
                    }
                    GraphDeploymentResult::QueryOnly {
                        graph_manifest_version: snapshot.graph_manifest_version(),
                        schema_digest: bundle.resources[&schema_address(&graph)].digest.clone(),
                    }
                }
                GraphDeploymentState::NotStarted => GraphDeploymentResult::NotAttempted,
                GraphDeploymentState::Started if entry.create.is_some() => {
                    state
                        .outstanding
                        .as_mut()
                        .unwrap()
                        .graphs
                        .get_mut(&graph)
                        .unwrap()
                        .recovery_executor = Some(caller.authority()?);
                    cas = replace(&store, &mut state, &cas).await?;
                    match Omnigraph::settle_prepared_graph_create_after_quiescence_with_storage(
                        entry.create.as_ref().unwrap(),
                        store
                            .graph_storage(entry.create.as_ref().unwrap().root())
                            .await?,
                    )
                    .await
                    .map_err(|error| refusal("deployment_outcome_unknown", error.to_string()))?
                    {
                        GraphCreateReconciliation::Created {
                            graph_manifest_version,
                            contract,
                        } => GraphDeploymentResult::Created {
                            graph_manifest_version,
                            contract,
                        },
                        GraphCreateReconciliation::Absent => GraphDeploymentResult::Refused {
                            code: "graph_not_created".into(),
                        },
                        GraphCreateReconciliation::Unknown => {
                            return Err(refusal(
                                "deployment_outcome_unknown",
                                "original graph creation cannot be proved from its exact genesis identity",
                            ));
                        }
                    }
                }
                GraphDeploymentState::Started => {
                    let original = entry.intent.as_ref().ok_or_else(|| {
                        refusal(
                            "invalid_state",
                            "query-only work cannot carry started graph effects",
                        )
                    })?;
                    admission
                        .validate_graph_uri(&store.applied_graph_root(&state, &graph)?)
                        .await?;
                    let db = open_graph_read_only(&store, &state, &graph, &policy).await?;
                    // Persist one settlement identity before its first invocation.
                    // Later operators adopt it, preserving its authored receipt.
                    let settlement = match entry.settlement {
                    Some(settlement) => settlement,
                    None => db
                        .prepare_schema_settlement_as(original, caller.actor())
                        .await
                        .map_err(|error| {
                            refusal(
                                "deployment_outcome_unknown",
                                format!("could not prepare original settlement evidence under admission {}: {error}", admission.lock_id()),
                            )
                        })?,
                };
                    let current = state
                        .outstanding
                        .as_mut()
                        .unwrap()
                        .graphs
                        .get_mut(&graph)
                        .unwrap();
                    current.settlement = Some(settlement.clone());
                    current.recovery_executor = Some(caller.authority()?);
                    cas = replace(&store, &mut state, &cas).await?;
                    seams::fail(&DEPLOYMENT_AFTER_SETTLEMENT_INTENT)?;
                    let result = settle_claimed_schema(
                        (&state, &graph),
                        &admission,
                        &policy,
                        &db,
                        original,
                        &settlement,
                        caller,
                    )
                    .await?;
                    GraphDeploymentResult::Schema { result }
                }
            }
        };
        state
            .outstanding
            .as_mut()
            .unwrap()
            .graphs
            .get_mut(&graph)
            .unwrap()
            .state = GraphDeploymentState::Settled {
            result: Box::new(result),
        };
        cas = replace(&store, &mut state, &cas).await?;
    }
    let result = finish(&store, &mut state, &cas, &bundle).await?;
    // Exact publication is not a proof that all accepted native/control I/O
    // has stopped. Retain admission until explicit operator quiescence/unlock.
    drop(admission);
    Ok(DeploymentLookup::Complete { result })
}
