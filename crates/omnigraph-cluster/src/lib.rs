//! The cluster control plane: desired configuration, the deployment ledger,
//! plan and apply, exact recovery and the immutable serving snapshot a server
//! boots from. It executes no row query or mutation.

// The cluster state-machine tests compose several large async futures; rustc
// needs the wider layout-query budget while building the lib-test harness
// (with or without failpoints). Production builds keep the default.
#![cfg_attr(test, recursion_limit = "256")]

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self};
use std::path::{Path, PathBuf};

use omnigraph::db::{Omnigraph, ReadTarget};
use omnigraph_compiler::SchemaMigrationPlan;
use omnigraph_compiler::build_catalog;
use omnigraph_compiler::query::ast::QueryFile;
use omnigraph_compiler::query::parser::parse_query;
use omnigraph_compiler::query::typecheck::typecheck_query_decl;
use omnigraph_compiler::schema::parser::parse_schema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use ulid::Ulid;

pub mod seams;
#[cfg(any(test, feature = "test-util"))]
pub mod test_support;

mod admission;
mod authorization;
mod config;
mod deployment;
mod diff;
mod graph_id;
mod graph_read;
mod lease;
mod operations;
mod policy_analysis;
mod policy_binding;
mod serve;
mod state_lock;
mod store;
mod types;
pub use lease::{LeaseFence, LeaseFenced};
/// The lease protocol's parts, for deterministic simulation of an owner's
/// death and a successor's takeover.
#[cfg(any(test, feature = "test-util"))]
pub mod lease_protocol {
    pub use crate::lease::{LeaseKeeper, Watch, lease_dir, watch_and_claim};
    pub use crate::state_lock::leased_lock_record;
}
pub use admission::{
    ClusterAdmission, ClusterAdmissionPurpose, DirectGraphAdmissions, OperationsLock,
    OperationsUpdate, acquire_cluster_admission, acquire_graph_admission,
    acquire_graph_admission_with_binding, canonical_graph_uri,
};
pub use authorization::{
    AuthorizedEffect, AuthorizedPlanOutput, IdentityAuthorization, PlanAuthorization,
    PlanReadAuthorization, PolicyAuthorizationCheck, authorize_apply_plan, authorize_plan_read,
};
use config::{
    QueriesDecl, graph_address, load_desired, observe_declared_graphs, parse_cluster_config,
    schema_address, state_resource_digests, validate_cluster_header,
};
pub use deployment::*;
use diff::{ResourceKind, compute_blast_radius, resource_kind};
pub use graph_id::{GRAPH_ID_MAX_LEN, graph_id_violation};
pub use graph_read::GraphReadAuthority;
pub use operations::{
    AdmissionRefusal, AdmissionScope, Admitted, CLUSTER_OPERATIONS_FILE, CancellationOutcome,
    CancellationRequest, KindStates, MAX_CANCELLATION_ACTOR_BYTES, MAX_OPERATION_BYTES,
    MAX_OUTCOME_DETAIL_BYTES, MAX_TABLE_OUTCOMES, MAX_TERMINAL_OPERATIONS,
    MAX_TERMINAL_OPERATIONS_BYTES, MAX_UNRESOLVED_OPERATIONS, Operation, OperationKind,
    OperationOutcome, OperationRecord, OperationRequest, OperationState, OperationTimings,
    OperationWrite, OptimizeOptions, OptimizeOutcome, OptimizeState, Resolution,
    ResolutionProgress, TableOutcome, TailOutcome, canonical_operation_id, new_operation_id,
    operation_id_time_ms, operation_request_digest, truncate_detail,
};
#[cfg(any(test, feature = "test-util"))]
pub use serve::read_serving_snapshot_with_display_root;
pub use serve::{
    AdmittedServingSnapshot, ClusterGraphLocation, RootBoundServingSnapshot, ServingBlockedGraph,
    ServingGraph, ServingPolicy, ServingQuery, ServingSnapshot, acquire_serving_admission,
    admit_serving_snapshot, admit_serving_snapshot_over, cluster_graph_for_graph_binding,
    cluster_graph_ids, cluster_graph_ids_with_binding, cluster_root_for_graph_binding,
    cluster_root_for_graph_uri, read_deployment_serving_snapshot, read_root_bound_serving_snapshot,
    read_root_bound_serving_snapshot_from_storage, read_serving_snapshot,
    read_serving_snapshot_from_storage, read_serving_snapshot_with_binding,
    resolve_graph_storage_uri, resolve_graph_storage_uri_with_binding,
};
use store::ClusterStore;
pub use types::*;

pub const CLUSTER_CONFIG_FILE: &str = "cluster.yaml";
pub const CLUSTER_GRAPHS_DIR: &str = "graphs";
pub const CLUSTER_STATE_DIR: &str = "__cluster";
pub const CLUSTER_STATE_FILE: &str = "__cluster/state.json";
pub const CLUSTER_LOCK_FILE: &str = "__cluster/lock.json";
pub const CLUSTER_RESOURCES_DIR: &str = "__cluster/resources";
pub const CLUSTER_RECOVERIES_DIR: &str = "__cluster/recoveries";

/// The store for a load outcome: the declared `storage:` root when present,
/// the config directory itself otherwise. A bad root is a loud error.
fn store_for(config_dir: &Path, storage_root: Option<&str>) -> Result<ClusterStore, Diagnostic> {
    match storage_root {
        Some(root) => ClusterStore::for_storage_root(root),
        None => ClusterStore::for_config_dir(config_dir),
    }
}

/// The root a store is selected at, as written: the declared `storage:` text,
/// else the config directory. A report about a root no store could be opened
/// at names it by this text.
fn raw_store_root(config_dir: &Path, storage_root: Option<&str>) -> String {
    storage_root.map(str::to_owned).unwrap_or_else(|| {
        std::path::absolute(config_dir)
            .unwrap_or_else(|_| config_dir.to_path_buf())
            .to_string_lossy()
            .into_owned()
    })
}

/// The store and the observations of a report: the refusal of a root joins
/// `diagnostics`, and the report then carries the raw root with no store.
fn open_store(
    selected: Result<ClusterStore, Diagnostic>,
    raw_root: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> (Option<ClusterStore>, StateObservations) {
    match selected {
        Ok(store) => {
            let observations = store.observations();
            (Some(store), observations)
        }
        Err(diagnostic) => {
            diagnostics.push(diagnostic);
            (None, StateObservations::unread(raw_root))
        }
    }
}

/// The `storage:` root a parsed config declares, if any.
fn parsed_storage_root(raw: Option<&RawClusterConfig>) -> Option<&str> {
    raw.and_then(|raw| raw.storage.as_deref())
        .map(str::trim)
        .filter(|root| !root.is_empty())
}

fn store_for_parsed_config(
    config_dir: &Path,
    raw: Option<&RawClusterConfig>,
) -> Result<ClusterStore, Diagnostic> {
    store_for(config_dir, parsed_storage_root(raw))
}

pub fn validate_config_dir(config_dir: impl AsRef<Path>) -> ValidateOutput {
    let config::CapturedDesired {
        mut outcome,
        sources,
    } = config::capture_desired_source(config_dir.as_ref());
    if !has_errors(&outcome.diagnostics)
        && let Some(desired) = &outcome.desired
    {
        let mut remaining = deployment::MAX_BUNDLE_BYTES;
        let inputs = desired.policy_bindings.iter().map(|(address, bindings)| {
            let source = desired
                .resource_digests
                .get(address)
                .and_then(|digest| sources.get(digest));
            (address, bindings.as_slice(), source.map(AsRef::as_ref))
        });
        for (address, bindings, source) in inputs.clone() {
            policy_analysis::analyze(
                address,
                bindings,
                source,
                &mut remaining,
                &mut outcome.diagnostics,
            );
        }
        if let Err(diagnostic) = policy_analysis::enforce(
            inputs.map(|(_, bindings, source)| (bindings, source)),
            None,
            &BTreeSet::new(),
        ) {
            outcome.diagnostics.push(diagnostic);
        }
    }
    // This release intentionally tightens the historical permissive URI
    // behavior. Keep the notice on the validate surface (rather than every
    // plan/apply invocation): a valid graph with no bases must make its
    // effective default-Deny posture visible before an operator upgrades a
    // workload that previously supplied external references.
    if !has_errors(&outcome.diagnostics) {
        let denied_graphs = outcome
            .desired
            .as_ref()
            .map(|desired| {
                desired
                    .graphs
                    .iter()
                    .filter(|graph| {
                        matches!(
                            &graph.external_blob_policy,
                            omnigraph::ExternalBlobPolicy::Deny
                        )
                    })
                    .map(|graph| graph.id.clone())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        for graph_id in denied_graphs {
            outcome.diagnostics.push(Diagnostic::warning(
                "external_blob_ingress_default_deny",
                format!("graphs.{graph_id}.external_blobs"),
                "effective policy is deny: new external Blob URI references will be rejected; existing stored references remain readable",
            ));
        }
    }
    let (resource_digests, resources, dependencies) = match outcome.desired {
        Some(desired) => (
            desired.resource_digests,
            desired.resources,
            desired.dependencies,
        ),
        None => (BTreeMap::new(), Vec::new(), Vec::new()),
    };
    let ok = !has_errors(&outcome.diagnostics);

    ValidateOutput {
        ok,
        config_dir: display_path(&outcome.config_dir),
        config_file: display_path(&outcome.config_file),
        resource_digests,
        resources,
        dependencies,
        diagnostics: outcome.diagnostics,
    }
}

/// Observe a deployment without taking writer admission or reserving effects.
pub async fn plan_config_dir(config_dir: impl AsRef<Path>) -> PlanOutput {
    plan_config_dir_as(config_dir, None).await
}

/// Plan with the storage owner's selected actor. Apply always revalidates.
pub async fn plan_config_dir_as(config_dir: impl AsRef<Path>, actor: Option<String>) -> PlanOutput {
    Box::pin(plan_config_dir_impl(
        config_dir.as_ref(),
        actor,
        None,
        &mut None,
        None,
        None,
    ))
    .await
}

/// Plan source files against a separately selected direct storage root.
/// The source's optional storage declaration is an equality assertion only.
pub async fn plan_config_dir_at_root_as(
    config_dir: impl AsRef<Path>,
    root: &str,
    actor: Option<String>,
) -> PlanOutput {
    Box::pin(plan_config_dir_impl(
        config_dir.as_ref(),
        actor,
        None,
        &mut None,
        Some(root),
        None,
    ))
    .await
}

/// Plan source against a target with provider authority already captured.
pub async fn plan_config_dir_with_binding_as(
    config_dir: impl AsRef<Path>,
    binding: &omnigraph_storage::CapturedStorageBinding,
    actor: Option<String>,
) -> PlanOutput {
    Box::pin(plan_config_dir_impl(
        config_dir.as_ref(),
        actor,
        None,
        &mut None,
        Some(binding.uri()),
        Some(binding),
    ))
    .await
}

/// Plan using the current applied policy for an already authenticated actor.
pub async fn plan_config_dir_authorized(
    config_dir: impl AsRef<Path>,
    identity: &IdentityAuthorization,
) -> AuthorizedPlanOutput {
    let mut authorization = None;
    let plan = Box::pin(plan_config_dir_impl(
        config_dir.as_ref(),
        None,
        Some(identity),
        &mut authorization,
        None,
        None,
    ))
    .await;
    AuthorizedPlanOutput {
        plan,
        authorization,
    }
}

async fn plan_config_dir_impl(
    config_dir: &Path,
    actor: Option<String>,
    identity: Option<&IdentityAuthorization>,
    authorization: &mut Option<PlanAuthorization>,
    selected_root: Option<&str>,
    binding: Option<&omnigraph_storage::CapturedStorageBinding>,
) -> PlanOutput {
    let authority = LedgerAuthority::Observed;
    let captured = match selected_root {
        Some(root) => config::capture_desired_at_root(config_dir, root),
        None => config::capture_desired(config_dir),
    };
    let outcome = captured.outcome;
    let mut diagnostics = outcome.diagnostics;
    let storage_root = outcome
        .desired
        .as_ref()
        .and_then(|desired| desired.storage_root.clone());
    let selected_store = match binding {
        Some(binding) => ClusterStore::for_storage_binding(binding),
        None => store_for(&outcome.config_dir, storage_root.as_deref()),
    };
    let raw_root = binding.map_or_else(
        || raw_store_root(&outcome.config_dir, storage_root.as_deref()),
        |binding| binding.uri().to_owned(),
    );
    let (backend, mut observations) = open_store(selected_store, &raw_root, &mut diagnostics);

    let Some(desired) = outcome.desired else {
        return PlanOutput {
            ok: false,
            authority,
            config_dir: display_path(&outcome.config_dir),
            desired_revision: DesiredRevision {
                config_digest: None,
            },
            input_digest: None,
            resource_digests: BTreeMap::new(),
            dependencies: Vec::new(),
            state_observations: observations,
            changes: Vec::new(),
            blast_radius: Vec::new(),
            diagnostics,
        };
    };

    let backend = match backend {
        Some(backend) if !has_errors(&diagnostics) => backend,
        _ => {
            return PlanOutput {
                ok: false,
                authority,
                config_dir: display_path(&desired.config_dir),
                desired_revision: DesiredRevision {
                    config_digest: Some(desired.config_digest),
                },
                input_digest: None,
                resource_digests: desired.resource_digests,
                dependencies: desired.dependencies,
                state_observations: observations,
                changes: Vec::new(),
                blast_radius: Vec::new(),
                diagnostics,
            };
        }
    };

    backend
        .observe_lock(&mut observations, &mut diagnostics)
        .await;

    // Plan reports pending recovery without executing it.
    warn_pending_recovery_sidecars(&backend, &mut diagnostics).await;

    let mut prior_state: Option<ClusterState> = None;
    let mut prior_cas = None;
    if !has_errors(&diagnostics) {
        match backend.read_state(&mut observations).await {
            Ok(snapshot) => {
                prior_cas = snapshot.state_cas;
                if let Some(state) = snapshot.state {
                    prior_state = Some(state);
                }
            }
            Err(diagnostic) => diagnostics.push(diagnostic),
        }
    }

    let bundle = capture_desired_deployment(&desired, captured.sources, None);
    let input_digest = bundle
        .as_ref()
        .ok()
        .and_then(|bundle| bundle.input_digest().ok());
    let mut changes = if has_errors(&diagnostics) {
        Vec::new()
    } else if let Ok(bundle) = &bundle {
        crate::diff::diff_state_resources(
            &prior_state
                .as_ref()
                .map(|state| state.applied_revision.resources.clone())
                .unwrap_or_default(),
            &bundle.resources,
        )
    } else {
        Vec::new()
    };
    // The same deployment scope rules govern previews and execution. A refused scope
    // is wholly pre-effect; no approval artifact can authorize a removed path.
    let scope_error = prior_state.as_ref().and_then(|state| {
        if state.version < 2 {
            return Some(Diagnostic::error(
                "ledger_upgrade_required",
                CLUSTER_STATE_FILE,
                "convert the stopped v1 ledger to v2 for read-only deployment planning",
            ));
        }
        match &bundle {
            Ok(bundle) => preview_deployment_scope(state, bundle).err(),
            Err(error) => Some(error.clone()),
        }
    });
    if let Err(error) = annotate_plan_changes(
        &backend,
        prior_state.as_ref(),
        &mut changes,
        scope_error.as_ref(),
    ) {
        diagnostics.push(error);
    }
    if let Some(error) = scope_error {
        diagnostics.push(error);
    }

    let snapshot = store::StateSnapshot {
        state: prior_state,
        state_cas: prior_cas,
        version_token: None,
    };

    if !has_errors(&diagnostics) {
        if let (Some(identity), Ok(captured)) = (identity, &bundle) {
            match authorization::authorize_candidate(
                &backend, &desired, captured, &snapshot, &changes, identity,
            )
            .await
            {
                Ok((evidence, _)) => *authorization = Some(evidence),
                Err(diagnostic) => {
                    diagnostics.push(diagnostic);
                    changes.clear();
                }
            }
        }
    }

    if !has_errors(&diagnostics) {
        let caller = match identity {
            Some(identity) => DeploymentCaller::AuthenticatedIdentity(identity.clone()),
            None => DeploymentCaller::storage_owner(actor),
        };
        let preflight = match bundle {
            Ok(bundle) => preflight_deployment_at(
                &bundle,
                &caller,
                snapshot,
                &backend,
                Some(&mut diagnostics),
            )
            .await
            .inspect(|_| policy_analysis::captured(&bundle, &mut diagnostics)),
            Err(error) => Err(error),
        };
        match preflight {
            Ok(migrations) => {
                for change in &mut changes {
                    if let ResourceKind::Schema(graph_id) = resource_kind(&change.resource) {
                        change.migration = migrations.get(&graph_id).cloned();
                    }
                }
            }
            Err(error) => {
                for change in &mut changes {
                    change.disposition = Some(ApplyDisposition::Blocked);
                    change.reason = Some(error.code.clone());
                }
                diagnostics.push(error);
            }
        }
    }

    let blast_radius = compute_blast_radius(&changes, &desired.dependencies);
    let ok = !has_errors(&diagnostics);
    if !ok {
        *authorization = None;
    }

    PlanOutput {
        ok,
        authority,
        config_dir: display_path(&desired.config_dir),
        desired_revision: DesiredRevision {
            config_digest: Some(desired.config_digest),
        },
        input_digest,
        resource_digests: desired.resource_digests,
        dependencies: desired.dependencies,
        state_observations: observations,
        changes,
        blast_radius,
        diagnostics,
    }
}

pub async fn status_config_dir(config_dir: impl AsRef<Path>) -> StatusOutput {
    let parsed = parse_cluster_config(config_dir.as_ref());
    let mut diagnostics = parsed.diagnostics;
    let raw_root = raw_store_root(&parsed.config_dir, parsed_storage_root(parsed.raw.as_ref()));
    let (backend, mut observations) = open_store(
        store_for_parsed_config(&parsed.config_dir, parsed.raw.as_ref()),
        &raw_root,
        &mut diagnostics,
    );
    if let Some(backend) = &backend {
        backend
            .observe_lock(&mut observations, &mut diagnostics)
            .await;
        warn_pending_recovery_sidecars(backend, &mut diagnostics).await;
    }

    let mut resource_digests = BTreeMap::new();
    let mut resource_statuses = BTreeMap::new();
    let mut state_observation_records = BTreeMap::new();

    if let Some(raw) = parsed.raw.as_ref() {
        let _settings = validate_cluster_header(raw, &mut diagnostics);
        if let (Some(backend), false) = (&backend, has_errors(&diagnostics)) {
            match backend.read_state(&mut observations).await {
                Ok(snapshot) => {
                    if let Some(state) = snapshot.state {
                        // Read-only point-in-time catalog check: report the
                        // findings as diagnostics. Status never rewrites the
                        // achieved revision or adopts observed graph state.
                        for (address, finding) in verify_catalog_payloads(backend, &state).await {
                            diagnostics.push(payload_finding_diagnostic(&address, &finding));
                        }
                        resource_digests = state_resource_digests(&state);
                        resource_statuses = state.resource_statuses;
                        state_observation_records = state.observations;
                    } else {
                        diagnostics.push(Diagnostic::warning(
                            "state_missing",
                            CLUSTER_STATE_FILE,
                            "state.json is missing; no applied cluster revision has been recorded",
                        ));
                    }
                }
                Err(diagnostic) => diagnostics.push(diagnostic),
            }
        }
    }

    StatusOutput {
        ok: !has_errors(&diagnostics),
        config_dir: display_path(&parsed.config_dir),
        state_observations: observations,
        resource_digests,
        resource_statuses,
        observations: state_observation_records,
        diagnostics,
    }
}

pub async fn force_unlock_config_dir(
    config_dir: impl AsRef<Path>,
    lock_id: impl AsRef<str>,
) -> ForceUnlockOutput {
    let parsed = parse_cluster_config(config_dir.as_ref());
    let mut diagnostics = parsed.diagnostics;
    let raw_root = raw_store_root(&parsed.config_dir, parsed_storage_root(parsed.raw.as_ref()));
    let (backend, mut observations) = open_store(
        store_for_parsed_config(&parsed.config_dir, parsed.raw.as_ref()),
        &raw_root,
        &mut diagnostics,
    );
    let mut lock_removed = false;

    if let Some(raw) = parsed.raw.as_ref() {
        let _settings = validate_cluster_header(raw, &mut diagnostics);
        if let (Some(backend), false) = (&backend, has_errors(&diagnostics)) {
            match backend
                .force_unlock(lock_id.as_ref(), &mut observations)
                .await
            {
                Ok(()) => lock_removed = true,
                Err(diagnostic) => diagnostics.push(diagnostic),
            }
        }
    }

    ForceUnlockOutput {
        ok: !has_errors(&diagnostics),
        config_dir: display_path(&parsed.config_dir),
        state_observations: observations,
        lock_removed,
        diagnostics,
    }
}

/// Inspect the current catalog and graph observations without changing authority.
/// The ledger bytes, revision and ownership lock remain untouched.
pub async fn observe_config_dir(config_dir: impl AsRef<Path>) -> StateSyncOutput {
    observe_desired(load_desired(config_dir.as_ref()), None).await
}

/// Observe the selected direct root using local source solely as desired input.
pub async fn observe_config_dir_at_root(
    config_dir: impl AsRef<Path>,
    root: &str,
) -> StateSyncOutput {
    observe_desired(
        config::capture_desired_at_root(config_dir.as_ref(), root).outcome,
        None,
    )
    .await
}

/// Observe the selected root using its captured provider authority.
pub async fn observe_config_dir_with_binding(
    config_dir: impl AsRef<Path>,
    binding: &omnigraph_storage::CapturedStorageBinding,
) -> StateSyncOutput {
    observe_desired(
        config::capture_desired_at_root(config_dir.as_ref(), binding.uri()).outcome,
        Some(binding),
    )
    .await
}

async fn observe_desired(
    outcome: LoadOutcome,
    binding: Option<&omnigraph_storage::CapturedStorageBinding>,
) -> StateSyncOutput {
    let mut diagnostics = outcome.diagnostics;
    let source_store = || {
        store_for(
            &outcome.config_dir,
            outcome
                .desired
                .as_ref()
                .and_then(|desired| desired.storage_root.as_deref()),
        )
    };
    let raw_root = binding.map_or_else(
        || {
            raw_store_root(
                &outcome.config_dir,
                outcome
                    .desired
                    .as_ref()
                    .and_then(|desired| desired.storage_root.as_deref()),
            )
        },
        |binding| binding.uri().to_owned(),
    );
    let (backend, mut observations) = open_store(
        binding
            .map(ClusterStore::for_storage_binding)
            .unwrap_or_else(source_store),
        &raw_root,
        &mut diagnostics,
    );
    if let (Some(backend), false) = (&backend, has_errors(&diagnostics)) {
        backend
            .observe_lock(&mut observations, &mut diagnostics)
            .await;
        warn_pending_recovery_sidecars(backend, &mut diagnostics).await;
    }
    let mut state = match backend.as_ref().filter(|_| !has_errors(&diagnostics)) {
        None => None,
        Some(backend) => match backend.read_state(&mut observations).await {
            Ok(snapshot) => match snapshot.state {
                Some(state) if state.version >= 2 => Some(state),
                Some(_) => {
                    diagnostics.push(Diagnostic::error(
                        "ledger_upgrade_required",
                        CLUSTER_STATE_FILE,
                        "convert the stopped v1 ledger to v2 for read-only graph observation",
                    ));
                    None
                }
                None => {
                    diagnostics.push(Diagnostic::error(
                        "state_missing",
                        CLUSTER_STATE_FILE,
                        "no applied cluster state; run `cluster apply` first",
                    ));
                    None
                }
            },
            Err(diagnostic) => {
                diagnostics.push(diagnostic);
                None
            }
        },
    };
    if let (Some(state), Some(backend)) = (state.as_mut(), backend.as_ref()) {
        if validate_state_graph_resource_digests(state, &mut diagnostics) {
            for (address, finding) in verify_catalog_payloads(backend, state).await {
                diagnostics.push(payload_finding_diagnostic(&address, &finding));
                let (status, code, message) = match finding {
                    PayloadFinding::Missing => (
                        ResourceLifecycleStatus::Drifted,
                        "payload_missing",
                        "catalog payload blob is missing".to_owned(),
                    ),
                    PayloadFinding::Mismatch { .. } => (
                        ResourceLifecycleStatus::Drifted,
                        "payload_mismatch",
                        "catalog payload does not match its recorded digest".to_owned(),
                    ),
                    PayloadFinding::ReadError(error) => {
                        (ResourceLifecycleStatus::Error, "payload_read_error", error)
                    }
                };
                set_resource_status(state, &address, status, code, &message);
            }
            if let Some(desired) = outcome.desired {
                if observe_declared_graphs(&desired, backend, state).await > 0 {
                    diagnostics.push(Diagnostic::error(
                        "graph_observation_error",
                        CLUSTER_GRAPHS_DIR,
                        "one or more graph observations failed",
                    ));
                }
            }
        }
    }
    StateSyncOutput {
        ok: !has_errors(&diagnostics),
        operation: StateSyncOperation::Observe,
        authority: LedgerAuthority::Observed,
        config_dir: display_path(&outcome.config_dir),
        state_observations: observations,
        resource_digests: state
            .as_ref()
            .map(state_resource_digests)
            .unwrap_or_default(),
        resource_statuses: state
            .as_ref()
            .map(|state| state.resource_statuses.clone())
            .unwrap_or_default(),
        observations: state.map(|state| state.observations).unwrap_or_default(),
        diagnostics,
    }
}

async fn warn_pending_recovery_sidecars(backend: &ClusterStore, diagnostics: &mut Vec<Diagnostic>) {
    for location in backend.list_recovery_sidecar_locations(diagnostics).await {
        diagnostics.push(Diagnostic::warning("legacy_recovery_pending", location, "legacy recovery evidence must be resolved before explicit ledger conversion; this build never sweeps or adopts it"));
    }
}

#[derive(Debug, PartialEq, Eq)]
enum PayloadFinding {
    Missing,
    Mismatch { actual_digest: String },
    ReadError(String),
}

/// Verify every catalog-backed resource digest in state against its
/// content-addressed blob under `__cluster/resources/`. Graph, schema, and
/// unknown addresses have no payloads and are skipped. Read-only; findings
/// are deterministic (BTreeMap order). Payloads are small (queries, policy
/// bundles), so a full digest re-hash is cheap.
async fn verify_catalog_payloads(
    backend: &ClusterStore,
    state: &ClusterState,
) -> Vec<(String, PayloadFinding)> {
    let mut findings = Vec::new();
    for (address, resource) in &state.applied_revision.resources {
        let kind = resource_kind(address);
        if ClusterStore::payload_relative(&kind, &resource.digest).is_none() {
            continue;
        }
        match backend.read_payload(&kind, &resource.digest).await {
            Ok(Some(text)) => {
                let actual_digest = sha256_hex(text.as_bytes());
                if actual_digest != resource.digest {
                    findings.push((address.clone(), PayloadFinding::Mismatch { actual_digest }));
                }
            }
            Ok(None) => findings.push((address.clone(), PayloadFinding::Missing)),
            Err(err) => {
                findings.push((
                    address.clone(),
                    PayloadFinding::ReadError(format!("could not read catalog payload: {err}")),
                ));
            }
        }
    }
    findings
}

fn payload_finding_diagnostic(address: &str, finding: &PayloadFinding) -> Diagnostic {
    match finding {
        PayloadFinding::Missing => Diagnostic::warning(
            "catalog_payload_missing",
            address,
            "catalog payload blob is missing; restore the authoritative payload matching its recorded digest",
        ),
        PayloadFinding::Mismatch { actual_digest } => Diagnostic::warning(
            "catalog_payload_mismatch",
            address,
            format!(
                "catalog payload blob does not match the recorded digest (actual sha256:{actual_digest}); restore the authoritative payload matching its recorded digest"
            ),
        ),
        // An unverifiable blob must not report healthy.
        PayloadFinding::ReadError(error) => {
            Diagnostic::error("catalog_payload_read_error", address, error.clone())
        }
    }
}

/// Write one content-addressed payload blob. Idempotent: an existing
/// digest-named file is trusted as-is. The digest re-check is the apply-side
/// TOCTOU detector — the source file changing between `load_desired` and the
/// payload write must fail loudly, never publish mismatched content.
fn duplicate_key_diagnostics(text: &str) -> Vec<Diagnostic> {
    #[derive(Debug)]
    struct Frame {
        indent: isize,
        path: String,
        keys: BTreeSet<String>,
    }

    let mut diagnostics = Vec::new();
    let mut stack = vec![Frame {
        indent: -1,
        path: String::new(),
        keys: BTreeSet::new(),
    }];

    for (line_idx, line) in text.lines().enumerate() {
        let line_without_comment = strip_comment(line);
        if line_without_comment.trim().is_empty() {
            continue;
        }
        let indent = line_without_comment
            .chars()
            .take_while(|ch| *ch == ' ')
            .count() as isize;
        let trimmed = line_without_comment.trim_start();
        let trimmed = if trimmed == "-" || trimmed.starts_with("- ") {
            while stack.last().is_some_and(|frame| indent <= frame.indent) {
                stack.pop();
            }
            let parent = stack.last().expect("root frame is always present");
            let item_path = if parent.path.is_empty() {
                "[]".to_string()
            } else {
                format!("{}[]", parent.path)
            };
            stack.push(Frame {
                indent,
                path: item_path,
                keys: BTreeSet::new(),
            });
            let item = trimmed.strip_prefix('-').unwrap().trim_start();
            if item.is_empty() {
                continue;
            }
            item
        } else {
            while stack.last().is_some_and(|frame| indent <= frame.indent) {
                stack.pop();
            }
            trimmed
        };
        let Some((raw_key, raw_value)) = trimmed.split_once(':') else {
            continue;
        };
        let key = raw_key.trim();
        if key.is_empty() || key.starts_with('{') || key.starts_with('[') {
            continue;
        }

        let parent = stack.last_mut().expect("root frame is always present");
        let full_path = if parent.path.is_empty() {
            key.to_string()
        } else {
            format!("{}.{}", parent.path, key)
        };
        if !parent.keys.insert(key.to_string()) {
            diagnostics.push(Diagnostic::error(
                "duplicate_yaml_key",
                full_path.clone(),
                format!("duplicate YAML key `{key}` on line {}", line_idx + 1),
            ));
        }
        if raw_value.trim().is_empty() {
            stack.push(Frame {
                indent,
                path: full_path,
                keys: BTreeSet::new(),
            });
        }
    }

    diagnostics
}

fn strip_comment(line: &str) -> String {
    let mut in_single_quote = false;
    let mut in_double_quote = false;
    let mut escaped = false;

    for (idx, ch) in line.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        match ch {
            '\\' if in_double_quote => escaped = true,
            '\'' if !in_double_quote => in_single_quote = !in_single_quote,
            '"' if !in_single_quote => in_double_quote = !in_double_quote,
            '#' if !in_single_quote && !in_double_quote => return line[..idx].to_string(),
            _ => {}
        }
    }

    line.to_string()
}

fn state_query_digests_for_graph(state: &ClusterState, graph_id: &str) -> BTreeMap<String, String> {
    let prefix = format!("query.{graph_id}.");
    state
        .applied_revision
        .resources
        .iter()
        .filter_map(|(address, resource)| {
            address
                .strip_prefix(&prefix)
                .map(|name| (name.to_string(), resource.digest.clone()))
        })
        .collect()
}

fn state_graph_embedding_provider(state: &ClusterState, graph_id: &str) -> Option<String> {
    state
        .applied_revision
        .resources
        .get(&graph_address(graph_id))
        .and_then(|resource| resource.embedding_provider.clone())
}

fn state_graph_external_blob_policy(
    state: &ClusterState,
    graph_id: &str,
) -> omnigraph::ExternalBlobPolicy {
    state
        .applied_revision
        .resources
        .get(&graph_address(graph_id))
        .and_then(|resource| resource.external_blob_policy.clone())
        .unwrap_or_default()
}

fn expected_state_graph_resource_digest(
    state: &ClusterState,
    graph_id: &str,
    graph_resource: &StateResource,
) -> String {
    let schema_digest = state
        .applied_revision
        .resources
        .get(&schema_address(graph_id))
        .map(|resource| resource.digest.clone());
    let query_digests = state_query_digests_for_graph(state, graph_id);
    let embedding_provider_digest =
        state_embedding_provider_digest(state, graph_resource.embedding_provider.as_deref());
    // Historical state predates this field. Absence therefore has exactly the
    // old/default Deny meaning, rather than becoming an unbound wildcard.
    let external_blob_policy = graph_resource
        .external_blob_policy
        .as_ref()
        .cloned()
        .unwrap_or_default();
    graph_digest_with_external_blob_policy(
        graph_id,
        schema_digest.as_ref(),
        Some(&query_digests),
        graph_resource.embedding_provider.as_deref(),
        embedding_provider_digest.as_ref(),
        &external_blob_policy,
    )
}

fn validate_state_graph_resource_digests(
    state: &ClusterState,
    diagnostics: &mut Vec<Diagnostic>,
) -> bool {
    let before = count_errors(diagnostics);
    for (address, resource) in &state.applied_revision.resources {
        let ResourceKind::Graph(graph_id) = resource_kind(address) else {
            continue;
        };
        if expected_state_graph_resource_digest(state, &graph_id, resource) != resource.digest {
            diagnostics.push(Diagnostic::error(
                "external_blob_policy_digest_mismatch",
                address.clone(),
                "the applied graph resource metadata is not bound by its composite digest; restore the cluster state ledger from a trusted copy before retrying",
            ));
        }
    }
    count_errors(diagnostics) == before
}

fn persisted_external_blob_policy(
    policy: &omnigraph::ExternalBlobPolicy,
) -> Option<omnigraph::ExternalBlobPolicy> {
    (!matches!(policy, omnigraph::ExternalBlobPolicy::Deny)).then(|| policy.clone())
}

fn state_embedding_provider_digest(
    state: &ClusterState,
    embedding_provider: Option<&str>,
) -> Option<String> {
    embedding_provider
        .and_then(|address| state.applied_revision.resources.get(address))
        .map(|resource| resource.digest.clone())
}

fn set_resource_status_applied(state: &mut ClusterState, address: &str) {
    state.resource_statuses.insert(
        address.to_string(),
        ResourceStatusRecord {
            status: ResourceLifecycleStatus::Applied,
            conditions: Vec::new(),
            message: None,
        },
    );
}

fn set_resource_status(
    state: &mut ClusterState,
    address: &str,
    status: ResourceLifecycleStatus,
    condition: &str,
    message: &str,
) {
    state.resource_statuses.insert(
        address.to_string(),
        ResourceStatusRecord {
            status,
            conditions: vec![condition.to_string()],
            message: Some(message.to_string()),
        },
    );
}

fn graph_digest_with_external_blob_policy(
    graph_id: &str,
    schema_digest: Option<&String>,
    query_digests: Option<&BTreeMap<String, String>>,
    embedding_provider: Option<&str>,
    embedding_provider_digest: Option<&String>,
    external_blob_policy: &omnigraph::ExternalBlobPolicy,
) -> String {
    let mut input = format!(
        "graph\0{graph_id}\0schema\0{}\0",
        schema_digest.map_or("", String::as_str)
    );
    if let Some(query_digests) = query_digests {
        for (name, digest) in query_digests {
            input.push_str("query\0");
            input.push_str(name);
            input.push('\0');
            input.push_str(digest);
            input.push('\0');
        }
    }
    if let Some(provider) = embedding_provider {
        input.push_str("embedding_provider\0");
        input.push_str(provider);
        input.push('\0');
        input.push_str(embedding_provider_digest.map_or("", String::as_str));
        input.push('\0');
    }
    // `Deny` is the historical/default graph meaning, so omitting its marker
    // keeps pre-policy graph digests stable. Any allow-list is normalized
    // before reaching this function and therefore has one deterministic hash.
    if !matches!(external_blob_policy, omnigraph::ExternalBlobPolicy::Deny) {
        input.push_str("external_blob_policy\0");
        input.push_str(
            &serde_json::to_string(external_blob_policy)
                .expect("external Blob policy must serialize deterministically"),
        );
        input.push('\0');
    }
    sha256_hex(input.as_bytes())
}

#[cfg(test)]
fn graph_digest(
    graph_id: &str,
    schema_digest: Option<&String>,
    query_digests: Option<&BTreeMap<String, String>>,
    embedding_provider: Option<&str>,
    embedding_provider_digest: Option<&String>,
) -> String {
    graph_digest_with_external_blob_policy(
        graph_id,
        schema_digest,
        query_digests,
        embedding_provider,
        embedding_provider_digest,
        &omnigraph::ExternalBlobPolicy::Deny,
    )
}

fn embedding_provider_digest(profile: &EmbeddingProviderConfig) -> String {
    let mut input = String::from("embedding-provider\0");
    let config_semantics =
        serde_json::to_string(profile).expect("embedding provider config must serialize");
    input.push_str(&config_semantics);
    sha256_hex(input.as_bytes())
}

fn desired_config_digest(
    raw: &RawClusterConfig,
    resource_digests: &BTreeMap<String, String>,
) -> String {
    // Hash parsed semantics, not raw YAML bytes, so comments and formatting do
    // not create a new desired revision and the digest cannot drift from parse.
    let config_semantics =
        serde_json::to_string(raw).expect("raw cluster config must serialize deterministically");
    desired_config_digest_from_semantics(&config_semantics, resource_digests)
}

fn desired_config_digest_from_semantics(
    config_semantics: &str,
    resource_digests: &BTreeMap<String, String>,
) -> String {
    let mut input = String::from("cluster-config\0");
    input.push_str(config_semantics);
    input.push('\0');
    for (address, digest) in resource_digests {
        input.push_str(address);
        input.push('\0');
        input.push_str(digest);
        input.push('\0');
    }
    sha256_hex(input.as_bytes())
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn now_rfc3339() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

fn lock_age_seconds(created_at: &str) -> Option<u64> {
    let created_at = OffsetDateTime::parse(created_at, &Rfc3339).ok()?;
    Some(
        (OffsetDateTime::now_utc() - created_at)
            .whole_seconds()
            .max(0) as u64,
    )
}

fn has_errors(diagnostics: &[Diagnostic]) -> bool {
    diagnostics
        .iter()
        .any(|diagnostic| diagnostic.severity == DiagnosticSeverity::Error)
}

fn count_errors(diagnostics: &[Diagnostic]) -> usize {
    diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.severity == DiagnosticSeverity::Error)
        .count()
}

fn display_path(path: &Path) -> String {
    path.display().to_string()
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
