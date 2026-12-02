//! Recorded operations: an optimize run through the serving owner, kept in
//! the cluster's operation record.
//!
//! A caller submits an optimize under its own operation id. Admission and
//! every change of the operation's state go through the cluster's record,
//! `__cluster/operations.json`, which this process, the lock holder, writes
//! with one conditional put each time: at acceptance, when the run starts,
//! before its publication and at its end. The run is an owned server
//! operation and holds its graph request, so a deployment that affects the
//! graph cancels it before draining it, and shutdown cancels it too.
//!
//! The record has one writer in this process: every read a write follows and
//! every write hold the cluster admission's record gate
//! (`ClusterAdmission::lock_operations`), the deletion's settlement included,
//! and the live runs this process holds change under that same gate, so a
//! lookup never sees a run that has ended but whose record is still active.
//! Each admission scope also has one in-process gate, a mutex taken with a
//! try-lock by the handler and held by the owned operation until it drops. The
//! acceptance put is the operation's first step, not the handler's, under the
//! record gate the handler still holds: two submissions cannot both read an
//! empty slot and both start, and a client disconnect cannot separate a
//! durable acceptance from execution.
//!
//! A write whose answer is lost stops the run's writes. The next admission or
//! lookup re-applies the lost change to the record as it then stands, settles
//! an `accepted` or `running` operation no live run holds as `interrupted`,
//! and advances a `publishing` one by one page of its settlement branch's
//! history, a walk that runs outside the gate and is applied only to a record
//! whose cursor is still the one it started from.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex as SyncMutex, PoisonError};
use std::time::Duration;

use axum::{Extension, Json, extract::State, http::StatusCode};
use omnigraph::db::{
    ArtifactRefresh, AuthorityCapture, ConfigurationClear, OptimizeBeforePublish,
    OptimizeCancellation, OptimizeConcurrency, OptimizeLimits, OptimizeReport, PublicationLookup,
    RunCancellation, TableCeilings, TableOptimizeOutcome,
};
use omnigraph_cluster::{
    AdmissionRefusal, AdmissionScope, Admitted, CancellationOutcome, ClusterAdmission, Operation,
    OperationKind, OperationRecord, OperationRequest, OperationState, OperationWrite,
    OperationsLock, OperationsUpdate, OptimizeOptions, Resolution, ResolutionProgress,
    TableOutcome, TailOutcome,
};
use omnigraph_seams::decide_seam;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, oneshot};
use tokio::time::Instant;
use tracing::Instrument;
use utoipa::ToSchema;

use crate::extract::{ApiJson, ApiPath};
use crate::operations::OwnedResult;
use crate::serving::GraphRequest;
use crate::workload::{ComputeWeight, IngressLease};
use crate::{ApiError, AppState, AuthenticatedActor, ErrorCode, PolicyAction, PolicyRequest};

type Actor = Option<Extension<AuthenticatedActor>>;

/// Operator settings for the recorded-operation routes and the optimize kind,
/// read once at startup. Every ceiling is the server's: a request names only
/// its tables and how long writers wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationSettings {
    /// The routes answer 503 unless an operator enables them.
    pub enabled: bool,
    /// The gate hold of a request that names none.
    pub default_gate_hold: Duration,
    /// The largest gate hold a request may ask for.
    pub max_gate_hold: Duration,
    /// The adjacency artifact bound every served run applies.
    pub artifact_write_limit: u64,
    /// The per-table ceilings every served run applies.
    pub table_ceilings: TableCeilings,
    /// The run byte budget, when set.
    pub run_source_bytes: Option<u64>,
    /// How many tables a served run plans ahead of the one it rewrites.
    pub planning_concurrency: usize,
    /// Commits one resolution attempt reads of a settlement branch's chain.
    pub resolution_walk_limit: usize,
}

impl Default for OperationSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            default_gate_hold: Duration::from_secs(60),
            max_gate_hold: Duration::from_secs(300),
            artifact_write_limit: 512 * 1024 * 1024,
            table_ceilings: TableCeilings::default(),
            run_source_bytes: None,
            planning_concurrency: 8,
            resolution_walk_limit: 256,
        }
    }
}

impl OperationSettings {
    /// `OMNIGRAPH_OPERATION_ROUTES` (`true` or `false`),
    /// `OMNIGRAPH_OPERATION_RESOLUTION_WALK_LIMIT`,
    /// `OMNIGRAPH_OPTIMIZE_GATE_HOLD_SECONDS`,
    /// `OMNIGRAPH_OPTIMIZE_MAX_GATE_HOLD_SECONDS`,
    /// `OMNIGRAPH_OPTIMIZE_ARTIFACT_WRITE_LIMIT_BYTES`,
    /// `OMNIGRAPH_OPTIMIZE_PLANNING_CONCURRENCY`, the per-table ceilings
    /// `OMNIGRAPH_OPTIMIZE_MAX_SOURCE_FRAGMENTS`, `_MAX_SOURCE_ROWS`,
    /// `_MAX_SOURCE_BYTES`, `_MAX_BLOB_BYTES` and `_MAX_INDEX_ROWS`, and the
    /// run budget `OMNIGRAPH_OPTIMIZE_RUN_SOURCE_BYTES`, over the defaults.
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let mut settings = Self::default();
        if let Some(value) = lookup("OMNIGRAPH_OPERATION_ROUTES") {
            settings.enabled = match value.as_str() {
                "true" | "1" => true,
                "false" | "0" => false,
                other => {
                    return Err(format!(
                        "OMNIGRAPH_OPERATION_ROUTES must be true or false, not '{other}'"
                    ));
                }
            };
        }
        let number = |name: &str| -> Result<Option<u64>, String> {
            lookup(name)
                .map(|value| {
                    value
                        .parse::<u64>()
                        .map_err(|_| format!("{name} must be a whole number, not '{value}'"))
                })
                .transpose()
        };
        if let Some(seconds) = number("OMNIGRAPH_OPTIMIZE_GATE_HOLD_SECONDS")? {
            settings.default_gate_hold = Duration::from_secs(seconds);
        }
        if let Some(seconds) = number("OMNIGRAPH_OPTIMIZE_MAX_GATE_HOLD_SECONDS")? {
            settings.max_gate_hold = Duration::from_secs(seconds);
        }
        if let Some(bytes) = number("OMNIGRAPH_OPTIMIZE_ARTIFACT_WRITE_LIMIT_BYTES")? {
            settings.artifact_write_limit = bytes;
        }
        if let Some(count) = number("OMNIGRAPH_OPTIMIZE_PLANNING_CONCURRENCY")? {
            if count == 0 {
                return Err(
                    "OMNIGRAPH_OPTIMIZE_PLANNING_CONCURRENCY must be at least 1".to_string()
                );
            }
            settings.planning_concurrency = count as usize;
        }
        if let Some(count) = number("OMNIGRAPH_OPERATION_RESOLUTION_WALK_LIMIT")? {
            if count == 0 {
                return Err(
                    "OMNIGRAPH_OPERATION_RESOLUTION_WALK_LIMIT must be at least 1".to_string(),
                );
            }
            settings.resolution_walk_limit = count as usize;
        }
        let mut ceilings = TableCeilings::default();
        if let Some(value) = number("OMNIGRAPH_OPTIMIZE_MAX_SOURCE_FRAGMENTS")? {
            ceilings = ceilings.with_source_fragments(value);
        }
        if let Some(value) = number("OMNIGRAPH_OPTIMIZE_MAX_SOURCE_ROWS")? {
            ceilings = ceilings.with_source_rows(value);
        }
        if let Some(value) = number("OMNIGRAPH_OPTIMIZE_MAX_SOURCE_BYTES")? {
            ceilings = ceilings.with_source_bytes(value);
        }
        if let Some(value) = number("OMNIGRAPH_OPTIMIZE_MAX_BLOB_BYTES")? {
            ceilings = ceilings.with_blob_bytes(value);
        }
        if let Some(value) = number("OMNIGRAPH_OPTIMIZE_MAX_INDEX_ROWS")? {
            ceilings = ceilings.with_index_rows(value);
        }
        settings.table_ceilings = ceilings;
        settings.run_source_bytes = number("OMNIGRAPH_OPTIMIZE_RUN_SOURCE_BYTES")?;
        if settings.default_gate_hold > settings.max_gate_hold {
            return Err("the default optimize gate hold exceeds its ceiling".to_string());
        }
        if let (Some(table), Some(budget)) = (
            settings.table_ceilings.source_bytes,
            settings.run_source_bytes,
        ) && table > budget
        {
            return Err(
                "OMNIGRAPH_OPTIMIZE_MAX_SOURCE_BYTES exceeds OMNIGRAPH_OPTIMIZE_RUN_SOURCE_BYTES"
                    .to_string(),
            );
        }
        Ok(settings)
    }

    fn limits(&self, options: &OptimizeOptions) -> OptimizeLimits {
        let limits = OptimizeLimits::default()
            .with_max_gate_hold(
                options
                    .max_gate_hold_ms
                    .map_or(self.default_gate_hold, Duration::from_millis),
            )
            .with_artifact_bytes(self.artifact_write_limit)
            .with_table_ceilings(self.table_ceilings);
        match self.run_source_bytes {
            Some(budget) => limits.with_run_source_bytes(budget),
            None => limits,
        }
    }
}

/// A run this process holds, and how to stop it.
struct LiveRun {
    operation_id: String,
    graph: String,
    cancellation: OptimizeCancellation,
    /// Why a cancellation was requested, kept as the terminal reason.
    cancel_reason: Option<String>,
}

/// A run's final record change that no write has applied yet. The outcome is
/// known here, so the change is applied again to the record as it stands at
/// the next access, never as an old snapshot over a newer record, and kept
/// until a write applies it or the record no longer holds the run active.
enum PendingEnding {
    Finish(Box<Operation>),
    Defer {
        operation_id: String,
        reason: String,
    },
}

pub(crate) struct RecordedOperations {
    settings: OperationSettings,
    pending: SyncMutex<BTreeMap<String, PendingEnding>>,
    /// One admission gate per scope, held by the owned operation.
    gates: BTreeMap<AdmissionScope, Arc<Mutex<()>>>,
    /// The runs this process holds; changed only under the record gate.
    live: SyncMutex<Vec<LiveRun>>,
}

impl Default for RecordedOperations {
    fn default() -> Self {
        Self::new(OperationSettings::default())
    }
}

impl RecordedOperations {
    pub(crate) fn new(settings: OperationSettings) -> Self {
        Self {
            settings,
            pending: SyncMutex::default(),
            gates: BTreeMap::from([(AdmissionScope::Maintenance, Arc::default())]),
            live: SyncMutex::default(),
        }
    }

    fn live_ids(&self) -> Vec<String> {
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|run| run.operation_id.clone())
            .collect()
    }

    fn set_live(&self, run: LiveRun) {
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(run);
    }

    fn clear_live(&self, operation_id: &str) {
        let mut live = self.live.lock().unwrap_or_else(PoisonError::into_inner);
        live.retain(|run| run.operation_id != operation_id);
    }

    fn cancel_reason(&self, operation_id: &str) -> Option<String> {
        self.live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .find(|run| run.operation_id == operation_id)
            .and_then(|run| run.cancel_reason.clone())
    }

    /// [`Self::cancel`] under the record gate, so a submission mid-admission
    /// is either not yet accepted or already live and told.
    pub(crate) fn cancel_under(
        &self,
        _lock: &OperationsLock,
        operation_id: Option<&str>,
        graphs: Option<&[String]>,
        reason: &str,
    ) -> bool {
        self.cancel(operation_id, graphs, reason)
    }

    /// Cancel the live run `operation_id` (every live run when `None`) on one
    /// of `graphs` (any graph when `None`), recording `reason`. Returns
    /// whether a run was told.
    pub(crate) fn cancel(
        &self,
        operation_id: Option<&str>,
        graphs: Option<&[String]>,
        reason: &str,
    ) -> bool {
        let mut live = self.live.lock().unwrap_or_else(PoisonError::into_inner);
        let mut told = false;
        for run in live.iter_mut() {
            if operation_id.is_some_and(|id| id != run.operation_id)
                || graphs.is_some_and(|graphs| !graphs.contains(&run.graph))
            {
                continue;
            }
            run.cancel_reason.get_or_insert_with(|| reason.to_string());
            run.cancellation.cancel();
            tracing::info!(
                operation_id = %run.operation_id,
                graph = %run.graph,
                reason,
                "recorded operation told to cancel"
            );
            told = true;
        }
        told
    }

    fn require_enabled(&self) -> Result<(), ApiError> {
        if self.settings.enabled {
            Ok(())
        } else {
            Err(ApiError::new(
                ErrorCode::ServiceUnavailable,
                "the recorded-operation routes are not enabled on this server",
            ))
        }
    }

    fn gate(&self, scope: AdmissionScope) -> Arc<Mutex<()>> {
        Arc::clone(self.gates.get(&scope).expect("every scope has a gate"))
    }
}

/// `POST /graphs/{graph_id}/operations/optimize`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(crate) struct StartOptimizeRequest {
    /// A canonical ULID the caller chose; a repeated submission with the same
    /// request answers the existing record.
    operation_id: String,
    /// Only these datasets, each named by its type key (`node:<Type>`,
    /// `edge:<Type>`), in this order.
    #[serde(default)]
    datasets: Option<Vec<String>>,
    /// How long writers to main wait at most, within the server's ceiling.
    #[serde(default)]
    max_gate_hold_ms: Option<u64>,
}

impl StartOptimizeRequest {
    fn request(&self) -> OperationRequest {
        OperationRequest::Optimize(OptimizeOptions {
            datasets: self.datasets.clone(),
            max_gate_hold_ms: self.max_gate_hold_ms,
        })
    }
}

#[derive(Debug, Clone, Copy, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum OperationLookup {
    Found,
    /// The record does not hold this id for this graph. It proves neither
    /// that the operation never ran nor that it may be replayed.
    Unknown,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub(crate) struct OperationOutput {
    lookup: OperationLookup,
    /// The operation's record; absent for an `unknown` lookup.
    #[schema(value_type = Option<Object>)]
    operation: Option<Operation>,
    /// Whether this server is running it now.
    in_progress: bool,
}

#[derive(Deserialize)]
pub(crate) struct OperationPath {
    operation_id: String,
}

fn authenticated(actor: Actor) -> Result<AuthenticatedActor, ApiError> {
    actor.map(|Extension(actor)| actor).ok_or_else(|| {
        ApiError::forbidden(
            "recorded operations require an authenticated actor; this server resolves none",
        )
    })
}

/// The grant a kind requires, on its start route and on lookup and cancel of
/// its records: `maintain` on the settlement branch for `optimize`.
fn authorize(
    handle: &GraphRequest,
    actor: &AuthenticatedActor,
    kind: OperationKind,
) -> Result<(), ApiError> {
    let (action, branch) = match kind {
        OperationKind::Optimize => (PolicyAction::Maintain, kind.settlement_branch()),
    };
    crate::handlers::authorize_request(
        Some(actor),
        handle.policy.as_deref(),
        PolicyRequest {
            action,
            branch: Some(branch.to_string()),
            target_branch: None,
        },
    )
}

fn admission(state: &AppState) -> Result<ClusterAdmission, ApiError> {
    state.cluster_admission.clone().ok_or_else(|| {
        ApiError::conflict("a recorded operation requires cluster serving admission")
    })
}

/// What a refusal naming an earlier request of unknown outcome means for the
/// next try. This process's storage scope refuses a key while such a request
/// may still land: a conditional one until a read shows the record at another
/// version, an unconditional one (or a create whose object never appeared)
/// until the server restarts.
const UNSETTLED_REFUSAL: &str = "; a refusal that names an earlier request of unknown outcome \
     clears once a read sees the record change, or, for an unconditional write or a create \
     whose record never appeared, when the server restarts";

fn refusal(error: omnigraph_cluster::Diagnostic) -> ApiError {
    ApiError::failed_control_read(&error)
        .unwrap_or_else(|| ApiError::conflict(format!("[{}] {}", error.code, error.message)))
}

fn outcome_unknown(operation_id: &str, error: &str) -> ApiError {
    ApiError::new(
        ErrorCode::OutcomeUnknown,
        format!(
            "the operation record write for {operation_id} has no definite answer ({error}); look the operation up by its id before submitting another"
        ),
    )
}

fn request_mismatch(operation_id: &str) -> ApiError {
    ApiError::conflict(format!(
        "[operation_request_mismatch] operation id {operation_id} names a different request"
    ))
}

/// An unlocked read can fall back to the gated record path. A definitive loss
/// of this process's admission ends the request even on these observation paths.
async fn peek_record(
    state: &AppState,
    owner: &ClusterAdmission,
) -> Result<Option<OperationRecord>, ApiError> {
    match owner.peek_operations().await {
        Ok(entry) => Ok(entry.map(|(record, _)| record)),
        Err(error) if state.operations.retire_if_displaced(&error) => Err(refusal(error)),
        Err(_) => Ok(None),
    }
}

/// One page of the settlement branch's history for each unresolved
/// publication, read outside the record gate from the record as it stands.
/// Each answer carries the resolution progress it started from, so the gate
/// applies it only to a record that has not moved on since.
async fn walk_unresolved(
    state: &AppState,
    owner: &ClusterAdmission,
) -> Result<Vec<(String, Option<ResolutionProgress>, Resolution)>, ApiError> {
    let Some(record) = peek_record(state, owner).await? else {
        return Ok(Vec::new());
    };
    let limit = state.recorded.settings.resolution_walk_limit;
    let mut walks = Vec::new();
    for operation in &record.unresolved {
        let (Some(nonce), Some(version)) = (&operation.nonce, operation.input_manifest_version)
        else {
            continue;
        };
        let Some(engine) = state
            .routing
            .registry
            .list()
            .into_iter()
            .find(|view| view.key.graph_id.as_str() == operation.graph)
            .map(|view| Arc::clone(&view.engine))
        else {
            continue;
        };
        let covered = operation
            .resolution
            .as_ref()
            .map_or(0, |progress| progress.visited);
        let cursor = operation
            .resolution
            .as_ref()
            .and_then(|progress| progress.cursor.clone());
        let resolution = match engine
            .resolve_publication(
                Some(&operation.settlement_branch),
                nonce,
                operation.input_commit.as_deref(),
                version,
                cursor.as_deref(),
                limit,
            )
            .await
        {
            Ok(PublicationLookup::Committed { commit_id }) => Resolution::Committed {
                published_commit: commit_id,
            },
            Ok(PublicationLookup::NotCommitted) => Resolution::NotCommitted,
            Ok(PublicationLookup::HeadUnchanged) => Resolution::InDoubt {
                reason: format!(
                    "the graph head of {} is still the input head",
                    operation.settlement_branch
                ),
            },
            Ok(PublicationLookup::Walking { next, visited }) => Resolution::Walking {
                cursor: Some(next),
                visited: covered + visited,
            },
            Ok(PublicationLookup::Unproven { reason }) => Resolution::InDoubt { reason },
            Ok(other) => Resolution::InDoubt {
                reason: format!("{other:?}"),
            },
            Err(error) => Resolution::InDoubt {
                reason: format!(
                    "reading the history of {}: {error}",
                    operation.settlement_branch
                ),
            },
        };
        walks.push((
            operation.operation_id.clone(),
            operation.resolution.clone(),
            resolution,
        ));
    }
    Ok(walks)
}

fn record_refusal(error: omnigraph_cluster::Diagnostic) -> ApiError {
    match error.code.as_str() {
        "operation_record_outcome_unknown" => ApiError::new(
            ErrorCode::OutcomeUnknown,
            format!(
                "{}; look the operation up by its id before submitting another",
                error.message
            ),
        ),
        // Nothing applied: the store or this process's storage scope refused
        // the request before sending it.
        "operation_record_refused" => ApiError::new(
            ErrorCode::ServiceUnavailable,
            format!("{}; nothing was accepted{UNSETTLED_REFUSAL}", error.message),
        )
        .applied_nothing(),
        _ => refusal(error),
    }
}

/// Every record change this process makes, under the gate: the pending endings
/// applied (and dropped once applied or superseded), orphans settled, the
/// walks applied where the record still matches, then `change`. The record
/// comes back as written; a failed write keeps every pending ending.
async fn update<T>(
    state: &AppState,
    owner: &ClusterAdmission,
    lock: &OperationsLock,
    walks: &[(String, Option<ResolutionProgress>, Resolution)],
    change: impl FnOnce(&mut OperationRecord) -> (bool, T),
) -> Result<OperationsUpdate<T>, ApiError> {
    let pending = std::mem::take(
        &mut *state
            .recorded
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner),
    );
    let live = state.recorded.live_ids();
    let outcome = owner
        .update_operations(lock, |record| {
            let mut changed = false;
            for (operation_id, ending) in &pending {
                // Applied while the run is still active; superseded, and so
                // dropped, once the record settled it another way.
                changed |= record.active_mut(operation_id).is_some()
                    && match ending {
                        PendingEnding::Finish(operation) => {
                            record.finish((**operation).clone()).is_ok()
                        }
                        PendingEnding::Defer {
                            operation_id,
                            reason,
                        } => record
                            .defer_publication(operation_id, reason.clone())
                            .is_ok(),
                    };
            }
            changed |= record.interrupt_orphans(&live);
            for (operation_id, started_at, resolution) in walks {
                if record
                    .unresolved
                    .iter()
                    .any(|op| op.operation_id == *operation_id && op.resolution == *started_at)
                {
                    changed |= record.settle(operation_id, resolution.clone());
                }
            }
            let (more, value) = change(record);
            Ok((changed || more, value))
        })
        .await;
    match outcome {
        Ok(update) => Ok(update),
        Err(error) => {
            // Whatever failed, the endings are still known and still owed.
            state
                .recorded
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(pending);
            state.operations.retire_if_displaced(&error);
            Err(record_refusal(error))
        }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as u64)
}

fn output(state: &AppState, operation: Option<Operation>) -> (StatusCode, Json<OperationOutput>) {
    let live = state.recorded.live_ids();
    let in_progress = operation
        .as_ref()
        .is_some_and(|op| live.iter().any(|id| id == &op.operation_id));
    let status = match &operation {
        Some(op) if !op.state.is_terminal() => StatusCode::ACCEPTED,
        _ => StatusCode::OK,
    };
    (
        status,
        Json(OperationOutput {
            lookup: if operation.is_some() {
                OperationLookup::Found
            } else {
                OperationLookup::Unknown
            },
            operation,
            in_progress,
        }),
    )
}

/// The ceiling a new request must respect; a repeat of a retained id is
/// answered before this, so lowering the ceiling never hides a record.
fn validate_new(
    settings: &OperationSettings,
    input: &StartOptimizeRequest,
) -> Result<(), ApiError> {
    if let Some(hold) = input.max_gate_hold_ms
        && Duration::from_millis(hold) > settings.max_gate_hold
    {
        return Err(ApiError::bad_request(format!(
            "max_gate_hold_ms {hold} exceeds this server's ceiling of {} ms",
            settings.max_gate_hold.as_millis()
        )));
    }
    Ok(())
}

/// What the owned operation answers the handler once its acceptance put is
/// settled.
type Acceptance = Result<Operation, ApiError>;

#[utoipa::path(
    post, path = "/operations/optimize", tag = "operations",
    request_body = StartOptimizeRequest,
    responses(
        (status = 200, description = "The operation is terminal", body = OperationOutput),
        (status = 202, description = "Durably accepted, or still running; look it up by its id until it is terminal", body = OperationOutput),
        (status = 400, description = "A non-canonical operation_id, or a max_gate_hold_ms above this server's ceiling", body = crate::api::ErrorOutput),
        (status = 403, body = crate::api::ErrorOutput),
        (status = 409, description = "Conflict (code `conflict`): the same id with a different request (`[operation_request_mismatch]`), an id at or before the eviction mark (`[operation_id_expired]`), an outstanding deployment, four unresolved publications, a record from another ledger (`[operation_record_foreign]`), or a state file or operation record whose stored text is corrupt (`[invalid_state_json]`, `[operation_record_invalid]`; bytes that are not text answer 500)", body = crate::api::ErrorOutput),
        (status = 429, description = "Another operation is active in the maintenance scope, or that scope's admission gate is held across an acceptance; honor `Retry-After`. A run that cannot get compute weight is not a 429: it is accepted and its record ends `failed` with a reason starting `[batch_cpu_unavailable]` (retry under a new id) or `[batch_cpu_disabled]` (the operator must set `batch_cpu_claim_cores`; retrying does not help)", body = crate::api::ErrorOutput),
        (status = 500, description = "Internal failure (code `internal`), including a storage read of the cluster state, its lock or the operation record that fails the same way on every read (nothing was accepted), or a record write with no definite answer (code `outcome_unknown`); look the operation up by its id", body = crate::api::ErrorOutput),
        (status = 503, description = "The routes are not enabled, admission is closed, a storage read of the cluster state, its lock or the operation record failed temporarily or for an unknown reason, or the operation record write was refused; nothing was accepted (a refusal naming an earlier request of unknown outcome clears once a read sees the record change, or, for an unconditional write or a create whose record never appeared, when the server restarts)", body = crate::api::ErrorOutput),
    ),
    security(("bearer_token" = [])),
)]
/// Submit a recorded optimize run on the graph's main branch.
pub(crate) async fn start_optimize(
    State(state): State<AppState>,
    Extension(handle): Extension<GraphRequest>,
    Extension(ingress): Extension<IngressLease>,
    actor: Actor,
    request: Result<ApiJson<StartOptimizeRequest>, ApiError>,
) -> Result<(StatusCode, Json<OperationOutput>), ApiError> {
    let actor = authenticated(actor)?;
    authorize(&handle, &actor, OperationKind::Optimize)?;
    state.recorded.require_enabled()?;
    let ApiJson(input) = request?;
    if !omnigraph_cluster::canonical_operation_id(&input.operation_id) {
        return Err(ApiError::bad_request(
            "operation_id must be a canonical ULID",
        ));
    }
    let owner = admission(&state)?;
    let graph = handle.key.graph_id.to_string();
    let principal = actor.actor_id.to_string();
    let kind = OperationKind::Optimize;
    let schema_identity_domain = handle
        .engine
        .schema_contract_digest()
        .schema_identity_domain;

    let walks = walk_unresolved(&state, &owner).await?;
    let lock = owner.lock_operations().await;
    let loaded = update(&state, &owner, &lock, &walks, |_| (false, ())).await?;
    let OperationsUpdate {
        record: mut admitted,
        version,
        outstanding_deployment,
        ..
    } = loaded;
    let start_at = if input.datasets.is_none() {
        admitted
            .kind_state
            .optimize
            .get(&graph)
            .map(|state| state.resume_at.clone())
    } else {
        None
    };
    let operation = Operation::accepted(
        input.operation_id.clone(),
        graph.clone(),
        schema_identity_domain,
        input.request(),
        principal,
        start_at,
    );
    // A retained id answers first, whatever the ceiling, the mark or the
    // slot says: the same request returns the record, another is a mismatch.
    if let Some(existing) = admitted.find(&graph, &input.operation_id) {
        return if existing.request_digest == operation.request_digest {
            Ok(output(&state, Some(existing.clone())))
        } else {
            Err(request_mismatch(&input.operation_id))
        };
    }
    validate_new(&state.recorded.settings, &input)?;
    if let Some(deployment) = &outstanding_deployment {
        return Err(ApiError::conflict(format!(
            "deployment {deployment} is outstanding; submit the operation after it completes"
        )));
    }
    match admitted.admit(operation.clone(), now_ms()) {
        Ok(Admitted::New) => {}
        Ok(Admitted::Existing(existing)) => return Ok(output(&state, Some(*existing))),
        Err(AdmissionRefusal::DifferentRequest) => {
            return Err(request_mismatch(&input.operation_id));
        }
        Err(AdmissionRefusal::Active {
            scope,
            operation_id,
        }) => {
            return Err(ApiError::too_many_requests(format!(
                "operation {operation_id} is active in the {} scope of this cluster; retry after it finishes",
                scope.as_str()
            )));
        }
        Err(AdmissionRefusal::Unresolved) => {
            // Each record with where its walk stands (RFC 2.4), so an operator
            // sees which graph and branch a settling write must reach.
            let records = admitted
                .unresolved
                .iter()
                .map(|op| {
                    let walk = match &op.resolution {
                        Some(progress) => format!(
                            "walking: {} commits covered, next page at {}",
                            progress.visited,
                            progress.cursor.as_deref().unwrap_or("the branch tip")
                        ),
                        None => op
                            .reason
                            .clone()
                            .unwrap_or_else(|| "not walked yet".to_string()),
                    };
                    format!(
                        "{} (graph {}, branch {}; {walk})",
                        op.operation_id, op.graph, op.settlement_branch
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
            return Err(ApiError::conflict(format!(
                "four publications are unresolved; a write on their settlement branches settles them: {records}"
            )));
        }
        Err(AdmissionRefusal::Expired { eviction_mark_ms }) => {
            return Err(ApiError::conflict(format!(
                "[operation_id_expired] operation id {} is at or before the record's eviction mark ({eviction_mark_ms} ms); mint a new id",
                input.operation_id
            )));
        }
        Err(AdmissionRefusal::FutureDated { latest_ms }) => {
            return Err(ApiError::bad_request(format!(
                "operation id {} is dated after this server's clock allows ({latest_ms} ms); mint an id from the current time",
                input.operation_id
            )));
        }
    }
    // The scope's gate: the active slot was free, so only a submission whose
    // acceptance is in flight holds it, and the record gate orders that.
    let gate = state
        .recorded
        .gate(kind.scope())
        .try_lock_owned()
        .map_err(|_| {
            ApiError::too_many_requests(format!(
                "an operation is being admitted in the {} scope; retry",
                kind.scope().as_str()
            ))
        })?;

    let accepted_at = Instant::now();
    let (accepted, acceptance) = oneshot::channel::<Acceptance>();
    let run_state = state.clone();
    let run_handle = handle.clone();
    // RFC §3.5: one span per run naming the operation, the graph, the nonce
    // and the commit; the last two are recorded once the run knows them.
    let span = tracing::info_span!(
        "recorded_operation",
        operation_id = %input.operation_id,
        kind = kind.as_str(),
        graph = %operation.graph,
        nonce = tracing::field::Empty,
        commit = tracing::field::Empty,
    );
    let operation_id = input.operation_id.clone();
    let submitted = state.operations.submit(
        (ingress, handle, gate),
        async move {
            // The acceptance put is the operation's first step, under the
            // record gate the handler took; the run is live before the gate
            // is released, so no lookup can see an accepted record no run holds.
            // A deployment closes the graph's admission before it cancels the
            // live runs under this gate, so a graph no longer ready here is
            // being drained: accept nothing rather than start a run its
            // cancellation has already passed.
            let still_admitted = matches!(
                run_state.routing.registry.get(&run_handle.key),
                crate::registry::RegistryLookup::Ready(_)
            );
            if !still_admitted {
                drop(lock);
                let _ = accepted.send(Err(ApiError::new(
                    ErrorCode::ServiceUnavailable,
                    format!(
                        "graph {} is closing for a deployment; nothing was accepted",
                        operation.graph
                    ),
                )
                .applied_nothing()));
                return OwnedResult::from(Ok(()));
            }
            let written = owner
                .write_operations(&lock, &admitted, version.as_deref())
                .await;
            let answer = match written {
                Ok(OperationWrite::Written { .. }) => Ok(operation.clone()),
                Ok(OperationWrite::Conflict) => Err(ApiError::conflict(
                    "the operation record changed during admission; retry",
                )),
                Ok(OperationWrite::Refused { error }) => Err(ApiError::new(
                    ErrorCode::ServiceUnavailable,
                    format!(
                        "the operation record write was refused and nothing was accepted: {error}{UNSETTLED_REFUSAL}"
                    ),
                )
                .applied_nothing()),
                Ok(OperationWrite::InDoubt { error }) => {
                    Err(outcome_unknown(&operation_id, &error))
                }
                // The lock check and the record's encoding: both come before
                // the put, so nothing was accepted.
                Err(error) => {
                    run_state.operations.retire_if_displaced(&error);
                    Err(refusal(error).applied_nothing())
                }
            };
            let cancellation = OptimizeCancellation::new();
            let landed = answer.is_ok();
            if landed {
                run_state.recorded.set_live(LiveRun {
                    operation_id: operation_id.clone(),
                    graph: operation.graph.clone(),
                    cancellation: cancellation.clone(),
                    cancel_reason: None,
                });
            }
            drop(lock);
            let _ = accepted.send(answer);
            if !landed {
                return OwnedResult::from(Ok(()));
            }
            run(
                run_state,
                owner,
                run_handle,
                operation,
                cancellation,
                accepted_at,
            )
            .await
        }
        .instrument(span),
    )?;
    let result = submitted.result();
    tokio::pin!(result);
    tokio::select! {
        biased;
        accepted = acceptance => match accepted {
            Ok(Ok(operation)) => Ok(output(&state, Some(operation))),
            Ok(Err(error)) => Err(error),
            // The operation ended before it answered: read what it left.
            Err(_) => {
                result.await?;
                let owner = admission(&state)?;
                Ok(output(&state, owner_record(&state, &owner, &input.operation_id).await?))
            }
        },
        result = &mut result => {
            result?;
            let owner = admission(&state)?;
            Ok(output(&state, owner_record(&state, &owner, &input.operation_id).await?))
        }
    }
}

/// The operation as the record holds it, read for a response.
async fn owner_record(
    state: &AppState,
    owner: &ClusterAdmission,
    operation_id: &str,
) -> Result<Option<Operation>, ApiError> {
    Ok(peek_record(state, owner).await?.and_then(|record| {
        record
            .operations()
            .find(|op| op.operation_id == operation_id)
            .cloned()
    }))
}

decide_seam! {
    /// After a run decided its ending, before it takes the record gate for
    /// the terminal write: the window a cancel's 202 must still be kept in.
    pub static RECORDED_OPERATION_BEFORE_TERMINAL_WRITE = ("recorded_operation.before_terminal_write", Unreachable, [Fail]);
}

/// Apply `change` to the active operation and write the record once.
async fn transition(
    state: &AppState,
    owner: &ClusterAdmission,
    operation_id: &str,
    change: impl FnOnce(&mut Operation),
) -> Result<(), String> {
    let lock = owner.lock_operations().await;
    let updated = update(state, owner, &lock, &[], |record| {
        match record.active_mut(operation_id) {
            Some(active) => {
                change(active);
                (true, true)
            }
            None => (false, false),
        }
    })
    .await
    .map_err(|error| error.message.to_string())?;
    if updated.value {
        Ok(())
    } else {
        Err(format!(
            "operation {operation_id} no longer holds its scope's active slot"
        ))
    }
}

/// How the run ends in the record.
enum Ending {
    Terminal(Box<Operation>),
    /// The publication may have landed: the settlement branch's history
    /// settles it.
    Unresolved(String),
    /// A record write was in doubt: write nothing more; a later read settles.
    Silent,
}

/// How a run ends before it started: refused its compute weight, or cancelled
/// while it waited. Nothing ran and nothing was published.
#[derive(Debug, PartialEq, Eq)]
struct NotStarted {
    state: OperationState,
    reason: String,
}

/// Take the run's compute weight, waiting in the batch queue for at most the
/// class's bound. A cancel (taken first when both are ready, so an accepted
/// cancel is never lost, #1605) or a shutdown (`closed`) ends the wait with the
/// run `cancelled`; a refusal ends it `failed` with the stable
/// `[batch_cpu_unavailable]` prefix. The caller records the ending.
async fn take_run_weight(
    workload: &crate::workload::WorkloadController,
    weight: ComputeWeight,
    cancellation: &OptimizeCancellation,
    cancel_reason: impl FnOnce() -> Option<String>,
    closed: impl std::future::Future<Output = ()>,
) -> Result<crate::workload::AdmissionGuard, NotStarted> {
    tokio::select! {
        biased;
        () = cancellation.cancelled() => Err(NotStarted {
            state: OperationState::Cancelled,
            reason: cancel_reason().unwrap_or_else(|| "cancelled".to_string()),
        }),
        () = closed => Err(NotStarted {
            state: OperationState::Cancelled,
            reason: "the server is shutting down".to_string(),
        }),
        granted = workload.compute(weight) => granted.map_err(|refusal| {
            // A class that admits nothing cannot be cured by a retry: it has its
            // own code, so a client does not loop on the other.
            let code = match &refusal {
                crate::workload::RejectReason::ComputeExceeded(detail)
                    if detail.retry_after.is_none() =>
                {
                    crate::workload::BATCH_CPU_DISABLED
                }
                _ => crate::workload::BATCH_CPU_UNAVAILABLE,
            };
            NotStarted {
                state: OperationState::Failed,
                reason: format!("{code} {refusal}"),
            }
        }),
    }
}

async fn run(
    state: AppState,
    owner: ClusterAdmission,
    handle: GraphRequest,
    mut operation: Operation,
    cancellation: OptimizeCancellation,
    accepted_at: Instant,
) -> OwnedResult<()> {
    let id = operation.operation_id.clone();
    let span = tracing::Span::current();

    // The run is batch work: it takes compute weight for the cores one heavy
    // step can occupy (a vector or full-text build runs on every core of the
    // budget, which `with_concurrency` does not narrow), clamped to the batch
    // capacity, and holds it to the end. Until it has it, the record says
    // `accepted`: that wait is the queue time. A wait that ends in a refusal
    // or a cancel ends the record here, with nothing started.
    let weight = ComputeWeight::batch(omnigraph::cpu_budget::heavy_step_cores());
    let _compute = match take_run_weight(
        &state.workload,
        weight,
        &cancellation,
        || state.recorded.cancel_reason(&id),
        state.operations.wait_closed(),
    )
    .await
    {
        Ok(guard) => guard,
        Err(not_started) => {
            tracing::warn!(operation_id = %id, reason = %not_started.reason, "recorded operation did not start");
            operation.state = not_started.state;
            operation.reason = Some(omnigraph_cluster::truncate_detail(not_started.reason));
            operation.timings.queued_ms = Some(accepted_at.elapsed().as_millis() as u64);
            let ending = Ending::Terminal(Box::new(operation));
            return settle(&state, &owner, &id, &span, ending, None).await;
        }
    };
    let started = Instant::now();

    // `running` in doubt: no table work starts, and the next admission or
    // lookup records the run `interrupted`.
    if let Err(error) = transition(&state, &owner, &id, |active| {
        active.state = OperationState::Running;
    })
    .await
    {
        tracing::warn!(operation_id = %id, %error, "recorded operation did not start");
        state.recorded.clear_live(&id);
        return Ok(()).into();
    }

    // Shutdown and containment close admission; the run stops at its next
    // safe boundary.
    let watch = {
        let operations = state.operations.clone();
        let recorded = Arc::clone(&state.recorded);
        let id = id.clone();
        tokio::spawn(async move {
            operations.wait_closed().await;
            recorded.cancel(Some(&id), None, "the server is shutting down");
        })
    };

    let publishing_landed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let publishing_in_doubt = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // The nonce the `publishing` write stored; the terminal write keeps it
    // (RFC §2.2: the record holds the intent nonce).
    let publishing_nonce = Arc::new(std::sync::Mutex::new(None::<String>));
    let hook = {
        let state = state.clone();
        let owner = owner.clone();
        let id = id.clone();
        let landed = Arc::clone(&publishing_landed);
        let in_doubt = Arc::clone(&publishing_in_doubt);
        let span = span.clone();
        let stored_nonce = Arc::clone(&publishing_nonce);
        OptimizeBeforePublish::new(move |publication| {
            span.record("nonce", publication.nonce.as_str());
            let nonce = publication.nonce.clone();
            let stored_nonce = Arc::clone(&stored_nonce);
            let state = state.clone();
            let owner = owner.clone();
            let id = id.clone();
            let landed = Arc::clone(&landed);
            let in_doubt = Arc::clone(&in_doubt);
            async move {
                let tables = publication.datasets.iter().map(table_outcome).collect();
                match transition(&state, &owner, &id, |active| {
                    active.state = OperationState::Publishing;
                    active.nonce = Some(publication.nonce.clone());
                    active.input_commit = publication.input_commit.clone();
                    active.input_manifest_version = Some(publication.input_manifest_version);
                    if let Some(outcome) = active.optimize_outcome_mut() {
                        outcome.set_datasets(tables);
                    }
                })
                .await
                {
                    Ok(()) => {
                        *stored_nonce.lock().unwrap_or_else(PoisonError::into_inner) = Some(nonce);
                        landed.store(true, std::sync::atomic::Ordering::SeqCst);
                        Ok(())
                    }
                    Err(error) => {
                        in_doubt.store(true, std::sync::atomic::Ordering::SeqCst);
                        Err(omnigraph::error::OmniError::manifest_internal(format!(
                            "the operation record write before publication failed: {error}"
                        )))
                    }
                }
            }
        })
    };

    let settings = &state.recorded.settings;
    let OperationRequest::Optimize(options) = &operation.request;
    let mut request = omnigraph::db::OptimizeRequest::default()
        .with_limits(settings.limits(options))
        .with_concurrency(OptimizeConcurrency::new(settings.planning_concurrency, 1))
        .with_authority(AuthorityCapture::UnderGates)
        .with_cancellation(cancellation)
        .with_before_publish(hook);
    if let Some(table_keys) = &options.datasets {
        request = request.with_datasets(table_keys.clone());
    } else if let Some(start_at) = operation
        .optimize_outcome()
        .and_then(|outcome| outcome.start_at.clone())
    {
        request = request.with_start_at(start_at);
    }
    let result = handle
        .engine
        .optimize_as(Some(operation.principal.as_str()), request)
        .await;
    watch.abort();
    let cancel_reason = state.recorded.cancel_reason(&id);

    if let Some(nonce) = publishing_nonce
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
    {
        operation.nonce = Some(nonce);
    }
    operation.timings.queued_ms = Some(started.duration_since(accepted_at).as_millis() as u64);
    operation.timings.compute_ms = Some(started.elapsed().as_millis() as u64);
    let (ending, failure) = match result {
        Ok(report) => (
            Ending::Terminal(Box::new(terminal_from_report(
                operation,
                &report,
                cancel_reason,
            ))),
            None,
        ),
        Err(error) if error.is_writer_admission_superseded() => {
            // The current owner settles the saved running or publishing record.
            // Close the process before any terminal record I/O can wait or land.
            state.operations.contain();
            state.recorded.clear_live(&id);
            return Err(ApiError::from_omni(error)).into();
        }
        Err(error) => {
            let landed = publishing_landed.load(std::sync::atomic::Ordering::SeqCst);
            let in_doubt = publishing_in_doubt.load(std::sync::atomic::Ordering::SeqCst);
            let uncertain = matches!(
                error.completion_evidence(),
                Some(omnigraph::error::CompletionEvidence::Uncertain) | None
            );
            let message = error.to_string();
            let ending = if in_doubt {
                Ending::Silent
            } else if landed && uncertain {
                Ending::Unresolved(format!("the publication has no definite answer: {message}"))
            } else {
                operation.state = OperationState::Failed;
                operation.reason = Some(omnigraph_cluster::truncate_detail(message));
                Ending::Terminal(Box::new(operation))
            };
            (ending, Some(ApiError::from_omni(error)))
        }
    };
    settle(&state, &owner, &id, &span, ending, failure).await
}

/// Write a decided ending to the record and answer the run. The ending is
/// decided before this: by the optimize itself, or earlier by a wait for
/// compute weight that ended in a refusal or a cancel.
async fn settle(
    state: &AppState,
    owner: &ClusterAdmission,
    id: &str,
    span: &tracing::Span,
    ending: Ending,
    failure: Option<ApiError>,
) -> OwnedResult<()> {
    let id = id.to_string();
    match &ending {
        Ending::Terminal(terminal) => {
            if let Some(nonce) = &terminal.nonce {
                span.record("nonce", nonce.as_str());
            }
            if let Some(commit) = &terminal.published_commit {
                span.record("commit", commit.as_str());
            }
            tracing::info!(
                state = ?terminal.state,
                gate_hold_ms = terminal.timings.gate_hold_ms,
                compute_ms = terminal.timings.compute_ms,
                "recorded operation ended"
            );
        }
        Ending::Unresolved(reason) => {
            tracing::warn!(%reason, "recorded operation's publication is unresolved");
        }
        Ending::Silent => {
            tracing::warn!("recorded operation's publishing write is in doubt");
        }
    }
    // The ending is decided; a cancel that arrives from here to the record
    // gate is still kept on the record by that gate's own transition.
    let _ = crate::seams::fail(&RECORDED_OPERATION_BEFORE_TERMINAL_WRITE);
    {
        // The run leaves the live set in the same step as its final write, so
        // a lookup under the gate never meets an ended run still marked active.
        let lock = owner.lock_operations().await;
        let pending = match &ending {
            Ending::Terminal(terminal) => Some(PendingEnding::Finish(terminal.clone())),
            Ending::Unresolved(reason) => Some(PendingEnding::Defer {
                operation_id: id.clone(),
                reason: reason.clone(),
            }),
            Ending::Silent => None,
        };
        let written = update(state, owner, &lock, &[], |record| {
            let changed = match &ending {
                Ending::Terminal(terminal) => record.finish((**terminal).clone()).is_ok(),
                Ending::Unresolved(reason) => record.defer_publication(&id, reason.clone()).is_ok(),
                Ending::Silent => false,
            };
            state.recorded.clear_live(&id);
            (changed, ())
        })
        .await;
        if let Err(error) = written {
            // Whatever kept the write from landing, the outcome is known
            // here; it is applied again at the next access to the record as
            // it then stands.
            state.recorded.clear_live(&id);
            if let Some(pending) = pending {
                state
                    .recorded
                    .pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(id.clone(), pending);
            }
            tracing::warn!(operation_id = %id, error = %error.message, "the recorded operation's final record write did not land; a later access re-applies it");
        }
    }
    match failure {
        // A failure that leaves storage in doubt contains the process, as any
        // other owned write's does; the record already holds the outcome.
        Some(error) if error.contains_process() => Err(error).into(),
        _ => Ok(()).into(),
    }
}

fn table_outcome(stat: &omnigraph::db::DatasetOptimizeStats) -> TableOutcome {
    let detail = match stat.outcome {
        TableOptimizeOutcome::Deferred(reason) => Some(reason.to_string()),
        TableOptimizeOutcome::Failed => stat.failure.as_ref().map(|error| error.to_string()),
        // The committed links are in the publication; the index link that
        // failed after them is not, and the reason says so (`index_failed`).
        TableOptimizeOutcome::Optimized => {
            stat.index_failure.as_ref().map(|error| error.to_string())
        }
        _ => None,
    };
    TableOutcome {
        type_key: stat.type_key.clone(),
        outcome: stat.outcome.as_str().to_string(),
        reason: stat.reason().map(str::to_string),
        detail: detail.map(omnigraph_cluster::truncate_detail),
        fragments_removed: stat.fragments_removed as u64,
        fragments_added: stat.fragments_added as u64,
        duration_ms: stat.duration.as_millis() as u64,
        source_bytes: stat.source_bytes,
    }
}

fn tail(outcome: &str, detail: Option<String>) -> TailOutcome {
    TailOutcome {
        outcome: outcome.to_string(),
        detail: detail.map(omnigraph_cluster::truncate_detail),
    }
}

fn terminal_from_report(
    mut operation: Operation,
    report: &OptimizeReport,
    cancel_reason: Option<String>,
) -> Operation {
    operation.input_commit = report.input_commit.clone();
    operation.input_manifest_version = Some(report.input_manifest_version);
    operation.published_commit = report.graph_commit_id.clone();
    operation.timings.gate_hold_ms = Some(report.gate_hold.as_millis() as u64);
    if let Some(outcome) = operation.optimize_outcome_mut() {
        outcome.set_datasets(report.datasets.iter().map(table_outcome).collect());
        outcome.resume_at = report.resume_at.clone();
        outcome.configuration_clear = Some(tail(
            report.configuration_clear.as_str(),
            match &report.configuration_clear {
                ConfigurationClear::Failed(error) | ConfigurationClear::Unknown(error) => {
                    Some(error.clone())
                }
                _ => None,
            },
        ));
        outcome.artifact = Some(tail(
            report.artifact.as_str(),
            match &report.artifact {
                ArtifactRefresh::Skipped(reason) => Some(reason.as_str().to_string()),
                ArtifactRefresh::Failed(error) => Some(error.clone()),
                _ => None,
            },
        ));
    }
    match report.cancellation {
        RunCancellation::Cancelled => {
            operation.state = OperationState::Cancelled;
            operation.reason = Some(cancel_reason.unwrap_or_else(|| "cancelled".to_string()));
        }
        // A cancellation that came too late leaves the run `succeeded`; the
        // request, when a caller made one, is on the record.
        _ => operation.state = OperationState::Succeeded,
    }
    operation
}

/// Whether a lookup may answer `found` from an unlocked read of the record.
/// A terminal operation is never rewritten, and an active one whose run is
/// live in this process changes only through that run's own writes, so no
/// access of the record can change the answer. Anything else (an unresolved
/// publication, an orphan, an ending this process still owes) may need a
/// record change and takes the record gate. Taking the gate for a settled
/// answer queued the run's own before-publish write, which holds the writer
/// gates, behind every lookup.
fn answers_without_the_gate(found: &Operation, live: &[String], owes_an_ending: bool) -> bool {
    !owes_an_ending
        && (found.state.is_terminal() || live.iter().any(|id| id == &found.operation_id))
}

/// The settled answer for `operation_id` from an unlocked read, if
/// [`answers_without_the_gate`] allows it.
async fn unlocked_answer(
    state: &AppState,
    owner: &ClusterAdmission,
    graph: &str,
    operation_id: &str,
) -> Result<Option<Operation>, ApiError> {
    let owes_an_ending = state
        .recorded
        .pending
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains_key(operation_id);
    if owes_an_ending {
        return Ok(None);
    }
    let Some(record) = peek_record(state, owner).await? else {
        return Ok(None);
    };
    Ok(record
        .find(graph, operation_id)
        .filter(|found| answers_without_the_gate(found, &state.recorded.live_ids(), false))
        .cloned())
}

/// Find the record under the gate and authorize the actor for its kind's
/// grant; an unknown id is authorized for the start kind, so the refusal
/// says nothing about which ids exist.
async fn find_authorized(
    state: &AppState,
    handle: &GraphRequest,
    actor: &AuthenticatedActor,
    operation_id: &str,
    cancel_by: Option<&str>,
) -> Result<Option<Operation>, ApiError> {
    let owner = admission(state)?;
    let graph = handle.key.graph_id.to_string();
    if cancel_by.is_none()
        && let Some(found) = unlocked_answer(state, &owner, &graph, operation_id).await?
    {
        authorize(handle, actor, found.kind())?;
        return Ok(Some(found));
    }
    let walks = walk_unresolved(state, &owner).await?;
    let lock = owner.lock_operations().await;
    let updated = update(state, &owner, &lock, &walks, |record| {
        (false, record.find(&graph, operation_id).cloned())
    })
    .await?;
    let mut operation = updated.value;
    let kind = operation
        .as_ref()
        .map_or(OperationKind::Optimize, Operation::kind);
    authorize(handle, actor, kind)?;
    if let Some(actor) = cancel_by
        && operation.is_some()
    {
        // The answer and the record are one transition under the gate the run
        // also takes for its terminal write: the request is on the record
        // before anything says 202, and the run's ending carries it.
        let requested = update(state, &owner, &lock, &[], |record| {
            match record.request_cancellation(&graph, operation_id, actor) {
                CancellationOutcome::Requested { operation, first } => (first, Ok(Some(*operation))),
                CancellationOutcome::Ended(operation) => (false, Ok(Some(*operation))),
                CancellationOutcome::Unknown => (false, Ok(None)),
                CancellationOutcome::ActorTooLong => (false, Err(())),
            }
        })
        .await?
        .value
        .map_err(|()| {
            ApiError::bad_request(format!(
                "[cancellation_actor_too_long] the actor id is longer than {} bytes, so a cancellation request cannot record it; nothing changed",
                omnigraph_cluster::MAX_CANCELLATION_ACTOR_BYTES
            ))
        })?;
        if let Some(op) = &requested
            && !op.state.is_terminal()
            && op.state != OperationState::Publishing
        {
            state.recorded.cancel_under(
                &lock,
                Some(&op.operation_id),
                None,
                "cancelled by a caller",
            );
        }
        operation = requested;
    }
    Ok(operation)
}

#[utoipa::path(
    get, path = "/operations/{operation_id}", tag = "operations",
    params(("operation_id" = String, Path, description = "The id the caller submitted")),
    responses(
        (status = 200, description = "The operation's record, or `lookup: unknown`", body = OperationOutput),
        (status = 403, body = crate::api::ErrorOutput),
        (status = 409, description = "Conflict (code `conflict`): a record from another ledger at this root, the record changed during resolution, or a state file or operation record whose stored text is corrupt (`[invalid_state_json]`, `[operation_record_invalid]`; bytes that are not text answer 500)", body = crate::api::ErrorOutput),
        (status = 500, description = "Internal failure (code `internal`), including a storage read of the cluster state, its lock or the operation record that fails the same way on every read (nothing changed), or a resolution write with no definite answer (code `outcome_unknown`); retry the lookup", body = crate::api::ErrorOutput),
        (status = 503, description = "The routes are not enabled, a storage read of the cluster state, its lock or the operation record failed temporarily or for an unknown reason, or a record write was refused; nothing changed, retry", body = crate::api::ErrorOutput),
    ),
    security(("bearer_token" = [])),
)]
/// Look a recorded operation up by its original id, whatever its kind.
pub(crate) async fn get_operation(
    State(state): State<AppState>,
    Extension(handle): Extension<GraphRequest>,
    actor: Actor,
    ApiPath(path): ApiPath<OperationPath>,
) -> Result<Json<OperationOutput>, ApiError> {
    let actor = authenticated(actor)?;
    authorize(&handle, &actor, OperationKind::Optimize)?;
    state.recorded.require_enabled()?;
    let operation = find_authorized(&state, &handle, &actor, &path.operation_id, None).await?;
    Ok(output(&state, operation).1)
}

#[utoipa::path(
    post, path = "/operations/{operation_id}/cancel", tag = "operations",
    params(("operation_id" = String, Path, description = "The id the caller submitted")),
    responses(
        (status = 200, description = "The operation is terminal, unchanged; or `lookup: unknown`", body = OperationOutput),
        (status = 202, description = "The operation had not ended and its record holds the first accepted caller request as `cancellation_request`, which stays through every ending; the state keeps its usual meaning (`cancelled` means the run stopped). A cancel while the record shows `publishing` is recorded without signalling the live run", body = OperationOutput),
        (status = 400, description = "The actor id is longer than 256 bytes (`[cancellation_actor_too_long]`); nothing changed", body = crate::api::ErrorOutput),
        (status = 403, body = crate::api::ErrorOutput),
        (status = 409, description = "Conflict (code `conflict`): a record from another ledger at this root, the record changed during resolution, or a state file or operation record whose stored text is corrupt (`[invalid_state_json]`, `[operation_record_invalid]`; bytes that are not text answer 500)", body = crate::api::ErrorOutput),
        (status = 500, description = "Internal failure (code `internal`), including a storage read of the cluster state, its lock or the operation record that fails the same way on every read (nothing changed), or a resolution write with no definite answer (code `outcome_unknown`); look the operation up by its id", body = crate::api::ErrorOutput),
        (status = 503, description = "The routes are not enabled, a storage read of the cluster state, its lock or the operation record failed temporarily or for an unknown reason, or a record write was refused; nothing changed, retry", body = crate::api::ErrorOutput),
    ),
    security(("bearer_token" = [])),
)]
/// Ask a recorded operation to stop at its next safe boundary.
pub(crate) async fn cancel_operation(
    State(state): State<AppState>,
    Extension(handle): Extension<GraphRequest>,
    actor: Actor,
    ApiPath(path): ApiPath<OperationPath>,
) -> Result<(StatusCode, Json<OperationOutput>), ApiError> {
    let actor = authenticated(actor)?;
    authorize(&handle, &actor, OperationKind::Optimize)?;
    state.recorded.require_enabled()?;
    let operation = find_authorized(
        &state,
        &handle,
        &actor,
        &path.operation_id,
        Some(actor.actor_id.as_ref()),
    )
    .await?;
    Ok(output(&state, operation))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workload(total: u32, batch: u32) -> crate::workload::WorkloadController {
        crate::workload::WorkloadController::with_limits(crate::workload::WorkloadLimits {
            cpu_claim_cores: Some(total),
            batch_cpu_claim_cores: Some(batch),
            batch_admission_wait: Duration::from_millis(150),
            ..crate::workload::WorkloadLimits::default()
        })
    }

    async fn never() {
        std::future::pending::<()>().await
    }

    /// A run that takes its weight starts and holds it to the end.
    #[tokio::test]
    async fn a_run_takes_its_weight_and_holds_it() {
        let controller = workload(4, 2);
        let guard = take_run_weight(
            &controller,
            ComputeWeight::batch(8),
            &OptimizeCancellation::new(),
            || None,
            never(),
        )
        .await
        .unwrap();
        assert_eq!(
            controller.snapshot().batch_compute_count,
            2,
            "clamped to the class"
        );
        drop(guard);
        assert_eq!(controller.snapshot().batch_compute_count, 0);
    }

    /// A run refused its weight ends `failed` with the stable code prefix and
    /// the "did not start" message: nothing ran.
    #[tokio::test]
    async fn a_run_refused_its_weight_ends_failed_with_the_stable_prefix() {
        let controller = workload(2, 1);
        let _held = controller.try_compute(ComputeWeight::EXPORT).unwrap();
        let ended = take_run_weight(
            &controller,
            ComputeWeight::batch(1),
            &OptimizeCancellation::new(),
            || None,
            never(),
        )
        .await
        .unwrap_err();
        assert_eq!(ended.state, OperationState::Failed);
        assert!(
            ended.reason.starts_with(
                "[batch_cpu_unavailable] batch compute operations in flight are at the limit of 1"
            ) && ended.reason.ends_with("the operation did not start"),
            "{}",
            ended.reason
        );
        assert_eq!(controller.snapshot().batch_waiting, 0, "it left the queue");
    }

    /// A budget of one refuses a run at once, with the setting named.
    #[tokio::test]
    async fn a_run_under_a_budget_of_one_is_refused_at_once_naming_the_setting() {
        let controller =
            crate::workload::WorkloadController::with_limits(crate::workload::WorkloadLimits {
                cpu_claim_cores: Some(1),
                batch_admission_wait: Duration::from_secs(30),
                ..crate::workload::WorkloadLimits::default()
            });
        let started = Instant::now();
        let ended = take_run_weight(
            &controller,
            ComputeWeight::batch(1),
            &OptimizeCancellation::new(),
            || None,
            never(),
        )
        .await
        .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(ended.state, OperationState::Failed);
        assert!(
            ended.reason.starts_with("[batch_cpu_disabled] ")
                && ended.reason.contains("`batch_cpu_claim_cores`"),
            "no retry cures it, so it has its own code: {}",
            ended.reason
        );
    }

    /// A cancel that arrives while the run waits ends it `cancelled` with the
    /// reason the cancel gave (#1605: an accepted cancel is never lost), and a
    /// cancel already pending wins over a weight that is free.
    #[tokio::test]
    async fn a_cancel_while_queued_ends_the_run_cancelled_with_its_reason() {
        let controller = workload(2, 1);
        let held = controller.try_compute(ComputeWeight::EXPORT).unwrap();
        let cancellation = OptimizeCancellation::new();
        let waiting = tokio::spawn({
            let (controller, cancellation) = (controller.clone(), cancellation.clone());
            async move {
                take_run_weight(
                    &controller,
                    ComputeWeight::batch(1),
                    &cancellation,
                    || Some("cancelled by act-ops".to_string()),
                    never(),
                )
                .await
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(controller.snapshot().batch_waiting, 1);
        cancellation.cancel();
        let ended = waiting.await.unwrap().unwrap_err();
        assert_eq!(
            ended,
            NotStarted {
                state: OperationState::Cancelled,
                reason: "cancelled by act-ops".to_string()
            }
        );
        assert_eq!(controller.snapshot().batch_waiting, 0, "it left the queue");
        drop(held);
        // Taken first: with the weight free and the cancel already pending, the
        // run does not start. An unbiased select picks a ready branch at random,
        // so repeat until the chance of missing a regression is nil (2^-64).
        for round in 0..64 {
            let ended = take_run_weight(
                &controller,
                ComputeWeight::batch(1),
                &cancellation,
                || None,
                never(),
            )
            .await
            .unwrap_err();
            assert_eq!(ended.state, OperationState::Cancelled, "round {round}");
            assert_eq!(ended.reason, "cancelled", "round {round}");
            assert_eq!(
                controller.snapshot().batch_compute_count,
                0,
                "round {round}"
            );
        }
    }

    /// A shutdown while the run waits ends it `cancelled`.
    #[tokio::test]
    async fn a_shutdown_while_queued_ends_the_run_cancelled() {
        let controller = workload(2, 1);
        let _held = controller.try_compute(ComputeWeight::EXPORT).unwrap();
        let (close, closed) = tokio::sync::oneshot::channel::<()>();
        let waiting = tokio::spawn({
            let controller = controller.clone();
            async move {
                take_run_weight(
                    &controller,
                    ComputeWeight::batch(1),
                    &OptimizeCancellation::new(),
                    || None,
                    async move {
                        let _ = closed.await;
                    },
                )
                .await
            }
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        close.send(()).unwrap();
        let ended = waiting.await.unwrap().unwrap_err();
        assert_eq!(ended.state, OperationState::Cancelled);
        assert_eq!(ended.reason, "the server is shutting down");
        assert_eq!(controller.snapshot().batch_waiting, 0);
    }

    #[test]
    fn settings_default_off_and_read_their_variables() {
        assert_eq!(
            OperationSettings::from_lookup(|_| None).unwrap(),
            OperationSettings::default()
        );
        let settings = OperationSettings::from_lookup(|name| match name {
            "OMNIGRAPH_OPERATION_ROUTES" => Some("true".to_string()),
            "OMNIGRAPH_OPTIMIZE_GATE_HOLD_SECONDS" => Some("30".to_string()),
            "OMNIGRAPH_OPTIMIZE_MAX_SOURCE_BYTES" => Some("1000".to_string()),
            "OMNIGRAPH_OPTIMIZE_RUN_SOURCE_BYTES" => Some("5000".to_string()),
            "OMNIGRAPH_OPERATION_RESOLUTION_WALK_LIMIT" => Some("16".to_string()),
            _ => None,
        })
        .unwrap();
        assert!(settings.enabled);
        assert_eq!(settings.default_gate_hold, Duration::from_secs(30));
        assert_eq!(settings.table_ceilings.source_bytes, Some(1000));
        assert_eq!(settings.run_source_bytes, Some(5000));
        assert_eq!(settings.resolution_walk_limit, 16);
        assert!(
            OperationSettings::from_lookup(
                |name| (name == "OMNIGRAPH_OPERATION_ROUTES").then(|| "yes".to_string())
            )
            .is_err()
        );
        assert!(
            OperationSettings::from_lookup(
                |name| (name == "OMNIGRAPH_OPTIMIZE_GATE_HOLD_SECONDS").then(|| "600".to_string())
            )
            .is_err(),
            "a default above the ceiling is refused"
        );
        assert!(
            OperationSettings::from_lookup(|name| match name {
                "OMNIGRAPH_OPTIMIZE_MAX_SOURCE_BYTES" => Some("9".to_string()),
                "OMNIGRAPH_OPTIMIZE_RUN_SOURCE_BYTES" => Some("8".to_string()),
                _ => None,
            })
            .is_err(),
            "a table byte ceiling above the run budget is refused"
        );
    }

    #[test]
    fn only_a_settled_lookup_answers_without_the_record_gate() {
        let id = "01JBQZ00000000000000000001".to_string();
        let mut op = Operation::accepted(
            id.clone(),
            "g",
            "domain",
            OperationRequest::Optimize(omnigraph_cluster::OptimizeOptions {
                datasets: None,
                max_gate_hold_ms: None,
            }),
            "operator",
            None,
        );
        let live = vec![id.clone()];
        // Active: only while its run is live in this process.
        assert!(answers_without_the_gate(&op, &live, false));
        assert!(
            !answers_without_the_gate(&op, &[], false),
            "an orphan needs settling"
        );
        op.state = OperationState::Publishing;
        assert!(answers_without_the_gate(&op, &live, false));
        assert!(
            !answers_without_the_gate(&op, &[], false),
            "an unresolved publication needs its walk"
        );
        // Terminal: never rewritten, live or not, unless an ending is owed.
        for state in [
            OperationState::Succeeded,
            OperationState::Failed,
            OperationState::Cancelled,
            OperationState::Interrupted,
            OperationState::Unsettled,
        ] {
            op.state = state;
            assert!(answers_without_the_gate(&op, &[], false));
            assert!(!answers_without_the_gate(&op, &[], true));
        }
    }

    #[test]
    fn a_filtered_retry_returns_the_stored_dataset_record() {
        use serde_json::json;

        let id = "000000YGJ00000000000000001";
        // Pin a stored operation independently of the encoder used by admission.
        let saved = json!({
            "version": 1, "ledger_id": "01JBQZ0000000000000000ABCD",
            "terminal": [{
                "operation_id": id, "graph": "g", "schema_identity_domain": "domain-a",
                "settlement_branch": "main", "principal": "p",
                "request": {"kind": "optimize", "datasets": ["node:Person"]},
                "request_digest": "sha256:2d8f01f95c7efe313e8cec982bc5563d70f6c5cba0a2e6e13f1b7d355e1fa8ba",
                "accepted_at": "2026-11-18T07:00:00Z", "state": "succeeded", "timings": {},
                "outcome": {
                    "kind": "optimize", "datasets": [{
                        "type_key": "node:Person", "outcome": "unchanged",
                        "fragments_removed": 0, "fragments_added": 0, "duration_ms": 0
                    }]
                }
            }]
        });
        let mut record: OperationRecord = serde_json::from_value(saved.clone()).unwrap();
        record.validate().unwrap();
        let input: StartOptimizeRequest = serde_json::from_value(json!({
            "operation_id": id, "datasets": ["node:Person"]
        }))
        .unwrap();
        let retry = Operation::accepted(id, "g", "domain-a", input.request(), "p", None);
        let Admitted::Existing(existing) = record.admit(retry, now_ms()).unwrap() else {
            panic!("a retry must return the retained operation");
        };
        assert_eq!(serde_json::to_value(record).unwrap(), saved);
        let response = serde_json::to_value(OperationOutput {
            lookup: OperationLookup::Found,
            operation: Some(*existing),
            in_progress: false,
        })
        .unwrap();
        assert_eq!(response["operation"], saved["terminal"][0]);
    }

    /// A report from a tiny graph, for the fields a record is built from: the
    /// engine's report types are `non_exhaustive`.
    async fn report_with_one_table() -> (tempfile::TempDir, OptimizeReport) {
        let dir = tempfile::tempdir().unwrap();
        let db = omnigraph::db::Omnigraph::init(
            dir.path().to_str().unwrap(),
            "node Person {\n    slug: String @key\n}\n",
        )
        .await
        .unwrap();
        let report = db
            .optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .unwrap();
        assert_eq!(report.datasets.len(), 1);
        (dir, report)
    }

    fn accepted() -> Operation {
        Operation::accepted(
            "01JBQZ00000000000000000001",
            "g",
            "d",
            OperationRequest::Optimize(OptimizeOptions {
                datasets: None,
                max_gate_hold_ms: None,
            }),
            "p",
            None,
        )
    }

    /// A cancellation that arrived after the run's last cancellation point
    /// leaves the run `succeeded` with no reason of its own: whether a caller
    /// asked is the record's `cancellation_request`, never prose.
    #[tokio::test]
    async fn a_late_cancellation_leaves_the_run_succeeded_without_a_reason() {
        let (_dir, mut report) = report_with_one_table().await;
        report.cancellation = RunCancellation::ArrivedLate;
        for commit in [None, Some("hb1.child".to_string())] {
            report.graph_commit_id = commit.clone();
            let ended = terminal_from_report(accepted(), &report, Some("shutdown".to_string()));
            assert_eq!(ended.state, OperationState::Succeeded);
            assert_eq!(ended.published_commit, commit);
            assert_eq!(ended.reason, None);
        }
    }

    /// An optimized table whose index link failed after its rewrite keeps its
    /// outcome and carries the failure as the reason `index_failed`, with the
    /// error as its detail; a clean optimized table has neither.
    #[tokio::test]
    async fn an_optimized_table_records_the_index_failure_after_its_rewrite() {
        let (_dir, mut report) = report_with_one_table().await;
        let mut stat = report.datasets.pop().unwrap();
        stat.outcome = TableOptimizeOutcome::Optimized;
        let clean = table_outcome(&stat);
        assert_eq!((clean.reason, clean.detail), (None, None));

        stat.index_failure = Some(Arc::new(omnigraph::error::OmniError::manifest(
            "index build lost",
        )));
        let recorded = table_outcome(&stat);
        assert_eq!(recorded.outcome, "optimized");
        assert_eq!(recorded.reason.as_deref(), Some("index_failed"));
        let detail = recorded.detail.expect("the failure is recorded");
        assert!(detail.contains("index build lost"), "{detail}");
    }

    #[test]
    fn cancellation_reaches_only_the_named_run() {
        let runtime = RecordedOperations::default();
        let cancellation = OptimizeCancellation::new();
        runtime.set_live(LiveRun {
            operation_id: "01JBQZ00000000000000000001".to_string(),
            graph: "g".to_string(),
            cancellation: cancellation.clone(),
            cancel_reason: None,
        });
        assert!(!runtime.cancel(Some("01JBQZ00000000000000000002"), None, "other"));
        assert!(!runtime.cancel(None, Some(&["h".to_string()][..]), "other graph"));
        assert!(!cancellation.is_cancelled());
        assert!(runtime.cancel(None, Some(&["g".to_string()][..]), "deployment d"));
        assert!(cancellation.is_cancelled());
        assert_eq!(
            runtime
                .cancel_reason("01JBQZ00000000000000000001")
                .as_deref(),
            Some("deployment d")
        );
        runtime.clear_live("01JBQZ00000000000000000001");
        assert!(runtime.live_ids().is_empty());
    }
}
