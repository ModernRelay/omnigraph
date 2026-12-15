//! Public output/diagnostic types and internal state/sidecar/approval
//! models (moved verbatim from lib.rs in the modularization).

use super::*;
pub(crate) use crate::state_lock::StateLockFile;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticSeverity {
    Error,
    Warning,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Diagnostic {
    pub code: String,
    pub severity: DiagnosticSeverity,
    pub path: String,
    pub message: String,
    /// The compiler's own diagnostic (code, position or stage, expectation,
    /// fix) when the subject is a stored query the compiler refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<Box<omnigraph_compiler::QueryDiagnostic>>,
    /// The storage crate's class of the failure, when a storage read of a
    /// control object (the state file, its lock, the operation record, a
    /// catalog payload) failed. A served route answers such a failure by this class: only it
    /// says whether the same request can succeed later. Not serialized.
    #[serde(skip)]
    pub storage_failure: Option<omnigraph_storage::StorageFailureKind>,
    /// The admission lock this failure leaves on its cluster root, when an
    /// admission's acquisition or release fails after its lock request was
    /// sent. `None` means the failure leaves no lock of the admission behind.
    /// Not serialized.
    #[serde(skip)]
    pub admission_lock: Option<AdmissionLock>,
}

/// A cluster admission lock that a failed acquisition or release leaves on
/// its root. Every write of an admission's lock protocol (the lock's
/// creation, its ledger stamp, its release) either has a known outcome or
/// does not, and that alone decides the variant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmissionLock {
    /// The root holds this exact lock, and every write of its protocol has a
    /// known outcome. Recovering the root means force-unlocking this ID once
    /// its owner has stopped and its I/O has settled.
    Held { lock_id: String },
    /// A write of this lock's protocol has an unknown outcome, so the root
    /// may or may not hold it. Only a `cluster status` that names this exact
    /// ID shows it held; any other holder is a successor.
    Unconfirmed { lock_id: String },
}

/// The one rule for recovering a cluster lock, said wherever a lock ID is
/// reported for recovery: a lock is recovered only by the ID its own owner
/// reported when it requested the lock (a command's `cluster admission
/// requested` line, a server's `cluster lock requested` log event), once that
/// owner has stopped and its I/O has settled. `cluster status` only confirms
/// that the same ID is still held; an ID read from status alone can belong to
/// a successor, and a lock released or replaced needs no action.
pub fn lock_recovery_rule(lock_id: &str) -> String {
    format!(
        "recover the root by lock_id {lock_id} only, as reported by its owner: once that owner has stopped and its graph/control I/O has settled, and only while cluster status --json names this same lock_id, run cluster force-unlock {lock_id}. If status names another lock_id or none, this lock is gone; take no unlock action, and never substitute the lock_id status shows"
    )
}

impl AdmissionLock {
    pub fn lock_id(&self) -> &str {
        match self {
            Self::Held { lock_id } | Self::Unconfirmed { lock_id } => lock_id,
        }
    }
}

impl Diagnostic {
    pub(crate) fn error(
        code: impl Into<String>,
        path: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            severity: DiagnosticSeverity::Error,
            path: path.into(),
            message: message.into(),
            detail: None,
            storage_failure: None,
            admission_lock: None,
        }
    }

    /// Record the admission lock this failure leaves on its root.
    pub(crate) fn leaving(mut self, lock: Option<AdmissionLock>) -> Self {
        self.admission_lock = lock;
        self
    }

    /// Keep the storage crate's class of the failed read this diagnostic
    /// reports.
    pub(crate) fn with_storage_failure(mut self, error: &omnigraph_storage::StorageError) -> Self {
        self.storage_failure = Some(error.failure_kind());
        self
    }

    pub(crate) fn with_detail(
        mut self,
        detail: Option<omnigraph_compiler::QueryDiagnostic>,
    ) -> Self {
        self.detail = detail.map(Box::new);
        self
    }

    pub(crate) fn warning(
        code: impl Into<String>,
        path: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            severity: DiagnosticSeverity::Warning,
            path: path.into(),
            message: message.into(),
            detail: None,
            storage_failure: None,
            admission_lock: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ResourceSummary {
    pub address: String,
    pub kind: String,
    pub digest: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct Dependency {
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ValidateOutput {
    pub ok: bool,
    pub config_dir: String,
    pub config_file: String,
    pub resource_digests: BTreeMap<String, String>,
    pub resources: Vec<ResourceSummary>,
    pub dependencies: Vec<Dependency>,
    pub diagnostics: Vec<Diagnostic>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DesiredRevision {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config_digest: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StateObservations {
    pub state_path: String,
    pub lock_path: String,
    pub state_found: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub applied_config_digest: Option<String>,
    pub state_revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state_cas: Option<String>,
    pub resource_count: usize,
    pub locked: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lock_id: Option<String>,
    pub lock_acquired: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub acquired_lock_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lock_operation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lock_created_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lock_pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lock_age_seconds: Option<u64>,
}

impl StateObservations {
    /// The observations of a ledger not yet read, under `root` as written:
    /// the raw text of a root no store could be opened at is reported as it
    /// was given.
    pub(crate) fn unread(root: &str) -> Self {
        Self {
            state_path: omnigraph_storage::join_uri(root, crate::CLUSTER_STATE_FILE),
            lock_path: omnigraph_storage::join_uri(root, crate::CLUSTER_LOCK_FILE),
            state_found: false,
            applied_config_digest: None,
            state_revision: 0,
            state_cas: None,
            resource_count: 0,
            locked: false,
            lock_id: None,
            lock_acquired: false,
            acquired_lock_id: None,
            lock_operation: None,
            lock_created_at: None,
            lock_pid: None,
            lock_age_seconds: None,
        }
    }
}

impl StateObservations {
    pub(crate) fn observe_lock_metadata(&mut self, lock: &StateLockFile) {
        if lock.is_released() {
            self.locked = false;
            self.lock_id = None;
            self.lock_operation = None;
            self.lock_created_at = None;
            self.lock_pid = None;
            self.lock_age_seconds = None;
            return;
        }
        self.locked = true;
        self.lock_id = Some(lock.lock_id().to_string());
        self.lock_operation = Some(lock.operation().to_string());
        self.lock_created_at = Some(lock.created_at().to_string());
        self.lock_pid = Some(lock.pid());
        self.lock_age_seconds = lock_age_seconds(lock.created_at());
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResourceLifecycleStatus {
    Pending,
    Planned,
    Applying,
    Applied,
    Drifted,
    Blocked,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ResourceStatusRecord {
    pub status: ResourceLifecycleStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PlanOperation {
    Create,
    Update,
    Delete,
}

/// Expected disposition of a plan change; this is not an execution receipt.
/// `Derived` is a graph composite that follows its accepted child resources;
/// `Blocked` means preflight forbids the complete proposed deployment.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ApplyDisposition {
    Applied,
    Derived,
    Blocked,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct PlanChange {
    pub resource: String,
    pub operation: PlanOperation,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disposition: Option<ApplyDisposition>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// True for a policy change whose file digest is unchanged but whose
    /// `applies_to` bindings differ from the applied revision (including the
    /// pre-5A backfill case).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub binding_change: bool,
    /// Metadata-only updates whose resource content digest is unchanged but
    /// whose applied ledger metadata needs to converge.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata_change: Option<PlanMetadataChange>,
    /// For schema updates: the engine's migration plan against the live
    /// graph (RFC-004 §D7's data-aware preview). Absent when the preview is
    /// unavailable (error `schema_preview_unavailable`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub migration: Option<SchemaMigrationPlan>,
    /// Removing a declared graph deletes its managed root and retained history.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delete_root: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PlanMetadataChange {
    PolicyBindings,
    EmbeddingProfile,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct BlastRadius {
    pub resource: String,
    pub affected: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PlanOutput {
    pub ok: bool,
    /// Plans are observations and never reserve writer authority.
    pub authority: LedgerAuthority,
    pub config_dir: String,
    pub desired_revision: DesiredRevision,
    /// Immutable captured input identity, when capture succeeded. This is an
    /// observation, not a reservation or permission to execute it later.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_digest: Option<String>,
    pub resource_digests: BTreeMap<String, String>,
    pub dependencies: Vec<Dependency>,
    pub state_observations: StateObservations,
    pub changes: Vec<PlanChange>,
    pub blast_radius: Vec<BlastRadius>,
    pub diagnostics: Vec<Diagnostic>,
}

#[derive(Debug, Clone, Serialize)]
pub struct StatusOutput {
    pub ok: bool,
    pub config_dir: String,
    pub state_observations: StateObservations,
    pub resource_digests: BTreeMap<String, String>,
    pub resource_statuses: BTreeMap<String, ResourceStatusRecord>,
    pub observations: BTreeMap<String, serde_json::Value>,
    pub diagnostics: Vec<Diagnostic>,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StateSyncOperation {
    /// Read-only current-state observation.
    Observe,
}

/// Under which authority a command read the ledger (RFC 0049).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum LedgerAuthority {
    /// The command held `__cluster/lock.json`.
    #[default]
    Locked,
    /// The bundle sets `state.lock: false`: the command wrote (or planned)
    /// without the lock, as the `state_lock_disabled` warning says.
    Unlocked,
    /// The command took no lock and wrote nothing. Its findings are a
    /// point-in-time observation; `state_cas` names the ledger it read.
    Observed,
}

#[derive(Debug, Clone, Serialize)]
pub struct StateSyncOutput {
    pub ok: bool,
    pub operation: StateSyncOperation,
    /// Whether this command held the cluster lock or only observed.
    pub authority: LedgerAuthority,
    pub config_dir: String,
    pub state_observations: StateObservations,
    pub resource_digests: BTreeMap<String, String>,
    pub resource_statuses: BTreeMap<String, ResourceStatusRecord>,
    pub observations: BTreeMap<String, serde_json::Value>,
    pub diagnostics: Vec<Diagnostic>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ForceUnlockOutput {
    pub ok: bool,
    pub config_dir: String,
    pub state_observations: StateObservations,
    pub lock_removed: bool,
    pub diagnostics: Vec<Diagnostic>,
}

#[derive(Debug, Clone)]
pub(crate) struct DesiredCluster {
    pub(crate) config_dir: PathBuf,
    pub(crate) config_digest: String,
    /// Canonical parsed source semantics, excluding referenced resource bytes.
    pub(crate) config_semantics: String,
    /// The declared `storage:` root, if any (None ⇒ the config dir itself).
    pub(crate) storage_root: Option<String>,
    pub(crate) state_lock: bool,
    pub(crate) embedding_providers: BTreeMap<String, EmbeddingProviderConfig>,
    pub(crate) graphs: Vec<DesiredGraph>,
    pub(crate) resource_digests: BTreeMap<String, String>,
    pub(crate) resources: Vec<ResourceSummary>,
    pub(crate) dependencies: Vec<Dependency>,
    /// `policy.<name>` address -> normalized applies_to refs.
    pub(crate) policy_bindings: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, Clone)]
pub(crate) struct DesiredGraph {
    pub(crate) id: String,
    pub(crate) schema_digest: String,
    pub(crate) embedding_provider: Option<String>,
    pub(crate) external_blob_policy: omnigraph::ExternalBlobPolicy,
}

#[derive(Debug)]
pub(crate) struct ParsedConfig {
    pub(crate) raw: Option<RawClusterConfig>,
    pub(crate) diagnostics: Vec<Diagnostic>,
    pub(crate) config_dir: PathBuf,
    pub(crate) config_file: PathBuf,
}

#[derive(Debug, Clone)]
pub(crate) struct ClusterSettings {
    pub(crate) state_lock: bool,
    pub(crate) storage_root: Option<String>,
}

#[derive(Debug)]
pub(crate) struct LoadOutcome {
    pub(crate) desired: Option<DesiredCluster>,
    pub(crate) diagnostics: Vec<Diagnostic>,
    pub(crate) config_dir: PathBuf,
    pub(crate) config_file: PathBuf,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawClusterConfig {
    pub(crate) version: u32,
    #[serde(default)]
    pub(crate) metadata: Metadata,
    /// Storage root URI for everything the cluster stores: the state
    /// ledger, catalog, sidecars, approvals, and graph roots.
    /// Absent ⇒ `file://<config-dir>` (the original layout, byte-compatible).
    /// `s3://bucket/prefix` or `az://container/prefix` puts the whole cluster
    /// on object storage.
    #[serde(default)]
    pub(crate) storage: Option<String>,
    #[serde(default)]
    pub(crate) state: StateConfig,
    #[serde(default)]
    pub(crate) providers: ProvidersConfig,
    #[serde(default)]
    pub(crate) graphs: BTreeMap<String, GraphConfig>,
    #[serde(default)]
    pub(crate) policies: BTreeMap<String, PolicyConfig>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Metadata {
    pub(crate) name: Option<String>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StateConfig {
    pub(crate) backend: Option<String>,
    pub(crate) lock: Option<bool>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProvidersConfig {
    #[serde(default)]
    pub(crate) embedding: BTreeMap<String, EmbeddingProviderConfig>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GraphConfig {
    pub(crate) schema: PathBuf,
    #[serde(default)]
    pub(crate) queries: QueriesDecl,
    /// Optional reference to a top-level `providers.embedding.<name>` profile.
    #[serde(default)]
    pub(crate) embedding_provider: Option<String>,
    /// Bases from which new external Blob references may be admitted.
    /// Missing or an empty allow-list is the secure default: deny.
    #[serde(default, skip_serializing_if = "ExternalBlobsConfig::is_deny")]
    pub(crate) external_blobs: ExternalBlobsConfig,
}

/// Raw `cluster.yaml` spelling for one graph's external-Blob admission policy.
/// The applied ledger never stores this unchecked DTO; configuration loading
/// converts it once through the engine's URI normalizer and persists the
/// resulting [`omnigraph::ExternalBlobPolicy`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExternalBlobsConfig {
    #[serde(default)]
    pub(crate) allow: Vec<ExternalBlobBaseConfig>,
}

impl ExternalBlobsConfig {
    fn is_deny(&self) -> bool {
        self.allow.is_empty()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExternalBlobBaseConfig {
    pub(crate) base: String,
    pub(crate) scope: ExternalBlobScopeConfig,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ExternalBlobScopeConfig {
    ServerSafe,
    EmbeddedOnly,
}

impl From<ExternalBlobScopeConfig> for omnigraph::ExternalBlobExecutionScope {
    fn from(scope: ExternalBlobScopeConfig) -> Self {
        match scope {
            ExternalBlobScopeConfig::ServerSafe => Self::ServerSafe,
            ExternalBlobScopeConfig::EmbeddedOnly => Self::EmbeddedOnly,
        }
    }
}

/// A named cluster embedding provider profile (RFC-012 Phase 5). `kind`/`base_url`/
/// `model` default exactly as the engine's `EmbeddingConfig::from_env` does.
/// `api_key`, when required, must be a `${NAME}` env reference resolved at
/// serving boot, never an inline secret.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EmbeddingProviderConfig {
    #[serde(default, alias = "provider", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
}

impl EmbeddingProviderConfig {
    pub(crate) fn validate(&self, path: String, diagnostics: &mut Vec<Diagnostic>) {
        if let Err(error) = omnigraph::embedding::EmbeddingConfig::from_parts(
            self.kind.as_deref(),
            self.base_url.clone(),
            self.model.clone(),
            "validation-placeholder".to_string(),
        ) {
            diagnostics.push(Diagnostic::error(
                "invalid_embedding_provider",
                path.clone(),
                error.to_string(),
            ));
        }

        if self.kind.as_deref() == Some("mock") {
            if let Some(api_key) = self.api_key.as_deref() {
                if secret_ref_name(api_key).is_err() {
                    diagnostics.push(Diagnostic::error(
                        "embedding_api_key_inline",
                        format!("{path}.api_key"),
                        "embedding api_key must be a ${NAME} env reference, not an inline secret",
                    ));
                }
            }
            return;
        }

        match self.api_key.as_deref() {
            Some(api_key) if secret_ref_name(api_key).is_err() => {
                diagnostics.push(Diagnostic::error(
                    "embedding_api_key_inline",
                    format!("{path}.api_key"),
                    "embedding api_key must be a ${NAME} env reference, not an inline secret",
                ))
            }
            Some(_) => {}
            None => diagnostics.push(Diagnostic::error(
                "embedding_api_key_required",
                format!("{path}.api_key"),
                "non-mock embedding providers must set api_key to a ${NAME} env reference",
            )),
        }
    }

    /// Resolve into an engine `EmbeddingConfig`, reading the `${NAME}` api-key
    /// reference from process env. Mock profiles do not read env and may omit
    /// `api_key`; real providers error if the reference is missing or unset.
    pub fn resolve(&self) -> Result<omnigraph::embedding::EmbeddingConfig, String> {
        let api_key = if self.kind.as_deref() == Some("mock") {
            String::new()
        } else {
            resolve_secret_ref(self.api_key.as_deref().ok_or_else(|| {
                "embedding api_key is required for non-mock providers".to_string()
            })?)?
        };
        omnigraph::embedding::EmbeddingConfig::from_parts(
            self.kind.as_deref(),
            self.base_url.clone(),
            self.model.clone(),
            api_key,
        )
        .map_err(|e| e.to_string())
    }
}

fn secret_ref_name(value: &str) -> Result<&str, String> {
    value
        .trim()
        .strip_prefix("${")
        .and_then(|s| s.strip_suffix('}'))
        .filter(|name| !name.trim().is_empty())
        // Never echo the value: an inline one is the secret itself.
        .ok_or_else(|| {
            "embedding api_key must be a ${NAME} env reference, not an inline secret".to_string()
        })
}

/// Resolve a `${NAME}` secret reference from process env. Rejects an inline value
/// (anything not wrapped in `${…}`) so secrets never sit in the cluster config.
fn resolve_secret_ref(value: &str) -> Result<String, String> {
    let name = secret_ref_name(value)?;
    std::env::var(name).map_err(|_| format!("embedding api_key env var '{name}' is not set"))
}

/// How a graph declares its stored queries. Terraform-style: the `.gq`
/// files ARE the declaration — point at them (or a directory) and every
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueryConfig {
    pub(crate) file: PathBuf,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PolicyConfig {
    pub(crate) file: PathBuf,
    pub(crate) applies_to: Vec<String>,
}

/// Current writable format: admission stamps and per-creation graph roots,
/// each recorded by name. v4 recorded each root's location under the same
/// field, so the two take different versions: a build refuses the other's
/// ledger before it changes it.
pub(crate) const STAMPED_LEDGER_VERSION: u32 = 5;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AdmissionStamp {
    pub(crate) lock_id: String,
    pub(crate) generation: u64,
}

impl AdmissionStamp {
    pub(crate) fn first(lock_id: &str) -> Self {
        Self {
            lock_id: lock_id.to_owned(),
            generation: 1,
        }
    }

    pub(crate) fn is_valid(&self) -> bool {
        self.generation != 0 && crate::deployment::canonical_ulid(&self.lock_id)
    }
}

// Historical audit sections survive explicit v1 conversion as data only.
// No approval or recovery sidecar authorizes a deployment operation.
#[allow(dead_code)]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ClusterState {
    pub(crate) version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) admission_stamp: Option<AdmissionStamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ledger_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) next_sequence: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) outstanding: Option<crate::deployment::OutstandingDeployment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) deployment_results: Option<Vec<crate::deployment::DeploymentResult>>,
    #[serde(default)]
    pub(crate) state_revision: u64,
    pub(crate) applied_revision: AppliedRevisionState,
    #[serde(default)]
    pub(crate) resource_statuses: BTreeMap<String, ResourceStatusRecord>,
    #[serde(default)]
    pub(crate) approval_records: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub(crate) recovery_records: BTreeMap<String, serde_json::Value>,
    #[serde(default)]
    pub(crate) observations: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AppliedRevisionState {
    /// The root of each applied graph lifetime, by its name under `graphs/`
    /// (`<id>.<incarnation>.omni`). The cluster's own location is not
    /// recorded: [`ClusterStore::applied_graph_root`] resolves a name under
    /// the root the ledger is read from.
    ///
    /// [`ClusterStore::applied_graph_root`]: crate::store::ClusterStore::applied_graph_root
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) graph_roots: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) schema_contracts: Option<BTreeMap<String, omnigraph::db::SchemaContractDigest>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) result_revision: Option<u64>,
    #[serde(default)]
    pub(crate) config_digest: Option<String>,
    #[serde(default)]
    pub(crate) resources: BTreeMap<String, StateResource>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StateResource {
    pub(crate) digest: String,
    /// Policy resources only: the applied `applies_to` bindings, normalized
    /// to typed refs (`cluster` | `graph.<id>`). Recorded so the state
    /// ledger is serving-sufficient for the Phase-5 server boot (RFC-005
    /// §D3). Absent on pre-5A entries (backfilled by the next apply) and on
    /// non-policy resources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) applies_to: Option<Vec<String>>,
    /// Graph resources only: the applied `provider.embedding.<name>` binding.
    /// The provider profile itself is stored on the provider resource so
    /// serving can boot without re-reading mutable desired config.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) embedding_provider: Option<String>,
    /// Embedding provider resources only: the applied profile with unresolved
    /// `${ENV}` references. The server resolves the referenced env var exactly
    /// once at boot and injects the resulting engine config into the graph.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) embedding_profile: Option<EmbeddingProviderConfig>,
    /// Graph resources only: the normalized policy for admitting new external
    /// Blob references. Missing on older ledgers means the secure default,
    /// [`omnigraph::ExternalBlobPolicy::Deny`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) external_blob_policy: Option<omnigraph::ExternalBlobPolicy>,
}

impl ClusterState {
    pub(crate) fn graph_root_name(&self, graph: &str) -> Result<&str, Diagnostic> {
        self.applied_revision
            .graph_roots
            .get(graph)
            .map(String::as_str)
            .ok_or_else(|| {
                Diagnostic::error(
                    "graph_not_applied",
                    graph_address(graph),
                    "no applied graph root for this graph",
                )
            })
    }

    pub(crate) fn outstanding_deployment_id(&self) -> Option<&str> {
        self.outstanding.as_ref().map(|pending| pending.id.as_str())
    }
}

/// Recovery-intent record for a graph-moving apply operation (RFC-004 §D2).
/// Written under the state lock before the engine call that can create or
/// move a graph manifest; deleted only after the cluster state CAS that
/// records the outcome lands. The sweep (§D3) classifies survivors.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecoverySidecar {
    pub(crate) schema_version: u32,
    pub(crate) operation_id: String,
    pub(crate) started_at: String,
    #[serde(default)]
    pub(crate) actor: Option<String>,
    pub(crate) kind: RecoverySidecarKind,
    pub(crate) graph_id: String,
    pub(crate) graph_uri: String,
    #[serde(default)]
    pub(crate) observed_manifest_version: Option<u64>,
    #[serde(default)]
    pub(crate) expected_manifest_version: Option<u64>,
    pub(crate) desired_schema_digest: String,
    #[serde(default)]
    pub(crate) state_cas_base: Option<String>,
    /// For graph_delete: the approval this operation consumes; lets a sweep
    /// roll-forward consume it too.
    #[serde(default)]
    pub(crate) approval_id: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RecoverySidecarKind {
    GraphCreate,
    SchemaApply,
    GraphDelete,
}

#[cfg(test)]
mod embedding_provider_config_tests {
    use super::EmbeddingProviderConfig;

    #[test]
    fn resolves_secret_from_env_and_applies_defaults() {
        // SAFETY: a unique var name, no concurrent reader.
        unsafe { std::env::set_var("OG_TEST_EMBED_KEY_A", "secret-x") };
        let profile = EmbeddingProviderConfig {
            kind: Some("openai-compatible".to_string()),
            base_url: None,
            model: Some("m".to_string()),
            api_key: Some("${OG_TEST_EMBED_KEY_A}".to_string()),
        };
        let config = profile.resolve().unwrap();
        assert_eq!(config.api_key, "secret-x");
        assert_eq!(config.model, "m");
        unsafe { std::env::remove_var("OG_TEST_EMBED_KEY_A") };
    }

    #[test]
    fn rejects_inline_api_key() {
        let profile = EmbeddingProviderConfig {
            kind: None,
            base_url: None,
            model: None,
            api_key: Some("sk-inline".to_string()),
        };
        let err = profile.resolve().unwrap_err();
        assert!(err.contains("${NAME}"), "got: {err}");
        assert!(
            !err.contains("sk-inline"),
            "the refusal echoed the key: {err}"
        );
    }

    #[test]
    fn errors_on_unset_secret() {
        let profile = EmbeddingProviderConfig {
            kind: None,
            base_url: None,
            model: None,
            api_key: Some("${OG_TEST_DEFINITELY_UNSET_VAR}".to_string()),
        };
        let err = profile.resolve().unwrap_err();
        assert!(err.contains("not set"), "got: {err}");
    }

    #[test]
    fn rejects_unknown_provider() {
        unsafe { std::env::set_var("OG_TEST_EMBED_KEY_B", "x") };
        let profile = EmbeddingProviderConfig {
            kind: Some("cohere".to_string()),
            base_url: None,
            model: None,
            api_key: Some("${OG_TEST_EMBED_KEY_B}".to_string()),
        };
        let err = profile.resolve().unwrap_err();
        assert!(err.contains("unknown embedding provider"), "got: {err}");
        unsafe { std::env::remove_var("OG_TEST_EMBED_KEY_B") };
    }

    #[test]
    fn mock_does_not_require_secret_env() {
        let profile = EmbeddingProviderConfig {
            kind: Some("mock".to_string()),
            base_url: None,
            model: Some("cluster-mock".to_string()),
            api_key: None,
        };
        let config = profile.resolve().unwrap();
        assert_eq!(config.model, "cluster-mock");
    }
}
