// MCP's typed futures include the same recursive query-plan types as HTTP.
#![recursion_limit = "256"]

pub mod api;
mod blob_transport;
mod challenge;
mod deployment;
mod export_transport;
mod extract;
mod handlers;
mod http_contract;
mod http_operations;
mod index_coverage;
mod ingress;
mod recorded_operations;
pub use recorded_operations::OperationSettings;
mod mcp;
pub mod operations;
mod redacted_cause;
pub mod seams;
mod settings;
pub mod telemetry;
use extract::{ApiJson, ApiPath, ApiQuery};
use handlers::*;
use settings::*;
pub use settings::{
    ServerRuntimeState, classify_server_runtime_state, load_server_settings,
    load_server_settings_over_base, load_server_settings_with_bootstrap_handoff,
    load_server_settings_with_data_token_trust, load_server_settings_with_identity_trust,
};
pub mod auth;
pub mod data_tokens;
pub mod graph_id;
pub mod identity;
pub mod oidc_identity;
pub mod policy;
pub mod queries;
pub mod registry;
pub mod serving;
pub mod workload;

pub use graph_id::GraphId;
pub use identity::{AuthSource, AuthenticatedActor, GraphKey, ResolvedActor, Scope, TenantId};
pub use mcp::{McpSettings, ReadBudget};
pub use registry::{
    BlockedGraph, GraphEntry, GraphHandle, GraphRegistry, InsertError, LoadingGraph,
    RegistryLookup, RegistrySnapshot, StartupFailure,
};

use crate::queries::{QueryRegistry, check, format_check_breakages};

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use api::{
    BlobReadQuery, BlobSelectorOutput, BlobWriteOutput, BlobWriteQuery, BranchCreateOutput,
    BranchCreateRequest, BranchDeleteOutput, BranchListOutput, BranchMergeOutput,
    BranchMergeRequest, ChangeOutput, ChangeRequest, CommitListOutput, CommitListQuery, ErrorCode,
    ErrorOutput, ExportRequest, GraphBatchLoadQuery, GraphDiscoveryEntry, GraphDiscoveryOutput,
    GraphInfo, GraphListOutput, HealthOutput, IF_ACTOR_HEADER, IndexStatusQuery, IngestRequest,
    InvokeStoredQueryOutput, InvokeStoredQueryRequest, LoadReportOutput, QueriesCatalogOutput,
    QueryRequest, ReadOutput, ReadinessOutput, SchemaOutput, SnapshotQuery, snapshot_payload,
};
pub use auth::{AWS_SECRET_ENV, EnvOrFileTokenSource, TokenSource, resolve_token_source};
use axum::body::{Body, Bytes};
use axum::extract::DefaultBodyLimit;
use axum::extract::{Extension, OriginalUri, Request, State};
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use color_eyre::eyre::{Result, WrapErr, bail, eyre};
use omnigraph::db::{Omnigraph, ReadTarget};
use omnigraph::error::{BranchStartRefusal, ManifestConflictDetails, ManifestErrorKind, OmniError};
use omnigraph::storage::normalize_root_uri;
use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::json_params_to_param_map;
use omnigraph_compiler::query::parser::parse_query;
use omnigraph_compiler::{JsonParamMode, ParamMap};
pub use policy::{
    PolicyAction, PolicyCompiler, PolicyConfig, PolicyDecision, PolicyEngine, PolicyExpectation,
    PolicyRequest, PolicyResourceKind, PolicyTestConfig,
};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::io::{self, Write};
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use utoipa::OpenApi;
use utoipa::openapi::path::{Parameter, ParameterIn};
use utoipa::openapi::schema::{Object, Type};
use utoipa::openapi::security::{Http, HttpAuthScheme, SecurityScheme};

type BearerTokenHash = [u8; 32];

/// Machine-readable stdout record emitted after the HTTP listener owns its
/// requested address. In particular, this exposes the OS-selected port for a
/// `--bind 127.0.0.1:0` process without a reserve-and-rebind race.
pub const LISTEN_ADDR_PREFIX: &str = "OMNIGRAPH_LISTEN_ADDR=";

fn hash_bearer_token(token: &str) -> BearerTokenHash {
    let digest = Sha256::digest(token.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "Omnigraph API",
        description = "HTTP API for the Omnigraph graph database",
    ),
    tags(
        (name = "access", description = "Actions available to the authenticated actor"),
        (name = "blobs", description = "Graph Blob values and conditional byte delivery"),
        (name = "branches", description = "Graph branches and merges"),
        (name = "changes", description = "Bounded graph differences and change feeds"),
        (name = "cluster", description = "Cluster deployment planning and execution"),
        (name = "commits", description = "Graph commit history and publication"),
        (name = "health", description = "Process health and readiness probes"),
        (name = "indexes", description = "Read-only state of each declared index"),
        (name = "operations", description = "Recorded operations: optimize through the serving owner, looked up and cancelled by id"),
        (name = "management", description = "Server graph inventory and OAuth resource metadata"),
        (name = "mutations", description = "Graph mutations and data loading"),
        (name = "queries", description = "Inline and stored queries, and graph exports"),
        (name = "schema", description = "Accepted graph schemas"),
        (name = "snapshots", description = "Coherent graph snapshot metadata"),
    ),
    paths(
        mcp::resource_metadata,
        mcp::resource_metadata_at_resource_path,
        deployment::status,
        deployment::lookup,
        deployment::apply,
        deployment::plan,
        handlers::server_health,
        handlers::server_ready,
        handlers::server_graphs_list,
        handlers::server_graphs_discovery,
        handlers::server_snapshot,
        handlers::server_index_status,
        handlers::server_access,
        handlers::server_blob_get,
        handlers::server_blob_head,
        handlers::server_blob_put,
        handlers::server_blob_delete,
        handlers::server_query,
        handlers::server_export,
        handlers::server_mutate,
        handlers::server_mutate_if_graph_commit,
        handlers::server_list_queries,
        handlers::server_invoke_query,
        handlers::server_invoke_query_if_graph_commit,
        handlers::server_schema_get,
        handlers::server_load,
        handlers::server_load_check,
        handlers::server_load_ndjson,
        handlers::server_load_ndjson_check,
        handlers::server_branch_list,
        handlers::server_branch_create,
        handlers::server_branch_delete,
        handlers::server_branch_merge,
        handlers::server_commit_list,
        handlers::server_commit_show,
        handlers::server_commit_publish,
        handlers::server_commit_drop,
        handlers::server_commit_changes,
        handlers::server_diff,
        handlers::server_branch_diff,
        handlers::server_merge_base,
        handlers::server_changes_feed,
        handlers::server_changes_baseline,
        recorded_operations::start_optimize,
        recorded_operations::get_operation,
        recorded_operations::cancel_operation,
    ),
    components(schemas(api::EntityKind, api::CommitListing, api::ChangeBaselineRecord, api::ChangeErrorOutput, api::LoadOnError)),
    modifiers(&SecurityAddon),
)]
pub struct ApiDoc;

/// The canonical served OpenAPI shape (RFC-011 cluster-only): the static
/// `ApiDoc` with every protected path nested under `/graphs/{graph_id}/…`
/// and inventory-derived operation ids. `/healthz` and `/graphs` stay
/// flat. This is the single source of nesting — both the runtime
/// `server_openapi` handler and the committed `openapi.json` derive from
/// it, so the published spec can never describe routes the server does
/// not serve. The handler additionally strips security in open mode; the
/// committed spec retains it.
pub fn served_openapi() -> utoipa::openapi::OpenApi {
    let mut doc = ApiDoc::openapi();
    handlers::nest_paths_under_cluster_prefix(&mut doc);
    http_contract::describe_contract(&mut doc);
    doc
}

struct SecurityAddon;

impl utoipa::Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        openapi
            .components
            .get_or_insert_with(Default::default)
            .add_security_scheme(
                "bearer_token",
                SecurityScheme::Http(Http::new(HttpAuthScheme::Bearer)),
            );
    }
}

const DEFAULT_REQUEST_BODY_LIMIT_BYTES: usize = 1_048_576;
const INGEST_REQUEST_BODY_LIMIT_BYTES: usize = 32 * 1024 * 1024;
const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");
/// The maximum internal-schema (storage-format) version this binary supports.
const SERVER_INTERNAL_SCHEMA_VERSION: u32 =
    omnigraph::db::manifest::INTERNAL_MANIFEST_SCHEMA_VERSION;

#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Server topology + the graphs to open at startup. RFC-011
    /// cluster-only: the server always boots from a cluster
    /// (`--cluster <dir | s3://… | az://…>`) and serves N graphs under cluster
    /// routes.
    pub mode: ServerConfigMode,
    pub bind: String,
    /// Operator opt-in for fully-unauthenticated dev mode.
    /// When no static tokens, signed-token trust, or policy are configured,
    /// `serve()` refuses to start unless this is true (set via
    /// `--unauthenticated` or `OMNIGRAPH_UNAUTHENTICATED=1`). The
    /// motivation is that "no tokens + no policy" looks like protection
    /// (no Cedar errors at boot) but is actually fully open — operators
    /// who set up auth and forgot the policy file would otherwise ship
    /// the illusion of protection.
    pub allow_unauthenticated: bool,
    /// Operator opt-in, from `OMNIGRAPH_ALLOW_READS_WITHOUT_POLICY=1` only,
    /// that lets every static bearer token `read` a graph with no applied
    /// policy. Off by default: tokens are not scoped to graphs, so the
    /// permit reaches every policy-less graph on the server.
    pub allow_reads_without_policy: bool,
    /// Operator opt-in for fail-fast cluster boot. By default, graph-local
    /// startup failures quarantine that graph and healthy graphs still serve.
    /// When true, any quarantined or failed graph aborts startup.
    pub require_all_graphs: bool,
    /// What `GET /readyz` and `GET /graphs` report about the revision this
    /// process booted from (ADR 0049).
    pub witness: BootWitness,
    /// The bound on graceful shutdown: readiness turns off at the signal,
    /// in-flight requests drain, and at this deadline the process exits 2
    /// (ADR 0049). Resolved by [`resolve_shutdown_grace`]; default 25 s.
    pub shutdown_grace: std::time::Duration,
    /// Root-wide stamped admission captured before the serving snapshot. It is
    /// retained through startup and serving, including failed startup/shutdown;
    /// dropping settings never removes the persisted lock.
    pub cluster_admission: Option<omnigraph_cluster::ClusterAdmission>,
}

/// Applied server settings bound to a root and optional validated identity trust.
///
/// Constructed by the identity-trust and bootstrap-handoff settings loaders. The
/// settings are exposed read-only so their graphs cannot be replaced after
/// ownership or identity trust has been bound to the canonical serving root.
#[derive(Debug, Clone)]
pub struct ManagedServerConfig {
    config: ServerConfig,
    canonical_root: String,
    trust: Option<data_tokens::DataTokenTrust>,
    oidc_trust: Option<Arc<oidc_identity::OidcIdentityTrust>>,
    mcp: McpSettings,
}

impl ManagedServerConfig {
    pub fn config(&self) -> &ServerConfig {
        &self.config
    }

    pub fn canonical_root(&self) -> &str {
        &self.canonical_root
    }

    /// Change only the shutdown bound, preserving the validated root binding.
    pub fn with_shutdown_grace(mut self, grace: std::time::Duration) -> Self {
        self.config.shutdown_grace = grace;
        self
    }

    /// Set the MCP boot settings, preserving the validated root binding.
    pub fn with_mcp_settings(mut self, mcp: McpSettings) -> Self {
        self.mcp = mcp;
        self
    }
}

/// The default bound on graceful shutdown.
pub const DEFAULT_SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(25);

/// The environment variable [`resolve_shutdown_grace`] reads when the flag
/// is absent.
pub const SHUTDOWN_GRACE_ENV: &str = "OMNIGRAPH_SHUTDOWN_GRACE_SECONDS";

/// The shutdown grace: the `--shutdown-grace-seconds` flag when given, else
/// `OMNIGRAPH_SHUTDOWN_GRACE_SECONDS`, else 25 seconds (ADR 0049). A
/// malformed environment value is an error only when the flag is absent.
pub fn resolve_shutdown_grace(flag_seconds: Option<u64>) -> Result<std::time::Duration> {
    resolve_shutdown_grace_from(
        flag_seconds,
        std::env::var(SHUTDOWN_GRACE_ENV).ok().as_deref(),
    )
}

fn resolve_shutdown_grace_from(
    flag_seconds: Option<u64>,
    env_value: Option<&str>,
) -> Result<std::time::Duration> {
    if let Some(seconds) = flag_seconds {
        return Ok(std::time::Duration::from_secs(seconds));
    }
    match env_value {
        Some(value) => {
            let seconds: u64 = value.trim().parse().map_err(|err| {
                eyre!(
                    "{SHUTDOWN_GRACE_ENV} must be a whole number of seconds, got `{value}`: {err}"
                )
            })?;
            Ok(std::time::Duration::from_secs(seconds))
        }
        None => Ok(DEFAULT_SHUTDOWN_GRACE),
    }
}

/// The boot facts `GET /readyz` and `GET /graphs` report (ADR 0049), fixed
/// for the life of the process.
#[derive(Debug, Clone, Default)]
pub struct BootWitness {
    /// The applied revision's `config_digest`.
    pub booted_serving_digest: Option<String>,
    /// The ledger revision and CAS the snapshot was read from.
    pub state_revision: u64,
    pub state_cas: Option<String>,
}

/// What `load_server_settings` produces. RFC-011 cluster-only: the
/// server always boots from a cluster's applied revision into a
/// multi-graph deployment (N ≥ 1 graphs).
#[derive(Debug, Clone)]
pub enum ServerConfigMode {
    /// Cluster boot — `--cluster <dir | s3://… | az://…>` resolves the applied
    /// revision into per-graph startup configs plus an optional
    /// server-level policy.
    Multi {
        /// Per-graph startup configs, sorted by graph id (BTreeMap
        /// iteration order). The parallel-open loop iterates this.
        graphs: Vec<GraphStartupConfig>,
        /// The cluster boot source (config directory or storage root).
        /// Kept on the mode so future runtime mutation (deferred — see
        /// release notes) can locate the source of truth without
        /// re-parsing CLI args.
        config_path: PathBuf,
        /// Server-level Cedar policy for the management endpoints
        /// (`GET /graphs`). Wired into `GET /graphs` authorization.
        server_policy: Option<PolicySource>,
        /// The policy bound to `graph.og_catalog`: it governs reads of the
        /// engine catalogue scope, which every binary serves and no
        /// deployment creates.
        catalogue_policy: Option<PolicySource>,
    },
}

/// The route prefix of the engine catalogue scope, `/graphs/og_catalog`.
pub(crate) const CATALOGUE_ROUTE_PREFIX: &str = "/graphs/og_catalog";

/// Where a Cedar policy bundle comes from at startup. Cluster-local files are
/// used during config application; inline digest-verified catalog content is
/// used for serving, where the catalog may live on object storage and the
/// server must not re-read mutable state after the snapshot.
#[derive(Debug, Clone)]
pub enum PolicySource {
    File(PathBuf),
    Inline(String),
}

/// One graph's startup-time configuration: id, opened URI, optional
/// per-graph policy source. Constructed by `load_server_settings`
/// in multi mode; consumed by `serve`'s parallel open loop.
#[derive(Debug, Clone)]
pub struct GraphStartupConfig {
    /// A prior snapshot/settings refusal. Such entries retain their configured
    /// identity but never reach an engine open.
    pub startup_failure: Option<StartupFailure>,
    pub graph_id: String,
    pub uri: String,
    pub policy: Option<PolicySource>,
    /// Pre-resolved embedding config from an applied cluster provider profile.
    /// Legacy config paths leave this unset and continue to use env resolution.
    pub embedding: Option<omnigraph::embedding::EmbeddingConfig>,
    /// Full applied external Blob policy. Startup preparation projects it to
    /// server-safe bases exactly once before engine injection.
    pub external_blob_policy: omnigraph::ExternalBlobPolicy,
    /// Per-graph stored-query registry, loaded and identity-checked at
    /// settings-build time; type-checked against the schema when this
    /// graph's engine opens.
    pub queries: QueryRegistry,
}

/// Runtime routing for the server (RFC-011 cluster-only). Every
/// deployment serves cluster routes (`/graphs/{graph_id}/...`) backed by
/// a registry of N graphs (N ≥ 0). An applied empty cluster has no default
/// graph. The single-graph convenience
/// constructors build a one-graph registry keyed by `default`; the
/// cluster boot path builds an N-graph registry. There is no longer a
/// flat-route mode.
///
/// `config_path` is the boot source (the cluster directory or storage
/// root); preserved here so future runtime mutation (deferred) can find
/// the source of truth without re-parsing CLI args. The server treats
/// the source as operator-owned and never writes it.
///
/// All handler bodies are mode-agnostic — the routing middleware
/// (`resolve_graph_handle`) injects `serving::GraphRequest` as a request
/// extension by looking up the `{graph_id}` URL segment in the registry.
#[derive(Clone)]
pub struct GraphRouting {
    pub registry: Arc<GraphRegistry>,
    pub config_path: Option<PathBuf>,
}

#[derive(Clone)]
pub struct AppState {
    // All router/state clones retain the same root ownership. Normal HTTP
    // drain is not qualified native settlement, so the server never unlocks.
    cluster_admission: Option<omnigraph_cluster::ClusterAdmission>,
    deployments: Arc<deployment::DeploymentRuntime>,
    /// Recorded operations: the record gate, the admission gates and the
    /// runs this process holds.
    recorded: Arc<recorded_operations::RecordedOperations>,
    /// Runtime routing and availability for every configured graph.
    /// Middleware injects an admitted `serving::GraphRequest` or refuses a blocked
    /// graph before collecting its request body.
    routing: GraphRouting,
    /// Per-actor admission control. Process-wide, not per graph.
    workload: Arc<workload::WorkloadController>,
    operations: operations::OperationRuntime,
    bearer_tokens: Arc<[(BearerTokenHash, Arc<str>)]>,
    /// Whether a static bearer token may `read` a graph with no applied
    /// policy ([`ServerConfig::allow_reads_without_policy`]).
    allow_reads_without_policy: bool,
    data_token_trust: Option<Arc<data_tokens::DataTokenTrust>>,
    oidc_identity_trust: Option<Arc<oidc_identity::OidcIdentityTrust>>,
    /// MCP boot settings: the extra `Host` values `/mcp` admits.
    mcp: Arc<McpSettings>,
    /// Bounded process-wide ownership for queued served-export bytes. The
    /// response body and detached producer jointly retain each reservation.
    export_transport: export_transport::ExportTransport,
    /// What `/readyz` and `/graphs` report about the boot (ADR 0049).
    witness: Arc<BootWitness>,
    /// The index-coverage figure `/readyz` reports (a derived view).
    index_coverage: Arc<index_coverage::IndexCoverageView>,
    /// Set at the shutdown signal; `/readyz` answers 503 from then on.
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// Reported by `/readyz` so an orchestrator can check its own grace
    /// exceeds the server's.
    shutdown_grace: std::time::Duration,
    /// The process defaults every request's session starts from and `reset`
    /// returns to (the Session settings RFC): the settings definition's defaults, replaced
    /// by `serve` with the values `settings::from_env` read at startup.
    process_defaults: Arc<ProcessDefaults>,
}

/// The settings a process door seeds every session with, and where each
/// value came from (`default` or `env`).
#[derive(Debug, Clone)]
pub struct ProcessDefaults {
    pub settings: omnigraph::settings::SessionSettings,
    pub sources: omnigraph::settings::Sources,
}

impl Default for ProcessDefaults {
    fn default() -> Self {
        Self {
            settings: omnigraph::settings::SessionSettings::default(),
            sources: [omnigraph::settings::Source::Default; omnigraph::settings::DEFINITIONS.len()],
        }
    }
}

impl ProcessDefaults {
    /// Every definition row's variable, read once.
    ///
    /// # Errors
    ///
    /// A variable holding a value its setting refuses; the server does not
    /// start then.
    pub fn from_env() -> std::result::Result<Self, omnigraph::settings::SessionSettingsError> {
        let (settings, sources) = omnigraph::settings::from_env()?;
        Ok(Self { settings, sources })
    }
}

struct OpenedGraph {
    handle: Arc<GraphHandle>,
}

/// One boxed detail keeps `Result<_, ApiError>` cheap to move as new error
/// variants are added. The mutually exclusive representation is memory-only;
/// [`api::ErrorOutput`] remains the wire contract.
#[derive(Debug)]
pub struct ApiError {
    /// Every error the server answers names its registry code, and answers
    /// under one of that code's HTTP statuses: its usual one unless its
    /// details choose another.
    code: ErrorCode,
    message: Box<str>,
    details: Option<Box<ApiErrorDetails>>,
    completion_uncertain: bool,
    /// Set once the error follows an owned write, the only place an operation
    /// can have had effects: it came back through the owned-write boundary,
    /// or the request that raised it had submitted one. Errors of reads and
    /// refusals before admission never set it, so they never have effects.
    owned_write: bool,
    /// Set when an earlier step of the error's operation publishes on its own,
    /// as the fork a load makes of a missing branch does, so a refusal of a
    /// later step follows that publication.
    compound: bool,
    /// Set when the failing step published nothing itself: the engine proved
    /// it with no-effect or no-publication evidence, whatever the failure's
    /// type, or the failure's type is a refusal (`OmniError::is_refusal`).
    unpublished: bool,
    /// The outcome is unknown only for storage requests whose uncertainty
    /// is scoped to their own keys: a publication in doubt, whose late
    /// landing its version key fences (the version is created only if
    /// absent, so it lands before the branch's next publication or never),
    /// or an opaque storage failure, whose mutable keys the storage scope
    /// holds unsettled. Such an error reports its unknown outcome but does
    /// not contain the process.
    scoped_unknown: bool,
    /// The wait a refusal knows, in whole seconds, sent as `Retry-After` in
    /// place of the constant default. Two bytes keep `ApiError` within its
    /// size bound; provider waits are capped at 300 s.
    retry_after_seconds: Option<std::num::NonZeroU16>,
}

#[derive(Debug)]
enum ApiErrorDetails {
    MergeConflicts(Vec<api::MergeConflictOutput>),
    PublishedDatasetVersionConflict(api::PublishedDatasetVersionConflictOutput),
    ReadSetConflict(api::ReadSetConflictOutput),
    WriterFenced(api::WriterFencedOutput),
    KeyConflict(api::KeyConflictOutput),
    ResourceLimit(api::ResourceLimitOutput),
    BlobRange(api::BlobRangeOutput),
    ExternalBlobSource(api::ExternalBlobSourceOutput),
    RecoveryRequired(api::RecoveryRequiredOutput),
    PreconditionFailure(api::PreconditionFailureOutput),
    BlobPreconditionFailure(api::BlobPreconditionFailureOutput),
    ChangeFeedGap(api::ChangeFeedGapOutput),
    ChangeDiffRefusal(api::ChangeDiffRefusalOutput),
    BranchStartRefusal(api::BranchStartRefusalOutput),
    FullTextIndexRebuildRequired(api::FullTextIndexRebuildRequiredOutput),
    FullTextIndexRequired(api::FullTextIndexRequiredOutput),
    Diagnostic(api::DiagnosticOutput),
    /// Whether a 401 followed a presented bearer credential. The challenge
    /// layer renders it as `WWW-Authenticate`; the body carries nothing.
    Unauthenticated(challenge::Unauthenticated),
}

/// What a detail says about the operation that failed with it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetailClass {
    /// A refusal the engine gives before its one publication, so a refused
    /// publication did not happen.
    Refusal,
    /// Something must be resolved or built before the operation can run.
    Recovery,
    /// A read's refusal, which says nothing of a write's effects.
    Read,
}

impl ApiErrorDetails {
    /// Exhaustive, so a new detail must decide whether it refuses before
    /// publication.
    fn class(&self) -> DetailClass {
        match self {
            Self::MergeConflicts(_)
            | Self::PublishedDatasetVersionConflict(_)
            | Self::ReadSetConflict(_)
            | Self::WriterFenced(_)
            | Self::KeyConflict(_)
            | Self::ResourceLimit(_)
            | Self::ExternalBlobSource(_)
            | Self::PreconditionFailure(_)
            | Self::BlobPreconditionFailure(_)
            | Self::BranchStartRefusal(_)
            | Self::Diagnostic(_)
            | Self::Unauthenticated(_) => DetailClass::Refusal,
            Self::RecoveryRequired(_)
            | Self::FullTextIndexRebuildRequired(_)
            | Self::FullTextIndexRequired(_) => DetailClass::Recovery,
            Self::BlobRange(_) | Self::ChangeFeedGap(_) | Self::ChangeDiffRefusal(_) => {
                DetailClass::Read
            }
        }
    }
}

impl AppState {
    /// Logical server owners only; this is not an engine-reuse/drain proof.
    /// Embedding hosts must close admission on shutdown and wait for these
    /// owners. An uncertain result requires process containment. `serve`
    /// provides that supervision and its absolute watchdog deadline.
    pub fn operation_runtime(&self) -> &operations::OperationRuntime {
        &self.operations
    }

    /// Prepare a bounded transition that can resume only this exact serving
    /// view. It changes neither the schema nor any query/policy/provider binding.
    /// The transition retains this process runtime; shutdown and uncertain
    /// completion cannot be bypassed by supplying a different runtime.
    pub fn prepare_same_view(
        &self,
        key: &GraphKey,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<serving::PreparedTransition, serving::ServingTransitionError> {
        self.routing
            .registry
            .prepare_same_view(&self.operations, key, deadline)
    }

    // Startup only, before a router or transition can expose this state.
    fn with_operations(mut self, operations: operations::OperationRuntime) -> Self {
        self.operations = operations;
        self
    }

    /// Canonical single-mode constructor. Every other `new_*` / `open_*`
    /// helper is a thin convenience wrapper around this one. Builds the
    /// engine + per-graph policy through `build_single_mode`, which
    /// applies `Omnigraph::with_policy` so HTTP-layer and engine-layer
    /// policy can never diverge — there is no "policy installed on HTTP
    /// but not on engine" representable state (closes the prior
    /// `with_policy_engine` footgun that reused the engine `Arc`
    /// without re-applying `with_policy`).
    pub fn new_single(
        uri: String,
        db: Omnigraph,
        bearer_tokens: Vec<(String, String)>,
        policy_engine: Option<PolicyEngine>,
        workload: workload::WorkloadController,
    ) -> Self {
        let bearer_tokens = hash_bearer_tokens(bearer_tokens);
        let per_graph_policy = policy_engine.map(Arc::new);
        Self::build_single_mode(
            uri,
            db,
            bearer_tokens,
            per_graph_policy,
            Arc::new(workload),
            None,
        )
    }

    /// Like `new_single`, but attaches a pre-validated stored-query
    /// registry. Private — the production single-mode boot path
    /// (`open_single_with_queries`) is the only caller; every public
    /// `new_*` constructor builds with no stored queries.
    fn new_single_with_queries(
        uri: String,
        db: Omnigraph,
        bearer_tokens: Vec<(String, String)>,
        policy_engine: Option<PolicyEngine>,
        workload: workload::WorkloadController,
        queries: Option<Arc<QueryRegistry>>,
    ) -> Self {
        let bearer_tokens = hash_bearer_tokens(bearer_tokens);
        let per_graph_policy = policy_engine.map(Arc::new);
        Self::build_single_mode(
            uri,
            db,
            bearer_tokens,
            per_graph_policy,
            Arc::new(workload),
            queries,
        )
    }

    pub fn new(uri: String, db: Omnigraph) -> Self {
        Self::new_single(
            uri,
            db,
            Vec::new(),
            None,
            workload::WorkloadController::from_env(),
        )
    }

    pub fn new_with_bearer_token(uri: String, db: Omnigraph, bearer_token: Option<String>) -> Self {
        let bearer_tokens = normalize_bearer_token(bearer_token)
            .into_iter()
            .map(|token| ("default".to_string(), token))
            .collect();
        Self::new_with_bearer_tokens(uri, db, bearer_tokens)
    }

    pub fn new_with_bearer_tokens(
        uri: String,
        db: Omnigraph,
        bearer_tokens: Vec<(String, String)>,
    ) -> Self {
        Self::new_single(
            uri,
            db,
            bearer_tokens,
            None,
            workload::WorkloadController::from_env(),
        )
    }

    pub fn new_with_bearer_tokens_and_policy(
        uri: String,
        db: Omnigraph,
        bearer_tokens: Vec<(String, String)>,
        policy_engine: Option<PolicyEngine>,
    ) -> Self {
        Self::new_single(
            uri,
            db,
            bearer_tokens,
            policy_engine,
            workload::WorkloadController::from_env(),
        )
    }

    /// Construct with a caller-provided [`workload::WorkloadController`].
    /// Tests and benches use this to override per-actor caps without
    /// mutating global env vars (unsafe in Rust 2024 once the async
    /// runtime is up — `setenv` isn't thread-safe). For tests that also
    /// need a custom `PolicyEngine`, use [`new_single`] directly.
    pub fn new_with_workload(
        uri: String,
        db: Omnigraph,
        bearer_tokens: Vec<(String, String)>,
        workload: workload::WorkloadController,
    ) -> Self {
        Self::new_single(uri, db, bearer_tokens, None, workload)
    }

    pub async fn open(uri: impl Into<String>) -> Result<Self> {
        Self::open_with_bearer_token(uri, None).await
    }

    pub async fn open_with_bearer_token(
        uri: impl Into<String>,
        bearer_token: Option<String>,
    ) -> Result<Self> {
        let bearer_tokens = normalize_bearer_token(bearer_token)
            .into_iter()
            .map(|token| ("default".to_string(), token))
            .collect();
        Self::open_with_bearer_tokens(uri, bearer_tokens).await
    }

    pub async fn open_with_bearer_tokens(
        uri: impl Into<String>,
        bearer_tokens: Vec<(String, String)>,
    ) -> Result<Self> {
        let uri = normalize_root_uri(&uri.into()).wrap_err("normalize graph URI")?;
        let admission = acquire_server_graph_admission(&uri).await?;
        let expected = expected_server_schema_contract(admission.as_ref(), &uri)?;
        let db = open_server_engine(&uri, admission.as_ref()).await?;
        let db = claim_serving_main(db, admission.as_ref(), expected.as_ref()).await?;
        let mut state = Self::new_with_bearer_tokens(uri, db, bearer_tokens);
        state.cluster_admission = admission;
        Ok(state)
    }

    pub async fn open_with_bearer_tokens_and_policy(
        uri: impl Into<String>,
        bearer_tokens: Vec<(String, String)>,
        policy_file: Option<&PathBuf>,
    ) -> Result<Self> {
        Self::open_single_with_queries(uri, bearer_tokens, policy_file, QueryRegistry::default())
            .await
    }

    /// Single-mode boot with a stored-query registry: open the engine,
    /// **type-check the registry against the live schema and refuse to
    /// start on a breakage** (same posture as bad policy YAML), log
    /// non-blocking warnings, then attach the registry to the handle.
    /// With an empty registry the check is a no-op and no registry is
    /// attached — that is the path `open_with_bearer_tokens_and_policy`
    /// (no stored queries) takes.
    pub async fn open_single_with_queries(
        uri: impl Into<String>,
        bearer_tokens: Vec<(String, String)>,
        policy_file: Option<&PathBuf>,
        queries: QueryRegistry,
    ) -> Result<Self> {
        Self::open_single_with_queries_for_graph_id(uri, bearer_tokens, policy_file, queries, None)
            .await
    }

    async fn open_single_with_queries_for_graph_id(
        uri: impl Into<String>,
        bearer_tokens: Vec<(String, String)>,
        policy_file: Option<&PathBuf>,
        queries: QueryRegistry,
        graph_id: Option<String>,
    ) -> Result<Self> {
        // The "policy requires tokens" invariant is enforced once by
        // `classify_server_runtime_state` in `serve()`, before either
        // single-mode or multi-mode construction is reached. By the
        // time we get here, the (policy, no-tokens) combination has
        // already been rejected — no second bail needed.
        let uri = normalize_root_uri(&uri.into()).wrap_err("normalize graph URI")?;
        let graph_id = graph_id.unwrap_or_else(|| uri.clone());
        let admission = acquire_server_graph_admission(&uri).await?;
        let expected = expected_server_schema_contract(admission.as_ref(), &uri)?;
        let policy_engine = match policy_file {
            Some(path) => Some(PolicyEngine::load_graph(path, &graph_id)?),
            None => None,
        };
        let db = open_server_engine(&uri, admission.as_ref()).await?;
        verify_server_schema_contract(&db, expected.as_ref())?;

        // Validate the registry against the live schema and resolve it to
        // an attachable handle (refuse boot on breakage).
        let registry = validate_and_attach(queries, &db.catalog(), &graph_id)?;
        let db = claim_serving_main(db, admission.as_ref(), expected.as_ref()).await?;

        let mut state = Self::new_single_with_queries(
            uri,
            db,
            bearer_tokens,
            policy_engine,
            workload::WorkloadController::from_env(),
            registry,
        );
        state.cluster_admission = admission;
        Ok(state)
    }

    /// Single-graph convenience construction (RFC-011 cluster-only):
    /// wraps the bare engine + per-graph policy in a `GraphHandle` keyed
    /// by `default`, then builds a one-graph registry so the deployment
    /// serves the same `/graphs/{graph_id}/...` cluster routes as any
    /// other. Per-graph policy enforcement on the engine is
    /// re-applied via `Omnigraph::with_policy` so HTTP and engine layers
    /// can never diverge.
    fn build_single_mode(
        uri: String,
        db: Omnigraph,
        bearer_tokens: Arc<[(BearerTokenHash, Arc<str>)]>,
        policy_engine: Option<Arc<PolicyEngine>>,
        workload: Arc<workload::WorkloadController>,
        queries: Option<Arc<QueryRegistry>>,
    ) -> Self {
        // Engine-layer policy gate. With a per-graph policy
        // installed, every `_as` writer on `Omnigraph` calls into the
        // PolicyChecker. Handlers retain an HTTP-layer first gate so served
        // requests fail before their write bodies are interpreted; the engine
        // repeats the authoritative actor-aware decision at the write boundary.
        let db = if let Some(policy) = policy_engine.as_ref() {
            let checker = Arc::clone(policy) as Arc<dyn omnigraph_policy::PolicyChecker>;
            db.with_policy(checker)
        } else {
            db
        };
        // The convenience constructors address the single graph by the
        // reserved id `default` — both the registry key and the URL
        // segment (`/graphs/default/...`).
        let uri = normalize_root_uri(&uri).unwrap_or(uri);
        let graph_id = GraphId::try_from("default").expect("'default' is a valid GraphId");
        let key = GraphKey::cluster(graph_id);
        let handle = Arc::new(GraphHandle {
            key,
            uri,
            engine: Arc::new(db),
            policy: policy_engine,
            queries,
        });
        let registry = Arc::new(
            GraphRegistry::from_handles(vec![handle])
                .expect("a single handle never collides on graph id"),
        );
        Self {
            cluster_admission: None,
            deployments: Arc::new(deployment::DeploymentRuntime::default()),
            recorded: Arc::new(recorded_operations::RecordedOperations::default()),
            routing: GraphRouting {
                registry,
                config_path: None,
            },
            workload,
            bearer_tokens,
            data_token_trust: None,
            oidc_identity_trust: None,
            allow_reads_without_policy: false,
            mcp: Arc::new(McpSettings::default()),
            operations: operations::OperationRuntime::new(),
            export_transport: export_transport::ExportTransport::with_defaults(),
            witness: Arc::new(BootWitness::default()),
            index_coverage: Arc::default(),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            process_defaults: Arc::new(ProcessDefaults::default()),
        }
    }

    /// Multi-mode constructor — used by the startup loop. Operators
    /// reach this by invoking `omnigraph-server --cluster <dir|s3://...|az://...>`.
    ///
    /// Caller supplies the already-opened `GraphHandle`s and (optionally)
    /// the path to the source cluster. `server_policy` is loaded from the
    /// cluster-scoped policy binding if configured.
    pub fn new_multi(
        handles: Vec<Arc<GraphHandle>>,
        bearer_tokens: Vec<(String, String)>,
        server_policy: Option<PolicyEngine>,
        workload: workload::WorkloadController,
        config_path: Option<PathBuf>,
    ) -> std::result::Result<Self, InsertError> {
        Self::new_multi_entries(
            handles.into_iter().map(GraphEntry::ready).collect(),
            bearer_tokens,
            server_policy,
            workload,
            config_path,
        )
    }

    /// Construct the complete startup inventory, including unavailable graphs.
    pub fn new_multi_entries(
        entries: Vec<GraphEntry>,
        bearer_tokens: Vec<(String, String)>,
        server_policy: Option<PolicyEngine>,
        workload: workload::WorkloadController,
        config_path: Option<PathBuf>,
    ) -> std::result::Result<Self, InsertError> {
        validate_embedded_policy(server_policy.as_ref())?;
        Self::new_multi_entries_admitted(
            entries,
            bearer_tokens,
            server_policy,
            workload,
            config_path,
            None,
        )
    }

    fn new_multi_entries_admitted(
        entries: Vec<GraphEntry>,
        bearer_tokens: Vec<(String, String)>,
        server_policy: Option<PolicyEngine>,
        workload: workload::WorkloadController,
        config_path: Option<PathBuf>,
        cluster_admission: Option<omnigraph_cluster::ClusterAdmission>,
    ) -> std::result::Result<Self, InsertError> {
        let bearer_tokens = hash_bearer_tokens(bearer_tokens);
        let registry = Arc::new(GraphRegistry::from_entries(entries)?);
        registry.initialize_server_policy(server_policy.map(Arc::new));
        Ok(Self {
            cluster_admission,
            deployments: Arc::new(deployment::DeploymentRuntime::default()),
            recorded: Arc::new(recorded_operations::RecordedOperations::default()),
            routing: GraphRouting {
                registry,
                config_path,
            },
            workload: Arc::new(workload),
            bearer_tokens,
            data_token_trust: None,
            oidc_identity_trust: None,
            allow_reads_without_policy: false,
            mcp: Arc::new(McpSettings::default()),
            operations: operations::OperationRuntime::new(),
            export_transport: export_transport::ExportTransport::with_defaults(),
            witness: Arc::new(BootWitness::default()),
            index_coverage: Arc::default(),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            process_defaults: Arc::new(ProcessDefaults::default()),
        })
    }

    /// Install the policy of the engine catalogue scope; `serve` passes the
    /// `graph.og_catalog` binding's, a deployment activation replaces it.
    pub fn set_catalogue_policy(&self, policy: Option<PolicyEngine>) {
        self.routing
            .registry
            .initialize_catalogue_policy(policy.map(Arc::new));
    }

    pub(crate) fn catalogue_policy(&self) -> Option<Arc<PolicyEngine>> {
        self.routing
            .registry
            .snapshot_ref()
            .catalogue_policy
            .clone()
    }

    /// Attach the boot witness `/readyz` reports and the flag shutdown sets
    /// (ADR 0049). `serve` calls this; a test may build its own.
    #[must_use]
    pub fn with_boot_witness(
        mut self,
        witness: BootWitness,
        draining: Arc<std::sync::atomic::AtomicBool>,
        shutdown_grace: std::time::Duration,
    ) -> Self {
        self.witness = Arc::new(witness);
        self.draining = draining;
        self.shutdown_grace = shutdown_grace;
        self
    }

    /// Attach the process defaults every session starts from (the Session settings RFC).
    /// `serve` passes the environment's; a test may seed its own.
    #[must_use]
    pub fn with_process_defaults(mut self, defaults: ProcessDefaults) -> Self {
        self.process_defaults = Arc::new(defaults);
        self
    }

    /// The bytes one Blob put may store, inclusive: the process
    /// `write_max_bytes`, at most `BLOB_WRITE_MAX_BYTES`. A put takes no
    /// request settings. Ingress reserves this much for an unknown length
    /// and uses the declared size for a body that fits.
    pub(crate) fn blob_put_limit(&self) -> u64 {
        self.process_defaults
            .settings
            .write_max_bytes()
            .min(omnigraph::BLOB_WRITE_MAX_BYTES)
    }

    /// The process `change_lineage`, which the REST change routes read
    /// under: they take no request settings (the Session settings RFC).
    pub(crate) fn change_lineage(&self) -> omnigraph::settings::ChangeLineage {
        self.process_defaults.settings.change_lineage()
    }

    /// One session for one request: the process defaults, then the typed
    /// `settings` field with source `request`. The source's own `set` lines
    /// apply inside the session method that runs the text.
    pub(crate) fn session(
        &self,
        handle: &GraphHandle,
        request: Option<&api::SettingsRequest>,
    ) -> std::result::Result<omnigraph::Session, ApiError> {
        let mut session = handle.engine.session(
            self.process_defaults.settings.clone(),
            self.process_defaults.sources,
        );
        for (id, value) in request
            .map(api::SettingsRequest::assignments)
            .unwrap_or_default()
        {
            session
                .set(id, &value, omnigraph::settings::Source::Request)
                .map_err(|error| ApiError::bad_request(error.to_string()))?;
        }
        refuse_raised_budgets(session.settings(), &self.process_defaults.settings)?;
        Ok(session)
    }

    /// Runtime routing accessor. Handlers don't typically inspect this —
    /// they extract `serving::GraphRequest` via the routing middleware — but
    /// `server_graphs_list` reads the registry through it.
    pub fn routing(&self) -> &GraphRouting {
        &self.routing
    }

    /// Attach already validated boot trust. Production validates the root
    /// before opening any graph; embedded HTTP hosts own their boot binding.
    #[must_use]
    pub fn with_data_token_trust(mut self, trust: data_tokens::DataTokenTrust) -> Self {
        self.data_token_trust = Some(Arc::new(trust));
        self
    }

    /// Attach public OIDC identity admission validated against the serving root.
    #[must_use]
    pub fn with_oidc_identity_trust(
        mut self,
        trust: Arc<oidc_identity::OidcIdentityTrust>,
    ) -> Self {
        self.oidc_identity_trust = Some(trust);
        self
    }

    /// Attach the MCP boot settings `/mcp` reads for every request.
    #[must_use]
    pub fn with_mcp_settings(mut self, mcp: McpSettings) -> Self {
        self.mcp = Arc::new(mcp);
        self
    }

    /// Attach the recorded-operation settings; the routes are off without
    /// them.
    #[must_use]
    pub fn with_operation_settings(mut self, settings: OperationSettings) -> Self {
        self.recorded = Arc::new(recorded_operations::RecordedOperations::new(settings));
        self
    }

    /// Let every static bearer token `read` a graph with no applied policy,
    /// the behaviour before reads were denied like every other action
    /// ([`ServerConfig::allow_reads_without_policy`]).
    #[must_use]
    pub fn with_reads_without_policy(mut self, allow: bool) -> Self {
        self.allow_reads_without_policy = allow;
        self
    }

    pub(crate) fn mcp_settings(&self) -> &McpSettings {
        &self.mcp
    }

    pub(crate) fn oidc_resource_metadata(&self) -> Option<serde_json::Value> {
        self.oidc_identity_trust
            .as_ref()
            .map(|trust| trust.resource_metadata())
    }

    pub(crate) fn oidc_resource_url(&self) -> Option<String> {
        self.oidc_resource_metadata()?
            .get("resource")?
            .as_str()
            .map(str::to_owned)
    }

    /// Whether any bearer credential can authenticate a request: static
    /// tokens, signed data tokens or OIDC. Fixed at construction.
    pub(crate) fn has_credential_source(&self) -> bool {
        !self.bearer_tokens.is_empty()
            || self.data_token_trust.is_some()
            || self.oidc_identity_trust.is_some()
    }

    fn requires_bearer_auth(&self) -> bool {
        if !self.bearer_tokens.is_empty()
            || self.data_token_trust.is_some()
            || self.oidc_identity_trust.is_some()
        {
            return true;
        }
        let snapshot = self.routing.registry.snapshot_ref();
        if snapshot.server_policy.is_some() || snapshot.catalogue_policy.is_some() {
            return true;
        }
        // Any per-graph policy also requires auth — otherwise the
        // policy gate would receive unauthenticated requests. Reading
        // the cached `any_per_graph_policy` flag off the registry
        // snapshot is O(1).
        snapshot.any_per_graph_policy
    }

    /// The actor a bearer token resolves to: a static token, then a signed
    /// data token, then OIDC. Only OIDC tells a refused token from an
    /// unadmitted or temporarily unverifiable identity; every other miss is
    /// an invalid token.
    fn authenticate_bearer_token(
        &self,
        provided_token: &str,
    ) -> std::result::Result<AuthenticatedActor, oidc_identity::OidcRefusal> {
        // Hash the incoming token and compare against every stored digest in
        // constant time. Iterate all entries unconditionally so total work —
        // and therefore response timing — doesn't depend on which slot matches.
        let provided_hash = hash_bearer_token(provided_token);
        let mut matched: Option<Arc<str>> = None;
        for (hash, actor) in self.bearer_tokens.iter() {
            if bool::from(hash.ct_eq(&provided_hash)) && matched.is_none() {
                matched = Some(Arc::clone(actor));
            }
        }
        if let Some(actor) = matched {
            return Ok(AuthenticatedActor::cluster_static(actor)
                .with_policy_less_reads(self.allow_reads_without_policy));
        }
        let Some(now) = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .map(|elapsed| elapsed.as_secs())
        else {
            return Err(oidc_identity::OidcRefusal::Invalid);
        };
        if let Some(actor) = self
            .data_token_trust
            .as_ref()
            .and_then(|trust| trust.verify_authenticated_at(provided_token, now))
        {
            return Ok(actor);
        }
        match (self.oidc_identity_trust.as_ref(), i64::try_from(now)) {
            (Some(trust), Ok(now)) => trust.check_at(provided_token, now),
            _ => Err(oidc_identity::OidcRefusal::Invalid),
        }
    }
}

/// Refuse request settings that raise a resource budget past this server's
/// ceiling: the larger of its own value and the built-in default. A served
/// request may lower `traversal_work_limit`, `query_memory_bytes`,
/// `write_max_bytes` and `load_source_max_bytes`, or raise one back to the
/// default an operator lowered it from; going further is the operator's
/// decision, made through the process environment, since a raised budget is
/// work or memory one request may hold.
pub(crate) fn refuse_raised_budgets(
    requested: &omnigraph::settings::SessionSettings,
    server: &omnigraph::settings::SessionSettings,
) -> std::result::Result<(), ApiError> {
    use omnigraph_compiler::settings::SettingId;
    let default = omnigraph::settings::SessionSettings::default();
    let budgets = [
        (
            SettingId::TraversalWorkLimit,
            requested.traversal_work_limit(),
            server
                .traversal_work_limit()
                .max(default.traversal_work_limit()),
        ),
        (
            SettingId::QueryMemoryBytes,
            requested.query_memory_bytes(),
            server
                .query_memory_bytes()
                .max(default.query_memory_bytes()),
        ),
        (
            SettingId::WriteMaxBytes,
            requested.write_max_bytes(),
            server.write_max_bytes().max(default.write_max_bytes()),
        ),
        (
            SettingId::LoadSourceMaxBytes,
            requested.load_source_max_bytes(),
            server
                .load_source_max_bytes()
                .max(default.load_source_max_bytes()),
        ),
    ];
    for (id, asked, limit) in budgets {
        if asked > limit {
            return Err(ApiError::bad_request(format!(
                "setting `{}` = {asked} is above this server's ceiling of {limit}; the operator \
                 raises the ceiling with `{}`",
                id.name(),
                id.spec().env
            )));
        }
    }
    Ok(())
}

fn hash_bearer_tokens(bearer_tokens: Vec<(String, String)>) -> Arc<[(BearerTokenHash, Arc<str>)]> {
    let tokens: Vec<(BearerTokenHash, Arc<str>)> = bearer_tokens
        .into_iter()
        .map(|(actor, token)| (hash_bearer_token(&token), Arc::<str>::from(actor)))
        .collect();
    Arc::from(tokens)
}

impl ApiError {
    /// An error with `code` and no details, answered under the code's HTTP
    /// status. A definite refusal: nothing it reports may have taken effect
    /// unless it returns through an owned write.
    pub(crate) fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into().into_boxed_str(),
            details: None,
            completion_uncertain: false,
            owned_write: false,
            compound: false,
            unpublished: false,
            scoped_unknown: false,
            retry_after_seconds: None,
        }
    }

    fn with_details(mut self, details: ApiErrorDetails) -> Self {
        self.details = Some(Box::new(details));
        self
    }

    /// Append guidance to the message; the code, details and completion
    /// facts stay.
    pub(crate) fn with_hint(mut self, hint: &str) -> Self {
        self.message = format!("{}{hint}", self.message).into_boxed_str();
        self
    }

    /// HTTP 401, recording whether a bearer credential was presented so the
    /// response's challenge says which (RFC 6750 §3.1).
    pub(crate) fn unauthorized(
        reason: challenge::Unauthenticated,
        message: impl Into<String>,
    ) -> Self {
        Self::new(ErrorCode::Unauthorized, message)
            .with_details(ApiErrorDetails::Unauthenticated(reason))
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Forbidden, message)
    }

    /// HTTP 403 for a valid OIDC token whose subject this server does not
    /// admit. No challenge: signing in again cannot help.
    pub(crate) fn not_admitted() -> Self {
        Self::new(
            ErrorCode::NotAdmitted,
            "the signed-in identity is not admitted to this server",
        )
    }

    /// HTTP 503 for a valid OIDC token while the identity admission snapshot
    /// is expired or the clock lies outside it. Access returns with the next
    /// publication of the snapshot; signing in again cannot help.
    pub(crate) fn identity_admission_unavailable() -> Self {
        Self::new(
            ErrorCode::ServiceUnavailable,
            "OIDC identity admission is unavailable: the server's identity snapshot has expired; retry after its next publication",
        )
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::BadRequest, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message)
    }

    /// HTTP 405 Method Not Allowed: the path is routed but does not serve the
    /// request's method, which a client can tell from "no such resource".
    pub fn method_not_allowed(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::MethodNotAllowed, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, message)
    }

    /// HTTP 409 with [`ErrorCode::UnattachedCannotPublish`]: a publish
    /// addressed an unattached snapshot, a kind that never publishes; no
    /// durable effect happened.
    fn unattached_cannot_publish(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::UnattachedCannotPublish, message)
    }

    fn unsupported_media_type(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::UnsupportedMediaType, message)
    }

    pub(crate) fn range_not_satisfiable(start: u64, end: u64, length: u64) -> Self {
        // Keep the pre-existing `OmniError` display spelling stable while
        // adding the structured wire fields below.
        Self::new(
            ErrorCode::RangeNotSatisfiable,
            format!(
                "blob range [{start}, {end}) is not satisfiable for a value of length {length}"
            ),
        )
        .with_details(ApiErrorDetails::BlobRange(api::BlobRangeOutput {
            start,
            end,
            length,
        }))
    }

    /// HTTP 412 for a Blob read whose `If-Match` names no current
    /// representation. It has no write-precondition details because no write
    /// was attempted.
    pub(crate) fn blob_precondition_failed(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::PreconditionFailed, message)
    }

    /// HTTP 412 for a Blob write whose `If-Match` did not hold. The
    /// `blob_precondition_failure` detail carries the cell's current
    /// validator, and the response repeats it in `ETag` when there is one;
    /// it never carries the graph-commit `precondition_failure` detail.
    pub(crate) fn blob_write_precondition_failed(current_etag: Option<String>) -> Self {
        Self::new(
            ErrorCode::PreconditionFailed,
            format!(
                "Blob write precondition failed; the cell's current validator is {}",
                current_etag.as_deref().unwrap_or("<none>")
            ),
        )
        .with_details(ApiErrorDetails::BlobPreconditionFailure(
            api::BlobPreconditionFailureOutput { current_etag },
        ))
    }

    pub fn internal(message: impl Into<String>) -> Self {
        let mut error = Self::new(ErrorCode::Internal, message);
        error.completion_uncertain = true;
        error
    }

    /// The answer to a cluster diagnostic reporting a failed storage read of
    /// a control object (the state file, its lock, the operation record, a
    /// catalog payload), or `None` for any other diagnostic. Every caller maps a diagnostic it got
    /// before the request had effects, so nothing changed; the storage
    /// crate's class of the failure decides whether the same request can
    /// succeed later. Only positive transient evidence, or no typed evidence
    /// either way, answers 503 with `action: retry`; a failure that repeats
    /// on every read (bytes that are not text, an object over its bound,
    /// denied access, a broken backend contract) answers 500.
    pub(crate) fn failed_control_read(error: &omnigraph_cluster::Diagnostic) -> Option<Self> {
        use omnigraph::error::StorageFailureKind as Kind;
        let message = format!("[{}] {}", error.code, error.message);
        let answer = match error.storage_failure? {
            Kind::Transient | Kind::Unknown => Self::new(
                ErrorCode::ServiceUnavailable,
                format!("{message}; nothing changed, retry the same request"),
            ),
            Kind::Precondition => Self::conflict(message),
            Kind::Configuration | Kind::Permanent | Kind::NotFound => Self::internal(format!(
                "{message}; nothing changed, and the same request fails until the stored object \
                 or the storage configuration is repaired"
            )),
        };
        Some(answer.applied_nothing())
    }

    /// Refusal before an operation acquires ownership in a closed runtime.
    fn admission_closed() -> Self {
        Self::new(
            ErrorCode::ServiceUnavailable,
            "server operation admission is closed; reconcile any prior write before retrying",
        )
    }

    /// The HTTP status a response to this error sends: the status of the code
    /// it answers under, so a write the server could not settle sends 500
    /// whatever failed underneath. The response is built from it, and every
    /// log of an error's status reads it, so the two cannot disagree. It
    /// judges the facts the error carries; a response first adds its
    /// request's.
    pub(crate) fn status(&self) -> StatusCode {
        let code = self.answered_code(self.disposition());
        // A code no HTTP response carries belongs to MCP results, which never
        // become a response; reaching one here is a server failure.
        code.http_statuses()
            .first()
            .copied()
            .and_then(|status| StatusCode::from_u16(status).ok())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
    }

    /// The code a response to this error carries. A write the server could
    /// not settle is named by what its caller must do, whatever failed
    /// underneath; a recovery intent keeps its own code.
    fn answered_code(&self, disposition: api::DispositionOutput) -> ErrorCode {
        if disposition.action == api::DispositionAction::Reconcile && self.completion_uncertain {
            ErrorCode::OutcomeUnknown
        } else {
            self.code
        }
    }

    /// The human-readable message body, used by tests to assert the wire
    /// contract does not leak substrate detail.
    #[cfg(test)]
    pub(crate) fn message(&self) -> &str {
        &self.message
    }

    /// HTTP 424 Failed Dependency for an external Blob source that passed the
    /// graph's admission policy but could not be probed or read, with the
    /// `external_blob_source` detail.
    fn external_blob_source(uri: String, reason: String) -> Self {
        let message = format!("external blob source '{uri}' is unavailable: {reason}");
        Self::new(ErrorCode::ExternalBlobSource, message).with_details(
            ApiErrorDetails::ExternalBlobSource(api::ExternalBlobSourceOutput { uri, reason }),
        )
    }

    /// HTTP 429 Too Many Requests. The actor or server is at capacity.
    /// Clients should respect the `Retry-After` header.
    pub fn too_many_requests(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TooManyRequests, message)
    }

    /// Convert a `WorkloadController` rejection into the matching
    /// `ApiError` variant.
    pub fn from_workload_reject(reject: workload::RejectReason) -> Self {
        match reject {
            workload::RejectReason::InFlightCountExceeded { .. }
            | workload::RejectReason::ByteBudgetExceeded { .. }
            | workload::RejectReason::GlobalInFlightCountExceeded { .. }
            | workload::RejectReason::GlobalByteBudgetExceeded { .. }
            | workload::RejectReason::ActiveActorLimitExceeded { .. }
            | workload::RejectReason::IngressInFlightCountExceeded { .. }
            | workload::RejectReason::IngressByteBudgetExceeded { .. }
            | workload::RejectReason::ReadIngressInFlightCountExceeded { .. }
            | workload::RejectReason::ReadIngressByteBudgetExceeded { .. } => {
                Self::too_many_requests(reject.to_string())
            }
            workload::RejectReason::IngressReservationExceeded { .. } => {
                Self::internal(reject.to_string())
            }
        }
    }

    fn merge_conflict(conflicts: Vec<api::MergeConflictOutput>) -> Self {
        Self::conflict(summarize_merge_conflicts(&conflicts))
            .with_details(ApiErrorDetails::MergeConflicts(conflicts))
    }

    fn published_dataset_version_conflict(
        message: String,
        details: api::PublishedDatasetVersionConflictOutput,
    ) -> Self {
        Self::conflict(message)
            .with_details(ApiErrorDetails::PublishedDatasetVersionConflict(details))
    }

    fn read_set_conflict(message: String, details: api::ReadSetConflictOutput) -> Self {
        Self::conflict(message).with_details(ApiErrorDetails::ReadSetConflict(details))
    }

    /// HTTP 409 `writer_fenced`: the branch's writer epoch refused a publish
    /// or a claim before its put, with the `writer_fenced` detail.
    fn writer_fenced(message: String, details: api::WriterFencedOutput) -> Self {
        Self::new(ErrorCode::WriterFenced, message)
            .with_details(ApiErrorDetails::WriterFenced(details))
    }

    fn key_conflict(message: String, details: api::KeyConflictOutput) -> Self {
        Self::conflict(message).with_details(ApiErrorDetails::KeyConflict(details))
    }

    /// HTTP 413: the operation exceeds a bounded resource, with the
    /// `resource_limit` detail naming it.
    fn resource_limit(message: String, details: api::ResourceLimitOutput) -> Self {
        Self::new(ErrorCode::PayloadTooLarge, message)
            .with_details(ApiErrorDetails::ResourceLimit(details))
    }

    fn recovery_required(message: String, operation_id: String) -> Self {
        Self::new(ErrorCode::RecoveryRequired, message).with_details(
            ApiErrorDetails::RecoveryRequired(api::RecoveryRequiredOutput { operation_id }),
        )
    }

    /// HTTP 412 Precondition Failed — an
    /// `Omnigraph-If-Graph-Commit` graph-head precondition no longer holds,
    /// with the `precondition_failure` detail.
    fn precondition_failed(message: String, details: api::PreconditionFailureOutput) -> Self {
        Self::new(ErrorCode::PreconditionFailed, message)
            .with_details(ApiErrorDetails::PreconditionFailure(details))
    }

    /// HTTP 410 Gone — retained history can no longer reconstruct a change
    /// continuation, with the `change_feed_gap` detail; the baseline
    /// handshake is the only recovery.
    fn change_feed_gap(cursor: Option<String>, first_unreadable_commit_id: String) -> Self {
        Self::new(
            ErrorCode::ChangeFeedGap,
            format!("change feed gap at commit '{first_unreadable_commit_id}'"),
        )
        .with_details(ApiErrorDetails::ChangeFeedGap(api::ChangeFeedGapOutput {
            cursor,
            first_unreadable_commit_id,
        }))
    }

    /// HTTP 409 Conflict — a well-formed entity-diff request this commit
    /// cannot satisfy (parentless genesis or an unprovable schema boundary).
    fn change_diff_refusal(message: String, details: api::ChangeDiffRefusalOutput) -> Self {
        Self::conflict(message).with_details(ApiErrorDetails::ChangeDiffRefusal(details))
    }

    /// HTTP 409. `branch create` cannot start at the commit `from` named, and nothing
    /// was created. The `branch_start_refusal` detail carries the reason.
    fn branch_start_refusal(message: String, details: api::BranchStartRefusalOutput) -> Self {
        Self::new(ErrorCode::BranchStartRefusal, message)
            .with_details(ApiErrorDetails::BranchStartRefusal(details))
    }

    /// A refused query: HTTP 400 with the one-line message, plus the
    /// compiler's structured diagnostic when the refusal carries one.
    fn from_compiler(err: &omnigraph_compiler::error::CompilerError) -> Self {
        let mut response = Self::bad_request(err.to_string());
        if let Some(diagnostic) = err.diagnostic() {
            response.details = Some(Box::new(ApiErrorDetails::Diagnostic(
                api::DiagnosticOutput::from(diagnostic),
            )));
        }
        response
    }

    /// Mark an error as one an owned write returned. Only such an error can
    /// leave effects unknown.
    pub(crate) fn after_owned_write(mut self) -> Self {
        self.owned_write = true;
        self
    }

    /// Mark an error as a definite refusal that applied nothing: the store
    /// refused the write, or the server refused it before sending one. Its
    /// effects are none even after an owned write started, as an engine
    /// step's proof that it published nothing makes them.
    pub(crate) fn applied_nothing(mut self) -> Self {
        self.completion_uncertain = false;
        self.unpublished = true;
        self
    }

    /// Carry what the request being served has done onto the error itself.
    /// That record is task-local, so an error that crosses into another task
    /// on its way to a response, as an MCP tool call's does, takes it along.
    pub(crate) fn with_request_facts(mut self) -> Self {
        self.owned_write |= crate::operations::request_submitted_write();
        self
    }

    /// What the operation did and what its caller should do next.
    ///
    /// Before a request submits an owned write nothing it does has effects, so
    /// every error there took none. Once it has, an error may follow effects:
    /// an uncertain completion may have published, and every error of a
    /// compound operation follows its earlier step, such as the branch a load
    /// forks before its rows. Otherwise only the refusals a write meets before
    /// it starts (authentication, the contract, the actor assertion, policy,
    /// admission capacity, a request precondition), the typed refusals an
    /// engine gives before its one publication, whether or not they carry
    /// details (a refused source or a malformed row answers a plain
    /// `bad_request`), and a step the engine proved published nothing took
    /// none; after an earlier step published, those leave that step's effects
    /// alone.
    ///
    /// The action is what the failing step asks of its caller, unless its
    /// effects are unknown, which must be reconciled first.
    fn disposition(&self) -> api::DispositionOutput {
        use api::{DispositionAction, DispositionEffects};
        let class = self.details.as_deref().map(ApiErrorDetails::class);
        // Something must be resolved or rebuilt before the operation can run.
        let recovery = class == Some(DetailClass::Recovery);
        let step = if recovery {
            DispositionAction::Recover
        } else {
            self.code.action()
        };
        let effects = if !self.owned_write {
            DispositionEffects::None
        } else if self.completion_uncertain {
            DispositionEffects::Unknown
        } else {
            let refused_before_start = matches!(
                self.code,
                ErrorCode::Unauthorized
                    | ErrorCode::NotAdmitted
                    | ErrorCode::ApiContractMismatch
                    | ErrorCode::ActorMismatch
                    | ErrorCode::Forbidden
                    | ErrorCode::PreconditionFailed
                    | ErrorCode::TooManyRequests
            );
            let typed_refusal = class == Some(DetailClass::Refusal);
            match (refused_before_start && !recovery) || typed_refusal || self.unpublished {
                true if self.compound => DispositionEffects::Partial,
                true => DispositionEffects::None,
                false => DispositionEffects::Unknown,
            }
        };
        let action = match effects {
            DispositionEffects::Unknown if !recovery => DispositionAction::Reconcile,
            _ => step,
        };
        api::DispositionOutput { effects, action }
    }

    pub(crate) fn completion_uncertain(&self) -> bool {
        self.completion_uncertain
    }

    /// A newer cluster admission displaces the entire serving process. An
    /// uncertain completion also closes admission unless scoped to its keys.
    pub(crate) fn contains_process(&self) -> bool {
        (self.completion_uncertain && !self.scoped_unknown)
            || matches!(self.details.as_deref(), Some(ApiErrorDetails::WriterFenced(fence))
                if fence.current_admission.is_some())
    }

    fn from_omni(err: OmniError) -> Self {
        Self::from_omni_settled(err, Self::with_request_facts)
    }

    /// [`Self::from_omni`] with `settle` giving the error its final facts
    /// before the warning reads its status: a served error carries its
    /// request's, and an embedded caller states its own, so the warning and
    /// the body agree on both paths.
    fn from_omni_settled(err: OmniError, settle: impl FnOnce(Self) -> Self) -> Self {
        let cause = redacted_cause::RedactedCause::of(&err);
        // An in-doubt publication's graph commit, logged as its own field: the
        // message that also names it can carry storage paths.
        let publication = err.publication_id().map(str::to_owned);
        // Every translation leaves through this one exit, an internal
        // replacement included, so the warning reads each one's settled facts.
        let response = settle(Self::translated(err));
        if response.completion_uncertain {
            // The record of a write's unknown outcome: the failure's class,
            // the status its response sends, and whether its uncertainty is
            // scoped to its keys and branch, never its message, which can
            // carry object URIs. It shares the request's span with the
            // containment log.
            tracing::warn!(
                status = %response.status(),
                ?cause,
                publication = publication.as_deref(),
                scoped = response.scoped_unknown,
                "engine failure without definite completion evidence"
            );
        }
        response
    }

    /// An engine failure's code, details and completion facts, before its
    /// operation's own. A failure naming invalid graph type metadata becomes
    /// an internal error, which takes no completion evidence from it.
    fn translated(err: OmniError) -> Self {
        let (err, evidence) = err.into_completion_evidence();
        // The engine's type of the failure says whether its step refused
        // before it moved the graph, whatever status and details it maps to.
        let refusal = err.is_refusal();
        let storage_outcome = err.is_manifest_publish_in_doubt()
            || matches!(&err, OmniError::Storage(_) | OmniError::Io(_));
        // Keep completion classification separate from HTTP status. Generic
        // DataFusion erases plan-vs-execution provenance: if an owned write
        // unexpectedly returns it, contain the epoch until typed engine
        // outcomes can prove pre-effect or settled completion.
        let uncertain = err.is_manifest_publish_in_doubt()
            || matches!(
                &err,
                OmniError::DataFusion(_) | OmniError::RecoveryRequired { .. }
            );
        let mut response = match err {
            OmniError::Compiler(err) => Self::from_compiler(&err),
            OmniError::DataFusion(message) => Self::bad_request(format!("query: {message}")),
            OmniError::Manifest(err) => match err.kind {
                ManifestErrorKind::BadRequest => Self::bad_request(err.message),
                ManifestErrorKind::NotFound => Self::not_found(err.message),
                ManifestErrorKind::Conflict => match err.details {
                    Some(ManifestConflictDetails::PublishedDatasetVersionMismatch {
                        type_key,
                        expected_published_dataset_version,
                        actual_published_dataset_version,
                    }) => {
                        let Ok((entity_kind, type_name)) = api::entity_type_parts(&type_key) else {
                            return Self::internal(
                                "published dataset conflict named invalid graph type metadata",
                            );
                        };
                        Self::published_dataset_version_conflict(
                            err.message,
                            api::PublishedDatasetVersionConflictOutput {
                                entity_kind,
                                type_name: type_name.to_string(),
                                expected_published_dataset_version,
                                actual_published_dataset_version,
                            },
                        )
                    }
                    Some(ManifestConflictDetails::ReadSetChanged {
                        member,
                        expected,
                        actual,
                    }) => Self::read_set_conflict(
                        err.message,
                        api::ReadSetConflictOutput {
                            member,
                            expected,
                            actual,
                        },
                    ),
                    Some(ManifestConflictDetails::UnattachedCannotPublish { .. }) => {
                        Self::unattached_cannot_publish(err.message)
                    }
                    Some(ManifestConflictDetails::WriterFenced {
                        held,
                        read,
                        current,
                    }) => Self::writer_fenced(
                        err.message,
                        api::WriterFencedOutput {
                            held,
                            read,
                            current,
                            admission: None,
                            current_admission: None,
                        },
                    ),
                    Some(ManifestConflictDetails::WriterAdmissionSuperseded {
                        held,
                        read,
                        current,
                        admission,
                        current_admission,
                    }) => Self::writer_fenced(
                        err.message,
                        api::WriterFencedOutput {
                            held,
                            read,
                            current,
                            admission,
                            current_admission: Some(current_admission),
                        },
                    ),
                    Some(ManifestConflictDetails::StagedObjectExpired(_)) => {
                        Self::new(ErrorCode::StagedObjectExpired, err.message)
                    }
                    _ => Self::conflict(err.message),
                },
                ManifestErrorKind::Internal => Self::internal(err.message),
            },
            OmniError::MergeConflicts(conflicts) => {
                let Ok(outputs) = conflicts
                    .iter()
                    .map(api::merge_conflict_output)
                    .collect::<std::result::Result<Vec<_>, _>>()
                else {
                    return Self::internal("merge conflict named invalid graph type metadata");
                };
                Self::merge_conflict(outputs)
            }
            OmniError::KeyConflict {
                type_key,
                entity_id,
            } => {
                let Ok((entity_kind, type_name)) = api::entity_type_parts(&type_key) else {
                    return Self::internal("key conflict named invalid graph type metadata");
                };
                Self::key_conflict(
                    format_key_conflict(entity_kind, type_name, entity_id.as_deref()),
                    api::KeyConflictOutput {
                        entity_kind,
                        type_name: type_name.to_string(),
                        entity_id,
                    },
                )
            }
            OmniError::ResourceLimitExceeded {
                resource,
                limit,
                actual,
            } => Self::resource_limit(
                OmniError::resource_limit(resource.clone(), limit, actual).to_string(),
                api::ResourceLimitOutput {
                    resource,
                    limit,
                    actual,
                },
            ),
            error @ OmniError::SnapshotReleased { .. } => {
                Self::new(ErrorCode::SnapshotReleased, error.to_string())
            }
            // Change paths rewrite this into a typed feed gap before it can
            // escape; anywhere else a reclaimed pinned version is an internal
            // retention surprise, not a caller error.
            OmniError::HistoricalVersionReclaimed {
                published_dataset_version,
            } => Self::internal(format!(
                "historical published dataset version {published_dataset_version} was reclaimed"
            )),
            error @ OmniError::FullTextIndexRebuildRequired { .. } => {
                let mut response = Self::conflict(error.to_string());
                let OmniError::FullTextIndexRebuildRequired { index, reason } = error else {
                    unreachable!()
                };
                response.details = Some(Box::new(ApiErrorDetails::FullTextIndexRebuildRequired(
                    api::FullTextIndexRebuildRequiredOutput { index, reason },
                )));
                response
            }
            error @ OmniError::FullTextIndexRequired { .. } => {
                let mut response = Self::conflict(error.to_string());
                let OmniError::FullTextIndexRequired { index } = error else {
                    unreachable!()
                };
                response.details = Some(Box::new(ApiErrorDetails::FullTextIndexRequired(
                    api::FullTextIndexRequiredOutput { index },
                )));
                response
            }
            // Caller-side continuation fault (decode, checksum, or scope). The
            // "change cursor rejected: " prefix is a stable contract so raw
            // HTTP clients can tell it from a genuine retention gap.
            OmniError::ChangeCursorRejected { reason } => {
                Self::bad_request(format!("change cursor rejected: {reason}"))
            }
            OmniError::BranchNotFound { branch } => {
                Self::not_found(format!("branch '{branch}' not found"))
            }
            error @ OmniError::BranchExists { .. } => {
                Self::new(ErrorCode::BranchExists, error.to_string())
            }
            error @ OmniError::BranchDeleted { .. } => {
                Self::new(ErrorCode::BranchDeleted, error.to_string())
            }
            error @ OmniError::BranchNotReady { .. } => {
                Self::new(ErrorCode::BranchNotReady, error.to_string())
            }
            error @ OmniError::ReadTargetNotFound { .. } => Self::not_found(error.to_string()),
            error @ OmniError::AmbiguousReadTarget { .. } => Self::bad_request(error.to_string()),
            error @ OmniError::BranchStartRefused { .. } => {
                let message = error.to_string();
                let OmniError::BranchStartRefused {
                    graph_commit_id,
                    reason,
                } = error
                else {
                    unreachable!()
                };
                let (reason, branch) = match reason {
                    BranchStartRefusal::SchemaChanged => {
                        (api::BranchStartRefusalReason::SchemaChanged, None)
                    }
                    BranchStartRefusal::BranchDeleted { branch } => {
                        (api::BranchStartRefusalReason::BranchDeleted, Some(branch))
                    }
                    BranchStartRefusal::UnpublishedCommit => {
                        (api::BranchStartRefusalReason::UnpublishedCommit, None)
                    }
                    BranchStartRefusal::UnattachedSnapshot => {
                        (api::BranchStartRefusalReason::UnattachedSnapshot, None)
                    }
                };
                Self::branch_start_refusal(
                    message,
                    api::BranchStartRefusalOutput {
                        reason,
                        graph_commit_id,
                        branch,
                    },
                )
            }
            // Retention loss under a change continuation: 410 with the
            // structured resume hint. Recovery is the baseline handshake.
            OmniError::ChangeFeedGap {
                cursor,
                first_unreadable_commit_id,
            } => Self::change_feed_gap(cursor, first_unreadable_commit_id),
            // Well-formed entity-diff requests this commit cannot satisfy:
            // 409 with the structured refusal reason.
            err @ OmniError::CommitHasNoParent { .. } => {
                let OmniError::CommitHasNoParent { graph_commit_id } = &err else {
                    unreachable!()
                };
                let details = api::ChangeDiffRefusalOutput {
                    reason: api::ChangeDiffRefusalReason::ParentlessCommit,
                    graph_commit_id: graph_commit_id.clone(),
                    type_name: None,
                };
                Self::change_diff_refusal(err.to_string(), details)
            }
            err @ OmniError::ChangeSchemaBoundary { .. } => {
                let OmniError::ChangeSchemaBoundary {
                    graph_commit_id,
                    type_name,
                } = &err
                else {
                    unreachable!()
                };
                let details = api::ChangeDiffRefusalOutput {
                    reason: api::ChangeDiffRefusalReason::SchemaBoundary,
                    graph_commit_id: graph_commit_id.clone(),
                    type_name: Some(type_name.clone()),
                };
                Self::change_diff_refusal(err.to_string(), details)
            }
            OmniError::RecoveryRequired {
                operation_id,
                reason,
            } => Self::recovery_required(
                format!("recovery required for operation {operation_id}: {reason}"),
                operation_id,
            ),
            OmniError::PreconditionFailed {
                branch,
                expected,
                actual,
            } => Self::precondition_failed(
                format!(
                    "precondition failed on branch '{branch}': expected head '{expected}' but current is {}",
                    actual.as_deref().unwrap_or("<absent>")
                ),
                api::PreconditionFailureOutput {
                    expected,
                    actual,
                    branch: Some(branch),
                },
            ),
            OmniError::BlobWritePreconditionFailed { current_etag } => {
                Self::blob_write_precondition_failed(current_etag)
            }
            err @ OmniError::ExternalBlobPolicy { .. } => Self::bad_request(err.to_string()),
            err @ OmniError::StoredExternalBlobDenied { .. } => Self::bad_request(err.to_string()),
            OmniError::ExternalBlobSource { uri, reason } => {
                Self::external_blob_source(uri, reason)
            }
            OmniError::BlobRangeNotSatisfiable { start, end, length } => {
                Self::range_not_satisfiable(start, end, length)
            }
            err @ OmniError::BlobIntegrity { .. } => Self::internal(err.to_string()),
            OmniError::Storage(failure) => Self::internal(failure.message),
            OmniError::RetryableCommitConflict(message) => {
                Self::conflict(format!("retryable storage commit conflict: {message}"))
            }
            // The embedding provider is refusing for rate; nothing was sent.
            err @ OmniError::EmbeddingProviderRateLimited { retry_after_ms } => {
                let mut refused = Self::too_many_requests(err.to_string());
                refused.retry_after_seconds = std::num::NonZeroU16::new(
                    u16::try_from(retry_after_ms.div_ceil(1_000).max(1)).unwrap_or(u16::MAX),
                );
                refused
            }
            OmniError::Io(err) => Self::internal(format!("io: {err}")),
            // Engine-layer policy enforcement. Authentication
            // middleware has already distinguished a missing/invalid bearer
            // (401); policy denials and evaluation failures surface as 403.
            // Most handlers also perform an HTTP-layer policy check. Clients
            // read this 403 as proof the write never started, so `enforce`
            // must precede every durable effect (docs/dev/writes.md).
            OmniError::Policy(message) => Self::forbidden(message),
            // `Omnigraph::init` against an existing graph URI in strict
            // mode. Not currently HTTP-reachable (POST /graphs was
            // pulled), but mapping is wired so the variant has a
            // single canonical translation when a future runtime
            // create endpoint lands.
            err @ OmniError::AlreadyInitialized { .. } => Self::conflict(err.to_string()),
            // Init is not currently HTTP-reachable. Keep the exhaustive future
            // mapping conservative: a claimed root is a caller-visible
            // ownership conflict, while committed-but-unavailable and
            // indeterminate outcomes require operator inspection and must not
            // be advertised as ordinary retryable conflicts.
            err @ OmniError::InitializationClaimed { .. } => Self::conflict(err.to_string()),
            err @ (OmniError::InitializationCommitted { .. }
            | OmniError::InitializationIndeterminate { .. }) => Self::internal(err.to_string()),
            OmniError::Completion { .. } => unreachable!("completion evidence was unwrapped"),
        };
        response.completion_uncertain |= uncertain;
        response.unpublished = refusal;
        // The engine's evidence is the authority: a definite failure, before
        // any effect or after detached effects no manifest names, keeps the
        // process serving whatever status it maps to. Without evidence the
        // status-class default above stands, which fails closed for a 500.
        match evidence {
            Some(
                omnigraph::error::CompletionEvidence::BeforeEffect
                | omnigraph::error::CompletionEvidence::Unpublished,
            ) => {
                response.completion_uncertain = false;
                response.unpublished = true;
            }
            Some(omnigraph::error::CompletionEvidence::Uncertain) => {
                response.completion_uncertain = true;
            }
            // The graph moved before this failure. A failing step that proved
            // it published nothing settled; without that proof, what it did is
            // what its type and status say, as with no evidence.
            Some(omnigraph::error::CompletionEvidence::PartlyPublished { step_unpublished }) => {
                response.compound = true;
                if step_unpublished {
                    response.completion_uncertain = false;
                    response.unpublished = true;
                }
            }
            None => {}
        }
        response.scoped_unknown = response.completion_uncertain && storage_outcome;
        response
    }
}

fn summarize_merge_conflicts(conflicts: &[api::MergeConflictOutput]) -> String {
    if conflicts.is_empty() {
        return "merge conflicts".to_string();
    }

    let preview: Vec<String> = conflicts
        .iter()
        .take(3)
        .map(|conflict| {
            let subject = graph_type_subject(conflict.entity_kind, &conflict.type_name);
            match conflict.entity_id.as_deref() {
                Some(entity_id) => format!(
                    "{subject}, entity id '{entity_id}' ({})",
                    conflict.kind.as_str()
                ),
                None => format!("{subject} ({})", conflict.kind.as_str()),
            }
        })
        .collect();

    let suffix = if conflicts.len() > preview.len() {
        format!("; and {} more", conflicts.len() - preview.len())
    } else {
        String::new()
    };

    format!("merge conflicts: {}{}", preview.join("; "), suffix)
}

fn graph_type_subject(entity_kind: api::EntityKind, type_name: &str) -> String {
    match entity_kind {
        api::EntityKind::Node => format!("node type '{type_name}'"),
        api::EntityKind::Edge => format!("edge type '{type_name}'"),
    }
}

fn format_key_conflict(
    entity_kind: api::EntityKind,
    type_name: &str,
    entity_id: Option<&str>,
) -> String {
    let subject = graph_type_subject(entity_kind, type_name);
    entity_id.map_or_else(
        || format!("{subject} already has this id"),
        |entity_id| format!("{subject} already has id '{entity_id}'"),
    )
}

/// Constant `Retry-After` value (seconds) emitted on every 429 and every 503
/// whose action is `retry`.
const RETRY_AFTER_SECONDS: &str = "60";

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let error = self.with_request_facts();
        // The answered code fixes the status: a write the server could not
        // settle answers 500 whatever failed underneath.
        let status = error.status();
        let retry_after = error.retry_after_seconds;
        let mut headers = axum::http::HeaderMap::new();
        if let Some(ApiErrorDetails::BlobPreconditionFailure(failure)) = error.details.as_deref()
            && let Some(etag) = failure
                .current_etag
                .as_deref()
                .and_then(|etag| axum::http::HeaderValue::from_str(etag).ok())
        {
            headers.insert(axum::http::header::ETAG, etag);
        }
        // The output consumes the details; keep authentication's reason for
        // the challenge layer.
        let unauthenticated = match error.details.as_deref() {
            Some(ApiErrorDetails::Unauthenticated(reason)) => Some(*reason),
            _ => None,
        };
        let output = error.into_judged_output();
        if output
            .disposition
            .is_some_and(|disposition| disposition.action == api::DispositionAction::Retry)
            && matches!(
                status,
                StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
            )
        {
            headers.insert(
                axum::http::header::RETRY_AFTER,
                match retry_after {
                    Some(seconds) => axum::http::HeaderValue::from(seconds.get()),
                    None => axum::http::HeaderValue::from_static(RETRY_AFTER_SECONDS),
                },
            );
        }
        let mut response = (status, headers, Json(output)).into_response();
        if let Some(reason) = unauthenticated {
            response.extensions_mut().insert(reason);
        }
        response
    }
}

impl ApiError {
    /// Preserve the same typed details in a compound result as in an ordinary
    /// error response.
    fn into_output(self) -> ErrorOutput {
        self.with_request_facts().into_judged_output()
    }

    /// The output of the error of a step that is a write of its own, such as a
    /// merge's optional source deletion: judged as that write's own request
    /// is, so a delete answers alike on its route and as a merge's step.
    pub(crate) fn into_step_output(self) -> ErrorOutput {
        self.after_owned_write().into_judged_output()
    }

    /// The facts of an embedded step's error, judged by that step alone: it may
    /// have taken effect only when its completion is uncertain or an earlier
    /// publication of its own stands, as the tombstone of a delete does.
    fn into_step(mut self) -> Self {
        self.owned_write = self.completion_uncertain || self.compound;
        self
    }

    /// The output of an error whose facts are final.
    fn into_judged_output(self) -> ErrorOutput {
        let disposition = self.disposition();
        let code = self.answered_code(disposition);
        let mut output = ErrorOutput::message(self.message);
        output.code = Some(code);
        output.disposition = Some(disposition);
        if let Some(details) = self.details {
            match *details {
                ApiErrorDetails::MergeConflicts(value) => output.merge_conflicts = value,
                ApiErrorDetails::PublishedDatasetVersionConflict(value) => {
                    output.published_dataset_version_conflict = Some(value)
                }
                ApiErrorDetails::ReadSetConflict(value) => output.read_set_conflict = Some(value),
                ApiErrorDetails::WriterFenced(value) => output.writer_fenced = Some(value),
                ApiErrorDetails::KeyConflict(value) => output.key_conflict = Some(value),
                ApiErrorDetails::ResourceLimit(value) => output.resource_limit = Some(value),
                ApiErrorDetails::BlobRange(value) => output.blob_range = Some(value),
                ApiErrorDetails::ExternalBlobSource(value) => {
                    output.external_blob_source = Some(value)
                }
                ApiErrorDetails::RecoveryRequired(value) => output.recovery_required = Some(value),
                ApiErrorDetails::PreconditionFailure(value) => {
                    output.precondition_failure = Some(value)
                }
                ApiErrorDetails::BlobPreconditionFailure(value) => {
                    output.blob_precondition_failure = Some(value)
                }
                ApiErrorDetails::ChangeFeedGap(value) => output.change_feed_gap = Some(value),
                ApiErrorDetails::ChangeDiffRefusal(value) => {
                    output.change_diff_refusal = Some(value)
                }
                ApiErrorDetails::BranchStartRefusal(value) => {
                    output.branch_start_refusal = Some(value)
                }
                ApiErrorDetails::FullTextIndexRebuildRequired(value) => {
                    output.full_text_index_rebuild_required = Some(value)
                }
                ApiErrorDetails::FullTextIndexRequired(value) => {
                    output.full_text_index_required = Some(value)
                }
                ApiErrorDetails::Diagnostic(value) => output.diagnostic = Some(value),
                ApiErrorDetails::Unauthenticated(_) => {}
            }
        }
        output
    }
}

/// Project an engine failure into the shared error body, including structured
/// details, for embedded callers that compose a second effect after success.
pub fn engine_error_output(error: OmniError) -> api::ErrorOutput {
    ApiError::from_omni_settled(error, ApiError::into_step).into_judged_output()
}

/// Project an engine failure into the error body a server answers for a
/// request with the same facts, so an embedded caller reports what a served
/// one would.
///
/// `after_write`: the request had submitted a write before this failure, so
/// the failure may follow its effects. Without it the failure did not start,
/// whatever its cause, and keeps its own code. When the engine says an earlier
/// step of the same operation published, as the fork a load makes of a
/// missing branch does, even a refusal of a later step follows a publication;
/// a fork is itself a write, so that changes the disposition only together with
/// `after_write`.
pub fn engine_error_output_after(error: OmniError, after_write: bool) -> api::ErrorOutput {
    ApiError::from_omni_settled(error, |mut error| {
        error.owned_write = after_write;
        error
    })
    .into_judged_output()
}

/// The error body of an embedded read's engine failure: a read writes
/// nothing, so it did not start and keeps its own code.
pub fn engine_read_error_output(error: OmniError) -> api::ErrorOutput {
    engine_error_output_after(error, false)
}

#[cfg(test)]
mod api_error_tests {
    use super::*;

    #[tokio::test]
    async fn incompatible_full_text_index_returns_rebuild_required_conflict() {
        assert!(
            std::mem::size_of::<ApiError>() <= 4 * std::mem::size_of::<usize>(),
            "new detail variants must not grow every handler's Result frame"
        );
        let response = ApiError::from_omni(OmniError::FullTextIndexRebuildRequired {
            index: "title_idx".into(),
            reason: "analyzer certificate is missing".into(),
        })
        .into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::Conflict));
        assert!(error.error.contains("requires rebuild"));
        assert!(
            error
                .error
                .contains("omnigraph index rebuild --kind full-text")
        );
        let details = error.full_text_index_rebuild_required.unwrap();
        assert_eq!(details.index, "title_idx");
        assert_eq!(details.reason, "analyzer certificate is missing");

        // The discriminator must be absent, not null, for ordinary conflicts;
        // older error envelopes without it remain deserializable as well.
        let response = ApiError::from_omni(OmniError::RetryableCommitConflict(
            "retry with fresh authority".into(),
        ))
        .into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert!(json.get("full_text_index_rebuild_required").is_none());
        let ordinary: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(ordinary.code, Some(ErrorCode::Conflict));
        assert!(ordinary.full_text_index_rebuild_required.is_none());
    }

    #[tokio::test]
    async fn a_full_text_index_with_no_segment_returns_required_conflict() {
        let response = ApiError::from_omni(OmniError::FullTextIndexRequired {
            index: "Doc.title".into(),
        })
        .into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::Conflict));
        assert!(error.error.contains("has no segment"), "{}", error.error);
        assert!(
            error.error.contains("omnigraph index build"),
            "{}",
            error.error
        );
        assert_eq!(error.full_text_index_required.unwrap().index, "Doc.title");
        assert!(error.full_text_index_rebuild_required.is_none());
    }

    #[tokio::test]
    async fn a_refused_query_returns_bad_request_with_its_diagnostic() {
        let err = omnigraph_compiler::query::parser::parse_query("query name {").unwrap_err();
        let response = ApiError::from_omni(OmniError::Compiler(err)).into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::BadRequest));
        assert_eq!(
            error.error,
            "parse error: expected `(`: a query declares its parameters even when it has none"
        );
        let diagnostic = error
            .diagnostic
            .expect("a refused query carries its diagnostic");
        assert_eq!(diagnostic.code, "Q002");
        assert_eq!(diagnostic.fix.as_deref(), Some("query name()"));
        let at = diagnostic.position.unwrap();
        assert_eq!((at.line, at.column), (1, 11));
        assert!(diagnostic.stage.is_none());

        // An ordinary bad request carries no diagnostic key at all.
        let response = ApiError::bad_request("no").into_response();
        let body = axum::body::to_bytes(response.into_body(), 8192)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert!(json.get("diagnostic").is_none());
    }

    #[test]
    fn merge_summary_uses_type_and_entity_vocabulary() {
        let summary = summarize_merge_conflicts(&[api::MergeConflictOutput {
            entity_kind: api::EntityKind::Node,
            type_name: "Person".to_string(),
            entity_id: Some("p1".to_string()),
            kind: api::MergeConflictKind::DivergentUpdate,
            message: "divergent update for id 'p1'".to_string(),
        }]);
        assert_eq!(
            summary,
            "merge conflicts: node type 'Person', entity id 'p1' (divergent_update)"
        );
        assert!(!summary.contains("node:Person"));
    }

    #[tokio::test]
    async fn published_dataset_version_conflict_is_409_with_graph_vocabulary() {
        let response = ApiError::from_omni(OmniError::published_dataset_version_mismatch(
            "edge:Knows",
            7,
            9,
        ))
        .into_response();

        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        let details = error
            .published_dataset_version_conflict
            .expect("structured published dataset version conflict");
        assert_eq!(details.entity_kind, api::EntityKind::Edge);
        assert_eq!(details.type_name, "Knows");
        assert_eq!(details.expected_published_dataset_version, 7);
        assert_eq!(details.actual_published_dataset_version, 9);
        assert!(!error.error.contains("edge:Knows"));
    }

    async fn conflict_body(error: ApiError) -> serde_json::Value {
        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn an_expired_staged_object_is_409_staged_object_expired_and_retryable() {
        let body = conflict_body(
            ApiError::from_omni(OmniError::staged_object_expired(
                "data/x.lance",
                None,
                "2026-12-01T00:00:00+00:00",
            ))
            .after_owned_write(),
        )
        .await;
        assert_eq!(body["code"], "staged_object_expired", "{body}");
        assert_eq!(
            body["disposition"],
            serde_json::json!({"effects": "none", "action": "retry"}),
            "{body}"
        );
    }

    #[tokio::test]
    async fn branch_claim_refusal_is_409_writer_fenced_with_its_epochs() {
        let publish = conflict_body(
            ApiError::from_omni(OmniError::manifest_writer_fenced(
                "feature",
                Some(1),
                None,
                2,
            ))
            .after_owned_write(),
        )
        .await;
        assert_eq!(publish["code"], "writer_fenced", "{publish}");
        assert_eq!(
            publish["writer_fenced"],
            serde_json::json!({"held": 1, "current": 2}),
            "{publish}"
        );
        assert_eq!(
            publish["disposition"],
            serde_json::json!({"effects": "none", "action": "refresh"}),
            "{publish}"
        );

        let after_a_tombstone =
            || OmniError::manifest_writer_fenced("main", None, None, 1).after_earlier_publication();
        let partial = serde_json::json!({"effects": "partial", "action": "refresh"});
        let delete =
            conflict_body(ApiError::from_omni(after_a_tombstone()).after_owned_write()).await;
        assert_eq!(delete["code"], "writer_fenced", "{delete}");
        assert_eq!(delete["disposition"], partial, "{delete}");
        let step = ApiError::from_omni(after_a_tombstone()).into_step_output();
        assert_eq!(
            serde_json::to_value(step.disposition).unwrap(),
            partial,
            "a merge's deletion step reports its own earlier publication"
        );
        let embedded = engine_error_output(after_a_tombstone());
        assert_eq!(
            serde_json::to_value(embedded.disposition).unwrap(),
            partial,
            "an embedded merge judges its deletion step the same way"
        );
        let lost_commit =
            || ApiError::from_omni(OmniError::RetryableCommitConflict("lost the commit".into()));
        let request = lost_commit().after_owned_write().into_judged_output();
        assert_eq!(
            serde_json::to_value(request.disposition).unwrap(),
            serde_json::json!({"effects": "unknown", "action": "reconcile"}),
            "a typed failure that is no refusal may follow the request's write"
        );
        assert_eq!(
            lost_commit().into_step_output().disposition,
            request.disposition,
            "a deletion step is a write of its own and answers as its request does"
        );

        let claim = conflict_body(ApiError::from_omni(OmniError::manifest_writer_fenced(
            "feature",
            None,
            Some(0),
            1,
        )))
        .await;
        assert_eq!(
            claim["writer_fenced"],
            serde_json::json!({"read": 0, "current": 1}),
            "{claim}"
        );
    }

    #[tokio::test]
    async fn proven_newer_cluster_admission_contains_all_graphs_issue_1528() {
        use omnigraph::error::{ManifestConflictDetails, ManifestError, ManifestErrorKind};
        let error = ApiError::from_omni(OmniError::Manifest(
            ManifestError::new(ManifestErrorKind::Conflict, "superseded").with_details(
                ManifestConflictDetails::WriterAdmissionSuperseded {
                    held: Some(1),
                    read: None,
                    current: 2,
                    admission: Some(10),
                    current_admission: 11,
                },
            ),
        ));
        assert!(error.contains_process());
        assert!(!error.completion_uncertain());
        let body = conflict_body(error).await;
        assert_eq!(body["code"], "writer_fenced");
        assert_eq!(body["writer_fenced"]["current_admission"], 11);
        assert_eq!(body["writer_fenced"]["admission"], 10);
        let branch_only =
            ApiError::from_omni(OmniError::manifest_writer_fenced("peer", Some(1), None, 2));
        assert!(!branch_only.contains_process());
    }

    #[tokio::test]
    async fn change_feed_gap_is_typed_410() {
        let response = ApiError::from_omni(OmniError::ChangeFeedGap {
            cursor: Some("opaque-cursor".to_string()),
            first_unreadable_commit_id: "01JTESTGAP".to_string(),
        })
        .into_response();

        assert_eq!(response.status(), StatusCode::GONE);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::ChangeFeedGap));
        let gap = error.change_feed_gap.expect("structured feed gap");
        assert_eq!(gap.cursor.as_deref(), Some("opaque-cursor"));
        assert_eq!(gap.first_unreadable_commit_id, "01JTESTGAP");
    }

    async fn output_of(error: ApiError) -> ErrorOutput {
        let body = axum::body::to_bytes(error.into_response().into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    #[tokio::test]
    async fn an_error_after_a_write_reports_what_it_may_have_done() {
        use api::{DispositionAction, DispositionEffects, DispositionOutput};
        let none = |action| {
            Some(DispositionOutput {
                effects: DispositionEffects::None,
                action,
            })
        };
        let partial = |action| {
            Some(DispositionOutput {
                effects: DispositionEffects::Partial,
                action,
            })
        };
        let unknown = |action| {
            Some(DispositionOutput {
                effects: DispositionEffects::Unknown,
                action,
            })
        };

        // Before any write, nothing took effect.
        let error = output_of(ApiError::internal("read failed")).await;
        assert_eq!(error.code, Some(ErrorCode::Internal));
        assert_eq!(error.disposition, none(DispositionAction::Refresh));
        for error in [
            ApiError::too_many_requests("busy"),
            ApiError::admission_closed(),
        ] {
            assert_eq!(
                output_of(error).await.disposition,
                none(DispositionAction::Retry)
            );
        }

        // An uncertain write may have published: it is named by what the
        // caller must do, whatever failed underneath.
        let error = output_of(ApiError::internal("publish in doubt").after_owned_write()).await;
        assert_eq!(error.code, Some(ErrorCode::OutcomeUnknown));
        assert_eq!(error.disposition, unknown(DispositionAction::Reconcile));

        // An untyped error after a write may follow its publication.
        let error = output_of(ApiError::conflict("lost the publish").after_owned_write()).await;
        assert_eq!(error.code, Some(ErrorCode::Conflict));
        assert_eq!(error.disposition, unknown(DispositionAction::Reconcile));
        // A typed refusal comes before the one publication it refuses, but
        // may follow an earlier publication of a compound operation.
        let refused = || {
            ApiError::read_set_conflict(
                "changed".into(),
                api::ReadSetConflictOutput {
                    member: "main".into(),
                    expected: None,
                    actual: None,
                },
            )
        };
        let lost = || refused().after_owned_write();
        assert_eq!(
            output_of(lost()).await.disposition,
            none(DispositionAction::Refresh)
        );
        // A branch start refused at its commit created nothing, and that
        // commit can never start the branch.
        let error = output_of(
            ApiError::from_omni(OmniError::branch_start_refused(
                "01JTESTROOT",
                BranchStartRefusal::UnattachedSnapshot,
            ))
            .after_owned_write(),
        )
        .await;
        assert_eq!(error.code, Some(ErrorCode::BranchStartRefusal));
        assert_eq!(error.disposition, none(DispositionAction::Fix));
        let released = ApiError::from_omni(OmniError::SnapshotReleased {
            graph_commit_id: "01JTESTROOT".into(),
        });
        assert_eq!(released.status(), StatusCode::GONE);
        let error = output_of(released.after_owned_write()).await;
        assert_eq!(error.code, Some(ErrorCode::SnapshotReleased));
        assert_eq!(error.disposition, none(DispositionAction::Fix));

        let compound = |mut error: ApiError| {
            error.compound = true;
            error
        };
        let error = output_of(compound(lost())).await;
        assert_eq!(error.code, Some(ErrorCode::Conflict));
        assert_eq!(error.disposition, partial(DispositionAction::Refresh));
        // The engine's mark of an earlier publication is that fact.
        let marked = ApiError::from_omni(
            OmniError::key_conflict("node:Person", "Alice").after_earlier_publication(),
        )
        .after_owned_write();
        assert!(marked.compound && !marked.completion_uncertain);
        let error = output_of(marked).await;
        assert_eq!(error.code, Some(ErrorCode::Conflict));
        assert_eq!(error.disposition, partial(DispositionAction::Refresh));

        // A refusal the store or the server made before anything applied
        // (a refused operation record write, a graph closing for a
        // deployment) applied nothing, after an owned write started too; a
        // 503 is retried.
        let error = output_of(
            ApiError::new(ErrorCode::ServiceUnavailable, "nothing was accepted")
                .after_owned_write()
                .applied_nothing(),
        )
        .await;
        assert_eq!(error.code, Some(ErrorCode::ServiceUnavailable));
        assert_eq!(error.disposition, none(DispositionAction::Retry));
        let error =
            output_of(ApiError::new(ErrorCode::ServiceUnavailable, "refused").after_owned_write())
                .await;
        assert_eq!(
            error.disposition,
            unknown(DispositionAction::Reconcile),
            "without the mark, an error after an owned write may follow its effect"
        );

        // Refusals a write meets before it starts took no effect, unless an
        // earlier step of the operation published.
        let error = output_of(ApiError::forbidden("denied").after_owned_write()).await;
        assert_eq!(error.disposition, none(DispositionAction::Refresh));
        let error = output_of(ApiError::too_many_requests("busy").after_owned_write()).await;
        assert_eq!(error.disposition, none(DispositionAction::Retry));
        let error = output_of(compound(ApiError::forbidden("denied").after_owned_write())).await;
        assert_eq!(error.code, Some(ErrorCode::Forbidden));
        assert_eq!(error.disposition, partial(DispositionAction::Refresh));

        // Without the owned-write mark, a request that submitted a write
        // still counts its later errors as after it.
        let error = crate::operations::scope_request(async {
            let runtime = crate::operations::OperationRuntime::default();
            let _ = runtime
                .submit((), async { Ok::<_, ApiError>(()).into() })
                .unwrap()
                .result()
                .await;
            output_of(ApiError::internal("receipt failed")).await
        })
        .await;
        assert_eq!(error.disposition, unknown(DispositionAction::Reconcile));

        // Both facts cross the task boundary of an owned read, as an MCP tool
        // call's error does on its way to the response built in another task.
        let runtime = crate::operations::OperationRuntime::default();
        let writes = runtime.clone();
        let error = runtime
            .try_observe()
            .unwrap()
            .spawn_read((), async move {
                writes
                    .submit((), async move { Err::<(), _>(refused()).into() })?
                    .result()
                    .await
                    .map_err(compound)
            })
            .result()
            .await
            .unwrap_err();
        let error = output_of(error).await;
        assert_eq!(error.code, Some(ErrorCode::Conflict));
        assert_eq!(error.disposition, partial(DispositionAction::Refresh));
        let writes = runtime.clone();
        let error = runtime
            .try_observe()
            .unwrap()
            .spawn_read((), async move {
                writes
                    .submit((), async { Ok::<_, ApiError>(()).into() })?
                    .result()
                    .await?;
                Err::<(), _>(ApiError::internal("could not encode the result"))
            })
            .result()
            .await
            .unwrap_err();
        let error = output_of(error).await;
        assert_eq!(error.code, Some(ErrorCode::OutcomeUnknown));
        assert_eq!(error.disposition, unknown(DispositionAction::Reconcile));
    }

    /// Every error answers under one of its code's statuses, a write the server
    /// could not settle under 500 whatever failed underneath, and every 429
    /// or 503 that asks for a retry says when. The status a log reads from
    /// the error is the one its response sends.
    #[tokio::test]
    async fn the_answered_code_fixes_the_status_and_retry_after() {
        let answer = |error: ApiError| async move {
            let response = error.into_response();
            let status = response.status();
            let retry_after = response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .map(|value| value.to_str().unwrap().to_string());
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let output: ErrorOutput = serde_json::from_slice(&body).unwrap();
            (status, output.code.unwrap(), retry_after)
        };
        let retry = Some(RETRY_AFTER_SECONDS.to_string());
        for (error, status, code, retry_after) in [
            (
                ApiError::too_many_requests("busy"),
                StatusCode::TOO_MANY_REQUESTS,
                ErrorCode::TooManyRequests,
                retry.clone(),
            ),
            (
                ApiError::admission_closed(),
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::ServiceUnavailable,
                retry.clone(),
            ),
            // A provider refusing for rate is the server over its load, and
            // says how long the provider asked for, in whole seconds.
            (
                ApiError::from_omni(OmniError::EmbeddingProviderRateLimited {
                    retry_after_ms: 1_200,
                }),
                StatusCode::TOO_MANY_REQUESTS,
                ErrorCode::TooManyRequests,
                Some("2".to_string()),
            ),
            (
                ApiError::new(ErrorCode::GraphUnavailable, "graph is loading"),
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::GraphUnavailable,
                retry.clone(),
            ),
            // A recovery intent is resolved, not waited out.
            (
                ApiError::from_omni(OmniError::RecoveryRequired {
                    operation_id: "01JTESTRECOVERY".to_string(),
                    reason: "pending recovery intent".to_string(),
                }),
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::RecoveryRequired,
                None,
            ),
            // Closed admission after a write must be reconciled first.
            (
                ApiError::admission_closed().after_owned_write(),
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::ServiceUnavailable,
                None,
            ),
            (
                ApiError::new(ErrorCode::RequestTimeout, "too slow"),
                StatusCode::REQUEST_TIMEOUT,
                ErrorCode::RequestTimeout,
                None,
            ),
            (
                ApiError::unsupported_media_type("not JSON"),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                ErrorCode::UnsupportedMediaType,
                None,
            ),
            (
                ApiError::from_omni(OmniError::DataFusion("bad plan".into())),
                StatusCode::BAD_REQUEST,
                ErrorCode::BadRequest,
                None,
            ),
            (
                ApiError::from_omni(OmniError::DataFusion("lost".into())).after_owned_write(),
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorCode::OutcomeUnknown,
                None,
            ),
        ] {
            let logged = error.status();
            let answered = answer(error).await;
            assert_eq!(answered, (status, code, retry_after));
            assert_eq!(logged, status, "{code:?}");
            assert!(code.http_statuses().contains(&status.as_u16()), "{code:?}");
        }
    }

    /// An uncertain engine failure's warning, and the error a contained write
    /// logs, record the status the response sends: a read's failure keeps
    /// its code's, and one after a write answers `outcome_unknown` with 500
    /// whatever its cause's code, whether the write translated it or the
    /// request did after submitting the write.
    #[tokio::test]
    async fn an_uncertain_engine_failure_logs_the_status_its_response_sends() {
        use crate::operations::{OperationRuntime, OwnedResult, scope_request};
        const WARNING: &str = "engine failure without definite completion evidence";
        const CONTAINMENT: &str = "owned write ended without a definite outcome";
        // A `bad_request` whose completion is unknown.
        let failure = || ApiError::from_omni(OmniError::DataFusion("execution failure".into()));
        let assert_logged =
            |capture: &test_log_capture::Capture, message: &str, sent: StatusCode| {
                let logs = capture.output();
                let lines: Vec<&str> = logs.lines().filter(|line| line.contains(message)).collect();
                assert_eq!(lines.len(), 1, "{message}: {logs}");
                assert!(lines[0].contains(&format!("status={sent}")), "{logs}");
            };

        let read = test_log_capture::Capture::default();
        let logs = tracing::subscriber::set_default(read.subscriber("warn"));
        let sent = scope_request(async { failure().into_response().status() }).await;
        drop(logs);
        assert_eq!(sent, StatusCode::BAD_REQUEST);
        assert_logged(&read, WARNING, sent);

        let after_write = test_log_capture::Capture::default();
        let logs = tracing::subscriber::set_default(after_write.subscriber("warn"));
        let runtime = OperationRuntime::default();
        let sent = scope_request(async {
            runtime
                .submit((), async { Ok::<_, ApiError>(()).into() })
                .unwrap()
                .result()
                .await
                .unwrap();
            failure().into_response().status()
        })
        .await;
        drop(logs);
        assert_eq!(sent, StatusCode::INTERNAL_SERVER_ERROR);
        assert_logged(&after_write, WARNING, sent);

        let in_write = test_log_capture::Capture::default();
        let logs = tracing::subscriber::set_default(in_write.subscriber("warn"));
        let runtime = OperationRuntime::default();
        let sent = scope_request(async {
            runtime
                .submit(
                    (),
                    async move { OwnedResult::from(Err::<(), _>(failure())) },
                )
                .unwrap()
                .result()
                .await
                .unwrap_err()
                .into_response()
                .status()
        })
        .await;
        drop(logs);
        assert_eq!(sent, StatusCode::INTERNAL_SERVER_ERROR);
        assert_logged(&in_write, WARNING, sent);
        assert_logged(&in_write, CONTAINMENT, sent);

        // An embedded caller states its own facts, and the warning reads them:
        // one step's failure, a failure after a write, and a read.
        let datafusion = || OmniError::DataFusion("execution failure".into());
        type Judge = fn(OmniError) -> api::ErrorOutput;
        let embedded: [(&str, Judge, StatusCode); 3] = [
            (
                "step",
                engine_error_output,
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            (
                "after a write",
                |error| engine_error_output_after(error, true),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
            ("read", engine_read_error_output, StatusCode::BAD_REQUEST),
        ];
        for (label, output, sent) in embedded {
            let capture = test_log_capture::Capture::default();
            let logs = tracing::subscriber::set_default(capture.subscriber("warn"));
            let body = output(datafusion());
            drop(logs);
            assert_eq!(body.http_status(), Some(sent.as_u16()), "{label}");
            assert_logged(&capture, WARNING, sent);
        }

        // A conflict naming an invalid graph type becomes an internal error,
        // which settles and logs through the same exit: a write's helpers
        // report its outcome unknown, at the status its body sends.
        let invalid_key = || OmniError::key_conflict("Person", "Alice");
        let writes: [(&str, Judge); 2] = [
            ("step", engine_error_output),
            ("after a write", |error| {
                engine_error_output_after(error, true)
            }),
        ];
        for (label, output) in writes {
            let capture = test_log_capture::Capture::default();
            let logs = tracing::subscriber::set_default(capture.subscriber("warn"));
            let body = output(invalid_key());
            drop(logs);
            assert_eq!(body.code, Some(api::ErrorCode::OutcomeUnknown), "{label}");
            assert_eq!(
                body.disposition,
                Some(api::DispositionOutput {
                    effects: api::DispositionEffects::Unknown,
                    action: api::DispositionAction::Reconcile,
                }),
                "{label}"
            );
            assert_logged(&capture, WARNING, StatusCode::INTERNAL_SERVER_ERROR);
        }

        // A read's helper keeps its own facts even inside a request that has
        // submitted a write.
        let capture = test_log_capture::Capture::default();
        let logs = tracing::subscriber::set_default(capture.subscriber("warn"));
        let runtime = OperationRuntime::default();
        let body = scope_request(async {
            runtime
                .submit((), async { Ok::<_, ApiError>(()).into() })
                .unwrap()
                .result()
                .await
                .unwrap();
            engine_read_error_output(datafusion())
        })
        .await;
        drop(logs);
        assert_eq!(body.http_status(), Some(400));
        assert_logged(&capture, WARNING, StatusCode::BAD_REQUEST);
    }

    /// Each class of refusal asks its caller for one thing. Before any write
    /// none of them took effect; after one, a refusal of the failing step
    /// leaves only an earlier step's effects, and any other error must be
    /// reconciled unless it names something to recover.
    #[tokio::test]
    async fn each_refusal_class_names_its_effects_and_action() {
        use api::{DispositionAction as Action, DispositionEffects as Effects};
        let recovery = || {
            ApiError::from_omni(OmniError::RecoveryRequired {
                operation_id: "01JTESTRECOVERY".to_string(),
                reason: "pending recovery intent".to_string(),
            })
        };
        let key_conflict = || ApiError::from_omni(OmniError::key_conflict("node:Person", "Alice"));
        let resource_limit = || {
            ApiError::from_omni(OmniError::ResourceLimitExceeded {
                resource: "keyed write entities for node:Person".to_string(),
                limit: 1,
                actual: 2,
            })
        };
        let cases = [
            (
                "unauthorized",
                ApiError::unauthorized(crate::challenge::Unauthenticated::NoCredential, "no token"),
                Action::Fix,
            ),
            (
                "bad request",
                ApiError::bad_request("malformed"),
                Action::Fix,
            ),
            (
                "not found",
                ApiError::not_found("no such branch"),
                Action::Fix,
            ),
            (
                "method",
                ApiError::method_not_allowed("not served"),
                Action::Fix,
            ),
            ("resource limit", resource_limit(), Action::Fix),
            (
                "range",
                ApiError::range_not_satisfiable(4, 9, 8),
                Action::Fix,
            ),
            (
                "media type",
                ApiError::unsupported_media_type("not JSON"),
                Action::Fix,
            ),
            (
                "blob precondition",
                ApiError::blob_write_precondition_failed(None),
                Action::Refresh,
            ),
            (
                "body deadline",
                ApiError::new(ErrorCode::RequestTimeout, "too slow"),
                Action::Retry,
            ),
            ("policy", ApiError::forbidden("denied"), Action::Refresh),
            ("key conflict", key_conflict(), Action::Refresh),
            ("busy", ApiError::too_many_requests("busy"), Action::Retry),
            ("closed", ApiError::admission_closed(), Action::Retry),
            ("recovery", recovery(), Action::Recover),
        ];
        for (name, error, action) in cases {
            let before = output_of(error).await.disposition.unwrap();
            assert_eq!(
                (before.effects, before.action),
                (Effects::None, action),
                "{name}"
            );
        }
        // After a write, a refusal of the failing step names its own action
        // and, after an earlier publication, partial effects.
        for (name, error, effects, action) in [
            (
                "policy",
                ApiError::forbidden("denied"),
                Effects::None,
                Action::Refresh,
            ),
            ("limit", resource_limit(), Effects::None, Action::Fix),
            (
                "busy",
                ApiError::too_many_requests("busy"),
                Effects::None,
                Action::Retry,
            ),
        ] {
            let after = output_of(error.after_owned_write())
                .await
                .disposition
                .unwrap();
            assert_eq!((after.effects, after.action), (effects, action), "{name}");
        }
        for (name, error, action) in [
            ("conflict", key_conflict(), Action::Refresh),
            ("limit", resource_limit(), Action::Fix),
        ] {
            let mut error = error.after_owned_write();
            error.compound = true;
            let after = output_of(error).await.disposition.unwrap();
            assert_eq!(
                (after.effects, after.action),
                (Effects::Partial, action),
                "{name}"
            );
        }
        // Effects nobody can name are reconciled, unless recovery comes first.
        for (name, error, action) in [
            ("untyped", ApiError::not_found("gone"), Action::Reconcile),
            ("uncertain", ApiError::internal("lost"), Action::Reconcile),
            ("recovery", recovery(), Action::Recover),
        ] {
            let after = output_of(error.after_owned_write())
                .await
                .disposition
                .unwrap();
            assert_eq!(
                (after.effects, after.action),
                (Effects::Unknown, action),
                "{name}"
            );
        }
    }

    #[test]
    fn an_embedded_engine_error_reports_what_a_served_request_would() {
        use api::{DispositionAction, DispositionEffects, DispositionOutput};
        let none = |action| {
            Some(DispositionOutput {
                effects: DispositionEffects::None,
                action,
            })
        };
        let partial = |action| {
            Some(DispositionOutput {
                effects: DispositionEffects::Partial,
                action,
            })
        };
        let unknown = |action| {
            Some(DispositionOutput {
                effects: DispositionEffects::Unknown,
                action,
            })
        };
        // An untyped engine error is uncertain by construction: after a write
        // it may follow a publication, but a read wrote nothing.
        let reclaimed =
            || OmniError::manifest_internal("historical published dataset version 1 was reclaimed");
        for read in [
            engine_read_error_output(reclaimed()),
            engine_error_output_after(reclaimed(), false),
            engine_error_output_after(reclaimed().after_earlier_publication(), false),
        ] {
            assert_eq!(read.code, Some(ErrorCode::Internal));
            assert_eq!(read.disposition, none(DispositionAction::Refresh));
        }
        for write in [
            engine_error_output_after(reclaimed(), true),
            engine_error_output_after(reclaimed().after_earlier_publication(), true),
            engine_error_output(reclaimed()),
        ] {
            assert_eq!(write.code, Some(ErrorCode::OutcomeUnknown));
            assert_eq!(write.disposition, unknown(DispositionAction::Reconcile));
        }

        // A step the engine settled keeps its proof: before or after an
        // earlier publication of the same operation it published nothing
        // itself and keeps its code. Without the proof it may have published.
        let failed_put = || OmniError::Io(std::io::Error::other("detached manifest put failed"));
        for (error, code, disposition) in [
            (
                failed_put().unpublished(),
                ErrorCode::Internal,
                none(DispositionAction::Refresh),
            ),
            (
                failed_put().unpublished().after_earlier_publication(),
                ErrorCode::Internal,
                partial(DispositionAction::Refresh),
            ),
            (
                failed_put().after_earlier_publication().unpublished(),
                ErrorCode::Internal,
                partial(DispositionAction::Refresh),
            ),
            (
                failed_put().after_earlier_publication(),
                ErrorCode::OutcomeUnknown,
                unknown(DispositionAction::Reconcile),
            ),
            (
                failed_put()
                    .unpublished()
                    .after_earlier_publication()
                    .with_completion_evidence(omnigraph::error::CompletionEvidence::Uncertain),
                ErrorCode::OutcomeUnknown,
                unknown(DispositionAction::Reconcile),
            ),
        ] {
            let message = error.to_string();
            let output = engine_error_output_after(error, true);
            assert_eq!(output.code, Some(code), "{message}");
            assert_eq!(output.disposition, disposition, "{message}");
        }

        // A typed refusal of the write's one publication did not start it;
        // after an earlier publication of the same operation it follows one,
        // which only the engine's own mark says.
        let refusals: [fn() -> OmniError; 2] = [
            || OmniError::Policy("change denied".into()),
            || OmniError::key_conflict("node:Person", "Alice"),
        ];
        for refusal in refusals {
            let code = engine_error_output_after(refusal(), false).code;
            for (after_write, compound, disposition) in [
                (false, false, none(DispositionAction::Refresh)),
                (false, true, none(DispositionAction::Refresh)),
                (true, false, none(DispositionAction::Refresh)),
                (true, true, partial(DispositionAction::Refresh)),
            ] {
                let error = if compound {
                    refusal().after_earlier_publication()
                } else {
                    refusal()
                };
                let output = engine_error_output_after(error, after_write);
                assert_eq!(output.code, code, "{after_write} {compound}");
                assert_eq!(output.disposition, disposition, "{after_write} {compound}");
            }
        }
    }

    #[tokio::test]
    async fn branch_start_refusal_is_typed_409() {
        for (reason, wire) in [
            (
                BranchStartRefusal::SchemaChanged,
                api::BranchStartRefusalReason::SchemaChanged,
            ),
            (
                BranchStartRefusal::BranchDeleted {
                    branch: "gone".to_string(),
                },
                api::BranchStartRefusalReason::BranchDeleted,
            ),
            (
                BranchStartRefusal::UnpublishedCommit,
                api::BranchStartRefusalReason::UnpublishedCommit,
            ),
            (
                BranchStartRefusal::UnattachedSnapshot,
                api::BranchStartRefusalReason::UnattachedSnapshot,
            ),
        ] {
            let error = OmniError::branch_start_refused("01JTESTROOT", reason).before_effect();
            let message = error.to_string();
            // Branch create is an owned write; the refusal at its commit
            // created nothing, and that commit can never start the branch.
            let response = ApiError::from_omni(error)
                .after_owned_write()
                .into_response();
            assert_eq!(response.status(), StatusCode::CONFLICT);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
            assert_eq!(error.code, Some(ErrorCode::BranchStartRefusal));
            assert_eq!(
                error.disposition,
                Some(api::DispositionOutput {
                    effects: api::DispositionEffects::None,
                    action: api::DispositionAction::Fix,
                })
            );
            assert_eq!(error.error, message);
            let refusal = error.branch_start_refusal.expect("structured refusal");
            assert_eq!(refusal.reason, wire);
            assert_eq!(refusal.graph_commit_id, "01JTESTROOT");
            assert_eq!(
                refusal.branch.as_deref(),
                (wire == api::BranchStartRefusalReason::BranchDeleted).then_some("gone")
            );
        }
    }

    #[tokio::test]
    async fn change_diff_refusal_is_typed_409() {
        for (err, reason, type_name) in [
            (
                OmniError::CommitHasNoParent {
                    graph_commit_id: "01JTESTROOT".to_string(),
                },
                api::ChangeDiffRefusalReason::ParentlessCommit,
                None,
            ),
            (
                OmniError::ChangeSchemaBoundary {
                    graph_commit_id: "01JTESTROOT".to_string(),
                    type_name: "Person".to_string(),
                },
                api::ChangeDiffRefusalReason::SchemaBoundary,
                Some("Person".to_string()),
            ),
        ] {
            let response = ApiError::from_omni(err).into_response();
            assert_eq!(response.status(), StatusCode::CONFLICT);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
            let refusal = error.change_diff_refusal.expect("structured refusal");
            assert_eq!(refusal.reason, reason);
            assert_eq!(refusal.graph_commit_id, "01JTESTROOT");
            assert_eq!(refusal.type_name, type_name);
        }
    }

    #[tokio::test]
    async fn change_cursor_rejections_are_stable_400s() {
        let response = ApiError::from_omni(OmniError::ChangeCursorRejected {
            reason: "invalid change feed cursor checksum".to_string(),
        })
        .into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert!(
            error.error.starts_with("change cursor rejected: "),
            "the 400 prefix is a stable contract: {}",
            error.error
        );
    }

    async fn response_error(error: OmniError) -> (StatusCode, ErrorOutput) {
        let response = ApiError::from_omni(error).into_response();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    #[tokio::test]
    async fn storage_query_precondition_and_blob_messages_map_exactly() {
        let (status, output) =
            response_error(OmniError::Storage(omnigraph::error::StorageFailure::new(
                omnigraph::error::StorageFailureKind::Transient,
                "storage: nearest: Operation timed out",
            )))
            .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(output.error, "storage: nearest: Operation timed out");

        let (status, output) =
            response_error(OmniError::DataFusion("invalid projection".to_string())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(output.error, "query: invalid projection");

        let (status, output) = response_error(OmniError::PreconditionFailed {
            branch: "main".to_string(),
            expected: "01EXPECTED".to_string(),
            actual: Some("01ACTUAL".to_string()),
        })
        .await;
        assert_eq!(status, StatusCode::PRECONDITION_FAILED);
        assert_eq!(
            output.error,
            "precondition failed on branch 'main': expected head '01EXPECTED' but current is 01ACTUAL"
        );

        let (status, output) = response_error(OmniError::BlobIntegrity {
            reason: "malformed descriptor".to_string(),
        })
        .await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            output.error,
            "blob integrity violation: malformed descriptor"
        );
    }

    #[tokio::test]
    async fn recovery_required_503_carries_its_code_and_a_recover_action() {
        let response = ApiError::from_omni(OmniError::RecoveryRequired {
            operation_id: "01JTESTRECOVERY".to_string(),
            reason: "pending recovery intent".to_string(),
        })
        .into_response();

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::RecoveryRequired));
        assert_eq!(
            error.disposition.map(|disposition| disposition.action),
            Some(api::DispositionAction::Recover)
        );
        assert_eq!(
            error.recovery_required.unwrap().operation_id,
            "01JTESTRECOVERY"
        );
    }

    #[tokio::test]
    async fn key_conflict_is_409_with_structured_optional_entity_id() {
        for (entity_id, expected_message) in [
            (
                Some("alice".to_string()),
                "node type 'Person' already has id 'alice'",
            ),
            (None, "node type 'Person' already has this id"),
        ] {
            let response = ApiError::from_omni(OmniError::KeyConflict {
                type_key: "node:Person".to_string(),
                entity_id: entity_id.clone(),
            })
            .into_response();

            assert_eq!(response.status(), StatusCode::CONFLICT);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
            assert!(error.error.contains(expected_message));
            let details = error.key_conflict.expect("structured key conflict");
            assert_eq!(details.entity_kind, api::EntityKind::Node);
            assert_eq!(details.type_name, "Person");
            assert_eq!(details.entity_id, entity_id);
            assert!(error.recovery_required.is_none());
        }
    }

    #[tokio::test]
    async fn resource_limit_is_413_with_structured_ceiling() {
        let response = ApiError::from_omni(OmniError::ResourceLimitExceeded {
            resource: "keyed write entities for node:Person".to_string(),
            limit: 8192,
            actual: 8193,
        })
        .into_response();

        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::PayloadTooLarge));
        let details = error.resource_limit.expect("structured resource limit");
        assert_eq!(details.resource, "keyed write entities for node:Person");
        assert_eq!(details.limit, 8192);
        assert_eq!(details.actual, 8193);
        assert!(error.recovery_required.is_none());
    }

    #[tokio::test]
    async fn blob_reader_errors_keep_the_exhaustive_http_mapping() {
        let response = ApiError::from_omni(OmniError::BlobRangeNotSatisfiable {
            start: 4,
            end: 9,
            length: 8,
        })
        .into_response();
        assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::RangeNotSatisfiable));
        assert_eq!(
            error.error,
            "blob range [4, 9) is not satisfiable for a value of length 8"
        );
        let range = error.blob_range.expect("structured Blob range");
        assert_eq!((range.start, range.end, range.length), (4, 9, 8));

        let response = ApiError::from_omni(OmniError::BlobIntegrity {
            reason: "malformed descriptor".to_string(),
        })
        .into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::Internal));

        // A Blob write's failed If-Match: 412 under the precondition code,
        // the current validator in the detail and in `ETag`, and never the
        // graph-commit precondition detail.
        for current in [Some("\"current\""), None] {
            let response = ApiError::from_omni(OmniError::blob_write_precondition_failed(
                current.map(str::to_string),
            ))
            .into_response();
            assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
            assert_eq!(
                response
                    .headers()
                    .get(axum::http::header::ETAG)
                    .map(|etag| etag.to_str().unwrap()),
                current
            );
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
            assert_eq!(error.code, Some(ErrorCode::PreconditionFailed));
            assert!(error.precondition_failure.is_none());
            assert_eq!(
                error
                    .blob_precondition_failure
                    .expect("structured Blob precondition")
                    .current_etag
                    .as_deref(),
                current
            );
        }
    }

    #[tokio::test]
    async fn external_blob_policy_is_400_bad_request() {
        let response = ApiError::from_omni(OmniError::ExternalBlobPolicy {
            uri: "s3://denied/object".to_string(),
            reason: "outside every configured base".to_string(),
        })
        .into_response();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::BadRequest));
        assert!(error.error.contains("outside every configured base"));
    }

    #[tokio::test]
    async fn stored_external_blob_denial_is_400_bad_request() {
        let response = ApiError::from_omni(OmniError::StoredExternalBlobDenied {
            type_key: "node:Document".to_string(),
            entity_id: "doc-1".to_string(),
            property: "content".to_string(),
            uri: "s3://denied/object".to_string(),
            reason: "the graph's external Blob policy admits no source".to_string(),
        })
        .into_response();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::BadRequest));
        assert!(error.error.contains("node type 'Document' id 'doc-1'"));
        assert!(error.error.contains("assign 'content'"));
    }

    #[tokio::test]
    async fn external_blob_source_is_424_with_rolling_safe_structured_details() {
        let response = ApiError::from_omni(OmniError::ExternalBlobSource {
            uri: "s3://allowed/missing".to_string(),
            reason: "object does not exist".to_string(),
        })
        .into_response();

        assert_eq!(response.status(), StatusCode::FAILED_DEPENDENCY);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let error: ErrorOutput = serde_json::from_slice(&body).unwrap();
        assert_eq!(error.code, Some(ErrorCode::ExternalBlobSource));
        let details = error
            .external_blob_source
            .expect("structured external Blob source details");
        assert_eq!(details.uri, "s3://allowed/missing");
        assert_eq!(details.reason, "object does not exist");
        assert!(error.error.contains(&details.reason));
    }
}

#[cfg(test)]
mod external_blob_startup_tests {
    use super::*;
    use omnigraph::loader::LoadMode;

    #[tokio::test]
    async fn server_open_drops_embedded_only_external_blob_bases() {
        let temp = tempfile::tempdir().unwrap();
        let graph = temp.path().join("graph.omni");
        Omnigraph::init(
            graph.to_string_lossy().as_ref(),
            "node Doc {\nslug: String @key\npayload: Blob\n}\n",
        )
        .await
        .unwrap();

        let external = temp.path().join("external");
        std::fs::create_dir(&external).unwrap();
        let payload = external.join("payload.bin");
        std::fs::write(&payload, b"server must not read this").unwrap();
        let base = omnigraph::ExternalBlobBase::new(
            format!("file://{}", external.display()),
            omnigraph::ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap();
        let policy = omnigraph::ExternalBlobPolicy::allow(vec![base]).unwrap();

        let opened = open_single_graph(
            GraphStartupConfig {
                startup_failure: None,
                graph_id: "knowledge".to_string(),
                uri: graph.to_string_lossy().into_owned(),
                policy: None,
                embedding: None,
                external_blob_policy: policy,
                queries: QueryRegistry::default(),
            },
            None,
        )
        .await
        .unwrap();
        let data = format!(
            "{{\"type\":\"Doc\",\"data\":{{\"slug\":\"one\",\"payload\":\"file://{}\"}}}}\n",
            payload.display()
        );
        let error = omnigraph::Session::from_defaults(
            Arc::clone(&opened.handle.engine),
            omnigraph::settings::SessionSettings::default(),
        )
        .load_jsonl(&data, LoadMode::Overwrite)
        .await
        .unwrap_err();
        assert!(
            matches!(error, OmniError::ExternalBlobPolicy { .. }),
            "server projection must deny an embedded-only URI, got {error:?}"
        );
    }

    #[tokio::test]
    async fn server_open_refuses_forged_server_safe_file_base() {
        let temp = tempfile::tempdir().unwrap();
        let graph = temp.path().join("graph.omni");
        let schema = "node Doc {\nslug: String @key\npayload: Blob\n}\n";
        Omnigraph::init(graph.to_string_lossy().as_ref(), schema)
            .await
            .unwrap();
        let recovery = graph.join("__recovery");
        std::fs::create_dir_all(&recovery).unwrap();
        std::fs::write(recovery.join("unresolved.json"), "malformed sidecar").unwrap();
        assert!(matches!(
            Omnigraph::open(graph.to_str().unwrap()).await,
            Err(OmniError::RecoveryRequired { .. })
        ));
        let policy: omnigraph::ExternalBlobPolicy = serde_json::from_value(serde_json::json!({
            "mode": "allow",
            "bases": [{
                "uri": format!("file://{}", temp.path().display()),
                "scope": "server_safe"
            }]
        }))
        .unwrap();

        let result = open_single_graph(
            GraphStartupConfig {
                startup_failure: None,
                graph_id: "knowledge".to_string(),
                uri: graph.to_string_lossy().into_owned(),
                policy: None,
                embedding: None,
                external_blob_policy: policy,
                queries: QueryRegistry::default(),
            },
            None,
        )
        .await;
        let error = match result {
            Ok(_) => panic!("server must refuse a forged server-safe file base"),
            Err(error) => error,
        };
        assert!(
            error
                .to_string()
                .contains("server-safe external Blob base may not use file://"),
            "unexpected refusal: {error:?}"
        );
        assert_eq!(error.failure, StartupFailure::InvalidExternalBlobPolicy);
        assert_eq!(
            std::fs::read_to_string(recovery.join("unresolved.json")).unwrap(),
            "malformed sidecar"
        );
    }

    /// The startup log names a graph that failed to open by its root without
    /// the userinfo, query or fragment the configured URI may carry.
    #[tokio::test]
    async fn blocked_startup_logs_the_root_without_credentials() {
        let capture = super::test_log_capture::Capture::default();
        let _logs = tracing::subscriber::set_default(capture.subscriber("info"));
        let temp = tempfile::tempdir().unwrap();
        // A query string carries a presigned signature or SAS token.
        let uri = format!(
            "file://{}/missing.omni?token=secret-token#secret-fragment",
            temp.path().display()
        );
        let key = GraphKey::cluster(GraphId::try_from("blocked").unwrap());
        let prepared = PreparedGraphOpen {
            cfg: GraphStartupConfig {
                startup_failure: None,
                graph_id: "blocked".to_string(),
                uri: uri.clone(),
                policy: None,
                embedding: None,
                external_blob_policy: omnigraph::ExternalBlobPolicy::Deny,
                queries: QueryRegistry::default(),
            },
            pending: Arc::new(LoadingGraph {
                key: key.clone(),
                uri: uri.clone(),
                policy: None,
            }),
            expected: None,
            admission: None,
        };
        let error = match open_prepared_graph(prepared).await {
            Ok(_) => panic!("a missing root must not open"),
            Err(error) => error,
        };
        assert_eq!(error.failure, StartupFailure::OpenFailed);
        let entry = blocked_startup_graph(key, uri, error);
        assert!(matches!(entry, GraphEntry::Blocked(_)));

        let logs = capture.output();
        assert!(logs.contains("graph blocked during startup"), "{logs}");
        assert!(logs.contains("missing.omni"), "{logs}");
        for leaked in ["secret-token", "secret-fragment"] {
            assert!(!logs.contains(leaked), "log leaked {leaked}: {logs}");
        }
    }

    #[tokio::test]
    async fn startup_policy_and_identity_refuse_before_graph_open() {
        let temp = tempfile::tempdir().unwrap();
        // No graph exists: policy validation must win over the open failure.
        let cfg = GraphStartupConfig {
            startup_failure: None,
            graph_id: "blocked".to_string(),
            uri: temp.path().join("missing").to_string_lossy().into_owned(),
            policy: Some(PolicySource::Inline("invalid policy".to_string())),
            embedding: None,
            external_blob_policy: omnigraph::ExternalBlobPolicy::Deny,
            queries: QueryRegistry::default(),
        };
        let error = match open_single_graph(cfg.clone(), None).await {
            Ok(_) => panic!("invalid policy must refuse"),
            Err(error) => error,
        };
        assert_eq!(error.failure, StartupFailure::InvalidPolicy);
        assert!(error.policy.is_none());
        assert!(!temp.path().join("missing").exists());

        // The complete configuration refuses duplicated identities before an
        // open failure could turn either occurrence into a blocked entry.
        for same_key in [true, false] {
            let mut other = cfg.clone();
            if same_key {
                other.uri = temp.path().join("other").to_string_lossy().into_owned();
            } else {
                other.graph_id = "other".to_string();
            }
            let error = match open_multi_graph_state(
                vec![cfg.clone(), other],
                Vec::new(),
                None,
                temp.path().join("cluster.yaml"),
                false,
            )
            .await
            {
                Ok(_) => panic!("duplicate startup identity must refuse"),
                Err(error) => error,
            };
            let error = error
                .downcast_ref::<InsertError>()
                .expect("typed identity refusal");
            if same_key {
                assert!(matches!(error, InsertError::DuplicateKey(_)));
            } else {
                assert!(matches!(error, InsertError::DuplicateUri(_)));
            }
        }
        // The listener's disclosure authority and the eventual engine share
        // the one captured policy, even if its source changes during loading.
        Omnigraph::init(&cfg.uri, "node Doc { slug: String @key }")
            .await
            .unwrap();
        let policy_path = temp.path().join("graph-policy.yaml");
        fs::write(&policy_path, "version: 1\ngroups:\n  readers: [alice]\nrules:\n  - id: read\n    allow:\n      actors: {group: readers}\n      actions: [read]\n").unwrap();
        let mut valid = cfg;
        valid.policy = Some(PolicySource::File(policy_path.clone()));
        let prepared = prepare_single_graph(valid, None).unwrap();
        let captured_policy = prepared.pending.policy.clone().unwrap();
        fs::write(policy_path, "invalid policy after preparation").unwrap();
        let opened = open_prepared_graph(prepared).await.unwrap();
        assert!(Arc::ptr_eq(
            opened.handle.policy.as_ref().unwrap(),
            &captured_policy
        ));
    }
}

/// Log targets held to WARN/ERROR whatever RUST_LOG says, with their
/// `::`-separated children. rmcp logs full protocol requests at DEBUG and
/// responses at TRACE. Lance logs at INFO every table load, write, commit,
/// compaction and cleanup with the table's full storage URI, every delete with
/// its predicate (which names entity IDs), and every file it creates or
/// deletes.
const RESTRICTED_LOG_TARGETS: &[&str] = &["rmcp", "lance::dataset_events", "lance::file_audit"];

fn server_log_subscriber<W>(filter: EnvFilter, writer: W) -> impl tracing::Subscriber + Send + Sync
where
    W: for<'a> tracing_subscriber::fmt::MakeWriter<'a> + Send + Sync + 'static,
{
    telemetry::subscriber(filter, writer, false, None)
}

fn safe_log_metadata(metadata: &tracing::Metadata<'_>) -> bool {
    let target = metadata.target();
    let restricted = RESTRICTED_LOG_TARGETS.iter().any(|restricted| {
        target
            .strip_prefix(restricted)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with("::"))
    });
    !restricted || *metadata.level() <= tracing::Level::WARN
}

/// Install native server logging with MCP protocol payload logs and Lance's
/// dataset-event and file-audit logs disabled. Embedders using their own
/// subscriber must equivalently restrict the `rmcp`, `lance::dataset_events`
/// and `lance::file_audit` targets, and their `::` children, to WARN/ERROR
/// even when other targets use DEBUG/TRACE.
pub fn init_tracing() {
    use tracing_subscriber::util::SubscriberInitExt as _;

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = server_log_subscriber(filter, io::stdout).try_init();
}

/// Captures what the server's log subscriber writes, for tests that assert
/// what a log line carries and what it must never carry.
#[cfg(test)]
pub(crate) mod test_log_capture {
    use std::io;
    use std::sync::{Arc, Mutex};

    use tracing_subscriber::EnvFilter;

    /// The test binary's global subscriber, installed before any test runs:
    /// it enables nothing and keeps every callsite's process-wide cached
    /// interest dynamic, so each event asks its own thread's subscriber and a
    /// capture never loses one to a callsite another thread cached as never
    /// ([log capture](../../../docs/dev/testing.md#log-capture)).
    #[ctor::ctor(unsafe)]
    fn keep_callsite_interest_dynamic() {
        use tracing::subscriber::{Interest, NoSubscriber};
        use tracing_subscriber::filter::dynamic_filter_fn;
        use tracing_subscriber::layer::SubscriberExt as _;

        // No registry: a span closed outside its own subscriber's scope releases
        // its parent through this one, which must ignore an id it never issued.
        let keeper = NoSubscriber::new()
            .with(dynamic_filter_fn(|_, _| false).with_callsite_filter(|_| Interest::sometimes()));
        // Nothing else runs before `main`, so the global default is unset; a
        // constructor must not panic, so a refusal is ignored, not unwrapped.
        let _ = tracing::subscriber::set_global_default(keeper);
    }

    #[derive(Clone, Default)]
    pub(crate) struct Capture(Arc<Mutex<Vec<u8>>>);

    impl Capture {
        /// The server subscriber under `directives`, writing into this capture.
        pub(crate) fn subscriber(
            &self,
            directives: &str,
        ) -> impl tracing::Subscriber + Send + Sync {
            let writer = self.clone();
            super::server_log_subscriber(EnvFilter::new(directives), move || writer.clone())
        }

        pub(crate) fn json_subscriber(
            &self,
            directives: &str,
        ) -> impl tracing::Subscriber + Send + Sync {
            let writer = self.clone();
            super::telemetry::subscriber(
                EnvFilter::new(directives),
                move || writer.clone(),
                true,
                None,
            )
        }

        /// Everything written so far, with ANSI styling removed so a test can
        /// match `field="value"` spellings.
        pub(crate) fn output(&self) -> String {
            let raw = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
            let mut plain = String::with_capacity(raw.len());
            let mut chars = raw.chars();
            while let Some(c) = chars.next() {
                if c == '\u{1b}' {
                    // CSI sequences: ESC '[' parameters, ending at a letter.
                    for c in chars.by_ref() {
                        if c.is_ascii_alphabetic() {
                            break;
                        }
                    }
                } else {
                    plain.push(c);
                }
            }
            plain
        }
    }

    impl io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write_all(bytes)?;
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A capture receives an event from a callsite that another thread, with
    /// no subscriber, hit first. Run alone, without the global subscriber
    /// above, that thread caches the callsite as never and the event is lost.
    #[test]
    fn a_capture_receives_a_callsite_another_thread_registered_first_issue_1560() {
        fn emit() {
            tracing::warn!("callsite first registered on another thread");
        }
        let capture = Capture::default();
        let _logs = tracing::subscriber::set_default(capture.subscriber("warn"));
        std::thread::spawn(emit).join().unwrap();
        emit();
        let logs = capture.output();
        assert!(
            logs.contains("callsite first registered on another thread"),
            "{logs:?}"
        );
    }
}

#[cfg(test)]
mod log_filter_tests {
    use super::test_log_capture::Capture;

    /// An unknown publication's log line names its graph commit in its own
    /// field, so an operator can look the commit up, and never the message,
    /// which can carry storage paths. Another uncertain failure names none.
    #[test]
    fn an_unknown_publication_logs_its_commit_and_no_message_issue_1067() {
        for json in [false, true] {
            let capture = Capture::default();
            let subscriber: Box<dyn tracing::Subscriber + Send + Sync> = if json {
                Box::new(capture.json_subscriber("debug"))
            } else {
                Box::new(capture.subscriber("debug"))
            };
            let logs = tracing::subscriber::set_default(subscriber);
            let error =
                super::ApiError::from_omni(omnigraph::error::OmniError::manifest_publish_in_doubt(
                    "01JCOMMITUNKNOWN",
                    "graph commit 01JCOMMITUNKNOWN may be durable: \
                     s3://bucket/private/__manifest/_versions/7.manifest",
                ));
            assert!(error.completion_uncertain());
            let storage = super::ApiError::from_omni(omnigraph::error::OmniError::Storage(
                omnigraph::error::StorageFailure::new(
                    omnigraph::error::StorageFailureKind::Unknown,
                    "storage: s3://bucket/private/node/data/1.lance",
                ),
            ));
            assert!(storage.completion_uncertain());
            drop(logs);
            let output = capture.output();
            let lines: Vec<&str> = output
                .lines()
                .filter(|line| line.contains("engine failure without definite completion evidence"))
                .collect();
            assert_eq!(lines.len(), 2, "{output}");
            if json {
                let publication: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
                let storage: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
                assert_eq!(publication["publication"], "01JCOMMITUNKNOWN", "{output}");
                assert!(storage.get("publication").is_none(), "{output}");
            } else {
                assert!(
                    lines[0].contains(r#"publication="01JCOMMITUNKNOWN""#),
                    "{output}"
                );
                assert!(!lines[1].contains("publication="), "{output}");
            }
            assert!(!output.contains("s3://bucket"), "{output}");
        }
    }

    #[test]
    fn restricted_dependency_logs_remain_filtered_under_specific_directives() {
        // Each directive set, and whether it enables DEBUG on unrestricted targets.
        for ((directives, debug), json) in [
            ("trace", true),
            ("debug,rmcp::service=trace", true),
            (
                "info,lance::dataset_events=trace,lance::file_audit=trace",
                false,
            ),
        ]
        .into_iter()
        .flat_map(|case| [false, true].map(|json| (case, json)))
        {
            let captured = Capture::default();
            let subscriber: Box<dyn tracing::Subscriber + Send + Sync> = if json {
                Box::new(captured.json_subscriber(directives))
            } else {
                Box::new(captured.subscriber(directives))
            };
            tracing::subscriber::with_default(subscriber, || {
                tracing::debug!(target: "rmcp::service", request = "PRIVATE_REQUEST_MARKER", "received request");
                tracing::trace!(target: "rmcp::transport::streamable_http_server::tower", message = "PRIVATE_RESULT_MARKER");
                tracing::debug!(target: "rmcp", "PRIVATE_ROOT_MARKER");
                tracing::warn!(target: "rmcp::service", "SDK_WARNING_MARKER");
                tracing::error!(target: "rmcp", "SDK_ERROR_MARKER");
                tracing::debug!(target: "omnigraph_server", "NATIVE_DEBUG_MARKER");
                tracing::debug!(target: "rmcp_extension", "UNRELATED_DEBUG_MARKER");
                tracing::info!(target: "lance::dataset_events", uri = "PRIVATE_URI_MARKER", "loading");
                tracing::info!(target: "lance::file_audit", path = "PRIVATE_PATH_MARKER", "create");
                tracing::warn!(target: "lance::dataset_events", "LANCE_WARNING_MARKER");
                tracing::info!(target: "lance::execution", "LANCE_EXECUTION_MARKER");
            });
            let output = captured.output();
            for private in [
                "PRIVATE_REQUEST_MARKER",
                "PRIVATE_RESULT_MARKER",
                "PRIVATE_ROOT_MARKER",
                "PRIVATE_URI_MARKER",
                "PRIVATE_PATH_MARKER",
            ] {
                assert!(!output.contains(private), "{directives}: {output}");
            }
            for visible in [
                "SDK_WARNING_MARKER",
                "SDK_ERROR_MARKER",
                "LANCE_WARNING_MARKER",
                "LANCE_EXECUTION_MARKER",
            ] {
                assert!(output.contains(visible), "{directives}: {output}");
            }
            for unrestricted in ["NATIVE_DEBUG_MARKER", "UNRELATED_DEBUG_MARKER"] {
                assert_eq!(
                    output.contains(unrestricted),
                    debug,
                    "{directives}: {output}"
                );
            }
        }
    }

    /// A request log names the graph by its ID. Its storage root is physical
    /// placement and can carry credentials an operator wrote into the URI. The
    /// whole log is checked, so Lance's own events, which the subscriber
    /// restricts by target name, also prove the root never reaches it.
    #[tokio::test]
    async fn stored_query_invocation_logs_the_graph_id_not_its_storage_root() {
        use tower::ServiceExt as _;

        let capture = Capture::default();
        let _logs = tracing::subscriber::set_default(capture.subscriber("info"));
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("private-storage-root.omni");
        let uri = root.to_string_lossy().into_owned();
        super::Omnigraph::init(&uri, "node Doc { slug: String @key }")
            .await
            .unwrap();
        let registry = super::QueryRegistry::from_specs(vec![super::queries::RegistrySpec {
            name: "docs".to_string(),
            source: "query docs() { match { $d: Doc } return { $d.slug } }".to_string(),
            expose: false,
            tool_name: None,
        }])
        .unwrap();
        let state = super::AppState::open_single_with_queries(uri, Vec::new(), None, registry)
            .await
            .unwrap();
        let response = super::build_app(state)
            .oneshot(
                axum::http::Request::post("/graphs/default/queries/docs")
                    .header(
                        super::api::HTTP_API_CONTRACT_HEADER,
                        super::api::HTTP_API_CONTRACT,
                    )
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(r#"{"expect_mutation":false}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);

        let output = capture.output();
        let invoked = output
            .lines()
            .find(|line| line.contains("stored query invoked"))
            .unwrap_or_else(|| panic!("no invocation log: {output}"));
        assert!(invoked.contains("graph_id=default"), "{invoked}");
        assert!(!output.contains("private-storage-root"), "{output}");
    }
}

/// Log each non-blocking advisory from a registry check report.
fn log_registry_warnings(label: &str, report: &queries::CheckReport) {
    for warning in &report.warnings {
        warn!(graph = label, query = %warning.query, "stored query: {}", warning.message);
    }
}

fn validate_registry_against_catalog(
    registry: &QueryRegistry,
    catalog: &Catalog,
    label: &str,
) -> omnigraph::error::Result<()> {
    let report = check(registry, catalog);
    if report.has_breakages() {
        return Err(OmniError::manifest(format_check_breakages(label, &report)));
    }
    log_registry_warnings(label, &report);
    Ok(())
}

/// Validate a loaded stored-query registry against the live schema and
/// resolve it to an attachable handle. Refuses boot on any breakage
/// (same posture as bad policy YAML), logs the non-blocking warnings,
/// and collapses an empty registry to `None` (nothing attached). This is
/// the single gate every open path funnels through, so no opener can
/// attach a registry that has not been schema-checked. `label` names the
/// graph in messages.
fn validate_and_attach(
    queries: QueryRegistry,
    catalog: &Catalog,
    label: &str,
) -> Result<Option<Arc<QueryRegistry>>> {
    validate_registry_against_catalog(&queries, catalog, label)
        .map_err(|err| color_eyre::eyre::eyre!(err.to_string()))?;
    Ok(if queries.is_empty() {
        None
    } else {
        Some(Arc::new(queries))
    })
}

pub fn build_app(state: AppState) -> Router {
    // The per-graph protected routes, identical in single + multi mode.
    // Middleware wraps them in this order (outer first, inner last):
    //   1. `require_bearer_auth` — extracts the bearer token and injects
    //      `AuthenticatedActor` (or rejects 401).
    //   2. `require_contract` — refuses unsupported HTTP contracts before
    //      graph resolution or request-body work.
    //   3. `require_expected_actor` — refuses a request whose
    //      `omnigraph-if-actor` names another actor than its credential.
    //   4. `resolve_graph_handle` — captures `serving::GraphRequest` based on
    //      the active mode (single: the only handle; multi: lookup by
    //      `{graph_id}` in the URI path).
    let per_graph_routes = http_operations::graph().into_router();
    let per_graph_protected = guarded(&state, per_graph_routes, |routes| {
        routes.route_layer(middleware::from_fn_with_state(
            state.clone(),
            resolve_graph_handle,
        ))
    });
    let access = guarded(
        &state,
        http_operations::graph_access().into_router(),
        |routes| {
            routes.route_layer(middleware::from_fn_with_state(
                state.clone(),
                resolve_graph_access,
            ))
        },
    );

    // Management endpoints (`GET /graphs`) live alongside the per-graph
    // router. They go through bearer auth but NOT through
    // `resolve_graph_handle` — they operate on the registry directly.
    //
    // Runtime add/remove (`POST /graphs`, `DELETE /graphs/{id}`) is not
    // exposed — inventory additions use the server-owned deployment route.
    let management = guarded(
        &state,
        http_operations::management().into_router(),
        |routes| routes,
    );

    let deployment_routes = http_operations::deployments().into_router();
    let deployments = guarded(&state, deployment_routes, |routes| {
        admitted(
            &state,
            routes.layer(DefaultBodyLimit::max(deployment::REQUEST_BYTES)),
        )
    });

    let catalogue_routes = Router::new()
        .route("/query", post(handlers::catalogue::catalogue_query))
        .route("/schema", get(handlers::catalogue::catalogue_schema))
        .route("/{*rest}", any(handlers::catalogue::catalogue_refused))
        .route("/", any(handlers::catalogue::catalogue_refused));
    let catalogue = guarded(&state, catalogue_routes, |routes| admitted(&state, routes));

    // RFC-011 cluster-only: per-graph routes always nest under
    // `/graphs/{graph_id}/...`; there are no flat single-graph routes.
    let protected: Router<AppState> = Router::new()
        .nest(CATALOGUE_ROUTE_PREFIX, catalogue)
        .nest(
            handlers::CLUSTER_PATH_PREFIX,
            per_graph_protected.merge(access),
        )
        .merge(management)
        .merge(deployments);

    let mut app = http_operations::probes()
        .into_router()
        .route("/openapi.json", get(server_openapi))
        .merge(protected);
    // MCP needs an authenticated caller; without a credential source there is
    // no actor for its policy checks, so the endpoint does not exist.
    if state.has_credential_source() {
        app = app.merge(mcp::router(state.clone()));
    }
    // Every 401, from any router, handler or fallback, carries the one
    // challenge, built once from the fixed OIDC resource binding.
    let challenge = challenge::Challenge::new(state.oidc_resource_url().as_deref());
    // The unrouted answer, and the method fallback of the public routes. A
    // protected route already has its own, from `guarded`, which this one
    // leaves alone. Inside the layers, so both answer with the contract
    // header.
    app.fallback(unrouted)
        .method_not_allowed_fallback(method_not_served)
        .layer(middleware::from_fn(http_contract::identify_response))
        .layer(middleware::from_fn_with_state(challenge, challenge::answer))
        .layer(DefaultBodyLimit::max(DEFAULT_REQUEST_BODY_LIMIT_BYTES))
        .layer(middleware::from_fn(telemetry::http_request))
        .with_state(state)
}

/// A protected router: its routes, then `inner` (the router's own layers),
/// then the guards every protected router shares, outer first: bearer
/// authentication, the HTTP contract and the actor assertion.
///
/// The method fallback goes on first, so the guards wrap it: a method the
/// path does not serve is refused by them like one it serves, and a request
/// learns which methods a path serves only once they admit it. Installed
/// after the guards, as the router-wide fallback in `build_app` is, it would
/// answer before them: axum replaces a route's default fallback wholesale,
/// layers included.
fn guarded(
    state: &AppState,
    routes: Router<AppState>,
    inner: impl FnOnce(Router<AppState>) -> Router<AppState>,
) -> Router<AppState> {
    inner(routes.method_not_allowed_fallback(method_not_served))
        .route_layer(middleware::from_fn(require_expected_actor))
        .route_layer(middleware::from_fn(http_contract::require_contract))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_bearer_auth,
        ))
}

/// `routes` behind workload admission.
fn admitted(state: &AppState, routes: Router<AppState>) -> Router<AppState> {
    routes.route_layer(middleware::from_fn_with_state(
        state.clone(),
        |State(state): State<AppState>, request: Request, next: Next| async move {
            ingress::admit(&state, request, next).await
        },
    ))
}

/// An unrouted path answers the error body every other refusal does.
async fn unrouted() -> ApiError {
    ApiError::not_found("no route matches the request path")
}

/// A routed path that does not serve the request's method.
async fn method_not_served() -> ApiError {
    ApiError::method_not_allowed("the request path does not serve this method")
}

pub async fn serve(config: ServerConfig) -> Result<()> {
    serve_config(config, None, None, McpSettings::default()).await
}

/// Serve with explicit MCP boot settings (`--mcp-*` flags and their
/// environment variables, resolved by [`McpSettings::resolve`]).
pub async fn serve_with_mcp_settings(config: ServerConfig, mcp: McpSettings) -> Result<()> {
    serve_config(config, None, None, mcp).await
}

/// Serve root-bound settings whose enabled identity trust was validated against
/// the applied snapshot's canonical root before any graph engine open.
pub async fn serve_with_data_token_trust(config: ManagedServerConfig) -> Result<()> {
    serve_config(config.config, config.trust, config.oidc_trust, config.mcp).await
}

async fn serve_config(
    config: ServerConfig,
    data_token_trust: Option<data_tokens::DataTokenTrust>,
    oidc_identity_trust: Option<Arc<oidc_identity::OidcIdentityTrust>>,
    mcp: McpSettings,
) -> Result<()> {
    // ADR 0049: the signal listener is installed before anything else, so
    // the shutdown bound covers startup. On the signal it sets `draining`,
    // arms the watchdog thread, and releases the graceful shutdown.
    let draining = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let shutdown_grace = config.shutdown_grace;
    let operations = operations::OperationRuntime::new();
    let listener_failed = Arc::new(tokio::sync::Notify::new());
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    {
        let draining = Arc::clone(&draining);
        let operations = operations.clone();
        let listener_failed = Arc::clone(&listener_failed);
        tokio::spawn(async move {
            // The first signal or uncertain owner fixes the one deadline.
            tokio::select! {
                () = shutdown_signal() => {},
                () = operations.fatal() => error!("owned completion uncertain; containing process"),
                () = listener_failed.notified() => error!("listener or graph startup failed; containing admitted work"),
            }
            operations.close();
            draining.store(true, std::sync::atomic::Ordering::SeqCst);
            arm_shutdown_watchdog(shutdown_grace);
            let _ = shutdown_tx.send(true);
        });
    }

    let token_source = resolve_token_source().await?;
    info!(source = token_source.name(), "loaded bearer token source");
    let tokens = token_source.load().await?;
    let process_defaults = ProcessDefaults::from_env()
        .map_err(|error| eyre!("session setting refused at startup: {error}"))?;

    // For runtime-state classification, "any policy configured" means
    // either the top-level/single-mode policy file OR a server-level
    // policy OR any per-graph policy file. Mirrors the
    // `requires_bearer_auth` semantics on AppState.
    let has_policy_configured = match &config.mode {
        ServerConfigMode::Multi {
            graphs,
            server_policy,
            catalogue_policy,
            ..
        } => {
            server_policy.is_some()
                || catalogue_policy.is_some()
                || graphs.iter().any(|g| g.policy.is_some())
        }
    };
    let runtime_state = classify_server_runtime_state(
        !tokens.is_empty() || data_token_trust.is_some() || oidc_identity_trust.is_some(),
        has_policy_configured,
        config.allow_unauthenticated,
    )?;
    match runtime_state {
        ServerRuntimeState::Open => warn!(
            "running with --unauthenticated: no bearer tokens, no policy file, all \
             requests permitted. This is for local dev only — do not expose to a \
             network you don't fully trust."
        ),
        ServerRuntimeState::DefaultDeny => warn!(
            "bearer tokens are configured but no policy file is set — running in \
             default-deny mode: every graph action is refused until a policy permits \
             it. Declare required policy bundles when bootstrapping; this deployment \
             class keeps existing policy bindings fixed."
        ),
        ServerRuntimeState::PolicyEnabled => {}
    }
    if config.allow_reads_without_policy {
        warn!(
            "OMNIGRAPH_ALLOW_READS_WITHOUT_POLICY is set: every static bearer token \
             may read every graph that has no applied policy. Tokens are not scoped \
             to graphs; apply a policy to each graph instead."
        );
    }

    let bind = config.bind.clone();
    let (state, prepared) = match config.mode {
        ServerConfigMode::Multi {
            graphs,
            config_path,
            server_policy,
            catalogue_policy,
        } => {
            info!(
                bind = %bind,
                mode = "cluster",
                graph_count = graphs.len(),
                config = %config_path.display(),
                "serving omnigraph"
            );
            let (state, prepared) = prepare_multi_graph_state(
                graphs,
                tokens,
                server_policy.as_ref(),
                config_path,
                config.cluster_admission,
            )
            .await?;
            state.set_catalogue_policy(load_catalogue_policy(catalogue_policy.as_ref())?);
            (state, prepared)
        }
    };

    let state = match data_token_trust {
        Some(trust) => state.with_data_token_trust(trust),
        None => state,
    };
    let state = match oidc_identity_trust {
        Some(trust) => {
            trust.start_refresh();
            state.with_oidc_identity_trust(trust)
        }
        None => state,
    };
    let listener = TcpListener::bind(&bind).await?;
    let listen_addr = listener.local_addr()?;
    {
        let stdout = io::stdout();
        let mut stdout = stdout.lock();
        writeln!(stdout, "{LISTEN_ADDR_PREFIX}{listen_addr}")?;
        stdout.flush()?;
    }

    let state = state
        .with_operations(operations.clone())
        .with_boot_witness(
            config.witness.clone(),
            Arc::clone(&draining),
            shutdown_grace,
        )
        .with_process_defaults(process_defaults)
        .with_mcp_settings(mcp)
        .with_operation_settings(
            OperationSettings::from_env()
                .map_err(|error| eyre!("operation setting refused at startup: {error}"))?,
        )
        .with_reads_without_policy(config.allow_reads_without_policy);
    deployment::initialize_boot_activation(&state);
    let retained_admission = state.cluster_admission.clone();
    if let Some(admission) = retained_admission.as_ref() {
        // A fenced lease means a successor may take over the cluster: this
        // process stops writing and exits without releasing the lock. The
        // watch holds no admission reference, so it never delays release.
        let fence = admission.lease_fence();
        let operations = operations.clone();
        tokio::spawn(async move {
            let fenced = fence.fenced().await;
            error!(
                ?fenced,
                "cluster admission lease fenced; containing process"
            );
            operations.contain();
        });
    }
    let startup_owner = operations
        .own_startup()
        .map_err(|error| eyre!(error.message))?;
    let startup_state = state.clone();
    let startup_failed = Arc::clone(&listener_failed);
    let startup = tokio::spawn(async move {
        let result =
            finish_graph_startup(startup_state.clone(), prepared, config.require_all_graphs).await;
        if result.is_err() {
            startup_state.operations.close();
            startup_failed.notify_one();
        }
        startup_owner.finish();
        result
    });
    let mut shutdown_rx = shutdown_rx;
    let served = axum::serve(listener, build_app(state))
        .with_graceful_shutdown(async move {
            while !*shutdown_rx.borrow() {
                if shutdown_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    if served.is_err() {
        operations.close();
        listener_failed.notify_one();
    }
    // Never abort a graph-open future when HTTP shutdown finishes first. The
    // one original process watchdog also bounds this retained startup owner.
    let startup_result = startup.await;
    if !operations.wait_logical_owners().await {
        // All known logical owners have finished. Retain unresolved
        // reservations until this nonzero process exit; this is containment,
        // not a native-I/O settlement or reusable-engine drain proof.
        error!("known owners drained after uncertain completion; terminating process");
        std::process::exit(2);
    }
    served?;
    startup_result.wrap_err("graph startup owner failed")??;
    if let Some(owner) = retained_admission {
        if owner.canonical_root().starts_with("az://") {
            // Azure keeps its existing stopped-process boundary until its
            // native clean-release path has independent qualification.
            warn!("Azure cluster admission retained after logical shutdown");
            return Ok(());
        }
        let scope = owner.io_scope().ok_or_else(|| {
            eyre!("cluster storage lifetime is untracked; retaining its admission")
        })?;
        scope.close();
        scope.wait_idle().await;
        if scope.is_uncertain() {
            return Err(eyre!(
                "storage completion uncertain; retaining cluster admission"
            ));
        }
        // Axum's connection completion notification can precede destruction
        // of its Hyper service and AppState. Drain those actual owners too;
        // the original process watchdog still bounds this wait.
        owner.wait_for_exclusive_owner().await;
        owner
            .release_after_settlement()
            .await
            .map_err(|error| eyre!("clean cluster release refused: {error:?}"))?;
    }
    Ok(())
}

/// Load a graph-scoped policy bundle from either source kind.
fn load_graph_policy(source: &PolicySource, graph_id: &str) -> Result<PolicyEngine> {
    match source {
        PolicySource::File(path) => Ok(PolicyEngine::load_graph(path, graph_id)?),
        PolicySource::Inline(text) => Ok(PolicyEngine::load_graph_from_source(text, graph_id)?),
    }
}

/// The engine catalogue scope's policy, compiled against the resource
/// `Graph::"og_catalog"` like any graph binding.
pub(crate) fn load_catalogue_policy(source: Option<&PolicySource>) -> Result<Option<PolicyEngine>> {
    source
        .map(|source| load_graph_policy(source, omnigraph_compiler::CATALOGUE_SCOPE))
        .transpose()
}

/// Parallel open of every graph in the startup config, with bounded
/// concurrency (`buffer_unordered(4)`). Graph-specific open failures
/// quarantine that graph; a nonempty configuration succeeds only if at least
/// one graph opens. An empty configuration opens none; the cluster settings
/// loader verifies its applied revision before calling this function.
///
/// Caller-supplied policies cannot declare deployment invariants. Use
/// `load_server_settings` and `serve` for an applied cluster policy.
///
/// The bound 4 is a rule-of-thumb for I/O-bound work. At N ≤ 10 this
/// trades startup latency for a small amount of concurrent S3 / Lance
/// open pressure.
pub async fn open_multi_graph_state(
    graphs: Vec<GraphStartupConfig>,
    tokens: Vec<(String, String)>,
    server_policy_source: Option<&PolicySource>,
    config_path: PathBuf,
    require_all_graphs: bool,
) -> Result<AppState> {
    open_multi_graph_state_admitted(
        graphs,
        tokens,
        server_policy_source,
        config_path,
        require_all_graphs,
        None,
    )
    .await
}

async fn acquire_server_graph_admission(
    uri: &str,
) -> Result<Option<omnigraph_cluster::ClusterAdmission>> {
    omnigraph_cluster::acquire_graph_admission(
        uri,
        omnigraph_cluster::ClusterAdmissionPurpose::Serve,
    )
    .await
    .map_err(|diagnostic| ClusterRefusal(diagnostic).into())
}

fn expected_server_schema_contract(
    admission: Option<&omnigraph_cluster::ClusterAdmission>,
    uri: &str,
) -> Result<Option<omnigraph::db::SchemaContractDigest>> {
    admission
        .map(|owner| {
            owner
                .expected_serving_schema_contract(uri)
                .cloned()
                .map_err(|diagnostic| ClusterRefusal(diagnostic).into())
        })
        .transpose()
}

async fn open_server_engine(
    uri: &str,
    admission: Option<&omnigraph_cluster::ClusterAdmission>,
) -> Result<Omnigraph> {
    let Some(owner) = admission else {
        return Ok(Omnigraph::open(uri).await?);
    };
    let scope = owner.io_scope();
    let db = if let Some(base) = owner.graph_base(uri) {
        let storage = match scope {
            Some(scope) => {
                omnigraph::storage::storage_read_through_scoped(&base, uri, scope).await?
            }
            None => omnigraph::storage::storage_read_through(&base, uri).await?,
        };
        Omnigraph::open_with_storage(uri, storage).await?
    } else if let Some(binding) = owner.storage_binding() {
        // The claim must reach the same provider destination as the lease,
        // including when graph opening happens later during online activation.
        let graph = binding.for_uri(uri)?;
        let storage = match scope {
            Some(scope) => omnigraph::storage::storage_for_binding_scoped(&graph, scope)?,
            None => omnigraph::storage::storage_for_binding(&graph)?,
        };
        Omnigraph::open_with_storage(uri, storage).await?
    } else if let Some(scope) = scope {
        Omnigraph::open_with_io_scope(uri, scope).await?
    } else {
        Omnigraph::open(uri).await?
    };
    Ok(db)
}

async fn claim_serving_main(
    db: Omnigraph,
    admission: Option<&omnigraph_cluster::ClusterAdmission>,
    expected: Option<&omnigraph::db::SchemaContractDigest>,
) -> Result<Omnigraph> {
    let Some(owner) = admission else {
        return Ok(db);
    };
    verify_server_schema_contract(&db, expected)?;
    let db = owner.bind_graph(db).await.map_err(ClusterRefusal)?;
    db.claim_branch_writer("main").await?;
    // An earlier publication may have won the version before the claim. The
    // achieved contract must still match the head the new owner will serve.
    verify_server_schema_contract(&db, expected)?;
    Ok(db)
}

fn verify_server_schema_contract(
    db: &Omnigraph,
    expected: Option<&omnigraph::db::SchemaContractDigest>,
) -> Result<()> {
    if expected.is_some_and(|expected| expected != &db.schema_contract_digest()) {
        bail!("[applied_schema_drift] graph differs from its achieved schema contract");
    }
    Ok(())
}

async fn open_multi_graph_state_admitted(
    graphs: Vec<GraphStartupConfig>,
    tokens: Vec<(String, String)>,
    server_policy_source: Option<&PolicySource>,
    config_path: PathBuf,
    require_all_graphs: bool,
    admission: Option<omnigraph_cluster::ClusterAdmission>,
) -> Result<AppState> {
    let (state, prepared) =
        prepare_multi_graph_state(graphs, tokens, server_policy_source, config_path, admission)
            .await?;
    let owner = state
        .operations
        .own_startup()
        .map_err(|error| eyre!(error.message))?;
    let result = finish_graph_startup(state.clone(), prepared, require_all_graphs).await;
    owner.finish();
    result?;
    Ok(state)
}

fn validate_embedded_policy(policy: Option<&PolicyEngine>) -> std::result::Result<(), InsertError> {
    if policy.is_some_and(|p| !p.invariants().is_empty()) {
        return Err(InsertError::UnmanagedPolicyInvariants);
    }
    Ok(())
}

/// Capture every fixed binding before exposing the startup inventory. Policy
/// files are never re-read by a later graph-open completion.
async fn prepare_multi_graph_state(
    graphs: Vec<GraphStartupConfig>,
    tokens: Vec<(String, String)>,
    server_policy_source: Option<&PolicySource>,
    config_path: PathBuf,
    admission: Option<omnigraph_cluster::ClusterAdmission>,
) -> Result<(AppState, PendingStartup)> {
    // Only the applied snapshot captured under a serving admission
    // carries deployment constraints. Later lock discovery does not bind
    // a caller-supplied policy to that cluster's deployment ledger.
    let server_policy = match server_policy_source {
        Some(PolicySource::File(path)) => Some(PolicyEngine::load_cluster(path)?),
        Some(PolicySource::Inline(source)) => Some(PolicyEngine::load_cluster_from_source(source)?),
        None => None,
    };
    if admission.is_none() || matches!(server_policy_source, Some(PolicySource::File(_))) {
        validate_embedded_policy(server_policy.as_ref())?;
    }
    let mut admission = match admission {
        Some(admission) => Some(admission),
        None => omnigraph_cluster::acquire_serving_admission(&config_path.to_string_lossy())
            .await
            .map_err(|diagnostics| {
                eyre!(
                    "cluster startup admission refused: {}",
                    diagnostics
                        .iter()
                        .map(|diagnostic| format!("[{}] {}", diagnostic.code, diagnostic.message))
                        .collect::<Vec<_>>()
                        .join("; ")
                )
            })?,
    };
    // Public construction helpers must not let a graph URI bypass the cluster
    // door, or move a captured lease to an unrelated graph/root.
    if admission.is_none() {
        for graph in &graphs {
            admission = acquire_server_graph_admission(&graph.uri).await?;
            if admission.is_some() {
                break;
            }
        }
    }
    if let Some(owner) = admission.as_ref() {
        owner.validate_serving().map_err(ClusterRefusal)?;
        for graph in &graphs {
            owner
                .validate_serving_graph(&graph.graph_id, &graph.uri)
                .map_err(ClusterRefusal)?;
        }
    }

    // Validate the whole identity map before any graph is opened. A failed
    // graph still occupies its configured key and root; duplicate or malformed
    // bindings must not be hidden by that graph's startup failure.
    let mut graphs = graphs;
    let mut keys = HashSet::with_capacity(graphs.len());
    let mut uris = HashSet::with_capacity(graphs.len());
    for cfg in &mut graphs {
        let id = GraphId::try_from(cfg.graph_id.clone())
            .map_err(|err| eyre!("graph id '{}': {err}", cfg.graph_id))?;
        let key = GraphKey::cluster(id);
        cfg.uri = normalize_root_uri(&cfg.uri)
            .wrap_err_with(|| format!("normalize URI for graph '{}'", cfg.graph_id))?;
        if !keys.insert(key.clone()) {
            return Err(InsertError::DuplicateKey(key).into());
        }
        if !uris.insert(cfg.uri.clone()) {
            return Err(InsertError::DuplicateUri(cfg.uri.clone()).into());
        }
    }

    // Capture each expected contract without opening engines. Contract checks
    // belong to each graph's startup outcome, alongside open and policy errors.
    let mut entries = Vec::with_capacity(graphs.len());
    let mut prepared = PendingStartup {
        opens: Vec::with_capacity(graphs.len()),
        first_failure: None,
    };
    for cfg in graphs {
        let expected = expected_server_schema_contract(admission.as_ref(), &cfg.uri)?;
        let key = GraphKey::cluster(
            GraphId::try_from(cfg.graph_id.clone()).expect("validated startup graph id"),
        );
        let uri = cfg.uri.clone();
        match prepare_single_graph(cfg, expected) {
            Ok(mut graph) => {
                graph.admission = admission.clone();
                entries.push(GraphEntry::Loading(Arc::clone(&graph.pending)));
                prepared.opens.push(graph);
            }
            Err(error) => entries.push(prepared.blocked(key, uri, error)),
        }
    }
    let workload = workload::WorkloadController::from_env();
    let state = AppState::new_multi_entries_admitted(
        entries,
        tokens,
        server_policy,
        workload,
        Some(config_path),
        admission,
    )
    .map_err(|err| eyre!("multi-graph registry: {err}"))?;
    Ok((state, prepared))
}

/// What a startup pass owes after preparation: the graph opens still to run,
/// and the first graph that failed, which a refusal of the whole pass names.
struct PendingStartup {
    opens: Vec<PreparedGraphOpen>,
    first_failure: Option<String>,
}

impl PendingStartup {
    /// Block a graph that failed to prepare or open, keeping the first cause.
    fn blocked(&mut self, key: GraphKey, uri: String, error: GraphOpenFailure) -> GraphEntry {
        self.first_failure
            .get_or_insert_with(|| format!("{}: {error:#}", key.graph_id));
        blocked_startup_graph(key, uri, error)
    }

    /// The suffix a refusal of the whole pass carries, naming its first cause.
    fn first_cause(&self) -> String {
        self.first_failure
            .as_deref()
            .map(|failure| format!("; first failure: {failure}"))
            .unwrap_or_default()
    }
}

/// Exactly one owned startup pass. A stopped process drains already entered
/// opens without starting replacements or installing a late serving handle.
async fn finish_graph_startup(
    state: AppState,
    mut startup: PendingStartup,
    require_all_graphs: bool,
) -> Result<()> {
    use futures::StreamExt;

    let registry = &state.routing().registry;
    let configured_graphs = registry.len();
    let mut failed = registry
        .entries()
        .iter()
        .filter(|entry| matches!(entry, GraphEntry::Blocked(_)))
        .count();
    let mut strict_results = Vec::new();
    let mut completion_failure = None;
    let mut opens = futures::stream::iter(std::mem::take(&mut startup.opens))
        .map(|prepared| {
            let operations = state.operations.clone();
            async move {
                if operations.snapshot().closed {
                    return None;
                }
                let pending = Arc::clone(&prepared.pending);
                let opened = open_prepared_graph(prepared).await;
                Some((pending, opened))
            }
        })
        .buffer_unordered(4);
    while let Some(result) = opens.next().await {
        let Some((pending, opened)) = result else {
            continue;
        };
        let result = match opened {
            Ok(opened) => GraphEntry::ready(opened.handle),
            Err(error) if error.admission_superseded() => {
                state.operations.contain_startup();
                completion_failure = Some(error.cause);
                // Already entered opens must still drain under the startup owner.
                continue;
            }
            Err(error) => startup.blocked(pending.key.clone(), pending.uri.clone(), error),
        };
        let blocked = matches!(result, GraphEntry::Blocked(_));
        failed += usize::from(blocked);
        if require_all_graphs && !blocked {
            strict_results.push((pending, result));
        } else if !state.operations.snapshot().closed {
            // Closure racing this check is expected; complete_startup performs
            // the authoritative check under the process/registry boundary.
            if let Err(error) =
                registry.complete_startup(&state.operations, vec![(pending, result)])
            {
                if !state.operations.snapshot().closed {
                    state.operations.contain_startup();
                    completion_failure = Some(eyre!(error.message));
                }
            }
        }
    }
    if let Some(error) = completion_failure {
        return Err(error);
    }
    if state.operations.snapshot().closed {
        return Ok(());
    }
    if require_all_graphs && failed > 0 {
        bail!(
            "strict multi-graph startup requires every graph to open ({} configured, {} failed){}",
            configured_graphs,
            failed,
            startup.first_cause()
        );
    }
    if failed == configured_graphs && configured_graphs > 0 {
        bail!(
            "no healthy graphs opened from multi-graph startup config ({} configured, {} failed){}",
            configured_graphs,
            failed,
            startup.first_cause()
        );
    }
    if require_all_graphs {
        if let Err(error) = registry.complete_startup(&state.operations, strict_results) {
            if !state.operations.snapshot().closed {
                return Err(eyre!(error.message));
            }
        }
    }
    Ok(())
}

fn blocked_startup_graph(key: GraphKey, uri: String, error: GraphOpenFailure) -> GraphEntry {
    // The whole cause chain, at WARN so the default `info` filter shows it.
    warn!(graph_id = %key.graph_id, error = %format_args!("{error:#}"), "graph blocked during startup");
    GraphEntry::Blocked(Arc::new(BlockedGraph {
        key,
        uri,
        policy: error.policy,
        failure: error.failure,
    }))
}

/// Detailed failure stays private; the registry retains only its classification
/// and a successfully loaded policy for authorized status disclosure.
struct GraphOpenFailure {
    failure: StartupFailure,
    policy: Option<Arc<PolicyEngine>>,
    cause: color_eyre::Report,
}

impl GraphOpenFailure {
    /// Whether this open met a successor: its claim on the graph, or its lock
    /// or stamp on the cluster. A successor stamps the ledger before it claims
    /// a graph, so the stamp is what a delayed open sees first.
    fn admission_superseded(&self) -> bool {
        self.cause
            .downcast_ref::<OmniError>()
            .is_some_and(OmniError::is_writer_admission_superseded)
            || self
                .cause
                .downcast_ref::<ClusterRefusal>()
                .is_some_and(|refusal| operations::displaced(&refusal.0))
    }
}

/// A cluster refusal carried as an error, so its code reaches the caller that
/// classifies it. It reads as the refusal always has: `[code] message`.
#[derive(Debug)]
struct ClusterRefusal(omnigraph_cluster::Diagnostic);

impl std::fmt::Display for ClusterRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}] {}", self.0.code, self.0.message)
    }
}

impl std::error::Error for ClusterRefusal {}

impl std::fmt::Debug for GraphOpenFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphOpenFailure")
            .field("failure", &self.failure)
            .field("cause", &self.cause)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Display for GraphOpenFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.cause, f)
    }
}

struct PreparedGraphOpen {
    cfg: GraphStartupConfig,
    pending: Arc<LoadingGraph>,
    expected: Option<omnigraph::db::SchemaContractDigest>,
    admission: Option<omnigraph_cluster::ClusterAdmission>,
}

#[cfg(test)]
async fn open_single_graph(
    cfg: GraphStartupConfig,
    expected: Option<omnigraph::db::SchemaContractDigest>,
) -> std::result::Result<OpenedGraph, GraphOpenFailure> {
    open_prepared_graph(prepare_single_graph(cfg, expected)?).await
}

/// Validate and capture policy before the listener or any engine open.
fn prepare_single_graph(
    mut cfg: GraphStartupConfig,
    expected: Option<omnigraph::db::SchemaContractDigest>,
) -> std::result::Result<PreparedGraphOpen, GraphOpenFailure> {
    let initial_failure = |cause| GraphOpenFailure {
        failure: StartupFailure::OpenFailed,
        policy: None,
        cause,
    };
    let graph_id = GraphId::try_from(cfg.graph_id.clone())
        .map_err(|err| initial_failure(eyre!("graph id '{}': {err}", cfg.graph_id)))?;
    let uri = normalize_root_uri(&cfg.uri).map_err(|err| {
        initial_failure(eyre!("normalize URI for graph '{}': {err}", cfg.graph_id))
    })?;
    // A rejected cluster binding supplies no graph-policy authority. Never
    // interpret the omitted policy as a default-allow binding or open the root.
    if cfg.startup_failure == Some(StartupFailure::InvalidConfiguration) {
        return Err(GraphOpenFailure {
            failure: StartupFailure::InvalidConfiguration,
            policy: None,
            cause: eyre!("graph configuration was refused before graph open"),
        });
    }
    let policy = cfg
        .policy
        .as_ref()
        .map(|source| load_graph_policy(source, graph_id.as_str()).map(Arc::new))
        .transpose()
        .map_err(|cause| GraphOpenFailure {
            failure: StartupFailure::InvalidPolicy,
            policy: None,
            cause,
        })?;
    let failure = |failure, cause| GraphOpenFailure {
        failure,
        policy: policy.clone(),
        cause,
    };

    if let Some(refused) = cfg.startup_failure {
        return Err(failure(
            refused,
            eyre!("graph startup settings were refused"),
        ));
    }

    // Project the external-resource policy before the writable open. Startup
    // never publishes graph content; writable local open does probe filesystem
    // create-if-absent support and is therefore not an effect-free operation.
    cfg.external_blob_policy = cfg.external_blob_policy.server_safe_only().map_err(|err| {
        failure(
            StartupFailure::InvalidExternalBlobPolicy,
            eyre!(
                "external Blob policy for graph '{}' is invalid: {err}",
                graph_id,
            ),
        )
    })?;
    cfg.uri = uri.clone();
    Ok(PreparedGraphOpen {
        cfg,
        pending: Arc::new(LoadingGraph {
            key: GraphKey::cluster(graph_id),
            uri,
            policy,
        }),
        expected,
        admission: None,
    })
}

async fn open_prepared_graph(
    prepared: PreparedGraphOpen,
) -> std::result::Result<OpenedGraph, GraphOpenFailure> {
    let PreparedGraphOpen {
        cfg,
        pending,
        expected,
        admission,
    } = prepared;
    let graph_id = &pending.key.graph_id;
    let uri = pending.uri.clone();
    let policy = pending.policy.clone();
    let failure = |failure, cause| GraphOpenFailure {
        failure,
        policy: policy.clone(),
        cause,
    };
    let opened = open_server_engine(&uri, admission.as_ref()).await;
    let db = opened.map_err(|err| {
        failure(
            StartupFailure::OpenFailed,
            eyre!(
                "open graph '{}' at {}: {err}",
                graph_id,
                omnigraph::storage::redacted_storage_uri(&uri)
            ),
        )
    })?;
    verify_server_schema_contract(&db, expected.as_ref())
        .map_err(|cause| failure(StartupFailure::OpenFailed, cause))?;
    let db = db
        .with_external_blob_policy(cfg.external_blob_policy)
        .map_err(|err| {
            failure(
                StartupFailure::InvalidExternalBlobPolicy,
                eyre!(
                    "external Blob policy for graph '{}' is invalid: {err}",
                    graph_id,
                ),
            )
        })?;
    let db = if let Some(embedding) = cfg.embedding {
        db.with_embedding_config(Arc::new(embedding))
    } else {
        db
    };
    let queries = validate_and_attach(cfg.queries, &db.catalog(), graph_id.as_str())
        .map_err(|cause| failure(StartupFailure::InvalidStoredQueries, cause))?;
    let db = claim_serving_main(db, admission.as_ref(), expected.as_ref())
        .await
        .map_err(|cause| failure(StartupFailure::OpenFailed, cause))?;
    let db = match &policy {
        Some(policy) => {
            let checker = Arc::clone(policy) as Arc<dyn omnigraph_policy::PolicyChecker>;
            db.with_policy(checker)
        }
        None => db,
    };

    Ok(OpenedGraph {
        handle: Arc::new(GraphHandle {
            key: pending.key.clone(),
            uri,
            engine: Arc::new(db),
            policy,
            queries,
        }),
    })
}

async fn wait_for_ctrl_c() {
    if let Err(err) = tokio::signal::ctrl_c().await {
        error!(error = %err, "failed to install ctrl-c handler");
    }
}

#[cfg(unix)]
async fn wait_for_shutdown_signal_with_terminate(mut terminate: tokio::signal::unix::Signal) {
    tokio::select! {
        () = wait_for_ctrl_c() => {},
        received = terminate.recv() => {
            if received.is_none() {
                error!("SIGTERM handler closed before receiving a signal");
            }
        }
    }
}

#[cfg(unix)]
async fn wait_for_shutdown_signal() {
    match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(terminate) => wait_for_shutdown_signal_with_terminate(terminate).await,
        Err(err) => {
            error!(error = %err, "failed to install SIGTERM handler; waiting for ctrl-c only");
            wait_for_ctrl_c().await
        }
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown_signal() {
    wait_for_ctrl_c().await
}

async fn shutdown_signal() {
    wait_for_shutdown_signal().await;
    info!("shutdown signal received");
}

/// One absolute deadline on graceful shutdown (ADR 0049): in-flight work
/// may finish until `grace` after the signal; then the process exits 2
/// without claiming success. A zero grace is an immediate cutoff. The
/// watchdog is an operating-system thread, not a task: a blocked executor,
/// a stalled teardown, or a runtime that never polls again cannot postpone
/// it. The exit is crash-equivalent for the work it interrupts, and the
/// engine's durability and next-open recovery remain the authority for it.
fn arm_shutdown_watchdog(grace: std::time::Duration) {
    if grace.is_zero() {
        error!("shutdown grace is zero; exiting immediately with unfinished work");
        std::process::exit(2);
    }
    let Some(deadline) = std::time::Instant::now().checked_add(grace) else {
        error!("shutdown grace exceeds supported clock range; exiting 2");
        std::process::exit(2);
    };
    std::thread::Builder::new()
        .name("shutdown-watchdog".to_string())
        .spawn(move || {
            std::thread::sleep(deadline.saturating_duration_since(std::time::Instant::now()));
            error!(
                grace_seconds = grace.as_secs(),
                "shutdown deadline reached with unfinished work; exiting 2"
            );
            std::process::exit(2);
        })
        .expect("the shutdown watchdog thread spawns");
}

#[cfg(all(test, unix))]
mod shutdown_signal_tests {
    use std::process::Command;
    use std::time::Duration;

    use super::*;

    const SIGTERM_CHILD_ENV: &str = "OMNIGRAPH_SERVER_SIGTERM_TEST_CHILD";
    const SIGTERM_READY_PATH_ENV: &str = "OMNIGRAPH_SERVER_SIGTERM_TEST_READY_PATH";

    #[tokio::test(flavor = "current_thread")]
    #[ignore = "subprocess helper; exercised by sigterm_reaches_the_shared_shutdown_path"]
    async fn sigterm_child_waits_for_signal() {
        if std::env::var_os(SIGTERM_CHILD_ENV).is_none() {
            return;
        }

        let terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).unwrap();
        let ready_path = std::env::var(SIGTERM_READY_PATH_ENV).unwrap();
        std::fs::write(ready_path, b"ready").unwrap();

        tokio::time::timeout(
            Duration::from_secs(5),
            wait_for_shutdown_signal_with_terminate(terminate),
        )
        .await
        .expect("SIGTERM was not observed before the child deadline");
    }

    #[test]
    fn sigterm_reaches_the_shared_shutdown_path() {
        let temp = tempfile::tempdir().unwrap();
        let ready_path = temp.path().join("signal-handler-ready");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("shutdown_signal_tests::sigterm_child_waits_for_signal")
            .arg("--ignored")
            .arg("--nocapture")
            .env(SIGTERM_CHILD_ENV, "1")
            .env(SIGTERM_READY_PATH_ENV, &ready_path)
            .spawn()
            .unwrap();

        for _ in 0..500 {
            if ready_path.exists() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            ready_path.exists(),
            "SIGTERM helper did not install its handler before the deadline"
        );

        let status = Command::new("kill")
            .arg("-TERM")
            .arg(child.id().to_string())
            .status()
            .unwrap();
        assert!(status.success(), "kill -TERM failed with {status}");

        let status = child.wait().unwrap();
        assert!(status.success(), "SIGTERM helper failed with {status}");
    }

    const WATCHDOG_CHILD_ENV: &str = "OMNIGRAPH_SERVER_WATCHDOG_TEST_CHILD";

    #[tokio::test(flavor = "current_thread")]
    #[ignore = "subprocess helper; exercised by the_shutdown_watchdog_exits_nonzero_at_the_deadline"]
    async fn watchdog_child_outlives_its_deadline() {
        if std::env::var_os(WATCHDOG_CHILD_ENV).is_none() {
            return;
        }
        arm_shutdown_watchdog(Duration::from_millis(500));
        // Non-cooperative work: block the only runtime thread so no task,
        // timer, or teardown can run. Only a thread watchdog ends this.
        std::thread::sleep(Duration::from_secs(60));
    }

    #[test]
    fn the_flag_wins_and_the_environment_is_read_only_without_it() {
        assert_eq!(
            resolve_shutdown_grace_from(Some(10), Some("bogus")).unwrap(),
            Duration::from_secs(10)
        );
        assert_eq!(
            resolve_shutdown_grace_from(None, Some(" 7 ")).unwrap(),
            Duration::from_secs(7)
        );
        assert_eq!(
            resolve_shutdown_grace_from(None, None).unwrap(),
            DEFAULT_SHUTDOWN_GRACE
        );
        assert!(resolve_shutdown_grace_from(None, Some("bogus")).is_err());
    }

    #[test]
    fn the_shutdown_watchdog_exits_nonzero_at_the_deadline() {
        let started = std::time::Instant::now();
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("shutdown_signal_tests::watchdog_child_outlives_its_deadline")
            .arg("--ignored")
            .arg("--nocapture")
            .env(WATCHDOG_CHILD_ENV, "1")
            .status()
            .unwrap();
        assert_eq!(
            status.code(),
            Some(2),
            "the watchdog must exit 2 at the deadline, got {status}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the watchdog did not bound the process: {:?}",
            started.elapsed()
        );
    }
}
