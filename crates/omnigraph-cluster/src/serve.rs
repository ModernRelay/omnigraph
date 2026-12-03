//! Phase-5 serving snapshot: the read-only loader a `--cluster` server
//! boots from (moved verbatim from lib.rs in the modularization).

use super::*;
use crate::config::storage_root_conflict_code;
use crate::policy_binding::{PolicyBindings, Scope};

/// One graph in a serving snapshot: its id and on-disk root.
#[derive(Debug, Clone)]
pub struct ServingGraph {
    pub graph_id: String,
    pub root: PathBuf,
    pub embedding: Option<EmbeddingProviderConfig>,
    /// Full normalized applied policy. The server projects this exactly once,
    /// immediately before installing it on the engine handle.
    pub external_blob_policy: omnigraph::ExternalBlobPolicy,
}

/// One stored query: its graph binding, registry name, and verified source.
#[derive(Debug, Clone)]
pub struct ServingQuery {
    pub graph_id: String,
    pub name: String,
    pub source: String,
}

/// One policy bundle: its verified catalog blob path and applied bindings
/// (normalized typed refs: `cluster` | `graph.<id>`).
#[derive(Debug, Clone)]
pub struct ServingPolicy {
    pub name: String,
    /// The policy bundle CONTENT, digest-verified against the applied
    /// revision at read time. Content, not a path: the catalog may live on
    /// object storage, and the server must not re-read mutable state.
    pub source: String,
    pub applies_to: Vec<String>,
}

/// An applied graph refused by snapshot safety checks. Preserve its exact
/// configured storage root without loading rejected policies or graph data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServingBlockedGraph {
    pub graph_id: String,
    pub root: PathBuf,
}

/// Everything a server needs to boot from the cluster catalog (RFC-005 §D2).
#[derive(Debug, Clone)]
pub struct ServingSnapshot {
    pub graphs: Vec<ServingGraph>,
    pub queries: Vec<ServingQuery>,
    pub policies: Vec<ServingPolicy>,
    pub diagnostics: Vec<Diagnostic>,
    /// The applied revision's `config_digest`: what a server booted from
    /// reports as its `booted_serving_digest` (RFC 0049).
    pub config_digest: Option<String>,
    /// The ledger revision and CAS this snapshot was read from.
    pub state_revision: u64,
    pub state_cas: Option<String>,
    /// Every graph the applied revision names, sorted.
    pub applied_graphs: Vec<String>,
    /// Applied graphs refused by legacy recovery-evidence or external Blob
    /// safety checks, sorted. Evidence for an unregistered graph never adds
    /// that graph to the applied inventory.
    pub quarantined_graphs: Vec<ServingBlockedGraph>,
}

impl ServingSnapshot {
    /// The bundle bound to `graph`. A snapshot read from a ledger carries at
    /// most one, since the binding rule refused any other ledger
    /// (`PolicyBindings`); every consumer selects a graph's bundle here.
    pub fn graph_policy(&self, graph: &str) -> Option<&ServingPolicy> {
        self.bound(Scope::Graph(graph))
    }

    /// The bundle bound to the cluster scope, under the same rule.
    pub fn cluster_policy(&self) -> Option<&ServingPolicy> {
        self.bound(Scope::Cluster)
    }

    fn bound(&self, scope: Scope<'_>) -> Option<&ServingPolicy> {
        self.policies.iter().find(|policy| {
            policy
                .applies_to
                .iter()
                .any(|binding| Scope::parse(binding) == Some(scope))
        })
    }
}

/// A serving snapshot paired with the canonical root of the same opened store.
///
/// The binding is read-only metadata for managed boot trust, not a writer fence
/// or a guarantee that the ledger has not changed since this snapshot was read.
/// Only the root-bound readers can construct this pair.
#[derive(Debug, Clone)]
pub struct RootBoundServingSnapshot {
    snapshot: ServingSnapshot,
    canonical_root: String,
}

impl RootBoundServingSnapshot {
    pub fn snapshot(&self) -> &ServingSnapshot {
        &self.snapshot
    }

    pub fn canonical_root(&self) -> &str {
        &self.canonical_root
    }

    /// Discard the root binding and return the legacy snapshot projection.
    pub fn into_snapshot(self) -> ServingSnapshot {
        self.snapshot
    }
}

/// Serving input captured while holding the cluster's lifetime admission.
/// Serving requires a cluster ledger with recorded graph roots.
#[derive(Debug, Clone)]
pub struct AdmittedServingSnapshot {
    snapshot: ServingSnapshot,
    canonical_root: String,
    admission: Option<crate::admission::ClusterAdmission>,
}

impl AdmittedServingSnapshot {
    pub(crate) fn from_bootstrap(
        snapshot: ServingSnapshot,
        canonical_root: String,
        admission: crate::admission::ClusterAdmission,
    ) -> Self {
        Self {
            snapshot,
            canonical_root,
            admission: Some(admission),
        }
    }

    pub fn canonical_root(&self) -> &str {
        &self.canonical_root
    }

    pub fn into_parts(
        self,
    ) -> (
        ServingSnapshot,
        String,
        Option<crate::admission::ClusterAdmission>,
    ) {
        (self.snapshot, self.canonical_root, self.admission)
    }
}

/// Acquire stamped admission before capturing the applied serving input. The caller
/// must retain the admission through graph opening and the server's lifetime.
/// A bare path resolves `cluster.yaml`'s storage root; a URI is config-free.
pub async fn admit_serving_snapshot(
    cluster: &str,
) -> Result<AdmittedServingSnapshot, Vec<Diagnostic>> {
    let store = if cluster.contains("://") {
        ClusterStore::for_storage_root(cluster).map_err(|diagnostic| vec![diagnostic])?
    } else {
        store_for_serving_snapshot(Path::new(cluster))?
    };
    let store = store
        .with_io_scope(omnigraph_storage::StorageIoScope::new())
        .map_err(|diagnostic| vec![diagnostic])?;
    store
        .require_no_clone_marker()
        .await
        .map_err(|diagnostic| vec![diagnostic])?;
    admit_serving_store(store).await
}

/// [`admit_serving_snapshot`] for the storage root `cluster` read through the
/// applied cluster root `base` (the graph shallow clone RFC): the lock and
/// the admission stamps land under `cluster`, the serving input is the base's
/// applied revision, and the base is never written. `cluster` is a storage
/// root's URI: a clone root holds no declaration, so a config directory is
/// refused.
pub async fn admit_serving_snapshot_over(
    cluster: &str,
    base: &str,
) -> Result<AdmittedServingSnapshot, Vec<Diagnostic>> {
    if !cluster.contains("://") {
        return Err(vec![Diagnostic::error(
            "storage_root_invalid",
            "storage",
            "--base reads a storage root through a base cluster root; name the clone root by its URI (file:// or s3://), not by a config directory",
        )]);
    }
    let scope = omnigraph_storage::StorageIoScope::new();
    let store = ClusterStore::for_clone_root(cluster, base, scope)
        .await
        .map_err(|diagnostic| vec![diagnostic])?;
    admit_serving_store(store).await
}

async fn admit_serving_store(
    store: ClusterStore,
) -> Result<AdmittedServingSnapshot, Vec<Diagnostic>> {
    let owner = crate::admission::acquire_with_store(
        &store,
        crate::admission::ClusterAdmissionPurpose::Serve,
    )
    .await
    .map_err(|diagnostic| vec![diagnostic])?
    .ok_or_else(|| vec![missing_state_diagnostic(store.display_root())])?;
    // A capture failure follows the admission stamps, so retain its lock.
    let snapshot = match owner.capture_serving_snapshot().await {
        Ok(snapshot) => snapshot,
        Err(mut diagnostics) => {
            let error = diagnostics.remove(0);
            diagnostics.insert(0, owner.retain_after_stamp(error));
            return Err(diagnostics);
        }
    };
    Ok(AdmittedServingSnapshot {
        snapshot,
        canonical_root: owner.canonical_root().to_string(),
        admission: Some(owner),
    })
}

/// Acquire lifetime admission for a server config directory or storage URI.
/// This resolves the root only; serving input must be captured under the guard.
pub async fn acquire_serving_admission(
    cluster: &str,
) -> Result<Option<crate::admission::ClusterAdmission>, Vec<Diagnostic>> {
    let store = if cluster.contains("://") {
        ClusterStore::for_storage_root(cluster).map_err(|diagnostic| vec![diagnostic])?
    } else {
        store_for_serving_snapshot(Path::new(cluster))?
    };
    let store = store
        .with_io_scope(omnigraph_storage::StorageIoScope::new())
        .map_err(|diagnostic| vec![diagnostic])?;
    crate::admission::acquire_with_store(&store, crate::admission::ClusterAdmissionPurpose::Serve)
        .await
        .map_err(|diagnostic| vec![diagnostic])
}

/// Read the applied revision as a serving snapshot — the read-only loader for
/// server boot. Cluster-global readiness failures are all-or-nothing;
/// graph-attributed legacy evidence or unsafe Blob bindings quarantine their
/// graphs. This loader never runs recovery or converts a legacy ledger.
/// Takes no lock: the state file is replaced atomically, so this reads a
/// consistent point-in-time ledger.
pub async fn read_serving_snapshot(
    config_dir: impl AsRef<Path>,
) -> Result<ServingSnapshot, Vec<Diagnostic>> {
    let backend = store_for_serving_snapshot(config_dir.as_ref())?;
    read_snapshot_with_store(&backend).await
}

fn store_for_serving_snapshot(config_dir: &Path) -> Result<ClusterStore, Vec<Diagnostic>> {
    // The declared storage: root decides where the ledger/catalog/graphs
    // live; config parse errors surface through the normal validation path.
    let parsed = parse_cluster_config(config_dir);
    crate::store_for_parsed_config(config_dir, parsed.raw.as_ref())
        .map_err(|diagnostic| vec![diagnostic])
}

/// Read the applied revision directly from a storage root URI — config-free
/// serving: a `--cluster s3://bucket/prefix` or
/// `--cluster az://container/prefix` server needs no local files at all, only
/// the object-store location and credentials. The ledger and catalog ARE the
/// deployment artifact.
pub async fn read_serving_snapshot_from_storage(
    storage_root: &str,
) -> Result<ServingSnapshot, Vec<Diagnostic>> {
    let backend =
        ClusterStore::for_storage_root(storage_root).map_err(|diagnostic| vec![diagnostic])?;
    read_snapshot_with_store(&backend).await
}

/// Read applied state using the provider authority captured for the selected target.
pub async fn read_serving_snapshot_with_binding(
    binding: &omnigraph_storage::CapturedStorageBinding,
) -> Result<ServingSnapshot, Vec<Diagnostic>> {
    let backend =
        ClusterStore::for_storage_binding(binding).map_err(|diagnostic| vec![diagnostic])?;
    read_snapshot_with_store(&backend).await
}

/// Project only deployment-affected graphs and their verified runtime payloads.
/// The ledger and cluster management policy remain authoritative in full;
/// unrelated graph payload availability cannot veto an independent cutover.
pub async fn read_deployment_serving_snapshot(
    storage_root: &str,
    affected: &[String],
) -> Result<ServingSnapshot, Vec<Diagnostic>> {
    let backend =
        ClusterStore::for_storage_root(storage_root).map_err(|diagnostic| vec![diagnostic])?;
    read_snapshot_impl(&backend, false, None, Some(affected), None).await
}

impl crate::ClusterAdmission {
    /// Verify the owner of the same ledger image the server will project.
    /// An empty inventory has no graph opens at which to catch a transfer.
    pub(crate) async fn capture_serving_snapshot(
        &self,
    ) -> Result<ServingSnapshot, Vec<Diagnostic>> {
        let store = self.store();
        let captured = store
            .read_state(&mut store.observations())
            .await
            .map_err(|err| vec![err])?;
        let revision = captured
            .state
            .zip(captured.state_cas)
            .ok_or_else(|| vec![missing_state_diagnostic(store.display_root())])?;
        self.verify_ledger_stamp(&revision.0)
            .map_err(|err| vec![err])?;
        read_snapshot_impl(&store, false, None, None, Some(revision)).await
    }

    /// Capture the achieved graph roots, runtime bindings and schema contracts
    /// from one revision at this admission's storage destination.
    pub async fn activation_snapshot(
        &self,
        result_revision: u64,
        affected: &[String],
    ) -> Result<
        (
            ServingSnapshot,
            BTreeMap<String, omnigraph::db::SchemaContractDigest>,
        ),
        Diagnostic,
    > {
        let (state, cas) = crate::deployment::activation_state(self, result_revision).await?;
        let contracts = state
            .applied_revision
            .schema_contracts
            .clone()
            .expect("validated ledger");
        let snapshot = read_snapshot_impl(
            &self.store(),
            false,
            None,
            Some(affected),
            Some((state, cas)),
        )
        .await
        .map_err(|mut diagnostics| diagnostics.remove(0))?;
        Ok((snapshot, contracts))
    }
}

/// Test support: read a local cluster's serving snapshot through the
/// production reader while its storage root reads as `display_root` (see
/// `ClusterStore::with_display_root`). Project the verified graph leaves
/// under that display root for consumers of this test fixture.
#[cfg(any(test, feature = "test-util"))]
pub async fn read_serving_snapshot_with_display_root(
    config_dir: impl AsRef<Path>,
    display_root: &str,
) -> Result<ServingSnapshot, Vec<Diagnostic>> {
    let backend = ClusterStore::for_config_dir(config_dir.as_ref())
        .map_err(|diagnostic| vec![diagnostic])?
        .with_display_root(display_root);
    let mut snapshot = read_snapshot_with_store(&backend).await?;
    let projected = |root: &Path| {
        Path::new(display_root)
            .join("graphs")
            .join(root.file_name().expect("verified graph root"))
    };
    for graph in &mut snapshot.graphs {
        graph.root = projected(&graph.root);
    }
    for graph in &mut snapshot.quarantined_graphs {
        graph.root = projected(&graph.root);
    }
    Ok(snapshot)
}

/// Read an applied snapshot and its canonical store root for managed boot trust.
/// Ordinary snapshot reads do not perform this extra canonicalization step.
pub async fn read_root_bound_serving_snapshot(
    config_dir: impl AsRef<Path>,
) -> Result<RootBoundServingSnapshot, Vec<Diagnostic>> {
    let backend = store_for_serving_snapshot(config_dir.as_ref())?;
    read_root_bound_snapshot_with_store(&backend).await
}

/// Read a root-bound applied snapshot directly from its storage URI.
pub async fn read_root_bound_serving_snapshot_from_storage(
    storage_root: &str,
) -> Result<RootBoundServingSnapshot, Vec<Diagnostic>> {
    let backend =
        ClusterStore::for_storage_root(storage_root).map_err(|diagnostic| vec![diagnostic])?;
    read_root_bound_snapshot_with_store(&backend).await
}

async fn read_root_bound_snapshot_with_store(
    backend: &ClusterStore,
) -> Result<RootBoundServingSnapshot, Vec<Diagnostic>> {
    let snapshot = read_snapshot_with_store(backend).await?;
    let canonical_root = backend
        .canonical_root()
        .map_err(|diagnostic| vec![diagnostic])?;
    Ok(RootBoundServingSnapshot {
        snapshot,
        canonical_root,
    })
}

/// Cluster root for a graph **storage URI** of the cluster layout
/// (`<root>/graphs/<id>.<incarnation>.omni`), if `<root>` is actually a cluster (holds
/// `__cluster/state.json`); otherwise `None`. Used by the CLI to refuse
/// `init` into a cluster-managed location — graphs there are created by
/// `cluster apply`, not `init`.
///
/// Local aliases are resolved before testing the layout. Non-cluster-shaped
/// remote URIs never probe storage. Works for `file://`, `s3://`, and `az://`.
pub async fn cluster_root_for_graph_uri(graph_uri: &str) -> Result<Option<String>, Diagnostic> {
    Ok(cluster_graph_impl(graph_uri, None)
        .await?
        .map(|location| location.root))
}

/// Probe cluster ownership without re-resolving provider endpoints from the environment.
pub async fn cluster_root_for_graph_binding(
    binding: &omnigraph_storage::CapturedStorageBinding,
) -> Result<Option<String>, Diagnostic> {
    Ok(cluster_graph_for_graph_binding(binding)
        .await?
        .map(|location| location.root))
}

/// A graph storage URI that lies in an actual cluster: the cluster's root and
/// the graph id its layout names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterGraphLocation {
    /// The cluster root, as [`cluster_root_for_graph_binding`] reports it.
    pub root: String,
    /// The logical graph ID in the physical root's leaf. The applied
    /// revision records the name of the root currently assigned to that ID.
    pub graph_id: String,
}

/// [`cluster_root_for_graph_binding`] with the graph id the layout names,
/// taken from the same spelling, lexical before canonical, whose root holds
/// the state ledger.
pub async fn cluster_graph_for_graph_binding(
    binding: &omnigraph_storage::CapturedStorageBinding,
) -> Result<Option<ClusterGraphLocation>, Diagnostic> {
    cluster_graph_impl(binding.requested_uri(), Some(binding)).await
}

async fn cluster_graph_impl(
    graph_uri: &str,
    binding: Option<&omnigraph_storage::CapturedStorageBinding>,
) -> Result<Option<ClusterGraphLocation>, Diagnostic> {
    // A captured destination is already canonical: resolving its original
    // alias again could probe a different graph than execution will open.
    // Check the lexical layout first: a symlink at a retired cluster root
    // must not redirect a caller to another incarnation or a standalone graph.
    let canonical = match binding {
        Some(binding) => binding.uri().to_owned(),
        None => crate::admission::canonical_graph_uri(graph_uri)?,
    };
    let lexical = omnigraph_storage::normalize_root_uri(graph_uri).map_err(|error| {
        Diagnostic::error("cluster_graph_uri_error", "graph", error.to_string())
    })?;
    let mut roots = BTreeSet::new();
    for uri in [&lexical, &canonical] {
        let Some((root, leaf)) = cluster_graph_of_layout(uri) else {
            continue;
        };
        if !roots.insert(root.clone()) {
            continue;
        }
        let store = match binding {
            Some(binding) => {
                let root_binding = binding.for_uri(&root).map_err(|error| {
                    Diagnostic::error("storage_root_invalid", "storage", error.to_string())
                })?;
                ClusterStore::for_storage_binding(&root_binding)?
            }
            None => ClusterStore::for_storage_root(&root)?,
        };
        let has_state = store.has_state().await.map_err(|error| {
            Diagnostic::error(
                "cluster_state_probe_error",
                omnigraph_storage::redacted_storage_uri(&root),
                format!("could not inspect cluster state: {error}"),
            )
        })?;
        if has_state {
            let mismatch = || {
                Diagnostic::error(
                    "cluster_graph_root_mismatch",
                    omnigraph_storage::redacted_storage_uri(graph_uri),
                    "this path is inside cluster storage. Select the cluster target and graph ID, \
                     or declare the graph in cluster.yaml and run `cluster apply`",
                )
            };
            let Some(graph_id) = crate::graph_id::managed_graph_id(&leaf) else {
                // No root this release records has this name. An earlier
                // ledger names its graphs `<id>.omni`: when this release does
                // not operate the ledger, the ledger's version refusal says
                // which build does, as it does for the cluster target. A
                // ledger that cannot be read keeps the path refusal.
                match store.read_state(&mut store.observations()).await {
                    Ok(snapshot) => {
                        if let Some(state) = snapshot.state {
                            crate::admission::require_current_version(&state)?;
                        }
                    }
                    Err(error) if crate::admission::refused_for_version(&error) => {
                        return Err(error);
                    }
                    Err(_) => {}
                }
                return Err(mismatch());
            };
            let expected =
                omnigraph_storage::join_uri(&store.canonical_root()?, &format!("graphs/{leaf}"));
            if canonical != expected {
                return Err(mismatch());
            }
            return Ok(Some(ClusterGraphLocation {
                root: store.display_root().to_string(),
                graph_id: graph_id.to_string(),
            }));
        }
    }
    Ok(None)
}

/// Resolve a graph's **storage URI** (`<root>/graphs/<id>.<incarnation>.omni`) from a cluster's
/// applied state ledger — the lightweight path for storage-plane maintenance
/// (`optimize`/`cleanup`).
///
/// Unlike [`read_serving_snapshot`], this deliberately does NOT validate catalog
/// payloads or recovery readiness: maintenance only needs the recorded graph
/// root, and must not be blocked by an unrelated corrupt policy/query blob or a
/// pending recovery sweep — a degraded cluster is exactly when an operator
/// reaches for maintenance. It reads the state ledger, confirms the graph is in the
/// applied revision, and returns its recorded storage root.
///
/// `cluster` is a config directory or a storage-root URI (`s3://…` or
/// `az://…`, config-free), mirroring the server's `--cluster` dispatch.
pub async fn resolve_graph_storage_uri(
    cluster: &str,
    graph_id: &str,
) -> Result<String, Diagnostic> {
    let backend = open_cluster_backend(cluster)?;
    resolve_graph_storage_uri_with_store(&backend, graph_id).await
}

/// Resolve a graph from the selected root's applied state with fixed provider authority.
pub async fn resolve_graph_storage_uri_with_binding(
    binding: &omnigraph_storage::CapturedStorageBinding,
    graph_id: &str,
) -> Result<String, Diagnostic> {
    let backend = ClusterStore::for_storage_binding(binding)?;
    resolve_graph_storage_uri_with_store(&backend, graph_id).await
}

async fn resolve_graph_storage_uri_with_store(
    backend: &ClusterStore,
    graph_id: &str,
) -> Result<String, Diagnostic> {
    let cluster = backend.display_root();
    let mut observations = backend.observations();
    let snapshot = backend.read_state(&mut observations).await?;
    let state = snapshot
        .state
        .ok_or_else(|| missing_state_diagnostic(cluster))?;
    crate::admission::require_current_version(&state)?;
    let address = format!("graph.{graph_id}");
    if !state.applied_revision.resources.contains_key(&address) {
        let applied = applied_graph_ids(&state);
        return Err(Diagnostic::error(
            "graph_not_applied",
            address,
            format!(
                "graph `{graph_id}` is not applied in cluster `{cluster}` (applied graphs: [{}]); \
                 declare it in cluster.yaml and run `cluster apply`, or check the id",
                applied.join(", ")
            ),
        ));
    }
    backend.applied_graph_root(&state, graph_id)
}

/// List the graph ids applied in a cluster's served state (sorted). Reads the
/// ledger only — no catalog validation — like `resolve_graph_storage_uri`, so
/// it works on a degraded cluster. Used to enumerate candidates when no
/// `--graph` is selected (RFC-011 Decision 7).
pub async fn cluster_graph_ids(cluster: &str) -> Result<Vec<String>, Diagnostic> {
    let backend = open_cluster_backend(cluster)?;
    cluster_graph_ids_with_store(&backend).await
}

/// Enumerate the applied root using fixed provider authority.
pub async fn cluster_graph_ids_with_binding(
    binding: &omnigraph_storage::CapturedStorageBinding,
) -> Result<Vec<String>, Diagnostic> {
    let backend = ClusterStore::for_storage_binding(binding)?;
    cluster_graph_ids_with_store(&backend).await
}

async fn cluster_graph_ids_with_store(backend: &ClusterStore) -> Result<Vec<String>, Diagnostic> {
    let cluster = backend.display_root();
    let mut observations = backend.observations();
    let snapshot = backend.read_state(&mut observations).await?;
    let state = snapshot
        .state
        .ok_or_else(|| missing_state_diagnostic(cluster))?;
    crate::admission::require_current_version(&state)?;
    Ok(applied_graph_ids(&state))
}

fn open_cluster_backend(cluster: &str) -> Result<ClusterStore, Diagnostic> {
    if cluster.contains("://") {
        ClusterStore::for_storage_root(cluster)
    } else {
        ClusterStore::for_config_dir(Path::new(cluster))
    }
}

fn missing_state_diagnostic(cluster: &str) -> Diagnostic {
    Diagnostic::error(
        "cluster_state_missing",
        CLUSTER_STATE_FILE,
        format!("cluster `{cluster}` has no applied state; run `cluster apply` first"),
    )
}

fn applied_graph_ids(state: &crate::types::ClusterState) -> Vec<String> {
    let mut ids: Vec<String> = state
        .applied_revision
        .resources
        .keys()
        .filter_map(|a| a.strip_prefix("graph."))
        .map(str::to_string)
        .collect();
    ids.sort();
    ids
}

/// Identify a possible cluster graph before probing for the ledger. Every
/// direct `.omni` child is checked so a malformed or obsolete physical name
/// inside a real cluster cannot be opened as a standalone graph.
fn cluster_graph_of_layout(graph_uri: &str) -> Option<(String, String)> {
    let (root, leaf) = graph_uri.trim_end_matches('/').rsplit_once("/graphs/")?;
    if leaf.contains('/') || leaf.strip_suffix(".omni")?.is_empty() {
        return None;
    }
    let root = if root.is_empty() { "/" } else { root };
    Some((root.to_string(), leaf.to_string()))
}

pub(crate) async fn read_snapshot_with_store(
    backend: &ClusterStore,
) -> Result<ServingSnapshot, Vec<Diagnostic>> {
    read_snapshot_impl(backend, false, None, None, None).await
}

/// Decode and validate legacy applied facts only for stopped-writer conversion.
/// This is never authority to serve a v1 ledger or execute a v1 operation.
pub(crate) async fn read_snapshot_for_ledger_upgrade(
    backend: &ClusterStore,
) -> Result<ServingSnapshot, Vec<Diagnostic>> {
    read_snapshot_impl(backend, true, None, None, None).await
}

/// Use the ordinary serving projector with already validated frozen candidate
/// resources. No candidate state or payload is written to storage.
pub(crate) async fn preview_snapshot_with_store(
    backend: &ClusterStore,
    candidate: &crate::CapturedDeployment,
    affected: &[String],
    state: ClusterState,
    state_cas: String,
) -> Result<ServingSnapshot, Vec<Diagnostic>> {
    read_snapshot_impl(
        backend,
        false,
        Some(candidate),
        Some(affected),
        Some((state, state_cas)),
    )
    .await
}

async fn serving_payload(
    backend: &ClusterStore,
    candidate: Option<&crate::CapturedDeployment>,
    kind: &ResourceKind,
    digest: &str,
    address: &str,
) -> Result<String, Diagnostic> {
    if let Some(candidate) = candidate {
        return candidate.sources.get(digest).cloned().ok_or_else(|| {
            Diagnostic::error(
                "deployment_input_invalid",
                address,
                "validated candidate payload is missing",
            )
        });
    }
    backend.read_verified_payload(kind, digest, address).await
}

async fn read_snapshot_impl(
    backend: &ClusterStore,
    legacy_conversion: bool,
    candidate: Option<&crate::CapturedDeployment>,
    affected: Option<&[String]>,
    captured: Option<(ClusterState, String)>,
) -> Result<ServingSnapshot, Vec<Diagnostic>> {
    let selected = |graph: &str| affected.is_none_or(|graphs| graphs.iter().any(|id| id == graph));
    let mut diagnostics: Vec<Diagnostic> = Vec::new();
    let mut startup_diagnostics: Vec<Diagnostic> = Vec::new();
    let mut quarantined_graphs: BTreeSet<String> = BTreeSet::new();

    // Do not sweep at serve time. Valid graph-attributed sidecars quarantine
    // that graph; malformed/unattributable sidecars remain cluster-fatal
    // because serving cannot prove their blast radius.
    let sidecar_diag_start = diagnostics.len();
    let sidecars = backend.list_recovery_sidecars(&mut diagnostics).await;
    // Every diagnostic `list_recovery_sidecars` appends is a genuine
    // read/parse/version failure (emitted as a warning by `store::list_json_dir`)
    // whose blast radius serving cannot prove — promote each to a cluster-fatal
    // error. This depends on that listing only ever emitting failure diagnostics;
    // if it grows a benign/informational one, promote by code instead.
    for diagnostic in diagnostics.iter_mut().skip(sidecar_diag_start) {
        diagnostic.severity = DiagnosticSeverity::Error;
    }
    for (path, sidecar) in sidecars {
        if sidecar.graph_id.trim().is_empty() {
            diagnostics.push(Diagnostic::error(
                "cluster_recovery_unattributed",
                path,
                "legacy recovery evidence has no graph id; resolve it with the build that wrote it before ledger conversion",
            ));
            continue;
        }
        quarantined_graphs.insert(sidecar.graph_id.clone());
        startup_diagnostics.push(Diagnostic::warning(
            "cluster_recovery_pending",
            graph_address(&sidecar.graph_id),
            format!(
                "graph `{}` is quarantined because legacy interrupted operation `{}` awaits recovery; resolve it with the build that wrote the evidence",
                sidecar.graph_id, sidecar.operation_id
            ),
        ));
    }
    if has_errors(&diagnostics) {
        return Err(diagnostics);
    }

    let mut observations = backend.observations();
    let state = if let Some((state, cas)) = captured {
        observations.state_cas = Some(cas);
        Some(state)
    } else {
        match backend.read_state(&mut observations).await {
            Ok(snapshot) => match snapshot.state {
                Some(state) => Some(state),
                None => {
                    diagnostics.push(Diagnostic::error(
                        "cluster_state_missing",
                        CLUSTER_STATE_FILE,
                        "no cluster state ledger; run `cluster apply` first",
                    ));
                    None
                }
            },
            Err(diagnostic) => {
                diagnostics.push(diagnostic);
                None
            }
        }
    };
    let Some(mut state) = state else {
        diagnostics.extend(startup_diagnostics);
        return Err(diagnostics);
    };
    if !legacy_conversion {
        crate::admission::require_current_version(&state).map_err(|error| vec![error])?;
    }
    if let Some(candidate) = candidate {
        // Read-only preflight projects the candidate through the same checks;
        // revision/CAS still identify the captured achieved base, not approval.
        // A preview verifies serving settings before the deployment is
        // accepted. A new graph has no recorded root yet. This prospective
        // name is used only by the projection and is never opened.
        for graph in candidate.graph_ids().into_iter().filter(|id| selected(id)) {
            if let std::collections::btree_map::Entry::Vacant(slot) =
                state.applied_revision.graph_roots.entry(graph.clone())
            {
                slot.insert(
                    ClusterStore::new_managed_graph_root_name(&graph)
                        .map_err(|error| vec![error])?,
                );
            }
        }
        state.applied_revision.resources = candidate.resources.clone();
        state.applied_revision.config_digest = Some(candidate.config_digest.clone());
    }
    let boot_config_digest = state.applied_revision.config_digest.clone();
    let boot_state_revision = state.state_revision;
    let boot_state_cas = observations.state_cas.clone();
    let boot_applied_graphs: Vec<_> = applied_graph_ids(&state)
        .into_iter()
        .filter(|id| selected(id))
        .collect();
    let recovery_pending = boot_applied_graphs
        .iter()
        .any(|graph_id| quarantined_graphs.contains(graph_id));
    for (graph_id, conflict) in
        overlapping_served_external_blob_policies(&state, backend.display_root())
    {
        if !selected(&graph_id) {
            continue;
        }
        quarantined_graphs.insert(graph_id.clone());
        let remedy = match conflict {
            omnigraph::StorageRootConflict::UncomparableRoot { .. } => {
                "serving cannot prove the base lies outside the cluster storage root; remove the graph's server-safe bases with `cluster apply`, or serve from a storage root without empty, dot or percent-encoded path components, and restart"
            }
            _ => {
                "move the base to a prefix outside the cluster storage root, run `cluster apply`, and restart"
            }
        };
        startup_diagnostics.push(Diagnostic::warning(
            storage_root_conflict_code(&conflict),
            graph_address(&graph_id),
            format!(
                "graph `{graph_id}` is quarantined because its applied external Blob policy is unsafe to serve: {conflict}; {remedy}"
            ),
        ));
    }

    let required_embedding_providers: BTreeSet<String> = state
        .applied_revision
        .resources
        .iter()
        .filter_map(|(address, entry)| match resource_kind(address) {
            ResourceKind::Graph(graph_id)
                if selected(&graph_id) && !quarantined_graphs.contains(&graph_id) =>
            {
                entry.embedding_provider.clone()
            }
            _ => None,
        })
        .collect();
    let mut embedding_profiles: BTreeMap<String, EmbeddingProviderConfig> = BTreeMap::new();
    for (address, entry) in &state.applied_revision.resources {
        if !matches!(resource_kind(address), ResourceKind::EmbeddingProvider(_)) {
            continue;
        }
        if !required_embedding_providers.contains(address) {
            continue;
        }
        let Some(profile) = entry.embedding_profile.clone() else {
            diagnostics.push(Diagnostic::error(
                "embedding_provider_profile_missing",
                address.clone(),
                "no applied embedding provider profile recorded; re-run `cluster apply` to backfill",
            ));
            continue;
        };
        let actual_digest = embedding_provider_digest(&profile);
        if actual_digest != entry.digest {
            diagnostics.push(Diagnostic::error(
                "embedding_provider_digest_mismatch",
                address.clone(),
                format!(
                    "applied embedding provider profile does not match its recorded digest (actual sha256:{actual_digest}); restore the verified provider metadata from a trusted ledger before serving"
                ),
            ));
            continue;
        }
        embedding_profiles.insert(address.to_owned(), profile);
    }

    // The one binding rule (`PolicyBindings`): a ledger that breaks it is
    // refused whole, so the snapshot carries at most one bundle per scope and
    // every binding it carries names a scope.
    if let Err(diagnostic) = PolicyBindings::of(&state.applied_revision.resources) {
        diagnostics.push(diagnostic);
    }
    let projected_root = |graph: &str| -> Result<PathBuf, Diagnostic> {
        if legacy_conversion {
            return backend.legacy_graph_root(graph).map(PathBuf::from);
        }
        backend.applied_graph_root(&state, graph).map(PathBuf::from)
    };
    let mut graphs = Vec::new();
    let mut queries = Vec::new();
    let mut policies = Vec::new();
    let mut saw_applied_graph = false;
    for (address, entry) in &state.applied_revision.resources {
        match resource_kind(address) {
            ResourceKind::Graph(graph_id) => {
                if !selected(&graph_id) {
                    continue;
                }
                saw_applied_graph = true;
                if quarantined_graphs.contains(&graph_id) {
                    continue;
                }
                let embedding = match entry.embedding_provider.as_deref() {
                    Some(provider_address) => match resource_kind(provider_address) {
                        ResourceKind::EmbeddingProvider(_) => {
                            match embedding_profiles.get(provider_address) {
                                Some(profile) => Some(profile.clone()),
                                None => {
                                    diagnostics.push(Diagnostic::error(
                                        "embedding_provider_missing",
                                        address.clone(),
                                        format!(
                                            "graph references `{provider_address}`, but no applied embedding provider profile is available; re-run `cluster apply`"
                                        ),
                                    ));
                                    None
                                }
                            }
                        }
                        _ => {
                            diagnostics.push(Diagnostic::error(
                                "wrong_kind_reference",
                                address.clone(),
                                format!(
                                    "graph embedding_provider expects `provider.embedding.<name>`, got `{provider_address}`"
                                ),
                            ));
                            None
                        }
                    },
                    None => None,
                };
                let external_blob_policy = entry.external_blob_policy.clone().unwrap_or_default();
                let expected_digest =
                    expected_state_graph_resource_digest(&state, &graph_id, entry);
                if expected_digest != entry.digest {
                    diagnostics.push(Diagnostic::error(
                        "external_blob_policy_digest_mismatch",
                        address.clone(),
                        "the applied graph resource metadata is not bound by its composite digest; restore the cluster state ledger from a trusted copy before retrying",
                    ));
                    continue;
                }
                let graph_root = match projected_root(&graph_id) {
                    Ok(root) => root,
                    Err(error) => {
                        diagnostics.push(error);
                        continue;
                    }
                };
                graphs.push(ServingGraph {
                    root: graph_root,
                    graph_id,
                    embedding,
                    external_blob_policy,
                });
            }
            ResourceKind::Schema(_) => {}
            kind @ ResourceKind::Query { .. } => {
                let ResourceKind::Query { graph, name } = &kind else {
                    unreachable!()
                };
                if !selected(graph) || quarantined_graphs.contains(graph) {
                    continue;
                }
                match serving_payload(backend, candidate, &kind, &entry.digest, address).await {
                    Ok(source) => queries.push(ServingQuery {
                        graph_id: graph.clone(),
                        name: name.clone(),
                        source,
                    }),
                    Err(diagnostic) => diagnostics.push(diagnostic),
                }
            }
            kind @ ResourceKind::Policy(_) => {
                let ResourceKind::Policy(name) = &kind else {
                    unreachable!()
                };
                // Refused above when absent: the snapshot then fails.
                let Some(applies_to) = entry.applies_to.clone() else {
                    continue;
                };
                let applies_to: Vec<String> = applies_to
                    .into_iter()
                    .filter(|binding| match Scope::parse(binding) {
                        Some(Scope::Graph(graph)) => {
                            graph == omnigraph_compiler::CATALOGUE_SCOPE
                                || (selected(graph) && !quarantined_graphs.contains(graph))
                        }
                        _ => true,
                    })
                    .collect();
                if applies_to.is_empty() {
                    continue;
                }
                match serving_payload(backend, candidate, &kind, &entry.digest, address).await {
                    Ok(source) => policies.push(ServingPolicy {
                        name: name.clone(),
                        source,
                        applies_to,
                    }),
                    Err(diagnostic) => diagnostics.push(diagnostic),
                }
            }
            ResourceKind::EmbeddingProvider(_) => {}
            ResourceKind::Unknown => {}
        }
    }

    if graphs.is_empty() && affected.is_none() {
        if saw_applied_graph {
            diagnostics.push(Diagnostic::error(
                "cluster_no_healthy_graphs",
                if recovery_pending {
                    CLUSTER_RECOVERIES_DIR
                } else {
                    CLUSTER_STATE_FILE
                },
                "all applied graphs are quarantined by startup safety checks; resolve the graph-specific diagnostics, then retry",
            ));
        } else if boot_state_revision == 0
            || boot_state_cas.is_none()
            || !boot_config_digest.as_deref().is_some_and(|digest| {
                digest.len() == 64
                    && digest
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
        {
            diagnostics.push(Diagnostic::error(
                "cluster_empty",
                CLUSTER_STATE_FILE,
                "an empty cluster requires an applied configuration digest, a positive state revision and an observed ledger CAS; run `cluster apply` before serving",
            ));
        } else if let Err(diagnostic) = backend.canonical_root() {
            // Empty serving still needs an actual storage root. Unlike a
            // nonempty revision, it will not open a graph to check one later.
            diagnostics.push(diagnostic);
        }
    }
    if has_errors(&diagnostics) {
        diagnostics.extend(startup_diagnostics);
        return Err(diagnostics);
    }
    Ok(ServingSnapshot {
        graphs,
        queries,
        policies,
        diagnostics: startup_diagnostics,
        config_digest: boot_config_digest,
        state_revision: boot_state_revision,
        state_cas: boot_state_cas,
        quarantined_graphs: quarantined_graphs
            .into_iter()
            .filter(|graph_id| boot_applied_graphs.contains(graph_id))
            .map(|graph_id| {
                Ok(ServingBlockedGraph {
                    root: projected_root(&graph_id)?,
                    graph_id,
                })
            })
            .collect::<Result<_, Diagnostic>>()
            .map_err(|error| vec![error])?,
        applied_graphs: boot_applied_graphs,
    })
}

/// Applied graphs whose server-safe external Blob bases overlap, or cannot be
/// compared with, the cluster storage root, with the conflict. The ledger is
/// checked as read, not trusted to have passed `cluster validate`. A policy
/// that does not project or validate is left to the server's install to
/// refuse, and an entry whose composite digest does not bind its policy to the
/// boot-fatal `external_blob_policy_digest_mismatch` check.
pub(crate) fn overlapping_served_external_blob_policies(
    state: &ClusterState,
    storage_root: &str,
) -> Vec<(String, omnigraph::StorageRootConflict)> {
    state
        .applied_revision
        .resources
        .iter()
        .filter_map(|(address, entry)| {
            let ResourceKind::Graph(graph_id) = resource_kind(address) else {
                return None;
            };
            if expected_state_graph_resource_digest(state, &graph_id, entry) != entry.digest {
                return None;
            }
            let policy = entry
                .external_blob_policy
                .clone()
                .unwrap_or_default()
                .server_safe_only()
                .ok()?;
            match policy.ensure_disjoint_from_storage_root(storage_root) {
                Ok(()) | Err(omnigraph::StorageRootConflict::InvalidPolicy(_)) => None,
                Err(conflict) => Some((graph_id, conflict)),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn graph_layout_gating_does_no_io_for_non_cluster_shapes() {
        // Only `<root>/graphs/<leaf>.omni` matches; everything else is None.
        let pair = |root: &str, id: &str| Some((root.to_string(), id.to_string()));
        assert_eq!(
            cluster_graph_of_layout("/graphs/kb.01K00000000000000000000025.omni"),
            pair("/", "kb.01K00000000000000000000025.omni")
        );
        assert_eq!(
            cluster_graph_of_layout("/data/cluster/graphs/kb.omni"),
            pair("/data/cluster", "kb.omni")
        );
        assert_eq!(
            cluster_graph_of_layout("s3://bucket/prefix/graphs/kb.omni"),
            pair("s3://bucket/prefix", "kb.omni")
        );
        assert_eq!(
            cluster_graph_of_layout("az://container/prefix/graphs/kb.omni"),
            pair("az://container/prefix", "kb.omni")
        );
        assert_eq!(cluster_graph_of_layout("./kb.omni"), None);
        assert_eq!(cluster_graph_of_layout("s3://bucket/kb.omni"), None);
        assert_eq!(cluster_graph_of_layout("az://container/kb.omni"), None);
        // nested id under graphs/ is not the cluster layout
        assert_eq!(cluster_graph_of_layout("/c/graphs/a/b.omni"), None);
        // not a .omni graph
        assert_eq!(cluster_graph_of_layout("/c/graphs/kb"), None);
    }

    #[tokio::test]
    async fn config_free_serving_rejects_unknown_storage_schemes() {
        let diagnostics = read_serving_snapshot_from_storage(
            "https://account.blob.core.windows.net/container/cluster",
        )
        .await
        .expect_err("an Azure HTTPS alias must not fall through to local storage");
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.code == "storage_root_invalid"),
            "{diagnostics:?}"
        );
    }

    #[tokio::test]
    async fn cluster_root_detected_only_when_state_ledger_present() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        #[cfg(unix)]
        for filesystem_root in ["/", "file:///"] {
            std::fs::write(
                root.join(crate::CLUSTER_CONFIG_FILE),
                format!("version: 1\nstorage: '{filesystem_root}'\n"),
            )
            .unwrap();
            let store = store_for_serving_snapshot(root).unwrap();
            assert_eq!(store.display_root(), "/");
            assert_eq!(store.canonical_root().unwrap(), "file:///");
            assert_eq!(store.observations().state_path, "/__cluster/state.json");
        }
        std::fs::create_dir_all(root.join("graphs")).unwrap();
        let graph_uri = format!(
            "{}/graphs/kb.01K00000000000000000000025.omni",
            root.to_string_lossy()
        );

        // No __cluster/state.json yet → not a cluster.
        assert_eq!(cluster_root_for_graph_uri(&graph_uri).await.unwrap(), None);

        // Lay down the state ledger → now it's a cluster-managed location.
        std::fs::create_dir_all(root.join("__cluster")).unwrap();
        std::fs::write(root.join(CLUSTER_STATE_FILE), "{}").unwrap();
        let detected = cluster_root_for_graph_uri(&graph_uri).await.unwrap();
        assert!(detected.is_some(), "expected cluster root to be detected");

        // A non-cluster-shaped target never probes and is always None.
        assert_eq!(
            cluster_root_for_graph_uri(&format!("{}/plain.omni", root.to_string_lossy()))
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn cluster_root_probe_rejects_unsupported_shaped_uri() {
        let error = cluster_root_for_graph_uri(
            "https://account.blob.core.windows.net/container/graphs/kb.omni",
        )
        .await
        .expect_err("an unsupported storage scheme must not mean not-a-cluster");
        assert_eq!(error.code, "storage_root_invalid");
    }

    // ENOTDIR is a Unix answer; Windows answers NotFound for a file in place of a directory.
    #[cfg(unix)]
    #[tokio::test]
    async fn cluster_root_probe_keeps_local_enotdir_loud() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("__cluster"), "not a directory").unwrap();
        let graph_uri = format!("{}/graphs/kb.omni", temp.path().to_string_lossy());

        let error = cluster_root_for_graph_uri(&graph_uri)
            .await
            .expect_err("an inconclusive state-ledger probe must not mean not-a-cluster");
        assert_eq!(error.code, "cluster_state_probe_error");
    }
}
