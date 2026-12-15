//! The cluster's storage layer: every stored byte (state ledger, lock,
//! recovery sidecars, approval artifacts, catalog payloads) goes through the
//! shared `StorageAdapter`, so `file://`, `s3://`, and `az://` are one code path
//! (RFC-006). Declared configuration — `cluster.yaml` and the schema/query/
//! policy sources it references — deliberately does NOT live here: config is
//! read from the operator's working tree (Terraform's config-local /
//! state-remote split).
//!
//! Raw `fs::*` for cluster state outside this module and the exact lock-release
//! guard in `state_lock` is a deny-list entry.

use std::path::Path;
use std::sync::Arc;

use omnigraph_storage::{
    LocalRoot, StorageAdapter, StorageError, StorageHandle, StorageKind, join_uri,
    normalize_root_uri, redacted_storage_uri, storage_handle_for_uri, storage_kind_for_uri,
};

use crate::deployment::{DeploymentBundle, MAX_BUNDLE_BYTES, MAX_LEDGER_BYTES, validate_state};
use crate::state_lock::{
    LOCK_RECORD_MAX_BYTES, StateLockAcquire, StateLockError, StateLockGuard, acquire_state_lock,
    release_settled_lock,
};
use crate::{
    AdmissionLock, CLUSTER_LOCK_FILE, CLUSTER_RECOVERIES_DIR, CLUSTER_RESOURCES_DIR,
    CLUSTER_STATE_FILE, ClusterState, Diagnostic, RecoverySidecar, ResourceKind, StateLockFile,
    StateObservations, sha256_hex,
};

#[derive(Debug, Clone)]
pub(crate) struct ClusterStore {
    adapter: Arc<dyn StorageAdapter>,
    /// The same root outside any owner's storage scope, with the backend's
    /// own retries. The lock's lease writes through it: a heartbeat is a
    /// fresh key whose late landing only keeps a successor waiting, so its
    /// requests neither need the scope's accounting nor stop when the scope
    /// closes for a release.
    lease_adapter: Arc<dyn StorageAdapter>,
    /// Concrete backend evidence used by lock/authority factories. Unlike the
    /// public adapter trait, callers cannot implement this handle.
    storage: StorageHandle,
    binding: Option<omnigraph_storage::CapturedStorageBinding>,
    /// The canonical root of the base cluster this root is read through (the
    /// graph shallow clone RFC); none for an ordinary root.
    base: Option<String>,
    /// Normalized storage-root URI, no trailing slash: `file:///abs/dir`
    /// (the default config-dir layout), `s3://bucket/prefix`, or
    /// `az://container/prefix`.
    root: String,
    /// What observations/diagnostics display for stored locations: the plain
    /// local path for `file://` roots (byte-compatible with the pre-store
    /// outputs), the URI otherwise.
    display_root: String,
}

#[derive(Debug)]
pub(crate) struct StateSnapshot {
    pub(crate) state: Option<ClusterState>,
    /// Content identity (`sha256:<hex>`) — the public CAS vocabulary.
    pub(crate) state_cas: Option<String>,
    /// Backend token of the exact bytes decoded above. A stamp uses this
    /// token so an intervening write cannot fit between validation and CAS.
    pub(crate) version_token: Option<String>,
}

/// Canonical address equality never initializes an ambient provider client.
/// A local root is its [`LocalRoot::to_file_uri`], the one spelling every
/// reader parses back (`file:///abs/dir`, on Windows `file:///C:/abs/dir`).
pub(crate) fn canonical_storage_root(root: &str) -> Result<String, Diagnostic> {
    let invalid = |error: StorageError| {
        Diagnostic::error("storage_root_invalid", "storage", error.to_string())
    };
    let normalized = normalize_root_uri(root).map_err(invalid)?;
    match storage_kind_for_uri(&normalized).map_err(invalid)? {
        StorageKind::Local => {
            let local = LocalRoot::parse(&normalized).map_err(invalid)?;
            // A cluster's root is a directory that exists; `LocalRoot` alone
            // also names one not yet created.
            std::fs::metadata(local.as_path()).map_err(|error| {
                Diagnostic::error("storage_root_invalid", "storage", error.to_string())
            })?;
            Ok(local.to_file_uri())
        }
        _ => Ok(normalized),
    }
}

/// The location a canonical cluster root names, in the spelling graph
/// locations use: a local root's storage string, an object-store URL as is.
pub(crate) fn root_location(canonical_root: &str) -> String {
    match storage_kind_for_uri(canonical_root) {
        Ok(StorageKind::Local) => LocalRoot::parse_as_written(canonical_root)
            .map(|root| root.as_storage_str().to_owned())
            .unwrap_or_else(|_| canonical_root.to_owned()),
        _ => canonical_root.to_owned(),
    }
}

fn bootstrap_lock_error(error: StateLockError) -> Diagnostic {
    Diagnostic::error("bootstrap_lock_error", CLUSTER_LOCK_FILE, error.to_string())
}

/// Only explicit stopped-ledger conversion may remove obsolete runtime fields.
/// The remaining ledger is decoded by the ordinary strict types and validator.
fn decode_ledger(text: &str, upgrade: bool) -> Result<(ClusterState, bool), Diagnostic> {
    let invalid =
        |message: String| Diagnostic::error("invalid_state_json", CLUSTER_STATE_FILE, message);
    let strict_error = match serde_json::from_str::<ClusterState>(text) {
        Ok(state) => return Ok((state, false)),
        Err(error) => error,
    };
    if !upgrade {
        // Reuse the bounded converter only to recognize a qualified prior
        // receipt shape. Ordinary reads never consume the converted state.
        if matches!(decode_ledger(text, true), Ok((_, true))) {
            return Err(Diagnostic::error(
                "ledger_upgrade_required",
                CLUSTER_STATE_FILE,
                "completed receipts contain obsolete runtime fields; for read-only inspection, stop serving, writers and maintenance, settle prior I/O, and run `omnigraph cluster upgrade-ledger --target <cluster-root> --writers-stopped`; serving and writing this root require its compatible build",
            ));
        }
        return Err(invalid(strict_error.to_string()));
    }
    let mut value =
        omnigraph::loader::parse_unique_json(text).map_err(|error| invalid(error.to_string()))?;
    if value.get("version").and_then(serde_json::Value::as_u64) != Some(2) {
        return Err(invalid(strict_error.to_string()));
    }
    if value
        .get("outstanding")
        .is_some_and(|pending| !pending.is_null())
    {
        return Err(Diagnostic::error(
            "ledger_upgrade_pending",
            CLUSTER_STATE_FILE,
            "complete the outstanding deployment with its originating build before ledger conversion",
        ));
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct PriorActivation {
        process_incarnation: String,
        result_revision: u64,
        config_digest: String,
    }
    let mut converted = false;
    let results = value
        .get_mut("deployment_results")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| invalid("missing deployment results".into()))?;
    let results_bytes = serde_json::to_vec(&results).map_err(|error| invalid(error.to_string()))?;
    if results_bytes.len() > crate::deployment::MAX_RESULTS_BYTES {
        return Err(invalid("obsolete results exceed the receipt bound".into()));
    }
    for result in results {
        if serde_json::to_vec(&result)
            .map_err(|error| invalid(error.to_string()))?
            .len()
            > crate::deployment::MAX_RESULT_BYTES
        {
            return Err(invalid("obsolete result exceeds the receipt bound".into()));
        }
        let fields = result
            .as_object_mut()
            .ok_or_else(|| invalid("invalid deployment result".into()))?;
        let restart = fields.remove("restart_required");
        let activation = fields.remove("activation");
        if restart.is_none() && activation.is_none() {
            continue;
        }
        let restart = restart
            .and_then(|value| value.as_bool())
            .ok_or_else(|| invalid("obsolete receipt requires boolean restart_required".into()))?;
        let activation = activation
            .filter(|value| !value.is_null())
            .map(serde_json::from_value::<PriorActivation>)
            .transpose()
            .map_err(|error| invalid(error.to_string()))?;
        let receipt: crate::DeploymentResult =
            serde_json::from_value(result.clone()).map_err(|error| invalid(error.to_string()))?;
        if let Some(active) = activation {
            if !active
                .process_incarnation
                .parse::<ulid::Ulid>()
                .is_ok_and(|id| id.to_string() == active.process_incarnation)
                || active.result_revision != receipt.result_revision
                || receipt.config_digest.as_deref() != Some(active.config_digest.as_str())
                || !receipt.converged
                || restart
            {
                return Err(invalid("inconsistent obsolete activation witness".into()));
            }
        } else if !restart {
            return Err(invalid(
                "obsolete receipt claims activation without a witness".into(),
            ));
        }
        converted = true;
    }
    let state = serde_json::from_value(value).map_err(|error| invalid(error.to_string()))?;
    validate_state(&state)?;
    Ok((state, converted))
}

/// The object read-through storage writes into a clone root at its first
/// build (the graph shallow clone RFC); a root that holds it is a clone root.
const CLONE_ROOT_MARKER: &str = "__clone/created";

impl ClusterStore {
    /// Rebind qualified backends before admission/effects; descendants share
    /// this scope. Azure retains its existing external-admission boundary.
    pub(crate) fn with_io_scope(
        mut self,
        scope: omnigraph_storage::StorageIoScope,
    ) -> Result<Self, Diagnostic> {
        if self.kind() == StorageKind::Azure || self.base.is_some() {
            return Ok(self);
        }
        self.storage = match &self.binding {
            Some(binding) => omnigraph_storage::storage_handle_for_binding(binding, Some(scope)),
            None => omnigraph_storage::storage_handle_for_uri_scoped(&self.root, scope),
        }
        .map_err(|error| Diagnostic::error("storage_root_invalid", "storage", error.to_string()))?;
        self.adapter = self.storage.adapter();
        Ok(self)
    }

    pub(crate) fn io_scope(&self) -> Option<omnigraph_storage::StorageIoScope> {
        self.adapter.io_scope()
    }

    /// The default layout: storage root = the config directory itself
    /// (its `file://` URI). A directory no [`LocalRoot`] names, such as one
    /// whose path holds `?`, is refused before any read.
    pub(crate) fn for_config_dir(config_dir: &Path) -> Result<Self, Diagnostic> {
        let local = LocalRoot::from_path(config_dir).map_err(|error| {
            Diagnostic::error("storage_root_invalid", "storage", error.to_string())
        })?;
        let root = local.to_file_uri();
        let storage = storage_handle_for_uri(&root)
            .expect("local storage adapter construction is infallible for file:// roots");
        let adapter = storage.adapter();
        Ok(Self {
            lease_adapter: adapter.clone(),
            adapter,
            storage,
            binding: None,
            base: None,
            root,
            display_root: local.as_storage_str().to_owned(),
        })
    }

    /// The cluster root `root_uri` read through the base cluster root
    /// `base_uri`: the ledger, the catalog and every graph start as the
    /// base's, and every write lands under `root_uri`. Both are local
    /// directories or `s3://` prefixes of one endpoint. The storage is built
    /// under `scope`, so [`Self::with_io_scope`] leaves this store as it is.
    /// The lease keeps the root's own adapter, outside `scope`, as on an
    /// ordinary root: its heartbeats and the lock record it reads are the
    /// clone root's own objects.
    pub(crate) async fn for_clone_root(
        root_uri: &str,
        base_uri: &str,
        scope: omnigraph_storage::StorageIoScope,
    ) -> Result<Self, Diagnostic> {
        let plain = Self::for_storage_root(root_uri)?;
        let base = Self::for_storage_root(base_uri)?.canonical_root()?;
        let storage =
            omnigraph_storage::storage_handle_read_through_scoped(&base, &plain.root, scope)
                .await
                .map_err(|error| {
                    Diagnostic::error("storage_root_invalid", "storage", error.to_string())
                })?;
        Ok(Self {
            adapter: storage.adapter(),
            storage,
            base: Some(base),
            ..plain
        })
    }

    /// Whether this root is read through a base: it then serves the cluster
    /// its base holds and takes no deployment.
    pub(crate) fn reads_through_base(&self) -> bool {
        self.base.is_some()
    }

    /// Refuse a root that holds a clone root's marker and names no base:
    /// read alone, its graphs miss every file the base holds.
    pub(crate) async fn require_no_clone_marker(&self) -> Result<(), Diagnostic> {
        let marked = self
            .adapter
            .exists(&self.uri(CLONE_ROOT_MARKER))
            .await
            .map_err(|error| {
                Diagnostic::error("storage_root_invalid", "storage", error.to_string())
            })?;
        if marked {
            return Err(Diagnostic::error(
                "storage_root_invalid",
                "storage",
                format!(
                    "{} is a graph shallow clone's root; start the server with --base <the cluster root it was created over>",
                    self.display_root
                ),
            ));
        }
        Ok(())
    }

    /// The base's root of the graph at `uri` when this root is read through a
    /// base: the same name under the base's `graphs/`, since the ledger
    /// records a graph root by name and no location.
    pub(crate) fn graph_base(&self, uri: &str) -> Option<String> {
        let base = self.base.as_deref()?;
        let (_, name) = uri.trim_end_matches('/').rsplit_once("/graphs/")?;
        Some(join_uri(base, &format!("graphs/{name}")))
    }

    /// An explicit `storage:` root. `file://` URIs and plain paths normalize
    /// to the local backend; `s3://bucket/prefix` and
    /// `az://container/prefix` use their object-store backends (env-driven
    /// credentials/endpoint — the same contract as graph storage).
    pub(crate) fn for_storage_root(root_uri: &str) -> Result<Self, Diagnostic> {
        let diagnostic_root = redacted_storage_uri(root_uri);
        let normalized = normalize_root_uri(root_uri).map_err(|err| {
            Diagnostic::error(
                "storage_root_invalid",
                "storage",
                format!("could not initialize storage for '{diagnostic_root}': {err}"),
            )
        })?;
        let kind = storage_kind_for_uri(&normalized).map_err(|err| {
            Diagnostic::error(
                "storage_root_invalid",
                "storage",
                format!("could not initialize storage for '{diagnostic_root}': {err}"),
            )
        })?;
        if kind == StorageKind::Local {
            return Self::for_config_dir(Path::new(&normalized));
        }
        if kind == StorageKind::Gcs {
            // Graphs may live at gs:// roots; the cluster ledger's serving
            // lease and bootstrap handoff are not yet qualified there.
            return Err(Diagnostic::error(
                "storage_root_invalid",
                "storage",
                format!(
                    "cluster storage does not support gs:// roots ('{diagnostic_root}'); use a local, s3:// or az:// cluster root"
                ),
            ));
        }
        let storage = storage_handle_for_uri(&normalized).map_err(|err| {
            Diagnostic::error(
                "storage_root_invalid",
                "storage",
                format!("could not initialize storage for '{diagnostic_root}': {err}"),
            )
        })?;
        Ok(Self {
            adapter: storage.adapter(),
            lease_adapter: storage.adapter(),
            storage,
            binding: None,
            base: None,
            root: normalized.clone(),
            display_root: normalized,
        })
    }

    /// Keep provider authority captured by the CLI across every control and graph open.
    pub(crate) fn for_storage_binding(
        binding: &omnigraph_storage::CapturedStorageBinding,
    ) -> Result<Self, Diagnostic> {
        let storage =
            omnigraph_storage::storage_handle_for_binding(binding, None).map_err(|error| {
                Diagnostic::error("storage_root_invalid", "storage", error.to_string())
            })?;
        let normalized = normalize_root_uri(binding.uri()).map_err(|error| {
            Diagnostic::error("storage_root_invalid", "storage", error.to_string())
        })?;
        let (root, display_root) = if binding.kind() == StorageKind::Local {
            let local = LocalRoot::parse(&normalized).map_err(|error| {
                Diagnostic::error("storage_root_invalid", "storage", error.to_string())
            })?;
            (local.to_file_uri(), local.as_storage_str().to_owned())
        } else {
            (normalized.clone(), normalized)
        };
        Ok(Self {
            adapter: storage.adapter(),
            lease_adapter: storage.adapter(),
            storage,
            binding: Some(binding.clone()),
            base: None,
            root,
            display_root,
        })
    }

    pub(crate) fn storage_binding(&self) -> Option<&omnigraph_storage::CapturedStorageBinding> {
        self.binding.as_ref()
    }

    pub(crate) async fn graph_storage(
        &self,
        uri: &str,
    ) -> Result<Arc<dyn omnigraph::storage::StorageAdapter>, Diagnostic> {
        let result = if let Some(base) = self.graph_base(uri) {
            match self.io_scope() {
                Some(scope) => {
                    omnigraph::storage::storage_read_through_scoped(&base, uri, scope).await
                }
                None => omnigraph::storage::storage_read_through(&base, uri).await,
            }
        } else if let Some(binding) = &self.binding {
            let binding = binding.for_uri(uri).map_err(|error| {
                Diagnostic::error("storage_root_invalid", "storage", error.to_string())
            })?;
            match self.io_scope() {
                Some(scope) => omnigraph::storage::storage_for_binding_scoped(&binding, scope),
                None => omnigraph::storage::storage_for_binding(&binding),
            }
        } else if let Some(scope) = self.io_scope() {
            omnigraph::storage::storage_for_uri_scoped(uri, scope)
        } else {
            omnigraph::storage::storage_for_uri(uri)
        };
        result.map_err(|error| {
            Diagnostic::error("storage_root_invalid", "storage", error.to_string())
        })
    }

    pub(crate) fn kind(&self) -> StorageKind {
        self.storage.kind()
    }

    /// Test only: reach this store's storage through `decorate`.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn with_decorated_storage(
        mut self,
        decorate: &dyn Fn(Arc<dyn StorageAdapter>) -> Arc<dyn StorageAdapter>,
    ) -> Self {
        self.adapter = decorate(self.adapter);
        self.lease_adapter = decorate(self.lease_adapter);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_bootstrap_test_adapter(mut self, adapter: Arc<dyn StorageAdapter>) -> Self {
        self.lease_adapter = adapter.clone();
        self.adapter = adapter;
        self
    }

    async fn require_absent_native_paths(&self, paths: &[&str]) -> Result<(), Diagnostic> {
        for path in paths {
            if self
                .adapter
                .exists(&self.uri(path))
                .await
                .map_err(|error| {
                    Diagnostic::error("bootstrap_freshness_unknown", *path, error.to_string())
                })?
            {
                return Err(Diagnostic::error(
                    "bootstrap_root_not_fresh",
                    *path,
                    "existing native authority or graph data prevents initial bootstrap",
                ));
            }
        }
        Ok(())
    }

    pub(crate) async fn require_fresh_bootstrap(&self, own_lock: bool) -> Result<(), Diagnostic> {
        self.require_no_bootstrap_graphs_or_recovery().await?;
        self.require_absent_native_paths(&[CLUSTER_STATE_FILE, CLUSTER_RESOURCES_DIR])
            .await?;
        if !own_lock {
            self.require_absent_native_paths(&[CLUSTER_LOCK_FILE])
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn require_no_bootstrap_graphs_or_recovery(&self) -> Result<(), Diagnostic> {
        self.require_absent_native_paths(&[
            crate::CLUSTER_GRAPHS_DIR,
            "__manifest",
            "__history",
            CLUSTER_RECOVERIES_DIR,
            "__cluster/approvals",
        ])
        .await
    }

    pub(crate) async fn acquire_bootstrap_lock(
        &self,
    ) -> Result<(StateLockGuard, String), Diagnostic> {
        crate::state_lock::acquire_bootstrap_lock(
            self.adapter.clone(),
            self.kind(),
            &self.uri(CLUSTER_LOCK_FILE),
            log_lock_request,
        )
        .await
        .map_err(bootstrap_lock_error)
    }

    pub(crate) async fn verify_bootstrap_lock(
        &self,
        id: &str,
        version: &str,
    ) -> Result<(), Diagnostic> {
        crate::state_lock::verify_bootstrap_lock(
            &self.adapter,
            &self.uri(CLUSTER_LOCK_FILE),
            id,
            version,
        )
        .await
        .map_err(bootstrap_lock_error)
    }

    pub(crate) async fn claim_bootstrap_lock(
        &self,
        id: &str,
        version: &str,
    ) -> Result<StateLockGuard, Diagnostic> {
        crate::state_lock::claim_bootstrap_lock(
            self.adapter.clone(),
            self.lease_adapter.clone(),
            self.kind(),
            &self.uri(CLUSTER_LOCK_FILE),
            id,
            version,
        )
        .await
        .map_err(bootstrap_lock_error)
    }

    /// Canonical identity of the same store used for the serving snapshot.
    /// This is metadata only; it does not reread the config or ledger.
    pub(crate) fn canonical_root(&self) -> Result<String, Diagnostic> {
        canonical_storage_root(&self.root)
    }

    fn uri(&self, relative: &str) -> String {
        let root = self.root.strip_suffix('/').unwrap_or(&self.root);
        format!("{root}/{relative}")
    }

    fn display(&self, relative: &str) -> String {
        omnigraph_storage::join_uri(&self.display_root, relative)
    }

    /// Locate an original name-based graph for the stopped v1 ledger inspection.
    pub(crate) fn legacy_graph_root(&self, graph: &str) -> Result<String, Diagnostic> {
        if let Some(reason) = crate::graph_id::declared_graph_id_violation(graph) {
            return Err(Diagnostic::error("invalid_graph_id", graph, reason));
        }
        Ok(join_uri(
            &self.canonical_root()?,
            &format!("graphs/{graph}.omni"),
        ))
    }

    /// Name a new graph lifetime. The name is the leaf of its root under
    /// `graphs/`. The achieved revision records the name and never where the
    /// cluster itself is stored.
    pub(crate) fn new_managed_graph_root_name(graph: &str) -> Result<String, Diagnostic> {
        if let Some(reason) = crate::graph_id::declared_graph_id_violation(graph) {
            return Err(Diagnostic::error("invalid_graph_id", graph, reason));
        }
        Ok(format!("{graph}.{}.omni", ulid::Ulid::new()))
    }

    /// Allocate a physical root for a new graph lifetime. The deployment
    /// records the result before its first graph write and reuses it on recovery.
    pub(crate) fn new_managed_graph_root(&self, graph: &str) -> Result<String, Diagnostic> {
        self.managed_graph_root(graph, &Self::new_managed_graph_root_name(graph)?)
    }

    /// The root a recorded name selects under this cluster. A name carries no
    /// location, so one ledger resolves wherever its cluster is read from.
    pub(crate) fn managed_graph_root(&self, graph: &str, name: &str) -> Result<String, Diagnostic> {
        let root = join_uri(&self.canonical_root()?, &format!("graphs/{name}"));
        self.validate_managed_graph_root(graph, &root)?;
        Ok(root)
    }

    /// The name the achieved revision records for an exact root, which its
    /// create validated before the first graph write.
    pub(crate) fn managed_graph_root_name(root: &str) -> &str {
        root.rsplit_once('/').map_or(root, |(_, name)| name)
    }

    /// Accept only an exact root that is an incarnation of `graph` under this
    /// exact cluster. An outstanding create or delete records such a root.
    /// Check local path identity too, including when only an ancestor exists.
    pub(crate) fn validate_managed_graph_root(
        &self,
        graph: &str,
        root: &str,
    ) -> Result<(), Diagnostic> {
        let cluster = root_location(&self.canonical_root()?);
        let leaf = root
            .strip_prefix(cluster.trim_end_matches('/'))
            .and_then(|path| path.strip_prefix("/graphs/"));
        if leaf.and_then(crate::graph_id::managed_graph_id) != Some(graph)
            || crate::admission::canonical_graph_uri(root)? != root
        {
            return Err(Diagnostic::error(
                "cluster_graph_root_mismatch",
                graph,
                "recorded graph root differs from the graph's canonical cluster layout",
            ));
        }
        if self.kind() == StorageKind::Local {
            // A dangling link has no canonical target yet. Reject it as well
            // so a later create or recovery cannot follow it outside the root.
            for path in Path::new(root).ancestors().take(2) {
                match std::fs::symlink_metadata(path) {
                    Ok(meta) if meta.is_symlink() => {
                        return Err(Diagnostic::error(
                            "cluster_graph_root_mismatch",
                            graph,
                            "managed graph storage contains a symbolic link",
                        ));
                    }
                    Ok(_) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => {
                        return Err(Diagnostic::error(
                            "storage_root_invalid",
                            graph,
                            err.to_string(),
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// The applied root of `graph`: its recorded name, under this cluster.
    pub(crate) fn applied_graph_root(
        &self,
        state: &ClusterState,
        graph: &str,
    ) -> Result<String, Diagnostic> {
        self.managed_graph_root(graph, state.graph_root_name(graph)?)
    }

    pub(crate) async fn delete_managed_graph_root(
        &self,
        graph: &str,
        recorded_root: &str,
    ) -> Result<(), Diagnostic> {
        self.validate_managed_graph_root(graph, recorded_root)?;
        self.adapter
            .delete_prefix(recorded_root)
            .await
            .map_err(|error| {
                Diagnostic::error(
                    "deployment_outcome_unknown",
                    graph,
                    format!("graph root deletion remains outstanding: {error}"),
                )
            })?;
        if self
            .graph_root_exists(recorded_root)
            .await
            .map_err(|error| {
                Diagnostic::error("deployment_outcome_unknown", graph, error.to_string())
            })?
        {
            return Err(Diagnostic::error(
                "deployment_outcome_unknown",
                graph,
                "graph root remains present after deletion",
            ));
        }
        Ok(())
    }

    /// Display-form storage root (plain local path for `file://`, URI for
    /// remote object stores).
    pub(crate) fn display_root(&self) -> &str {
        &self.display_root
    }

    /// A local store whose storage root reads as `display_root`. Serving
    /// compares applied server-safe external Blob bases, which are `s3://`
    /// only, with this root; a test can therefore reach that comparison
    /// through the real snapshot reader without an object store.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn with_display_root(mut self, display_root: &str) -> Self {
        self.display_root = display_root.to_string();
        self
    }

    /// Whether this root holds the cluster state ledger (`__cluster/state.json`)
    /// — i.e. is an actual cluster, not just any directory. Probed via the
    /// the backend (`file://`, `s3://`, or `az://`). Only a successful negative
    /// probe means "not a cluster"; filesystem, transport, and authorization
    /// failures stay loud so callers cannot bypass cluster ownership checks.
    pub(crate) async fn has_state(&self) -> omnigraph_storage::Result<bool> {
        if self.kind().is_object_store() {
            return self.adapter.exists(&self.uri(CLUSTER_STATE_FILE)).await;
        }
        Path::new(&self.display_root)
            .join(CLUSTER_STATE_FILE)
            .try_exists()
            .map_err(StorageError::from)
    }

    /// One bounded GET supplies both the exact bytes and their backend CAS
    /// token. Missing objects are not probed separately.
    async fn read_versioned_opt(
        &self,
        uri: &str,
    ) -> Result<Option<(String, String)>, omnigraph_storage::StorageError> {
        self.adapter
            .read_text_versioned_if_exists_bounded(
                uri,
                if uri == self.uri(CLUSTER_LOCK_FILE) {
                    LOCK_RECORD_MAX_BYTES
                } else {
                    MAX_LEDGER_BYTES as u64
                },
            )
            .await
    }

    /// Shared list-and-parse for the sidecar/approval directories: id
    /// (filename) order; unparseable objects warn and stay for the operator.
    async fn list_json_dir<T: serde::de::DeserializeOwned>(
        &self,
        dir: &str,
        diagnostics: &mut Vec<Diagnostic>,
        list_error_code: &'static str,
        parse_error_code: &'static str,
        version_ok: impl Fn(&T) -> bool,
        version_error_code: &'static str,
    ) -> Vec<(String, T)> {
        let dir_uri = self.uri(dir);
        let mut uris = match self.adapter.list_dir(&dir_uri).await {
            Ok(uris) => uris,
            Err(err) => {
                diagnostics.push(Diagnostic::warning(
                    list_error_code,
                    dir,
                    format!("could not list '{dir}': {err}"),
                ));
                return Vec::new();
            }
        };
        uris.retain(|uri| uri.ends_with(".json"));
        uris.sort();
        let mut out = Vec::new();
        for uri in uris {
            match self.adapter.read_text(&uri).await {
                Ok(text) => match serde_json::from_str::<T>(&text) {
                    Ok(value) if version_ok(&value) => out.push((uri, value)),
                    Ok(_) => diagnostics.push(Diagnostic::warning(
                        version_error_code,
                        uri.clone(),
                        "unsupported schema version; leaving it in place".to_string(),
                    )),
                    Err(err) => diagnostics.push(Diagnostic::warning(
                        parse_error_code,
                        uri.clone(),
                        format!("could not parse ({err}); leaving it in place"),
                    )),
                },
                Err(err) => diagnostics.push(Diagnostic::warning(
                    parse_error_code,
                    uri.clone(),
                    format!("could not read ({err}); leaving it in place"),
                )),
            }
        }
        out
    }

    /// Exact birth cleanup can leave directory skeletons on local filesystems.
    /// Admit only a bounded tree of real directories: object-store listings
    /// follow symlinks and hide broken ones, so their zero-object result alone
    /// cannot prove this local exception safe. Engine preparation still checks
    /// the target before minting creation authority. Cloud markers never qualify.
    pub(crate) fn graph_root_is_empty_local_directory(
        &self,
        graph_uri: &str,
    ) -> omnigraph_storage::Result<bool> {
        if storage_kind_for_uri(graph_uri)? != StorageKind::Local {
            return Ok(false);
        }
        let local = LocalRoot::parse_as_written(graph_uri)?;
        let root = local.as_path();
        if !std::fs::symlink_metadata(root)?.file_type().is_dir() {
            return Ok(false);
        }
        let mut pending = vec![root.to_path_buf()];
        let mut directories = 1usize;
        let mut path_bytes = root.as_os_str().len();
        while let Some(directory) = pending.pop() {
            if path_bytes > 64 * 1024 {
                return Ok(false);
            }
            for entry in std::fs::read_dir(directory)? {
                let entry = entry?;
                directories += 1;
                if directories > 64 || !entry.file_type()?.is_dir() {
                    return Ok(false);
                }
                let path = entry.path();
                path_bytes = path_bytes.saturating_add(path.as_os_str().len());
                if path_bytes > 64 * 1024 {
                    return Ok(false);
                }
                pending.push(path);
            }
        }
        Ok(true)
    }

    /// Existence probe before graph creation or read-only observation. A bare local
    /// path or any URI works — resolved through the same adapter machinery
    /// the engine uses.
    pub(crate) async fn graph_root_exists(
        &self,
        graph_uri: &str,
    ) -> omnigraph_storage::Result<bool> {
        if storage_kind_for_uri(graph_uri)?.is_object_store() {
            // `exists` falls back from an exact-object HEAD to a recursive,
            // bounded-to-the-first-result prefix listing. A partially deleted
            // graph whose root contains only nested Lance objects therefore
            // remains present, while list/authorization failures stay loud.
            return self.adapter.exists(graph_uri).await;
        }
        match std::fs::symlink_metadata(LocalRoot::parse_as_written(graph_uri)?.as_path()) {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(StorageError::from(err)),
        }
    }

    // ---- recovery sidecars ----

    pub(crate) async fn list_recovery_sidecar_locations(
        &self,
        diagnostics: &mut Vec<Diagnostic>,
    ) -> Vec<String> {
        let dir_uri = self.uri(CLUSTER_RECOVERIES_DIR);
        let mut uris = match self.adapter.list_dir(&dir_uri).await {
            Ok(uris) => uris,
            Err(err) => {
                diagnostics.push(Diagnostic::warning(
                    "recovery_sidecar_read_error",
                    CLUSTER_RECOVERIES_DIR,
                    format!("could not list '{CLUSTER_RECOVERIES_DIR}': {err}"),
                ));
                return Vec::new();
            }
        };
        uris.retain(|uri| uri.ends_with(".json"));
        uris.sort();
        uris.into_iter()
            .map(|uri| {
                let name = uri.rsplit_once('/').map_or(uri.as_str(), |(_, name)| name);
                format!("{}/{name}", self.display(CLUSTER_RECOVERIES_DIR))
            })
            .collect()
    }

    pub(crate) async fn list_recovery_sidecars(
        &self,
        diagnostics: &mut Vec<Diagnostic>,
    ) -> Vec<(String, RecoverySidecar)> {
        self.list_json_dir(
            CLUSTER_RECOVERIES_DIR,
            diagnostics,
            "recovery_sidecar_read_error",
            "invalid_recovery_sidecar",
            |sidecar: &RecoverySidecar| sidecar.schema_version == 1,
            "unsupported_recovery_sidecar_version",
        )
        .await
    }

    // ---- catalog payloads ----

    /// Content-addressed catalog location for a query/policy payload
    /// (extensions fixed per kind, same as the pre-port layout).
    pub(crate) fn payload_relative(kind: &ResourceKind, digest: &str) -> Option<String> {
        match kind {
            ResourceKind::Query { graph, name } => Some(format!(
                "{CLUSTER_RESOURCES_DIR}/query/{graph}/{name}/{digest}.gq"
            )),
            ResourceKind::Policy(name) => Some(format!(
                "{CLUSTER_RESOURCES_DIR}/policy/{name}/{digest}.yaml"
            )),
            _ => None,
        }
    }

    pub(crate) async fn read_payload(
        &self,
        kind: &ResourceKind,
        digest: &str,
    ) -> Result<Option<String>, omnigraph_storage::StorageError> {
        let Some(relative) = Self::payload_relative(kind, digest) else {
            return Ok(None);
        };
        let uri = self.uri(&relative);
        self.adapter
            .read_text_versioned_if_exists_bounded(
                &uri,
                crate::config::MAX_CONFIG_SOURCE_BYTES as u64,
            )
            .await
            .map(|read| read.map(|(text, _)| text))
    }

    /// Immutable content-addressed write. Existing bytes must verify against
    /// the expected content, not merely occupy its digest-named path.
    pub(crate) async fn write_payload(
        &self,
        kind: &ResourceKind,
        digest: &str,
        content: &str,
    ) -> Result<(), String> {
        let Some(relative) = Self::payload_relative(kind, digest) else {
            return Err("resource kind has no payload".to_string());
        };
        self.write_content_addressed(
            &relative,
            digest,
            content,
            crate::config::MAX_CONFIG_SOURCE_BYTES,
        )
        .await
    }

    async fn write_content_addressed(
        &self,
        relative: &str,
        digest: &str,
        content: &str,
        max_bytes: usize,
    ) -> Result<(), String> {
        if content.len() > max_bytes {
            return Err(format!("content exceeds encoded byte limit {max_bytes}"));
        }
        if sha256_hex(content.as_bytes()) != digest {
            return Err("content does not match its declared digest".to_string());
        }
        let uri = self.uri(relative);
        if self
            .adapter
            .write_text_if_absent(&uri, content)
            .await
            .map_err(|err| err.to_string())?
        {
            return Ok(());
        }
        let Some((existing, _)) = self
            .adapter
            .read_text_versioned_if_exists_bounded(&uri, max_bytes as u64)
            .await
            .map_err(|err| err.to_string())?
        else {
            return Err("existing immutable content disappeared during verification".to_string());
        };
        if sha256_hex(existing.as_bytes()) != digest || existing != content {
            return Err(
                "existing immutable content does not match its recorded digest".to_string(),
            );
        }
        Ok(())
    }

    pub(crate) async fn write_deployment_bundle(
        &self,
        bundle: &DeploymentBundle,
    ) -> Result<String, Diagnostic> {
        let text = encode_json_bounded(bundle, MAX_BUNDLE_BYTES, false).map_err(|err| {
            Diagnostic::error("deployment_bundle_bounds", CLUSTER_RESOURCES_DIR, err)
        })?;
        let digest = sha256_hex(text.as_bytes());
        let relative = format!("{CLUSTER_RESOURCES_DIR}/deployment/{digest}.json");
        self.write_content_addressed(&relative, &digest, &text, MAX_BUNDLE_BYTES)
            .await
            .map_err(|err| {
                Diagnostic::error("deployment_bundle_write", CLUSTER_RESOURCES_DIR, err)
            })?;
        Ok(digest)
    }

    pub(crate) async fn read_deployment_bundle(
        &self,
        digest: &str,
    ) -> Result<DeploymentBundle, Diagnostic> {
        if !crate::authorization::valid_digest(digest) {
            return Err(Diagnostic::error(
                "deployment_bundle_digest",
                CLUSTER_RESOURCES_DIR,
                "invalid bundle digest",
            ));
        }
        let relative = format!("{CLUSTER_RESOURCES_DIR}/deployment/{digest}.json");
        let text = self
            .adapter
            .read_text_if_exists_bounded(&self.uri(&relative), MAX_BUNDLE_BYTES as u64)
            .await
            .map_err(|err| {
                Diagnostic::error(
                    "deployment_bundle_read",
                    CLUSTER_RESOURCES_DIR,
                    err.to_string(),
                )
            })?
            .ok_or_else(|| {
                Diagnostic::error(
                    "deployment_bundle_missing",
                    CLUSTER_RESOURCES_DIR,
                    "immutable bundle is absent",
                )
            })?;
        if sha256_hex(text.as_bytes()) != digest {
            return Err(Diagnostic::error(
                "deployment_bundle_digest",
                CLUSTER_RESOURCES_DIR,
                "immutable bundle does not match its recorded digest",
            ));
        }
        serde_json::from_str(&text).map_err(|err| {
            Diagnostic::error(
                "deployment_bundle_invalid",
                CLUSTER_RESOURCES_DIR,
                format!("could not decode immutable bundle: {err}"),
            )
        })
    }

    /// Read a catalog payload and verify it against its recorded digest.
    pub(crate) async fn read_verified_payload(
        &self,
        kind: &ResourceKind,
        digest: &str,
        address: &str,
    ) -> Result<String, Diagnostic> {
        self.read_verified_payload_with_limit(kind, digest, address, None)
            .await
    }

    pub(crate) async fn read_verified_payload_bounded(
        &self,
        kind: &ResourceKind,
        digest: &str,
        address: &str,
        max_bytes: usize,
    ) -> Result<String, Diagnostic> {
        self.read_verified_payload_with_limit(kind, digest, address, Some(max_bytes))
            .await
    }

    async fn read_verified_payload_with_limit(
        &self,
        kind: &ResourceKind,
        digest: &str,
        address: &str,
        max_bytes: Option<usize>,
    ) -> Result<String, Diagnostic> {
        let Some(relative) = Self::payload_relative(kind, digest) else {
            return Err(Diagnostic::error(
                "catalog_payload_missing",
                address,
                "resource kind has no payload",
            ));
        };
        let uri = self.uri(&relative);
        let text = match max_bytes {
            Some(max_bytes) => self.adapter.read_text_if_exists_bounded(&uri, max_bytes as u64).await,
            None => self.adapter.read_text(&uri).await.map(Some),
        }.map_err(|err| {
            Diagnostic::error(
                "catalog_payload_missing",
                address,
                format!(
                    "catalog blob '{}' unreadable ({err}); restore access to the verified payload or restore its bytes from a trusted copy before deploying",
                    self.display(&relative)
                ),
            )
            .with_storage_failure(&err)
        })?.ok_or_else(|| Diagnostic::error("catalog_payload_missing", address, "applied catalog payload is absent"))?;
        if sha256_hex(text.as_bytes()) != digest {
            return Err(Diagnostic::error(
                "catalog_payload_digest_mismatch",
                address,
                format!(
                    "catalog blob '{}' does not match its recorded digest; restore access to the verified payload or restore its bytes from a trusted copy before deploying",
                    self.display(&relative)
                ),
            ));
        }
        Ok(text)
    }

    // ---- observations ----

    pub(crate) fn observations(&self) -> StateObservations {
        StateObservations::unread(&self.display_root)
    }

    // ---- state ledger ----

    pub(crate) async fn read_state(
        &self,
        observations: &mut StateObservations,
    ) -> Result<StateSnapshot, Diagnostic> {
        self.read_state_inner(observations, false)
            .await
            .map(|(snapshot, _)| snapshot)
    }

    pub(crate) async fn read_state_for_ledger_upgrade(
        &self,
    ) -> Result<(StateSnapshot, bool), Diagnostic> {
        self.read_state_inner(&mut self.observations(), true).await
    }

    async fn read_state_inner(
        &self,
        observations: &mut StateObservations,
        upgrade: bool,
    ) -> Result<(StateSnapshot, bool), Diagnostic> {
        let state_uri = self.uri(CLUSTER_STATE_FILE);
        let (text, version) = match self.read_versioned_opt(&state_uri).await {
            Ok(Some(read)) => read,
            Ok(None) => {
                return Ok((
                    StateSnapshot {
                        state: None,
                        state_cas: None,
                        version_token: None,
                    },
                    false,
                ));
            }
            Err(err) => {
                return Err(Diagnostic::error(
                    "state_read_error",
                    CLUSTER_STATE_FILE,
                    format!("could not read state file: {err}"),
                )
                .with_storage_failure(&err));
            }
        };

        observations.state_found = true;
        let state_cas = format!("sha256:{}", sha256_hex(text.as_bytes()));
        observations.state_cas = Some(state_cas.clone());

        let (mut state, converted) = decode_ledger(&text, upgrade)?;

        validate_state(&state)?;

        if !converted {
            canonicalize_observation_coordinates(&mut state)?;
        }

        observations.applied_config_digest = state.applied_revision.config_digest.clone();
        observations.state_revision = state.state_revision;
        observations.resource_count = state.applied_revision.resources.len();

        Ok((
            StateSnapshot {
                state: Some(state),
                state_cas: Some(state_cas),
                version_token: Some(version),
            },
            converted,
        ))
    }

    /// CAS-guarded ledger replace. The public contract stays content-level
    /// (`expected_cas` = `sha256:<hex>` from the snapshot the command read);
    /// the physical swap is token-conditioned on a fresh read, so a writer
    /// that raced us between the fresh read and the put loses with
    /// `state_cas_mismatch` — never a silent overwrite. On S3 and Azure the
    /// token is the object's ETag and the put is conditional (If-Match);
    /// locally it is a content token over the same temp+rename flow as before
    /// the port.
    pub(crate) async fn write_state(
        &self,
        state: &ClusterState,
        expected_cas: Option<&str>,
        observations: &mut StateObservations,
    ) -> Result<(), Diagnostic> {
        self.write_state_inner(state, expected_cas, observations, false)
            .await
    }

    /// Only admission transfers use this entry point. The holder has already
    /// checked the decoded predecessor and the lock against this backend token.
    pub(crate) async fn write_ledger_stamp(
        &self,
        state: &ClusterState,
        version: &str,
    ) -> Result<(crate::OperationWrite, String), Diagnostic> {
        use crate::OperationWrite;
        let payload = encode_ledger(state, false)?;
        let key = self.uri(CLUSTER_STATE_FILE);
        let result = match self
            .adapter
            .write_text_if_match(&key, &payload, version)
            .await
        {
            Ok(Some(version)) => OperationWrite::Written { version },
            Ok(None) => OperationWrite::Conflict,
            Err(error) if error.is_unresolved_conditional() => OperationWrite::InDoubt {
                error: error.to_string(),
            },
            Err(error) => OperationWrite::Refused {
                error: error.to_string(),
            },
        };
        let cas = format!("sha256:{}", sha256_hex(payload.as_bytes()));
        Ok((result, cas))
    }

    pub(crate) async fn write_state_for_ledger_upgrade(
        &self,
        state: &ClusterState,
        expected_cas: &str,
    ) -> Result<(), Diagnostic> {
        self.write_state_inner(state, Some(expected_cas), &mut self.observations(), true)
            .await
    }

    async fn write_state_inner(
        &self,
        state: &ClusterState,
        expected_cas: Option<&str>,
        observations: &mut StateObservations,
        upgrade: bool,
    ) -> Result<(), Diagnostic> {
        let payload = encode_ledger(state, upgrade)?;
        let state_uri = self.uri(CLUSTER_STATE_FILE);
        let current = self.read_versioned_opt(&state_uri).await.map_err(|err| {
            Diagnostic::error(
                "state_write_error",
                CLUSTER_STATE_FILE,
                format!("could not read state file before write: {err}"),
            )
            .with_storage_failure(&err)
        })?;
        if let Some((text, _)) = &current {
            let (previous, _) = decode_ledger(text, upgrade)?;
            validate_state(&previous)?;
            if previous.version > state.version {
                return Err(Diagnostic::error(
                    "unsupported_state_version",
                    CLUSTER_STATE_FILE,
                    "cannot downgrade a cluster ledger",
                ));
            }
            if !upgrade {
                crate::admission::require_current_version(&previous)?;
            }
            if previous.admission_stamp != state.admission_stamp {
                let stamp = state
                    .admission_stamp
                    .as_ref()
                    .expect("validated stamped ledger");
                return Err(crate::admission::superseded(
                    CLUSTER_STATE_FILE,
                    &stamp.lock_id,
                ));
            }
        }
        let current_cas = current
            .as_ref()
            .map(|(text, _)| format!("sha256:{}", sha256_hex(text.as_bytes())));
        if current_cas.as_deref() != expected_cas {
            return Err(state_cas_mismatch());
        }

        let written = match current {
            None => self
                .adapter
                .write_text_if_absent(&state_uri, &payload)
                .await
                .map_err(|err| {
                    Diagnostic::error(
                        "state_write_error",
                        CLUSTER_STATE_FILE,
                        format!("could not create state.json: {err}"),
                    )
                })?,
            Some((_, version)) => self
                .adapter
                .write_text_if_match(&state_uri, &payload, &version)
                .await
                .map_err(|err| {
                    Diagnostic::error(
                        "state_write_error",
                        CLUSTER_STATE_FILE,
                        format!("could not replace state.json: {err}"),
                    )
                })?
                .is_some(),
        };
        if !written {
            return Err(state_cas_mismatch());
        }

        observations.state_found = true;
        observations.applied_config_digest = state.applied_revision.config_digest.clone();
        observations.state_revision = state.state_revision;
        observations.state_cas = Some(format!("sha256:{}", sha256_hex(payload.as_bytes())));
        observations.resource_count = state.applied_revision.resources.len();
        Ok(())
    }

    // ---- operation record ----

    /// The record and its backend version token, or `None` when the root has
    /// none yet. One bounded GET; a read error stays loud.
    pub(crate) async fn read_operations(
        &self,
    ) -> Result<Option<(crate::operations::OperationRecord, String)>, Diagnostic> {
        let uri = self.uri(crate::operations::CLUSTER_OPERATIONS_FILE);
        match self.read_versioned_opt(&uri).await {
            Ok(Some((text, version))) => Ok(Some((crate::operations::decode(&text)?, version))),
            Ok(None) => Ok(None),
            Err(error) => Err(Diagnostic::error(
                "operation_record_read_error",
                crate::operations::CLUSTER_OPERATIONS_FILE,
                format!("could not read the operation record: {error}"),
            )
            .with_storage_failure(&error)),
        }
    }

    /// One conditional put of the record against the version the writer read
    /// (`None`: the record must not exist yet). The adapter's conditional
    /// write resolves an ambiguous answer itself (re-issue and read-back);
    /// what it still cannot settle is reported in doubt, never as a conflict.
    pub(crate) async fn write_operations(
        &self,
        record: &crate::operations::OperationRecord,
        expected_version: Option<&str>,
    ) -> Result<crate::operations::OperationWrite, Diagnostic> {
        use crate::operations::OperationWrite;
        let payload = crate::operations::encode(record)?;
        let uri = self.uri(crate::operations::CLUSTER_OPERATIONS_FILE);
        let answer = match expected_version {
            None => self
                .adapter
                .write_text_if_absent(&uri, &payload)
                .await
                .map(|created| created.then_some(None)),
            Some(version) => self
                .adapter
                .write_text_if_match(&uri, &payload, version)
                .await
                .map(|written| written.map(Some)),
        };
        Ok(match answer {
            Ok(Some(Some(version))) => OperationWrite::Written { version },
            // A create answers no token; the next write reads one back.
            Ok(Some(None)) => match self.read_versioned_opt(&uri).await {
                Ok(Some((text, version))) if text == payload => OperationWrite::Written { version },
                Ok(_) => OperationWrite::Conflict,
                Err(error) => OperationWrite::InDoubt {
                    error: error.to_string(),
                },
            },
            Ok(None) => OperationWrite::Conflict,
            Err(error) if error.is_unresolved_conditional() => OperationWrite::InDoubt {
                error: error.to_string(),
            },
            Err(error) => OperationWrite::Refused {
                error: error.to_string(),
            },
        })
    }

    // ---- lock ----

    /// Request the root's lock. `announce` receives the lock's ID before the
    /// request that could install it ([`acquire_state_lock`]).
    pub(crate) async fn acquire_lock(
        &self,
        operation: &str,
        observations: &mut StateObservations,
        announce: impl FnOnce(&str) -> std::io::Result<()>,
    ) -> Result<StateLockGuard, Diagnostic> {
        let lock_uri = self.uri(CLUSTER_LOCK_FILE);
        match acquire_state_lock(
            self.adapter.clone(),
            self.lease_adapter.clone(),
            self.storage.kind(),
            &lock_uri,
            operation,
            announce,
        )
        .await
        {
            Ok(StateLockAcquire::Acquired(guard)) => {
                observations.lock_acquired = true;
                observations.acquired_lock_id = Some(guard.lock_id().to_string());
                Ok(guard)
            }
            Ok(StateLockAcquire::Held) => {
                self.observe_lock_metadata_lossy(observations).await;
                Err(Diagnostic::error(
                    "state_lock_held",
                    CLUSTER_LOCK_FILE,
                    state_lock_held_message(observations),
                ))
            }
            Err(StateLockError::LockUnresolved { lock_id, source }) => Err(Diagnostic::error(
                "state_lock_error",
                CLUSTER_LOCK_FILE,
                format!(
                    "could not confirm state lock {lock_id}; compare this ID with lock_id in cluster status --json: {source}"
                ),
            )
            .leaving(Some(AdmissionLock::Unconfirmed { lock_id }))),
            Err(StateLockError::Unannounced { lock_id, source }) => Err(Diagnostic::error(
                "state_lock_unannounced",
                CLUSTER_LOCK_FILE,
                format!(
                    "could not report cluster lock {lock_id} before requesting it, so it was not requested: {source}"
                ),
            )),
            Err(StateLockError::LockEncode(err)) => Err(Diagnostic::error(
                "state_lock_error",
                CLUSTER_LOCK_FILE,
                format!("could not encode state lock: {err}"),
            )),
            Err(err) => Err(Diagnostic::error(
                "state_lock_error",
                CLUSTER_LOCK_FILE,
                format!("could not write state lock: {err}"),
            )),
        }
    }

    /// Best-effort removal of a stopped lease's beats before its release.
    pub(crate) async fn remove_lease_dir(&self, dir: &str) {
        // The error and the directory name storage paths, which logs never
        // carry. Heartbeats left under a released lock's id are inert: no
        // successor watches an id that no longer holds the lock.
        if self.lease_adapter.delete_prefix(dir).await.is_err() {
            tracing::warn!("could not remove a released lease's heartbeats");
        }
    }

    pub(crate) async fn release_settled(&self, lock_id: &str) -> Result<(), Diagnostic> {
        // Permanently close graph/control adapters before the final lock write.
        // This private client can only execute the exact-owner release below;
        // no caller receives a general escape from a closed storage scope.
        let release_scope = if let Some(scope) = self.io_scope() {
            scope.close();
            scope.wait_idle().await;
            if scope.is_uncertain() {
                // No release request was sent: the lock is held.
                return Err(Diagnostic::error(
                    "cluster_admission_io_uncertain",
                    CLUSTER_LOCK_FILE,
                    "accepted storage work is uncertain; retaining cluster admission",
                )
                .leaving(Some(AdmissionLock::Held {
                    lock_id: lock_id.to_owned(),
                })));
            }
            Some(omnigraph_storage::StorageIoScope::new())
        } else {
            None
        };
        let adapter = if let Some(scope) = &release_scope {
            match &self.binding {
                Some(binding) => {
                    omnigraph_storage::storage_handle_for_binding(binding, Some(scope.clone()))
                }
                None => omnigraph_storage::storage_handle_for_uri_scoped(&self.root, scope.clone()),
            }
            // Nothing was sent: the lock is held as it was.
            .map_err(|error| release_failed(lock_id, held(lock_id), error))?
            .adapter()
        } else {
            self.adapter.clone()
        };
        let result = release_settled_lock(
            &adapter,
            self.storage.kind(),
            &self.uri(CLUSTER_LOCK_FILE),
            lock_id,
        )
        .await
        .map_err(|failure| release_failed(lock_id, failure.left, failure.error));
        if let Some(scope) = release_scope {
            scope.close();
            scope.wait_idle().await;
            if scope.is_uncertain() {
                return Err(release_failed(
                    lock_id,
                    Some(AdmissionLock::Unconfirmed {
                        lock_id: lock_id.to_owned(),
                    }),
                    "final lock release acknowledgement is uncertain; do not replay it",
                ));
            }
        }
        result
    }

    pub(crate) async fn force_unlock(
        &self,
        lock_id: &str,
        observations: &mut StateObservations,
    ) -> Result<(), Diagnostic> {
        let lock_uri = self.uri(CLUSTER_LOCK_FILE);
        let text = match self.read_versioned_opt(&lock_uri).await {
            Ok(Some((text, _))) => text,
            Ok(None) => {
                return Err(Diagnostic::error(
                    "state_lock_missing",
                    CLUSTER_LOCK_FILE,
                    "no cluster state lock is present",
                ));
            }
            Err(err) => {
                return Err(Diagnostic::error(
                    "state_lock_read_error",
                    CLUSTER_LOCK_FILE,
                    format!("could not read state lock: {err}"),
                )
                .with_storage_failure(&err));
            }
        };
        let lock = parse_lock_file_for_unlock(&text)?;
        if lock.is_released() {
            return Err(Diagnostic::error(
                "state_lock_released",
                CLUSTER_LOCK_FILE,
                "the native lock is already released; start the next owner normally",
            ));
        }
        observations.observe_lock_metadata(&lock);
        observations.locked = true;
        if lock.lock_id() != lock_id {
            // Terminal for the named lock: it was released or replaced, and
            // the lock now held is another owner's, recovered only by the ID
            // that owner reported, never substituted from this refusal.
            return Err(Diagnostic::error(
                "state_lock_id_mismatch",
                CLUSTER_LOCK_FILE,
                format!(
                    "the root no longer holds lock {lock_id}: it was released or replaced, so take no unlock action for it. The lock the root holds now belongs to another owner; unlock it only by the lock_id that owner reported, never by reading it here or from cluster status"
                ),
            ));
        }
        self.adapter.delete(&lock_uri).await.map_err(|err| {
            Diagnostic::error(
                "state_lock_error",
                CLUSTER_LOCK_FILE,
                format!("could not remove state lock: {err}"),
            )
        })?;
        observations.locked = false;
        Ok(())
    }

    pub(crate) async fn observe_lock(
        &self,
        observations: &mut StateObservations,
        diagnostics: &mut Vec<Diagnostic>,
    ) {
        let lock_uri = self.uri(CLUSTER_LOCK_FILE);
        match self.read_versioned_opt(&lock_uri).await {
            Ok(Some((text, _))) => {
                observations.locked = true;
                match StateLockFile::parse(&text) {
                    Ok(lock) => observations.observe_lock_metadata(&lock),
                    Err(StateLockError::LockVersion(version)) => {
                        diagnostics.push(Diagnostic::warning(
                            "unsupported_state_lock_version",
                            CLUSTER_LOCK_FILE,
                            format!("unsupported cluster state lock version {version}"),
                        ))
                    }
                    Err(StateLockError::LockParse(err)) => diagnostics.push(Diagnostic::warning(
                        "invalid_state_lock",
                        CLUSTER_LOCK_FILE,
                        format!("could not parse state lock: {err}"),
                    )),
                    Err(err) => diagnostics.push(Diagnostic::warning(
                        "invalid_state_lock",
                        CLUSTER_LOCK_FILE,
                        format!("could not parse state lock: {err}"),
                    )),
                }
            }
            Ok(None) => {}
            Err(err) => diagnostics.push(
                Diagnostic::warning(
                    "state_lock_read_error",
                    CLUSTER_LOCK_FILE,
                    format!("could not read state lock: {err}"),
                )
                .with_storage_failure(&err),
            ),
        }
    }

    pub(crate) async fn observe_lock_metadata_lossy(&self, observations: &mut StateObservations) {
        observations.locked = true;
        let lock_uri = self.uri(CLUSTER_LOCK_FILE);
        if let Ok(Some((text, _))) = self.read_versioned_opt(&lock_uri).await {
            if let Ok(lock) = StateLockFile::parse(&text) {
                observations.observe_lock_metadata(&lock);
            }
        }
    }
}

fn encode_ledger(state: &ClusterState, legacy_upgrade: bool) -> Result<String, Diagnostic> {
    validate_state(state)?;
    if legacy_upgrade {
        if state.version != 2 {
            return Err(Diagnostic::error(
                "unsupported_state_version",
                CLUSTER_STATE_FILE,
                "the historical ledger conversion only produces v2",
            ));
        }
    } else {
        crate::admission::require_current_version(state)?;
    }
    encode_json_bounded(state, MAX_LEDGER_BYTES, false)
        .map_err(|error| Diagnostic::error("state_write_error", CLUSTER_STATE_FILE, error))
}

/// Refuse during serialization, before an oversized encoded body is collected.
/// Pretty mode includes v1's historical trailing newline in the same cap.
fn encode_json_bounded<T: serde::Serialize>(
    value: &T,
    max_bytes: usize,
    pretty: bool,
) -> Result<String, String> {
    struct BoundedJson {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl std::io::Write for BoundedJson {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit - self.bytes.len() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::FileTooLarge,
                    format!("encoded control object exceeds {} bytes", self.limit),
                ));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = BoundedJson {
        bytes: Vec::new(),
        limit: max_bytes,
    };
    if pretty {
        serde_json::to_writer_pretty(&mut writer, value)
    } else {
        serde_json::to_writer(&mut writer, value)
    }
    .map_err(|err| err.to_string())?;
    if pretty {
        std::io::Write::write_all(&mut writer, b"\n").map_err(|err| err.to_string())?;
    }
    String::from_utf8(writer.bytes).map_err(|err| err.to_string())
}

fn canonicalize_observation_coordinates(state: &mut ClusterState) -> Result<(), Diagnostic> {
    for (resource, observation) in &mut state.observations {
        let Some(object) = observation.as_object_mut() else {
            continue;
        };
        let Some(legacy_version) = object.remove("manifest_version") else {
            continue;
        };
        if let Some(graph_manifest_version) = object.get("graph_manifest_version") {
            if graph_manifest_version != &legacy_version {
                return Err(Diagnostic::error(
                    "conflicting_graph_manifest_observation",
                    format!("state.observations.{resource}"),
                    format!(
                        "cluster observation '{resource}' contains conflicting legacy and canonical graph-manifest versions"
                    ),
                ));
            }
        } else {
            object.insert("graph_manifest_version".to_string(), legacy_version);
        }
    }
    Ok(())
}

fn state_cas_mismatch() -> Diagnostic {
    Diagnostic::error(
        "state_cas_mismatch",
        CLUSTER_STATE_FILE,
        "state.json changed while the command was running; re-run the command against the latest state",
    )
}

pub(crate) fn parse_lock_file_for_unlock(text: &str) -> Result<StateLockFile, Diagnostic> {
    match StateLockFile::parse(text) {
        Ok(lock) => Ok(lock),
        Err(StateLockError::LockVersion(version)) => Err(Diagnostic::error(
            "unsupported_state_lock_version",
            CLUSTER_LOCK_FILE,
            format!("unsupported cluster state lock version {version}"),
        )),
        Err(StateLockError::LockParse(err)) => Err(Diagnostic::error(
            "invalid_state_lock",
            CLUSTER_LOCK_FILE,
            format!("could not parse state lock: {err}"),
        )),
        Err(err) => Err(Diagnostic::error(
            "invalid_state_lock",
            CLUSTER_LOCK_FILE,
            format!("could not parse state lock: {err}"),
        )),
    }
}

pub(crate) fn state_lock_held_message(observations: &StateObservations) -> String {
    match observations.lock_id.as_deref() {
        Some(lock_id) => format!(
            "cluster state lock already exists (lock id {lock_id}); it belongs to the owner that requested it: wait for that owner, or {}",
            crate::lock_recovery_rule(lock_id)
        ),
        None => "cluster state lock already exists; it belongs to the owner that requested it: wait for that owner, or recover the root by the lock_id that owner reported".to_string(),
    }
}

/// The announcement of a lock requested by a process that reports to its
/// log: the lock's ID, before the request that could install it. Logs carry
/// no storage path.
pub(crate) fn log_lock_request(lock_id: &str) -> std::io::Result<()> {
    tracing::info!(lock_id, "cluster lock requested");
    Ok(())
}

fn held(lock_id: &str) -> Option<AdmissionLock> {
    Some(AdmissionLock::Held {
        lock_id: lock_id.to_owned(),
    })
}

/// The one description of a failed exact release, by what it left
/// (`left`, from what storage answered): a lock still held was refused, one
/// that may or may not be held is unconfirmed and names the admission to
/// compare with `cluster status --json`, and one no longer held needs no
/// action. Every release caller (bootstrap, apply, ledger upgrade, server
/// shutdown, a direct write's end) passes through it.
fn release_failed(
    lock_id: &str,
    left: Option<AdmissionLock>,
    cause: impl std::fmt::Display,
) -> Diagnostic {
    let (code, message) = match &left {
        Some(AdmissionLock::Held { .. }) => (
            "cluster_admission_release_refused",
            format!("release of admission {lock_id} was refused; the root still holds it: {cause}"),
        ),
        Some(AdmissionLock::Unconfirmed { .. }) => (
            "cluster_admission_release_failed",
            format!(
                "could not confirm release of admission {lock_id}; compare this ID with lock_id in cluster status --json: {cause}"
            ),
        ),
        None => (
            "cluster_admission_lost",
            format!(
                "admission {lock_id} no longer holds its lock, which was released or replaced; take no unlock action for it: {cause}"
            ),
        ),
    };
    Diagnostic::error(code, CLUSTER_LOCK_FILE, message).leaving(left)
}
