//! Declared-configuration loading: cluster.yaml parsing, query
//! discovery, source digesting, validation (moved verbatim from lib.rs
//! in the modularization). Reads the operator's WORKING TREE — stored
//! state never lives here (see store.rs).

use super::*;
use std::io::Read;
use std::sync::Arc;

pub(crate) const MAX_CONFIG_SOURCE_BYTES: usize = 1_048_576;
pub(crate) const MAX_CONFIG_TOTAL_BYTES: usize = 8_388_608;
pub(crate) const MAX_CONFIG_RESOURCES: usize = 4096;
const MAX_CONFIG_DISCOVERY_ENTRIES: usize = 4096;

/// The validated desired projection and the exact bytes used to derive it.
/// Content digests deduplicate shared source files; execution never reopens them.
pub(crate) struct CapturedDesired {
    pub(crate) outcome: LoadOutcome,
    pub(crate) sources: BTreeMap<String, Arc<str>>,
}

#[derive(Default)]
struct SourceCapture {
    paths: BTreeMap<PathBuf, String>,
    sources: BTreeMap<String, Arc<str>>,
    total_bytes: usize,
    resources: usize,
    discovery_entries: usize,
}

impl SourceCapture {
    fn read(&mut self, path: &Path) -> std::io::Result<Arc<str>> {
        // Cache the declared spelling as well as its canonical file, so an
        // already captured file remains immutable even if removed or retargeted.
        if let Some(digest) = self.paths.get(path) {
            return Ok(Arc::clone(&self.sources[digest]));
        }
        let canonical = fs::canonicalize(path)?;
        if let Some(digest) = self.paths.get(&canonical).cloned() {
            self.paths.insert(path.to_path_buf(), digest.clone());
            return Ok(Arc::clone(&self.sources[&digest]));
        }
        let mut bytes = Vec::new();
        fs::File::open(&canonical)?
            .take(MAX_CONFIG_SOURCE_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_CONFIG_SOURCE_BYTES {
            return Err(source_limit("source bytes", MAX_CONFIG_SOURCE_BYTES));
        }
        let digest = sha256_hex(&bytes);
        let source = if let Some(source) = self.sources.get(&digest) {
            Arc::clone(source)
        } else {
            if bytes.len() > MAX_CONFIG_TOTAL_BYTES - self.total_bytes {
                return Err(source_limit(
                    "distinct source bytes",
                    MAX_CONFIG_TOTAL_BYTES,
                ));
            }
            let source: Arc<str> = String::from_utf8(bytes)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?
                .into();
            self.total_bytes += source.len();
            self.sources.insert(digest.clone(), Arc::clone(&source));
            source
        };
        self.paths.insert(canonical, digest.clone());
        self.paths.insert(path.to_path_buf(), digest);
        Ok(source)
    }

    fn reserve_resources(&mut self, count: usize) -> bool {
        if count > MAX_CONFIG_RESOURCES - self.resources {
            return false;
        }
        self.resources += count;
        true
    }

    fn visit_discovery_entry(&mut self) -> bool {
        if self.discovery_entries == MAX_CONFIG_DISCOVERY_ENTRIES {
            return false;
        }
        self.discovery_entries += 1;
        true
    }
}

fn source_limit(resource: &str, limit: usize) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::FileTooLarge,
        format!("configuration {resource} exceeds limit {limit}"),
    )
}

fn source_error_code(error: &std::io::Error, fallback: &'static str) -> &'static str {
    if error.kind() == std::io::ErrorKind::FileTooLarge {
        "config_source_limit"
    } else {
        fallback
    }
}

fn resource_limit_diagnostic(path: impl Into<String>) -> Diagnostic {
    Diagnostic::error(
        "config_resource_limit",
        path,
        format!("configuration exceeds {MAX_CONFIG_RESOURCES} resources"),
    )
}

/// How a graph declares its stored queries. Terraform-style: the `.gq`
/// files ARE the declaration — point at them (or a directory) and every
/// `query <name>` they contain is discovered. The explicit name->file map
/// remains for fine-grained control.
#[derive(Debug, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum QueriesDecl {
    /// `queries: ./queries/` — a directory (top-level `*.gq`, sorted) or a
    /// single `.gq` file; every declaration inside is registered.
    Discover(PathBuf),
    /// `queries: [./queries/, ./extra.gq]` — several directories/files.
    DiscoverMany(Vec<PathBuf>),
    /// `queries: { name: { file: ... } }` — explicit registry.
    Explicit(BTreeMap<String, QueryConfig>),
}

impl Default for QueriesDecl {
    fn default() -> Self {
        QueriesDecl::Explicit(BTreeMap::new())
    }
}

/// Expand a graph's query declaration into the canonical name->file map.
/// Discovery reads and parses each `.gq`; unreadable or unparseable files
/// and duplicate query names are loud validation errors — a declaration the
/// tool cannot enumerate is broken, not partially usable.
fn resolve_query_decls(
    config_dir: &Path,
    graph_id: &str,
    decl: &QueriesDecl,
    capture: &mut SourceCapture,
    diagnostics: &mut Vec<Diagnostic>,
) -> BTreeMap<String, QueryConfig> {
    let setting = format!("graphs.{graph_id}.queries");
    let paths = match decl {
        QueriesDecl::Explicit(map) => {
            if !capture.reserve_resources(map.len()) {
                diagnostics.push(resource_limit_diagnostic(setting));
                return BTreeMap::new();
            }
            return map
                .iter()
                .map(|(name, config)| {
                    (
                        name.clone(),
                        QueryConfig {
                            file: config.file.clone(),
                        },
                    )
                })
                .collect();
        }
        QueriesDecl::Discover(path) => std::slice::from_ref(path),
        QueriesDecl::DiscoverMany(paths) => paths.as_slice(),
    };

    let mut files: Vec<(PathBuf, PathBuf)> = Vec::new();
    for declared in paths {
        if !capture.visit_discovery_entry() {
            diagnostics.push(Diagnostic::error(
                "config_discovery_limit",
                &setting,
                format!("query discovery exceeds {MAX_CONFIG_DISCOVERY_ENTRIES} paths/entries"),
            ));
            return BTreeMap::new();
        }
        if !check_config_path(config_dir, declared, &setting, diagnostics) {
            continue;
        }
        let resolved = resolve_config_path(config_dir, declared);
        if resolved.is_dir() {
            let read = match fs::read_dir(&resolved) {
                Ok(read) => read,
                Err(err) => {
                    diagnostics.push(Diagnostic::error(
                        "query_dir_unreadable",
                        &setting,
                        format!(
                            "could not list query directory '{}': {err}",
                            resolved.display()
                        ),
                    ));
                    continue;
                }
            };
            let mut entries = Vec::new();
            for entry in read {
                // Charge every entry, even non-query files. Never collect an
                // unbounded directory and then filter or truncate it.
                if !capture.visit_discovery_entry() {
                    diagnostics.push(Diagnostic::error(
                        "config_discovery_limit",
                        &setting,
                        format!(
                            "query discovery exceeds {MAX_CONFIG_DISCOVERY_ENTRIES} paths/entries"
                        ),
                    ));
                    return BTreeMap::new();
                }
                let path = match entry {
                    Ok(entry) => entry.path(),
                    Err(err) => {
                        diagnostics.push(Diagnostic::error(
                            "query_dir_unreadable",
                            &setting,
                            format!(
                                "could not enumerate query directory '{}': {err}",
                                resolved.display()
                            ),
                        ));
                        return BTreeMap::new();
                    }
                };
                if !path.extension().is_some_and(|ext| ext == "gq") {
                    continue;
                }
                if fs::symlink_metadata(&path).is_ok_and(|meta| meta.file_type().is_symlink()) {
                    diagnostics.push(Diagnostic::error(
                        "config_path_symlink",
                        &setting,
                        format!(
                            "query file '{}' is a symbolic link; declare the target directly",
                            path.display()
                        ),
                    ));
                    continue;
                }
                entries.push(path);
            }
            entries.sort();
            if entries.is_empty() {
                diagnostics.push(Diagnostic::warning(
                    "query_dir_empty",
                    &setting,
                    format!(
                        "query directory '{}' contains no .gq files",
                        resolved.display()
                    ),
                ));
            }
            for path in entries {
                let relative = declared.join(path.file_name().expect("dir entries have names"));
                files.push((relative, path));
            }
        } else {
            files.push((declared.clone(), resolved));
        }
    }

    let mut registry = BTreeMap::new();
    let mut origin: BTreeMap<String, PathBuf> = BTreeMap::new();
    for (declared, resolved) in files {
        let source = match capture.read(&resolved) {
            Ok(source) => source,
            Err(err) => {
                diagnostics.push(Diagnostic::error(
                    source_error_code(&err, "query_file_missing"),
                    &setting,
                    format!("could not read query file '{}': {err}", resolved.display()),
                ));
                continue;
            }
        };
        let queries = match parse_query(&source) {
            Ok(file) => match stored_declarations(file) {
                Ok(queries) => queries,
                Err(message) => {
                    diagnostics.push(Diagnostic::error(
                        "query_parse_error",
                        &setting,
                        format!(
                            "'{}' is not a stored-query file: {message}",
                            resolved.display()
                        ),
                    ));
                    continue;
                }
            },
            Err(err) => {
                diagnostics.push(
                    Diagnostic::error(
                        "query_parse_error",
                        &setting,
                        format!("'{}' does not parse: {err}", resolved.display()),
                    )
                    .with_detail(err.diagnostic().cloned()),
                );
                continue;
            }
        };
        for query_decl in &queries {
            let name = query_decl.name.clone();
            if let Some(previous) = origin.get(&name) {
                diagnostics.push(Diagnostic::error(
                    "duplicate_query_name",
                    format!("{setting}.{name}"),
                    format!(
                        "query '{name}' is declared in both '{}' and '{}'",
                        previous.display(),
                        declared.display()
                    ),
                ));
                continue;
            }
            if !capture.reserve_resources(1) {
                diagnostics.push(resource_limit_diagnostic(&setting));
                return BTreeMap::new();
            }
            origin.insert(name.clone(), declared.clone());
            registry.insert(
                name,
                QueryConfig {
                    file: declared.clone(),
                },
            );
        }
    }
    registry
}

/// One graph's stored-query source files in a configuration directory:
/// the graph's id, its schema file and every `.gq` file its `queries:`
/// declares, each read as `cluster validate` reads it (declared files, the
/// top-level `.gq` files of a declared directory, the files of an explicit
/// map), deduplicated in path order. The files are named, not read: a file
/// that does not parse is listed like any other, which is what lets
/// `omnigraph lint --fix` respell the bundle that `cluster apply` then
/// registers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredQueryFiles {
    pub graph_id: String,
    pub schema: PathBuf,
    pub files: Vec<PathBuf>,
}

/// Every graph's [`StoredQueryFiles`] in the configuration directory
/// `config_dir`, or the diagnostics of a `cluster.yaml` that does not parse
/// or declares a path outside the directory or through a symbolic link.
pub fn stored_query_files(config_dir: &Path) -> Result<Vec<StoredQueryFiles>, Vec<Diagnostic>> {
    let parsed = parse_cluster_config(config_dir);
    let raw = match parsed.raw {
        Some(raw) if !has_errors(&parsed.diagnostics) => raw,
        _ => return Err(parsed.diagnostics),
    };
    let mut diagnostics = Vec::new();
    let mut entries = 0usize;
    let mut out = Vec::new();
    for (graph_id, graph) in &raw.graphs {
        let setting = format!("graphs.{graph_id}.queries");
        check_config_path(
            config_dir,
            &graph.schema,
            &format!("graphs.{graph_id}.schema"),
            &mut diagnostics,
        );
        let (declared, discover): (Vec<&Path>, bool) = match &graph.queries {
            QueriesDecl::Explicit(map) => (map.values().map(|q| q.file.as_path()).collect(), false),
            QueriesDecl::Discover(path) => (vec![path.as_path()], true),
            QueriesDecl::DiscoverMany(paths) => {
                (paths.iter().map(PathBuf::as_path).collect(), true)
            }
        };
        let mut files = std::collections::BTreeSet::new();
        for declared in declared {
            if !check_config_path(config_dir, declared, &setting, &mut diagnostics) {
                continue;
            }
            let resolved = resolve_config_path(config_dir, declared);
            if !(discover && resolved.is_dir()) {
                files.insert(resolved);
                continue;
            }
            let listing = match fs::read_dir(&resolved) {
                Ok(listing) => listing,
                Err(err) => {
                    diagnostics.push(Diagnostic::error(
                        "query_dir_unreadable",
                        &setting,
                        format!(
                            "could not list query directory '{}': {err}",
                            resolved.display()
                        ),
                    ));
                    continue;
                }
            };
            for entry in listing {
                entries += 1;
                if entries > MAX_CONFIG_DISCOVERY_ENTRIES {
                    diagnostics.push(Diagnostic::error(
                        "config_discovery_limit",
                        &setting,
                        format!(
                            "query discovery exceeds {MAX_CONFIG_DISCOVERY_ENTRIES} paths/entries"
                        ),
                    ));
                    return Err(diagnostics);
                }
                let path = match entry {
                    Ok(entry) => entry.path(),
                    Err(err) => {
                        diagnostics.push(Diagnostic::error(
                            "query_dir_unreadable",
                            &setting,
                            format!(
                                "could not enumerate query directory '{}': {err}",
                                resolved.display()
                            ),
                        ));
                        break;
                    }
                };
                if !path.extension().is_some_and(|ext| ext == "gq") {
                    continue;
                }
                if fs::symlink_metadata(&path).is_ok_and(|meta| meta.file_type().is_symlink()) {
                    diagnostics.push(Diagnostic::error(
                        "config_path_symlink",
                        &setting,
                        format!(
                            "query file '{}' is a symbolic link; declare the target directly",
                            path.display()
                        ),
                    ));
                    continue;
                }
                files.insert(path);
            }
        }
        out.push(StoredQueryFiles {
            graph_id: graph_id.clone(),
            schema: resolve_config_path(config_dir, &graph.schema),
            files: files.into_iter().collect(),
        });
    }
    if has_errors(&diagnostics) {
        Err(diagnostics)
    } else {
        Ok(out)
    }
}

pub(crate) fn parse_cluster_config(config_dir: &Path) -> ParsedConfig {
    parse_cluster_config_captured(config_dir, &mut SourceCapture::default())
}

fn parse_cluster_config_captured(config_dir: &Path, capture: &mut SourceCapture) -> ParsedConfig {
    let config_dir = config_dir.to_path_buf();
    let config_file = config_dir.join(CLUSTER_CONFIG_FILE);
    let mut diagnostics = Vec::new();

    if !config_dir.is_dir() {
        diagnostics.push(Diagnostic::error(
            "config_dir_not_found",
            display_path(&config_dir),
            "`--config` must point at a directory containing cluster.yaml",
        ));
        return ParsedConfig {
            raw: None,
            diagnostics,
            config_dir,
            config_file,
        };
    }

    let text = match capture.read(&config_file) {
        Ok(text) => text,
        Err(err) => {
            diagnostics.push(Diagnostic::error(
                source_error_code(&err, "cluster_config_read_error"),
                CLUSTER_CONFIG_FILE,
                format!("could not read cluster.yaml: {err}"),
            ));
            return ParsedConfig {
                raw: None,
                diagnostics,
                config_dir,
                config_file,
            };
        }
    };

    diagnostics.extend(duplicate_key_diagnostics(&text));
    diagnostics.extend(future_field_diagnostics(&text));
    diagnostics.extend(removed_field_diagnostics(&text));
    if has_errors(&diagnostics) {
        return ParsedConfig {
            raw: None,
            diagnostics,
            config_dir,
            config_file,
        };
    }

    let raw = match yaml_serde::from_str::<RawClusterConfig>(&text) {
        Ok(raw) => Some(raw),
        Err(err) => {
            diagnostics.push(Diagnostic::error(
                "invalid_cluster_yaml",
                CLUSTER_CONFIG_FILE,
                format!("could not parse cluster.yaml: {err}"),
            ));
            None
        }
    };

    ParsedConfig {
        raw,
        diagnostics,
        config_dir,
        config_file,
    }
}

pub(crate) fn validate_cluster_header(
    raw: &RawClusterConfig,
    diagnostics: &mut Vec<Diagnostic>,
) -> ClusterSettings {
    if raw.version != 1 {
        diagnostics.push(Diagnostic::error(
            "unsupported_cluster_config_version",
            "version",
            format!(
                "unsupported cluster config version {}; this build supports version 1",
                raw.version
            ),
        ));
    }
    if let Some(name) = raw.metadata.name.as_deref() {
        if name.trim().is_empty() {
            diagnostics.push(Diagnostic::error(
                "empty_metadata_name",
                "metadata.name",
                "metadata.name must not be empty when provided",
            ));
        }
    }
    if let Some(backend) = raw.state.backend.as_deref() {
        if backend != "cluster" {
            diagnostics.push(Diagnostic::error(
                "unsupported_state_backend",
                "state.backend",
                "Stage 2C supports only omitted state.backend or `cluster`",
            ));
        }
    }

    let storage_root = if let Some(storage) = raw.storage.as_deref() {
        let trimmed = storage.trim();
        if trimmed.is_empty() {
            diagnostics.push(Diagnostic::error(
                "invalid_storage_root",
                "storage",
                "storage must be a non-empty path or URI (for example s3://bucket/prefix or az://container/prefix) when provided",
            ));
            None
        } else if trimmed
            .strip_prefix("s3://")
            .is_some_and(|rest| rest.trim_start_matches('/').is_empty())
        {
            diagnostics.push(Diagnostic::error(
                "invalid_storage_root",
                "storage",
                "storage s3:// URI must name a bucket",
            ));
            None
        } else {
            let diagnostic_root = omnigraph_storage::redacted_storage_uri(trimmed);
            match omnigraph_storage::normalize_root_uri(trimmed) {
                Ok(root) => Some(root),
                Err(err) => {
                    diagnostics.push(Diagnostic::error(
                        "invalid_storage_root",
                        "storage",
                        format!("invalid storage root '{diagnostic_root}': {err}"),
                    ));
                    None
                }
            }
        }
    } else {
        None
    };

    ClusterSettings {
        state_lock: raw.state.lock.unwrap_or(true),
        storage_root,
    }
}

pub(crate) fn state_resource_digests(state: &ClusterState) -> BTreeMap<String, String> {
    state
        .applied_revision
        .resources
        .iter()
        .map(|(address, resource)| (address.clone(), resource.digest.clone()))
        .collect()
}

#[cfg(test)]
pub(crate) fn initial_import_state(desired: &DesiredCluster) -> ClusterState {
    ClusterState {
        version: 1,
        admission_stamp: None,
        ledger_id: None,
        next_sequence: None,
        outstanding: None,
        deployment_results: None,
        state_revision: 0,
        applied_revision: AppliedRevisionState {
            graph_roots: BTreeMap::new(),
            schema_contracts: None,
            result_revision: None,
            config_digest: Some(desired.config_digest.clone()),
            resources: BTreeMap::new(),
        },
        resource_statuses: BTreeMap::new(),
        approval_records: BTreeMap::new(),
        recovery_records: BTreeMap::new(),
        observations: BTreeMap::new(),
    }
}

pub(crate) async fn observe_declared_graphs(
    desired: &DesiredCluster,
    backend: &ClusterStore,
    state: &mut ClusterState,
) -> usize {
    let mut graph_error_count = 0;
    for graph in &desired.graphs {
        let graph_address = graph_address(&graph.id);
        let schema_address = schema_address(&graph.id);
        let applied = state
            .applied_revision
            .graph_roots
            .contains_key(&graph.id)
            .then(|| backend.applied_graph_root(state, &graph.id));
        let observed_at = now_rfc3339();

        let (graph_uri, exists) = match applied {
            Some(Ok(uri)) => {
                let exists = backend
                    .graph_root_exists(&uri)
                    .await
                    .map_err(|err| err.to_string());
                (Some(uri), exists)
            }
            Some(Err(error)) => (None, Err(error.message)),
            None => (None, Ok(false)),
        };
        let uri = match (graph_uri.as_deref(), exists) {
            (_, Err(error)) => {
                graph_error_count += 1;
                let message = format!("could not inspect applied graph root: {error}");
                set_resource_status(
                    state,
                    &graph_address,
                    ResourceLifecycleStatus::Error,
                    "graph_observation_error",
                    &message,
                );
                set_resource_status(
                    state,
                    &schema_address,
                    ResourceLifecycleStatus::Error,
                    "graph_observation_error",
                    &message,
                );
                continue;
            }
            (Some(uri), Ok(true)) => uri,
            (_, Ok(_)) => {
                state.applied_revision.resources.remove(&graph_address);
                state.applied_revision.resources.remove(&schema_address);
                state.observations.insert(
                    graph_address.clone(),
                    graph_observation_json(GraphObservationJson {
                        address: &graph_address,
                        graph_uri: graph_uri.as_deref(),
                        observed_at: &observed_at,
                        exists: false,
                        graph_manifest_version: None,
                        schema_digest: None,
                        desired_schema_digest: &graph.schema_digest,
                        schema_matches_desired: Some(false),
                        error: Some("applied graph root is missing"),
                    }),
                );
                set_resource_status(
                    state,
                    &graph_address,
                    ResourceLifecycleStatus::Drifted,
                    "graph_missing",
                    "applied graph root is missing",
                );
                set_resource_status(
                    state,
                    &schema_address,
                    ResourceLifecycleStatus::Drifted,
                    "graph_missing",
                    "applied graph root is missing",
                );
                continue;
            }
        };

        match observe_live_graph(backend, uri).await {
            Ok(observation) => {
                // The ledger realizes a text-only change by the unchanged
                // contract: the configured text's digest sits beside the
                // accepted identity, and the graph keeps its accepted source.
                let realized = state
                    .applied_revision
                    .resources
                    .get(&schema_address)
                    .is_some_and(|schema| schema.digest == graph.schema_digest)
                    && state
                        .applied_revision
                        .schema_contracts
                        .as_ref()
                        .and_then(|contracts| contracts.get(&graph.id))
                        == Some(&observation.contract);
                let schema_matches = observation.schema_digest == graph.schema_digest || realized;
                let schema_digest = if realized {
                    graph.schema_digest.clone()
                } else {
                    observation.schema_digest.clone()
                };
                state.applied_revision.resources.insert(
                    schema_address.clone(),
                    StateResource {
                        digest: schema_digest.clone(),
                        applies_to: None,
                        embedding_provider: None,
                        embedding_profile: None,
                        external_blob_policy: None,
                    },
                );
                let query_digests = state_query_digests_for_graph(state, &graph.id);
                let embedding_provider = state_graph_embedding_provider(state, &graph.id);
                let embedding_provider_digest =
                    state_embedding_provider_digest(state, embedding_provider.as_deref());
                let external_blob_policy = state_graph_external_blob_policy(state, &graph.id);
                let graph_digest_value = graph_digest_with_external_blob_policy(
                    &graph.id,
                    Some(&schema_digest),
                    Some(&query_digests),
                    embedding_provider.as_deref(),
                    embedding_provider_digest.as_ref(),
                    &external_blob_policy,
                );
                state.applied_revision.resources.insert(
                    graph_address.clone(),
                    StateResource {
                        digest: graph_digest_value,
                        applies_to: None,
                        embedding_provider,
                        embedding_profile: None,
                        external_blob_policy: persisted_external_blob_policy(&external_blob_policy),
                    },
                );
                state.observations.insert(
                    graph_address.clone(),
                    graph_observation_json(GraphObservationJson {
                        address: &graph_address,
                        graph_uri: graph_uri.as_deref(),
                        observed_at: &observed_at,
                        exists: true,
                        graph_manifest_version: Some(observation.graph_manifest_version),
                        schema_digest: Some(observation.schema_digest.as_str()),
                        desired_schema_digest: &graph.schema_digest,
                        schema_matches_desired: Some(schema_matches),
                        error: None,
                    }),
                );
                if schema_matches {
                    set_resource_status_applied(state, &graph_address);
                    set_resource_status_applied(state, &schema_address);
                } else {
                    set_resource_status(
                        state,
                        &graph_address,
                        ResourceLifecycleStatus::Drifted,
                        "schema_mismatch",
                        "live schema digest differs from desired schema digest",
                    );
                    set_resource_status(
                        state,
                        &schema_address,
                        ResourceLifecycleStatus::Drifted,
                        "schema_mismatch",
                        "live schema digest differs from desired schema digest",
                    );
                }
            }
            Err(error) => {
                graph_error_count += 1;
                state.observations.insert(
                    graph_address.clone(),
                    graph_observation_json(GraphObservationJson {
                        address: &graph_address,
                        graph_uri: graph_uri.as_deref(),
                        observed_at: &observed_at,
                        exists: true,
                        graph_manifest_version: None,
                        schema_digest: None,
                        desired_schema_digest: &graph.schema_digest,
                        schema_matches_desired: None,
                        error: Some(error.as_str()),
                    }),
                );
                set_resource_status(
                    state,
                    &graph_address,
                    ResourceLifecycleStatus::Error,
                    "graph_observation_error",
                    error.as_str(),
                );
                set_resource_status(
                    state,
                    &schema_address,
                    ResourceLifecycleStatus::Error,
                    "graph_observation_error",
                    error.as_str(),
                );
            }
        }
    }
    graph_error_count
}

pub(crate) struct LiveGraphObservation {
    graph_manifest_version: u64,
    schema_digest: String,
    contract: omnigraph::db::SchemaContractDigest,
}

pub(crate) async fn observe_live_graph(
    backend: &ClusterStore,
    graph_uri: &str,
) -> Result<LiveGraphObservation, String> {
    let storage = backend
        .graph_storage(graph_uri)
        .await
        .map_err(|error| error.message)?;
    let db = Omnigraph::open_read_only_with_storage(graph_uri, storage)
        .await
        .map_err(|err| err.to_string())?;
    let snapshot = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .map_err(|err| err.to_string())?;
    let schema_source = db.schema_source();
    Ok(LiveGraphObservation {
        graph_manifest_version: snapshot.graph_manifest_version(),
        schema_digest: sha256_hex(schema_source.as_bytes()),
        contract: db.schema_contract_digest(),
    })
}

pub(crate) struct GraphObservationJson<'a> {
    address: &'a str,
    graph_uri: Option<&'a str>,
    observed_at: &'a str,
    exists: bool,
    graph_manifest_version: Option<u64>,
    schema_digest: Option<&'a str>,
    desired_schema_digest: &'a str,
    schema_matches_desired: Option<bool>,
    error: Option<&'a str>,
}

pub(crate) fn graph_observation_json(observation: GraphObservationJson<'_>) -> serde_json::Value {
    json!({
        "kind": "graph",
        "address": observation.address,
        "graph_uri": observation.graph_uri,
        "observed_at": observation.observed_at,
        "exists": observation.exists,
        "graph_manifest_version": observation.graph_manifest_version,
        "schema_digest": observation.schema_digest,
        "desired_schema_digest": observation.desired_schema_digest,
        "schema_matches_desired": observation.schema_matches_desired,
        "error": observation.error,
    })
}

pub(crate) fn load_desired(config_dir: &Path) -> LoadOutcome {
    capture_desired(config_dir).outcome
}

pub(crate) fn capture_desired(config_dir: &Path) -> CapturedDesired {
    capture_desired_with_root(config_dir, StorageRootMode::ConfigDirectoryDefault)
}

/// Capture portable source without treating its directory as a destination.
/// A declared storage root still constrains validation; otherwise the selected
/// destination is checked later by direct capture or server bundle validation.
pub(crate) fn capture_desired_source(config_dir: &Path) -> CapturedDesired {
    capture_desired_with_root(config_dir, StorageRootMode::SourceOnly)
}

/// Capture source against a destination selected independently by the caller.
/// A declared storage path is an equality assertion relative to the source.
pub(crate) fn capture_desired_at_root(config_dir: &Path, root: &str) -> CapturedDesired {
    capture_desired_with_root(config_dir, StorageRootMode::Selected(root))
}

enum StorageRootMode<'a> {
    ConfigDirectoryDefault,
    SourceOnly,
    Selected(&'a str),
}

fn capture_desired_with_root(config_dir: &Path, root: StorageRootMode<'_>) -> CapturedDesired {
    let mut capture = SourceCapture::default();
    let outcome = load_desired_captured(config_dir, &mut capture, root);
    CapturedDesired {
        outcome,
        sources: capture.sources,
    }
}

fn bind_direct_source_root(
    raw: &mut RawClusterConfig,
    settings: &mut ClusterSettings,
    config_dir: &Path,
    selected_root: &str,
) -> Result<(), Diagnostic> {
    let canonical = crate::store::canonical_storage_root(selected_root)?;
    if let Some(assertion) = &settings.storage_root {
        let assertion = if omnigraph_storage::storage_kind_for_uri(assertion).map_err(|error| {
            Diagnostic::error("storage_root_invalid", "storage", error.to_string())
        })? == omnigraph_storage::StorageKind::Local
        {
            let local = omnigraph_storage::normalize_root_uri(assertion).map_err(|error| {
                Diagnostic::error("storage_root_invalid", "storage", error.to_string())
            })?;
            let path = Path::new(&local);
            if path.is_relative() {
                config_dir.join(path).to_string_lossy().into_owned()
            } else {
                local
            }
        } else {
            assertion.clone()
        };
        if crate::store::canonical_storage_root(&assertion)? != canonical {
            return Err(Diagnostic::error(
                "deployment_input_invalid",
                "storage",
                "declared storage differs from the selected target; no deployment was submitted",
            ));
        }
        // Freeze an asserted local path into the captured semantics. Revalidation
        // must not reinterpret it against a later process working directory.
        raw.storage = Some(canonical.clone());
    }
    settings.storage_root = Some(canonical);
    Ok(())
}

fn load_desired_captured(
    config_dir: &Path,
    capture: &mut SourceCapture,
    root_mode: StorageRootMode<'_>,
) -> LoadOutcome {
    let parsed = parse_cluster_config_captured(config_dir, capture);
    let config_dir = parsed.config_dir;
    let config_file = parsed.config_file;
    let mut diagnostics = parsed.diagnostics;
    let Some(mut raw) = parsed.raw else {
        return LoadOutcome {
            desired: None,
            diagnostics,
            config_dir,
            config_file,
        };
    };
    // Graph and schema are separate resources; queries are charged as their
    // declarations expand. Bound known resources before reading any payload.
    let fixed_resources = raw
        .graphs
        .len()
        .saturating_mul(2)
        .saturating_add(raw.policies.len())
        .saturating_add(raw.providers.embedding.len());
    if !capture.reserve_resources(fixed_resources) {
        diagnostics.push(resource_limit_diagnostic(CLUSTER_CONFIG_FILE));
        return LoadOutcome {
            desired: None,
            diagnostics,
            config_dir,
            config_file,
        };
    }
    let mut settings = validate_cluster_header(&raw, &mut diagnostics);
    if let StorageRootMode::Selected(root) = root_mode {
        if !has_errors(&diagnostics)
            && let Err(error) = bind_direct_source_root(&mut raw, &mut settings, &config_dir, root)
        {
            diagnostics.push(error);
        }
        if has_errors(&diagnostics) {
            return LoadOutcome {
                desired: None,
                diagnostics,
                config_dir,
                config_file,
            };
        }
    }
    // Every graph root and the cluster ledger live under this one root, so a
    // Blob base disjoint from it is disjoint from all of them. Portable source
    // has no implicit destination; an invalid declared root already carries
    // its own error, and has no layout to guard.
    let storage_root = match (&raw.storage, &settings.storage_root, root_mode) {
        (_, Some(root), _) => Some(root.clone()),
        (None, None, StorageRootMode::ConfigDirectoryDefault) => {
            Some(config_dir.to_string_lossy().into_owned())
        }
        _ => None,
    };

    let mut resources = BTreeMap::new();
    let mut dependencies = BTreeSet::new();
    let mut graph_query_digests: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    let mut graph_schema_digests: BTreeMap<String, String> = BTreeMap::new();
    let mut graph_embedding_providers: BTreeMap<String, String> = BTreeMap::new();
    let mut graph_external_blob_policies: BTreeMap<String, omnigraph::ExternalBlobPolicy> =
        BTreeMap::new();
    let mut embedding_provider_digests: BTreeMap<String, String> = BTreeMap::new();
    let mut embedding_providers: BTreeMap<String, EmbeddingProviderConfig> = BTreeMap::new();

    for (provider_name, profile) in &raw.providers.embedding {
        validate_id(
            "embedding provider name",
            &format!("providers.embedding.{provider_name}"),
            provider_name,
            &mut diagnostics,
        );
        let address = embedding_provider_address(provider_name);
        profile.validate(
            format!("providers.embedding.{provider_name}"),
            &mut diagnostics,
        );
        let digest = embedding_provider_digest(profile);
        embedding_provider_digests.insert(address.clone(), digest.clone());
        embedding_providers.insert(address.clone(), profile.clone());
        resources.insert(
            address.clone(),
            ResourceSummary {
                address,
                kind: "embedding_provider".to_string(),
                digest,
                path: None,
            },
        );
    }

    for (graph_id, graph) in &raw.graphs {
        // A declared graph the server would refuse to serve, or recorded state
        // would refuse to address, is refused before apply writes.
        if let Some(violation) = crate::graph_id::declared_graph_id_violation(graph_id) {
            diagnostics.push(Diagnostic::error(
                "invalid_resource_id",
                format!("graphs.{graph_id}"),
                format!("graph id `{graph_id}`: {violation}"),
            ));
        }
        let graph_address = graph_address(graph_id);
        let schema_address = schema_address(graph_id);
        graph_external_blob_policies.insert(
            graph_id.clone(),
            validate_external_blob_policy(
                graph_id,
                &graph.external_blobs,
                storage_root.as_deref(),
                &mut diagnostics,
            ),
        );
        dependencies.insert(Dependency {
            from: schema_address.clone(),
            to: graph_address.clone(),
        });
        if let Some(provider_ref) = graph.embedding_provider.as_deref() {
            match normalize_embedding_provider_target(provider_ref) {
                EmbeddingProviderTarget::Provider(provider_name) => {
                    let provider_address = embedding_provider_address(&provider_name);
                    if raw.providers.embedding.contains_key(&provider_name) {
                        dependencies.insert(Dependency {
                            from: graph_address.clone(),
                            to: provider_address.clone(),
                        });
                        graph_embedding_providers.insert(graph_id.clone(), provider_address);
                    } else {
                        diagnostics.push(Diagnostic::error(
                            "dangling_embedding_provider_reference",
                            format!("graphs.{graph_id}.embedding_provider"),
                            format!(
                                "graph references embedding provider `{provider_name}`, but no providers.embedding.{provider_name} profile is declared"
                            ),
                        ));
                    }
                }
                EmbeddingProviderTarget::WrongKind(kind) => diagnostics.push(Diagnostic::error(
                    "wrong_kind_reference",
                    format!("graphs.{graph_id}.embedding_provider"),
                    format!(
                        "embedding_provider expects a providers.embedding ref or bare provider name, got `{kind}`"
                    ),
                )),
            }
        }

        let schema_path = resolve_config_path(&config_dir, &graph.schema);
        let schema_readable = check_config_path(
            &config_dir,
            &graph.schema,
            &format!("graphs.{graph_id}.schema"),
            &mut diagnostics,
        );
        let schema_source = match if schema_readable {
            capture.read(&schema_path)
        } else {
            Err(std::io::Error::other("path refused"))
        } {
            Ok(source) => {
                let digest = sha256_hex(source.as_bytes());
                graph_schema_digests.insert(graph_id.clone(), digest.clone());
                resources.insert(
                    schema_address.clone(),
                    ResourceSummary {
                        address: schema_address.clone(),
                        kind: "schema".to_string(),
                        digest,
                        path: Some(display_path(&schema_path)),
                    },
                );
                Some(source)
            }
            Err(err) => {
                if schema_readable {
                    diagnostics.push(Diagnostic::error(
                        source_error_code(&err, "schema_file_missing"),
                        format!("graphs.{graph_id}.schema"),
                        format!(
                            "could not read schema file '{}': {err}",
                            schema_path.display()
                        ),
                    ));
                }
                None
            }
        };

        let catalog = schema_source.and_then(|source| match parse_schema(&source) {
            Ok(schema) => match build_catalog(&schema) {
                Ok(catalog) => Some(catalog),
                Err(err) => {
                    diagnostics.push(Diagnostic::error(
                        "schema_catalog_error",
                        format!("graphs.{graph_id}.schema"),
                        err.to_string(),
                    ));
                    None
                }
            },
            Err(err) => {
                diagnostics.push(Diagnostic::error(
                    "schema_parse_error",
                    format!("graphs.{graph_id}.schema"),
                    err.to_string(),
                ));
                None
            }
        });

        let graph_queries = resolve_query_decls(
            &config_dir,
            graph_id,
            &graph.queries,
            capture,
            &mut diagnostics,
        );
        for (query_name, query) in &graph_queries {
            validate_id(
                "query name",
                &format!("graphs.{graph_id}.queries.{query_name}"),
                query_name,
                &mut diagnostics,
            );
            let query_address = query_address(graph_id, query_name);
            dependencies.insert(Dependency {
                from: query_address.clone(),
                to: graph_address.clone(),
            });
            dependencies.insert(Dependency {
                from: query_address.clone(),
                to: schema_address.clone(),
            });

            if !check_config_path(
                &config_dir,
                &query.file,
                &format!("graphs.{graph_id}.queries.{query_name}.file"),
                &mut diagnostics,
            ) {
                continue;
            }
            let query_path = resolve_config_path(&config_dir, &query.file);
            let source = capture.read(&query_path);
            match source {
                Ok(source) => {
                    let digest = sha256_hex(source.as_bytes());
                    graph_query_digests
                        .entry(graph_id.clone())
                        .or_default()
                        .insert(query_name.clone(), digest.clone());
                    resources.insert(
                        query_address.clone(),
                        ResourceSummary {
                            address: query_address,
                            kind: "query".to_string(),
                            digest,
                            path: Some(display_path(&query_path)),
                        },
                    );
                    validate_query_source(
                        graph_id,
                        query_name,
                        &source,
                        catalog.as_ref(),
                        &mut diagnostics,
                    );
                }
                Err(err) => diagnostics.push(Diagnostic::error(
                    source_error_code(&err, "query_file_missing"),
                    format!("graphs.{graph_id}.queries.{query_name}.file"),
                    format!(
                        "could not read query file '{}': {err}",
                        query_path.display()
                    ),
                )),
            }
        }
    }

    for graph_id in raw.graphs.keys() {
        let embedding_provider = graph_embedding_providers.get(graph_id);
        let embedding_provider_digest =
            embedding_provider.and_then(|address| embedding_provider_digests.get(address));
        let digest = graph_digest_with_external_blob_policy(
            graph_id,
            graph_schema_digests.get(graph_id),
            graph_query_digests.get(graph_id),
            embedding_provider.map(String::as_str),
            embedding_provider_digest,
            graph_external_blob_policies
                .get(graph_id)
                .expect("every graph has a validated external Blob policy"),
        );
        resources.insert(
            graph_address(graph_id),
            ResourceSummary {
                address: graph_address(graph_id),
                kind: "graph".to_string(),
                digest,
                path: None,
            },
        );
    }

    let mut policy_bindings: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut policy_binding_owners: BTreeMap<String, String> = BTreeMap::new();
    for (policy_name, policy) in &raw.policies {
        validate_id(
            "policy name",
            &format!("policies.{policy_name}"),
            policy_name,
            &mut diagnostics,
        );
        if policy.applies_to.is_empty() {
            diagnostics.push(Diagnostic::error(
                "policy_missing_applies_to",
                format!("policies.{policy_name}.applies_to"),
                "policy.applies_to must name `cluster` or at least one graph",
            ));
        }

        let policy_address = policy_address(policy_name);
        let mut normalized_bindings: Vec<String> = Vec::new();
        let mut binds_cluster = false;
        let mut graph_binding = None;
        for (idx, target) in policy.applies_to.iter().enumerate() {
            match normalize_policy_target(target) {
                PolicyTarget::Cluster => {
                    binds_cluster = true;
                    normalized_bindings.push("cluster".to_string());
                }
                PolicyTarget::Graph(graph_id) => {
                    graph_binding.get_or_insert_with(|| graph_id.clone());
                    normalized_bindings.push(graph_address(&graph_id));
                    if raw.graphs.contains_key(&graph_id) {
                        dependencies.insert(Dependency {
                            from: policy_address.clone(),
                            to: graph_address(&graph_id),
                        });
                    } else if graph_id != omnigraph_compiler::CATALOGUE_SCOPE {
                        diagnostics.push(Diagnostic::error(
                            "dangling_graph_reference",
                            format!("policies.{policy_name}.applies_to[{idx}]"),
                            format!(
                                "policy references graph `{graph_id}`, but no graph with that id is declared"
                            ),
                        ));
                    }
                }
                PolicyTarget::WrongKind(kind) => diagnostics.push(Diagnostic::error(
                    "wrong_kind_reference",
                    format!("policies.{policy_name}.applies_to[{idx}]"),
                    format!("policy applies_to expects graph refs or `cluster`, got `{kind}`"),
                )),
            }
        }

        normalized_bindings.sort();
        normalized_bindings.dedup();

        let mixes_binding_kinds = binds_cluster && graph_binding.is_some();
        if mixes_binding_kinds {
            diagnostics.push(Diagnostic::error(
                "policy_mixed_binding_kinds",
                format!("policies.{policy_name}.applies_to"),
                "one policy bundle cannot bind both `cluster` and graph scopes; split server and graph rules into separate bundles",
            ));
        }
        for binding in &normalized_bindings {
            match policy_binding_owners.entry(binding.clone()) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(policy_name.clone());
                }
                std::collections::btree_map::Entry::Occupied(entry) => {
                    diagnostics.push(Diagnostic::error(
                        "duplicate_policy_binding",
                        format!("policies.{policy_name}.applies_to"),
                        format!(
                            "policy bundles `{}` and `{policy_name}` both bind `{binding}`; merge them or leave exactly one bundle for that scope",
                            entry.get()
                        ),
                    ));
                }
            }
        }

        if !check_config_path(
            &config_dir,
            &policy.file,
            &format!("policies.{policy_name}.file"),
            &mut diagnostics,
        ) {
            continue;
        }
        let policy_path = resolve_config_path(&config_dir, &policy.file);
        match capture.read(&policy_path) {
            Ok(source) => {
                resources.insert(
                    policy_address.clone(),
                    ResourceSummary {
                        address: policy_address.clone(),
                        kind: "policy".to_string(),
                        digest: sha256_hex(source.as_bytes()),
                        path: Some(display_path(&policy_path)),
                    },
                );
                let validation =
                    omnigraph_policy::PolicyConfig::from_source(&source).and_then(|_| {
                        match (binds_cluster, graph_binding.as_deref()) {
                            (true, None) => {
                                omnigraph_policy::PolicyEngine::load_cluster_from_source(&source)
                                    .map(|_| ())
                            }
                            (false, Some(graph_id)) => {
                                omnigraph_policy::PolicyEngine::load_graph_from_source(
                                    &source, graph_id,
                                )
                                .map(|_| ())
                            }
                            // Binding diagnostics above own the mixed/empty cases. Still parse the
                            // source strictly, but do not pretend one policy can have both runtime
                            // kinds or choose an arbitrary kind for an unbound bundle.
                            _ => Ok(()),
                        }
                    });
                if let Err(err) = validation {
                    diagnostics.push(Diagnostic::error(
                        "policy_invalid",
                        format!("policies.{policy_name}.file"),
                        format!("policy file '{}' is invalid: {err}", policy_path.display()),
                    ));
                }
            }
            Err(err) => diagnostics.push(Diagnostic::error(
                source_error_code(&err, "policy_file_missing"),
                format!("policies.{policy_name}.file"),
                format!(
                    "could not read policy file '{}': {err}",
                    policy_path.display()
                ),
            )),
        }
        policy_bindings.insert(policy_address, normalized_bindings);
    }

    let mut resource_digests = BTreeMap::new();
    let mut resource_list = Vec::new();
    for (address, resource) in resources {
        resource_digests.insert(address, resource.digest.clone());
        resource_list.push(resource);
    }
    let dependencies: Vec<_> = dependencies.into_iter().collect();
    let graphs = raw
        .graphs
        .keys()
        .map(|graph_id| DesiredGraph {
            id: graph_id.clone(),
            schema_digest: graph_schema_digests
                .get(graph_id)
                .cloned()
                .unwrap_or_default(),
            embedding_provider: graph_embedding_providers.get(graph_id).cloned(),
            external_blob_policy: graph_external_blob_policies
                .get(graph_id)
                .cloned()
                .expect("every graph has a validated external Blob policy"),
        })
        .collect();
    let config_digest = desired_config_digest(&raw, &resource_digests);

    LoadOutcome {
        desired: Some(DesiredCluster {
            config_dir: config_dir.clone(),
            config_digest,
            config_semantics: serde_json::to_string(&raw)
                .expect("raw cluster config must serialize deterministically"),
            storage_root: settings.storage_root.clone(),
            state_lock: settings.state_lock,
            graphs,
            resource_digests,
            resources: resource_list,
            dependencies,
            policy_bindings,
            embedding_providers,
        }),
        diagnostics,
        config_dir,
        config_file,
    }
}

pub(crate) fn validate_external_blob_policy(
    graph_id: &str,
    config: &ExternalBlobsConfig,
    storage_root: Option<&str>,
    diagnostics: &mut Vec<Diagnostic>,
) -> omnigraph::ExternalBlobPolicy {
    if config.allow.is_empty() {
        return omnigraph::ExternalBlobPolicy::Deny;
    }

    let mut bases = Vec::with_capacity(config.allow.len());
    let mut invalid = false;
    for (index, configured) in config.allow.iter().enumerate() {
        let path = format!("graphs.{graph_id}.external_blobs.allow[{index}].base");
        match omnigraph::ExternalBlobBase::new(&configured.base, configured.scope.into()) {
            Ok(base) => {
                if let Some(Err(conflict)) =
                    storage_root.map(|root| base.ensure_disjoint_from_storage_root(root))
                {
                    invalid = true;
                    diagnostics.push(Diagnostic::error(
                        storage_root_conflict_code(&conflict),
                        path,
                        conflict.to_string(),
                    ));
                } else {
                    bases.push(base);
                }
            }
            Err(error) => {
                invalid = true;
                diagnostics.push(Diagnostic::error(
                    "invalid_external_blob_base",
                    path,
                    error.to_string(),
                ));
            }
        }
    }
    if invalid {
        return omnigraph::ExternalBlobPolicy::Deny;
    }

    match omnigraph::ExternalBlobPolicy::allow(bases) {
        Ok(policy) => policy,
        Err(error) => {
            diagnostics.push(Diagnostic::error(
                "invalid_external_blob_policy",
                format!("graphs.{graph_id}.external_blobs.allow"),
                error.to_string(),
            ));
            omnigraph::ExternalBlobPolicy::Deny
        }
    }
}

pub(crate) fn storage_root_conflict_code(
    conflict: &omnigraph::StorageRootConflict,
) -> &'static str {
    match conflict {
        omnigraph::StorageRootConflict::Overlap { .. } => {
            "external_blob_base_overlaps_storage_root"
        }
        omnigraph::StorageRootConflict::UncomparableRoot { .. } => {
            "external_blob_storage_root_uncomparable"
        }
        omnigraph::StorageRootConflict::InvalidPolicy(_) => "invalid_external_blob_base",
    }
}

pub(crate) fn validate_query_source(
    graph_id: &str,
    query_name: &str,
    source: &str,
    catalog: Option<&omnigraph_compiler::catalog::Catalog>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let path = format!("graphs.{graph_id}.queries.{query_name}");
    let file = match parse_query(source) {
        Ok(file) => file,
        Err(err) => {
            let detail = err.diagnostic().cloned();
            diagnostics.push(
                Diagnostic::error("query_parse_error", path, err.to_string()).with_detail(detail),
            );
            return;
        }
    };
    let queries = match stored_declarations(file) {
        Ok(queries) => queries,
        Err(message) => {
            diagnostics.push(Diagnostic::error("query_parse_error", path, message));
            return;
        }
    };
    let Some(query_decl) = queries.iter().find(|q| q.name == query_name) else {
        diagnostics.push(Diagnostic::error(
            "query_key_mismatch",
            path,
            format!("no `query {query_name}` declaration found in the referenced .gq file"),
        ));
        return;
    };
    match catalog {
        Some(catalog) => {
            if let Err(err) = typecheck_query_decl(catalog, query_decl) {
                diagnostics.push(
                    Diagnostic::error("query_typecheck_error", path, err.to_string())
                        .with_detail(err.diagnostic().cloned()),
                );
            }
        }
        None => diagnostics.push(Diagnostic::warning(
            "query_typecheck_skipped",
            path,
            "query parsed, but type-check was skipped because the graph schema is invalid",
        )),
    }
}

fn stored_declarations(
    file: QueryFile,
) -> Result<Vec<omnigraph_compiler::query::file::QueryDecl>, String> {
    if !file.settings.is_empty() {
        return Err(omnigraph_compiler::settings::STORED_QUERY_CARRIES_NO_SETTINGS.to_string());
    }
    file.into_declarations()
}

/// Keys that existed in an unreleased development line and were removed.
///
/// `GraphConfig` is `deny_unknown_fields`, so a stale key already fails — but
/// with a raw serde message that reads like a typo. Name the removal instead,
/// so an operator carrying a development `cluster.yaml` is told what happened
/// and what to do.
pub(crate) fn removed_field_diagnostics(text: &str) -> Vec<Diagnostic> {
    let Ok(value) = yaml_serde::from_str::<yaml_serde::Value>(text) else {
        return Vec::new();
    };
    let Some(graphs) = value.get("graphs").and_then(|graphs| graphs.as_mapping()) else {
        return Vec::new();
    };
    graphs
        .iter()
        .filter_map(|(id, decl)| {
            let id = id.as_str()?;
            decl.as_mapping()?.get("streaming")?;
            Some(Diagnostic::error(
                "removed_streaming_declaration",
                format!("graphs.{id}.streaming"),
                "`streaming` was removed: the MemWAL firehose is gone and graphs no longer carry a stream profile. Delete this key. A graph written by a development build that had it must be exported with that build and rebuilt.".to_string(),
            ))
        })
        .collect()
}

pub(crate) fn future_field_diagnostics(text: &str) -> Vec<Diagnostic> {
    let Ok(value) = yaml_serde::from_str::<yaml_serde::Value>(text) else {
        return Vec::new();
    };
    let Some(mapping) = value.as_mapping() else {
        return Vec::new();
    };
    let future_fields = [
        "apply",
        "env_file",
        "pipelines",
        "embeddings",
        "ui",
        "aliases",
        "bindings",
    ];
    mapping
        .keys()
        .filter_map(|key| key.as_str())
        .filter(|key| future_fields.contains(key))
        .map(|key| {
            Diagnostic::error(
                "future_phase_field",
                key,
                format!("`{key}` is reserved for a later cluster-control phase"),
            )
        })
        .collect()
}

pub(crate) fn validate_id(kind: &str, path: &str, value: &str, diagnostics: &mut Vec<Diagnostic>) {
    let mut chars = value.chars();
    let valid = chars
        .next()
        .is_some_and(|ch| ch.is_ascii_alphabetic() || ch == '_')
        && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-');
    if !valid {
        diagnostics.push(Diagnostic::error(
            "invalid_resource_id",
            path,
            format!("{kind} `{value}` must start with a letter or `_` and contain only ASCII letters, digits, `_`, or `-`"),
        ));
    }
}

pub(crate) enum PolicyTarget {
    Cluster,
    Graph(String),
    WrongKind(String),
}

pub(crate) fn normalize_policy_target(value: &str) -> PolicyTarget {
    if value == "cluster" {
        PolicyTarget::Cluster
    } else if let Some(graph_id) = value.strip_prefix("graph.") {
        PolicyTarget::Graph(graph_id.to_string())
    } else if value.contains('.') {
        PolicyTarget::WrongKind(value.to_string())
    } else {
        PolicyTarget::Graph(value.to_string())
    }
}

pub(crate) enum EmbeddingProviderTarget {
    Provider(String),
    WrongKind(String),
}

pub(crate) fn normalize_embedding_provider_target(value: &str) -> EmbeddingProviderTarget {
    if let Some(name) = value.strip_prefix("provider.embedding.") {
        EmbeddingProviderTarget::Provider(name.to_string())
    } else if value.contains('.') {
        EmbeddingProviderTarget::WrongKind(value.to_string())
    } else {
        EmbeddingProviderTarget::Provider(value.to_string())
    }
}

pub(crate) fn graph_address(graph_id: &str) -> String {
    format!("graph.{graph_id}")
}

pub(crate) fn schema_address(graph_id: &str) -> String {
    format!("schema.{graph_id}")
}

pub(crate) fn query_address(graph_id: &str, query_name: &str) -> String {
    format!("query.{graph_id}.{query_name}")
}

pub(crate) fn policy_address(policy_name: &str) -> String {
    format!("policy.{policy_name}")
}

pub(crate) fn embedding_provider_address(provider_name: &str) -> String {
    format!("provider.embedding.{provider_name}")
}

pub(crate) fn resolve_config_path(config_dir: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        config_dir.join(path)
    }
}

/// Refuse a relative declared path that leaves the configuration directory
/// through a `..` segment or reaches its target through a symbolic link. A
/// bundle is one directory of files read exactly as declared; either shape
/// makes what gets applied depend on something outside it. The diagnostic
/// names the setting that declared the path. Absolute paths stay accepted
/// as before, `..` segments and symbolic links included: they were never
/// confined to the bundle. Returns whether the path may be read.
pub(crate) fn check_config_path(
    config_dir: &Path,
    declared: &Path,
    setting: &str,
    diagnostics: &mut Vec<Diagnostic>,
) -> bool {
    if declared.is_absolute() {
        return true;
    }
    if declared
        .components()
        .any(|component| matches!(component, std::path::Component::ParentDir))
    {
        diagnostics.push(Diagnostic::error(
            "config_path_escape",
            setting.to_string(),
            format!(
                "path '{}' contains a `..` segment; declare paths inside the configuration directory",
                declared.display()
            ),
        ));
        return false;
    }
    let mut current = config_dir.to_path_buf();
    for component in declared.components() {
        current.push(component);
        if fs::symlink_metadata(&current).is_ok_and(|meta| meta.file_type().is_symlink()) {
            diagnostics.push(Diagnostic::error(
                "config_path_symlink",
                setting.to_string(),
                format!(
                    "path '{}' crosses a symbolic link at '{}'; declare the target directly",
                    declared.display(),
                    current.display()
                ),
            ));
            return false;
        }
    }
    true
}
