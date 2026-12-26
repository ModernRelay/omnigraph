//! Applied cluster queries, policy tooling, and graph registry access.

use std::collections::BTreeMap;
use std::io::Write;

use color_eyre::eyre::{Result, bail};
use omnigraph_cluster::{ServingGraph, ServingQuery};
use omnigraph_server::queries::{QueryRegistry, RegistrySpec, check};
use omnigraph_server::{PolicyEngine, PolicyRequest, PolicyTestConfig};

use crate::app::Completion;
use crate::client::GraphClient;
use crate::helpers::graph_resource_id_for_selection;
use crate::operator;
use crate::targets::TargetBinding;

mod args;
mod output;

pub(crate) use args::{GraphsCommand, PolicyCommand, QueriesCommand};
use output::{
    QueriesIssue, QueriesListItem, QueriesListOutput, QueriesParam, QueriesValidateOutput,
};

/// Captured target and explicit graph filter for applied control tools.
#[derive(Clone, Copy)]
pub(crate) struct ControlScope<'a> {
    pub(crate) operator: &'a operator::InvocationConfig,
    pub(crate) target: &'a crate::targets::ResolvedTarget,
    pub(crate) graph: Option<&'a str>,
}

pub(crate) async fn run_queries(
    command: QueriesCommand,
    scope: ControlScope<'_>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<Completion> {
    // A server answers for one graph: `--json` prints the route's body.
    if let (
        QueriesCommand::List { json },
        TargetBinding::Server { .. } | TargetBinding::Managed(_),
    ) = (&command, &scope.target.binding)
    {
        let client =
            GraphClient::from_target(scope.operator, scope.target, scope.graph, None, stderr)
                .await?;
        let catalog = client.list_queries().await?;
        output::write_queries_catalog(&catalog, *json, stdout)?;
        return Ok(Completion::success());
    }
    crate::scope::direct_root_uri(scope.target)?;
    let binding = crate::scope::capture_storage_binding(scope.target)?;
    match command {
        QueriesCommand::Validate { json } => {
            return execute_queries_validate(&binding, scope.graph, json, stdout).await;
        }
        QueriesCommand::List { json } => {
            execute_queries_list(&binding, scope.graph, json, stdout).await?;
        }
    }
    Ok(Completion::success())
}

pub(crate) async fn run_policy(
    command: PolicyCommand,
    scope: ControlScope<'_>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<Completion> {
    let cluster = crate::scope::direct_root_uri(scope.target)?;
    let binding = crate::scope::capture_storage_binding(scope.target)?;
    let graph = scope.graph;
    let graph_id = match graph {
        Some(id) => graph_resource_id_for_selection(Some(id), ""),
        None => graph_resource_id_for_selection(None, "default"),
    };
    let snapshot = read_serving_snapshot_or_report(&binding).await?;
    let bundles = PolicyBundles::select(cluster, &snapshot, graph)?;
    match command {
        PolicyCommand::Validate {} => {
            if bundles.graph.is_none() && bundles.cluster.is_none() {
                bail!("{}", bundles.missing_any());
            }
            if let Some(bundle) = bundles.graph {
                let engine = PolicyEngine::load_graph_from_source(&bundle.source, &graph_id)?;
                write_policy_valid(bundle, &engine, stdout)?;
                // The catalogue has no branches, even when it shares a bundle
                // with a graph that does.
                let has_branches = policy_graphs(bundle).any(|id| {
                    id != omnigraph::catalogue::CATALOGUE_SCOPE && graph.is_none_or(|g| g == id)
                });
                if has_branches {
                    for warning in engine.implicit_transfer_scopes() {
                        writeln!(stderr, "warning: {warning}")?;
                    }
                    for batch in engine.indirect_reads_by_actor() {
                        match batch {
                            Ok(findings) => {
                                for finding in findings {
                                    writeln!(stderr, "warning: {finding}")?;
                                }
                            }
                            Err(error) => writeln!(
                                stderr,
                                "warning: could not check for indirect reads ({error})"
                            )?,
                        }
                    }
                }
            }
            if let Some(bundle) = bundles.cluster {
                let engine = PolicyEngine::load_cluster_from_source(&bundle.source)?;
                write_policy_valid(bundle, &engine, stdout)?;
                match engine
                    .escalations()
                    .and_then(|edits| engine.infrastructure_trust().map(|trust| (edits, trust)))
                {
                    Ok((edits, trust)) => {
                        for finding in edits {
                            writeln!(stderr, "info: {finding}")?;
                        }
                        for finding in trust {
                            writeln!(stderr, "info: {finding}")?;
                        }
                    }
                    Err(error) => writeln!(
                        stderr,
                        "warning: could not check administrative grants ({error})"
                    )?,
                }
            }
        }
        PolicyCommand::Test { tests } => {
            let tests = PolicyTestConfig::load(&tests)?;
            // Each case runs against the bundle that owns its action, as a
            // server asks that bundle for the request.
            let (graph_cases, cluster_cases): (Vec<_>, Vec<_>) = tests
                .cases
                .iter()
                .cloned()
                .partition(|case| scope_of(case.action) == PolicyScope::Graph);
            let mut failures = Vec::new();
            for (scope, cases) in [
                (PolicyScope::Graph, graph_cases),
                (PolicyScope::Cluster, cluster_cases),
            ] {
                if cases.is_empty() {
                    continue;
                }
                let engine = bundles.engine(scope, &graph_id)?;
                let subset = PolicyTestConfig {
                    version: tests.version,
                    cases,
                };
                if let Err(error) = engine.run_tests(&subset) {
                    failures.push(error.to_string());
                }
            }
            if !failures.is_empty() {
                bail!("{}", failures.join("\n"));
            }
            writeln!(stdout, "policy tests passed: {} cases", tests.cases.len())?;
        }
        PolicyCommand::Explain {
            actor,
            action,
            branch,
            target_branch,
        } => {
            let engine = bundles.engine(scope_of(action), &graph_id)?;
            let request = PolicyRequest {
                action,
                branch,
                target_branch,
            };
            let decision = engine.authorize(&actor, &request)?;
            output::write_policy_explain(&decision, &actor, &request, stdout)?;
        }
    }
    Ok(Completion::success())
}

fn write_policy_valid(
    bundle: &omnigraph_cluster::ServingPolicy,
    engine: &PolicyEngine,
    stdout: &mut dyn Write,
) -> Result<()> {
    writeln!(
        stdout,
        "policy valid: bundle '{}' [{} actors]",
        bundle.name,
        engine.known_actor_count()
    )?;
    Ok(())
}

pub(crate) async fn run_graphs(
    command: GraphsCommand,
    scope: ControlScope<'_>,

    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<Completion> {
    match command {
        GraphsCommand::List { json, discovery } => {
            let client =
                GraphClient::registry_from_target(scope.operator, scope.target, stderr).await?;
            if discovery {
                let payload = client.discover_graphs().await?;
                output::write_graphs_discovery(&payload, json, stdout)?;
                return Ok(Completion::success());
            }
            let payload = client.list_graphs().await?;
            output::write_graphs_list(&payload, json, stdout)?;
        }
    }
    Ok(Completion::success())
}

/// Read a cluster's serving snapshot for a control-plane tooling command,
/// flattening the readiness `Diagnostic` list into one loud error. The single
/// snapshot entry point for `policy`/`queries` so the not-servable message stays
/// identical across them.
async fn read_serving_snapshot_or_report(
    binding: &omnigraph::storage::CapturedStorageBinding,
) -> Result<omnigraph_cluster::ServingSnapshot> {
    omnigraph_cluster::read_serving_snapshot_with_binding(binding)
        .await
        .map_err(|diagnostics| not_servable(binding, &diagnostics))
}

/// The one loud error for a cluster the serving snapshot reader refused:
/// every readiness diagnostic, under the redacted root.
pub(crate) fn not_servable(
    binding: &omnigraph::storage::CapturedStorageBinding,
    diagnostics: &[omnigraph_cluster::Diagnostic],
) -> color_eyre::Report {
    color_eyre::eyre::eyre!(
        "cluster `{}` is not servable:\n  {}",
        omnigraph::storage::redacted_storage_uri(binding.uri()),
        diagnostics
            .iter()
            .map(|d| d.message.clone())
            .collect::<Vec<_>>()
            .join("\n  ")
    )
}

/// The scope whose bundle answers an action: the graph's bundle for a graph
/// action, the `cluster` bundle for `graph_list` and cluster actions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PolicyScope {
    Graph,
    Cluster,
}

fn scope_of(action: omnigraph_policy::PolicyAction) -> PolicyScope {
    match action.resource_kind() {
        omnigraph_policy::PolicyResourceKind::Graph => PolicyScope::Graph,
        omnigraph_policy::PolicyResourceKind::Server
        | omnigraph_policy::PolicyResourceKind::Cluster => PolicyScope::Cluster,
    }
}

fn policy_graphs(bundle: &omnigraph_cluster::ServingPolicy) -> impl Iterator<Item = &str> {
    bundle
        .applies_to
        .iter()
        .filter_map(|s| s.strip_prefix("graph."))
}

/// The applied bundles a policy command can consult, selected through the
/// serving snapshot as serving selects them: at most one bundle per graph and
/// one bound to `cluster`. There is no fallback between the two scopes.
struct PolicyBundles<'p> {
    cluster_uri: &'p str,
    graph_id: Option<&'p str>,
    graph: Option<&'p omnigraph_cluster::ServingPolicy>,
    cluster: Option<&'p omnigraph_cluster::ServingPolicy>,
}

impl<'p> PolicyBundles<'p> {
    /// With `--graph`, the graph's bundle is the one the cluster's binding
    /// rule selects for it, as serving and a direct write select it; without
    /// it, the sole graph-bound bundle when exactly one exists. The rule
    /// already refused a ledger binding one scope twice.
    fn select(
        cluster_uri: &'p str,
        snapshot: &'p omnigraph_cluster::ServingSnapshot,
        graph_id: Option<&'p str>,
    ) -> Result<Self> {
        let graph = match graph_id {
            Some(id) => snapshot.graph_policy(id),
            None => {
                let graph_bound: Vec<&omnigraph_cluster::ServingPolicy> = snapshot
                    .policies
                    .iter()
                    .filter(|p| policy_graphs(p).next().is_some())
                    .collect();
                match graph_bound.as_slice() {
                    [] => None,
                    [only] => Some(*only),
                    many => bail!(
                        "cluster `{cluster_uri}` has {} graph policy bundles ([{}]); pass --graph <id> to select one",
                        many.len(),
                        many.iter()
                            .map(|p| p.name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                }
            }
        };
        Ok(Self {
            cluster_uri,
            graph_id,
            graph,
            cluster: snapshot.cluster_policy(),
        })
    }

    /// Compile the bundle that answers `scope`, as its own kind.
    fn engine(&self, scope: PolicyScope, graph_label: &str) -> Result<PolicyEngine> {
        let cluster_uri = self.cluster_uri;
        match scope {
            PolicyScope::Graph => match self.graph {
                Some(bundle) => Ok(PolicyEngine::load_graph_from_source(
                    &bundle.source,
                    graph_label,
                )?),
                None => match self.graph_id {
                    Some(id) => {
                        bail!("cluster `{cluster_uri}` has no policy bundle bound to graph `{id}`")
                    }
                    None => bail!(
                        "cluster `{cluster_uri}` has no graph policy bundle; graph actions need one"
                    ),
                },
            },
            PolicyScope::Cluster => match self.cluster {
                Some(bundle) => Ok(PolicyEngine::load_cluster_from_source(&bundle.source)?),
                None => bail!(
                    "cluster `{cluster_uri}` has no policy bundle bound to the cluster scope; \
                     `graph_list` and cluster management actions are answered only by that bundle"
                ),
            },
        }
    }

    /// The refusal when neither scope has a bundle.
    fn missing_any(&self) -> String {
        let cluster_uri = self.cluster_uri;
        match self.graph_id {
            Some(id) => format!(
                "cluster `{cluster_uri}` has no policy bundle bound to graph `{id}` \
                 (or to the cluster scope)"
            ),
            None => format!("cluster `{cluster_uri}` has no applied policy bundles"),
        }
    }
}

/// A registry keys queries by name within one graph. Select the applied graphs
/// first so a graph with no queries remains distinct from an unknown graph.
fn query_specs_by_graph<'a>(
    graphs: &'a [ServingGraph],
    queries: Vec<ServingQuery>,
    graph: Option<&str>,
    cluster: &str,
) -> Result<impl Iterator<Item = (&'a ServingGraph, Vec<RegistrySpec>)>> {
    let mut selected: BTreeMap<_, _> = graphs
        .iter()
        .filter(|g| graph.is_none_or(|id| g.graph_id == id))
        .map(|g| (g.graph_id.as_str(), (g, Vec::new())))
        .collect();
    if let Some(id) = graph
        && selected.is_empty()
    {
        let cluster = omnigraph::storage::redacted_storage_uri(cluster);
        bail!("graph `{id}` is not applied in cluster `{cluster}`");
    }
    for query in queries {
        let Some((_, specs)) = selected.get_mut(query.graph_id.as_str()) else {
            continue;
        };
        specs.push(RegistrySpec {
            name: query.name,
            source: query.source,
            expose: false,
            tool_name: None,
        });
    }
    Ok(selected.into_values())
}

/// The registry's queries that fail to parse, each a breakage with its
/// refusal.
fn unavailable_issues(registry: &QueryRegistry) -> Vec<QueriesIssue> {
    registry
        .unavailable()
        .map(|unavailable| QueriesIssue {
            query: unavailable.name.clone(),
            message: unavailable.message.clone(),
            diagnostic: unavailable
                .diagnostic
                .as_ref()
                .map(omnigraph_api_types::DiagnosticOutput::from),
        })
        .collect()
}

fn registry_load_issues(errors: Vec<omnigraph_server::queries::LoadError>) -> Vec<QueriesIssue> {
    errors
        .into_iter()
        .map(|error| QueriesIssue {
            query: error.query.unwrap_or_else(|| "<registry>".to_string()),
            message: error.message,
            diagnostic: error
                .diagnostic
                .as_deref()
                .map(omnigraph_api_types::DiagnosticOutput::from),
        })
        .collect()
}

/// `queries validate --target NAME`: type-check every stored query
/// in the cluster catalog against its graph's applied schema. Both the registry
/// and the schemas come from the cluster serving snapshot — no omnigraph.yaml.
/// With `--graph`, scope to a single graph.
pub(crate) async fn execute_queries_validate(
    binding: &omnigraph::storage::CapturedStorageBinding,
    graph: Option<&str>,
    json: bool,
    stdout: &mut dyn Write,
) -> Result<Completion> {
    let snapshot = read_serving_snapshot_or_report(binding).await?;

    let mut breakages = Vec::new();
    let mut warnings = Vec::new();
    let mut total = 0usize;
    for (serving_graph, specs) in
        query_specs_by_graph(&snapshot.graphs, snapshot.queries, graph, binding.uri())?
    {
        let registry = match QueryRegistry::from_specs_per_query(specs) {
            Ok(registry) => registry,
            Err(errors) => {
                breakages.extend(registry_load_issues(errors));
                continue;
            }
        };
        total += registry.unavailable().count();
        breakages.extend(unavailable_issues(&registry));
        let graph_binding = binding.for_uri(&serving_graph.root.to_string_lossy())?;
        let db = crate::admission::open_read_only_with_binding(
            &graph_binding,
            None,
            snapshot.state_cas.as_deref(),
        )
        .await?;
        let report = check(&registry, &db.catalog());
        total += registry.len();
        for b in &report.breakages {
            breakages.push(QueriesIssue {
                query: b.query.clone(),
                message: b.message.clone(),
                diagnostic: b
                    .diagnostic
                    .as_ref()
                    .map(omnigraph_api_types::DiagnosticOutput::from),
            });
        }
        for w in &report.warnings {
            warnings.push(QueriesIssue {
                query: w.query.clone(),
                message: w.message.clone(),
                diagnostic: None,
            });
        }
    }
    let has_breakages = !breakages.is_empty();
    let output = QueriesValidateOutput {
        ok: !has_breakages,
        breakages,
        warnings,
    };

    output::write_queries_validate(&output, total, json, stdout)?;

    if has_breakages {
        stdout.flush()?;
        return Ok(Completion::exit(1));
    }
    Ok(Completion::success())
}

/// `queries list --target ROOT`: list the catalog's stored queries.
/// With `--graph`, scope to one graph. A server target never reaches this.
pub(crate) async fn execute_queries_list(
    binding: &omnigraph::storage::CapturedStorageBinding,
    graph: Option<&str>,
    json: bool,
    stdout: &mut dyn Write,
) -> Result<()> {
    let snapshot = read_serving_snapshot_or_report(binding).await?;
    let mut queries = Vec::new();
    let mut unavailable = Vec::new();
    for (serving_graph, specs) in
        query_specs_by_graph(&snapshot.graphs, snapshot.queries, graph, binding.uri())?
    {
        let graph_id = &serving_graph.graph_id;
        let registry = QueryRegistry::from_specs_per_query(specs).map_err(|errors| {
            color_eyre::eyre::eyre!(
                "stored-query registry for graph `{graph_id}` failed to load:\n  {}",
                errors
                    .iter()
                    .map(|e| e.to_string())
                    .collect::<Vec<_>>()
                    .join("\n  ")
            )
        })?;

        unavailable.extend(registry.unavailable().map(|q| output::UnavailableEntry {
            graph_id: graph_id.clone(),
            query: omnigraph_server::api::unavailable_query_output(q),
        }));
        queries.extend(registry.iter().map(|q| {
            QueriesListItem {
                graph_id: graph_id.clone(),
                name: q.name.clone(),
                mcp_expose: q.expose,
                tool_name: q.tool_name.clone(),
                mutation: q.is_mutation(),
                description: q.decl.description.clone(),
                instruction: q.decl.instruction.clone(),
                params: q
                    .decl
                    .params
                    .iter()
                    .map(|p| QueriesParam {
                        name: p.name.clone(),
                        type_name: p.type_name.clone(),
                        nullable: p.nullable,
                        default: p.default.as_ref().map(omnigraph_api_types::literal_json),
                    })
                    .collect(),
            }
        }));
    }

    output::write_queries_list(
        &QueriesListOutput {
            queries,
            unavailable,
        },
        json,
        stdout,
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_query_parse_failures_keep_diagnostics_in_validation_output() {
        let graph = |id: &str| ServingGraph {
            graph_id: id.to_string(),
            root: Default::default(),
            embedding: None,
            external_blob_policy: omnigraph::ExternalBlobPolicy::Deny,
        };
        let graphs = [graph("g"), graph("other")];
        let queries = vec![ServingQuery {
            graph_id: "g".to_string(),
            name: "broken".to_string(),
            source: "query broken { match { $p: Person } return { $p.name } }".to_string(),
        }];
        let mut registries = query_specs_by_graph(&graphs, queries, None, "cluster")
            .unwrap()
            .map(|(_, specs)| QueryRegistry::from_specs_per_query(specs));
        let registry = registries.next().unwrap().unwrap();
        assert!(registry.lookup("broken").is_none());
        let output = QueriesValidateOutput {
            ok: false,
            breakages: unavailable_issues(&registry),
            warnings: Vec::new(),
        };
        let json = serde_json::to_value(output).unwrap();
        let error = &json["breakages"][0];
        assert_eq!(error["query"], "broken");
        assert_eq!(error["diagnostic"]["code"], "Q002");
        assert_eq!(error["diagnostic"]["position"]["byte"], 12);
        assert_eq!(
            error["diagnostic"]["suggestion"]["edits"][0]["replacement"],
            "()"
        );
        assert!(registries.next().unwrap().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cluster_storage_errors_redact_uri_credentials() {
        let secret = "TOPSECRET-CLI-SAS";
        let cluster = format!("az://omnigraph/clusters/company-brain?sv=2026-01-01&sig={secret}");
        let error = omnigraph::storage::CapturedStorageBinding::capture(
            &cluster,
            &omnigraph::storage::StorageDestination::Azure {
                account_name: "testaccount".into(),
                endpoint: None,
                emulator: false,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(!error.contains(secret));
        assert!(error.contains("az://omnigraph/clusters/company-brain"));
        assert!(error.contains("query redacted"));
    }
}
