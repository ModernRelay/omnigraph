//! `check`: a scenario's fixture without its data, then its workload, on a
//! temporary graph. The proof that a catalog entry parses, compiles, plans
//! and executes before any fixture is built or any machine is launched.
//! `check --sources`: every `load csv` source of the scenario probed by the
//! engine under the policy its load runs under, no row loaded.
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use omnigraph::ExternalSourceProbe;
use omnigraph::db::Omnigraph;
use omnigraph_compiler::settings::Engine;
use omnigraph_gqt_core::{Case, PlainHost, branch_case, case_session, execute_steps};

use crate::gqt_case::{DatasetRecipe, PlannedGqt};

/// What `check` found for one point of a scenario.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PointCheck {
    /// Every step of the fixture, minus its loads, and of the workload ran;
    /// `steps` is the workload's step count.
    Ok { steps: usize },
    /// A registered fixture: its graph lives in a bundle, so there is no
    /// schema to build an empty graph from.
    Skipped { reason: String },
    /// A parse, build or step failure; `detail` names the step and the error;
    /// `steps` is the workload's step count, 0 when the workload did not
    /// parse, so a fixture failure still says what would have run.
    Failed { steps: usize, detail: String },
}

/// `plan`'s fixture without its seed rows and loads (the schema, the declared
/// branches with their recipes, its steps minus every `load csv`) in a
/// temporary directory, then its workload on it, loads included, the data
/// expectations of both relaxed; each case within its own `timeout_ms`.
/// Nothing is cached, recorded or kept. A step whose success needs the seed
/// (an edge between seeded nodes, an `error:` the data causes, a `bind` on
/// a write that matches nothing) fails here and is the run's to prove.
pub async fn check_point(plan: &PlannedGqt) -> PointCheck {
    let (mut fixture, fixture_stem) = match &plan.dataset {
        DatasetRecipe::Gqt { source } => match source.parse() {
            Ok(case) if case.fixture.is_some() => (case, source.stem.as_str()),
            Ok(_) => {
                return PointCheck::Failed {
                    steps: 0,
                    detail: "fixture: no `--- schema` section".into(),
                };
            }
            Err(e) => {
                return PointCheck::Failed {
                    steps: 0,
                    detail: format!("fixture: {e}"),
                };
            }
        },
        DatasetRecipe::Registered { .. } => {
            return PointCheck::Skipped {
                reason: "a registered fixture carries its graph in a bundle, so there is no schema to build an empty graph from".into(),
            };
        }
    };
    let mut workload = match plan.queries.parse() {
        Ok(case) => case,
        Err(e) => {
            return PointCheck::Failed {
                steps: 0,
                detail: format!("workload: {e}"),
            };
        }
    };
    let steps = workload.steps().len();
    let run = Box::pin(run_without_data(
        &mut fixture,
        fixture_stem,
        &mut workload,
        &plan.queries.stem,
    ));
    match run.await {
        Ok(()) => PointCheck::Ok { steps },
        Err(detail) => PointCheck::Failed { steps, detail },
    }
}

async fn run_without_data(
    fixture: &mut Case,
    fixture_stem: &str,
    workload: &mut Case,
    workload_stem: &str,
) -> Result<(), String> {
    let directory = tempfile::tempdir().map_err(|e| format!("temporary directory: {e}"))?;
    let sources = directory.path().join("sources");
    std::fs::create_dir(&sources).map_err(|e| format!("temporary directory: {e}"))?;
    let graph = directory.path().join("graph");
    let uri = graph.to_str().ok_or("temporary path is not UTF-8")?;
    fixture.drop_loads();
    fixture.relax_data_expectations();
    workload.materialize_csv_fixtures(&sources)?;
    workload.relax_data_expectations();
    let needs_indices = fixture.needs_indices || workload.needs_indices;
    let declared = fixture
        .fixture
        .as_ref()
        .ok_or("fixture: no `--- schema` section")?;
    let fixture_timeout = Duration::from_millis(fixture.runner.timeout_ms);
    let build = async {
        let db = Omnigraph::init(uri, &declared.schema)
            .await
            .map_err(|e| format!("fixture: schema: {e}"))?;
        let session = case_session(db, fixture, Engine::V2).map_err(|e| format!("fixture: {e}"))?;
        branch_case(&session, declared, needs_indices)
            .await
            .map_err(|e| format!("fixture: {e}"))?;
        execute_steps(
            fixture,
            Path::new(fixture_stem),
            false,
            session,
            uri,
            None,
            &PlainHost,
            &(),
        )
        .await
        .map_err(|e| format!("fixture {e}"))
    };
    let session = tokio::time::timeout(fixture_timeout, Box::pin(build))
        .await
        .map_err(|_| {
            format!(
                "fixture: the case's timeout_ms {} elapsed",
                fixture_timeout.as_millis()
            )
        })??;
    drop(session);
    let db = Omnigraph::open(uri)
        .await
        .map_err(|e| format!("reopen: {e}"))?;
    let db = match &workload.external_blob_policy {
        Some(policy) => db
            .with_external_blob_policy(policy.clone())
            .map_err(|e| format!("csv fixture policy: {e}"))?,
        None => db,
    };
    let session = case_session(db, workload, Engine::V2)?;
    let timeout = Duration::from_millis(workload.runner.timeout_ms);
    let run = execute_steps(
        workload,
        Path::new(workload_stem),
        false,
        session,
        uri,
        None,
        &PlainHost,
        &(),
    );
    match tokio::time::timeout(timeout, run).await {
        Ok(result) => result.map(drop),
        Err(_) => Err(format!(
            "the case's timeout_ms {} elapsed",
            timeout.as_millis()
        )),
    }
}

/// One distinct `load csv` source of a selection under `check --sources`:
/// `ok` with the object's size and whether a version id was seen, `denied`,
/// `missing` or `error` with the engine's text, and the scenarios that load
/// it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct SourceCheck {
    pub uri: String,
    pub status: &'static str,
    pub detail: String,
    pub scenarios: Vec<String>,
}

/// The `load csv` sources of a selection, probed once each across its
/// scenarios by [`Omnigraph::probe_external_source`] on a graph of the
/// fixture's schema in a temporary directory, each URI under the policy its
/// load runs under; no row is loaded. A URI of the fixture's steps reads
/// under the fixture's own `source_policy`, installed as the fixture build
/// installs it, within the fixture's `timeout_ms`. A URI of the workload's
/// steps reads as the run's product binary authorizes a `load csv` of its
/// own ([`workload_source_policy`]): a `file://` source under one base, its
/// own directory, and any other scheme under the graph's default `Deny`;
/// within the workload's `timeout_ms`. A `--- csv` section is staged by the
/// runner and is no source. A registered fixture has no schema for the
/// probe's graph, so its workload's URIs are an `Error` naming that. A
/// scenario fails to list its sources when a case does not parse, the
/// fixture has no `--- schema`, or the engine refuses the fixture's source
/// policy (a `file://` directory that does not exist among them, as the
/// fixture build refuses it).
#[derive(Debug, Default)]
pub struct SourceProbes {
    known: BTreeMap<String, ExternalSourceProbe>,
    loaders: BTreeMap<String, Vec<String>>,
}

impl SourceProbes {
    /// Probe the sources of scenario `id`'s `plan` ([`probe_point_sources`]),
    /// a URI already probed keeping its verdict; `Err` is the scenario's
    /// failure to list them.
    pub async fn probe_point(&mut self, id: &str, plan: &PlannedGqt) -> Result<(), String> {
        for (uri, verdict) in probe_point_sources(plan, &self.known).await? {
            self.known.entry(uri.clone()).or_insert(verdict);
            self.loaders.entry(uri).or_default().push(id.to_string());
        }
        Ok(())
    }

    /// One row per distinct URI, sorted by URI.
    pub fn rows(mut self) -> Vec<SourceCheck> {
        self.known
            .iter()
            .map(|(uri, verdict)| {
                let (status, detail) = match verdict {
                    ExternalSourceProbe::Readable { size, versioned } => (
                        "ok",
                        format!(
                            "{size} bytes, {}",
                            if *versioned {
                                "version id seen"
                            } else {
                                "no version id"
                            }
                        ),
                    ),
                    ExternalSourceProbe::Denied(text) => ("denied", text.clone()),
                    ExternalSourceProbe::Missing(text) => ("missing", text.clone()),
                    ExternalSourceProbe::Error(text) => ("error", text.clone()),
                };
                SourceCheck {
                    uri: uri.clone(),
                    status,
                    detail,
                    scenarios: self.loaders.remove(uri).unwrap_or_default(),
                }
            })
            .collect()
    }
}

/// Every `load csv` URI of `plan`'s fixture and workload, in step order and
/// once each, with its verdict as [`SourceProbes`] says; a URI in `known`
/// keeps its verdict.
async fn probe_point_sources(
    plan: &PlannedGqt,
    known: &BTreeMap<String, ExternalSourceProbe>,
) -> Result<Vec<(String, ExternalSourceProbe)>, String> {
    let workload = plan.queries.parse().map_err(|e| format!("workload: {e}"))?;
    let fixture = match &plan.dataset {
        DatasetRecipe::Gqt { source } => source.parse().map_err(|e| format!("fixture: {e}"))?,
        DatasetRecipe::Registered { .. } => {
            return Ok(distinct_sources(&[&workload])
                .into_iter()
                .map(|uri| {
                    let verdict = known.get(&uri).cloned().unwrap_or_else(|| {
                        ExternalSourceProbe::Error(
                            "a registered fixture carries its graph in a bundle, so there is no schema for a probe graph and a workload's `load csv` source is not probed".into(),
                        )
                    });
                    (uri, verdict)
                })
                .collect());
        }
    };
    let declared = fixture
        .fixture
        .as_ref()
        .ok_or("fixture: no `--- schema` section")?;
    let fixture_uris = distinct_sources(&[&fixture]);
    let workload_uris: Vec<String> = distinct_sources(&[&workload])
        .into_iter()
        .filter(|uri| !fixture_uris.contains(uri))
        .collect();
    if fixture_uris
        .iter()
        .chain(&workload_uris)
        .all(|uri| known.contains_key(uri))
    {
        return Ok(fixture_uris
            .into_iter()
            .chain(workload_uris)
            .map(|uri| {
                let verdict = known[&uri].clone();
                (uri, verdict)
            })
            .collect());
    }
    let policy = fixture
        .source_policy()
        .map_err(|e| format!("fixture source policy: {e}"))?;
    let directory = tempfile::tempdir().map_err(|e| format!("temporary directory: {e}"))?;
    let graph = directory.path().join("graph");
    let uri = graph.to_str().ok_or("temporary path is not UTF-8")?;
    let db = Omnigraph::init(uri, &declared.schema)
        .await
        .map_err(|e| format!("fixture: schema: {e}"))?;
    let db = match policy {
        Some(policy) => db
            .with_external_blob_policy(policy)
            .map_err(|e| format!("fixture source policy: {e}"))?,
        None => db,
    };
    let timeout = Duration::from_millis(fixture.runner.timeout_ms);
    let mut verdicts = Vec::with_capacity(fixture_uris.len() + workload_uris.len());
    for source in fixture_uris {
        let verdict = match known.get(&source) {
            Some(verdict) => verdict.clone(),
            None => probe_within(&db, &source, timeout).await,
        };
        verdicts.push((source, verdict));
    }
    drop(db);
    let timeout = Duration::from_millis(workload.runner.timeout_ms);
    for source in workload_uris {
        let verdict = match known.get(&source) {
            Some(verdict) => verdict.clone(),
            None => match workload_source_policy(&source) {
                Err(verdict) => verdict,
                Ok(policy) => {
                    let db = Omnigraph::open(uri)
                        .await
                        .map_err(|e| format!("reopen: {e}"))?;
                    let db = match policy {
                        Some(policy) => db
                            .with_external_blob_policy(policy)
                            .map_err(|e| format!("workload source policy: {e}"))?,
                        None => db,
                    };
                    probe_within(&db, &source, timeout).await
                }
            },
        };
        verdicts.push((source, verdict));
    }
    Ok(verdicts)
}

/// One URI under `db`'s policy, within `timeout`.
async fn probe_within(db: &Omnigraph, source: &str, timeout: Duration) -> ExternalSourceProbe {
    match tokio::time::timeout(timeout, db.probe_external_source(source)).await {
        Ok(verdict) => verdict,
        Err(_) => ExternalSourceProbe::Error(format!(
            "the case's timeout_ms {} elapsed",
            timeout.as_millis()
        )),
    }
}

/// The policy the run's product binary installs for a workload `load csv` (`omnigraph mutate`):
/// a `file://` source under its written parent directory, any other scheme `None` (the default
/// `Deny`); `Err` is the row for a refused base, `missing` when the directory does not exist.
fn workload_source_policy(
    source: &str,
) -> Result<Option<omnigraph::ExternalBlobPolicy>, ExternalSourceProbe> {
    let Some(path) = source.strip_prefix("file://") else {
        return Ok(None);
    };
    let Some((parent, _)) = path.rsplit_once('/') else {
        return Err(ExternalSourceProbe::Error(format!(
            "`load csv \"{source}\"`: a `file://` source is an absolute path to a file"
        )));
    };
    let base = omnigraph::ExternalBlobBase::new(
        format!("file://{parent}/"),
        omnigraph::ExternalBlobExecutionScope::EmbeddedOnly,
    );
    let policy = base.and_then(|base| omnigraph::ExternalBlobPolicy::allow(vec![base]));
    policy.map(Some).map_err(|error| {
        let text = format!("`load csv \"{source}\"`: {error}");
        match std::fs::metadata(parent) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                ExternalSourceProbe::Missing(text)
            }
            _ => ExternalSourceProbe::Error(text),
        }
    })
}

/// The `load csv` URIs of `cases` in step order, each once.
fn distinct_sources(cases: &[&Case]) -> Vec<String> {
    let mut seen = std::collections::BTreeSet::new();
    cases
        .iter()
        .flat_map(|case| case.load_sources())
        .filter(|uri| seen.insert(uri.to_string()))
        .map(str::to_string)
        .collect()
}
