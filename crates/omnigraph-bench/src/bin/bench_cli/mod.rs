//! Discovery, config generation and help share the executable's parser.
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Args, CommandFactory, Subcommand, ValueEnum};
use omnigraph_bench::catalog::{
    self, Catalog, ConfigV2, Defaults, FixtureInput, ProtocolOverrides, Scenario,
};
use omnigraph_bench::check::{PointCheck, SourceProbes, check_point};
use omnigraph_bench::dataset_cache::{self, CacheInspection, CacheState, SourceAvailability};
use omnigraph_bench::discovery;
use omnigraph_bench::gqt_case::{self, GqtFixture, MeasuredStep};
use omnigraph_bench::gqt_runner::GqtOperationKind;
use omnigraph_bench::{Diagnostic, RUNNER_OUTPUT_VERSION};
use serde::Serialize;
use serde_json::{Value, json};

use super::{Cli, print_diagnostics, print_json_success};

#[derive(Debug, Args)]
pub struct CatalogArgs {
    /// Read this config; otherwise discover benchmarks/benchmarks.yaml from cwd ancestors.
    #[arg(long, conflicts_with = "catalog")]
    pub config: Option<PathBuf>,
    /// A catalog, repeatable: a benchmarks.yaml or the directory holding one; a name resolves in the first that declares it.
    #[arg(long, value_name = "DIR|FILE")]
    pub catalog: Vec<PathBuf>,
    /// Emit versioned machine-readable output.
    #[arg(long)]
    pub json: bool,
}
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum InventoryKind {
    Fixtures,
    Workloads,
    Scenarios,
}
#[derive(Debug, Args)]
pub struct ListArgs {
    #[arg(value_enum)]
    pub kind: InventoryKind,
    #[command(flatten)]
    pub catalog: CatalogArgs,
}
#[derive(Debug, Args)]
pub struct ShowArgs {
    /// Scenario ID from the selected config.
    #[arg(required_unless_present = "workload", conflicts_with = "workload")]
    pub name: Option<String>,
    /// Inspect parser operation ordinals/text in this cwd-relative GQT file.
    #[arg(long, conflicts_with_all = ["config", "catalog"])]
    pub workload: Option<PathBuf>,
    #[command(flatten)]
    pub catalog: CatalogArgs,
}
#[derive(Debug, Args)]
pub struct CheckArgs {
    /// A suite or a scenario of the selected catalogs.
    pub name: String,
    /// Probe every `load csv` source of the selected scenarios instead of running them: the engine's HEAD and one GET of the first byte under the policy its load runs under (a fixture's source policy for the fixture's URIs; for the workload's, the product's own: a file:// source under its directory, any other scheme refused), no row loaded; one row per distinct URI. Exit 0 when every source is ok, 1 otherwise, 2 on a selection that names nothing.
    #[arg(long)]
    pub sources: bool,
    #[command(flatten)]
    pub catalog: CatalogArgs,
}
#[derive(Debug, Subcommand)]
pub enum CacheCommand {
    /// Inspect the exact dataset variant needed by a scenario; never builds or restores it.
    Status {
        name: String,
        #[command(flatten)]
        catalog: CatalogArgs,
        /// Same cwd-relative cache root used by run.
        #[arg(long, default_value = "target/gqt-datasets")]
        dataset_cache: PathBuf,
        /// Registered source mapping, ID=BUNDLE. Never copied by inspection.
        #[arg(long = "fixture", value_name = "ID=BUNDLE")]
        fixtures: Vec<String>,
        /// Audit all published bytes as well as the descriptor and logical evidence.
        #[arg(long)]
        verify: bool,
    },
    /// List a bounded page of existing cache variants, including historical entries.
    List {
        #[arg(long, default_value = "target/gqt-datasets")]
        dataset_cache: PathBuf,
        #[arg(long, default_value_t = 100)]
        limit: usize,
        /// Continue after the previous page's cursor.
        #[arg(long)]
        after: Option<String>,
        #[arg(long)]
        verify: bool,
        #[arg(long)]
        json: bool,
    },
}
#[derive(Debug, Args)]
pub struct InitArgs {
    /// Fixture GQT path relative to the current directory.
    #[arg(long)]
    pub fixture: PathBuf,
    /// Workload GQT path relative to the current directory.
    #[arg(long)]
    pub workload: PathBuf,
    /// Parser operation ordinal; use show --workload to discover these.
    #[arg(long)]
    pub step: usize,
    /// New YAML file; existing files and symlinks are never replaced.
    #[arg(long)]
    pub output: PathBuf,
    #[arg(long, default_value = "custom")]
    pub name: String,
    #[arg(long)]
    pub json: bool,
}
#[derive(Debug, Args)]
pub struct HelpArgs {
    /// config, cache, or a command path such as "suite run".
    pub topic: Vec<String>,
    #[arg(long)]
    pub json: bool,
}

pub fn legacy_input(path: &Path) -> Result<bool, Vec<Diagnostic>> {
    if path.is_absolute() || path.components().count() > 1 || path.extension().is_some() {
        return Ok(true);
    }
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(vec![Diagnostic::error(
            "case_path_unreadable",
            path.display().to_string(),
            e.to_string(),
        )]),
    }
}

pub fn load(args: &CatalogArgs) -> Result<Catalog, Vec<Diagnostic>> {
    Catalog::load(&catalog::find_config(args.config.as_deref())?)
}
/// Every `--catalog` in command-line order, a directory meaning its
/// `benchmarks.yaml`; the `--config` or discovered catalog alone when none.
pub fn load_all(args: &CatalogArgs) -> Result<Vec<Catalog>, Vec<Diagnostic>> {
    if args.catalog.is_empty() {
        return Ok(vec![load(args)?]);
    }
    args.catalog
        .iter()
        .map(|path| {
            if path.is_dir() {
                Catalog::load(&path.join("benchmarks.yaml"))
            } else {
                Catalog::load(path)
            }
        })
        .collect()
}
/// The catalog a name resolves in: the first `--catalog` that declares the
/// suite or scenario, the first one with no name; one catalog answers itself.
pub fn load_for(args: &CatalogArgs, selector: Option<&str>) -> Result<Catalog, Vec<Diagnostic>> {
    let mut catalogs = load_all(args)?;
    if catalogs.len() == 1 {
        return Ok(catalogs.swap_remove(0));
    }
    let Some(name) = selector else {
        return Ok(catalogs.swap_remove(0));
    };
    let paths = catalogs
        .iter()
        .map(|catalog| catalog.path.display().to_string())
        .collect::<Vec<_>>()
        .join(", ");
    for catalog in catalogs {
        match catalog.selection(Some(name)) {
            Ok(_) => return Ok(catalog),
            Err(diagnostics)
                if diagnostics
                    .iter()
                    .all(|diagnostic| diagnostic.code == "unknown_selection") => {}
            Err(diagnostics) => return Err(diagnostics),
        }
    }
    Err(problem(
        "unknown_selection",
        format!("unknown suite or scenario '{name}' in {paths}"),
    ))
}
/// The JSON a failed catalog command reports, for a caller that picks the stream.
pub fn failure_report(diagnostics: &[Diagnostic]) -> Value {
    json!({"cli_output_version":1,"ok":false,"diagnostics":diagnostics})
}
pub fn failure(diagnostics: Vec<Diagnostic>, json_output: bool) -> ExitCode {
    if json_output {
        print_json_success(&failure_report(&diagnostics));
        ExitCode::FAILURE
    } else {
        print_diagnostics(&diagnostics)
    }
}
fn success<T: Serialize>(value: &T, json_output: bool) -> ExitCode {
    if json_output {
        let value = match serde_json::to_value(value) {
            Ok(value) => value,
            Err(e) => return failure(problem("output_serialization_failed", e.to_string()), true),
        };
        print_json_success(
            &json!({"cli_output_version":1,"ok":true,"value":value,"diagnostics":[]}),
        )
    } else {
        match yaml_serde::to_string(value) {
            Ok(text) => {
                print!("{text}");
                ExitCode::SUCCESS
            }
            Err(e) => failure(
                vec![Diagnostic::error("serialization_error", "$", e.to_string())],
                false,
            ),
        }
    }
}
fn problem(code: &str, message: impl Into<String>) -> Vec<Diagnostic> {
    vec![Diagnostic::error(code, "$", message)]
}

/// One inventory per catalog, in `--catalog` order; the `--config` or
/// discovered catalog alone keeps the one-inventory output.
pub fn list(args: ListArgs) -> ExitCode {
    let catalogs = match load_all(&args.catalog) {
        Ok(catalogs) => catalogs,
        Err(e) => return failure(e, args.catalog.json),
    };
    let several = !args.catalog.catalog.is_empty();
    let mut inventories = Vec::with_capacity(catalogs.len());
    for catalog in &catalogs {
        let inventory = match args.kind {
            InventoryKind::Scenarios => {
                let inventory = discovery::scenarios(catalog);
                if !args.catalog.json {
                    if several {
                        println!("CATALOG {}", catalog.path.display());
                    }
                    println!("SCENARIO  SOURCE  SUITES");
                    for entry in &inventory.entries {
                        println!(
                            "{}  {:?}  {}",
                            entry.id,
                            entry.source,
                            entry.suites.join(", ")
                        );
                        for diagnostic in &entry.diagnostics {
                            eprintln!("{}: {}", diagnostic.path, diagnostic.message);
                        }
                    }
                }
                serde_json::to_value(&inventory)
            }
            kind => match discovery::sources(catalog, matches!(kind, InventoryKind::Fixtures)) {
                Ok(inventory) => {
                    if !args.catalog.json {
                        if several {
                            println!("CATALOG {}", catalog.path.display());
                        }
                        println!("PATH  SOURCE  KIND  SCENARIOS");
                        for entry in &inventory.entries {
                            println!(
                                "{}  {:?}  {}  {}",
                                entry.path.display(),
                                entry.source,
                                entry.kind,
                                entry.scenarios.join(", ")
                            );
                            for diagnostic in &entry.diagnostics {
                                eprintln!("{}: {}", diagnostic.path, diagnostic.message);
                            }
                        }
                    }
                    serde_json::to_value(&inventory)
                }
                Err(e) => return failure(e, args.catalog.json),
            },
        };
        match inventory {
            Ok(inventory) => inventories.push(inventory),
            Err(e) => {
                return failure(
                    problem("output_serialization_failed", e.to_string()),
                    args.catalog.json,
                );
            }
        }
    }
    if !args.catalog.json {
        return ExitCode::SUCCESS;
    }
    if several {
        success(&json!({"catalogs": inventories}), true)
    } else {
        success(&inventories.swap_remove(0), true)
    }
}

/// One scenario under `check`: `ok`, `failed` with the step and its error,
/// or `skipped` with the reason.
#[derive(Debug, Serialize)]
struct CheckedScenario {
    id: String,
    status: &'static str,
    steps: usize,
    detail: Option<String>,
}

/// Every scenario of a suite, or one scenario, run on a graph built from its
/// fixture without its data (the schema, the declared branches and the
/// fixture's own steps minus every `load csv`, no seed rows) with the data
/// expectations relaxed: the proof that the entry parses, compiles, plans
/// and executes, before any fixture is built. Exit 1 names every scenario
/// that did not.
pub async fn check(args: CheckArgs) -> ExitCode {
    let json_output = args.catalog.json;
    let selection_failure = |diagnostics: Vec<Diagnostic>| {
        let code = failure(diagnostics, json_output);
        if args.sources {
            ExitCode::from(2)
        } else {
            code
        }
    };
    let catalog = match load_for(&args.catalog, Some(&args.name)) {
        Ok(catalog) => catalog,
        Err(e) => return selection_failure(e),
    };
    let ids = match catalog.selection(Some(&args.name)) {
        Ok(ids) => ids,
        Err(e) => return selection_failure(e),
    };
    if args.sources {
        return check_sources(&catalog, &args.name, &ids, json_output).await;
    }
    let mut checked = Vec::with_capacity(ids.len());
    for id in &ids {
        checked.push(check_scenario(&catalog, id).await);
    }
    let diagnostics: Vec<Diagnostic> = checked
        .iter()
        .filter(|scenario| scenario.status == "failed")
        .map(|scenario| {
            Diagnostic::error(
                "scenario_failed",
                &scenario.id,
                scenario.detail.clone().unwrap_or_default(),
            )
        })
        .collect();
    if json_output {
        let value = json!({"catalog": catalog.path, "selection": args.name, "scenarios": checked});
        if diagnostics.is_empty() {
            return success(&value, true);
        }
        print_json_success(
            &json!({"cli_output_version":1,"ok":false,"value":value,"diagnostics":diagnostics}),
        );
        return ExitCode::FAILURE;
    }
    for scenario in &checked {
        let detail = scenario
            .detail
            .as_deref()
            .map_or_else(String::new, |detail| {
                format!(": {}", detail.replace('\n', "; "))
            });
        println!(
            "{:<8}{}  {} step(s){detail}",
            scenario.status, scenario.id, scenario.steps
        );
    }
    println!(
        "{} scenario(s), {} finding(s)",
        checked.len(),
        diagnostics.len()
    );
    if diagnostics.is_empty() {
        ExitCode::SUCCESS
    } else {
        print_diagnostics(&diagnostics)
    }
}

/// `check --sources`: the selection's sources through `SourceProbes`, one row
/// per distinct URI; exit 1 names every source that is not `ok` and every
/// scenario whose sources could not be listed.
async fn check_sources(
    catalog: &Catalog,
    name: &str,
    ids: &[String],
    json_output: bool,
) -> ExitCode {
    let mut probes = SourceProbes::default();
    let mut diagnostics = Vec::new();
    for id in ids {
        let points = match catalog.points(id) {
            Ok(points) => points,
            Err(found) => {
                let messages: Vec<String> = found.into_iter().map(|d| d.message).collect();
                diagnostics.push(Diagnostic::error(
                    "scenario_failed",
                    id,
                    messages.join("; "),
                ));
                continue;
            }
        };
        if let Err(detail) = probes.probe_point(id, &points.plans[0]).await {
            diagnostics.push(Diagnostic::error("scenario_failed", id, detail));
        }
    }
    let sources = probes.rows();
    diagnostics.extend(
        sources
            .iter()
            .filter(|source| source.status != "ok")
            .map(|source| {
                Diagnostic::error(
                    format!("source_{}", source.status),
                    &source.uri,
                    source.detail.clone(),
                )
            }),
    );
    if json_output {
        let value = json!({"catalog": catalog.path, "selection": name, "sources": sources});
        if diagnostics.is_empty() {
            return success(&value, true);
        }
        print_json_success(
            &json!({"cli_output_version":1,"ok":false,"value":value,"diagnostics":diagnostics}),
        );
        return ExitCode::FAILURE;
    }
    for source in &sources {
        println!(
            "{:<8}{}  {}  [{}]",
            source.status,
            source.uri,
            source.detail.replace('\n', "; "),
            source.scenarios.join(", ")
        );
    }
    println!(
        "{} source(s), {} finding(s)",
        sources.len(),
        diagnostics.len()
    );
    if diagnostics.is_empty() {
        ExitCode::SUCCESS
    } else {
        print_diagnostics(&diagnostics)
    }
}

async fn check_scenario(catalog: &Catalog, id: &str) -> CheckedScenario {
    let verdict = |status: &'static str, steps: usize, detail: Option<String>| CheckedScenario {
        id: id.to_string(),
        status,
        steps,
        detail,
    };
    let points = match catalog.points(id) {
        Ok(points) => points,
        Err(diagnostics) => {
            let messages: Vec<String> = diagnostics.into_iter().map(|d| d.message).collect();
            return verdict("failed", 0, Some(messages.join("; ")));
        }
    };
    match check_point(&points.plans[0]).await {
        PointCheck::Ok { steps } => verdict("ok", steps, None),
        PointCheck::Skipped { reason } => verdict("skipped", 0, Some(reason)),
        PointCheck::Failed { steps, detail } => verdict("failed", steps, Some(detail)),
    }
}

pub fn show(args: ShowArgs) -> ExitCode {
    if let Some(path) = args.workload {
        let source = match gqt_case::read_source(&path) {
            Ok(s) => s,
            Err(e) => return failure(problem("invalid_workload", e), args.catalog.json),
        };
        let case = match source.parse() {
            Ok(c) => c,
            Err(e) => return failure(problem("invalid_workload", e), args.catalog.json),
        };
        let descriptors = match gqt_case::workload_steps(&case) {
            Ok(steps) => steps,
            Err(e) => return failure(problem("invalid_workload", e), args.catalog.json),
        };
        let operations: Vec<_> = descriptors.into_iter().map(|s| {
            json!({"ordinal":s.ordinal,"kind":GqtOperationKind::from(s.kind),"text":s.source,"in_loop":s.in_loop})
        }).collect();
        return success(
            &json!({"workload":path.to_string_lossy(),"sha256":source.sha256,"operations":operations}),
            args.catalog.json,
        );
    }
    let name = args
        .name
        .as_deref()
        .expect("clap requires scenario or workload");
    let catalog = match load_for(&args.catalog, Some(name)) {
        Ok(c) => c,
        Err(e) => return failure(e, args.catalog.json),
    };
    let points = match catalog.points(name) {
        Ok(points) => points,
        Err(e) => return failure(e, args.catalog.json),
    };
    let scenario = catalog.scenario(name).expect("resolved scenario exists");
    let repetitions = catalog.repetitions(scenario, &points);
    let plan = &points.plans[0];
    let resolve = |path: &Path| {
        let resolved = catalog.root.join(path).canonicalize()?;
        if resolved.to_str().is_none() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "resolved source path must be UTF-8",
            ));
        }
        Ok(resolved)
    };
    let resolved_fixture = match catalog::fixture_paths(&plan.definition.fixture)
        .iter()
        .map(|p| resolve(p))
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(paths) => paths,
        Err(e) => return failure(problem("source_changed", e.to_string()), args.catalog.json),
    };
    let resolved_workload = match resolve(&scenario.workload) {
        Ok(path) => path,
        Err(e) => return failure(problem("source_changed", e.to_string()), args.catalog.json),
    };
    let mut shown = json!({
        "id":name,"config":catalog.path,"config_version":catalog::CONFIG_VERSION,"fixture":plan.definition.fixture,
        "resolved_fixture":resolved_fixture,
        "resolved_workload":resolved_workload,
        "workload":scenario.workload,"measured_step":plan.definition.workload.measured_step,
        "environment":plan.definition.environment,"protocol":plan.definition.protocol,
        "repetitions":repetitions,
        "recipe_sha256":plan.recipe_sha256,"planned_sha256":plan.planned_sha256,
        "needs_indices":plan.needs_indices,"cache_condition":plan.cache_condition,
    });
    if let Some(block) = plan.block {
        shown["block"] = json!(block);
    }
    if !plan.queries.sweep.is_empty() {
        shown["points"] = points
            .plans
            .iter()
            .map(|point| json!({"sweep":point.queries.sweep,"planned_sha256":point.planned_sha256}))
            .collect();
    }
    success(&shown, args.catalog.json)
}

pub fn cache(command: CacheCommand) -> ExitCode {
    match command {
        CacheCommand::List {
            dataset_cache,
            limit,
            after,
            verify,
            json,
        } => match dataset_cache::list(&dataset_cache, limit, after.as_deref(), verify) {
            Ok(page) => {
                let ok = page.entries.iter().all(inspection_succeeded);
                let diagnostics = page
                    .entries
                    .iter()
                    .filter_map(|entry| {
                        entry.diagnostic.as_ref().map(|e| {
                            Diagnostic::error(&e.code, entry.path.display().to_string(), &e.message)
                        })
                    })
                    .collect();
                cache_output(&page, ok, diagnostics, json)
            }
            Err(e) => failure(problem(&e.code, e.message), json),
        },
        CacheCommand::Status {
            name,
            catalog: args,
            dataset_cache,
            fixtures,
            verify,
        } => {
            let catalog = match load_for(&args, Some(&name)) {
                Ok(c) => c,
                Err(e) => return failure(e, args.json),
            };
            let scenario = match catalog.scenario(&name) {
                Ok(s) => s,
                Err(e) => return failure(e, args.json),
            };
            let plan = match catalog.plan(&name) {
                Ok(plan) => plan,
                Err(diagnostics) => {
                    let source = discovery::scenario(&catalog, scenario).source;
                    let inspection = CacheInspection {
                        inspection_version: 1,
                        source: Some(if source == discovery::SourceState::Missing {
                            SourceAvailability::Missing
                        } else {
                            SourceAvailability::Invalid
                        }),
                        cache: CacheState::Unknown,
                        key: None,
                        path: dataset_cache,
                        identity: None,
                        diagnostic: None,
                    };
                    return cache_output(
                        &inspection,
                        inspection_succeeded(&inspection),
                        diagnostics,
                        args.json,
                    );
                }
            };
            let binding = match fixture_binding(&scenario.fixture.definition(), &fixtures) {
                Ok(binding) => binding,
                Err(e) => return failure(e, args.json),
            };
            let inspection = match plan.dataset_build_plan() {
                Ok(build) => dataset_cache::inspect(&build, &dataset_cache, binding, verify),
                Err(message) => return failure(problem("invalid_scenario", message), args.json),
            };
            let diagnostics = inspection
                .diagnostic
                .as_ref()
                .map(|e| problem(&e.code, &e.message))
                .unwrap_or_default();
            cache_output(
                &inspection,
                inspection_succeeded(&inspection),
                diagnostics,
                args.json,
            )
        }
    }
}
fn inspection_succeeded(inspection: &CacheInspection) -> bool {
    match inspection.source {
        Some(SourceAvailability::Missing | SourceAvailability::Unbound) => true,
        Some(SourceAvailability::Invalid) => false,
        Some(SourceAvailability::Available) | None => match inspection.cache {
            CacheState::Missing | CacheState::Present | CacheState::Cached | CacheState::Busy => {
                true
            }
            CacheState::Invalid | CacheState::Incomplete | CacheState::Unknown => false,
        },
    }
}
fn cache_output<T: Serialize>(
    inspection: &T,
    ok: bool,
    diagnostics: Vec<Diagnostic>,
    json_output: bool,
) -> ExitCode {
    let output = if json_output {
        let inspection = match serde_json::to_value(inspection) {
            Ok(value) => value,
            Err(e) => return failure(problem("output_serialization_failed", e.to_string()), true),
        };
        print_json_success(
            &json!({"cli_output_version":1,"ok":ok,"value":inspection,"diagnostics":diagnostics}),
        )
    } else {
        success(inspection, false)
    };
    if ok { output } else { ExitCode::FAILURE }
}
fn fixture_binding<'a>(
    fixture: &GqtFixture,
    bindings: &'a [String],
) -> Result<Option<&'a str>, Vec<Diagnostic>> {
    let expected = match fixture {
        GqtFixture::Registered { .. } => true,
        GqtFixture::Dataset { .. } => false,
    };
    if !expected && !bindings.is_empty() {
        return Err(problem(
            "unexpected_fixture_binding",
            "GQT fixtures do not use --fixture bindings",
        ));
    }
    if bindings.len() > 1 {
        return Err(problem(
            "invalid_fixture_binding",
            "one scenario accepts at most one registered --fixture ID=BUNDLE",
        ));
    }
    Ok(bindings.first().map(String::as_str))
}

pub fn init(args: InitArgs) -> ExitCode {
    match generate(&args) {
        Ok(config) => success(&json!({"config":config,"scenario":args.name}), args.json),
        Err(e) => failure(e, args.json),
    }
}
fn generate(args: &InitArgs) -> Result<PathBuf, Vec<Diagnostic>> {
    let output = if args.output.is_absolute() {
        args.output.clone()
    } else {
        std::env::current_dir()
            .map_err(|e| problem("init_path_error", e.to_string()))?
            .join(&args.output)
    };
    if output.to_str().is_none() {
        return Err(problem("invalid_output_path", "output path must be UTF-8"));
    }
    let parent = output
        .parent()
        .ok_or_else(|| problem("init_path_error", "output has no parent"))?
        .canonicalize()
        .map_err(|e| problem("init_path_error", e.to_string()))?;
    let relative = |path: &Path| -> Result<PathBuf, Vec<Diagnostic>> {
        path.canonicalize()
            .map_err(|e| problem("source_path_error", e.to_string()))?
            .strip_prefix(&parent)
            .map(Path::to_path_buf)
            .map_err(|_| {
                problem(
                    "source_outside_root",
                    "place the output YAML in a directory containing both source files",
                )
            })
    };
    let fixture = relative(&args.fixture)?;
    let workload = relative(&args.workload)?;
    let source =
        gqt_case::read_source(&args.workload).map_err(|e| problem("invalid_workload", e))?;
    let case = source.parse().map_err(|e| problem("invalid_workload", e))?;
    let operation = gqt_case::workload_steps(&case)
        .map_err(|e| problem("invalid_workload", e))?
        .into_iter()
        .find(|s| s.ordinal == args.step)
        .ok_or_else(|| {
            problem(
                "unknown_operation",
                "step ordinal does not exist; use show --workload",
            )
        })?;
    let config = ConfigV2 {
        version: catalog::CONFIG_VERSION,
        defaults: Defaults::default(),
        scenarios: vec![Scenario {
            id: args.name.clone(),
            fixture: FixtureInput::Path(fixture),
            workload,
            measured_step: case
                .measured_block()
                .is_none_or(|block| block.ordinal != args.step)
                .then_some(MeasuredStep {
                    ordinal: args.step,
                    text: operation.source,
                }),
            repetitions: None,
            protocol: ProtocolOverrides::default(),
        }],
        suites: BTreeMap::new(),
        run: vec![args.name.clone()],
    };
    let yaml = yaml_serde::to_string(&config)
        .map_err(|e| problem("config_serialization_error", e.to_string()))?;
    Catalog::from_source(&output, &yaml)?.resolve(None, None)?;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&output)
        .map_err(|e| problem("config_create_failed", format!("{}: {e}", output.display())))?;
    file.write_all(yaml.as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(|e| problem("config_write_failed", e.to_string()))?;
    Ok(output)
}

const CONFIG_HELP: &str = "Config version 2\n\nfixtures/ contains starting-state GQT; workloads/ contains operations and checks.\nbenchmarks.yaml defines scenarios once, optional suites of scenario IDs, and an explicit run list.\n\nrun NAME selects one scenario or suite. run --config FILE uses only FILE's run list.\n--catalog DIR|FILE, repeatable, reads several catalogs: a name resolves in the first that declares it, run and report use that one, list prints every catalog, show names the one it read.\nWithout --config or --catalog, explicit paths, filenames with a suffix, and existing local entries use the legacy case loader.\nUse ./NAME to force a case path; use --config to select a catalog name even if a local entry has that name.\nPaths inside YAML are relative to that YAML's directory and must stay inside it.\n--config and --catalog never fall back if a file is missing or invalid.\n\nEach scenario needs id, fixture, workload and measured_step (ordinal plus exact operation text).\nA workload with a `--- concurrent measured` block needs no measured_step: the block is the measured step, and the workload's `--- bench` section gives its warmup, duration, repetitions and one swept name, a point per value.\nrun --warmup-seconds and --duration-seconds replace the section's two values for one run without moving the point.\nA fixture is a GQT path, or {kind: registered, reference: ..., preparation: ...}.\nDefaults: repetitions=5; a scenario names what is measured, never where; its budget is the workload's timeout_ms.\nThe run supplies the environment (--server=<url>, a provisioned graph; --store, a fixture store at the clone reset level, with --backend for an s3:// store; --store with --server naming no URL, the build's omnigraph-server started per repetition on a clone of the scenario's frozen cluster root, the clone reset level too; the host's local default, APFS/clonefile on macOS or XFS/plain-copy elsewhere, otherwise) and the reset level follows it;\nenvironment and protocol are expanded before identity: per-phase attribution, manual schedule, monotonic timer.\nScenario fields override defaults; run --repetitions overrides only sample quantity.\nProtocol overrides are attribution, schedule, reset and timer; the budget is never a catalog field.\n\nCopy benchmarks/custom.example.yaml, or generate a checked config:\n  omnigraph-bench show --workload benchmarks/workloads/tiny_read.gqt\n  omnigraph-bench init --fixture benchmarks/fixtures/tiny_graph.gqt --workload benchmarks/workloads/tiny_read.gqt --step 1 --output custom.yaml\n  omnigraph-bench run --config custom.yaml\n";
const CACHE_HELP: &str = "Cache inspection is read-only and never builds, restores, cleans or quarantines data.\n\n  omnigraph-bench cache status tiny-read --json\n  omnigraph-bench cache status tiny-read --verify --json\n  omnigraph-bench cache list --limit 100 --json\n\nThe default cache is target/gqt-datasets relative to cwd. Use the same --dataset-cache path for run and status.\nKeys bind recipe, engine/builder, backend/reset, cache location, required indexes and registered-source identity.\nHistorical variants may exist while the current scenario has a cache miss.\nSource: available, missing, invalid, unbound. Cache: missing, present, cached, busy, invalid, incomplete, unknown.\npresent checks published evidence; --verify audits full bytes before reporting cached.\nbusy returns immediately for a held lease. Missing or unbound sources give unknown cache status.\nStatus inspects the host's local environment; a served run reads a provisioned graph and uses no dataset cache.\nA status is a snapshot, not a reservation. Cache missing is a successful observation; inability to inspect fails.\nrun builds missing fixtures unless --no-build is supplied. dataset build prepares fixtures explicitly.\nLegacy dataset validate acquires a lease and stages worker files; use cache status for read-only inspection.\n";

pub fn help(args: HelpArgs) -> ExitCode {
    let mut command = Cli::command();
    if args.json {
        if !args.topic.is_empty() {
            return failure(
                problem(
                    "invalid_help_topic",
                    "help --json describes all commands; omit the topic",
                ),
                true,
            );
        }
        command.build();
        return success(
            &json!({"config_version":catalog::CONFIG_VERSION,"cli_output_version":1,"runner_output_version":RUNNER_OUTPUT_VERSION,
                "commands":command_schema(&command),
                "required_combinations": {"show":"exactly one of NAME or --workload; --workload conflicts with --config", "check":"NAME, a suite or a scenario; its fixture is a GQT file with a schema, a registered fixture is skipped; --sources probes every load csv source of the selection instead (exit 0 every source ok, 1 a source denied, missing or in error, 2 a selection that names nothing)", "run":"NAME or config run list; --dataset/--queries overrides require a legacy YAML case path", "init":"--fixture, --workload, --step and --output", "served_run":"--server=<http(s)://…> (the URL after an equals sign) requires --graph and --server-receipt; --network-position (same-host, same-region, remote; default same-host) is a level of the point; --server-token-env names an optional credential environment variable; all selected scenarios must match one receipt and have a served door; explicit --dataset/--queries pairs refuse --server; served runs refuse --no-build, --fixture and --store; for run, --dataset-cache is the client scratch root", "owned_server_run":"--server without a URL requires --store and refuses --graph, --server-receipt, --server-token-env, --network-position and a local route; --server=<path> names the server binary and the bare flag takes omnigraph-server beside the product binary; the store's kind is the backend's (an s3:// store with --backend); under --at the flag is bare and every ref is <ref>=<path>; a measured block runs at most 64 sessions"},"config_help":CONFIG_HELP,"cache_help":CACHE_HELP,
                "output":{"inspection":"cli_output_version=1, ok, value, diagnostics","execution":"runner_output_version=2 with archive/partial-failure evidence","errors":"severity, code, path, message; JSON stdout only"},
                "effects":{"help/list/show/cache":"read-only; no database execution","check":"embedded: per scenario a graph in a temporary directory built from the fixture without its data (schema, branches, the fixture's steps minus load csv), the workload's steps run on it with the data expectations relaxed; nothing is cached, recorded or kept; --sources: per scenario a graph of the fixture's schema in a temporary directory, the fixture's URIs under the fixture's source policy and the workload's under the policy the product's mutate installs for a load csv (a file:// source under its own directory, any other scheme refused), one HEAD and one GET of the first byte per distinct load csv URI with the process's credentials, no row loaded","init":"creates one new YAML file","run/dataset":"embedded builds, restores or executes; served reads an already provisioned graph without reset; run may publish to an explicitly selected archive"},
                "examples":["omnigraph-bench list fixtures --json","omnigraph-bench list workloads --json","omnigraph-bench list scenarios --json","omnigraph-bench show tiny-read --json","omnigraph-bench check tiny-read","omnigraph-bench check tiny-read --sources --json","omnigraph-bench run tiny-read","omnigraph-bench run --config benchmarks/custom.example.yaml","omnigraph-bench cache status tiny-read --json"]
            }),
            true,
        );
    }
    match args.topic.as_slice() {
        [topic] if topic == "config" => {
            print!(
                "{CONFIG_HELP}\nExample:\n{}",
                include_str!("../../../../../benchmarks/custom.example.yaml")
            );
            ExitCode::SUCCESS
        }
        [topic] if topic == "cache" => {
            print!("{CACHE_HELP}");
            ExitCode::SUCCESS
        }
        topics => {
            for topic in topics {
                let Some(child) = command.find_subcommand(topic) else {
                    return failure(
                        problem(
                            "unknown_help_topic",
                            format!("unknown help topic '{topic}'"),
                        ),
                        false,
                    );
                };
                command = child.clone();
            }
            match command.print_long_help() {
                Ok(()) => {
                    println!();
                    ExitCode::SUCCESS
                }
                Err(e) => failure(problem("help_output_error", e.to_string()), false),
            }
        }
    }
}
fn command_schema(command: &clap::Command) -> Value {
    let mut printable = command.clone();
    let usage = printable.render_usage().to_string();
    json!({"name":command.get_name(),"usage":usage,
        "groups":command.get_groups().map(|g| json!({"id":g.get_id().as_str(),"required":g.is_required_set(),"args":g.get_args().map(|a|a.as_str()).collect::<Vec<_>>()})).collect::<Vec<_>>(),"about":command.get_about().map(ToString::to_string),
        "arguments":command.get_arguments().filter(|a| !a.is_hide_set()).map(|a| json!({
            "id":a.get_id().as_str(),"long":a.get_long(),"short":a.get_short(),"required":a.is_required_set(),
            "help":a.get_help().map(ToString::to_string),"action":format!("{:?}",a.get_action()),
            "defaults":a.get_default_values().iter().map(|v| v.to_string_lossy()).collect::<Vec<_>>(),
            "values":a.get_value_parser().possible_values().map(|values|values.map(|v| v.get_name().to_owned()).collect::<Vec<_>>()),
            "conflicts":command.get_arg_conflicts_with(a).iter().map(|v|v.get_id().as_str()).collect::<Vec<_>>()
        })).collect::<Vec<_>>(),
        "subcommands":command.get_subcommands().filter(|c| !c.is_hide_set()).map(command_schema).collect::<Vec<_>>()})
}
