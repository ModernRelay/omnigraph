#![recursion_limit = "512"]

use futures::FutureExt as _;
use omnigraph::Session;
use omnigraph::db::Omnigraph;
use omnigraph::storage::StorageAdapter;
use omnigraph_compiler::QueryResult;
use omnigraph_compiler::settings::DEFINITIONS;
use omnigraph_gqt_core::concurrent::{ConcurrentStep, Pass, permutation};
pub use omnigraph_gqt_core::runner_config;
use omnigraph_gqt_core::runner_config::{Execution, SeamDirective};
use omnigraph_gqt_core::{
    Case, ControlStep, ControlWrite, ExecutionHost, Item, Observer, ReferenceRefusal, Step,
    StepFail, canonical_json, case_session, parse_case, run_session, seed_case,
};
pub use omnigraph_gqt_core::{ServerTarget, admit_served};
use serde_json::Value;
use std::ffi::OsString;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub mod check;
mod concurrent;
mod discovery;
mod dst_runner;
pub mod formal;
mod measure;
mod trace;
pub use check::{check_cases, explain};
pub use discovery::list_cases;
pub use dst_runner::{
    MeasureOptions, replay_report, report_cli_refusal, run_corpus_case, run_selected,
    run_worker_if_requested, set_worker_slots,
};

pub const CASE_TIMEOUT_ENV: &str = "OMNIGRAPH_GQ_CASE_TIMEOUT_SECS";
pub const DEFAULT_CASE_TIMEOUT_SECS: u64 = 10;
pub const BLESS_ENV: &str = "OMNIGRAPH_GQ_BLESS";
/// The runner's input for the engine's publisher and reader seams: a worker
/// installs this [`SecondPublisher`] before it opens a graph.
pub const SECOND_PUBLISHER_ENV: &str = "OMNIGRAPH_GQ_SECOND_PUBLISHER";

/// Which catalog implementation the graphs a worker creates are born on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecondPublisher {
    /// Nothing: a graph is born at the binary's own stamp, on the `__manifest`
    /// chain.
    Off,
    /// The graph log: the worker configures the process for the log, so every
    /// graph it creates is born on it, every publication is one entry under
    /// `__log/entries/` and every read of the catalog is the log reader's.
    GraphLog,
}

impl SecondPublisher {
    pub const ALL: [Self; 2] = [Self::Off, Self::GraphLog];

    pub const fn spelling(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::GraphLog => "graph_log",
        }
    }

    /// Whether the value configures the catalog format of the graphs the
    /// worker creates: such a value never runs on a root a person supplies
    /// through `--store`, which was born already.
    pub const fn configures_the_catalog(self) -> bool {
        matches!(self, Self::GraphLog)
    }

    /// The catalog a worker under this value publishes and reads through,
    /// which a case's `# catalog:` requirement is held against.
    pub const fn catalog(self) -> omnigraph_gqt_core::CatalogRequirement {
        match self {
            Self::Off => omnigraph_gqt_core::CatalogRequirement::Chain,
            Self::GraphLog => omnigraph_gqt_core::CatalogRequirement::Log,
        }
    }

    pub fn from_spelling(spelling: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|value| value.spelling() == spelling)
    }
}
pub(crate) const RETIRED_SETTING_ENVIRONMENT: [&str; 1] = ["OMNIGRAPH_TRAVERSAL_MODE"];

/// The runner's host: `base` makes every reopen an `Omnigraph::open_clone`
/// over it, `pass` picks a free-running block's session order off DST
/// (`concurrent::permutation`, `Pass(0)` the declaration order).
struct GqtHost {
    base: Option<String>,
    /// The physical layout of a layout variant run, whose plans are not
    /// held to the case's `--- expect plan`.
    layout: Option<Layout>,
    pass: Pass,
}

const PLAIN_HOST: GqtHost = GqtHost {
    base: None,
    layout: None,
    pass: Pass(0),
};

/// One read target as the oracles of the core IR read it: its catalog and
/// its rows.
struct Exported {
    catalog: Arc<omnigraph_compiler::catalog::Catalog>,
    graph: Result<omnigraph_reference::Graph, omnigraph_reference::Refusal>,
}

/// The target's rows through the engine's export, the narrowest public read
/// of a whole branch or snapshot, with the schema the target holds: at an
/// explicit commit the read, and the export, see the current schema as the
/// commit holds it. A target the export cannot read is input no oracle can
/// read.
async fn exported(
    session: &Session,
    target: &omnigraph::db::ReadTarget,
) -> Result<Exported, ReferenceRefusal> {
    let export = session
        .db()
        .export_jsonl_at(target.clone(), &[])
        .await
        .map_err(|e| ReferenceRefusal::Input(format!("export failed: {e}")))?;
    let catalog = omnigraph_gqt_core::read_catalog(session, target)
        .await
        .map_err(ReferenceRefusal::Input)?;
    let graph = omnigraph_reference::Graph::from_export(&catalog, &export);
    Ok(Exported { catalog, graph })
}

/// The reference interpreter's refusal as a comparable answer. A defect of
/// the reference (`Refusal::Internal`) is no answer to compare: the case
/// fails with it.
fn reference_refusal(refusal: omnigraph_reference::Refusal) -> Result<ReferenceRefusal, String> {
    Ok(match refusal {
        omnigraph_reference::Refusal::Runtime(code, message) => ReferenceRefusal::Runtime {
            code: code.to_string(),
            message,
        },
        omnigraph_reference::Refusal::Input(message) => ReferenceRefusal::Input(message),
        omnigraph_reference::Refusal::Unsupported(what) => ReferenceRefusal::Unsupported(what),
        omnigraph_reference::Refusal::Internal(what) => {
            return Err(format!("the reference interpreter failed: {what}"));
        }
    })
}

impl Exported {
    /// The reference interpreter's answer: its rows, and whether their
    /// order is the read's. The outer error is a defect of the reference.
    fn reference_answer(
        &self,
        read: &omnigraph_compiler::ir::core::CoreRead,
        params: &omnigraph_compiler::ParamMap,
    ) -> Result<Result<(Vec<Value>, bool), ReferenceRefusal>, String> {
        let params = params.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let answer = self.graph.as_ref().map_err(Clone::clone).and_then(|graph| {
            omnigraph_reference::Interpreter::new(&self.catalog, graph, &params).run(read)
        });
        match answer {
            Ok(answer) => Ok(Ok(answer)),
            Err(refusal) => reference_refusal(refusal).map(Err),
        }
    }

    /// The reference interpreter's rows.
    fn reference_rows(
        &self,
        read: &omnigraph_compiler::ir::core::CoreRead,
        params: &omnigraph_compiler::ParamMap,
    ) -> Result<Result<Vec<Value>, ReferenceRefusal>, String> {
        self.reference_answer(read, params)
            .map(|answer| answer.map(|(rows, _)| rows))
    }

    /// The Lean specification's answer, where an oracle is configured
    /// ([`formal::oracle`]) and the export was read.
    fn formal_answer(
        &self,
        read: &omnigraph_compiler::ir::core::CoreRead,
        params: &omnigraph_compiler::ParamMap,
    ) -> Result<Option<formal::FormalAnswer>, String> {
        let Some(oracle) = formal::oracle()? else {
            if formal::required() {
                return Err(format!(
                    "{} is set and {} names no oracle: build `formal/` and name its \
                     `.lake/build/bin/gq-oracle`",
                    formal::REQUIRE_ENV,
                    formal::ORACLE_ENV
                ));
            }
            return Ok(None);
        };
        let Ok(graph) = &self.graph else {
            return Ok(None);
        };
        oracle.answer(&self.catalog, graph, read, params).map(Some)
    }
}

impl ExecutionHost for GqtHost {
    type StepGuard = Vec<dst_runner::seams::ArmedSeam>;

    fn admit_case(&self, case: &Case) -> Result<(), String> {
        omnigraph_gqt_core::admit_workers(case)
    }
    fn reopen<'a>(
        &'a self,
        uri: &'a str,
        storage: Option<Arc<dyn StorageAdapter>>,
    ) -> futures::future::BoxFuture<'a, Result<Omnigraph, omnigraph::error::OmniError>> {
        async move {
            match (&self.base, storage) {
                (_, Some(storage)) => Omnigraph::open_with_storage(uri, storage).await,
                (Some(base), None) => Omnigraph::open_clone(base, uri).await,
                (None, None) => Omnigraph::open(uri).await,
            }
        }
        .boxed()
    }
    fn arm_seams(&self, seams: &[SeamDirective], step: &Step) -> Result<Self::StepGuard, String> {
        dst_runner::arm_seams(seams, step)
    }
    fn finish_seams(&self, guard: Self::StepGuard) -> Result<(), String> {
        dst_runner::finish_seams(guard)
    }
    fn compares_reference(&self) -> bool {
        !dst_runner::active()
    }
    fn checks_plans(&self) -> bool {
        self.layout.is_none()
    }
    fn reference_rows<'a>(
        &'a self,
        session: &'a Session,
        read: &'a omnigraph_compiler::ir::core::CoreRead,
        target: &'a omnigraph::db::ReadTarget,
        params: &'a omnigraph_compiler::ParamMap,
    ) -> futures::future::BoxFuture<'a, Result<Result<Vec<Value>, ReferenceRefusal>, String>> {
        async move {
            match exported(session, target).await {
                Ok(snapshot) => snapshot.reference_rows(read, params),
                Err(refusal) => Ok(Err(refusal)),
            }
        }
        .boxed()
    }
    fn concurrent_step<'a, O: Observer>(
        &'a self,
        observer: &'a O,
        session: &'a Session,
        case: &'a Case,
        step: &'a ConcurrentStep,
    ) -> futures::future::BoxFuture<'a, Result<(), StepFail>> {
        run_concurrent_step(observer, session, case, step, self.pass).boxed()
    }
}

/// The runner's observer: every fact goes to the DST runner's report, trace
/// stream and `--measure` ledger.
impl Observer for GqtHost {
    fn observe(&self, value: impl FnOnce() -> String) {
        dst_runner::observe(value);
    }
    fn record(&self, kind: &str, value: impl FnOnce() -> Value) {
        dst_runner::record(kind, value());
    }
    fn document(&self, ordinal: usize, value: impl FnOnce() -> Value) {
        dst_runner::document(ordinal, value);
    }
    fn begin_operation(&self, value: impl FnOnce() -> Value) {
        dst_runner::begin_operation(value());
    }
    fn observe_query<E: std::fmt::Display>(&self, result: &Result<QueryResult, E>, ordered: bool) {
        dst_runner::observe_query(result, ordered);
    }
    fn observe_fault(&self, error: &omnigraph::error::OmniError) {
        dst_runner::observe_fault(error);
    }
    fn lifetime_counts(&self) -> Option<[u64; 2]> {
        dst_runner::lifetime_counts()
    }
    fn observe_snapshot(&self) -> bool {
        dst_runner::active()
    }
    fn measure_step_begin(&self, ordinal: u64, line: Option<u64>, kind: &'static str) {
        dst_runner::measure_step_begin(ordinal, line, kind);
    }
    fn measure_step_end(&self, ordinal: u64) {
        dst_runner::measure_step_end(ordinal);
    }
    fn step_requests(&self, ordinal: u64) -> Option<std::collections::BTreeMap<String, u64>> {
        measure::step_requests(ordinal)
    }
}

#[derive(Debug)]
pub struct CaseOutcome {
    pub stem: String,
    pub elapsed: Duration,
    pub result: Result<(), String>,
    /// The `--- reference skipped:` reasons of a run on the direct engine,
    /// one line per step, printed under the case's result line.
    pub notes: Vec<String>,
}

pub fn measure_model_names() -> Vec<&'static str> {
    measure::MODELS.iter().map(|model| model.name).collect()
}

async fn open_case_store(case: &Case) -> Result<(Session, String, tempfile::TempDir), String> {
    let fixture = case
        .fixture
        .as_ref()
        .ok_or("invalid_case: a case without schema and seed requires --store <URI>")?;
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir failed: {e}"))?;
    let uri = dir
        .path()
        .to_str()
        .ok_or_else(|| "temp path is not utf-8".to_string())?
        .to_string();
    let db = Omnigraph::init(&uri, &fixture.schema)
        .await
        .map_err(|e| format!("init failed: {e}"))?;
    let db = with_case_external_blob_policy(db, case)?;
    let session = case_session(db, case)?;
    seed_case(&session, fixture, case.needs_indices).await?;
    Ok((session, uri, dir))
}

/// The case's materialized `--- csv` base, installed on a fresh handle so a
/// `load csv` step reads its fixture under the same policy any source meets.
fn with_case_external_blob_policy(db: Omnigraph, case: &Case) -> Result<Omnigraph, String> {
    match &case.external_blob_policy {
        Some(policy) => db
            .with_external_blob_policy(policy.clone())
            .map_err(|e| format!("csv fixture policy: {e}")),
        None => Ok(db),
    }
}

fn execute_case<'a>(
    case: &'a Case,
    path: &'a Path,
    bless: bool,
) -> futures::future::BoxFuture<'a, Result<(), String>> {
    if let Err(error) = in_process_second_publisher() {
        return futures::future::ready(Err(error)).boxed();
    }
    let in_process = SecondPublisher::Off.catalog();
    match case.catalog().filter(|required| *required != in_process) {
        Some(required) => {
            println!(
                "GQT not run: {}: its `# catalog: {}` requirement is not met in process, where the catalog is the {}",
                stem_of(path),
                required.spelling(),
                in_process.spelling()
            );
            futures::future::ready(Ok(())).boxed()
        }
        None => execute_case_on_engine(case, path, bless, None, None),
    }
}

/// The in-process verdict of a parsed case on a fresh engine, as the
/// corpus run reaches it, for a conformance test that compares executors.
pub async fn execute_in_process(case: &Case, path: &Path) -> Result<(), String> {
    execute_case(case, path, false).await
}

/// The served verdict of a parsed case against `target`, under the same
/// host the corpus run uses.
pub async fn execute_served(case: &Case, target: &ServerTarget) -> Result<(), String> {
    execute_case_on_server(case, target).await
}

fn execute_case_on_server<'a>(
    case: &'a Case,
    target: &'a ServerTarget,
) -> futures::future::BoxFuture<'a, Result<(), String>> {
    omnigraph_gqt_core::execute_steps_served(case, target, &PLAIN_HOST, &PLAIN_HOST)
}

fn execute_case_on_engine<'a>(
    case: &'a Case,
    path: &'a Path,
    bless: bool,
    store: Option<&'a str>,
    base: Option<&'a str>,
) -> futures::future::BoxFuture<'a, Result<(), String>> {
    execute_case_inner(case, path, bless, store, base).boxed()
}

/// With `base`, the `--store` root is opened as a clone read through to that
/// graph (`Omnigraph::open_clone`); without it, as the graph it holds.
async fn execute_case_inner(
    case: &Case,
    path: &Path,
    bless: bool,
    store: Option<&str>,
    base: Option<&str>,
) -> Result<(), String> {
    case.admit_store(store)?;
    if let Some(uri) = store {
        let db = match base {
            Some(base) => Omnigraph::open_clone(base, uri).await,
            None => Omnigraph::open(uri).await,
        }
        .map_err(|e| format!("open failed: {e}"))?;
        let db = with_case_external_blob_policy(db, case)?;
        let session = case_session(db, case)?;
        let host = GqtHost {
            base: base.map(str::to_owned),
            layout: None,
            pass: Pass(0),
        };
        return omnigraph_gqt_core::execute_steps(
            case, path, bless, session, uri, None, &host, &host,
        )
        .await
        .map(|_| ());
    }
    let passes = if bless { 1 } else { case.plain_passes() };
    for pass in (0..passes).map(Pass) {
        let (session, uri, _dir) = open_case_store(case).await?;
        let host = GqtHost {
            base: None,
            layout: None,
            pass,
        };
        omnigraph_gqt_core::execute_steps(case, path, bless, session, &uri, None, &host, &host)
            .await
            .map_err(|e| {
                if passes == 1 {
                    e
                } else {
                    format!("{e}\n({})", pass_note(case, pass, passes))
                }
            })?;
    }
    Ok(())
}

/// The sentence a red pass carries: which pass of how many, and the session
/// order each free-running block ran in, so the reader of a red on pass 3
/// sees which order failed without the `concurrent_block` observation.
fn pass_note(case: &Case, pass: Pass, passes: usize) -> String {
    let orders: Vec<String> = case
        .items
        .iter()
        .filter_map(|item| match item {
            Item::Step(Step::Concurrent(block)) if block.is_free_running() => Some(format!(
                "step {} ran its sessions in the order {}",
                block.ordinal,
                block.order_labels(pass).join(", ")
            )),
            _ => None,
        })
        .collect();
    format!("pass {} of {passes}: {}", pass.0, orders.join("; "))
}

#[cfg(tokio_unstable)]
async fn execute_case_with_storage(
    case: &Case,
    path: &Path,
    uri: &str,
    storage: Arc<dyn StorageAdapter>,
    prepared: Option<&str>,
) -> Result<(), String> {
    let db = match (prepared, case.fixture.as_ref()) {
        (Some(mounted), _) => {
            PLAIN_HOST.observe(|| mounted.to_string());
            Omnigraph::open_with_storage(uri, storage.clone())
                .await
                .map_err(|e| format!("open failed: {e}"))?
        }
        (None, Some(fixture)) => {
            Omnigraph::init_with_storage(uri, &fixture.schema, storage.clone(), Default::default())
                .await
                .map_err(|e| format!("init failed: {e}"))?
        }
        (None, None) => return Err("invalid_case: DST requires schema and seed, or --store".into()),
    };
    let db = with_case_external_blob_policy(db, case)?;
    let session = case_session(db, case)?;
    if let (None, Some(fixture)) = (prepared, case.fixture.as_ref()) {
        seed_case(&session, fixture, case.needs_indices).await?;
    }
    omnigraph_gqt_core::execute_steps(
        case,
        path,
        false,
        session,
        uri,
        Some(storage),
        &PLAIN_HOST,
        &PLAIN_HOST,
    )
    .await
    .map(|_| ())
}

async fn run_concurrent_step(
    observer: &impl Observer,
    session: &Session,
    case: &Case,
    step: &ConcurrentStep,
    pass: Pass,
) -> Result<(), StepFail> {
    let label = format!("step {} (concurrent)", step.ordinal);
    let fail = |message: String| StepFail::new(label.clone(), message);
    if !dst_runner::active() {
        if step.is_free_running() {
            let order = permutation(step.sessions.len(), pass);
            return omnigraph_gqt_core::run_free_running_block(observer, session, step, &order)
                .await;
        }
        return Err(fail(
            "a concurrent block with an `order:` line runs under the DST runner only; its environment is omnigraph-engine-dst".into(),
        ));
    }
    let line = case.source_lines.get(&step.ordinal).map(|l| *l as u64);
    let run = concurrent::Run::begin(step, concurrent::starve_budget(case.runner.timeout_ms));
    let _stop = run.stop_guard();
    let sessions = step.sessions.iter().enumerate().map(|(index, op)| {
        let ctx = measure::SessionCtx::new(
            index,
            measure::session_label(&op.label, step.ordinal as u64, line, op.kind.name()),
            run.draining_flag(),
        );
        let run = Arc::clone(&run);
        let scoped = measure::SESSION.scope(ctx, async move {
            let outcome = match run.start_session(index).await {
                Ok(()) => run_session(observer, session, op, 0).await,
                Err(aborted) => Err(aborted),
            };
            let script = run.finish_session(index).await;
            (outcome, script)
        });
        #[cfg(tokio_unstable)]
        let scoped = dst_runner::atomic_lance_cpu(scoped);
        scoped
    });
    let results = concurrent::join_in_order(sessions.collect()).await;
    let block = run.end();
    let sessions_evidence: Vec<Value> = step
        .sessions
        .iter()
        .zip(&results)
        .map(|(op, (outcome, script))| {
            serde_json::json!({
                "label": op.label,
                "outcome": if outcome.is_ok() { "ok" } else { "failed" },
                "message": outcome.as_ref().err(),
                "script": script.as_ref().err(),
            })
        })
        .collect();
    let conflicts: Vec<Option<u32>> = results
        .iter()
        .map(|(outcome, _)| outcome.as_ref().ok().map(|report| report.conflicts))
        .collect();
    record_concurrent_outcome(step.ordinal, &sessions_evidence, &conflicts, &block);
    if let Some(failure) = block.failure {
        return Err(fail(failure));
    }
    for (op, (outcome, _)) in step.sessions.iter().zip(&results) {
        if let Err(message) = outcome {
            return Err(fail(format!("session `{}`: {message}", op.label)));
        }
    }
    omnigraph_gqt_core::readback_dealt_rows(observer, session, step, 1)
        .await
        .map_err(fail)
}

/// The block's evidence row, replay-compared, and its measurements: the
/// grants with their wall times, the unattributed requests and each
/// session's authority conflicts, which differ between replays of one seed.
fn record_concurrent_outcome(
    ordinal: usize,
    sessions: &[Value],
    conflicts: &[Option<u32>],
    block: &concurrent::Outcome,
) {
    dst_runner::finish_concurrent_observations();
    dst_runner::record(
        "concurrent_block",
        serde_json::json!({
            "sessions": sessions,
            "stuck_at": block.stuck_at.map(|at| at + 1),
            "failure": block.failure,
        }),
    );
    measure::push_detail(serde_json::json!({
        "slot": "concurrent",
        "step": ordinal,
        "value": {
            "grants": block.log,
            "wall_ms": block.wall_ms,
            "unattributed": block.unattributed,
            "authority_conflicts": conflicts,
        },
    }));
}

pub async fn run_case(path: PathBuf, bless: bool) -> Result<(), String> {
    let stem = stem_of(&path);
    let text = std::fs::read_to_string(&path).map_err(|e| format!("cannot read case file: {e}"))?;
    let mut case = parse_case(&stem, &text).map_err(|e| format!("refused: {e}"))?;
    case.admit_store(None)?;
    if case.runner.environments.len() != 1
        || !matches!(
            case.runner.environments[0].execution,
            Execution::Engine { .. }
        )
    {
        return Err("DST cases require the file dispatcher; the async normal runner cannot execute mode: dst".into());
    }
    case.runner.environments[0].admit(case.needs_dst())?;
    let csv_dir = tempfile::tempdir().map_err(|e| format!("tempdir failed: {e}"))?;
    case.materialize_csv_fixtures(csv_dir.path())
        .map_err(|e| format!("refused: {e}"))?;
    execute_case(&case, &path, bless).await
}

pub fn corpus_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("cases")
}

pub fn bless_from_env() -> Result<bool, String> {
    match std::env::var(BLESS_ENV) {
        Err(std::env::VarError::NotPresent) => Ok(false),
        Err(std::env::VarError::NotUnicode(v)) => Err(format!(
            "invalid_case: {BLESS_ENV} requires UTF-8, got {v:?}"
        )),
        Ok(v) if v == "1" => Ok(true),
        Ok(v) if v == "0" || v.is_empty() => Ok(false),
        Ok(v) => Err(format!(
            "invalid_case: {BLESS_ENV} takes 1 (or 0/empty/unset), got `{v}`"
        )),
    }
}

pub fn second_publisher_from_env() -> Result<SecondPublisher, String> {
    match std::env::var(SECOND_PUBLISHER_ENV) {
        Err(std::env::VarError::NotPresent) => Ok(SecondPublisher::Off),
        Err(std::env::VarError::NotUnicode(v)) => Err(format!(
            "invalid_case: {SECOND_PUBLISHER_ENV} requires UTF-8, got {v:?}"
        )),
        Ok(v) if v.is_empty() => Ok(SecondPublisher::Off),
        Ok(v) => SecondPublisher::from_spelling(&v).ok_or_else(|| {
            format!(
                "invalid_case: {SECOND_PUBLISHER_ENV} takes off or graph_log (or empty/unset), got `{v}`"
            )
        }),
    }
}

/// A case run in this process opens its engines under `off`: the switch is a
/// worker's, installed before the worker opens a graph.
fn in_process_second_publisher() -> Result<(), String> {
    refuse_in_process(second_publisher_from_env()?)
}

/// The refusal of [`in_process_second_publisher`] for a value read already.
fn refuse_in_process(value: SecondPublisher) -> Result<(), String> {
    match value {
        SecondPublisher::Off => Ok(()),
        value => Err(format!(
            "invalid_case: {SECOND_PUBLISHER_ENV}={} reaches a worker alone; this case runs in process",
            value.spelling()
        )),
    }
}

pub fn case_budget_from_env() -> Duration {
    Duration::from_secs(env_positive(CASE_TIMEOUT_ENV).unwrap_or(DEFAULT_CASE_TIMEOUT_SECS))
}

pub fn stem_of(path: &Path) -> String {
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("<non-utf8>")
        .to_string()
}

pub fn env_positive(name: &str) -> Option<u64> {
    let value = std::env::var(name).ok()?;
    if value.trim().is_empty() {
        return None;
    }
    match value.trim().parse::<u64>() {
        Ok(n) if n > 0 => Some(n),
        _ => panic!("{name} takes a positive integer, got `{value}`"),
    }
}

pub fn settings_override_refusal(
    lookup: impl Fn(&'static str) -> Option<OsString>,
) -> Option<String> {
    DEFINITIONS
        .iter()
        .find_map(|spec| {
            let value = lookup(spec.env)?;
            Some(format!(
                "{}={} is set; logic tests run under the case's own settings, unset it (a case \
                 that must run one value writes `set {} = <value>;` in a `--- mutate` step)",
                spec.env,
                value.to_string_lossy(),
                spec.name
            ))
        })
        .or_else(|| {
            RETIRED_SETTING_ENVIRONMENT.into_iter().find_map(|name| {
                let value = lookup(name)?;
                Some(format!(
                    "{name}={} is set; it names no setting any more and decides nothing, unset it",
                    value.to_string_lossy()
                ))
            })
        })
}

pub fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

pub async fn run_bounded<F>(stem: &str, budget: Duration, case: F) -> CaseOutcome
where
    F: Future<Output = Result<(), String>>,
{
    let started = Instant::now();
    let case = AssertUnwindSafe(case).catch_unwind();
    let result = match tokio::time::timeout(budget, case).await {
        Ok(Ok(result)) => result,
        Ok(Err(payload)) => Err(format!(
            "case panicked: {}",
            panic_message(payload.as_ref())
        )),
        Err(_) => Err(format!(
            "case exceeded its budget of {:.2}s ({CASE_TIMEOUT_ENV} overrides the default of \
             {DEFAULT_CASE_TIMEOUT_SECS}s; libtest's --test-threads sets how many cases run \
             concurrently; a case over budget belongs in a `heavy-repro:` `#[ignore]`d test, \
             not the corpus)",
            budget.as_secs_f64()
        )),
    };
    CaseOutcome {
        stem: stem.to_string(),
        elapsed: started.elapsed(),
        result,
        notes: Vec::new(),
    }
}

pub async fn run_case_bounded(path: PathBuf, budget: Duration, bless: bool) -> CaseOutcome {
    let stem = stem_of(&path);
    run_bounded(&stem, budget, run_case(path, bless)).await
}

#[cfg(test)]
mod tests;

/// One read judged against the core reference interpreter, for the
/// generated laws (`tests/integration/law_*.rs`): both answers rendered,
/// and the corpus's verdict on them ([`omnigraph_gqt_core::judge_reference`]).
#[derive(Debug)]
pub struct ReferenceJudgment {
    pub engine: String,
    pub reference: String,
    pub verdict: Result<(), String>,
    /// The Lean specification's judgment of the same read, where an oracle
    /// is configured ([`formal::ORACLE_ENV`]).
    pub formal: Option<FormalJudgment>,
}

/// The Lean specification's answer for one read, and how it compares with
/// the reference interpreter's.
#[derive(Debug)]
pub struct FormalJudgment {
    /// The answer, rendered.
    pub answer: String,
    /// `None` where the specification does not evaluate the read yet: no
    /// verdict, never agreement.
    pub agreement: Option<formal::Agreement>,
}

/// One read's answers: the engine's, the reference interpreter's with its
/// order flag, and the Lean specification's where an oracle is configured.
#[derive(Debug)]
pub struct Answers {
    pub engine: Result<Vec<Value>, omnigraph_gqt_core::EngineRefusal>,
    pub reference: Result<(Vec<Value>, bool), ReferenceRefusal>,
    pub formal: Option<formal::FormalAnswer>,
}

/// The read `name` of `source`, checked against `session`'s catalog.
pub fn checked_read(
    session: &Session,
    source: &str,
    name: &str,
) -> Result<omnigraph_compiler::ir::core::CoreRead, String> {
    use omnigraph_compiler::ir::core::CoreDecl;
    let catalog = session.catalog();
    let checked = omnigraph_compiler::query::check::check_source(&catalog, source)
        .map_err(|d| format!("the source does not parse: {}: {}", d.code, d.message))?;
    match checked.into_iter().find(|(n, _)| n == name).map(|(_, r)| r) {
        Some(Ok(checked)) => match checked.core {
            CoreDecl::Read(read) => Ok(*read),
            CoreDecl::Write(_) => Err(format!("`{name}` is a write")),
        },
        Some(Err(d)) => Err(format!(
            "the checker refuses `{name}`: {}: {}",
            d.code, d.message
        )),
        None => Err(format!("no declaration `{name}`")),
    }
}

/// Runs the read `name` of `source` on `session`'s `main`, on the reference
/// interpreter and, where an oracle is configured, on the Lean
/// specification, the last two over one export of the same branch. A
/// compile-time refusal is an error: the read has no core term, so there is
/// nothing to compare.
pub async fn answers(
    session: &Session,
    source: &str,
    name: &str,
    params: &omnigraph_compiler::ParamMap,
) -> Result<Answers, String> {
    use omnigraph_gqt_core::EngineRefusal;
    let read = checked_read(session, source, name)?;
    let target = omnigraph::db::ReadTarget::branch("main");
    let engine = match session.query(target.clone(), source, name, params).await {
        Ok(result) => match result.to_rust_json() {
            Ok(Value::Array(rows)) => Ok(rows),
            Ok(other) => return Err(format!("the engine rendered {other}")),
            Err(e) => return Err(format!("the engine's rows did not render: {e}")),
        },
        Err(error) => match EngineRefusal::of(&error) {
            EngineRefusal::Static => {
                return Err(format!("the engine refused at compile time: {error}"));
            }
            refusal => Err(refusal),
        },
    };
    let snapshot = exported(session, &target).await;
    let reference = match &snapshot {
        Ok(snapshot) => snapshot.reference_answer(&read, params)?,
        Err(refusal) => Err(refusal.clone()),
    };
    let formal = match &snapshot {
        Ok(snapshot) => snapshot.formal_answer(&read, params)?,
        Err(_) => None,
    };
    Ok(Answers {
        engine,
        reference,
        formal,
    })
}

/// What the binding rule (`formal/GQ/Spec/Bind.lean`) says of `params` for
/// the declarations of the read `name` of `source`, checked against
/// `session`'s catalog: the table every reader's binding is held to. `None`
/// where no oracle is configured.
pub fn binding_verdict(
    session: &Session,
    source: &str,
    name: &str,
    params: &omnigraph_compiler::ParamMap,
) -> Result<Option<formal::BindingVerdict>, String> {
    let Some(oracle) = formal::oracle()? else {
        return Ok(None);
    };
    let read = checked_read(session, source, name)?;
    oracle.binding(&read, params).map(Some)
}

/// The claims of the Lean witness `name` that do not hold over the Lean
/// specification's answers for the witness's reads, compiled from `sources`
/// (each a read's name and GQ text) against `session`'s catalog and run on
/// its `main`.
pub async fn failed_witness_claims(
    session: &Session,
    name: &str,
    sources: &[(String, String)],
) -> Result<Vec<String>, String> {
    let oracle =
        formal::oracle()?.ok_or_else(|| format!("{} names no oracle", formal::ORACLE_ENV))?;
    let reads = sources
        .iter()
        .map(|(read, source)| checked_read(session, source, read))
        .collect::<Result<Vec<_>, _>>()?;
    let target = omnigraph::db::ReadTarget::branch("main");
    let snapshot = exported(session, &target)
        .await
        .map_err(|refusal| refusal.to_string())?;
    let graph = snapshot
        .graph
        .as_ref()
        .map_err(|refusal| refusal.to_string())?;
    oracle.failed_claims(name, &snapshot.catalog, graph, &reads)
}

/// Runs the read `name` of `source` on `session`'s `main` and on the
/// reference interpreter over the same branch, judged as the corpus judges
/// a read step: as ordered rows when `ordered`, as bags otherwise, or as
/// the same refusal. Where an oracle is configured the Lean specification
/// answers too, and its answer is compared with the reference's under the
/// same rule ([`ReferenceJudgment::formal`]).
pub async fn judge_read_against_reference(
    session: &Session,
    source: &str,
    name: &str,
    params: &omnigraph_compiler::ParamMap,
    ordered: bool,
) -> Result<ReferenceJudgment, String> {
    use omnigraph_gqt_core::judge_reference;
    let Answers {
        engine,
        reference,
        formal,
    } = answers(session, source, name, params).await?;
    let engine = engine.map(|rows| (rows, ordered));
    let reference = reference.map(|(rows, _)| rows);
    let formal = formal.map(|answer| FormalJudgment {
        answer: answer.render(),
        agreement: match answer {
            formal::FormalAnswer::Rows(rows, _) => {
                Some(formal::compare(&Ok(rows), &reference, ordered))
            }
            formal::FormalAnswer::Refused(refusal) => {
                Some(formal::compare(&Err(refusal), &reference, ordered))
            }
            formal::FormalAnswer::Unsupported(_) => None,
        },
    });
    let render_engine = match &engine {
        Ok((rows, _)) => Value::Array(rows.clone()).to_string(),
        Err(refusal) => format!("refused: {refusal:?}"),
    };
    let render_reference = match &reference {
        Ok(rows) => Value::Array(rows.clone()).to_string(),
        Err(refusal) => format!("refused: {refusal}"),
    };
    Ok(ReferenceJudgment {
        verdict: judge_reference(&reference, &engine),
        engine: render_engine,
        reference: render_reference,
        formal,
    })
}

/// A physical layout of a case's seeded graph (the layout variants,
/// `tests/gq_layout_tests.rs`): the same rows stored and indexed four ways,
/// under which every direct-engine case must keep its expected rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    /// `a`: no index is built, so every read scans.
    NoIndexes,
    /// `b`: every index the schema declares is built.
    Indexed,
    /// `c`: every index built, then the seed's second half of keyed nodes
    /// written again, so their rows sit in fragments no index covers and
    /// the uncovered tail is scanned beside the index.
    PartialCoverage,
    /// `d`: the seed's second half and then its first quarter of keyed
    /// nodes written again, leaving several fragments with deleted rows and
    /// their re-inserted copies, then every index built.
    Fragmented,
}

impl Layout {
    pub const ALL: [Layout; 4] = [
        Layout::NoIndexes,
        Layout::Indexed,
        Layout::PartialCoverage,
        Layout::Fragmented,
    ];

    pub fn letter(self) -> char {
        match self {
            Layout::NoIndexes => 'a',
            Layout::Indexed => 'b',
            Layout::PartialCoverage => 'c',
            Layout::Fragmented => 'd',
        }
    }

    pub fn of_letter(letter: char) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|layout| layout.letter() == letter)
    }
}

/// The verdict of `case` with its seed stored in `layout`: every step runs
/// as in the corpus, the reference comparison included, except that a
/// step's `--- expect plan` is not held (it names the case's own access
/// path).
pub async fn execute_with_layout(case: &Case, path: &Path, layout: Layout) -> Result<(), String> {
    let fixture = case
        .fixture
        .as_ref()
        .ok_or("invalid_case: a layout variant needs the case's schema and seed")?;
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir failed: {e}"))?;
    let uri = dir
        .path()
        .to_str()
        .ok_or_else(|| "temp path is not utf-8".to_string())?
        .to_string();
    let db = Omnigraph::init(&uri, &fixture.schema)
        .await
        .map_err(|e| format!("init failed: {e}"))?;
    let db = with_case_external_blob_policy(db, case)?;
    let session = case_session(db, case)?;
    // The fixture as the corpus seeds it (its rows and declared branches),
    // without index preparation: the layout decides the indexes.
    seed_case(&session, fixture, false).await?;
    let index = |session: &Session| {
        let session = session.clone();
        async move {
            session
                .ensure_indices_as(None)
                .await
                .map(|_| ())
                .map_err(|e| format!("ensure_indices failed: {e}"))
        }
    };
    match layout {
        Layout::NoIndexes => {}
        Layout::Indexed => index(&session).await?,
        Layout::PartialCoverage => {
            index(&session).await?;
            rewrite_keyed_nodes(&session, &fixture.seed, |i, n| i >= n / 2).await?;
        }
        Layout::Fragmented => {
            rewrite_keyed_nodes(&session, &fixture.seed, |i, n| i >= n / 2).await?;
            rewrite_keyed_nodes(&session, &fixture.seed, |i, n| i < n.div_ceil(4)).await?;
            index(&session).await?;
        }
    }
    let host = GqtHost {
        base: None,
        layout: Some(layout),
        pass: Pass(0),
    };
    omnigraph_gqt_core::execute_steps(case, path, false, session, &uri, None, &host, &host)
        .await
        .map(|_| ())
}

/// Writes again, by key (`LoadMode::Replace`), the seed lines of keyed node
/// types that `pick(position, count)` selects: the same logical rows, moved
/// to a new fragment with their old copies deleted. A generated seed is
/// left as it is.
async fn rewrite_keyed_nodes(
    session: &Session,
    seed: &omnigraph_gqt_core::Seed,
    pick: impl Fn(usize, usize) -> bool,
) -> Result<(), String> {
    let omnigraph_gqt_core::Seed::Inline(text) = seed else {
        return Ok(());
    };
    let catalog = session.catalog();
    let keyed: Vec<&str> = text
        .lines()
        .filter(|line| {
            serde_json::from_str::<Value>(line).ok().is_some_and(|row| {
                row.get("type")
                    .and_then(Value::as_str)
                    .and_then(|t| catalog.node_types.get(t))
                    .is_some_and(|node| node.key.is_some())
            })
        })
        .collect();
    let n = keyed.len();
    let picked: Vec<&str> = keyed
        .into_iter()
        .enumerate()
        .filter(|(i, _)| pick(*i, n))
        .map(|(_, line)| line)
        .collect();
    if picked.is_empty() {
        return Ok(());
    }
    session
        .load_jsonl(&picked.join("\n"), omnigraph::loader::LoadMode::Replace)
        .await
        .map(|_| ())
        .map_err(|e| format!("layout rewrite failed: {e}"))
}
