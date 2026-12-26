//! GQT parsing, expectation checking, and execution over a supplied session.
#![recursion_limit = "512"]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::FutureExt as _;
use omnigraph::db::{
    MergeOutcome, Omnigraph, OptimizeReport, OptimizeRequest, ReadTarget, SnapshotId,
};
use omnigraph::instrumentation::{QueryIoProbes, capture_query_io_probes, with_query_io_probes};
use omnigraph::loader::LoadMode;
use omnigraph::{MutationReceipt, Session};
use omnigraph_compiler::ir::core::CoreDecl;
use omnigraph_compiler::query::check::{check_query_decl, result_schema};
use omnigraph_compiler::query::file::{
    BranchCreateFrom, BranchDiffSides, BranchRead, BranchStmt, BranchWrite, CommitWrite, EmptyFile,
    FileBody, LoadStmt, MutationWriteMode, Param, QueryDecl, SettingStmt, UnattachedBase,
    show_statement_name,
};
use omnigraph_compiler::query::parser::parse_query;
use omnigraph_compiler::query::syntax::{
    Arg, DeclBody, Element, Expr, LetValue, Pattern, ReadBody, RelExpr,
};
use omnigraph_compiler::query::value::Literal;
use omnigraph_compiler::schema::parser::parse_schema;
use omnigraph_compiler::settings::{
    DecisionPin, SessionSettings, SettingId, SettingRow, Traversal,
};
use omnigraph_compiler::{
    JsonParamMode, PropType, QueryResult, ScalarType, json_params_to_param_map,
};
use omnigraph_planner::{BoundPlan, PhysicalNode};
use serde_json::Value;

mod bench;
mod capability;
pub mod concurrent;
pub mod diagnostic;
mod generate;
mod host;
mod process;
pub mod runner_config;
mod served;
mod yaml;
pub use bench::{BenchSection, MAX_DURATION_SECONDS, MAX_WARMUP_SECONDS, Sweep};
pub use capability::{Capability, NEED_TABLE, Need, SERVER_OFFERS, admit_capabilities};
pub use concurrent::{
    ConcurrentStep, Dealt, MergeOp, Pass, SessionExpect, SessionKind, SessionOp, Worker,
};
pub use diagnostic::{CaseError, CaseErrorCode, CaseErrors};
use diagnostic::{nearest, suggestion};
pub use generate::{BRANCH_MARKER, Branches, Generated, GeneratedParams, Seed};

/// A step's `--- params`: a literal JSON body under the loop's substitution
/// rule, or a generated recipe, which takes no substitution.
#[derive(Debug)]
pub enum ParamsInput {
    Literal(String),
    Generated(GeneratedParams),
}
pub use host::{
    ExecutionHost, Observer, PlainHost, SCRIPTED_HOST_WORKERS, admit_ungated_case, admit_workers,
    admit_workers_within, run_block_once,
};
use omnigraph::storage::StorageAdapter;
pub use process::{
    PROCESS_STATS_RECORD, ProcessTarget, admit_process_workload, execute_measured_process,
};
pub use runner_config::{
    CORPUS_TIMEOUT_MS, Execution, RunnerConfig, SeamDirective, corpus_admission, parse_runner,
    parse_seam,
};

/// The case format's version: one number, bumped whenever `grammar_text()`
/// changes, pinned by the grammar golden under `tests/grammar/`.
pub const GQT_FORMAT_VERSION: u32 = 2;
pub use served::{
    SeededTable, ServedSession, ServerTarget, admit_served, admit_served_workload,
    execute_measured_served, execute_steps_served, provision_served, server_ready,
    server_source_commit,
};

mod load_plan;
mod plan;
mod report;
mod shape;
use load_plan::{LoadPlanExpect, load_plan_mismatch, parse_load_plan_body};
use plan::{
    PlanExpect, parse_pin_body, parse_plan_body, plan_mismatch, resolved_pins, untaken_pins,
    validate_plan_columns,
};

use shape::{
    ShapeExpect, ShapeLine, ShapeType, bless_shape_lines, parse_shape_body, shape_mismatch,
    spell_shape_line,
};

#[derive(Debug)]
pub struct Case {
    input_text: String,
    pub runner: RunnerConfig,
    pub seams: BTreeMap<usize, Vec<SeamDirective>>,
    /// `--- expect requests` sections, by the ordinal of the step each bounds.
    pub requests: BTreeMap<usize, RequestExpect>,
    /// `--- pin` sections, by the ordinal of the query step each pins. A
    /// line's choice may still hold the enclosing loop's `${var}`.
    pub pins: BTreeMap<usize, Vec<DecisionPin>>,
    pub source_lines: BTreeMap<usize, usize>,
    pub fixture: Option<Fixture>,
    /// The harness-only traversal setting; any header requests index preparation.
    /// `auto` retains cost selection, while `indexed` and `csr` check the forced path.
    traversal: Option<&'static str>,
    /// The `# csv_slice_bytes:` pin: the bytes one `load csv` parse partition
    /// owns and the slice it reads at once, so a small source cuts partitions.
    csv_slice_bytes: Option<usize>,
    /// The `# overwrite_chunk_rows:` pin: the rows one `load csv` overwrite
    /// chunk holds before its writer takes it.
    overwrite_chunk_rows: Option<usize>,
    /// The `# writer: held` pin: the case's process claims the writer epoch
    /// of `main` after the fixture loads and before the first step.
    writer_held: bool,
    /// The `# layout: skipped <letters>: <reason>` opt-out: the physical
    /// layouts (`a` to `d`, `gq_layout_tests.rs`) the case is not re-run
    /// under, and why.
    pub layout_skips: Option<(Vec<char>, String)>,
    /// The `# catalog:` requirement: the catalog implementation the case's
    /// expectations hold under. A run on the other one executes nothing.
    catalog: Option<CatalogRequirement>,
    pub items: Vec<Item>,
    pub needs_indices: bool,
    /// `--- csv <name>` sections: the CSV text a `load csv "<name>"` step
    /// reads, by name, until the runner materializes them beside the store.
    pub csv_sections: BTreeMap<String, String>,
    /// The external Blob policy the runner installs on every handle of the
    /// case, set by [`Case::materialize_csv_fixtures`]: one embedded-only
    /// `file://` base over the materialized sections.
    pub external_blob_policy: Option<omnigraph::ExternalBlobPolicy>,
    /// The `--- bench` section: the run of the case's measured block.
    pub bench: Option<BenchSection>,
    /// The value this parse bound the section's swept name to.
    swept: Option<u64>,
}

/// The catalog implementation a `# catalog:` header requires: `chain` for a
/// case whose expectations name `__manifest` versions (a scripted put or head
/// of `__manifest/_versions/`), `log` for one that names log entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogRequirement {
    Chain,
    Log,
}

impl CatalogRequirement {
    pub const fn spelling(self) -> &'static str {
        match self {
            Self::Chain => "chain",
            Self::Log => "log",
        }
    }
}

/// The key under which the request ledger reports a step's request total,
/// beside its `<class>.<verb>` counts.
pub const TOTAL_REQUESTS: &str = "total";

/// How a line of `--- expect requests` compares the step's count to its number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestBound {
    /// `<=`: the step may make that many requests or fewer.
    AtMost,
    /// `=`: the step makes that many requests, no more and no fewer.
    Exactly,
}

/// What a line of `--- expect requests` counts: every request of the step,
/// one class as the ledger spells it, or every class under a prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestPattern {
    Total,
    Class(String),
    Prefix(String),
}

impl RequestPattern {
    /// `total`, a class of lowercase letters, digits, `_` and `.`, or such a
    /// prefix ending in `*`; anything else is no pattern.
    fn parse(text: &str) -> Option<Self> {
        let shape = !text.is_empty()
            && text.chars().all(|c| {
                c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '_' | '.' | '*')
            })
            && text.find('*').is_none_or(|at| at == text.len() - 1);
        shape.then(|| match text.strip_suffix('*') {
            Some(prefix) => Self::Prefix(prefix.to_string()),
            None if text == TOTAL_REQUESTS => Self::Total,
            None => Self::Class(text.to_string()),
        })
    }

    /// The step's count under the pattern; a class the ledger never spelled counts 0.
    fn count(&self, counts: &BTreeMap<String, u64>) -> u64 {
        match self {
            Self::Total => counts.get(TOTAL_REQUESTS).copied().unwrap_or(0),
            Self::Class(class) => counts.get(class).copied().unwrap_or(0),
            Self::Prefix(prefix) => counts
                .iter()
                .filter(|(class, _)| *class != TOTAL_REQUESTS && class.starts_with(prefix))
                .map(|(_, count)| *count)
                .sum(),
        }
    }
}

impl std::fmt::Display for RequestPattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Total => f.write_str(TOTAL_REQUESTS),
            Self::Class(class) => f.write_str(class),
            Self::Prefix(prefix) => write!(f, "{prefix}*"),
        }
    }
}

/// One line of `--- expect requests`: the pattern, the comparison, the number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestLine {
    pub pattern: RequestPattern,
    pub bound: RequestBound,
    pub number: u64,
}

/// What an `--- expect requests` section holds one step's store requests to,
/// one [`RequestLine`] per pattern.
#[derive(Debug, Clone)]
pub struct RequestExpect {
    pub lines: Vec<RequestLine>,
}

impl RequestExpect {
    /// The lines `counts` breaks, `<pattern>: <count> above <n>` for `<=` and
    /// `<pattern>: <count>, not <n>` for `=`; `counts` holds the step's
    /// classes and [`TOTAL_REQUESTS`].
    pub fn broken(&self, counts: &BTreeMap<String, u64>) -> Vec<String> {
        self.lines
            .iter()
            .filter_map(|line| {
                let count = line.pattern.count(counts);
                let (pattern, number) = (&line.pattern, line.number);
                match line.bound {
                    RequestBound::AtMost => {
                        (count > number).then(|| format!("{pattern}: {count} above {number}"))
                    }
                    RequestBound::Exactly => {
                        (count != number).then(|| format!("{pattern}: {count}, not {number}"))
                    }
                }
            })
            .collect()
    }
}

/// The body of `--- expect requests`: one `<pattern> <= <N>` or
/// `<pattern> = <N>` line per pattern.
fn parse_requests_body(body: &[(usize, &str)]) -> Result<RequestExpect, CaseError> {
    let mut lines: Vec<RequestLine> = Vec::new();
    for (index, line) in body {
        let text = line.trim();
        if text.is_empty() {
            continue;
        }
        let split = text
            .split_once("<=")
            .map(|(pattern, number)| (pattern, RequestBound::AtMost, number))
            .or_else(|| {
                text.split_once('=')
                    .map(|(pattern, number)| (pattern, RequestBound::Exactly, number))
            });
        let parsed = split.and_then(|(pattern, bound, number)| {
            let pattern = RequestPattern::parse(pattern.trim())?;
            let number = parse_plain_count(number.trim())? as u64;
            Some(RequestLine {
                pattern,
                bound,
                number,
            })
        });
        let Some(parsed) = parsed else {
            return Err(CaseError::new(
                CaseErrorCode::BodyShape,
                format!(
                    "`--- expect requests` lines are `<class> <= <N>` or `<class> = <N>`, got `{text}`"
                ),
            )
            .fix("write `total`, `<realm>_<kind>.<verb>` or `<prefix>*`, then `<= <N>` for at most or `= <N>` for exactly, one per line")
            .at_line(index + 1));
        };
        if lines
            .iter()
            .any(|earlier| earlier.pattern == parsed.pattern)
        {
            return Err(CaseError::new(
                CaseErrorCode::BodyShape,
                format!("`{}` appears twice", parsed.pattern),
            )
            .at_line(index + 1));
        }
        lines.push(parsed);
    }
    if lines.is_empty() {
        return Err(CaseError::new(
            CaseErrorCode::BodyShape,
            "`--- expect requests` expects nothing; give at least one `<class> <= <N>` or `<class> = <N>` line",
        ));
    }
    Ok(RequestExpect { lines })
}

#[derive(Debug)]
pub struct Fixture {
    pub schema: String,
    pub seed: Seed,
    /// The `--- branches` section after the seed, when the case declares one.
    pub branches: Option<Branches>,
    /// The sections above as the case spells them, a swept name bound.
    pub source: String,
}

impl Case {
    /// The `# catalog:` requirement, `None` for a case that runs on either
    /// catalog.
    pub fn catalog(&self) -> Option<CatalogRequirement> {
        self.catalog
    }

    /// The text of a case that holds this case's fixture and nothing else of
    /// it: the schema, the seed, the branches, whether the seeded graph is
    /// indexed and the `catalog` it is born on. Two cases with one recipe seed
    /// equal graphs. `None` for a case without a fixture.
    pub fn fixture_recipe(&self, catalog: CatalogRequirement) -> Option<String> {
        let fixture = self.fixture.as_ref()?;
        let traversal = if self.needs_indices {
            "# traversal: auto\n"
        } else {
            ""
        };
        let catalog = match catalog {
            CatalogRequirement::Chain => "",
            CatalogRequirement::Log => "# catalog: log\n",
        };
        Some(format!(
            "# issue: none\n{traversal}{catalog}\n--- runner\ntimeout_ms: 600000\nenvironments:\n  - target: omnigraph-engine\n    storage: local-filesystem\n\n{}\n",
            fixture.source
        ))
    }

    pub fn admit_store(&self, store: Option<&str>) -> Result<(), String> {
        match (&self.fixture, store) {
            (None, None) => {
                Err("invalid_case: a case without schema and seed requires --store <URI>".into())
            }
            (Some(_), Some(_)) => {
                Err("invalid_case: --store cannot be combined with schema and seed".into())
            }
            (None, Some(_)) => self.admit_lasting_store(),
            (Some(_), None) => Ok(()),
        }
    }

    /// Refuse the `# writer: held` pin on a store that outlives the case: the
    /// claim stays in the store, and every process that holds nothing is
    /// refused its writes there from then on.
    pub fn admit_lasting_store(&self) -> Result<(), String> {
        if self.writer_held {
            return Err(
                "invalid_case: `# writer: held` cannot run on --store or in a bench dataset \
                 or workload: its claim stays in a store that outlives the case"
                    .into(),
            );
        }
        Ok(())
    }

    fn has_loops(&self) -> bool {
        self.items.iter().any(|i| matches!(i, Item::Loop { .. }))
    }

    /// The block a measuring host loops for the `--- bench` section's
    /// duration; every other host runs it as any free-running block.
    pub fn measured_block(&self) -> Option<&ConcurrentStep> {
        self.items.iter().find_map(|item| match item {
            Item::Step(Step::Concurrent(block)) if block.measured => Some(block),
            _ => None,
        })
    }

    /// The name the `--- bench` section sweeps and the value it reads as in
    /// this parse: the one [`parse_case_at`] was given, else the first.
    pub fn swept(&self) -> Option<(&str, u64)> {
        let sweep = self.bench.as_ref()?.sweep.as_ref()?;
        Some((sweep.name.as_str(), self.swept?))
    }

    /// Whether the case needs the DST runner: a seam directive or a
    /// concurrent block with an `order:` line, neither of which the direct
    /// engine can host. A free-running block runs on every host.
    pub fn needs_dst(&self) -> bool {
        !self.seams.is_empty()
            || self.items.iter().any(
                |i| matches!(i, Item::Step(Step::Concurrent(block)) if !block.is_free_running()),
            )
    }

    /// How many passes the plain host runs the case in: one per session
    /// order of its largest free-running block, one with no block.
    pub fn plain_passes(&self) -> usize {
        self.items
            .iter()
            .filter_map(|i| match i {
                Item::Step(Step::Concurrent(block)) if block.is_free_running() => {
                    Some(concurrent::passes(block.sessions.len()))
                }
                _ => None,
            })
            .max()
            .unwrap_or(1)
    }

    /// One line per read step that opts out of the reference comparison,
    /// `step <ordinal> (line <n>): reference skipped: <reason>`, for the
    /// runner to print when it runs the case on the direct engine.
    pub fn reference_skips(&self) -> Vec<String> {
        self.items
            .iter()
            .flat_map(|item| match item {
                Item::Step(step) => std::slice::from_ref(step),
                Item::Loop { steps, .. } => steps.as_slice(),
            })
            .filter_map(|step| match step {
                Step::Query(query) => query.reference_skipped.as_ref().map(|reason| {
                    let line = self
                        .source_lines
                        .get(&query.ordinal)
                        .map_or_else(String::new, |line| format!(" (line {line})"));
                    format!("step {}{line}: reference skipped: {reason}", query.ordinal)
                }),
                _ => None,
            })
            .collect()
    }
}

/// The step's kind as the measure report names it.
pub fn step_kind(step: &Step) -> &'static str {
    match step {
        Step::Query(_) => "query",
        Step::Mutate(_) => "mutate",
        Step::Load(_) => "load",
        Step::Control(_) => "control",
        Step::List(_) => "list",
        Step::Settings(_) => "settings",
        Step::Show(_) => "show",
        Step::BranchRead(_) => "branch read",
        Step::Restart { .. } => "restart",
        Step::Optimize { .. } => "optimize",
        Step::Concurrent(_) => "concurrent",
        Step::ApplySchema(_) => "apply schema",
    }
}

#[derive(Debug)]
pub enum Item {
    Step(Step),
    Loop {
        var: String,
        values: Vec<String>,
        steps: Vec<Step>,
    },
}

#[derive(Debug)]
pub enum Step {
    /// Boxed: a query step carries its expectations and is the largest kind.
    Query(Box<QueryStep>),
    Mutate(MutateStep),
    Load(LoadStep),
    Control(ControlStep),
    List(ListStep),
    Settings(SettingsStep),
    Show(ShowStep),
    BranchRead(BranchReadStep),
    Restart {
        ordinal: usize,
    },
    /// `--- optimize`: the engine's optimize run on `main`, the door the CLI
    /// verb and the server's recorded operation reach; no body, no expect.
    Optimize {
        ordinal: usize,
    },
    Concurrent(ConcurrentStep),
    ApplySchema(ApplySchemaStep),
}

/// `--- apply schema`: the section's body is the whole desired `.pg`
/// schema, applied to the graph as `schema apply` does, which must succeed.
#[derive(Debug)]
pub struct ApplySchemaStep {
    ordinal: usize,
    pub source: String,
}

impl Step {
    pub fn ordinal(&self) -> usize {
        match self {
            Self::Query(s) => s.ordinal,
            Self::Mutate(s) => s.ordinal,
            Self::Load(s) => s.ordinal,
            Self::Control(s) => s.ordinal,
            Self::List(s) => s.ordinal,
            Self::Settings(s) => s.ordinal,
            Self::Show(s) => s.ordinal,
            Self::BranchRead(s) => s.ordinal,
            Self::Restart { ordinal } | Self::Optimize { ordinal } => *ordinal,
            Self::Concurrent(s) => s.ordinal,
            Self::ApplySchema(s) => s.ordinal,
        }
    }

    /// The rows-or-error expect of a read step (`--- query`), which is the
    /// one kind that carries a shape section.
    fn read_expect(&self) -> Option<&QueryExpect> {
        match self {
            Step::Query(step) => Some(&step.expect),
            Step::List(step) => Some(&step.expect),
            Step::Show(step) => Some(&step.expect),
            Step::BranchRead(step) => Some(&step.expect),
            Step::Mutate(_)
            | Step::Load(_)
            | Step::Control(_)
            | Step::Settings(_)
            | Step::Restart { .. }
            | Step::Optimize { .. }
            | Step::Concurrent(_)
            | Step::ApplySchema(_) => None,
        }
    }

    fn read_expect_mut(&mut self) -> Option<&mut QueryExpect> {
        match self {
            Step::Query(step) => Some(&mut step.expect),
            Step::List(step) => Some(&mut step.expect),
            Step::Show(step) => Some(&mut step.expect),
            Step::BranchRead(step) => Some(&mut step.expect),
            Step::Mutate(_)
            | Step::Load(_)
            | Step::Control(_)
            | Step::Settings(_)
            | Step::Restart { .. }
            | Step::Optimize { .. }
            | Step::Concurrent(_)
            | Step::ApplySchema(_) => None,
        }
    }
}

#[derive(Debug)]
pub struct LoadStep {
    ordinal: usize,
    pub branch: String,
    mode: LoadMode,
    generated: Generated,
    expect: WriteExpect,
}

impl LoadStep {
    pub fn call_count(&self) -> u64 {
        self.generated.call_count()
    }
}

#[derive(Debug)]
pub struct QueryStep {
    ordinal: usize,
    pub source: String,
    pub name: String,
    /// The `branch: <name>` header argument; `main` when unspelled.
    pub branch: String,
    /// The `snapshot: $name` header argument: the read runs at the commit
    /// `--- bind commit $name` captured, not on `branch`.
    pub snapshot: Option<String>,
    decl: Box<QueryDecl>,
    params_raw: Option<ParamsInput>,
    expect: QueryExpect,
    /// The match clause carries an unbound traversal, so a successful run
    /// must show at least one Expand on the pinned path.
    expects_expand: bool,
    /// The `--- expect plan` section, checked against the engine's explain
    /// document before the rows.
    plan: Option<PlanExpect>,
    /// `--- reference skipped: <reason>`: the step opts out of the
    /// comparison with the core reference interpreter, which every read step
    /// on the direct engine otherwise makes; the runner prints the reason.
    reference_skipped: Option<String>,
}

#[derive(Debug)]
pub struct MutateStep {
    ordinal: usize,
    source: String,
    name: String,
    /// The `branch: <name>` header argument, as `QueryStep::branch`.
    branch: String,
    /// `as commit` on the declaration: the write is an unpublished commit
    /// and advances no head.
    as_commit: bool,
    ast_params: Vec<Param>,
    params_raw: Option<ParamsInput>,
    expect: MutateExpect,
    /// `--- bind commit $name` after this step: the name the write's commit
    /// id is bound to for the rest of the case.
    bind: Option<String>,
    /// The bound name a whole quoted `on "${name}"` base operand spells;
    /// its id replaces the operand before the engine compiles the source.
    base_binding: Option<String>,
    /// Whether the header spelled `branch:`; an omitted branch lets a child
    /// write inherit its base's target.
    branch_spelled: bool,
    /// The header's `from:` and `if_commit:` arguments, when it spells either.
    start: Option<Box<BranchStart>>,
    /// `--- expect plan` after the step's `--- expect ok|affected`: facts of
    /// the planner documents the mutation's receipt carries, one per table
    /// the write validated.
    plan: Option<LoadPlanExpect>,
}

/// What a `--- mutate` header says of where its branch starts.
#[derive(Debug, PartialEq)]
struct BranchStart {
    /// `from: <base>`: the branch a missing `branch` is created from.
    from: Option<String>,
    /// `if_commit: $name`: the bound commit the write names as its head.
    if_commit: Option<String>,
}

impl MutateStep {
    /// The branch a missing `branch` is created from.
    fn base(&self) -> Option<&str> {
        self.start.as_ref()?.from.as_deref()
    }

    /// The bound name of the commit the write names as its head.
    fn if_commit(&self) -> Option<&str> {
        self.start.as_ref()?.if_commit.as_deref()
    }
}

/// A `--- mutate` step holding a control write. The expect lives inside
/// the write so `outcome:` is spellable on a merge and on nothing else.
#[derive(Debug)]
pub struct ControlStep {
    ordinal: usize,
    /// The statement's two words, from `BranchWrite::statement_name` or
    /// `CommitWrite::statement_name`.
    name: &'static str,
    /// The section's `set` and `reset` lines, scoped to this one write.
    prefix: Vec<SettingStmt>,
    pub write: ControlWrite,
    /// `--- bind commit $name` after a merge or a publish, as `MutateStep::bind`.
    bind: Option<String>,
}

#[derive(Debug)]
pub enum ControlWrite {
    Create {
        name: String,
        from: Option<BranchCreateFrom>,
        expect: WriteExpect,
    },
    Delete {
        name: String,
        expect: WriteExpect,
    },
    Merge {
        source: String,
        into: Option<String>,
        /// `as commit`: the merge result is an unpublished commit.
        as_commit: bool,
        expect: MergeExpect,
        /// `--- expect plan` after the step's expect: facts of the planner
        /// documents the merge's receipt carries, one per validated table.
        plan: Option<LoadPlanExpect>,
    },
    /// `commit publish "<id>"`.
    Publish {
        graph_commit_id: String,
        expect: WriteExpect,
    },
    /// `commit drop "<id>"`.
    Drop {
        graph_commit_id: String,
        expect: WriteExpect,
    },
    /// `load csv "<source>" into <type> …` onto the step's `branch:`
    /// (`main` when unspelled). A source naming a `--- csv` section is
    /// rewritten to its materialized `file://` URI before the run.
    Load {
        stmt: LoadStmt,
        branch: Option<String>,
        expect: WriteExpect,
        /// `--- expect plan` after the step's `--- expect ok`: facts of the
        /// accepted plan and the executed report the receipt carries.
        plan: Option<LoadPlanExpect>,
    },
}

/// The parsed statement behind a control step: a branch write, a commit
/// write or a load statement, all completed by the same `--- expect` forms.
enum ControlSource {
    Branch(BranchWrite),
    Commit(CommitWrite),
    Load {
        stmt: LoadStmt,
        branch: Option<String>,
    },
}

#[derive(Debug)]
pub enum WriteExpect {
    Ok,
    Error { needle: String },
}

/// A `branch merge`'s expect: what any control write takes, plus the
/// `outcome:` word only a merge has an answer for.
#[derive(Debug)]
pub enum MergeExpect {
    Write(WriteExpect),
    Outcome(MergeOutcome),
}

/// A `--- query` step holding `branch list`: one `name` column, rows in
/// byte order, so its expect is a read expect like a declaration's.
#[derive(Debug)]
pub struct ListStep {
    ordinal: usize,
    expect: QueryExpect,
}

/// A `--- mutate` step of only `set` and `reset` lines: applied to the case
/// session for the steps that follow, across a `--- restart`.
#[derive(Debug)]
pub struct SettingsStep {
    ordinal: usize,
    statements: Vec<SettingStmt>,
}

/// A `--- query` step holding `show`: the five `String` columns of
/// `SettingRow::COLUMNS`, rows in definition order, so its expect is a read
/// expect like a declaration's. The prefix is scoped to this one step.
#[derive(Debug)]
pub struct ShowStep {
    ordinal: usize,
    id: Option<SettingId>,
    prefix: Vec<SettingStmt>,
    expect: QueryExpect,
}

/// A `--- query` step holding a branch control read (`branch diff`,
/// `branch merge-base`, `branch merge … dry run`, ADR 0030). Its rows are
/// the statement's answer, compared as JSON; a side spelled `"${name}"`, and
/// a `"${name}"` in an expected row, stand for the commit `--- bind commit
/// $name` captured. Its shape is the statement's own, so the step carries no
/// shape section.
#[derive(Debug)]
pub struct BranchReadStep {
    ordinal: usize,
    /// The section's `set` and `reset` lines, scoped to this one read.
    prefix: Vec<SettingStmt>,
    read: BranchRead,
    /// The statement text, for the served path, which sends it with its
    /// bound names replaced.
    source: String,
    expect: QueryExpect,
}

/// The operands of a branch control read that may name a bound commit: its
/// branch or commit sides.
fn branch_read_operands(read: &BranchRead) -> Vec<&str> {
    match read {
        BranchRead::Diff {
            sides: BranchDiffSides::Branch { source, into },
            ..
        }
        | BranchRead::MergeBase { source, into }
        | BranchRead::MergeDryRun { source, into } => std::iter::once(source.as_str())
            .chain(into.as_deref())
            .collect(),
        BranchRead::Diff {
            sides: BranchDiffSides::Between { from, to },
            ..
        } => vec![from.as_str(), to.as_str()],
    }
}

/// `read` with every operand spelled `${name}` replaced by the bound id.
fn resolve_branch_read(read: &BranchRead, bindings: &Bindings) -> Result<BranchRead, String> {
    let resolve = |operand: &str| resolve_operand(operand, bindings);
    let resolve_into = |into: &Option<String>| into.as_deref().map(resolve).transpose();
    Ok(match read {
        BranchRead::Diff { sides, page } => BranchRead::Diff {
            sides: match sides {
                BranchDiffSides::Branch { source, into } => BranchDiffSides::Branch {
                    source: resolve(source)?,
                    into: resolve_into(into)?,
                },
                BranchDiffSides::Between { from, to } => BranchDiffSides::Between {
                    from: resolve(from)?,
                    to: resolve(to)?,
                },
            },
            page: page.clone(),
        },
        BranchRead::MergeBase { source, into } => BranchRead::MergeBase {
            source: resolve(source)?,
            into: resolve_into(into)?,
        },
        BranchRead::MergeDryRun { source, into } => BranchRead::MergeDryRun {
            source: resolve(source)?,
            into: resolve_into(into)?,
        },
    })
}

/// `text` with every bound commit name replaced by its id.
fn substitute_bound(text: &str, bindings: &Bindings) -> String {
    bindings.iter().fold(text.to_string(), |text, (name, id)| {
        text.replace(&format!("${{{name}}}"), id)
    })
}

/// The step a branch control read becomes under `mode`: rows in the
/// statement's own order or as a multiset, or an error. A bound `${name}`
/// may appear in the expected rows.
fn complete_branch_read_step(
    ordinal: usize,
    prefix: Vec<SettingStmt>,
    read: BranchRead,
    source: String,
    mode: &ExpectHeader,
    section: &Section<'_>,
    loop_var: Option<&str>,
    bound_names: &HashSet<String>,
) -> Result<BranchReadStep, CaseError> {
    let expect = match mode {
        ExpectHeader::Unordered | ExpectHeader::Ordered => {
            refuse_comment_lines(&section.body, "expect")?;
            let body: String = section
                .body
                .iter()
                .map(|(_, l)| *l)
                .collect::<Vec<_>>()
                .join("\n");
            validate_subst_tokens(&body, loop_var, bound_names)?;
            QueryExpect::Rows {
                ordered: matches!(mode, ExpectHeader::Ordered),
                body_raw: body,
                span: BodySpan {
                    start_line: section.header_line + 1,
                    len: section.body.len(),
                },
                shape: ShapeExpect {
                    lines: Vec::new(),
                    span: BodySpan {
                        start_line: 0,
                        len: 0,
                    },
                },
            }
        }
        ExpectHeader::Error(needle) => {
            refuse_nonempty_body(&section.body, "an `expect error:` section")?;
            QueryExpect::Error {
                needle: needle.clone(),
            }
        }
        ExpectHeader::Ok | ExpectHeader::Affected { .. } | ExpectHeader::Outcome(_) => {
            return Err(mode_for_step(format!(
                "`{}` takes `unordered`, `ordered`, or `error:`",
                read.statement_name()
            )));
        }
    };
    Ok(BranchReadStep {
        ordinal,
        prefix,
        read,
        source,
        expect,
    })
}

/// `main`, the default wherever a branch is unspelled.
const MAIN_BRANCH: &str = "main";

/// The `outcome:` word of each `MergeOutcome`, the spelling
/// `BranchMergeOutcome` carries on the wire (`omnigraph-api-types`).
fn merge_outcome_word(outcome: MergeOutcome) -> &'static str {
    match outcome {
        MergeOutcome::AlreadyUpToDate => "already_up_to_date",
        MergeOutcome::FastForward => "fast_forward",
        MergeOutcome::Merged => "merged",
    }
}

const MERGE_OUTCOMES: [MergeOutcome; 3] = [
    MergeOutcome::AlreadyUpToDate,
    MergeOutcome::FastForward,
    MergeOutcome::Merged,
];

/// The `outcome:` words as a refusal spells them, off `MERGE_OUTCOMES`, so a
/// fourth variant widens every message with the match.
fn merge_outcome_words() -> String {
    let words = MERGE_OUTCOMES.map(|o| format!("`{}`", merge_outcome_word(o)));
    let (last, head) = words
        .split_last()
        .expect("invariant: MERGE_OUTCOMES names every MergeOutcome");
    if head.is_empty() {
        return last.clone();
    }
    format!("{}, or {last}", head.join(", "))
}

#[derive(Debug)]
enum QueryExpect {
    Rows {
        ordered: bool,
        body_raw: String,
        span: BodySpan,
        shape: ShapeExpect,
    },
    Error {
        needle: String,
    },
    /// The read must succeed; its rows are not compared. Never parsed: the
    /// form [`Case::relax_data_expectations`] gives a `Rows` expect.
    Succeeds,
}

#[derive(Debug)]
enum MutateExpect {
    Ok,
    Affected { nodes: usize, edges: usize },
    Error { needle: String },
}

/// Line span of an expect section's body in the case file, for bless splicing.
#[derive(Debug, Clone, Copy)]
struct BodySpan {
    start_line: usize,
    len: usize,
}

#[derive(Debug)]
struct Header {
    issue: IssueRef,
    traversal: Option<&'static str>,
    csv_slice_bytes: Option<usize>,
    overwrite_chunk_rows: Option<usize>,
    writer_held: bool,
    layout_skips: Option<(Vec<char>, String)>,
    catalog: Option<CatalogRequirement>,
}

#[derive(Debug, PartialEq)]
enum IssueRef {
    None,
    Num(u64),
}

/// The header keys, in the spelling the canonical form requires.
const HEADER_KEYS: &[&str] = &[
    "issue",
    "red_on",
    "notes",
    "traversal",
    "csv_slice_bytes",
    "overwrite_chunk_rows",
    "writer",
    "layout",
    "catalog",
];

/// The physical layouts a case can opt out of (`gq_layout_tests.rs`).
pub const LAYOUT_LETTERS: [char; 4] = ['a', 'b', 'c', 'd'];

/// `skipped <letters>: <reason>`, the one form of `# layout:`.
fn parse_layout_skips(value: &str) -> Result<(Vec<char>, String), String> {
    let fix = "write `# layout: skipped <letters>: <reason>`, the letters among `a`, `b`, `c`, `d` separated by `, `, and the reason the case's rows depend on its own layout";
    let rest = value
        .strip_prefix("skipped ")
        .ok_or_else(|| format!("`# layout:` takes `skipped <letters>: <reason>`; {fix}"))?;
    let (letters, reason) = rest
        .split_once(": ")
        .ok_or_else(|| format!("`# layout:` names no reason; {fix}"))?;
    let mut skips = Vec::new();
    for letter in letters.split(", ") {
        let mut chars = letter.chars();
        match (chars.next(), chars.next()) {
            (Some(c), None) if LAYOUT_LETTERS.contains(&c) && !skips.contains(&c) => skips.push(c),
            _ => {
                return Err(format!(
                    "`# layout:` names `{letter}`, not a layout letter; {fix}"
                ));
            }
        }
    }
    if reason.trim().is_empty() {
        return Err(format!("`# layout:` names no reason; {fix}"));
    }
    Ok((skips, reason.to_string()))
}

/// Canonical spelling for one header key and its trimmed value.
fn canonical_header_line(key: &str, value: &str) -> String {
    format!("# {key}: {value}")
}

/// Splits a canonical header line, rejecting unknown keys and edge whitespace.
fn split_header_line(line: &str) -> Result<(&str, &str), CaseError> {
    let shape = || {
        CaseError::new(
            CaseErrorCode::HeaderShape,
            "header line is not `# <key>: <value>`",
        )
        .fix("write `# <key>: <value>`, one space after `#` and one after the colon")
    };
    let Some(rest) = line.strip_prefix("# ") else {
        return Err(shape());
    };
    let Some((key, value)) = rest.split_once(": ") else {
        return Err(shape());
    };
    if !HEADER_KEYS.contains(&key) {
        return Err(CaseError::new(
            CaseErrorCode::UnknownHeaderKey,
            format!("unknown header key `{key}`"),
        )
        .fix(suggestion(key, "keys", HEADER_KEYS)));
    }
    if value.trim().is_empty() {
        return Err(CaseError::new(
            CaseErrorCode::HeaderShape,
            format!("`# {key}:` needs a value"),
        )
        .fix(format!("write `# {key}: <value>`")));
    }
    if value.trim() != value {
        return Err(CaseError::new(
            CaseErrorCode::HeaderShape,
            format!(
                "header value carries leading or trailing whitespace; write `{}`",
                canonical_header_line(key, value.trim())
            ),
        ));
    }
    debug_assert_eq!(canonical_header_line(key, value), line);
    Ok((key, value))
}

/// Every header problem at once, with the issue reference beside the
/// errors when its line parsed, so the file-name rule still applies.
fn parse_header(lines: &[&str]) -> Result<Header, (Option<IssueRef>, Vec<CaseError>)> {
    let mut errors: Vec<CaseError> = Vec::new();
    let mut issue: Option<(IssueRef, usize)> = None;
    let mut issue_seen = false;
    let mut red_on = false;
    let mut traversal: Option<&'static str> = None;
    let mut csv_slice_bytes: Option<usize> = None;
    let mut overwrite_chunk_rows: Option<usize> = None;
    let mut writer_held = false;
    let mut layout_skips: Option<(Vec<char>, String)> = None;
    let mut catalog: Option<CatalogRequirement> = None;
    for (idx, line) in lines.iter().enumerate() {
        let line_no = idx + 1;
        if line.trim().is_empty() {
            continue;
        }
        if !line.starts_with('#') {
            errors.push(
                CaseError::new(
                    CaseErrorCode::HeaderShape,
                    "only `#` header lines may precede the first section",
                )
                .fix("move the line under a `--- <section>` header, or make it `# <key>: <value>`")
                .at_line(line_no),
            );
            continue;
        }
        let (key, value) = match split_header_line(line) {
            Ok(parts) => parts,
            Err(error) => {
                errors.push(error.at_line(line_no));
                let key = line[1..].split(':').next().unwrap_or("").trim();
                red_on |= nearest(key, &["red_on"]).is_some();
                issue_seen |= nearest(key, &["issue"]).is_some();
                continue;
            }
        };
        let duplicate = match key {
            "issue" => issue.is_some(),
            "red_on" => red_on,
            "traversal" => traversal.is_some(),
            "csv_slice_bytes" => csv_slice_bytes.is_some(),
            "overwrite_chunk_rows" => overwrite_chunk_rows.is_some(),
            "writer" => writer_held,
            "layout" => layout_skips.is_some(),
            "catalog" => catalog.is_some(),
            _ => false,
        };
        if duplicate {
            errors.push(
                CaseError::new(
                    CaseErrorCode::DuplicateHeader,
                    format!("duplicate `# {key}:` header"),
                )
                .fix(format!("keep one `# {key}:` line"))
                .at_line(line_no),
            );
            continue;
        }
        let value_error = |message: String| CaseError::from(message).at_line(line_no);
        match key {
            "issue" => {
                issue_seen = true;
                if value == "none" {
                    issue = Some((IssueRef::None, line_no));
                    continue;
                }
                let Ok(n) = value.parse::<u64>() else {
                    errors.push(
                        CaseError::new(
                            CaseErrorCode::MissingIssue,
                            "`# issue:` takes a number or `none`",
                        )
                        .fix("write `# issue: <N>` for an issue case, or `# issue: none`")
                        .at_line(line_no),
                    );
                    continue;
                };
                if value != n.to_string() {
                    errors.push(
                        CaseError::new(
                            CaseErrorCode::MissingIssue,
                            "`# issue:` number carries no sign or leading zeros",
                        )
                        .fix(format!("write `# issue: {n}`"))
                        .at_line(line_no),
                    );
                    continue;
                }
                issue = Some((IssueRef::Num(n), line_no));
            }
            "red_on" => red_on = true,
            "notes" => {}
            "traversal" => {
                traversal = Some(match value {
                    "auto" => "auto",
                    "indexed" => "indexed",
                    "csr" => "csr",
                    other => {
                        errors.push(value_error(format!(
                            "`# traversal:` takes `auto`, `indexed` or `csr`, got `{other}`"
                        )));
                        continue;
                    }
                });
            }
            "csv_slice_bytes" => {
                let Some(bytes) = value
                    .parse::<usize>()
                    .ok()
                    .filter(|bytes| *bytes > 0 && value == bytes.to_string())
                else {
                    errors.push(value_error(format!(
                        "`# csv_slice_bytes:` takes a positive byte count without sign or leading zeros, got `{value}`"
                    )));
                    continue;
                };
                csv_slice_bytes = Some(bytes);
            }
            "overwrite_chunk_rows" => {
                let Some(rows) = value
                    .parse::<usize>()
                    .ok()
                    .filter(|rows| *rows > 0 && value == rows.to_string())
                else {
                    errors.push(value_error(format!(
                        "`# overwrite_chunk_rows:` takes a positive row count without sign or leading zeros, got `{value}`"
                    )));
                    continue;
                };
                overwrite_chunk_rows = Some(rows);
            }
            "writer" => {
                if value != "held" {
                    errors.push(value_error(format!(
                        "`# writer:` takes `held`, got `{value}`"
                    )));
                    continue;
                }
                writer_held = true;
            }
            "layout" => match parse_layout_skips(value) {
                Ok(skips) => layout_skips = Some(skips),
                Err(message) => {
                    errors.push(value_error(message));
                    continue;
                }
            },
            "catalog" => {
                catalog = Some(match value {
                    "chain" => CatalogRequirement::Chain,
                    "log" => CatalogRequirement::Log,
                    other => {
                        errors.push(value_error(format!(
                            "`# catalog:` takes `chain` or `log`, got `{other}`"
                        )));
                        continue;
                    }
                });
            }
            other => unreachable!("split_header_line admits only HEADER_KEYS, got `{other}`"),
        }
    }
    let issue = match issue {
        Some((issue, line_no)) => {
            if matches!(issue, IssueRef::Num(_)) && !red_on {
                errors.push(
                    CaseError::new(
                        CaseErrorCode::MissingRedOn,
                        "`# red_on:` is required when `# issue:` names a number",
                    )
                    .fix("write `# red_on: <the CI run or local command where the red showed>` under the issue line")
                    .at_line(line_no),
                );
            }
            Some(issue)
        }
        None => {
            if !issue_seen {
                errors.push(
                    CaseError::new(
                        CaseErrorCode::MissingIssue,
                        "missing required `# issue:` header",
                    )
                    .fix("write `# issue: none`, or `# issue: <N>` with `# red_on:` under it, as the first line")
                    .at_line(1),
                );
            }
            None
        }
    };
    match (issue, errors.is_empty()) {
        (Some(issue), true) => Ok(Header {
            issue,
            traversal,
            csv_slice_bytes,
            overwrite_chunk_rows,
            writer_held,
            layout_skips,
            catalog,
        }),
        (issue, _) => Err((issue, errors)),
    }
}

fn check_file_name(stem: &str, issue: &IssueRef) -> Result<(), CaseError> {
    file_name_rule(stem, issue).map_err(|message| {
        CaseError::new(CaseErrorCode::FileName, message).fix(match issue {
            IssueRef::Num(n) => format!("name the file `issue_{n}_<short_name>.gqt`"),
            IssueRef::None => "name the file `<short_name>.gqt` over [a-z0-9_]".to_string(),
        })
    })
}

fn file_name_rule(stem: &str, issue: &IssueRef) -> Result<(), String> {
    if let Some(rest) = stem.strip_prefix("issue_") {
        let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
        let tail = &rest[digits.len()..];
        let short = tail.strip_prefix('_').unwrap_or("");
        if digits.is_empty()
            || short.is_empty()
            || !short
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        {
            return Err("file name must be `issue_<N>_<short_name>.gqt`".into());
        }
        let n: u64 = digits
            .parse()
            .map_err(|_| "file name issue number does not parse".to_string())?;
        if digits != n.to_string() {
            return Err("file name issue number must not carry leading zeros".into());
        }
        if *issue != IssueRef::Num(n) {
            return Err(format!(
                "file name says issue {n} but the `# issue:` header disagrees"
            ));
        }
    } else {
        if stem.is_empty()
            || !stem
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        {
            return Err("feature case file names are `<short_name>.gqt` over [a-z0-9_]".into());
        }
        if let IssueRef::Num(n) = issue {
            return Err(format!(
                "`# issue: {n}` requires the file name `issue_{n}_<short_name>.gqt`"
            ));
        }
    }
    Ok(())
}

#[derive(Debug)]
struct Section<'a> {
    name: String,
    header_line: usize,
    body: Vec<(usize, &'a str)>,
}

impl Section<'_> {
    /// The header and the body as the case spells them, newline-ended.
    fn text(&self) -> String {
        let mut text = format!("--- {}\n", self.name);
        for (_, line) in &self.body {
            text.push_str(line);
            text.push('\n');
        }
        text
    }
}

fn split_sections<'a>(lines: &[&'a str]) -> (Vec<&'a str>, Vec<Section<'a>>) {
    let mut starts: Vec<usize> = lines
        .iter()
        .enumerate()
        .filter(|(_, l)| l.starts_with("--- "))
        .map(|(i, _)| i)
        .collect();
    let header_end = starts.first().copied().unwrap_or(lines.len());
    let header = lines[..header_end].to_vec();
    starts.push(lines.len());
    let mut sections = Vec::new();
    for pair in starts.windows(2) {
        let (start, end) = (pair[0], pair[1]);
        if start >= lines.len() {
            break;
        }
        sections.push(Section {
            name: lines[start]["--- ".len()..].trim_end().to_string(),
            header_line: start,
            body: (start + 1..end).map(|i| (i, lines[i])).collect(),
        });
    }
    (header, sections)
}

#[derive(Debug)]
enum ExpectHeader {
    Unordered,
    Ordered,
    Ok,
    Error(String),
    Affected { nodes: usize, edges: usize },
    Outcome(MergeOutcome),
}

/// The `branch: <name>` argument of a `--- query` header (a word, a colon,
/// the trimmed remainder, as `--- expect error: <substring>`); `None` when
/// the header is bare.
fn parse_step_branch(kind: &str, rest: &str) -> Result<Option<String>, String> {
    let rest = rest.trim();
    if rest.is_empty() {
        return Ok(None);
    }
    let Some(name) = rest.strip_prefix("branch:") else {
        return Err(format!(
            "`--- {kind}` takes no arguments but `branch: <name>`, got `{rest}`"
        ));
    };
    let name = name.trim();
    if name.is_empty() {
        return Err(format!("`--- {kind} branch:` needs a branch name"));
    }
    Ok(Some(name.to_string()))
}

/// A `--- mutate` header's arguments, each at most once and in any order.
#[derive(Debug, Default, PartialEq)]
struct MutateTarget {
    branch: Option<String>,
    /// `from: <base>`: the branch a missing `branch` is created from.
    from: Option<String>,
    /// `if_commit: $name`: the bound commit the write names as its head.
    if_commit: Option<String>,
}

fn parse_mutate_target(rest: &str) -> Result<MutateTarget, String> {
    let mut target = MutateTarget::default();
    let mut words = rest.split_whitespace();
    while let Some(word) = words.next() {
        let Some((key, glued)) = ["branch:", "from:", "if_commit:"]
            .into_iter()
            .find_map(|key| word.strip_prefix(key).map(|value| (key, value)))
        else {
            return Err(format!(
                "`--- mutate` takes no arguments but `branch: <name>`, `from: <base>` and `if_commit: $name`, got `{}`",
                rest.trim()
            ));
        };
        let slot = match key {
            "branch:" => &mut target.branch,
            "from:" => &mut target.from,
            _ => &mut target.if_commit,
        };
        let value = if glued.is_empty() {
            words.next()
        } else {
            Some(glued)
        };
        let Some(value) = value else {
            return Err(match key {
                "if_commit:" => "`--- mutate if_commit:` needs a bound name, `$name`".into(),
                _ => format!("`--- mutate {key}` needs a branch name"),
            });
        };
        let value = match key {
            "if_commit:" => parse_loop_var(value).map_err(|_| {
                format!("`--- mutate if_commit: {value}` must name a binding, $[a-z][a-z0-9_]*")
            })?,
            _ => value.to_string(),
        };
        if slot.replace(value).is_some() {
            return Err(format!("`--- mutate` takes `{key}` once"));
        }
    }
    Ok(target)
}

/// A `--- query` header's argument: `branch: <name>`, or `snapshot: $name`
/// naming a bound commit, as `(branch, snapshot)`; both `None` when bare.
fn parse_query_target(rest: &str) -> Result<(Option<String>, Option<String>), String> {
    let trimmed = rest.trim();
    if trimmed.is_empty() || trimmed.starts_with("branch:") {
        return Ok((parse_step_branch("query", rest)?, None));
    }
    let Some(name) = trimmed.strip_prefix("snapshot:") else {
        return Err(format!(
            "`--- query` takes no arguments but `branch: <name>` or `snapshot: $name`, got `{trimmed}`"
        ));
    };
    let name = name.trim();
    if name.is_empty() {
        return Err("`--- query snapshot:` needs a bound name, `$name`".into());
    }
    let name = parse_loop_var(name).map_err(|_| {
        format!("`--- query snapshot: {name}` must name a binding, $[a-z][a-z0-9_]*")
    })?;
    Ok((None, Some(name)))
}

/// The `--- bind commit $name` header: the bound name.
fn parse_bind_header(rest: &str) -> Result<String, String> {
    let parts: Vec<&str> = rest.split_whitespace().collect();
    let ["commit", var] = parts.as_slice() else {
        return Err("`--- bind` must be `bind commit $name`".into());
    };
    parse_loop_var(var).map_err(|_| format!("`--- bind commit {var}`: a name is $[a-z][a-z0-9_]*"))
}

/// Attach `--- bind commit $name` to the write step before it: a mutation,
/// a `branch merge`, or a `commit publish`, each expected to succeed.
fn bind_commit(step: &mut Step, name: &str) -> Result<(), String> {
    const FAILING: &str =
        "`--- bind commit` follows a write expected to fail; a refused write binds nothing";
    let slot = match step {
        Step::Mutate(MutateStep {
            expect: MutateExpect::Error { .. },
            ..
        }) => return Err(FAILING.into()),
        Step::Mutate(step) => &mut step.bind,
        Step::Control(step) => match &step.write {
            ControlWrite::Merge {
                expect: MergeExpect::Write(WriteExpect::Error { .. }),
                ..
            }
            | ControlWrite::Publish {
                expect: WriteExpect::Error { .. },
                ..
            }
            | ControlWrite::Load {
                expect: WriteExpect::Error { .. },
                ..
            } => return Err(FAILING.into()),
            ControlWrite::Merge { .. }
            | ControlWrite::Publish { .. }
            | ControlWrite::Load { .. } => &mut step.bind,
            ControlWrite::Create { .. }
            | ControlWrite::Delete { .. }
            | ControlWrite::Drop { .. } => {
                return Err(format!(
                    "`--- bind commit` follows `{}`, which publishes no commit; bind a mutation, a `branch merge`, or a `commit publish`",
                    step.name
                ));
            }
        },
        other => {
            return Err(format!(
                "`--- bind commit` follows a {} step; bind a mutation, a `branch merge`, or a `commit publish`",
                step_kind(other)
            ));
        }
    };
    if slot.is_some() {
        return Err("one write step binds one name".into());
    }
    *slot = Some(name.to_string());
    Ok(())
}

/// The commit ids `--- bind commit $name` captured so far, by name: one map
/// per case run, kept across a restart.
pub type Bindings = HashMap<String, String>;

/// The bound name a commit statement's operand names, `"${name}"` whole.
fn bound_operand(operand: &str) -> Option<&str> {
    operand
        .strip_prefix("${")
        .and_then(|rest| rest.strip_suffix('}'))
}

/// Whether the `${` at `pos` opens a whole quoted bound operand in one of
/// the forms the statements admit: `commit publish "${n}"`, `commit drop
/// "${n}"`, `from commit "${n}"`, `on "${n}"`.
fn admitted_operand_at(line: &str, pos: usize) -> bool {
    let Some(before) = line[..pos].trim_end().strip_suffix('"') else {
        return false;
    };
    let word = before.trim_end().rsplit(char::is_whitespace).next();
    let closed = line[pos..]
        .find('}')
        .is_some_and(|end| line[pos + end + 1..].starts_with('"'));
    matches!(word, Some("commit" | "publish" | "drop" | "on")) && closed
}

/// A commit statement's operand with its bound name replaced by the id.
pub fn resolve_operand(operand: &str, bindings: &Bindings) -> Result<String, String> {
    match bound_operand(operand) {
        Some(name) => bindings
            .get(name)
            .cloned()
            .ok_or_else(|| format!("`${{{name}}}` is not bound at this step")),
        None => Ok(operand.to_string()),
    }
}

/// A mutate step's source as the engine compiles it: the whole quoted
/// `on "${name}"` base operand replaced by the bound id, nothing else.
pub fn bound_source<'a>(
    step: &'a MutateStep,
    bindings: &Bindings,
) -> Result<std::borrow::Cow<'a, str>, String> {
    match &step.base_binding {
        Some(name) => {
            let id = resolve_operand(&format!("${{{name}}}"), bindings)?;
            Ok(step
                .source
                .replace(&format!("\"${{{name}}}\""), &format!("\"{id}\""))
                .into())
        }
        None => Ok(step.source.as_str().into()),
    }
}

/// The commit id a mutate step's `if_commit: $name` resolves to; `None`
/// when the step names no head.
pub fn bound_head(step: &MutateStep, bindings: &Bindings) -> Result<Option<String>, String> {
    step.if_commit()
        .map(|name| {
            bindings
                .get(name)
                .cloned()
                .ok_or_else(|| format!("`if_commit: ${name}` is not bound at this step"))
        })
        .transpose()
}

/// The commit id a query step's `snapshot: $name` resolves to; `None` for a
/// branch read.
pub fn bound_snapshot(step: &QueryStep, bindings: &Bindings) -> Result<Option<String>, String> {
    step.snapshot
        .as_ref()
        .map(|name| {
            bindings
                .get(name)
                .cloned()
                .ok_or_else(|| format!("`snapshot: ${name}` is not bound at this step"))
        })
        .transpose()
}

/// A query step's read target: its bound snapshot, else its branch.
/// The catalog a read query on `target` type-checks against: at an explicit
/// commit, the current schema as that commit holds it.
pub async fn read_catalog(
    session: &Session,
    target: &ReadTarget,
) -> Result<Arc<omnigraph_compiler::catalog::Catalog>, String> {
    match target {
        ReadTarget::Snapshot(_) => session
            .query_catalog(target.clone())
            .await
            .map_err(|error| format!("the read target's catalog failed: {error}")),
        ReadTarget::Branch(_) => Ok(session.catalog()),
    }
}

pub fn read_target(step: &QueryStep, bindings: &Bindings) -> Result<ReadTarget, String> {
    Ok(match bound_snapshot(step, bindings)? {
        Some(id) => ReadTarget::snapshot(SnapshotId::new(id)),
        None => ReadTarget::branch(&step.branch),
    })
}

/// The `commit` record a write that produced a graph commit hands the host:
/// whether the commit advanced its branch head (`published`) or is an
/// unpublished `as commit` proposal.
pub fn commit_evidence(published: bool) -> serde_json::Value {
    serde_json::json!({"published": published})
}

/// Record the commit a bound write published; a bound write that published
/// nothing fails its step.
fn record_binding(
    bindings: &mut Bindings,
    bind: Option<&str>,
    commit: Option<String>,
    label: &str,
) -> Result<(), StepFail> {
    let Some(name) = bind else {
        return Ok(());
    };
    match commit {
        Some(id) => {
            bindings.insert(name.to_string(), id);
            Ok(())
        }
        None => Err(StepFail {
            label: label.to_string(),
            message: format!("`--- bind commit ${name}`: the write published no commit"),
            bless_lines: None,
        }),
    }
}

/// The words an `--- expect` header may start with, for a near miss.
const EXPECT_MODE_WORDS: [&str; 9] = [
    "ok",
    "unordered",
    "ordered",
    "error:",
    "affected:",
    "outcome:",
    "shape",
    "plan",
    "requests",
];

fn parse_expect_header(rest: &str) -> Result<ExpectHeader, CaseError> {
    let rest = rest.trim();
    if rest.is_empty() {
        return Err(CaseError::new(
            CaseErrorCode::ExpectModeMissing,
            "a bare `--- expect` is refused; give a mode word",
        )
        .fix(format!(
            "write `--- expect <mode>`; modes: {}",
            EXPECT_MODE_WORDS.join(" | ")
        )));
    }
    if let Some(word) = rest.strip_prefix("outcome:") {
        let word = word.trim();
        if word.is_empty() {
            return Err(CaseError::new(
                CaseErrorCode::UnknownExpectMode,
                format!("`expect outcome:` needs a word: {}", merge_outcome_words()),
            )
            .fix("write `--- expect outcome: <word>`"));
        }
        let Some(outcome) = MERGE_OUTCOMES
            .into_iter()
            .find(|o| merge_outcome_word(*o) == word)
        else {
            return Err(CaseError::new(
                CaseErrorCode::UnknownExpectMode,
                format!(
                    "`expect outcome:` takes {}, got `{word}`",
                    merge_outcome_words()
                ),
            ));
        };
        return Ok(ExpectHeader::Outcome(outcome));
    }
    if rest == "unordered" {
        return Ok(ExpectHeader::Unordered);
    }
    if rest == "ordered" {
        return Ok(ExpectHeader::Ordered);
    }
    if rest == "ok" {
        return Ok(ExpectHeader::Ok);
    }
    if let Some(needle) = rest.strip_prefix("error:") {
        let needle = needle.trim();
        if needle.is_empty() {
            return Err(CaseError::new(
                CaseErrorCode::UnknownExpectMode,
                "`expect error:` needs a substring; a bare any-error expectation is refused",
            )
            .fix("write `--- expect error: <a substring of the error text>`"));
        }
        return Ok(ExpectHeader::Error(needle.to_string()));
    }
    if let Some(counts) = rest.strip_prefix("affected:") {
        let parts: Vec<&str> = counts.split_whitespace().collect();
        let parsed = match parts.as_slice() {
            [n, e] => n
                .strip_prefix("nodes=")
                .zip(e.strip_prefix("edges="))
                .and_then(|(n, e)| parse_plain_count(n).zip(parse_plain_count(e))),
            _ => None,
        };
        let Some((nodes, edges)) = parsed else {
            return Err(CaseError::new(
                CaseErrorCode::UnknownExpectMode,
                "`expect affected:` must be exactly `affected: nodes=<N> edges=<M>`",
            )
            .fix("write `--- expect affected: nodes=<N> edges=<M>`"));
        };
        return Ok(ExpectHeader::Affected { nodes, edges });
    }
    let first_word = rest.split_whitespace().next().unwrap_or(rest);
    Err(CaseError::new(
        CaseErrorCode::UnknownExpectMode,
        format!("unknown expect mode `{rest}`"),
    )
    .fix(suggestion(first_word, "modes", &EXPECT_MODE_WORDS)))
}

/// Exact-spelling numeric token: digits only, no sign, no leading zeros.
fn parse_plain_count(token: &str) -> Option<usize> {
    let n: usize = token.parse().ok()?;
    (n.to_string() == token).then_some(n)
}

fn parse_loop_var(token: &str) -> Result<String, String> {
    let Some(name) = token.strip_prefix('$') else {
        return Err(format!("loop variable `{token}` must start with `$`"));
    };
    let mut chars = name.chars();
    let head_ok = chars.next().is_some_and(|c| c.is_ascii_lowercase());
    if !head_ok
        || !name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        return Err(format!(
            "loop variable `{token}` must match $[a-z][a-z0-9_]*"
        ));
    }
    Ok(name.to_string())
}

fn parse_loop_header(rest: &str) -> Result<(String, Vec<String>), String> {
    let parts: Vec<&str> = rest.split_whitespace().collect();
    let [var, start, end] = parts.as_slice() else {
        return Err("`--- loop` must be `loop $var <start> <end>`".into());
    };
    let var = parse_loop_var(var)?;
    for bound in [start, end] {
        if bound.starts_with('-') {
            return Err("loop bounds must be non-negative".into());
        }
    }
    let start = parse_plain_bound(start)?;
    let end = parse_plain_bound(end)?;
    if start >= end {
        return Err("empty loop range is refused; zero iterations assert nothing".into());
    }
    if end - start > 10_000 {
        return Err(format!(
            "loop range of {} iterations exceeds the 10000 cap; a case needing more stays a Rust test",
            end - start
        ));
    }
    Ok((var, (start..end).map(|i| i.to_string()).collect()))
}

fn parse_plain_bound(token: &str) -> Result<u64, String> {
    let n: u64 = token
        .parse()
        .map_err(|_| "loop bounds must be plain decimal integers".to_string())?;
    if n.to_string() != token {
        return Err("loop bounds must be plain decimal integers".into());
    }
    Ok(n)
}

fn parse_foreach_header(rest: &str) -> Result<(String, Vec<String>), String> {
    let mut parts = rest.split_whitespace();
    let Some(var) = parts.next() else {
        return Err("`--- foreach` must be `foreach $var <v1> [<v2> ...]`".into());
    };
    let var = parse_loop_var(var)?;
    let values: Vec<String> = parts.map(str::to_string).collect();
    if values.is_empty() {
        return Err(
            "a `--- foreach` with no values is refused; zero iterations assert nothing".into(),
        );
    }
    for v in &values {
        if !v
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
        {
            return Err(format!(
                "foreach value `{v}` is outside [A-Za-z0-9_.-]; a value needing more stays a Rust test"
            ));
        }
    }
    Ok((var, values))
}

fn yaml_body(body: &[(usize, &str)]) -> String {
    let mut text = body
        .iter()
        .map(|(_, line)| *line)
        .collect::<Vec<_>>()
        .join("\n");
    text.push('\n');
    text
}

/// A recipe body written as a session statement's continuation lines, which
/// are indented so they open no session, with that common indentation gone.
fn dedent(text: &str) -> String {
    let indent = text
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.len() - line.trim_start().len())
        .min()
        .unwrap_or(0);
    let mut out = String::with_capacity(text.len());
    for line in text.lines() {
        out.push_str(line.get(indent..).unwrap_or(""));
        out.push('\n');
    }
    out
}

fn refuse_comment_lines(body: &[(usize, &str)], section: &str) -> Result<(), CaseError> {
    for (idx, line) in body {
        if line.trim_start().starts_with('#') {
            return Err(CaseError::new(
                CaseErrorCode::BodyShape,
                format!(
                    "`#` lines are refused inside the {section} section; comments live in the header"
                ),
            )
            .fix("move the comment to a `# notes:` header line")
            .at_line(idx + 1));
        }
    }
    Ok(())
}

fn refuse_nonempty_body(body: &[(usize, &str)], what: &str) -> Result<(), CaseError> {
    for (idx, line) in body {
        if !line.trim().is_empty() {
            return Err(CaseError::new(
                CaseErrorCode::BodyShape,
                format!("{what} carries no body"),
            )
            .fix("drop the lines under the header")
            .at_line(idx + 1));
        }
    }
    Ok(())
}

/// Every `${name}` in a params or expect body names the enclosing loop's
/// variable or, in a params body, a commit bound before the step.
fn validate_subst_tokens(
    body: &str,
    loop_var: Option<&str>,
    bound_names: &HashSet<String>,
) -> Result<(), CaseError> {
    let placement = |message: String| CaseError::new(CaseErrorCode::SubstitutionPlacement, message);
    let mut rest = body;
    while let Some(pos) = rest.find("${") {
        let after = &rest[pos + 2..];
        let Some(close) = after.find('}') else {
            return Err(placement("unterminated `${` substitution".into())
                .fix("close the substitution with `}`"));
        };
        let name = &after[..close];
        match loop_var {
            _ if bound_names.contains(name) => {}
            None => {
                return Err(placement(
                    "`${` in a params or expect body is refused outside a loop".into(),
                )
                .fix(
                    "write the value itself, or put the step inside a `--- loop` or `--- foreach`",
                ));
            }
            Some(var) if name == var => {}
            Some(var) => {
                return Err(placement(format!(
                    "`${{{name}}}` does not name the enclosing loop's variable `${var}`"
                ))
                .fix(format!("write `${{{var}}}`")));
            }
        }
        rest = &after[close + 1..];
    }
    Ok(())
}

/// Walks one expression for the index decision and the string-`nearest`
/// refusal. Exhaustive over `Expr` so a newly added construct is a compile
/// error, never a silent skip.
/// Whether an expression reads a search or ranking call (which needs the
/// case's indexes built), refusing a `nearest` whose query is a String.
fn walk_expr(expr: &Expr, params: &[Param], needs_indices: &mut bool) -> Result<(), String> {
    match expr {
        Expr::Literal(_)
        | Expr::Variable(_)
        | Expr::List { .. }
        | Expr::Prop { .. }
        | Expr::Meta(_)
        | Expr::Ident(_) => {}
        Expr::Call(call) => {
            if matches!(
                call.name.as_str(),
                "match_terms" | "bm25" | "nearest" | "rrf"
            ) {
                *needs_indices = true;
            }
            if call.name == "nearest"
                && let Some(Arg::Expr(query)) = call.args.get(2)
            {
                refuse_string_nearest(query, params)?;
            }
            for arg in &call.args {
                match arg {
                    Arg::Expr(e) => walk_expr(e, params, needs_indices)?,
                    Arg::Inline(body) => walk_read(body, params, needs_indices)?,
                }
            }
            for (_, value) in &call.options {
                walk_expr(value, params, needs_indices)?;
            }
        }
        Expr::AggDistinct { arg, .. } | Expr::Neg(arg) | Expr::Not(arg) => {
            walk_expr(arg, params, needs_indices)?
        }
        Expr::IsNull { expr, .. } => walk_expr(expr, params, needs_indices)?,
        Expr::Block(block) => {
            walk_pattern(&block.pattern, params, needs_indices)?;
            if let Some(arg) = &block.arg {
                walk_expr(arg, params, needs_indices)?;
            }
        }
        Expr::Arith { left, right, .. }
        | Expr::Compare { left, right, .. }
        | Expr::And(left, right)
        | Expr::Or(left, right)
        | Expr::InfixString { left, right, .. } => {
            walk_expr(left, params, needs_indices)?;
            walk_expr(right, params, needs_indices)?;
        }
        Expr::In { needle, list, .. } => {
            walk_expr(needle, params, needs_indices)?;
            walk_expr(list, params, needs_indices)?;
        }
    }
    Ok(())
}

fn refuse_string_nearest(query: &Expr, params: &[Param]) -> Result<(), String> {
    let is_vector = match query {
        Expr::Literal(Literal::List(_)) | Expr::List { .. } => true,
        Expr::Variable(name) => {
            let name = name.trim_start_matches('$');
            params
                .iter()
                .any(|p| p.name.trim_start_matches('$') == name && p.type_name != "String")
        }
        _ => false,
    };
    if is_vector {
        return Ok(());
    }
    Err(
        "`nearest` takes an explicit vector literal or vector parameter; a string argument \
         resolves an embedding provider from process environment and stays a Rust test"
            .into(),
    )
}

fn walk_read(body: &ReadBody, params: &[Param], needs_indices: &mut bool) -> Result<(), String> {
    walk_pattern(&body.pattern, params, needs_indices)?;
    for projection in &body.projections {
        walk_expr(&projection.expr, params, needs_indices)?;
    }
    for ordering in &body.order {
        walk_expr(&ordering.expr, params, needs_indices)?;
    }
    Ok(())
}

fn walk_pattern(
    pattern: &Pattern,
    params: &[Param],
    needs_indices: &mut bool,
) -> Result<(), String> {
    for element in &pattern.elements {
        match element {
            Element::Binding { .. } | Element::Traversal(_) => {}
            Element::Test(e) => walk_expr(e, params, needs_indices)?,
            Element::Optional(inner) => walk_pattern(inner, params, needs_indices)?,
            Element::Let { value, .. } => match value {
                LetValue::Relation(body) => walk_read(body, params, needs_indices)?,
                LetValue::Expr(e) => walk_expr(e, params, needs_indices)?,
            },
            Element::From { rel, .. } => match rel {
                RelExpr::Inline(body) => walk_read(body, params, needs_indices)?,
                RelExpr::Call(call) => walk_expr(&Expr::Call(call.clone()), params, needs_indices)?,
                RelExpr::Variable(_) => {}
            },
        }
    }
    Ok(())
}

fn contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::AggDistinct { .. } => true,
        Expr::Call(call) if ["count", "sum", "avg", "min", "max"].contains(&call.name.as_str()) => {
            true
        }
        Expr::Compare { left, right, .. }
        | Expr::And(left, right)
        | Expr::Or(left, right)
        | Expr::Arith { left, right, .. } => contains_aggregate(left) || contains_aggregate(right),
        Expr::In { needle, list, .. } => contains_aggregate(needle) || contains_aggregate(list),
        Expr::Not(inner) | Expr::Neg(inner) | Expr::IsNull { expr: inner, .. } => {
            contains_aggregate(inner)
        }
        _ => false,
    }
}

/// The read body of a declaration, when it is a read.
fn read_body(decl: &QueryDecl) -> Option<&ReadBody> {
    match &decl.syntax.decl().body {
        DeclBody::Read(body) => Some(body),
        DeclBody::Write(_) => None,
    }
}

/// Whether a read draws a ranking with `from` (`nearest`, `bm25`, `rrf`).
fn ranks(body: &ReadBody) -> bool {
    body.pattern.elements.iter().any(|element| match element {
        Element::From {
            rel: RelExpr::Call(call),
            ..
        } => {
            matches!(call.name.as_str(), "nearest" | "bm25" | "rrf")
        }
        _ => false,
    })
}

/// Why `expect ordered` is refused: search-led aggregates and DISTINCT
/// need a key after the search function to order their output rows.
/// Ordinary ordered queries retain their total-order contract.
fn ordered_refusal(decl: &QueryDecl) -> Option<String> {
    let body = read_body(decl)?;
    if body.order.is_empty() {
        return Some("`expect ordered` is refused for a query without an `order` clause".into());
    }
    let search_led = ranks(body);
    // The keys after the ranking's: every key but a read of the score
    // column. Under an aggregate or `distinct` the score orders no output
    // row, so only these keys order them.
    let keys_after = body
        .order
        .iter()
        .filter(|o| !matches!(&o.expr, Expr::Variable(v) if v == "score" || v == "distance"))
        .count();
    if body.distinct && search_led && keys_after == 0 {
        return Some(
            "`expect ordered` is refused for rank-only `return distinct`; \
             use `expect unordered` or add a projected order key"
                .into(),
        );
    }
    if body.projections.iter().any(|p| contains_aggregate(&p.expr))
        && (!search_led || keys_after == 0)
    {
        return Some(
            "`expect ordered` is refused for a query with an aggregate in its `return` list \
             unless it reads a ranking and an `order` key besides the score orders the groups; \
             only then does the sort append every group key, and group rows carry no `<var>.id` \
             tie-break"
                .into(),
        );
    }
    None
}

fn inspect_decl(decl: &QueryDecl, needs_indices: &mut bool) -> Result<(), String> {
    match &decl.syntax.decl().body {
        DeclBody::Read(body) => walk_read(body, &decl.params, needs_indices),
        DeclBody::Write(write) => {
            for group in &write.groups {
                walk_pattern(&group.pattern, &decl.params, needs_indices)?;
            }
            Ok(())
        }
    }
}

/// Refuse a schema section that does not parse, at its first line. A schema
/// using `@embed` is in scope: no load or write embeds, so it resolves no
/// embedding provider; only a `nearest` over a string does, and that is
/// refused where the query is read.
fn parse_case_schema(schema: &str, start_line: usize) -> Result<(), CaseError> {
    parse_schema(schema).map_err(|e| {
        CaseError::new(
            CaseErrorCode::QueryParse,
            format!("schema section starting at line {start_line} does not parse: {e}"),
        )
        .fix("rewrite the schema body so it parses; the message names where the grammar stopped")
        .at_line(start_line)
    })?;
    Ok(())
}

/// A query or mutate section parsed and classified, awaiting its expect.
enum Pending {
    Decl(PendingStep),
    Load {
        ordinal: usize,
        branch: String,
        mode: LoadMode,
        generated: Generated,
    },
    List {
        ordinal: usize,
    },
    Control {
        ordinal: usize,
        prefix: Vec<SettingStmt>,
        write: ControlSource,
    },
    Settings {
        ordinal: usize,
        statements: Vec<SettingStmt>,
    },
    Show {
        ordinal: usize,
        id: Option<SettingId>,
        prefix: Vec<SettingStmt>,
    },
    BranchRead {
        ordinal: usize,
        prefix: Vec<SettingStmt>,
        read: BranchRead,
        source: String,
    },
    /// A `--- concurrent` block awaiting the bare `--- expect` that names
    /// each session's outcome.
    Concurrent(ConcurrentStep),
}

/// Whether `text` holds the statement `<statement> <name>` at any position:
/// a `set` or `reset` that follows an earlier statement on the same line is
/// still its own statement, and its line is the one to report.
fn line_holds_statement(text: &str, statement: &str, name: &str) -> bool {
    text.match_indices(statement)
        .any(|(at, _)| text[at + statement.len()..].trim_start().starts_with(name))
}

/// The `process` scope rule at the runner (the Session settings RFC, Logic tests): a case
/// body may `set` or `reset` a `request` setting only; the refusal names
/// the offending statement's line.
fn refuse_process_settings(
    statements: &[SettingStmt],
    body: &[(usize, &str)],
) -> Result<(), CaseError> {
    for stmt in statements {
        let Some(id) = stmt.id() else {
            continue;
        };
        let Err(error) = id.refuse_from_request() else {
            continue;
        };
        let line = body
            .iter()
            .find(|(_, text)| line_holds_statement(text, stmt.statement_name(), id.name()))
            .or(body.first())
            .map_or(0, |(idx, _)| idx + 1);
        return Err(CaseError::new(CaseErrorCode::StepKind, error.to_string()).at_line(line));
    }
    Ok(())
}

struct PendingStep {
    is_mutation: bool,
    /// The compiler refused the step's source at parse: legal only under an
    /// `expect error:`, where the step runs to that refusal through the
    /// engine's door like any other query.
    refused_at_parse: Option<CaseError>,
    ordinal: usize,
    source: String,
    name: String,
    branch: String,
    snapshot: Option<String>,
    decl: Box<QueryDecl>,
    ordered_refusal: Option<String>,
    expects_expand: bool,
    params_raw: Option<ParamsInput>,
    base_binding: Option<String>,
    branch_spelled: bool,
    start: Option<Box<BranchStart>>,
}

/// The rows expect of a read step: the body under its substitution rule,
/// with the empty shape the mandatory `--- expect shape` section fills in.
fn rows_expect(
    ordered: bool,
    section: &Section<'_>,
    loop_var: Option<&str>,
) -> Result<QueryExpect, CaseError> {
    refuse_comment_lines(&section.body, "expect")?;
    let body: String = section
        .body
        .iter()
        .map(|(_, l)| *l)
        .collect::<Vec<_>>()
        .join("\n");
    validate_subst_tokens(&body, loop_var, &HashSet::new())?;
    Ok(QueryExpect::Rows {
        ordered,
        body_raw: body,
        span: BodySpan {
            start_line: section.header_line + 1,
            len: section.body.len(),
        },
        shape: ShapeExpect {
            lines: Vec::new(),
            span: BodySpan {
                start_line: 0,
                len: 0,
            },
        },
    })
}

/// The step a `branch list` section becomes under `mode`. A rows expect
/// needs a shape section next, as for a declaration.
fn complete_list_step(
    ordinal: usize,
    mode: &ExpectHeader,
    section: &Section<'_>,
    loop_var: Option<&str>,
) -> Result<ListStep, CaseError> {
    let expect = match mode {
        ExpectHeader::Unordered | ExpectHeader::Ordered => {
            rows_expect(matches!(mode, ExpectHeader::Ordered), section, loop_var)?
        }
        ExpectHeader::Error(needle) => {
            refuse_nonempty_body(&section.body, "an `expect error:` section")?;
            QueryExpect::Error {
                needle: needle.clone(),
            }
        }
        ExpectHeader::Ok | ExpectHeader::Affected { .. } | ExpectHeader::Outcome(_) => {
            return Err(mode_for_step(
                "`branch list` takes `unordered`, `ordered`, or `error:`",
            ));
        }
    };
    Ok(ListStep { ordinal, expect })
}

/// The shape of `show`'s rows: the five [`SettingRow::COLUMNS`], each a
/// non-null `String`. It is derived, so a `show` step carries no
/// `--- expect shape` section and none is blessed into one.
fn derived_show_shape() -> ShapeExpect {
    ShapeExpect {
        lines: SettingRow::COLUMNS
            .map(|name| ShapeLine {
                name: name.to_string(),
                shape_type: ShapeType::Scalar(PropType::scalar(ScalarType::String, false)),
            })
            .to_vec(),
        span: BodySpan {
            start_line: 0,
            len: 0,
        },
    }
}

/// A `show` step's explicit `--- expect shape`: the only shape `show` rows
/// can have is the derived one, so any other spelling is refused and the
/// refusal names the derivable shape.
fn refuse_unequal_show_shape(lines: &[ShapeLine], line: usize) -> Result<(), CaseError> {
    let want: Vec<String> = derived_show_shape()
        .lines
        .iter()
        .map(spell_shape_line)
        .collect();
    if lines.iter().map(spell_shape_line).eq(want.iter().cloned()) {
        return Ok(());
    }
    Err(CaseError::new(
        CaseErrorCode::BodyShape,
        format!(
            "`show` derives its shape; drop the `--- expect shape` section, or write exactly `{}`",
            want.join("`, `")
        ),
    )
    .at_line(line))
}

/// The step a `show` section becomes under `mode`. The rows are total in
/// definition order and the statement cannot fail, so `error:` is refused
/// with the mutate modes. The shape comes from [`derived_show_shape`].
fn complete_show_step(
    ordinal: usize,
    id: Option<SettingId>,
    prefix: Vec<SettingStmt>,
    mode: &ExpectHeader,
    section: &Section<'_>,
    loop_var: Option<&str>,
) -> Result<ShowStep, CaseError> {
    let expect = match mode {
        ExpectHeader::Unordered | ExpectHeader::Ordered => {
            rows_expect(matches!(mode, ExpectHeader::Ordered), section, loop_var)?
        }
        ExpectHeader::Error(_)
        | ExpectHeader::Ok
        | ExpectHeader::Affected { .. }
        | ExpectHeader::Outcome(_) => {
            return Err(mode_for_step(format!(
                "`{}` takes `unordered` or `ordered`; it returns the settings rows and does not fail",
                show_statement_name(id)
            )));
        }
    };
    let mut step = ShowStep {
        ordinal,
        id,
        prefix,
        expect,
    };
    if let QueryExpect::Rows { shape, .. } = &mut step.expect {
        *shape = derived_show_shape();
    }
    Ok(step)
}

/// The step a section of only `set` and `reset` lines becomes under `mode`.
fn complete_settings_step(
    ordinal: usize,
    statements: Vec<SettingStmt>,
    mode: &ExpectHeader,
    section: &Section<'_>,
) -> Result<SettingsStep, CaseError> {
    match mode {
        ExpectHeader::Ok => {
            refuse_nonempty_body(&section.body, "an `expect ok` section")?;
            Ok(SettingsStep {
                ordinal,
                statements,
            })
        }
        ExpectHeader::Unordered
        | ExpectHeader::Ordered
        | ExpectHeader::Error(_)
        | ExpectHeader::Affected { .. }
        | ExpectHeader::Outcome(_) => Err(mode_for_step(
            "a settings step takes `ok`; `set` and `reset` return no rows and no counts",
        )),
    }
}

fn affected_refusal(name: &str) -> String {
    format!("`expect affected:` is refused on a control write; `{name}` carries no counts")
}

fn rows_refusal(name: &str) -> String {
    format!("a control write takes `ok` or `error:`; `{name}` returns no rows")
}

/// The expect of a `branch create` or `branch delete` step under `mode`,
/// or why the mode is refused for it.
fn complete_write_expect(
    name: &str,
    mode: &ExpectHeader,
    section: &Section<'_>,
) -> Result<WriteExpect, CaseError> {
    match mode {
        ExpectHeader::Ok => {
            refuse_nonempty_body(&section.body, "an `expect ok` section")?;
            Ok(WriteExpect::Ok)
        }
        ExpectHeader::Error(needle) => {
            refuse_nonempty_body(&section.body, "an `expect error:` section")?;
            Ok(WriteExpect::Error {
                needle: needle.clone(),
            })
        }
        ExpectHeader::Outcome(_) => Err(mode_for_step(
            "`expect outcome:` is accepted on a `branch merge` step only",
        )),
        ExpectHeader::Affected { .. } => Err(mode_for_step(affected_refusal(name))),
        ExpectHeader::Unordered | ExpectHeader::Ordered => Err(mode_for_step(rows_refusal(name))),
    }
}

/// The expect of a `branch merge` step: `complete_write_expect`'s modes,
/// plus the `outcome:` word only a merge has an answer for.
fn complete_merge_expect(
    mode: &ExpectHeader,
    section: &Section<'_>,
) -> Result<MergeExpect, CaseError> {
    if let ExpectHeader::Outcome(outcome) = mode {
        refuse_nonempty_body(&section.body, "an `expect outcome:` section")?;
        return Ok(MergeExpect::Outcome(*outcome));
    }
    Ok(MergeExpect::Write(complete_write_expect(
        "branch merge",
        mode,
        section,
    )?))
}

/// The step a control write becomes under `mode`.
fn complete_control_step(
    ordinal: usize,
    prefix: Vec<SettingStmt>,
    write: ControlSource,
    mode: &ExpectHeader,
    section: &Section<'_>,
) -> Result<ControlStep, CaseError> {
    let name = match &write {
        ControlSource::Branch(write) => write.statement_name(),
        ControlSource::Commit(write) => write.statement_name(),
        ControlSource::Load { stmt, .. } => stmt.statement_name(),
    };
    let write = match write {
        ControlSource::Load { stmt, branch } => ControlWrite::Load {
            stmt,
            branch,
            expect: complete_write_expect(name, mode, section)?,
            plan: None,
        },
        ControlSource::Branch(BranchWrite::Create { name: branch, from }) => ControlWrite::Create {
            name: branch,
            from,
            expect: complete_write_expect(name, mode, section)?,
        },
        ControlSource::Branch(BranchWrite::Delete { name: branch }) => ControlWrite::Delete {
            name: branch,
            expect: complete_write_expect(name, mode, section)?,
        },
        ControlSource::Branch(BranchWrite::Merge {
            source,
            into,
            as_commit,
        }) => ControlWrite::Merge {
            source,
            into,
            as_commit,
            expect: complete_merge_expect(mode, section)?,
            plan: None,
        },
        ControlSource::Commit(CommitWrite::Publish { graph_commit_id }) => ControlWrite::Publish {
            graph_commit_id,
            expect: complete_write_expect(name, mode, section)?,
        },
        ControlSource::Commit(CommitWrite::Drop { graph_commit_id }) => ControlWrite::Drop {
            graph_commit_id,
            expect: complete_write_expect(name, mode, section)?,
        },
    };
    Ok(ControlStep {
        ordinal,
        name,
        prefix,
        write,
        bind: None,
    })
}

/// The `--- reference` section's one form, `skipped: <reason>`.
const REFERENCE_SKIPPED: &str = "skipped:";

/// The fix every misplaced or malformed `--- reference` section names.
const REFERENCE_SKIPPED_FIX: &str = "write `--- reference skipped: <reason>` directly under the read step's last expect section (`--- expect shape`, `--- expect plan` or `--- expect error:`), naming why the reference interpreter's answer is not compared";

/// The reason of a `--- reference skipped: <reason>` header; the reason is
/// required, since the runner prints it whenever it skips the comparison.
fn parse_reference_skipped(rest: &str) -> Result<String, CaseError> {
    let reason = rest
        .trim()
        .strip_prefix(REFERENCE_SKIPPED)
        .map(str::trim)
        .ok_or_else(|| {
            CaseError::new(
                CaseErrorCode::ReferenceSkip,
                format!(
                    "`--- reference {}` is refused; the section's one form is `--- reference skipped: <reason>`",
                    rest.trim()
                ),
            )
            .fix(REFERENCE_SKIPPED_FIX)
        })?;
    if reason.is_empty() {
        return Err(CaseError::new(
            CaseErrorCode::ReferenceSkip,
            "`--- reference skipped:` names no reason; a step opts out of the reference comparison only with a stated reason",
        )
        .fix(REFERENCE_SKIPPED_FIX));
    }
    Ok(reason.to_string())
}

/// Why a `--- reference skipped:` section has no step to attach to; a
/// mutate step, pending or just completed, gets its own refusal.
fn reference_skipped_misplaced(
    pending: Option<&Pending>,
    items: &[Item],
    open_loop: Option<&(String, Vec<String>, Vec<Step>)>,
) -> CaseError {
    let last = match open_loop {
        Some((_, _, steps)) => steps.last(),
        None => match items.last() {
            Some(Item::Step(step)) => Some(step),
            Some(Item::Loop { .. }) | None => None,
        },
    };
    let on_mutate = matches!(pending, Some(Pending::Decl(step)) if step.is_mutation)
        || (pending.is_none() && matches!(last, Some(Step::Mutate(_))));
    let message = if on_mutate {
        "`--- reference skipped:` is refused on a mutate step; the reference interpreter evaluates reads, and a write is not compared"
    } else {
        "`--- reference skipped:` must directly follow a read step's last expect section; it opts that step out of the reference comparison"
    };
    CaseError::new(CaseErrorCode::ReferenceSkip, message).fix(REFERENCE_SKIPPED_FIX)
}

/// The declaration of a step whose source the compiler refused at parse: no
/// parameters and no body, so the step binds nothing and the door it runs
/// through answers with the parse refusal.
fn unparsed_decl() -> QueryDecl {
    QueryDecl::unnamed_read()
}

/// The step a declaration section becomes under `mode`, or why the mode is
/// refused for it.
fn complete_decl_step(
    step: PendingStep,
    mode: &ExpectHeader,
    section: &Section<'_>,
    loop_var: Option<&str>,
) -> Result<Step, CaseError> {
    if let Some(refusal) = &step.refused_at_parse
        && !matches!(mode, ExpectHeader::Error(_))
    {
        return Err(refusal.clone());
    }
    match (mode, step.is_mutation) {
        (ExpectHeader::Outcome(_), _) => Err(mode_for_step(
            "`expect outcome:` is accepted on a `branch merge` step only",
        )),
        (ExpectHeader::Unordered | ExpectHeader::Ordered, true) => Err(mode_for_step(
            "a mutate step takes `ok`, `affected:`, or `error:`; mutation results carry no rows",
        )
        .fix("write `--- expect ok`, `--- expect affected: nodes=<N> edges=<M>` or `--- expect error: <needle>`")),
        (ExpectHeader::Ok | ExpectHeader::Affected { .. }, false) => Err(mode_for_step(
            "a query step takes `unordered`, `ordered`, or `error:`",
        )
        .fix("write `--- expect unordered` with the rows, then `--- expect shape`")),
        (ExpectHeader::Unordered | ExpectHeader::Ordered, false) => {
            let ordered = matches!(mode, ExpectHeader::Ordered);
            if ordered && let Some(reason) = step.ordered_refusal {
                return Err(mode_for_step(reason));
            }
            Ok(Step::Query(Box::new(QueryStep {
                ordinal: step.ordinal,
                source: step.source,
                name: step.name,
                branch: step.branch,
                snapshot: step.snapshot,
                decl: step.decl,
                params_raw: step.params_raw,
                expects_expand: step.expects_expand,
                reference_skipped: None,
                expect: rows_expect(ordered, section, loop_var)?,
                plan: None,
            })))
        }
        (ExpectHeader::Error(needle), is_mutation) => {
            refuse_nonempty_body(&section.body, "an `expect error:` section")?;
            let needle = needle.clone();
            Ok(if is_mutation {
                Step::Mutate(MutateStep {
                    ordinal: step.ordinal,
                    source: step.source,
                    name: step.name,
                    branch: step.branch,
                    as_commit: step.decl.write_mode == MutationWriteMode::AsCommit,
                    ast_params: step.decl.params,
                    params_raw: step.params_raw,
                    expect: MutateExpect::Error { needle },
                    bind: None,
                    base_binding: step.base_binding,
                    branch_spelled: step.branch_spelled,
                    start: step.start,
                    plan: None,
                })
            } else {
                Step::Query(Box::new(QueryStep {
                    ordinal: step.ordinal,
                    source: step.source,
                    name: step.name,
                    branch: step.branch,
                    snapshot: step.snapshot,
                    decl: step.decl,
                    params_raw: step.params_raw,
                    expects_expand: step.expects_expand,
                    reference_skipped: None,
                    expect: QueryExpect::Error { needle },
                    plan: None,
                }))
            })
        }
        (ExpectHeader::Ok, true) => {
            refuse_nonempty_body(&section.body, "an `expect ok` section")?;
            Ok(Step::Mutate(MutateStep {
                ordinal: step.ordinal,
                source: step.source,
                name: step.name,
                branch: step.branch,
                as_commit: step.decl.write_mode == MutationWriteMode::AsCommit,
                ast_params: step.decl.params,
                params_raw: step.params_raw,
                expect: MutateExpect::Ok,
                bind: None,
                base_binding: step.base_binding,
                branch_spelled: step.branch_spelled,
                start: step.start,
                plan: None,
            }))
        }
        (ExpectHeader::Affected { nodes, edges }, true) => {
            refuse_nonempty_body(&section.body, "an `expect affected:` section")?;
            Ok(Step::Mutate(MutateStep {
                ordinal: step.ordinal,
                source: step.source,
                name: step.name,
                branch: step.branch,
                as_commit: step.decl.write_mode == MutationWriteMode::AsCommit,
                ast_params: step.decl.params,
                params_raw: step.params_raw,
                expect: MutateExpect::Affected {
                    nodes: *nodes,
                    edges: *edges,
                },
                bind: None,
                base_binding: step.base_binding,
                branch_spelled: step.branch_spelled,
                start: step.start,
                plan: None,
            }))
        }
    }
}

/// The section kinds a header may name, for a near miss.
const SECTION_KINDS: [&str; 22] = [
    "runner",
    "bench",
    "schema",
    "seed",
    "branches",
    "csv",
    "load",
    "query",
    "mutate",
    "concurrent",
    "params",
    "pin",
    "expect",
    "bind",
    "restart",
    "apply",
    "optimize",
    "loop",
    "foreach",
    "endloop",
    "seam",
    "reference",
];

fn is_branches_section(name: &str) -> bool {
    name == "branches" || name.starts_with("branches ")
}

/// The optional `--- schema` + `--- seed` pair, the optional `--- branches`
/// after them, and the sections after those; the schema's refusal and the
/// seed's report together, neither hiding the other.
fn parse_fixture<'a>(
    sections: &'a [Section<'a>],
) -> Result<(Option<Fixture>, &'a [Section<'a>]), Vec<CaseError>> {
    match sections.first().map(|s| s.name.as_str()) {
        Some("schema") => {
            if !sections
                .get(1)
                .is_some_and(|s| s.name == "seed" || s.name.starts_with("seed "))
            {
                return Err(vec![
                    CaseError::new(
                        CaseErrorCode::SectionOrder,
                        "schema and seed are optional together; the second section must be `--- seed`",
                    )
                    .fix("write `--- seed` directly after `--- schema`, or drop both"),
                ]);
            }
            let schema = sections[0]
                .body
                .iter()
                .map(|(_, l)| *l)
                .collect::<Vec<_>>()
                .join("\n");
            let mut errors = Vec::new();
            if let Err(error) = parse_case_schema(&schema, sections[0].header_line + 1) {
                errors.push(error);
            }
            let seed = (|| {
                if sections[1].name == "seed" {
                    refuse_comment_lines(&sections[1].body, "seed")?;
                }
                Seed::parse(&sections[1].name, yaml_body(&sections[1].body))
                    .map_err(|error| error.line_or(sections[1].header_line + 1))
            })();
            let seed = match seed {
                Ok(seed) => seed,
                Err(error) => {
                    errors.push(error);
                    return Err(errors);
                }
            };
            let (branches, rest) = match sections.get(2) {
                Some(section) if is_branches_section(&section.name) => {
                    for (idx, line) in &section.body {
                        if line.split("${").skip(1).any(|after| {
                            !after.starts_with(&BRANCH_MARKER["${".len()..])
                        }) {
                            errors.push(
                                CaseError::new(
                                    CaseErrorCode::SubstitutionPlacement,
                                    "a branches recipe admits `${branch}` and no other `${` marker",
                                )
                                .fix("write `${branch}` for the branch's name, or drop the marker")
                                .at_line(idx + 1),
                            );
                        }
                    }
                    if !errors.is_empty() {
                        return Err(errors);
                    }
                    let arguments = section.name["branches".len()..].trim();
                    if arguments.contains("${") {
                        (None, &sections[3..])
                    } else {
                        match Branches::parse(arguments, &yaml_body(&section.body))
                            .map_err(|error| error.line_or(section.header_line + 1))
                        {
                            Ok(branches) => (Some(branches), &sections[3..]),
                            Err(error) => {
                                errors.push(error);
                                return Err(errors);
                            }
                        }
                    }
                }
                _ => (None, &sections[2..]),
            };
            let source = sections[..sections.len() - rest.len()]
                .iter()
                .map(Section::text)
                .collect::<String>();
            if errors.is_empty() {
                Ok((
                    Some(Fixture {
                        schema,
                        seed,
                        branches,
                        source: source.trim_end().into(),
                    }),
                    rest,
                ))
            } else {
                Err(errors)
            }
        }
        Some(name) if name == "seed" || name.starts_with("seed ") => Err(vec![
            CaseError::new(
                CaseErrorCode::SectionOrder,
                "schema and seed are optional together; `--- schema` must precede `--- seed`",
            )
            .fix("write `--- schema` before `--- seed`, or drop both"),
        ]),
        Some(name) if is_branches_section(name) => Err(vec![
            CaseError::new(
                CaseErrorCode::SectionOrder,
                "`--- branches` follows `--- schema` and `--- seed`; it declares branches over the seed",
            )
            .fix("write `--- schema` and `--- seed` before `--- branches`, or drop it"),
        ]),
        _ => Ok((None, sections)),
    }
}

/// A message written as text, under the code of the rule it states.
fn coded(code: CaseErrorCode) -> impl Fn(String) -> CaseError {
    move |message| CaseError::from(message).code(code)
}

/// A mode the step kind refuses, with the rule's fix unless the site names
/// a closer one.
fn mode_for_step(message: impl Into<String>) -> CaseError {
    CaseError::new(CaseErrorCode::ExpectModeForStep, message).fix(
        "write the mode the step kind takes: `unordered` or `ordered` on a read, `ok`, `error:` or `affected:` on a write, `outcome:` on a merge",
    )
}

/// A step that opened before the previous one got its `--- expect`.
fn missing_previous_expect() -> CaseError {
    CaseError::new(
        CaseErrorCode::MissingExpect,
        "the previous step is missing its `--- expect`",
    )
    .fix("write `--- expect <mode>` after the previous step")
}

/// A `${name}` operand with no `--- bind commit $name` before it.
fn unbound(name: &str) -> CaseError {
    CaseError::new(
        CaseErrorCode::UnboundName,
        format!("`${{{name}}}` is not bound; `--- bind commit ${name}` must precede this step"),
    )
    .fix(format!(
        "write `--- bind commit ${name}` after the write step whose commit this names"
    ))
}

/// The refusal for a rows step whose `--- expect shape` did not arrive
/// next: any other section, or the end of the file, ends the case here.
fn missing_shape(step: &Step) -> CaseError {
    let line = match step.read_expect() {
        Some(QueryExpect::Rows { span, .. }) => span.start_line,
        Some(QueryExpect::Error { .. } | QueryExpect::Succeeds) | None => 0,
    };
    CaseError::new(
        CaseErrorCode::MissingShape,
        "the rows expect needs an `--- expect shape` section directly after it; write it from the .pg schema, or fill it with OMNIGRAPH_GQ_BLESS=1 and review the diff",
    )
    .fix("write `--- expect shape` under the rows, one `<column>: <Type>` line per returned column")
    .at_line(line)
}

/// The variable a refused loop head meant, so its body still binds.
fn placeholder_loop_var(rest: &str) -> String {
    rest.split_whitespace()
        .next()
        .map(|token| token.trim_start_matches('$'))
        .filter(|name| !name.is_empty())
        .unwrap_or("_")
        .to_string()
}

/// The step under construction and the sections it still waits for. A
/// refused section abandons all of it at once, so one mistake reports once
/// and the sections that would have completed the step are skipped.
#[derive(Default)]
struct StepCursor {
    pending: Option<Pending>,
    awaiting_shape: Option<Step>,
    awaiting_plan: Option<Step>,
    /// A query step whose last expect section is parsed, waiting for an
    /// optional `--- reference skipped:` section.
    awaiting_reference: Option<Step>,
    awaiting_load_plan: bool,
    awaiting_seam_step: bool,
    skip_continuations: bool,
}

impl StepCursor {
    fn abandon(&mut self) {
        *self = StepCursor {
            skip_continuations: true,
            ..StepCursor::default()
        };
    }

    /// Whether `kind` continues the step a refusal abandoned.
    fn skips(&mut self, kind: &str) -> bool {
        if self.skip_continuations && matches!(kind, "expect" | "params" | "reference") {
            return true;
        }
        self.skip_continuations = false;
        false
    }
}

/// The open loop and what recovery knows about it: a refused section leaves
/// the parser where an accepted one would (`abandon`), so one mistake in a
/// loop reports once and the loop still closes.
#[derive(Default)]
struct LoopCursor {
    open: Option<(String, Vec<String>, Vec<Step>)>,
    header_line: usize,
    placeholder: bool,
    refused_inside: bool,
    skip_endloop: bool,
}

impl LoopCursor {
    fn var(&self) -> Option<&str> {
        self.open.as_ref().map(|(var, _, _)| var.as_str())
    }

    fn close(&mut self) -> Option<(String, Vec<String>, Vec<Step>)> {
        self.placeholder = false;
        self.open.take()
    }

    /// Whether `kind` closes the loop a refused head opened.
    fn skips(&mut self, kind: &str) -> bool {
        if self.skip_endloop && kind == "endloop" {
            self.skip_endloop = false;
            if self.placeholder {
                self.close();
            }
            return true;
        }
        false
    }

    fn abandon(&mut self, kind: &str, rest: &str, line: usize) {
        self.refused_inside |= self.open.is_some() && !self.placeholder;
        match kind {
            "loop" | "foreach" => {
                self.skip_endloop = true;
                if self.open.is_none() {
                    self.open = Some((placeholder_loop_var(rest), Vec::new(), Vec::new()));
                    self.header_line = line;
                    self.placeholder = true;
                }
            }
            "endloop" => {
                self.close();
                self.refused_inside = false;
            }
            _ => {}
        }
    }
}

fn push_step(items: &mut Vec<Item>, loops: &mut LoopCursor, step: Step) {
    match &mut loops.open {
        Some((_, _, steps)) => steps.push(step),
        None => items.push(Item::Step(step)),
    }
}

/// A rows step whose `--- expect shape` did not arrive next: a `show`
/// step derives its shape and is complete, any other rows step is
/// refused.
fn settle_shape(
    items: &mut Vec<Item>,
    loops: &mut LoopCursor,
    awaiting: Option<Step>,
) -> Result<(), CaseError> {
    match awaiting {
        Some(step) if matches!(step, Step::Show(_) | Step::BranchRead(_)) => {
            push_step(items, loops, step);
            Ok(())
        }
        Some(step) => {
            let refusal = missing_shape(&step);
            push_step(items, loops, step);
            Err(refusal)
        }
        None => Ok(()),
    }
}

/// Every refusal the case carries, stage by stage: the header's problems
/// together, the runner and fixture sections, then each step section on its
/// own (a failed section drops its continuations, `--- expect` and
/// `--- params`, so one mistake reports once), then the whole-case rules.
/// The runner section of a case text on its own, for a rule that needs the
/// declared configuration of a case the parser may otherwise refuse.
pub fn parse_case_runner(text: &str) -> Option<RunnerConfig> {
    let lines: Vec<&str> = text.lines().collect();
    let (_, sections) = split_sections(&lines);
    let first = sections
        .first()
        .filter(|section| section.name == "runner")?;
    parse_runner(&yaml_body(&first.body)).ok()
}

/// The 1-based line of the runner section's `timeout_ms` key, quoted or
/// bare, else the runner header's.
fn timeout_line(lines: &[&str]) -> usize {
    let (_, sections) = split_sections(lines);
    let Some(runner) = sections.first().filter(|section| section.name == "runner") else {
        return 1;
    };
    runner
        .body
        .iter()
        .find(|(_, line)| {
            let key = line.trim_start();
            let key = key.strip_prefix(['"', '\'']).unwrap_or(key);
            key.strip_prefix("timeout_ms")
                .map(|rest| rest.trim_start_matches(['"', '\'']).trim_start())
                .is_some_and(|rest| rest.starts_with(':'))
        })
        .map_or(runner.header_line + 1, |(idx, _)| idx + 1)
}

/// Every refusal `--check` reports for one case text, in line order: the
/// parser's, then the corpus admission when `corpus` reads the case as a
/// member of the required corpus, located at its `timeout_ms` line.
pub fn check_text(stem: &str, text: &str, corpus: bool) -> Vec<CaseError> {
    let mut errors = match parse_case(stem, text) {
        Ok(_) => Vec::new(),
        Err(errors) => errors.into_vec(),
    };
    if corpus
        && let Some(runner) = parse_case_runner(text)
        && let Err(error) = corpus_admission(&runner)
    {
        let lines: Vec<&str> = text.lines().collect();
        errors.push(error.located(timeout_line(&lines), &lines));
    }
    errors.sort_by_key(|error| error.line.unwrap_or(usize::MAX));
    errors
}

/// The surface of the case format at [`GQT_FORMAT_VERSION`], derived from
/// the tables the parser dispatches on: the header keys, the runner rule,
/// the section kinds, the expect modes, the corpus cap, and every rule under
/// its code. `tests/grammar/v<N>.txt` pins it, so a change to the surface is
/// a diff in review and a new version when it is not compatible.
pub fn grammar_text() -> String {
    let mut out = format!("gqt format {GQT_FORMAT_VERSION}\n");
    out.push_str(&format!("header keys: {}\n", HEADER_KEYS.join(", ")));
    out.push_str(&format!("sections: {}\n", SECTION_KINDS.join(", ")));
    out.push_str(&format!("expect modes: {}\n", EXPECT_MODE_WORDS.join(", ")));
    out.push_str(&format!("corpus timeout_ms: at most {CORPUS_TIMEOUT_MS}\n"));
    out.push_str("rules:\n");
    for code in CaseErrorCode::ALL {
        out.push_str(&format!("  {}: {}\n", code.name(), code.rule()));
    }
    out.push_str(&capability::grammar_lines());
    out
}

pub fn parse_case(stem: &str, text: &str) -> Result<Case, CaseErrors> {
    parse_case_at(stem, text, None)
}

/// [`parse_case`] with the name the case's `--- bench` section sweeps bound
/// to `swept`, one of the sweep's values; `None` binds the first, which is
/// what a host with a scripted clock runs.
pub fn parse_case_at(stem: &str, text: &str, swept: Option<u64>) -> Result<Case, CaseErrors> {
    let bound = if text.contains('\r') {
        None
    } else {
        bench::bind(text, swept).map_err(CaseErrors::one)?
    };
    let Some((bound, value)) = bound else {
        return parse_text(stem, text);
    };
    let mut case = parse_text(stem, &bound)?;
    case.input_text = text.into();
    case.swept = Some(value);
    Ok(case)
}

fn parse_text(stem: &str, text: &str) -> Result<Case, CaseErrors> {
    if text.contains('\r') {
        return Err(CaseErrors::one(
            CaseError::new(
                CaseErrorCode::LineEndings,
                "case files are UTF-8 with `\\n` line endings; `\\r` found",
            )
            .fix("convert the file to `\\n` line endings"),
        ));
    }
    let lines: Vec<&str> = text.lines().collect();
    let mut errors: Vec<CaseError> = Vec::new();
    let (header_lines, sections) = split_sections(&lines);
    let (header, header_issue) = match parse_header(&header_lines) {
        Ok(header) => (Some(header), None),
        Err((issue, found)) => {
            errors.extend(found.into_iter().map(|error| error.located(1, &lines)));
            (None, issue)
        }
    };
    if let Some(issue) = header.as_ref().map(|h| &h.issue).or(header_issue.as_ref())
        && let Err(error) = check_file_name(stem, issue)
    {
        errors.push(error.located(1, &lines));
    }

    let (runner, sections) = match sections.first() {
        Some(first) if first.name == "runner" => {
            let runner = match parse_runner(&yaml_body(&first.body)) {
                Ok(runner) => Some(runner),
                Err(error) => {
                    errors.push(
                        CaseError::from(error)
                            .code(CaseErrorCode::RunnerConfig)
                            .fix("write `timeout_ms: <ms>` and `environments:` as a list of `- target: <target>` with `storage: <storage>` (and `seeds:` under DST)")
                            .located(first.header_line + 1, &lines),
                    );
                    None
                }
            };
            (runner, &sections[1..])
        }
        Some(first) if nearest(first.name.as_str(), &["runner"]).is_some() => {
            errors.push(
                CaseError::new(
                    CaseErrorCode::MissingRunner,
                    format!(
                        "the first section must be `--- runner` with explicit configuration, not `--- {}`",
                        first.name
                    ),
                )
                .fix("did you mean `--- runner`?")
                .located(first.header_line + 1, &lines),
            );
            (None, &sections[1..])
        }
        first => {
            let line = first.map_or(header_lines.len() + 1, |s| s.header_line + 1);
            errors.push(
                CaseError::new(
                    CaseErrorCode::MissingRunner,
                    "the first section must be `--- runner` with explicit configuration",
                )
                .fix("write `--- runner` with `timeout_ms:` and `environments:` as the first section")
                .located(line, &lines),
            );
            (None, &sections[..])
        }
    };
    let (bench_header, sections) = match sections.first() {
        Some(first) if first.name == "bench" => (Some(first), &sections[1..]),
        _ => (None, sections),
    };
    let bench = match bench_header.map(|section| bench::parse(&yaml_body(&section.body))) {
        Some(Ok(bench)) => Some(bench),
        Some(Err(error)) => {
            let line = bench_header.map_or(1, |section| section.header_line + 1);
            errors.push(error.located(line, &lines));
            None
        }
        None => None,
    };
    let fixture_sections = sections;
    let (fixture, sections) = match parse_fixture(sections) {
        Ok(parts) => parts,
        Err(fixture_errors) => {
            let line = sections.first().map_or(1, |s| s.header_line + 1);
            errors.extend(
                fixture_errors
                    .into_iter()
                    .map(|error| error.located(line, &lines)),
            );
            let fixture_sections = sections
                .iter()
                .take_while(|s| {
                    s.name == "schema"
                        || s.name == "seed"
                        || s.name.starts_with("seed ")
                        || is_branches_section(&s.name)
                })
                .count();
            (None, &sections[fixture_sections..])
        }
    };

    let mut needs_indices = header.as_ref().is_some_and(|h| h.traversal.is_some());
    let mut items: Vec<Item> = Vec::new();
    let mut loops = LoopCursor::default();
    let mut cursor = StepCursor::default();
    let mut ordinal = 0usize;
    let mut seams = BTreeMap::new();
    let mut requests = BTreeMap::new();
    let mut pins: BTreeMap<usize, Vec<DecisionPin>> = BTreeMap::new();
    let mut loop_closed_at: Option<usize> = None;
    let mut source_lines = BTreeMap::new();
    let mut csv_sections: BTreeMap<String, String> = BTreeMap::new();
    let mut substitutable_lines: HashSet<usize> = HashSet::new();
    if let Some(section) = fixture_sections
        .iter()
        .take(3)
        .find(|s| is_branches_section(&s.name))
    {
        substitutable_lines.extend(section.body.iter().map(|(i, _)| *i));
    }
    let mut bound_names: HashSet<String> = HashSet::new();
    let mut block_refused = false;
    let mut bench_misplaced = false;

    for section in sections {
        let (kind, rest) = match section.name.split_once([' ', '\t']) {
            Some((k, rest)) => (k, rest),
            None => (section.name.as_str(), ""),
        };
        if cursor.skips(kind) {
            substitutable_lines.extend(section.body.iter().map(|(i, _)| *i));
            continue;
        }
        if loops.skips(kind) {
            continue;
        }
        let expect_word = if kind == "expect" { rest.trim() } else { "" };
        let preamble: Result<(), CaseError> = (|| {
            if !expect_word.starts_with("shape") {
                settle_shape(&mut items, &mut loops, cursor.awaiting_shape.take())?;
            }
            if expect_word != "plan" {
                cursor.awaiting_load_plan = false;
            }
            if let Some(step) = cursor
                .awaiting_plan
                .take_if(|_| expect_word != "plan" && kind != "reference")
            {
                push_step(&mut items, &mut loops, step);
            }
            if let Some(step) = cursor.awaiting_reference.take_if(|_| kind != "reference") {
                push_step(&mut items, &mut loops, step);
            }
            if cursor.awaiting_seam_step && !matches!(kind, "mutate" | "load" | "seam") {
                cursor.awaiting_seam_step = false;
                return Err(
                "invalid_case: a seam must directly precede its mutate step (a GQ mutation or a branch statement) or load step; no seam is crossed by a query step yet".into()
            );
            }
            Ok(())
        })();
        if let Err(error) = preamble {
            errors.push(error.located(section.header_line + 1, &lines));
        }
        let outcome: Result<(), CaseError> = (|| {
            if matches!(
                kind,
                "query" | "mutate" | "load" | "restart" | "optimize" | "concurrent" | "apply"
            ) {
                source_lines.insert(ordinal + 1, section.header_line + 1);
                cursor.awaiting_seam_step = false;
            }
            match kind {
                "seam" => {
                    if loops.open.is_some() {
                        return Err(CaseError::new(
                            CaseErrorCode::LoopStructure,
                            "seam directives inside loops are not supported",
                        )
                        .fix("close the loop with `--- endloop` and arm the seam on a step outside it"));
                    }
                    if seams.values().map(Vec::len).sum::<usize>() >= 16 {
                        return Err("invalid_case: a case admits at most 16 seam directives".into());
                    }
                    if !rest.is_empty() || cursor.pending.is_some() {
                        return Err(CaseError::new(
                            CaseErrorCode::SectionOrder,
                            "seam takes no header arguments and must precede a complete step",
                        )
                        .fix("write `--- seam` bare, after the previous step's `--- expect` and directly above the `--- mutate` or `--- load` step it arms"));
                    }
                    let seam = parse_seam(&yaml_body(&section.body))?;
                    let step_seams: &mut Vec<SeamDirective> = seams.entry(ordinal + 1).or_default();
                    if step_seams.iter().any(|earlier| earlier.at == seam.at) {
                        return Err((format!(
                        "invalid_case: seam {} is declared twice before one step; one directive per seam per step",
                        seam.at
                    )).into());
                    }
                    step_seams.push(seam);
                    cursor.awaiting_seam_step = true;
                }
                "fault" => {
                    return Err(CaseError::new(
                        CaseErrorCode::UnknownSection,
                        "there is no `--- fault` section; a code seam is a `--- seam` with the same `at`, `occurrence` and `scope` and `action: fail` (was `return_error`) or `action: skip`, and a store fault is a `--- seam` naming a store place with `subject:` or a decision seam with a store action",
                    )
                    .fix("write `--- seam` with `at:`, `occurrence:`, `scope:` and `action:` lines"));
                }
                "bench" => {
                    return Err(CaseError::new(
                        CaseErrorCode::SectionOrder,
                        "`--- bench` is out of position; it directly follows `--- runner`, once",
                    )
                    .fix("move the `--- bench` section directly under the `--- runner` section"));
                }
                "runner" | "schema" | "seed" | "branches" => {
                    return Err(CaseError::new(
                        CaseErrorCode::SectionOrder,
                        format!(
                            "`--- {kind}` is out of position; schema, seed, then branches lead the file, once each"
                        ),
                    )
                    .fix(format!(
                        "move the `--- {kind}` section to the head of the file, after `--- runner`, or drop it"
                    )));
                }
                "csv" => {
                    if cursor.pending.is_some() {
                        return Err(missing_previous_expect());
                    }
                    let name = rest.trim();
                    if name.is_empty()
                        || name.contains(['/', '\\'])
                        || name.contains("..")
                        || name.chars().any(char::is_whitespace)
                    {
                        return Err(CaseError::new(
                            CaseErrorCode::BodyShape,
                            "`--- csv <name>` names one file, a bare name without separators",
                        )
                        .fix("write `--- csv <file.csv>` with a bare file name"));
                    }
                    let mut text = section
                        .body
                        .iter()
                        .map(|(_, l)| *l)
                        .collect::<Vec<_>>()
                        .join("\n");
                    text.push('\n');
                    if csv_sections.insert(name.to_string(), text).is_some() {
                        return Err(CaseError::new(
                            CaseErrorCode::BodyShape,
                            format!("`--- csv {name}` is given twice"),
                        )
                        .fix("keep one `--- csv` section per file name"));
                    }
                    return Ok(());
                }
                "load" => {
                    if cursor.pending.is_some() {
                        return Err(missing_previous_expect());
                    }
                    let (seed, mode, branch) = generate::parse_arguments(rest, true)?;
                    let generated = Generated::parse(seed, &yaml_body(&section.body))?;
                    generate::require_batches(
                        &generated,
                        "give a table `rows:` and `commits:` of at least 1, or make the recipe a `--- seed` section",
                    )?;
                    ordinal += 1;
                    cursor.pending = Some(Pending::Load {
                        ordinal,
                        branch,
                        mode,
                        generated,
                    });
                }
                "query" | "mutate" => {
                    let (branch, snapshot, from, if_commit) = if kind == "query" {
                        let (branch, snapshot) =
                            parse_query_target(rest).map_err(coded(CaseErrorCode::StepKind))?;
                        (branch, snapshot, None, None)
                    } else {
                        let target =
                            parse_mutate_target(rest).map_err(coded(CaseErrorCode::StepKind))?;
                        (target.branch, None, target.from, target.if_commit)
                    };
                    if cursor.pending.is_some() {
                        return Err(missing_previous_expect());
                    }
                    if let Some(name) = &if_commit
                        && !bound_names.contains(name)
                    {
                        return Err(CaseError::new(
                            CaseErrorCode::UnboundName,
                            format!(
                                "`if_commit: ${name}` is not bound; `--- bind commit ${name}` must precede this step"
                            ),
                        )
                        .fix(format!(
                            "write `--- bind commit ${name}` after the write step whose commit this names"
                        )));
                    }
                    let start = (from.is_some() || if_commit.is_some())
                        .then(|| Box::new(BranchStart { from, if_commit }));
                    let source: String = section
                        .body
                        .iter()
                        .map(|(_, l)| *l)
                        .collect::<Vec<_>>()
                        .join("\n");
                    let parsed = parse_query(&source).map_err(|e| {
                        let misplaced = section.body.iter().find(|(_, l)| {
                            l.match_indices("${")
                                .any(|(pos, _)| !admitted_operand_at(l, pos))
                        });
                        if let Some((idx, _)) = misplaced {
                            return CaseError::new(
                                CaseErrorCode::SubstitutionPlacement,
                                format!(
                                    "`${{...}}` is refused in a `--- {kind}` body except as a `from commit ${{name}}` operand; a step's values come from its `--- params` body"
                                ),
                            )
                            .fix("declare a `$name` parameter in the statement and write `${...}` in the step's `--- params` body")
                            .at_line(idx + 1);
                        }
                        CaseError::new(
                            CaseErrorCode::QueryParse,
                            format!(
                                "`--- {kind}` section starting at line {} does not parse: {e}",
                                section.header_line + 1
                            ),
                        )
                        .fix(format!(
                            "rewrite the `--- {kind}` body so it parses; the message names where the grammar stopped"
                        ))
                    });
                    let file = match parsed {
                        Ok(file) => file,
                        Err(refusal) if refusal.code == CaseErrorCode::QueryParse => {
                            // A refusal at parse is a step only under an
                            // `expect error:`, which `complete_decl_step` checks.
                            // Every `${` left in the body sits in an operand
                            // position (a misplaced one is refused above).
                            substitutable_lines.extend(
                                section
                                    .body
                                    .iter()
                                    .filter(|(_, l)| l.contains("${"))
                                    .map(|(i, _)| *i),
                            );
                            ordinal += 1;
                            cursor.pending = Some(Pending::Decl(PendingStep {
                                is_mutation: kind == "mutate",
                                refused_at_parse: Some(refusal.at_line(section.header_line + 1)),
                                ordinal,
                                source: source.clone(),
                                name: String::new(),
                                branch_spelled: branch.is_some(),
                                branch: branch.unwrap_or_else(|| MAIN_BRANCH.to_string()),
                                snapshot,
                                decl: Box::new(unparsed_decl()),
                                ordered_refusal: None,
                                expects_expand: false,
                                params_raw: None,
                                base_binding: None,
                                start,
                            }));
                            return Ok(());
                        }
                        Err(refusal) => return Err(refusal),
                    };
                    refuse_process_settings(&file.settings, &section.body)?;
                    let empty = file.empty_kind();
                    if let Some(name) = &snapshot {
                        if !bound_names.contains(name) {
                            return Err(CaseError::new(
                                CaseErrorCode::UnboundName,
                                format!(
                                    "`snapshot: ${name}` is not bound; `--- bind commit ${name}` must precede this step"
                                ),
                            )
                            .fix(format!(
                                "write `--- bind commit ${name}` after the write step whose commit this names"
                            )));
                        }
                        if !matches!(&file.body, FileBody::Queries(decls) if !decls.is_empty()) {
                            return Err(CaseError::new(
                                CaseErrorCode::StepKind,
                                "`snapshot:` selects a query declaration's read target; a statement takes no target",
                            ));
                        }
                    }
                    if start.is_some()
                        && !matches!(&file.body, FileBody::Queries(decls) if !decls.is_empty())
                    {
                        return Err(CaseError::new(
                            CaseErrorCode::StepKind,
                            "`from:` and `if_commit:` apply to a mutation declaration; a statement takes neither",
                        ));
                    }
                    let decls = match file.body {
                        FileBody::Queries(_) if matches!(empty, Some(EmptyFile::SettingsOnly)) => {
                            if kind == "query" {
                                return Err(CaseError::new(
                                    CaseErrorCode::StepKind,
                                    "a settings step is a `--- mutate` step; use `--- mutate`",
                                )
                                .fix("write `--- mutate` as the section header"));
                            }
                            if branch.is_some() {
                                return Err(CaseError::new(
                                    CaseErrorCode::StepKind,
                                    "a settings step changes the case session, not a branch; drop the `branch:` argument",
                                ));
                            }
                            ordinal += 1;
                            cursor.pending = Some(Pending::Settings {
                                ordinal,
                                statements: file.settings,
                            });
                            return Ok(());
                        }
                        FileBody::Queries(decls) => decls,
                        FileBody::Show(id) => {
                            if kind == "mutate" {
                                return Err(CaseError::new(
                                    CaseErrorCode::StepKind,
                                    format!(
                                        "`{}` under `--- mutate` is refused; use `--- query`",
                                        show_statement_name(id)
                                    ),
                                )
                                .fix("write `--- query` as the section header"));
                            }
                            if branch.is_some() {
                                return Err(CaseError::new(
                                    CaseErrorCode::StepKind,
                                    "`show` reads the case session, not a branch; drop the `branch:` argument",
                                ));
                            }
                            ordinal += 1;
                            cursor.pending = Some(Pending::Show {
                                ordinal,
                                id,
                                prefix: file.settings,
                            });
                            return Ok(());
                        }
                        FileBody::Branch(stmt) => {
                            if kind == "query" && stmt.is_write() {
                                return Err(CaseError::new(
                                    CaseErrorCode::StepKind,
                                    "a control write under `--- query` is refused; use `--- mutate`",
                                )
                                .fix("write `--- mutate` as the section header"));
                            }
                            if kind == "mutate" && !stmt.is_write() {
                                return Err(CaseError::new(
                                    CaseErrorCode::StepKind,
                                    format!(
                                        "`{}` under `--- mutate` is refused; use `--- query`",
                                        stmt.statement_name()
                                    ),
                                )
                                .fix("write `--- query` as the section header"));
                            }
                            if branch.is_some() {
                                return Err(CaseError::new(
                                    CaseErrorCode::StepKind,
                                    "a branch statement names its branches itself; drop the `branch:` argument",
                                ));
                            }
                            ordinal += 1;
                            cursor.pending = Some(match stmt {
                                BranchStmt::List => Pending::List { ordinal },
                                BranchStmt::Read(read) => {
                                    for operand in branch_read_operands(&read) {
                                        if let Some(name) = bound_operand(operand)
                                            && !bound_names.contains(name)
                                        {
                                            return Err(unbound(name));
                                        }
                                    }
                                    let bound = branch_read_operands(&read)
                                        .into_iter()
                                        .filter(|operand| bound_operand(operand).is_some())
                                        .count();
                                    if bound > 0 && source.matches("${").count() == bound {
                                        substitutable_lines
                                            .extend(section.body.iter().map(|(i, _)| *i));
                                    }
                                    Pending::BranchRead {
                                        ordinal,
                                        prefix: file.settings,
                                        read,
                                        source: source.clone(),
                                    }
                                }
                                BranchStmt::Write(write) => {
                                    if let BranchWrite::Create {
                                        from: Some(BranchCreateFrom::Commit(commit)),
                                        ..
                                    } = &write
                                        && let Some(name) = bound_operand(commit)
                                    {
                                        if !bound_names.contains(name) {
                                            return Err(unbound(name));
                                        }
                                        if source.matches("${").count() == 1 {
                                            substitutable_lines
                                                .extend(section.body.iter().map(|(i, _)| *i));
                                        }
                                    }
                                    Pending::Control {
                                        ordinal,
                                        prefix: file.settings,
                                        write: ControlSource::Branch(write),
                                    }
                                }
                            });
                            return Ok(());
                        }
                        FileBody::Commit(write) => {
                            if kind == "query" {
                                return Err(CaseError::new(
                                    CaseErrorCode::StepKind,
                                    "a control write under `--- query` is refused; use `--- mutate`",
                                )
                                .fix("write `--- mutate` as the section header"));
                            }
                            if branch.is_some() {
                                return Err(CaseError::new(
                                    CaseErrorCode::StepKind,
                                    "a commit statement acts on the commit's recorded target; drop the `branch:` argument",
                                ));
                            }
                            if let Some(name) = bound_operand(write.graph_commit_id()) {
                                if !bound_names.contains(name) {
                                    return Err(unbound(name));
                                }
                                substitutable_lines.extend(section.body.iter().map(|(i, _)| *i));
                            }
                            ordinal += 1;
                            cursor.pending = Some(Pending::Control {
                                ordinal,
                                prefix: file.settings,
                                write: ControlSource::Commit(write),
                            });
                            return Ok(());
                        }
                        FileBody::Load(stmt) => {
                            if kind == "query" {
                                return Err(CaseError::new(
                                    CaseErrorCode::StepKind,
                                    "a load statement under `--- query` is refused; use `--- mutate`",
                                )
                                .fix("write `--- mutate` as the section header"));
                            }
                            ordinal += 1;
                            cursor.pending = Some(Pending::Control {
                                ordinal,
                                prefix: file.settings,
                                write: ControlSource::Load { stmt, branch },
                            });
                            return Ok(());
                        }
                        FileBody::Explain(_) | FileBody::ExplainLoad(_) => {
                            return Err(CaseError::new(
                                CaseErrorCode::StepKind,
                                format!(
                                    "an `explain` statement under `--- {kind}` is refused; assert the plan with `--- expect plan`"
                                ),
                            )
                            .fix("write the query itself and add `--- expect plan` after its `--- expect shape`"));
                        }
                    };
                    // The step runs the section's last declaration; the reads
                    // before it are the declared reads it calls, which resolve
                    // in the same source unit.
                    let Some((decl, called)) = decls.split_last() else {
                        return Err(CaseError::new(
                            CaseErrorCode::StepKind,
                            format!("a `--- {kind}` section must hold a declaration, got none"),
                        )
                        .fix("write the query or mutation declaration the step runs"));
                    };
                    if called.iter().any(QueryDecl::is_mutation) {
                        return Err(CaseError::new(
                            CaseErrorCode::StepKind,
                            format!(
                                "a `--- {kind}` section holds the declared reads its last declaration \
                                 calls before it; a mutation declaration is the last or none"
                            ),
                        )
                        .fix("split the mutation declarations into one section each"));
                    }
                    for read in called {
                        inspect_decl(read, &mut needs_indices)?;
                    }
                    let is_mutation = decl.is_mutation();
                    if kind == "query" && is_mutation {
                        return Err(CaseError::new(
                            CaseErrorCode::StepKind,
                            "a mutation declaration under `--- query` is refused; use `--- mutate`",
                        )
                        .fix("write `--- mutate` as the section header"));
                    }
                    if kind == "mutate" && !is_mutation {
                        return Err(CaseError::new(
                            CaseErrorCode::StepKind,
                            "a read declaration under `--- mutate` is refused; use `--- query`",
                        )
                        .fix("write `--- query` as the section header"));
                    }
                    inspect_decl(decl, &mut needs_indices)?;
                    let base_binding = match &decl.write_mode {
                        MutationWriteMode::Unattached {
                            base: Some(UnattachedBase::Literal(text)),
                        } => bound_operand(text),
                        MutationWriteMode::Unattached { .. }
                        | MutationWriteMode::Publish
                        | MutationWriteMode::AsCommit => None,
                    };
                    if let Some(name) = base_binding {
                        if !bound_names.contains(name) {
                            return Err(unbound(name));
                        }
                        if source.matches("${").count() == 1 {
                            substitutable_lines.extend(
                                section
                                    .body
                                    .iter()
                                    .filter(|(_, l)| l.contains("${"))
                                    .map(|(i, _)| *i),
                            );
                        }
                    }
                    ordinal += 1;
                    cursor.pending = Some(Pending::Decl(PendingStep {
                        is_mutation,
                        refused_at_parse: None,
                        ordinal,
                        source: source.clone(),
                        name: decl.name.clone(),
                        branch_spelled: branch.is_some(),
                        branch: branch.unwrap_or_else(|| MAIN_BRANCH.to_string()),
                        snapshot,
                        decl: Box::new(decl.clone()),
                        ordered_refusal: ordered_refusal(decl),
                        expects_expand: expects_expand(decl),
                        params_raw: None,
                        base_binding: base_binding.map(str::to_string),
                        start,
                    }));
                }
                "concurrent" => {
                    let line = section.header_line + 1;
                    let (scripted, measured) = match rest.trim() {
                        "" => (false, false),
                        "scripted" => (true, false),
                        "measured" => (false, true),
                        other => {
                            return Err(CaseError::new(
                                CaseErrorCode::StepKind,
                                format!(
                                    "`--- concurrent` is the free-running block, `--- concurrent measured` the free-running block a bench times and `--- concurrent scripted` the block with an `order:` line, got `--- concurrent {other}`"
                                ),
                            )
                            .fix("write `--- concurrent`, `--- concurrent measured` or `--- concurrent scripted`"));
                        }
                    };
                    if loops.open.is_some() {
                        return Err(CaseError::new(
                            CaseErrorCode::LoopStructure,
                            "a concurrent block inside a loop is not supported",
                        )
                        .fix(
                            "close the loop with `--- endloop` before the `--- concurrent` block",
                        ));
                    }
                    if cursor.pending.is_some() {
                        return Err(missing_previous_expect());
                    }
                    let parsed = if measured {
                        concurrent::parse_measured_block(&section.body)
                    } else {
                        concurrent::parse_block(&section.body, scripted)
                    };
                    let (lines, order) = parsed.map_err(|e| {
                        CaseError::from(e)
                            .code(CaseErrorCode::BodyShape)
                            .line_or(line)
                    })?;
                    substitutable_lines.extend(section.body.iter().map(|(i, _)| *i));
                    let sessions = concurrent::build_sessions(lines, &mut needs_indices)?;
                    ordinal += 1;
                    cursor.pending = Some(Pending::Concurrent(ConcurrentStep {
                        ordinal,
                        sessions,
                        order,
                        measured,
                    }));
                }
                "params" => {
                    if !rest.is_empty() && !rest.starts_with("generate:") {
                        return Err(CaseError::new(
                            CaseErrorCode::UnknownSection,
                            format!("unknown section `--- {}`", section.name),
                        )
                        .fix("write `--- params` bare, or `--- params generate: <seed>`"));
                    }
                    let step = match cursor.pending.as_mut() {
                        Some(Pending::Decl(step)) => step,
                        Some(
                            Pending::List { .. }
                            | Pending::Control { .. }
                            | Pending::BranchRead { .. },
                        ) => {
                            return Err(CaseError::new(
                                CaseErrorCode::ParamsPlacement,
                                "a branch statement takes no params",
                            )
                            .fix("drop the `--- params` section; a branch statement carries its arguments on its own line"));
                        }
                        Some(Pending::Settings { .. } | Pending::Show { .. }) => {
                            return Err(CaseError::new(
                                CaseErrorCode::ParamsPlacement,
                                "a settings statement takes no params",
                            )
                            .fix("drop the `--- params` section; `set`, `reset` and `show` carry their values inline"));
                        }
                        Some(Pending::Concurrent(_)) => {
                            return Err(CaseError::new(
                                CaseErrorCode::ParamsPlacement,
                                "a concurrent block takes no params; its sessions are literal statements",
                            )
                            .fix("drop the `--- params` section; write each session's values in its statement"));
                        }
                        Some(Pending::Load { .. }) => {
                            return Err(CaseError::new(
                                CaseErrorCode::ParamsPlacement,
                                "a generated load takes no params",
                            )
                            .fix("drop the `--- params` section; a generated load takes its values from the recipe"));
                        }
                        None => {
                            return Err(CaseError::new(
                                CaseErrorCode::ParamsPlacement,
                                "`--- params` must directly follow a query or mutate section",
                            )
                            .fix("move `--- params` directly under the query or mutate section it feeds"));
                        }
                    };
                    if step.params_raw.is_some() {
                        return Err(CaseError::new(
                            CaseErrorCode::ParamsPlacement,
                            "a second `--- params` for one step is refused",
                        )
                        .fix("fold the values into the step's one `--- params` body"));
                    }
                    if pins.contains_key(&step.ordinal) {
                        return Err(CaseError::new(
                            CaseErrorCode::ParamsPlacement,
                            "`--- params` comes before the step's `--- pin`",
                        )
                        .fix("move `--- params` directly under the query, above its `--- pin`"));
                    }
                    if rest.is_empty() {
                        let body: String = section
                            .body
                            .iter()
                            .map(|(_, l)| *l)
                            .collect::<Vec<_>>()
                            .join("\n");
                        validate_subst_tokens(&body, loops.var(), &bound_names)?;
                        substitutable_lines.extend(section.body.iter().map(|(i, _)| *i));
                        step.params_raw = Some(ParamsInput::Literal(body));
                    } else {
                        step.params_raw = Some(ParamsInput::Generated(GeneratedParams::parse(
                            rest,
                            &yaml_body(&section.body),
                        )?));
                    }
                }
                "pin" => {
                    if !rest.is_empty() {
                        return Err(CaseError::new(
                            CaseErrorCode::UnknownSection,
                            format!("unknown section `--- {}`", section.name),
                        )
                        .fix("write `--- pin` bare"));
                    }
                    let pinned = match cursor.pending.as_ref() {
                        Some(Pending::Decl(step)) if !step.is_mutation => step.ordinal,
                        _ => {
                            return Err(CaseError::new(
                                CaseErrorCode::SectionOrder,
                                "`--- pin` must directly follow a query declaration or its `--- params`",
                            )
                            .fix("move `--- pin` directly under the query it pins; a plan records the cost decisions of a query and of no other step"));
                        }
                    };
                    if pins.contains_key(&pinned) {
                        return Err(CaseError::new(
                            CaseErrorCode::SectionOrder,
                            "a second `--- pin` for one step is refused",
                        )
                        .fix("fold the lines into the step's one `--- pin` body"));
                    }
                    let lines = parse_pin_body(&section.body, loops.var())
                        .map_err(|message| CaseError::new(CaseErrorCode::BodyShape, message))?;
                    let expand_pinned = lines.iter().any(|pin| pin.pass == "expand_mode");
                    let path_forced = header
                        .as_ref()
                        .is_some_and(|h| h.traversal.is_some_and(|mode| mode != "auto"));
                    if expand_pinned && path_forced {
                        return Err(CaseError::new(
                            CaseErrorCode::SectionOrder,
                            "an `expand_mode` pin under a `# traversal:` header that forces a path is refused: the decision would hold two pins",
                        )
                        .fix("drop the `expand_mode` line, or write `# traversal: auto`"));
                    }
                    needs_indices |= expand_pinned;
                    substitutable_lines.extend(
                        section
                            .body
                            .iter()
                            .filter(|(_, line)| line.contains("${"))
                            .map(|(index, _)| *index),
                    );
                    pins.insert(pinned, lines);
                }
                "expect" => {
                    if let Some(Pending::Concurrent(mut step)) = cursor
                        .pending
                        .take_if(|p| matches!(p, Pending::Concurrent(_)))
                    {
                        let line = section.header_line + 1;
                        if !rest.trim().is_empty() {
                            return Err(mode_for_step(
                                "after a concurrent block, `--- expect` is bare and its body names each session: `<label>: ok` or `<label>: error: <needle>`",
                            )
                            .fix("write `--- expect` with no mode word, then one `<label>: ok` or `<label>: error: <needle>` line per session"));
                        }
                        refuse_comment_lines(&section.body, "expect")?;
                        let mut groups: Vec<&str> = Vec::new();
                        for op in &step.sessions {
                            if !groups.contains(&op.group.as_str()) {
                                groups.push(op.group.as_str());
                            }
                        }
                        let expects = concurrent::parse_expect_body(&section.body, &groups)
                            .map_err(|e| {
                                CaseError::from(e)
                                    .code(CaseErrorCode::BodyShape)
                                    .line_or(line)
                            })?;
                        let expects: Vec<(String, SessionExpect)> = groups
                            .iter()
                            .map(|g| (*g).to_string())
                            .zip(expects)
                            .collect();
                        for op in step.sessions.iter_mut() {
                            if let Some((_, expect)) = expects.iter().find(|(g, _)| *g == op.group)
                            {
                                op.expect = expect.clone();
                            }
                        }
                        push_step(&mut items, &mut loops, Step::Concurrent(step));
                        return Ok(());
                    }
                    if rest.trim() == "requests" {
                        if cursor.pending.is_some() {
                            return Err(missing_previous_expect());
                        }
                        if ordinal == 0 || loops.open.is_some() || loop_closed_at == Some(ordinal) {
                            return Err(CaseError::new(
                                CaseErrorCode::ExpectWithoutStep,
                                "`--- expect requests` bounds the step before it, after that step's own expect, outside any loop",
                            )
                            .fix("write it under the `--- expect` of a step outside a loop"));
                        }
                        if matches!(items.last(), Some(Item::Step(Step::Concurrent(block))) if block.ordinal == ordinal)
                        {
                            return Err(CaseError::new(
                                CaseErrorCode::ExpectModeForStep,
                                "a concurrent block takes no `--- expect requests`; its sessions' requests are in the block's detail",
                            )
                            .fix("bound a single step; a block's requests are read from its measured detail"));
                        }
                        if requests.contains_key(&ordinal) {
                            return Err(CaseError::new(
                                CaseErrorCode::SectionOrder,
                                "one `--- expect requests` per step",
                            ));
                        }
                        let expect = parse_requests_body(&section.body)
                            .map_err(|e| e.line_or(section.header_line + 1))?;
                        requests.insert(ordinal, expect);
                        return Ok(());
                    }
                    if rest.trim() == "shape" {
                        let Some(mut step) = cursor.awaiting_shape.take() else {
                            return Err(CaseError::new(
                                CaseErrorCode::ExpectWithoutStep,
                                "`--- expect shape` must directly follow a query step's unordered or ordered expect",
                            )
                            .fix("move `--- expect shape` directly under the rows expect it describes"));
                        };
                        let lines = parse_shape_body(&section.body)?;
                        if matches!(step, Step::Show(_)) {
                            refuse_unequal_show_shape(&lines, section.header_line + 1)?;
                            push_step(&mut items, &mut loops, step);
                            return Ok(());
                        }
                        if let Step::BranchRead(read) = &step {
                            return Err(mode_for_step(format!(
                                "`{}` answers its own columns; drop the `--- expect shape` section",
                                read.read.statement_name()
                            )));
                        }
                        let Some(QueryExpect::Rows { shape, .. }) = step.read_expect_mut() else {
                            return Err((format!(
                            "line {}: internal: the step awaiting a shape section carries no rows expect",
                            section.header_line + 1
                        )).into());
                        };
                        *shape = ShapeExpect {
                            lines,
                            span: BodySpan {
                                start_line: section.header_line + 1,
                                len: section.body.len(),
                            },
                        };
                        cursor.awaiting_plan = Some(step);
                        return Ok(());
                    }
                    if rest.trim() == "plan" {
                        let Some(mut step) = cursor.awaiting_plan.take() else {
                            if !cursor.awaiting_load_plan {
                                return Err(CaseError::new(
                                    CaseErrorCode::ExpectWithoutStep,
                                    "`--- expect plan` must directly follow a query step's `--- expect shape`, or the `--- expect` of a `load csv`, `branch merge` or mutate step that succeeds",
                                )
                                .fix("move `--- expect plan` directly under the expect it extends"));
                            }
                            cursor.awaiting_load_plan = false;
                            let lines = parse_load_plan_body(&section.body)?;
                            let last = match loops.open.as_mut() {
                                Some((_, _, steps)) => steps.last_mut(),
                                None => match items.last_mut() {
                                    Some(Item::Step(step)) => Some(step),
                                    _ => None,
                                },
                            };
                            let slot = match last {
                                Some(Step::Control(ControlStep {
                                    write:
                                        ControlWrite::Load { plan, .. }
                                        | ControlWrite::Merge { plan, .. },
                                    ..
                                })) => plan,
                                Some(Step::Mutate(MutateStep { plan, .. })) => plan,
                                _ => {
                                    return Err((format!(
                                    "line {}: internal: the step awaiting a write plan is not a `load csv`, `branch merge` or mutate step",
                                    section.header_line + 1
                                )).into());
                                }
                            };
                            *slot = Some(LoadPlanExpect { lines });
                            return Ok(());
                        };
                        let lines = parse_plan_body(&section.body)?;
                        let Step::Query(query) = &mut step else {
                            return Err(mode_for_step(
                                "`--- expect plan` is supported only on query steps",
                            ));
                        };
                        query.plan = Some(PlanExpect { lines });
                        cursor.awaiting_reference = Some(step);
                        return Ok(());
                    }
                    let mode = parse_expect_header(rest)?;
                    let loop_var = loops.var();
                    let completed = match cursor.pending.take() {
                        Some(Pending::Load {
                            ordinal,
                            branch,
                            mode: load_mode,
                            generated,
                        }) => Step::Load(LoadStep {
                            ordinal,
                            branch,
                            mode: load_mode,
                            generated,
                            expect: complete_write_expect("load", &mode, section)?,
                        }),
                        Some(Pending::Decl(step)) => {
                            if matches!(mode, ExpectHeader::Error(_))
                                && pins.contains_key(&step.ordinal)
                            {
                                return Err(mode_for_step(
                                    "a step with a `--- pin` section takes `unordered` or `ordered`: a run that fails leaves no plan to hold its pins to",
                                ));
                            }
                            complete_decl_step(step, &mode, section, loop_var)?
                        }
                        Some(Pending::List { ordinal }) => {
                            Step::List(complete_list_step(ordinal, &mode, section, loop_var)?)
                        }
                        Some(Pending::Control {
                            ordinal,
                            prefix,
                            write,
                        }) => Step::Control(complete_control_step(
                            ordinal, prefix, write, &mode, section,
                        )?),
                        Some(Pending::Settings {
                            ordinal,
                            statements,
                        }) => Step::Settings(complete_settings_step(
                            ordinal, statements, &mode, section,
                        )?),
                        Some(Pending::Show {
                            ordinal,
                            id,
                            prefix,
                        }) => Step::Show(complete_show_step(
                            ordinal, id, prefix, &mode, section, loop_var,
                        )?),
                        Some(Pending::Concurrent(_)) => {
                            unreachable!("a cursor.pending concurrent block is completed above")
                        }
                        Some(Pending::BranchRead {
                            ordinal,
                            prefix,
                            read,
                            source,
                        }) => Step::BranchRead(complete_branch_read_step(
                            ordinal,
                            prefix,
                            read,
                            source,
                            &mode,
                            section,
                            loop_var,
                            &bound_names,
                        )?),
                        None => {
                            return Err(CaseError::new(
                                CaseErrorCode::ExpectWithoutStep,
                                "`--- expect` has no query or mutate step to bind to",
                            )
                            .fix("write the `--- query` or `--- mutate` section this expect completes above it"));
                        }
                    };
                    cursor.awaiting_load_plan = match &completed {
                        Step::Control(ControlStep {
                            write:
                                ControlWrite::Load {
                                    expect: WriteExpect::Ok,
                                    ..
                                },
                            ..
                        }) => true,
                        Step::Control(ControlStep {
                            write: ControlWrite::Merge { expect, .. },
                            ..
                        }) => !matches!(expect, MergeExpect::Write(WriteExpect::Error { .. })),
                        Step::Mutate(MutateStep {
                            expect: MutateExpect::Ok | MutateExpect::Affected { .. },
                            ..
                        }) => true,
                        _ => false,
                    };
                    if matches!(completed.read_expect(), Some(QueryExpect::Rows { .. })) {
                        substitutable_lines.extend(section.body.iter().map(|(i, _)| *i));
                        cursor.awaiting_shape = Some(completed);
                    } else if matches!(completed, Step::Query(_)) {
                        cursor.awaiting_reference = Some(completed);
                    } else {
                        push_step(&mut items, &mut loops, completed);
                    }
                }
                "reference" => {
                    let reason = parse_reference_skipped(rest)?;
                    refuse_nonempty_body(&section.body, "a `--- reference skipped:` section")?;
                    let Some(mut step) = cursor
                        .awaiting_plan
                        .take()
                        .or_else(|| cursor.awaiting_reference.take())
                    else {
                        return Err(reference_skipped_misplaced(
                            cursor.pending.as_ref(),
                            &items,
                            loops.open.as_ref(),
                        ));
                    };
                    let Step::Query(query) = &mut step else {
                        return Err(CaseError::new(
                            CaseErrorCode::ReferenceSkip,
                            "`--- reference skipped:` follows a query declaration step only; the reference interpreter compares no other step",
                        )
                        .fix("drop the `--- reference skipped:` section"));
                    };
                    query.reference_skipped = Some(reason);
                    push_step(&mut items, &mut loops, step);
                }
                "bind" => {
                    if cursor.pending.is_some() {
                        return Err(missing_previous_expect());
                    }
                    refuse_nonempty_body(&section.body, "`--- bind`")?;
                    if loops.open.is_some() {
                        return Err(CaseError::new(
                            CaseErrorCode::LoopStructure,
                            "`--- bind` inside a loop is refused; a binding is one id for the case",
                        )
                        .fix("write the bound step and its `--- bind commit $name` before `--- loop`, or after `--- endloop`"));
                    }
                    let name = parse_bind_header(rest).map_err(|e| {
                        coded(CaseErrorCode::BindShape)(e)
                            .fix("write `--- bind commit $name` with a `$[a-z][a-z0-9_]*` name")
                    })?;
                    if bound_names.contains(&name) {
                        return Err(CaseError::new(
                            CaseErrorCode::BindShape,
                            format!(
                                "`--- bind commit ${name}` is declared twice; one binding per name"
                            ),
                        )
                        .fix("bind this write under a new name, or drop the second `--- bind`"));
                    }
                    let Some(Item::Step(step)) = items.last_mut() else {
                        return Err(CaseError::new(
                            CaseErrorCode::BindShape,
                            "`--- bind commit` has no write step to follow",
                        )
                        .fix("write `--- bind commit $name` directly under the `--- expect` of the write it names"));
                    };
                    bind_commit(step, &name).map_err(|e| {
                        coded(CaseErrorCode::BindShape)(e).fix(
                            "move `--- bind commit $name` under the `--- expect` of a mutation, `branch merge` or `commit publish` expected to succeed",
                        )
                    })?;
                    bound_names.insert(name);
                }
                "restart" => {
                    if !rest.is_empty() {
                        return Err(CaseError::new(
                            CaseErrorCode::BodyShape,
                            "`--- restart` takes no arguments",
                        )
                        .fix("write `--- restart` bare"));
                    }
                    if cursor.pending.is_some() {
                        return Err(missing_previous_expect());
                    }
                    refuse_nonempty_body(&section.body, "`--- restart`")?;
                    ordinal += 1;
                    push_step(&mut items, &mut loops, Step::Restart { ordinal });
                }
                "apply" => {
                    if rest != "schema" {
                        return Err(CaseError::new(
                            CaseErrorCode::BodyShape,
                            format!(
                                "`--- apply {rest}` is refused; the step is `--- apply schema`"
                            ),
                        )
                        .fix(
                            "write `--- apply schema` with the whole desired schema as its body",
                        ));
                    }
                    if cursor.pending.is_some() {
                        return Err(missing_previous_expect());
                    }
                    let source = section
                        .body
                        .iter()
                        .map(|(_, line)| *line)
                        .collect::<Vec<_>>()
                        .join("\n");
                    if source.trim().is_empty() {
                        return Err(CaseError::new(
                            CaseErrorCode::BodyShape,
                            "`--- apply schema` has no schema",
                        )
                        .fix("write the whole desired `.pg` schema under `--- apply schema`"));
                    }
                    parse_case_schema(&source, section.header_line + 2)?;
                    ordinal += 1;
                    push_step(
                        &mut items,
                        &mut loops,
                        Step::ApplySchema(ApplySchemaStep { ordinal, source }),
                    );
                }
                "optimize" => {
                    if !rest.is_empty() {
                        return Err(CaseError::new(
                            CaseErrorCode::BodyShape,
                            "`--- optimize` takes no arguments",
                        )
                        .fix("write `--- optimize` bare"));
                    }
                    if cursor.pending.is_some() {
                        return Err(missing_previous_expect());
                    }
                    refuse_nonempty_body(&section.body, "`--- optimize`")?;
                    ordinal += 1;
                    push_step(&mut items, &mut loops, Step::Optimize { ordinal });
                }
                "loop" | "foreach" => {
                    if cursor.pending.is_some() {
                        return Err(missing_previous_expect());
                    }
                    if loops.open.is_some() {
                        return Err(CaseError::new(
                            CaseErrorCode::LoopStructure,
                            "loops may not nest",
                        )
                        .fix("close the open loop with `--- endloop` before this header"));
                    }
                    refuse_nonempty_body(&section.body, "a loop header")?;
                    let (var, values) = if kind == "loop" {
                        parse_loop_header(rest).map_err(|e| {
                            coded(CaseErrorCode::LoopHeader)(e)
                                .fix("write `--- loop $var <start> <end>`")
                        })?
                    } else {
                        parse_foreach_header(rest).map_err(|e| {
                            coded(CaseErrorCode::LoopHeader)(e)
                                .fix("write `--- foreach $var <v1> [<v2> ...]`")
                        })?
                    };
                    loops.open = Some((var, values, Vec::new()));
                    loops.header_line = section.header_line + 1;
                }
                "endloop" => {
                    if !rest.is_empty() {
                        return Err(CaseError::new(
                            CaseErrorCode::LoopStructure,
                            "`--- endloop` takes no arguments",
                        )
                        .fix("write `--- endloop` bare"));
                    }
                    if cursor.pending.is_some() {
                        return Err(missing_previous_expect());
                    }
                    refuse_nonempty_body(&section.body, "`--- endloop`")?;
                    let Some((var, values, steps)) = loops.close() else {
                        return Err(CaseError::new(
                            CaseErrorCode::LoopStructure,
                            "`--- endloop` without an open loop",
                        )
                        .fix("open the loop with `--- loop $var <start> <end>` above its steps, or drop this `--- endloop`"));
                    };
                    if steps.is_empty() && !loops.refused_inside {
                        return Err(CaseError::new(
                            CaseErrorCode::LoopStructure,
                            "a loop enclosing no steps is refused",
                        )
                        .fix("write at least one `--- query` or `--- mutate` step between the loop header and `--- endloop`"));
                    }
                    loops.refused_inside = false;
                    loop_closed_at = Some(ordinal);
                    items.push(Item::Loop { var, values, steps });
                }
                _ => {
                    return Err(CaseError::new(
                        CaseErrorCode::UnknownSection,
                        format!("unknown section `--- {}`", section.name),
                    )
                    .fix(suggestion(kind, "sections", &SECTION_KINDS)));
                }
            }
            Ok(())
        })();
        if let Err(error) = outcome {
            block_refused |= kind == "concurrent";
            bench_misplaced |= kind == "bench";
            errors.push(error.located(section.header_line + 1, &lines));
            substitutable_lines.extend(section.body.iter().map(|(i, _)| *i));
            cursor.abandon();
            loops.abandon(kind, rest, section.header_line + 1);
        }
    }
    let last_line = lines.len().max(1);
    if cursor.awaiting_seam_step {
        errors.push(
            CaseError::new(
                CaseErrorCode::SectionOrder,
                "seam has no following operation",
            )
            .fix("write the `--- query` or `--- mutate` step the seam arms under it")
            .located(last_line, &lines),
        );
    }
    if cursor.pending.is_some() {
        errors.push(
            CaseError::new(
                CaseErrorCode::MissingExpect,
                "the final step is missing its `--- expect`",
            )
            .fix("write `--- expect <mode>` after the last step")
            .located(last_line, &lines),
        );
    }
    if let Err(error) = settle_shape(&mut items, &mut loops, cursor.awaiting_shape.take()) {
        errors.push(error.located(last_line, &lines));
    }
    if let Some(step) = cursor
        .awaiting_plan
        .take()
        .or_else(|| cursor.awaiting_reference.take())
    {
        push_step(&mut items, &mut loops, step);
    }
    if loops.open.is_some() {
        errors.push(
            CaseError::new(
                CaseErrorCode::LoopStructure,
                "a loop is not closed with `--- endloop`",
            )
            .fix("write `--- endloop` after the loop's last step")
            .located(loops.header_line, &lines),
        );
    }
    let measured: Vec<usize> = items
        .iter()
        .filter_map(|item| match item {
            Item::Step(Step::Concurrent(block)) if block.measured => Some(block.ordinal),
            _ => None,
        })
        .collect();
    let block_line = |ordinal: &usize| source_lines.get(ordinal).copied().unwrap_or(last_line);
    if let Some(second) = measured.get(1) {
        errors.push(
            CaseError::new(
                CaseErrorCode::SectionOrder,
                "a case holds one `--- concurrent measured` block: one `--- bench` section describes one run",
            )
            .fix("keep `measured` on the block the bench times and write the other as `--- concurrent`")
            .located(block_line(second), &lines),
        );
    }
    match (bench_header, measured.first()) {
        (Some(section), None) if !block_refused => errors.push(
            CaseError::new(
                CaseErrorCode::SectionOrder,
                "`--- bench` describes the run of a `--- concurrent measured` block and the case holds none",
            )
            .fix("mark the block the bench times `--- concurrent measured`, or drop the `--- bench` section")
            .located(section.header_line + 1, &lines),
        ),
        (None, Some(block)) if !bench_misplaced => errors.push(
            CaseError::new(
                CaseErrorCode::SectionOrder,
                "`--- concurrent measured` needs a `--- bench` section, which says how long a measuring host runs it",
            )
            .fix("write `--- bench` with `duration_seconds:` directly under `--- runner`")
            .located(block_line(block), &lines),
        ),
        _ => {}
    }
    for (idx, line) in lines.iter().enumerate().skip(header_lines.len()) {
        if line.contains("${") && !substitutable_lines.contains(&idx) {
            errors.push(
                CaseError::new(
                    CaseErrorCode::SubstitutionPlacement,
                    "`${` may appear only inside a params or expect body",
                )
                .fix("move the `${...}` into the step's `--- params` or `--- expect` body")
                .located(idx + 1, &lines),
            );
        }
    }
    errors.sort_by_key(|error| error.line.unwrap_or(usize::MAX));
    let (Some(runner), Some(header)) = (runner, header) else {
        return Err(CaseErrors::new(errors));
    };
    if !errors.is_empty() {
        return Err(CaseErrors::new(errors));
    }
    let case = Case {
        input_text: text.into(),
        runner,
        seams,
        requests,
        pins,
        source_lines,
        fixture,
        traversal: header.traversal,
        csv_slice_bytes: header.csv_slice_bytes,
        overwrite_chunk_rows: header.overwrite_chunk_rows,
        writer_held: header.writer_held,
        layout_skips: header.layout_skips,
        catalog: header.catalog,
        items,
        needs_indices,
        csv_sections,
        external_blob_policy: None,
        bench,
        swept: None,
    };
    Ok(case)
}

impl Case {
    /// Write every `--- csv <name>` section into `dir`, point each `load csv`
    /// step whose source names a section at the written file's `file://` URI,
    /// and record the one embedded-only base over `dir` the runner installs
    /// on the case's handles. A source that names no section is an absolute
    /// URI and is left as written; a bare name without a section is refused.
    pub fn materialize_csv_fixtures(&mut self, dir: &std::path::Path) -> Result<(), String> {
        let steps = self.items.iter().flat_map(|item| match item {
            Item::Step(step) => std::slice::from_ref(step).iter(),
            Item::Loop { steps, .. } => steps.iter(),
        });
        for step in steps {
            if let Step::Control(ControlStep {
                write: ControlWrite::Load { stmt, .. },
                ..
            }) = step
                && !stmt.source.contains("://")
                && !self.csv_sections.contains_key(&stmt.source)
            {
                return Err(format!(
                    "step {}: `load csv \"{}\"` names no `--- csv {}` section and is not a URI",
                    step.ordinal(),
                    stmt.source,
                    stmt.source
                ));
            }
        }
        if self.csv_sections.is_empty() {
            return Ok(());
        }
        let dir = dir
            .canonicalize()
            .map_err(|error| format!("csv fixture directory: {error}"))?;
        for (name, text) in &self.csv_sections {
            std::fs::write(dir.join(name), text)
                .map_err(|error| format!("csv fixture `{name}`: {error}"))?;
        }
        let dir_text = dir
            .to_str()
            .ok_or_else(|| "csv fixture directory is not UTF-8".to_string())?
            .trim_end_matches('/')
            .to_string();
        let base_url = format!("file://{dir_text}/");
        let steps = self.items.iter_mut().flat_map(|item| match item {
            Item::Step(step) => std::slice::from_mut(step).iter_mut(),
            Item::Loop { steps, .. } => steps.iter_mut(),
        });
        for step in steps {
            let Step::Control(ControlStep {
                write: ControlWrite::Load { stmt, .. },
                ..
            }) = step
            else {
                continue;
            };
            if stmt.source.contains("://") {
                continue;
            }
            stmt.source = format!("{base_url}{}", stmt.source);
        }
        let base = omnigraph::ExternalBlobBase::new(
            &base_url,
            omnigraph::ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .map_err(|error| format!("csv fixture base: {error}"))?;
        self.external_blob_policy = Some(
            omnigraph::ExternalBlobPolicy::allow(vec![base])
                .map_err(|error| format!("csv fixture policy: {error}"))?,
        );
        Ok(())
    }

    /// Every `load csv` source spelled as a URI, in step order; a `--- csv`
    /// section's name once [`Case::materialize_csv_fixtures`] rewrote it.
    pub fn load_sources(&self) -> Vec<&str> {
        self.items
            .iter()
            .flat_map(|item| match item {
                Item::Step(step) => std::slice::from_ref(step).iter(),
                Item::Loop { steps, .. } => steps.iter(),
            })
            .filter_map(|step| match step {
                Step::Control(ControlStep {
                    write: ControlWrite::Load { stmt, .. },
                    ..
                }) if stmt.source.contains("://") => Some(stmt.source.as_str()),
                _ => None,
            })
            .collect()
    }

    /// The external Blob policy a build of this case's own sources needs: the
    /// `--- csv` base [`Case::materialize_csv_fixtures`] recorded, plus one
    /// embedded-only base per directory a `load csv` step reads by URI, a
    /// `file://` directory in its canonical spelling (so one directory under
    /// two spellings is one base). A base inside another is dropped, since a
    /// policy refuses two that overlap. `None` when the case has neither a
    /// `--- csv` section nor a URI source. For a builder that trusts the case's sources, such as a
    /// benchmark fixture build, which installs it on the first handle and sets
    /// it as [`Case::external_blob_policy`] so a `--- restart` reopens with
    /// it; the GQT runner installs only the `--- csv` base, so a case still
    /// pins what a graph without a policy refuses.
    pub fn source_policy(&self) -> Result<Option<omnigraph::ExternalBlobPolicy>, String> {
        let mut bases = self
            .external_blob_policy
            .as_ref()
            .map_or_else(Vec::new, |policy| policy.bases().to_vec());
        for source in self.load_sources() {
            let directory = source_directory(source)?;
            let base = omnigraph::ExternalBlobBase::new(
                &directory,
                omnigraph::ExternalBlobExecutionScope::EmbeddedOnly,
            )
            .map_err(|error| format!("`load csv \"{source}\"`: {error}"))?;
            bases.push(base);
        }
        if bases.is_empty() {
            return Ok(None);
        }
        bases.sort_by(|left, right| left.uri().cmp(right.uri()));
        bases.dedup_by(|later, kept| later.uri().starts_with(kept.uri()));
        omnigraph::ExternalBlobPolicy::allow(bases)
            .map(Some)
            .map_err(|error| format!("source policy: {error}"))
    }
}

/// The directory a `load csv` URI source reads from, as a base URI ending in
/// `/`: cut after the last `/` past the authority (a query holding `/` cuts
/// there); a `file://` directory canonical, so two spellings are one base and a missing one is refused.
fn source_directory(source: &str) -> Result<String, String> {
    let authority_end = source
        .find("://")
        .map(|at| at + "://".len())
        .ok_or_else(|| format!("`load csv \"{source}\"`: not a URI"))?;
    let path_cut = source[authority_end..]
        .rfind('/')
        .map(|at| authority_end + at + 1)
        .ok_or_else(|| format!("`load csv \"{source}\"`: the URI has no path"))?;
    let directory = &source[..path_cut];
    if !directory.starts_with("file://") {
        return Ok(directory.to_string());
    }
    let local = omnigraph::storage::LocalRoot::parse(directory)
        .map_err(|error| format!("`load csv \"{source}\"`: {error}"))?;
    Ok(format!("{}/", local.to_file_uri().trim_end_matches('/')))
}

fn normalize_number(n: &serde_json::Number) -> String {
    if let Some(i) = n.as_i64() {
        return i.to_string();
    }
    if let Some(u) = n.as_u64() {
        return u.to_string();
    }
    let f = n
        .as_f64()
        .expect("invariant: serde_json numbers are i64, u64, or f64");
    let mut s = format!("{f:.12}");
    if s.contains('.') {
        while s.ends_with('0') {
            s.pop();
        }
        if s.ends_with('.') {
            s.pop();
        }
    }
    if s == "-0" { "0".to_string() } else { s }
}

/// One row as a string that two rows share exactly when they hold the same
/// values: object keys sorted, an integer as its digits and a float as its
/// bit pattern, so `-0.0` is not `0.0`, no digit is rounded away and a NaN
/// is its own bits. The reference comparison ([`judge_reference`]) keys rows
/// by it: the engine's rows and the reference interpreter's are both
/// computed, so they must agree bit for bit, where an expect body written
/// by hand is read through [`canonical_json`].
pub fn exact_row(row: &Value) -> String {
    fn exact(value: &Value) -> Value {
        match value {
            Value::Number(number) => Value::String(match number.as_f64() {
                Some(float) if number.is_f64() => format!("float {:016x}", float.to_bits()),
                _ => format!("integer {number}"),
            }),
            Value::Array(items) => Value::Array(items.iter().map(exact).collect()),
            Value::Object(fields) => Value::Object(
                fields
                    .iter()
                    .map(|(name, value)| (name.clone(), exact(value)))
                    .collect(),
            ),
            other => other.clone(),
        }
    }
    canonical_json(&exact(row))
}

/// One canonical string per row: object keys sorted, every number rewritten to
/// a scale-12 decimal with trailing zeros trimmed (integer-shaped numbers
/// never route through f64), null cells explicit.
pub fn canonical_json(value: &Value) -> String {
    let mut out = String::new();
    write_canonical(value, &mut out);
    out
}

fn write_canonical(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => {
            let _ = write!(out, "{b}");
        }
        Value::Number(n) => out.push_str(&normalize_number(n)),
        Value::String(s) => {
            out.push_str(&Value::String(s.clone()).to_string());
        }
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut pairs: Vec<(&String, &Value)> = map.iter().collect();
            pairs.sort_by_key(|(k, _)| k.as_str());
            out.push('{');
            for (i, (k, v)) in pairs.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String((*k).clone()).to_string());
                out.push(':');
                write_canonical(v, out);
            }
            out.push('}');
        }
    }
}

fn parse_expect_rows(body: &str) -> Result<Vec<Value>, String> {
    let mut rows = Vec::new();
    for line in body.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let value: Value = serde_json::from_str(line)
            .map_err(|e| format!("expected row is not valid JSON: {e}: {line}"))?;
        if !value.is_object() {
            return Err(format!("expected row must be a JSON object: {line}"));
        }
        rows.push(value);
    }
    Ok(rows)
}

/// Compares normalized rows; returns the actual rows in the order bless would
/// write them alongside the mismatch message.
fn compare_rows(
    expected: &[Value],
    actual: &[Value],
    ordered: bool,
) -> Result<(), (String, Vec<String>)> {
    let mut expected: Vec<String> = expected.iter().map(canonical_json).collect();
    let mut actual: Vec<String> = actual.iter().map(canonical_json).collect();
    if !ordered {
        expected.sort();
        actual.sort();
    }
    if expected == actual {
        return Ok(());
    }
    let mut msg = if expected.len() == actual.len() {
        format!("row mismatch ({} rows)\nexpected:\n", expected.len())
    } else {
        format!(
            "row mismatch: expected {} rows, got {}\nexpected:\n",
            expected.len(),
            actual.len()
        )
    };
    for row in &expected {
        let _ = writeln!(msg, "  {row}");
    }
    msg.push_str("actual:\n");
    for row in &actual {
        let _ = writeln!(msg, "  {row}");
    }
    Err((msg, actual))
}

pub struct StepFail {
    label: String,
    message: String,
    bless_lines: Option<(BodySpan, Vec<String>)>,
}

fn step_label(ordinal: usize, kind: &str, binding: Option<(&str, &str)>) -> String {
    match binding {
        Some((var, value)) => format!("step {ordinal} ({kind}, ${var}={value})"),
        None => format!("step {ordinal} ({kind})"),
    }
}

fn substitute(text: &str, binding: Option<(&str, &str)>) -> String {
    match binding {
        Some((var, value)) => text.replace(&format!("${{{var}}}"), value),
        None => text.to_string(),
    }
}

/// A params body with the loop variable and every bound commit name
/// replaced by their values.
fn substitute_all(text: &str, binding: Option<(&str, &str)>, bindings: &Bindings) -> String {
    bindings
        .iter()
        .fold(substitute(text, binding), |text, (name, id)| {
            text.replace(&format!("${{{name}}}"), id)
        })
}

fn build_params(
    params_raw: Option<&ParamsInput>,
    ast_params: &[Param],
    binding: Option<(&str, &str)>,
    bindings: &Bindings,
) -> Result<omnigraph_compiler::ParamMap, String> {
    let json = match params_raw {
        Some(ParamsInput::Literal(raw)) => {
            let substituted = substitute_all(raw, binding, bindings);
            Some(
                serde_json::from_str::<Value>(&substituted)
                    .map_err(|e| format!("params are not valid JSON: {e}"))?,
            )
        }
        Some(ParamsInput::Generated(generated)) => Some(generated.generate()?),
        None => None,
    };
    json_params_to_param_map(json.as_ref(), ast_params, JsonParamMode::Standard)
        .map_err(|e| format!("params rejected: {e}"))
}

/// Expand executions observed while a pinned step ran, by path.
struct PathCounts {
    indexed: Arc<AtomicU64>,
    csr: Arc<AtomicU64>,
}

/// The path a step is pinned to: the session's harness-only traversal field,
/// which only the `# traversal:` header pin sets, `None` for `auto`.
fn pinned_mode(session: &Session) -> Option<&'static str> {
    match session.settings().traversal() {
        Traversal::Indexed => Some("indexed"),
        Traversal::Csr => Some("csr"),
        Traversal::Auto => None,
    }
}

/// Runs `fut` with expand-path probes attached when the case's `# traversal:`
/// header pins a path (`pinned_mode`), so the caller can check the pin took
/// effect; unprobed when it pins nothing.
async fn under_traversal<F: Future>(
    mode: Option<&'static str>,
    fut: F,
) -> (F::Output, Option<PathCounts>) {
    match mode {
        Some(_) => {
            let counts = PathCounts {
                indexed: Arc::new(AtomicU64::new(0)),
                csr: Arc::new(AtomicU64::new(0)),
            };
            let probes = QueryIoProbes {
                expand_indexed_runs: Arc::clone(&counts.indexed),
                expand_csr_runs: Arc::clone(&counts.csr),
                ..capture_query_io_probes().unwrap_or_default()
            };
            let out = with_query_io_probes(probes, fut).await;
            (out, Some(counts))
        }
        None => (fut.await, None),
    }
}

/// Rejects an expand on the wrong path, or no observed expand when one is required.
fn pin_violation(mode: &str, indexed: u64, csr: u64, require_expand: bool) -> Option<String> {
    let (other, ran, pinned) = match mode {
        "indexed" => ("csr", csr, indexed),
        "csr" => ("indexed", indexed, csr),
        _ => return None,
    };
    if ran > 0 {
        return Some(format!(
            "pinned `{mode}`, ran `{other}` on {ran} expand(s); the pinned mode was not honored"
        ));
    }
    if require_expand && pinned == 0 {
        return Some(format!(
            "pinned `{mode}`, but no expand ran on it; the pin was lost before the \
             executor or the traversal did not execute"
        ));
    }
    None
}

/// The pin check for one finished step: `None` when the step was unpinned
/// or ran only, and at least once when required, on its pinned path.
fn check_pin(
    mode: Option<&'static str>,
    counts: &Option<PathCounts>,
    require_expand: bool,
) -> Option<String> {
    let (mode, counts) = mode.zip(counts.as_ref())?;
    pin_violation(
        mode,
        counts.indexed.load(Ordering::Relaxed),
        counts.csr.load(Ordering::Relaxed),
        require_expand,
    )
}

/// Whether a read's `match` runs at least one Expand: an unbound traversal
/// outside a correlated block (a bound edge and a block take paths of their
/// own that the other-path check covers).
fn expects_expand(decl: &QueryDecl) -> bool {
    read_body(decl).is_some_and(|body| {
        body.pattern.elements.iter().any(|c| match c {
            Element::Traversal(t) => t.edge_binding.is_none(),
            _ => false,
        })
    })
}

/// Why the executed result disagrees with the schema the compiler inferred
/// for the step, if it does: the column count, then per position the executed
/// name, the Arrow type, and nulls in a column the compiler inferred non-null.
fn schema_drift(inferred: &Schema, result: &QueryResult) -> Option<String> {
    let executed = result.schema();
    if executed.fields().len() != inferred.fields().len() {
        return Some(format!(
            "result schema mismatch: the compiler inferred {} column(s), the executor returned {}",
            inferred.fields().len(),
            executed.fields().len()
        ));
    }
    for (i, (want, got)) in inferred.fields().iter().zip(executed.fields()).enumerate() {
        let name = want.name().clone();
        if got.name() != &name {
            return Some(format!(
                "result schema mismatch at column {i}: expected name `{name}`, the executor returned `{}`",
                got.name()
            ));
        }
        if got.data_type() != want.data_type() {
            let hint = "; the compiler and the executor disagree: an engine defect to file, not a case error";
            return Some(format!(
                "result schema mismatch at column {i} `{name}`: the compiler inferred {:?}, the executor returned {:?}{hint}",
                want.data_type(),
                got.data_type()
            ));
        }
        if !want.is_nullable() {
            let nulls = shape::null_cells(result, i);
            if nulls > 0 {
                return Some(format!(
                    "result schema mismatch at column {i} `{name}`: the compiler inferred it non-nullable, the executor returned {nulls} null(s)"
                ));
            }
        }
    }
    None
}

fn check_bound_plan_round_trip(bound: &BoundPlan) -> Result<(), String> {
    let encoded = serde_json::to_vec(bound)
        .map_err(|error| format!("bound plan serialization failed: {error}"))?;
    let restored: BoundPlan = serde_json::from_slice(&encoded)
        .map_err(|error| format!("bound plan deserialization failed: {error}"))?;
    check_restored_plan(bound, &restored)
}

fn check_restored_plan(bound: &BoundPlan, restored: &BoundPlan) -> Result<(), String> {
    omnigraph_planner::validate_aggregate_specs(&bound.plan).map_err(|error| error.to_string())?;
    omnigraph_planner::validate_aggregate_specs(&restored.plan)
        .map_err(|error| error.to_string())?;
    plan::validate_typed_plan(&bound.plan.to_json())?;
    plan::validate_typed_plan(&restored.plan.to_json())?;
    if bound.plan.to_json() != restored.plan.to_json() {
        return Err("bound plan round trip changed its physical explain document".to_string());
    }
    for (id, node) in bound.plan.live() {
        let original_schema = bound
            .plan
            .properties(id)
            .map(|properties| &properties.schema);
        let restored_schema = restored
            .plan
            .properties(id)
            .map(|properties| &properties.schema);
        if original_schema != restored_schema {
            return Err(format!("bound plan round trip changed node {id}'s schema"));
        }
        let equal = match (node, restored.plan.node(id)) {
            (
                PhysicalNode::Projection {
                    return_exprs,
                    node_objects,
                    ..
                },
                Some(PhysicalNode::Projection {
                    return_exprs: back,
                    node_objects: back_objects,
                    ..
                }),
            )
            | (
                PhysicalNode::Aggregate {
                    return_exprs,
                    node_objects,
                    ..
                },
                Some(PhysicalNode::Aggregate {
                    return_exprs: back,
                    node_objects: back_objects,
                    ..
                }),
            ) => return_exprs == back && node_objects == back_objects,
            (
                PhysicalNode::MetadataCount { return_exprs, .. },
                Some(PhysicalNode::MetadataCount {
                    return_exprs: back, ..
                }),
            ) => return_exprs == back,
            (
                PhysicalNode::AntiJoin {
                    predicate,
                    aggregate,
                    strategy,
                    ..
                },
                Some(PhysicalNode::AntiJoin {
                    predicate: back,
                    aggregate: back_spec,
                    strategy: back_strategy,
                    ..
                }),
            ) => predicate == back && aggregate == back_spec && strategy == back_strategy,
            (
                PhysicalNode::Projection { .. }
                | PhysicalNode::Aggregate { .. }
                | PhysicalNode::AntiJoin { .. }
                | PhysicalNode::MetadataCount { .. },
                _,
            ) => false,
            _ => true,
        };
        if !equal {
            return Err(format!(
                "bound plan round trip changed node {id}'s typed declarations"
            ));
        }
    }
    Ok(())
}

fn declared_result_schema(bound: &BoundPlan) -> Result<&Schema, String> {
    bound
        .plan
        .properties(bound.plan.root())
        .map(|properties| properties.schema.as_ref())
        .ok_or_else(|| "result schema mismatch: the plan root has no declared schema".to_string())
}

fn check_inferred_results(
    decl: &QueryDecl,
    inferred: &Schema,
    bound: &BoundPlan,
) -> Result<(), String> {
    let declared = declared_result_schema(bound)?;
    let _ = decl;
    if declared.fields().len() != inferred.fields().len() {
        return Err(
            "result schema mismatch: planned and inferred column counts differ".to_string(),
        );
    }
    for (i, (planned, inferred)) in declared.fields().iter().zip(inferred.fields()).enumerate() {
        let name = inferred.name().clone();
        if planned.name() != &name
            || planned.data_type() != inferred.data_type()
            || planned.is_nullable() != inferred.is_nullable()
        {
            return Err(format!(
                "result schema mismatch at column {i} `{name}`: the plan declares {planned:?}, the compiler inferred {inferred:?}"
            ));
        }
    }
    Ok(())
}

fn check_planned_results(bound: &BoundPlan, result: &QueryResult) -> Result<(), String> {
    let declared = declared_result_schema(bound)?;
    let executed = result.schema();
    if declared.fields().len() != executed.fields().len() {
        return Err(
            "result schema mismatch: planned and executed column counts differ".to_string(),
        );
    }
    for (i, (want, got)) in declared.fields().iter().zip(executed.fields()).enumerate() {
        if want.name() != got.name() || want.data_type() != got.data_type() {
            return Err(format!(
                "result schema mismatch at column {i} `{}`: the plan declares {want:?}, the executor returned {got:?}",
                want.name()
            ));
        }
        if !want.is_nullable() {
            let nulls = shape::null_cells(result, i);
            if nulls > 0 {
                return Err(format!(
                    "result schema mismatch at column {i} `{}`: the plan declares it non-nullable, the executor returned {nulls} null(s)",
                    want.name()
                ));
            }
        }
    }
    Ok(())
}

/// The executed plan, its explain document and the same run's validated report.
struct Inspection {
    plan: BoundPlan,
    explain: Value,
    /// The run's profile rows, printed beside the explain document.
    profile: Result<Vec<Value>, String>,
    report: Result<report::Report, String>,
}

async fn run_query_step(
    host: &impl ExecutionHost,
    observer: &impl Observer,
    session: &Session,
    mode: Option<&'static str>,
    step: &QueryStep,
    pins: &[DecisionPin],
    binding: Option<(&str, &str)>,
    bindings: &Bindings,
) -> Result<(), StepFail> {
    let label = step_label(step.ordinal, "query", binding);
    let fail = |message: String| StepFail {
        label: label.clone(),
        message,
        bless_lines: None,
    };
    let target = read_target(step, bindings).map_err(&fail)?;
    let pins = resolved_pins(pins, |choice| substitute(choice, binding)).map_err(&fail)?;
    let pinned;
    let session = if pins.is_empty() {
        session
    } else {
        pinned = session.with_pins(pins.clone());
        &pinned
    };
    let inspected = match session.effective(&step.source) {
        Ok(_) => true,
        Err(error) if step.plan.is_some() || !pins.is_empty() => {
            return Err(fail(format!("query settings failed: {error}")));
        }
        Err(_) => false,
    };
    let params = match build_params(
        step.params_raw.as_ref(),
        &step.decl.params,
        binding,
        bindings,
    ) {
        Ok(params) => params,
        Err(e) => {
            return match &step.expect {
                QueryExpect::Error { needle } if e.contains(needle) => {
                    observer.record("parameter_error", || serde_json::json!({"message": e}));
                    if host.compares_reference() && step.reference_skipped.is_some() {
                        return Err(fail(stale_reference_skip(
                            "the runner refused its parameters before the query ran",
                        )));
                    }
                    Ok(())
                }
                QueryExpect::Error { needle } => {
                    Err(fail(format!("error does not contain \"{needle}\": {e}")))
                }
                QueryExpect::Rows { .. } | QueryExpect::Succeeds => Err(fail(e)),
            };
        }
    };
    let (outcome, counts, inspection) = if inspected {
        let door = session.query_inspected(target.clone(), &step.source, &step.name, &params);
        let (outcome, counts) =
            under_traversal(mode, operation(observer, step.ordinal, door)).await;
        let outcome = outcome.map_err(&fail)?;
        match outcome {
            Ok(run) => {
                let explain = run.explain.to_value();
                let profile = run
                    .profile()
                    .map_err(|error| format!("profile failed: {error}"));
                let rows = profile
                    .as_ref()
                    .map_err(String::clone)
                    .and_then(report::profile_rows);
                let report = report::read_report(&run.report).and_then(|mut report| {
                    report.validate_ann(&explain, profile.as_ref().map_err(String::clone)?)?;
                    plan::validate_decisions(
                        &explain,
                        &report,
                        &run.plan.plan.assumptions().settings,
                    )?;
                    plan::validate_estimates(&explain)?;
                    report.decisions = report::decision_rows(rows.as_ref().map_err(String::clone)?);
                    Ok(report)
                });
                let inspection = Inspection {
                    plan: run.plan,
                    explain,
                    profile: rows,
                    report,
                };
                observer.document(step.ordinal, || {
                    let mut document = serde_json::json!({
                        "step": step.ordinal,
                        "query": step.name,
                        "explain": &inspection.explain,
                        "profile": match &inspection.profile {
                            Ok(rows) => Value::Array(rows.clone()),
                            Err(error) => serde_json::json!({"error": error}),
                        },
                    });
                    if !pins.is_empty() {
                        document["pins"] = pins
                            .iter()
                            .map(|pin| {
                                serde_json::json!({
                                    "pass": pin.pass,
                                    "bindings": pin.bindings,
                                    "choice": pin.choice,
                                })
                            })
                            .collect();
                    }
                    document
                });
                (Ok(run.result), counts, Some(inspection))
            }
            Err(error) => (Err(error), counts, None),
        }
    } else {
        let query = session.query(target.clone(), &step.source, &step.name, &params);
        let (outcome, counts) =
            under_traversal(mode, operation(observer, step.ordinal, query)).await;
        let outcome = outcome.map_err(&fail)?;
        (outcome, counts, None)
    };
    observer.observe_query(
        &outcome,
        matches!(step.expect, QueryExpect::Rows { ordered: true, .. }),
    );
    // The step's own requests end with the engine's answer; reading the
    // target's catalog for the checks below is the runner's.
    observer.measure_step_end(step.ordinal as u64);
    if let Some(run) = &inspection
        && let Some(untaken) =
            untaken_pins(&pins, &run.plan.plan.assumptions().settings, &run.explain)
    {
        return Err(fail(untaken));
    }
    let require_expand =
        step.expects_expand && outcome.is_ok() && matches!(step.expect, QueryExpect::Rows { .. });
    if let Some(violation) = check_pin(mode, &counts, require_expand) {
        return Err(fail(violation));
    }
    if let Some(run) = &inspection {
        run.report.as_ref().map_err(|error| fail(error.clone()))?;
    }
    match &step.expect {
        QueryExpect::Rows {
            ordered,
            body_raw,
            span,
            shape,
        } => {
            let result = outcome.map_err(|e| fail(format!("query failed: {e}")))?;
            if let Some(run) = &inspection {
                check_bound_plan_round_trip(&run.plan).map_err(&fail)?;
            }
            if let (
                Some(plan),
                Some(Inspection {
                    explain,
                    profile,
                    report,
                    ..
                }),
            ) = (&step.plan, &inspection)
                && host.checks_plans()
            {
                let catalog = read_catalog(session, &target).await.map_err(&fail)?;
                validate_plan_columns(&plan.lines, &catalog).map_err(&fail)?;
                let report = report.as_ref().ok();
                if let Some(mismatch) = plan_mismatch(&plan.lines, explain, report) {
                    let profile = match profile {
                        Ok(rows) => rows
                            .iter()
                            .map(Value::to_string)
                            .collect::<Vec<_>>()
                            .join("\n"),
                        Err(error) => error.clone(),
                    };
                    return Err(fail(format!(
                        "{mismatch}\nprofile:\n{profile}\nexplain document:\n{}",
                        serde_json::to_string_pretty(explain).unwrap_or_default()
                    )));
                }
            }
            let catalog = read_catalog(session, &target).await.map_err(&fail)?;
            let inferred = check_query_decl(&catalog, &step.decl)
                .and_then(|core| match core {
                    CoreDecl::Read(read) => result_schema(&catalog, &read),
                    CoreDecl::Write(_) => Err(omnigraph_compiler::error::CompilerError::Plan(
                        "a write has no result schema".into(),
                    )),
                })
                .map_err(|e| fail(format!("result schema inference failed: {e}")))?;
            if let Some(run) = &inspection {
                check_inferred_results(&step.decl, &inferred, &run.plan).map_err(&fail)?;
                check_planned_results(&run.plan, &result).map_err(&fail)?;
            }
            let drift = schema_drift(&inferred, &result);
            if let Some(mismatch) = shape_mismatch(&shape.lines, &result, &inferred, &catalog) {
                let (message, bless_lines) = match (&drift, bless_shape_lines(&result, &catalog)) {
                    (Some(drift), _) => (
                        format!(
                            "{mismatch}\nthe executor disagrees with the compiler's schema, so bless does not rewrite the shape: {drift}"
                        ),
                        None,
                    ),
                    (None, Ok(lines)) => (mismatch, Some((shape.span, lines))),
                    (None, Err(unspellable)) => (format!("{mismatch}\n{unspellable}"), None),
                };
                return Err(StepFail {
                    label: label.clone(),
                    message,
                    bless_lines,
                });
            }
            if let Some(drift) = drift {
                return Err(fail(drift));
            }
            check_rows(
                observer, &label, &result, *ordered, body_raw, *span, binding,
            )?;
            if host.compares_reference() && step.reference_skipped.is_none() {
                let engine = EngineOutcome::Rows {
                    result: &result,
                    ordered: *ordered,
                };
                compare_with_reference(host, session, step, &target, &params, engine)
                    .await
                    .map_err(&fail)?;
            }
            Ok(())
        }
        QueryExpect::Error { needle } => {
            let refusal = outcome.as_ref().err().map(EngineRefusal::of);
            check_error_expect(observer, needle, outcome, "the query succeeded").map_err(&fail)?;
            let Some(refusal) = refusal.filter(|_| host.compares_reference()) else {
                return Ok(());
            };
            if matches!(refusal, EngineRefusal::Static) {
                return match step.reference_skipped {
                    Some(_) => Err(fail(stale_reference_skip(
                        "the engine refused the query before it ran, so it has no core term to evaluate",
                    ))),
                    None => Ok(()),
                };
            }
            if step.reference_skipped.is_none() {
                compare_with_reference(
                    host,
                    session,
                    step,
                    &target,
                    &params,
                    EngineOutcome::Refused(refusal),
                )
                .await
                .map_err(&fail)?;
            }
            Ok(())
        }
        QueryExpect::Succeeds => outcome
            .map(drop)
            .map_err(|e| fail(format!("query failed: {e}"))),
    }
}

/// A `--- reference skipped:` section on a step the comparison never
/// reaches: the opt-out says nothing, and the case drops it.
fn stale_reference_skip(why: &str) -> String {
    format!(
        "`--- reference skipped:` on a step the reference comparison does not reach ({why}); drop the section"
    )
}

/// How the engine refused a read step, as the reference comparison reads
/// it.
#[derive(Debug, Clone, PartialEq)]
pub enum EngineRefusal {
    /// A parse, type or plan diagnostic: the query never ran, and there is
    /// no core term to evaluate.
    Static,
    /// A row the query refused while it ran, under its `E` code (the GQ 3
    /// RFC, section 2): the reference must refuse with the same code.
    Coded(&'static str),
    /// A resource bound the engine enforces (memory, traversal or read
    /// work): an execution error of the engine, not of the language, whose
    /// reference has no bound; the reference must answer rows.
    Bound(String),
    /// Any other refusal while the query ran: a parameter value the query
    /// cannot bind, or a read target that does not resolve. The reference
    /// must refuse its input too.
    Input(String),
}

impl EngineRefusal {
    pub fn of(error: &omnigraph::error::OmniError) -> Self {
        use omnigraph::error::OmniError;
        use omnigraph_compiler::error::CompilerError;
        use omnigraph_compiler::query::diagnostic::QueryDiagnosticKind;
        match error {
            OmniError::Compiler(CompilerError::Query(diagnostic)) => match diagnostic.kind {
                QueryDiagnosticKind::Execution => Self::Coded(diagnostic.code.as_str()),
                QueryDiagnosticKind::Parse
                | QueryDiagnosticKind::Type
                | QueryDiagnosticKind::Plan => Self::Static,
            },
            OmniError::ResourceLimitExceeded { .. } => Self::Bound(error_text(error)),
            other => Self::Input(error_text(other)),
        }
    }
}

/// The core reference interpreter's refusal, as a host reports it.
#[derive(Debug, Clone, PartialEq)]
pub enum ReferenceRefusal {
    /// A run-time refusal of the RFC's `E` namespace, with its code.
    Runtime { code: String, message: String },
    /// The export or a parameter could not be read.
    Input(String),
    /// A form the interpreter does not evaluate.
    Unsupported(String),
}

impl std::fmt::Display for ReferenceRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Runtime { code, message } => write!(f, "{code}: {message}"),
            Self::Input(message) => f.write_str(message),
            Self::Unsupported(what) => {
                write!(f, "the reference interpreter does not evaluate {what}")
            }
        }
    }
}

/// What the engine answered for a compared step.
pub(crate) enum EngineOutcome<'a> {
    Rows {
        result: &'a QueryResult,
        ordered: bool,
    },
    Refused(EngineRefusal),
}

/// The reference comparison every read step on the direct engine makes:
/// the step's query evaluated by the core reference interpreter over the
/// step's read target, against the engine's rows or refusal
/// ([`judge_reference`]).
async fn compare_with_reference(
    host: &impl ExecutionHost,
    session: &Session,
    step: &QueryStep,
    target: &ReadTarget,
    params: &omnigraph_compiler::ParamMap,
    engine: EngineOutcome<'_>,
) -> Result<(), String> {
    // A target whose catalog cannot be read is input the reference cannot
    // read, as a target its export cannot read is.
    let catalog = match read_catalog(session, target).await {
        Ok(catalog) => catalog,
        Err(error) => {
            let engine = match engine {
                EngineOutcome::Refused(refusal) => Err(refusal),
                EngineOutcome::Rows { .. } => return Err(format!("reference comparison: {error}")),
            };
            return judge_reference(&Err(ReferenceRefusal::Input(error)), &engine);
        }
    };
    let read = match check_query_decl(&catalog, &step.decl) {
        Ok(CoreDecl::Read(read)) => read,
        Ok(CoreDecl::Write(_)) => {
            return Err("reference comparison: the step is a write".into());
        }
        Err(e) => {
            return Err(format!(
                "reference comparison: the engine ran the query, the checker refuses it: {e}"
            ));
        }
    };
    let reference = host
        .reference_rows(session, &read, target, params)
        .await
        .map_err(|e| format!("reference comparison: the reference was not reached: {e}"))?;
    let engine = match engine {
        EngineOutcome::Rows { result, ordered } => match result.to_rust_json() {
            Ok(Value::Array(rows)) => Ok((rows, ordered)),
            Ok(_) => {
                return Err("reference comparison: the engine returned a non-array row set".into());
            }
            Err(e) => {
                return Err(format!(
                    "reference comparison: rows failed to render as JSON: {e}"
                ));
            }
        },
        EngineOutcome::Refused(refusal) => Err(refusal),
    };
    judge_reference(&reference, &engine)
}

/// The rule of the comparison. Rows against rows compare ordered or as
/// bags, as the step's expect does, and bit for bit ([`exact_row`]): a
/// float is its bit pattern, so `-0.0` is not `0.0` and nothing is rounded.
/// An `E`-coded engine refusal needs the
/// reference to refuse with the same code; a refusal of input the query
/// cannot read (a parameter value, a read target) needs the reference to
/// refuse its input; a resource bound, which the reference does not have,
/// needs the reference to answer rows. Any other pairing disagrees, and so
/// does a reference that does not evaluate the query.
pub fn judge_reference(
    reference: &Result<Vec<Value>, ReferenceRefusal>,
    engine: &Result<(Vec<Value>, bool), EngineRefusal>,
) -> Result<(), String> {
    const PREFIX: &str = "reference comparison: the engine and the reference disagree";
    match (reference, engine) {
        (Ok(reference), Ok((engine, ordered))) => {
            let keys = |rows: &[Value]| {
                let mut keys: Vec<String> = rows.iter().map(exact_row).collect();
                if !ordered {
                    keys.sort();
                }
                keys
            };
            if keys(reference) == keys(engine) {
                Ok(())
            } else {
                Err(format!(
                    "{PREFIX} (expected = reference, actual = engine): the rows differ, compared \
                     bit for bit ({} and {} rows)\nreference: {}\nengine: {}\nreference exactly: {:?}\nengine exactly: {:?}",
                    reference.len(),
                    engine.len(),
                    Value::Array(reference.to_vec()),
                    Value::Array(engine.to_vec()),
                    keys(reference),
                    keys(engine)
                ))
            }
        }
        (Err(refusal), Ok(_)) => Err(format!(
            "{PREFIX}: the engine returned rows, the reference refused: {refusal}"
        )),
        (Ok(_), Err(EngineRefusal::Bound(_))) => Ok(()),
        (Ok(rows), Err(refusal)) => Err(format!(
            "{PREFIX}: the engine refused ({}), the reference returned rows: {}",
            engine_refusal_text(refusal),
            Value::Array(rows.to_vec())
        )),
        (Err(ReferenceRefusal::Runtime { code, .. }), Err(EngineRefusal::Coded(engine)))
            if code == engine =>
        {
            Ok(())
        }
        (Err(ReferenceRefusal::Input(_)), Err(EngineRefusal::Input(_))) => Ok(()),
        (Err(reference), Err(engine)) => Err(format!(
            "{PREFIX}: the engine refused ({}), the reference refused otherwise: {reference}",
            engine_refusal_text(engine)
        )),
    }
}

fn engine_refusal_text(refusal: &EngineRefusal) -> String {
    match refusal {
        EngineRefusal::Static => "at compile time".into(),
        EngineRefusal::Coded(code) => format!("with {code}"),
        EngineRefusal::Bound(message) => format!("at a resource bound: {message}"),
        EngineRefusal::Input(message) => format!("on its input: {message}"),
    }
}

/// Compares the executed rows with the expect body; a mismatch carries the
/// actual rows as the bless target.
fn check_rows(
    observer: &impl Observer,
    label: &str,
    result: &QueryResult,
    ordered: bool,
    body_raw: &str,
    span: BodySpan,
    binding: Option<(&str, &str)>,
) -> Result<(), StepFail> {
    let fail = |message: String| StepFail {
        label: label.to_string(),
        message,
        bless_lines: None,
    };
    let rows = result
        .to_rust_json()
        .map_err(|e| fail(format!("query rows failed to render as JSON: {e}")))?;
    let Value::Array(actual) = rows else {
        return Err(fail("engine returned a non-array row set".into()));
    };
    check_rows_json(observer, label, &actual, ordered, body_raw, span, binding)
}

/// `check_rows` on rows already rendered as JSON objects: the in-process
/// path renders them from the `QueryResult`, the served path reads them off
/// the wire, and both judge the expect body here.
fn check_rows_json(
    observer: &impl Observer,
    label: &str,
    actual: &[Value],
    ordered: bool,
    body_raw: &str,
    span: BodySpan,
    binding: Option<(&str, &str)>,
) -> Result<(), StepFail> {
    let fail = |message: String| StepFail {
        label: label.to_string(),
        message,
        bless_lines: None,
    };
    observer.observe(|| {
        let mut rows = actual.iter().map(Value::to_string).collect::<Vec<_>>();
        if !ordered {
            rows.sort();
        }
        format!("{label} rows: {rows:?}")
    });
    let expected = parse_expect_rows(&substitute(body_raw, binding)).map_err(&fail)?;
    compare_rows(&expected, actual, ordered).map_err(|(message, rows)| StepFail {
        label: label.to_string(),
        message,
        bless_lines: Some((span, rows)),
    })
}

/// The text an `expect error:` needle is held against: the error rendered,
/// with a parse diagnostic's code spelled after `parse error:` as type and
/// plan diagnostics spell theirs, so a case can name a parse code.
fn error_text<E: std::fmt::Display + 'static>(error: &E) -> String {
    let any: &dyn std::any::Any = error;
    let diagnostic = match any.downcast_ref::<omnigraph::error::OmniError>() {
        Some(omnigraph::error::OmniError::Compiler(compiler)) => compiler.diagnostic(),
        _ => None,
    };
    match diagnostic {
        Some(d) if d.kind == omnigraph_compiler::QueryDiagnosticKind::Parse => {
            format!("parse error: {}: {}", d.code, d.message)
        }
        _ => error.to_string(),
    }
}

/// Holds an `error: <needle>` expect against the step's outcome: the step
/// must fail, and the rendered error must contain the needle.
fn check_error_expect<T, E: std::fmt::Display + 'static>(
    observer: &impl Observer,
    needle: &str,
    outcome: Result<T, E>,
    succeeded: &str,
) -> Result<(), String> {
    match outcome {
        Ok(_) => Err(format!(
            "expected an error containing \"{needle}\", but {succeeded}"
        )),
        Err(e) => {
            let msg = error_text(&e);
            observer.observe(|| format!("error: {msg}"));
            if msg.contains(needle) {
                Ok(())
            } else {
                Err(format!("error does not contain \"{needle}\": {msg}"))
            }
        }
    }
}

/// `branch list`'s answer as a result: one non-null `Utf8` column `name`,
/// rows in byte order, the shape a `--- expect shape` holds against.
fn list_result(mut names: Vec<String>) -> Result<QueryResult, String> {
    names.sort();
    let schema = Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from(names))],
    )
    .map_err(|e| format!("`branch list` rows failed to build: {e}"))?;
    Ok(QueryResult::new(schema, vec![batch]))
}

async fn run_load_step(
    observer: &impl Observer,
    session: &Session,
    step: &LoadStep,
    binding: Option<(&str, &str)>,
) -> Result<(), StepFail> {
    let label = step_label(step.ordinal, "load", binding);
    let fail = |message: String| StepFail::new(label.clone(), message);
    let outcome = if let Some(batch) = step.generated.single_batch().map_err(&fail)? {
        operation(
            observer,
            step.ordinal,
            session.load(&step.branch, &batch, step.mode),
        )
        .await
        .map_err(&fail)?
        .inspect_err(|error| observer.observe_fault(error))
        .map(|_| ())
        .map_err(|error| error.to_string())
    } else {
        operation(
            observer,
            step.ordinal,
            step.generated
                .load_observed(session, &step.branch, step.mode, |error| {
                    observer.observe_fault(error)
                }),
        )
        .await
        .map_err(&fail)?
    };
    match &step.expect {
        WriteExpect::Ok => outcome.map_err(fail),
        WriteExpect::Error { needle } => {
            check_error_expect(observer, needle, outcome, "load succeeded").map_err(fail)
        }
    }
}

/// Apply the step's schema, which must succeed.
async fn run_apply_schema_step(
    observer: &impl Observer,
    session: &Session,
    step: &ApplySchemaStep,
    binding: Option<(&str, &str)>,
) -> Result<(), StepFail> {
    let label = step_label(step.ordinal, "apply schema", binding);
    let fail = |message: String| StepFail::new(label.clone(), message);
    operation(
        observer,
        step.ordinal,
        session.db().apply_schema(&step.source),
    )
    .await
    .map_err(&fail)?
    .inspect_err(|error| observer.observe_fault(error))
    .map(|_| ())
    .map_err(|error| fail(format!("schema apply failed: {error}")))
}

async fn run_list_step(
    observer: &impl Observer,
    session: &Session,
    step: &ListStep,
    binding: Option<(&str, &str)>,
) -> Result<(), StepFail> {
    let label = step_label(step.ordinal, "branch list", binding);
    let fail = |message: String| StepFail {
        label: label.clone(),
        message,
        bless_lines: None,
    };
    let outcome = match operation(observer, step.ordinal, session.branch_list())
        .await
        .map_err(&fail)?
    {
        Ok(names) => Ok(list_result(names).map_err(&fail)?),
        Err(error) => Err(error),
    };
    check_synthetic_expect(
        observer,
        session,
        &label,
        &step.expect,
        outcome,
        "branch list",
        binding,
    )
}

/// Runs a branch control read through `Session::branch_read` under the step's
/// prefix, its bound operands replaced, and holds its rows (rendered as the
/// read door renders them) or its error against the expect.
async fn run_branch_read_step(
    observer: &impl Observer,
    session: &Session,
    step: &BranchReadStep,
    binding: Option<(&str, &str)>,
    bindings: &Bindings,
) -> Result<(), StepFail> {
    let statement = step.read.statement_name();
    let label = step_label(step.ordinal, statement, binding);
    let fail = |message: String| StepFail {
        label: label.clone(),
        message,
        bless_lines: None,
    };
    let read = resolve_branch_read(&step.read, bindings).map_err(&fail)?;
    let scoped = scoped_session(session, &step.prefix).map_err(&fail)?;
    let outcome = operation(observer, step.ordinal, scoped.branch_read(&read))
        .await
        .map_err(&fail)?;
    match &step.expect {
        QueryExpect::Rows {
            ordered,
            body_raw,
            span,
            ..
        } => {
            let answer = outcome.map_err(|e| fail(format!("`{statement}` failed: {e}")))?;
            let output = omnigraph_api_types::branch_read_output(&answer)
                .map_err(|e| fail(format!("`{statement}` rows failed to render: {e}")))?;
            let rows: Vec<Value> = serde_json::from_str(output.rows.get())
                .map_err(|e| fail(format!("`{statement}` rows are not a JSON array: {e}")))?;
            check_rows_json(
                observer,
                &label,
                &rows,
                *ordered,
                &substitute_bound(body_raw, bindings),
                *span,
                binding,
            )
        }
        QueryExpect::Error { needle } => check_error_expect(
            observer,
            needle,
            outcome,
            &format!("`{statement}` succeeded"),
        )
        .map_err(fail),
        QueryExpect::Succeeds => outcome
            .map(drop)
            .map_err(|e| fail(format!("`{statement}` failed: {e}"))),
    }
}

/// Holds a read expect against a result the runner built itself (`branch
/// list`, `show`): the result's own schema is the inferred one, so the
/// shape check has no compiler to disagree with.
fn check_synthetic_expect<E: std::fmt::Display + 'static>(
    observer: &impl Observer,
    session: &Session,
    label: &str,
    expect: &QueryExpect,
    outcome: Result<QueryResult, E>,
    statement: &str,
    binding: Option<(&str, &str)>,
) -> Result<(), StepFail> {
    let fail = |message: String| StepFail {
        label: label.to_string(),
        message,
        bless_lines: None,
    };
    observer.observe_query(
        &outcome,
        matches!(expect, QueryExpect::Rows { ordered: true, .. }),
    );
    match expect {
        QueryExpect::Rows {
            ordered,
            body_raw,
            span,
            shape,
        } => {
            let result = outcome.map_err(|e| fail(format!("`{statement}` failed: {e}")))?;
            let catalog = session.catalog();
            if let Some(mismatch) = shape_mismatch(&shape.lines, &result, result.schema(), &catalog)
            {
                let (message, bless_lines) = match bless_shape_lines(&result, &catalog) {
                    Ok(lines) => (mismatch, Some((shape.span, lines))),
                    Err(unspellable) => (format!("{mismatch}\n{unspellable}"), None),
                };
                return Err(StepFail {
                    label: label.to_string(),
                    message,
                    bless_lines,
                });
            }
            check_rows(observer, label, &result, *ordered, body_raw, *span, binding)
        }
        QueryExpect::Error { needle } => check_error_expect(
            observer,
            needle,
            outcome,
            &format!("`{statement}` succeeded"),
        )
        .map_err(fail),
        QueryExpect::Succeeds => outcome
            .map(drop)
            .map_err(|e| fail(format!("`{statement}` failed: {e}"))),
    }
}

/// `show`'s answer as a result: the five non-null `Utf8` columns of
/// `SettingRow::COLUMNS`, rows in definition order, the shape a
/// `--- expect shape` holds against.
fn show_result(rows: &[SettingRow]) -> Result<QueryResult, String> {
    let schema = Arc::new(Schema::new(
        SettingRow::COLUMNS
            .map(|name| Field::new(name, DataType::Utf8, false))
            .to_vec(),
    ));
    let column = |cell: fn(&SettingRow) -> &str| -> ArrayRef {
        Arc::new(StringArray::from(rows.iter().map(cell).collect::<Vec<_>>()))
    };
    let columns = vec![
        column(|row| row.name),
        column(|row| row.value.as_str()),
        column(|row| row.default),
        column(|row| row.source.as_str()),
        column(|row| row.scope.as_str()),
    ];
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)
        .map_err(|e| format!("`show` rows failed to build: {e}"))?;
    Ok(QueryResult::new(schema, vec![batch]))
}

/// The session one step runs under: the case session with the step's
/// `set` and `reset` prefix applied to a copy, as the engine does for a
/// declaration's prefix. The case session is unchanged.
fn scoped_session(session: &Session, prefix: &[SettingStmt]) -> Result<Session, String> {
    session.with_prefix(prefix).map_err(|e| e.to_string())
}

fn run_show_step(
    observer: &impl Observer,
    session: &Session,
    step: &ShowStep,
    binding: Option<(&str, &str)>,
) -> Result<(), StepFail> {
    let name = show_statement_name(step.id);
    let label = step_label(step.ordinal, &name, binding);
    let outcome =
        scoped_session(session, &step.prefix).and_then(|scoped| show_result(&scoped.show(step.id)));
    check_synthetic_expect(
        observer,
        session,
        &label,
        &step.expect,
        outcome,
        &name,
        binding,
    )
}

/// Applies a settings step to the case session: every statement in order,
/// for the steps that follow.
fn run_settings_step(
    observer: &impl Observer,
    session: &mut Session,
    step: &SettingsStep,
    binding: Option<(&str, &str)>,
) -> Result<(), StepFail> {
    let label = step_label(step.ordinal, "settings", binding);
    for stmt in &step.statements {
        session.apply(stmt).map_err(|e| StepFail {
            label: label.clone(),
            message: format!("`{}` failed: {e}", stmt.statement_name()),
            bless_lines: None,
        })?;
    }
    observer.observe(|| format!("actual settings: {:?}", session.settings()));
    Ok(())
}

fn check_write_expect<T, E: std::fmt::Display + 'static>(
    observer: &impl Observer,
    name: &str,
    expect: &WriteExpect,
    outcome: Result<T, E>,
) -> Result<(), String> {
    match expect {
        WriteExpect::Ok => outcome
            .map(|_| ())
            .map_err(|e| format!("`{name}` failed: {e}")),
        WriteExpect::Error { needle } => {
            check_error_expect(observer, needle, outcome, &format!("`{name}` succeeded"))
        }
    }
}

/// Runs a control write under the step's scoped session (the case session
/// plus the section's prefix); a `branch delete` reclaims the branch's forks
/// in a background task the step joins before the next step runs.
async fn run_control_step(
    host: &impl ExecutionHost,
    observer: &impl Observer,
    session: &Session,
    step: &ControlStep,
    binding: Option<(&str, &str)>,
    bindings: &Bindings,
) -> Result<Option<String>, StepFail> {
    let name = step.name;
    let label = step_label(step.ordinal, name, binding);
    let fail = |message: String| StepFail {
        label: label.clone(),
        message,
        bless_lines: None,
    };
    let db = scoped_session(session, &step.prefix).map_err(&fail)?;
    match &step.write {
        ControlWrite::Create {
            name: branch,
            from,
            expect,
        } => {
            let start = match from {
                Some(BranchCreateFrom::Commit(commit)) => ReadTarget::snapshot(SnapshotId::new(
                    resolve_operand(commit, bindings).map_err(&fail)?,
                )),
                Some(BranchCreateFrom::Branch(parent)) => ReadTarget::branch(parent.as_str()),
                None => ReadTarget::branch(MAIN_BRANCH),
            };
            let outcome = operation(
                observer,
                step.ordinal,
                db.branch_create_from_as(start, branch, None),
            )
            .await
            .map_err(&fail)?;
            observer.observe(|| format!("actual control: {outcome:?}"));
            check_write_expect(observer, name, expect, outcome)
                .map(|()| None)
                .map_err(fail)
        }
        ControlWrite::Delete {
            name: branch,
            expect,
        } => {
            let outcome = operation(observer, step.ordinal, db.branch_delete_as(branch, None))
                .await
                .map_err(&fail)?;
            observer.observe(|| format!("actual control: {outcome:?}"));
            check_write_expect(observer, name, expect, outcome)
                .map(|()| None)
                .map_err(fail)
        }
        ControlWrite::Publish {
            graph_commit_id,
            expect,
        } => {
            let id = resolve_operand(graph_commit_id, bindings).map_err(&fail)?;
            let outcome = operation(observer, step.ordinal, db.publish_commit_as(&id, None))
                .await
                .map_err(&fail)?;
            observer.observe(|| format!("actual control: {outcome:?}"));
            let published = outcome
                .as_ref()
                .ok()
                .map(|commit| commit.graph_commit_id.clone());
            check_write_expect(observer, name, expect, outcome)
                .map(|()| published)
                .map_err(fail)
        }
        ControlWrite::Drop {
            graph_commit_id,
            expect,
        } => {
            let id = resolve_operand(graph_commit_id, bindings).map_err(&fail)?;
            let outcome = operation(observer, step.ordinal, db.drop_commit_as(&id, None))
                .await
                .map_err(&fail)?;
            observer.observe(|| format!("actual control: {outcome:?}"));
            check_write_expect(observer, name, expect, outcome)
                .map(|()| None)
                .map_err(fail)
        }
        ControlWrite::Load {
            stmt,
            branch,
            expect,
            plan,
        } => {
            let target = branch.as_deref().unwrap_or(MAIN_BRANCH);
            let request = omnigraph::loader::CsvLoadRequest::from_statement(stmt);
            let outcome = operation(
                observer,
                step.ordinal,
                db.load_csv_as_with_receipt(target, &request, None),
            )
            .await
            .map_err(&fail)?
            .inspect_err(|error| observer.observe_fault(error));
            observer.observe(|| {
                format!(
                    "actual control: {:?}",
                    outcome.as_ref().map(|receipt| &receipt.result)
                )
            });
            let commit = outcome
                .as_ref()
                .ok()
                .map(|receipt| receipt.commit.graph_commit_id.clone());
            let executed = outcome.as_ref().ok().map(|receipt| {
                (
                    receipt.plan.as_ref().map(|explain| explain.to_value()),
                    receipt.executed.clone(),
                )
            });
            check_write_expect(observer, name, expect, outcome).map_err(&fail)?;
            if let Some(expect) = plan.as_ref().filter(|_| host.checks_plans()) {
                let Some((Some(accepted), executed)) = executed else {
                    return Err(fail(
                        "`--- expect plan` on a load whose receipt carries no plan".to_string(),
                    ));
                };
                observer.observe(|| {
                    let facts: Vec<String> = load_plan::plan_facts(&accepted, &executed)
                        .iter()
                        .map(load_plan::LoadFact::spell)
                        .collect();
                    format!("actual load plan: {facts:?}")
                });
                if let Some(message) = load_plan_mismatch(&expect.lines, &accepted, &executed) {
                    return Err(fail(message));
                }
            }
            Ok(commit)
        }
        ControlWrite::Merge {
            source,
            into,
            as_commit,
            expect,
            plan,
        } => {
            let target = into.as_deref().unwrap_or(MAIN_BRANCH);
            let outcome = operation(
                observer,
                step.ordinal,
                db.branch_merge_as_with_options(source, target, None, *as_commit),
            )
            .await
            .map_err(&fail)?
            .inspect_err(|error| observer.observe_fault(error));
            let commit = outcome.as_ref().ok().and_then(|result| {
                result.commit.as_ref().map(|commit| {
                    observer.record("commit", || commit_evidence(commit.published));
                    commit.graph_commit_id.clone()
                })
            });
            let plans: Vec<Value> = outcome
                .as_ref()
                .ok()
                .map(|result| result.plans.iter().map(|plan| plan.to_value()).collect())
                .unwrap_or_default();
            let outcome = outcome.map(|result| result.outcome);
            observer.observe(|| format!("actual merge: {outcome:?}"));
            match expect {
                MergeExpect::Write(expect) => {
                    observer.observe(|| format!("actual control: {outcome:?}"));
                    check_write_expect(observer, name, expect, outcome).map_err(&fail)?;
                }
                MergeExpect::Outcome(want) => match outcome {
                    Ok(got) if got == *want => {}
                    Ok(got) => {
                        return Err(fail(format!(
                            "merge outcome mismatch: expected `{}`, got `{}`",
                            merge_outcome_word(*want),
                            merge_outcome_word(got)
                        )));
                    }
                    Err(e) => return Err(fail(format!("`{name}` failed: {e}"))),
                },
            }
            if let Some(expect) = plan.as_ref().filter(|_| host.checks_plans()) {
                check_write_plans(observer, expect, &plans, "merge").map_err(fail)?;
            }
            Ok(commit)
        }
    }
}

/// The `--- expect plan` of a mutate or `branch merge` step against the
/// planner documents its receipt carries: a fact holds when any validated
/// table's document holds it.
fn check_write_plans(
    observer: &impl Observer,
    expect: &LoadPlanExpect,
    documents: &[Value],
    what: &str,
) -> Result<(), String> {
    if documents.is_empty() {
        return Err(format!(
            "`--- expect plan` on a {what} whose receipt carries no plan: the write validated no table"
        ));
    }
    observer.observe(|| {
        let facts: Vec<String> = load_plan::write_plan_facts(documents);
        format!("actual {what} plans: {facts:?}")
    });
    match load_plan::write_plan_mismatch(&expect.lines, documents) {
        Some(message) => Err(message),
        None => Ok(()),
    }
}

async fn run_mutate_step(
    host: &impl ExecutionHost,
    observer: &impl Observer,
    session: &Session,
    mode: Option<&'static str>,
    step: &MutateStep,
    binding: Option<(&str, &str)>,
    bindings: &Bindings,
) -> Result<Option<String>, StepFail> {
    let label = step_label(step.ordinal, "mutate", binding);
    let fail = |message: String| StepFail {
        label: label.clone(),
        message,
        bless_lines: None,
    };
    let source = bound_source(step, bindings).map_err(&fail)?;
    let params = match build_params(
        step.params_raw.as_ref(),
        &step.ast_params,
        binding,
        bindings,
    ) {
        Ok(params) => params,
        Err(e) => {
            return match &step.expect {
                MutateExpect::Error { needle } if e.contains(needle) => {
                    observer.record("parameter_error", || serde_json::json!({"message": e}));
                    Ok(None)
                }
                MutateExpect::Error { needle } => {
                    Err(fail(format!("error does not contain \"{needle}\": {e}")))
                }
                MutateExpect::Ok | MutateExpect::Affected { .. } => Err(fail(e)),
            };
        }
    };
    let expected_head = bound_head(step, bindings).map_err(&fail)?;
    let branch = step.branch_spelled.then_some(step.branch.as_str());
    let (outcome, counts) = under_traversal(
        mode,
        operation(observer, step.ordinal, async {
            match step.base() {
                Some(base) => {
                    session
                        .mutate_as_with_base_receipt(
                            branch,
                            base,
                            &source,
                            &step.name,
                            &params,
                            None,
                            expected_head.as_deref(),
                        )
                        .await
                }
                None => {
                    session
                        .mutate_as_with_optional_branch_receipt(
                            branch,
                            &source,
                            &step.name,
                            &params,
                            None,
                            expected_head.as_deref(),
                        )
                        .await
                }
            }
        }),
    )
    .await;
    let outcome = outcome
        .map_err(&fail)?
        .inspect_err(|error| observer.observe_fault(error));
    observer.record("mutation_result", || match &outcome {
        Ok(receipt) => {
            serde_json::json!({"nodes": receipt.result.affected_nodes, "edges": receipt.result.affected_edges})
        }
        Err(error) => serde_json::json!({"error": error.to_string()}),
    });
    if let Ok(MutationReceipt {
        commit: Some(commit),
        ..
    }) = &outcome
    {
        observer.record("commit", || commit_evidence(commit.published));
    }
    observer.observe(|| match &outcome {
        Ok(receipt) => format!(
            "actual affected: nodes={} edges={}",
            receipt.result.affected_nodes, receipt.result.affected_edges
        ),
        Err(error) => format!("actual mutation error: {error}"),
    });
    if let Some(violation) = check_pin(mode, &counts, false) {
        return Err(fail(violation));
    }
    let receipt = match &step.expect {
        MutateExpect::Ok => outcome.map_err(|e| fail(format!("mutation failed: {e}")))?,
        MutateExpect::Affected { nodes, edges } => {
            let receipt = outcome.map_err(|e| fail(format!("mutation failed: {e}")))?;
            let result = &receipt.result;
            if result.affected_nodes != *nodes || result.affected_edges != *edges {
                return Err(fail(format!(
                    "affected counts mismatch: expected nodes={nodes} edges={edges}, got nodes={} edges={}",
                    result.affected_nodes, result.affected_edges
                )));
            }
            receipt
        }
        MutateExpect::Error { needle } => {
            return check_error_expect(observer, needle, outcome, "the mutation succeeded")
                .map(|()| None)
                .map_err(fail);
        }
    };
    if let Some(expect) = step.plan.as_ref().filter(|_| host.checks_plans()) {
        let plans: Vec<Value> = receipt.plans.iter().map(|plan| plan.to_value()).collect();
        check_write_plans(observer, expect, &plans, "mutation").map_err(fail)?;
    }
    Ok(receipt
        .commit
        .as_ref()
        .map(|commit| commit.graph_commit_id.clone()))
}

/// What one run of a session's statement reported: its authority conflicts,
/// the times its write was prepared again after `ReadSetChanged`, inside the
/// engine (the pre-effect reprepares behind an acknowledged write) or by the
/// host once the engine's budget was spent. A measurement, never an oracle:
/// no evidence row compares it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SessionReport {
    pub conflicts: u32,
}

/// One run of a session's statement on `session`; `seq` is the ordinal of
/// this run on the worker, 0 under a scripted clock. The statement runs under
/// a probe that counts the engine's reprepares; a statement the engine still
/// answers with `ReadSetChanged` is run again by the host, up to
/// [`concurrent::MAX_HOST_RETRIES`] times, each counted too; the session's
/// expect holds against the final outcome. One rule on every host, so
/// `authority_conflicts` means the same in the DST evidence row and in a
/// measuring host's record.
pub async fn run_session(
    observer: &impl Observer,
    session: &Session,
    op: &SessionOp,
    seq: u64,
) -> Result<SessionReport, String> {
    let reprepares = Arc::new(AtomicU64::new(0));
    let mut host_retries = 0u32;
    loop {
        let probes = QueryIoProbes {
            mutation_reprepares: Arc::clone(&reprepares),
            ..capture_query_io_probes().unwrap_or_default()
        };
        let outcome =
            with_query_io_probes(probes, attempt_session(observer, session, op, seq)).await?;
        if let Err(error) = &outcome
            && error.is_read_set_changed()
            && host_retries < concurrent::MAX_HOST_RETRIES
        {
            host_retries += 1;
            observer.observe(|| {
                format!(
                    "session `{}` runs again after authority conflict {}: {error}",
                    op.label, host_retries
                )
            });
            continue;
        }
        let report = SessionReport {
            conflicts: u32::try_from(reprepares.load(Ordering::Relaxed))
                .unwrap_or(u32::MAX)
                .saturating_add(host_retries),
        };
        let what = op.kind.name();
        return match &op.expect {
            SessionExpect::Ok => outcome
                .map(|()| report)
                .map_err(|e| format!("{what} failed: {e}")),
            SessionExpect::Error { needle } => {
                check_error_expect(observer, needle, outcome, &format!("the {what} succeeded"))
                    .map(|()| report)
            }
        };
    }
}

/// One attempt of a session's statement: `Err` is the harness's own refusal
/// (a traversal pin violated, a recipe exhausted), `Ok` the engine's answer.
async fn attempt_session(
    observer: &impl Observer,
    session: &Session,
    op: &SessionOp,
    seq: u64,
) -> Result<Result<(), omnigraph::error::OmniError>, String> {
    let mode = pinned_mode(session);
    match &op.kind {
        SessionKind::Mutation => {
            let params = build_params(None, &[], None, &Bindings::new())?;
            let (outcome, counts) = under_traversal(
                mode,
                session.mutate(&op.branch, &op.source, &op.name, &params),
            )
            .await;
            let outcome = outcome.inspect_err(|error| observer.observe_fault(error));
            observer.record(
                "mutation_result",
                || match &outcome {
                    Ok(result) => {
                        serde_json::json!({"nodes": result.affected_nodes, "edges": result.affected_edges})
                    }
                    Err(error) => serde_json::json!({"error": error.to_string()}),
                },
            );
            observer.observe(|| match &outcome {
                Ok(result) => format!(
                    "session `{}` actual affected: nodes={} edges={}",
                    op.label, result.affected_nodes, result.affected_edges
                ),
                Err(error) => format!("session `{}` actual mutation error: {error}", op.label),
            });
            if let Some(violation) = check_pin(mode, &counts, false) {
                return Err(violation);
            }
            Ok(outcome.map(|_| ()))
        }
        SessionKind::Query => {
            let params = build_params(None, &[], None, &Bindings::new())?;
            let query = session.query(
                ReadTarget::branch(&op.branch),
                &op.source,
                &op.name,
                &params,
            );
            let (outcome, counts) = under_traversal(mode, query).await;
            observer.observe_query(&outcome, false);
            if let Some(violation) = check_pin(mode, &counts, false) {
                return Err(violation);
            }
            Ok(outcome.map(|_| ()))
        }
        SessionKind::Load(recipe) => {
            let index = op.dealt_index(seq);
            let text = recipe.generated.dealt_row(index)?;
            let outcome = session
                .load(&op.branch, &text, recipe.mode)
                .await
                .inspect_err(|error| observer.observe_fault(error));
            observer.observe(|| match &outcome {
                Ok(_) => format!(
                    "session `{}` loaded dealt row {index} on {}",
                    op.label, op.branch
                ),
                Err(error) => format!("session `{}` actual load error: {error}", op.label),
            });
            Ok(outcome.map(|_| ()))
        }
        SessionKind::Merge(merge) => {
            let target = merge.into.as_deref().unwrap_or(MAIN_BRANCH);
            let outcome = session
                .branch_merge_as_with_options(&merge.source, target, None, merge.as_commit)
                .await
                .inspect_err(|error| observer.observe_fault(error));
            if let Ok(result) = &outcome
                && let Some(commit) = &result.commit
            {
                observer.record("commit", || commit_evidence(commit.published));
            }
            observer.observe(|| {
                format!(
                    "session `{}` actual merge: {:?}",
                    op.label,
                    outcome.as_ref().map(|result| result.outcome)
                )
            });
            Ok(outcome.map(|_| ()))
        }
    }
}

/// One read of a branch, answered as JSON rows: the door a block's readback
/// asks through. A session answers it in process and a served session over
/// HTTP, so the readback is the same check on every route a block runs on.
pub trait ReadDoor: Sync {
    /// The rows query `name` of `source` returns on `branch`; `Err` is the
    /// read's own failure as text.
    fn rows<'a>(
        &'a self,
        branch: &'a str,
        source: &'a str,
        name: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<Vec<Value>, String>>;
}

impl ReadDoor for Session {
    fn rows<'a>(
        &'a self,
        branch: &'a str,
        source: &'a str,
        name: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<Vec<Value>, String>> {
        async move {
            let params = build_params(None, &[], None, &Bindings::new())?;
            let result = self
                .query(ReadTarget::branch(branch), source, name, &params)
                .await
                .map_err(|e| e.to_string())?;
            match result
                .to_rust_json()
                .map_err(|e| format!("engine rows failed to render as JSON: {e}"))?
            {
                Value::Array(rows) => Ok(rows),
                _ => Err("engine returned a non-array row set".into()),
            }
        }
        .boxed()
    }
}

/// After a block, every row a `load generate:` session dealt is read back by
/// its key through `door`, `runs` runs per worker, and compared column
/// by column with the row the recipe generated; a missing row or a changed
/// column fails the block. The check needs no line in the file: a dealt row
/// is a row the host knows, so the host asks for it. A session whose expect
/// is an `error:` loaded nothing the file claims, so it is not read back.
pub async fn readback_dealt_rows(
    observer: &impl Observer,
    door: &impl ReadDoor,
    step: &ConcurrentStep,
    runs: u64,
) -> Result<(), String> {
    for op in &step.sessions {
        let SessionKind::Load(recipe) = &op.kind else {
            continue;
        };
        if matches!(op.expect, SessionExpect::Error { .. }) {
            continue;
        }
        for seq in 0..runs {
            readback_row(observer, door, op, recipe, seq).await?;
        }
    }
    Ok(())
}

/// The row session `op` dealt on its run `seq`, read by its key and compared
/// column by column with the row the recipe generated.
async fn readback_row(
    observer: &impl Observer,
    door: &impl ReadDoor,
    op: &SessionOp,
    recipe: &Dealt,
    seq: u64,
) -> Result<(), String> {
    let index = op.dealt_index(seq);
    let (table, column, value) = recipe.generated.dealt_key(index)?;
    let literal = serde_json::to_string(&value).map_err(|e| e.to_string())?;
    let dealt: Value = serde_json::from_str(&recipe.generated.dealt_row(index)?)
        .map_err(|e| format!("dealt row {index} is not JSON: {e}"))?;
    let Some(Value::Object(data)) = dealt.get("data") else {
        return Err(format!("dealt row {index} carries no `data` object"));
    };
    let projection: Vec<String> = data.keys().map(|name| format!("$r.{name}")).collect();
    let expected = Value::Object(
        data.iter()
            .map(|(name, value)| (format!("r.{name}"), value.clone()))
            .collect(),
    );
    let source = format!(
        "query readback() {{ match {{ $r: {table}, $r.{column} = {literal} }} return {{ {} }} }}",
        projection.join(", ")
    );
    let actual = door
        .rows(&op.branch, &source, "readback")
        .await
        .map_err(|e| {
            format!(
                "readback of the row session `{}` dealt on {}: {e}",
                op.label, op.branch
            )
        })?;
    if actual.len() != 1 {
        return Err(format!(
            "session `{}` acknowledged dealt row {index} ({column} = {literal}) on {} and the readback found {} rows",
            op.label,
            op.branch,
            actual.len()
        ));
    }
    compare_rows(&[expected], &actual, false).map_err(|(message, _)| {
        format!(
            "session `{}` acknowledged dealt row {index} ({column} = {literal}) on {} and the readback differs: {message}",
            op.label, op.branch
        )
    })?;
    observer.observe(|| {
        format!(
            "readback: row {index} of session `{}` ({column} = {literal}) is on {} as dealt",
            op.label, op.branch
        )
    });
    Ok(())
}

/// How many dealt rows of one session the readback after a measured block
/// compares column by column; every acknowledged key is looked for.
pub const READBACK_COMPARED_PER_SESSION: u64 = 8;

/// What the readback after a measured block read: the acknowledged dealt
/// rows it found by key, and how many of those it compared in full.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Readback {
    pub rows: u64,
    pub compared: u64,
}

/// The readback after a block whose sessions ran many times: `acked[i]` is
/// how many runs session `i` of the block was acknowledged for. Every dealt
/// key of those runs must be in one scan of its recipe's key column, and
/// [`READBACK_COMPARED_PER_SESSION`] rows spread over each session's runs are
/// compared column by column, as [`readback_dealt_rows`] compares them all.
pub async fn readback_acked_rows(
    observer: &impl Observer,
    door: &impl ReadDoor,
    step: &ConcurrentStep,
    acked: &[u64],
) -> Result<Readback, String> {
    let mut scans: HashMap<(String, String, String), HashSet<String>> = HashMap::new();
    let mut readback = Readback::default();
    for (op, &runs) in step.sessions.iter().zip(acked) {
        let SessionKind::Load(recipe) = &op.kind else {
            continue;
        };
        if runs == 0 || matches!(op.expect, SessionExpect::Error { .. }) {
            continue;
        }
        let (table, column, _) = recipe.generated.dealt_key(op.dealt_index(0))?;
        let scan = (op.branch.clone(), table.clone(), column.clone());
        if !scans.contains_key(&scan) {
            let source = format!(
                "query readback_keys() {{ match {{ $r: {table} }} return {{ $r.{column} }} }}"
            );
            let rows = door
                .rows(&op.branch, &source, "readback_keys")
                .await
                .map_err(|e| format!("readback of the keys of {table} on {}: {e}", op.branch))?;
            let name = format!("r.{column}");
            let keys = rows
                .iter()
                .filter_map(|row| row.get(&name))
                .map(|key| serde_json::to_string(key).map_err(|e| e.to_string()))
                .collect::<Result<HashSet<String>, String>>()?;
            scans.insert(scan.clone(), keys);
        }
        let keys = &scans[&scan];
        for seq in 0..runs {
            let index = op.dealt_index(seq);
            let (_, _, value) = recipe.generated.dealt_key(index)?;
            let literal = serde_json::to_string(&value).map_err(|e| e.to_string())?;
            if !keys.contains(&literal) {
                return Err(format!(
                    "session `{}` acknowledged dealt row {index} ({column} = {literal}) on {} and the readback found no such row",
                    op.label, op.branch
                ));
            }
        }
        readback.rows += runs;
        let stride = runs.div_ceil(READBACK_COMPARED_PER_SESSION).max(1);
        let mut seq = 0;
        while seq < runs {
            readback_row(observer, door, op, recipe, seq).await?;
            readback.compared += 1;
            seq += stride;
        }
    }
    Ok(readback)
}

/// A free-running block under a scripted clock with no gate: every session
/// runs its statement once, in the session order `order` (a permutation of
/// the block's sessions), on the case session. One pass is the same
/// statements as sequential steps; the plain host runs the case once per
/// order ([`concurrent::passes`]), so the block's expects and every step
/// after it must hold whoever goes first. The interleaving search inside a
/// statement stays the DST runner's.
pub async fn run_free_running_block(
    observer: &impl Observer,
    session: &Session,
    step: &ConcurrentStep,
    order: &[usize],
) -> Result<(), StepFail> {
    let label = format!("step {} (concurrent)", step.ordinal);
    let fail = |message: String| StepFail::new(label.clone(), message);
    observer.observe(|| {
        let names: Vec<&str> = order
            .iter()
            .map(|&i| step.sessions[i].label.as_str())
            .collect();
        format!("free-running block: session order {names:?}")
    });
    let mut conflicts = 0u32;
    for &index in order {
        let op = &step.sessions[index];
        let report = run_session(observer, session, op, 0)
            .await
            .map_err(|message| fail(format!("session `{}`: {message}", op.label)))?;
        conflicts += report.conflicts;
    }
    observer.record(
        "concurrent_block",
        || serde_json::json!({"free_running": true, "order": order, "authority_conflicts": conflicts}),
    );
    readback_dealt_rows(observer, session, step, 1)
        .await
        .map_err(fail)
}

/// The case session: the definition's defaults over the fresh handle, then
/// the `# traversal:` pin on the harness-only field no `show` reports.
pub fn case_session(db: Omnigraph, case: &Case) -> Result<Session, String> {
    let mut settings = SessionSettings::default();
    if let Some(mode) = case.traversal {
        let pinned = Traversal::from_spelling(mode).ok_or_else(|| {
            format!("`# traversal: {mode}` refused: expected one of auto, indexed, csr")
        })?;
        settings = settings.with_traversal(pinned);
    }
    Ok(Session::from_defaults(Arc::new(db), settings))
}

/// The fixture on a fresh store: the seed, the indices a traversal pin
/// needs on `main`, then the declared branches, forked from that indexed
/// head; none of it is a step.
pub async fn seed_case(
    session: &Session,
    fixture: &Fixture,
    needs_indices: bool,
) -> Result<(), String> {
    fixture.seed.load(session).await?;
    if needs_indices {
        session
            .ensure_indices_as(None)
            .await
            .map_err(|e| format!("ensure_indices failed: {e}"))?;
    }
    if let Some(branches) = &fixture.branches {
        branches.load(session).await?;
    }
    Ok(())
}

/// The fixture's structure on a fresh store without its seed: the indices a
/// traversal pin needs, then the declared branches forked from the empty
/// head, each with its recipe rows as [`Branches::load`] writes them. For a
/// run that proves a workload executes on a graph without its seed.
pub async fn branch_case(
    session: &Session,
    fixture: &Fixture,
    needs_indices: bool,
) -> Result<(), String> {
    if needs_indices {
        session
            .ensure_indices_as(None)
            .await
            .map_err(|e| format!("ensure_indices failed: {e}"))?;
    }
    if let Some(branches) = &fixture.branches {
        branches.load(session).await?;
    }
    Ok(())
}

/// `--- optimize` in process: the CLI verb's call, `optimize_as` on `main`
/// with the default request, under the operation hooks; a failed run fails
/// the step, the report is the step's `optimize` record.
async fn run_optimize_step(
    observer: &impl Observer,
    session: &Session,
    ordinal: usize,
    binding: Option<(&str, &str)>,
) -> Result<(), StepFail> {
    let label = step_label(ordinal, "optimize", binding);
    let outcome = operation(
        observer,
        ordinal,
        session.db().optimize_as(None, OptimizeRequest::default()),
    )
    .await
    .map_err(|message| StepFail::new(label.clone(), message))?;
    match outcome {
        Ok(report) => {
            observer.record("optimize", || optimize_evidence(&report));
            Ok(())
        }
        Err(error) => {
            observer.observe_fault(&error);
            Err(StepFail::new(label, format!("optimize failed: {error}")))
        }
    }
}

/// What an optimize run did, as the step's evidence: the commit it
/// published, each table's outcome and the adjacency artifact's refresh.
fn optimize_evidence(report: &OptimizeReport) -> Value {
    serde_json::json!({
        "graph_commit_id": report.graph_commit_id,
        "datasets": report
            .datasets
            .iter()
            .map(|table| serde_json::json!({"type_key": table.type_key, "outcome": table.outcome.as_str()}))
            .collect::<Vec<_>>(),
        "artifact": report.artifact.as_str(),
    })
}

/// Executes the parsed steps and returns the current session, including any restart replacement.
pub fn execute_steps<'a, H: ExecutionHost, O: Observer>(
    case: &'a Case,
    path: &'a Path,
    bless: bool,
    session: Session,
    uri: &'a str,
    storage: Option<Arc<dyn StorageAdapter>>,
    host: &'a H,
    observer: &'a O,
) -> futures::future::BoxFuture<'a, Result<Session, String>> {
    let steps = execute_steps_inner(case, path, bless, session, uri, storage, host, observer);
    let steps = match case.csv_slice_bytes {
        Some(bytes) => omnigraph::instrumentation::with_csv_slice_bytes(bytes, steps).boxed(),
        None => steps.boxed(),
    };
    match case.overwrite_chunk_rows {
        Some(rows) => omnigraph::instrumentation::with_overwrite_chunk_rows(rows, steps).boxed(),
        None => steps,
    }
}

async fn execute_steps_inner<H: ExecutionHost, O: Observer>(
    case: &Case,
    path: &Path,
    bless: bool,
    mut session: Session,
    uri: &str,
    storage: Option<Arc<dyn StorageAdapter>>,
    host: &H,
    observer: &O,
) -> Result<Session, String> {
    host.admit_case(case)?;
    if case.writer_held {
        session
            .db()
            .claim_branch_writer("main")
            .await
            .map_err(|e| format!("`# writer: held` refused: the claim of `main` failed: {e}"))?;
    }
    let mut first_fail: Option<StepFail> = None;
    let mut generation = 0usize;
    let mut bindings = Bindings::new();
    observer.observe(|| {
        if case.fixture.is_some() {
            "lifetime: initialized generation 0".into()
        } else {
            "lifetime: opened generation 0".into()
        }
    });
    'run: for item in &case.items {
        let (values, var, steps): (Vec<Option<&str>>, Option<&str>, Vec<&Step>) = match item {
            Item::Step(step) => (vec![None], None, vec![step]),
            Item::Loop { var, values, steps } => (
                values.iter().map(|v| Some(v.as_str())).collect(),
                Some(var.as_str()),
                steps.iter().collect(),
            ),
        };
        for value in values {
            let binding = var.zip(value);
            for step in &steps {
                let ordinal = step.ordinal();
                observer.begin_operation(||
                    serde_json::json!({"ordinal": ordinal, "source_line": case.source_lines.get(&ordinal), "loop_binding": binding, "generation": generation}),
                );
                observer.observe(|| {
                    format!(
                        "operation: ordinal={ordinal} line={:?} binding={binding:?} generation={generation} expected={step:?}",
                        case.source_lines.get(&ordinal)
                    )
                });
                observer.record("expectation", || expectation_evidence(step));
                let seams = case.seams.get(&ordinal).map_or(&[][..], Vec::as_slice);
                let armed = host.arm_seams(seams, step)?;
                let lifetime_before = observer.lifetime_counts();
                observer.measure_step_begin(
                    ordinal as u64,
                    case.source_lines.get(&ordinal).map(|line| *line as u64),
                    step_kind(step),
                );
                let outcome = match step {
                    Step::Query(q) => {
                        run_query_step(
                            host,
                            observer,
                            &session,
                            pinned_mode(&session),
                            q,
                            case.pins.get(&ordinal).map_or(&[][..], Vec::as_slice),
                            binding,
                            &bindings,
                        )
                        .await
                    }
                    Step::Mutate(m) => run_mutate_step(
                        host,
                        observer,
                        &session,
                        pinned_mode(&session),
                        m,
                        binding,
                        &bindings,
                    )
                    .await
                    .and_then(|commit| {
                        record_binding(
                            &mut bindings,
                            m.bind.as_deref(),
                            commit,
                            &step_label(ordinal, "mutate", binding),
                        )
                    }),
                    Step::Load(step) => run_load_step(observer, &session, step, binding).await,
                    Step::Control(c) => {
                        run_control_step(host, observer, &session, c, binding, &bindings)
                            .await
                            .and_then(|commit| {
                                record_binding(
                                    &mut bindings,
                                    c.bind.as_deref(),
                                    commit,
                                    &step_label(ordinal, c.name, binding),
                                )
                            })
                    }
                    Step::List(l) => run_list_step(observer, &session, l, binding).await,
                    Step::Settings(s) => run_settings_step(observer, &mut session, s, binding),
                    Step::Show(s) => run_show_step(observer, &session, s, binding),
                    Step::BranchRead(r) => {
                        run_branch_read_step(observer, &session, r, binding, &bindings).await
                    }
                    Step::Concurrent(c) => host.concurrent_step(observer, &session, case, c).await,
                    Step::ApplySchema(a) => {
                        run_apply_schema_step(observer, &session, a, binding).await
                    }
                    Step::Optimize { ordinal } => {
                        run_optimize_step(observer, &session, *ordinal, binding).await
                    }
                    Step::Restart { ordinal } => {
                        generation += 1;
                        observer.observe(|| format!("lifetime: reopen generation {generation}"));
                        let detached = session.detach();
                        observer.operation_started(*ordinal)?;
                        let reopened = host.reopen(uri, storage.clone()).await;
                        observer.operation_finished(*ordinal)?;
                        let reopened = reopened.and_then(|db| match &case.external_blob_policy {
                            Some(policy) => db.with_external_blob_policy(policy.clone()),
                            None => Ok(db),
                        });
                        session = match reopened {
                            Ok(db) => detached.attach(Arc::new(db)),
                            Err(error) => {
                                observer.observe_fault(&error);
                                let lifetime_after = observer.lifetime_counts();
                                observer.record(
                                    "engine_lifetime",
                                    || serde_json::json!({"before": lifetime_before, "after": lifetime_after}),
                                );
                                if let (Some(before), Some(after)) =
                                    (lifetime_before, lifetime_after)
                                    && (after[0] != before[0] || after[1] > before[1] + 1)
                                {
                                    return Err(format!(
                                        "worker_failed: unexpected engine init/open call during step {ordinal}: {before:?} -> {after:?}"
                                    ));
                                }
                                let fail = StepFail {
                                    label: step_label(*ordinal, "restart", binding),
                                    message: format!("reopen failed: {error}"),
                                    bless_lines: None,
                                };
                                observer.record(
                                    "assertion",
                                    || serde_json::json!({"status": "failed", "code": "assertion_failed", "message": fail.message}),
                                );
                                observer.observe(|| {
                                    format!(
                                        "operation result: Err({:?})",
                                        (&fail.label, &fail.message)
                                    )
                                });
                                return Err(format!("{}: {}", fail.label, fail.message));
                            }
                        };
                        Ok(())
                    }
                };
                let seam_result = host.finish_seams(armed);
                observer.measure_step_end(ordinal as u64);
                let outcome = match (outcome, case.requests.get(&ordinal)) {
                    (Ok(()), Some(expect)) => {
                        let label = step_label(ordinal, "requests", binding);
                        match observer.step_requests(ordinal as u64) {
                            None => Err(StepFail {
                                label,
                                message: "unsupported_environment: `--- expect requests` needs the DST runner's request ledger".to_string(),
                                bless_lines: None,
                            }),
                            Some(counts) => {
                                let broken = expect.broken(&counts);
                                match broken.is_empty() {
                                    true => Ok(()),
                                    false => Err(StepFail {
                                        label,
                                        message: format!(
                                            "requests outside the expectation: {}; the step made {}",
                                            broken.join(", "),
                                            counts
                                                .iter()
                                                .map(|(class, count)| format!("{class} {count}"))
                                                .collect::<Vec<_>>()
                                                .join(", ")
                                        ),
                                        bless_lines: None,
                                    }),
                                }
                            }
                        }
                    }
                    (outcome, _) => outcome,
                };
                let lifetime_after = observer.lifetime_counts();
                observer.record(
                    "engine_lifetime",
                    || serde_json::json!({"before": lifetime_before, "after": lifetime_after}),
                );
                if let (Some(before), Some(after)) = (lifetime_before, lifetime_after) {
                    let opens = u64::from(matches!(step, Step::Restart { .. }));
                    if after != [before[0], before[1] + opens] {
                        return Err(format!(
                            "worker_failed: unexpected engine init/open call during step {ordinal}: {before:?} -> {after:?}"
                        ));
                    }
                }
                observer.record(
                    "assertion",
                    || match &outcome {
                        Ok(()) => serde_json::json!({"status": "passed"}),
                        Err(error) => {
                            serde_json::json!({"status": "failed", "code": "assertion_failed", "message": error.message})
                        }
                    },
                );
                observer.observe(|| {
                    format!(
                        "operation result: {:?}",
                        outcome.as_ref().map_err(|f| (&f.label, &f.message))
                    )
                });
                if let Err(error) = seam_result {
                    return Err(format!(
                        "{error}; operation result: {:?}",
                        outcome.as_ref().map_err(|f| (&f.label, &f.message))
                    ));
                }
                if observer.observe_snapshot() {
                    let snapshot = session
                        .resolve_snapshot("main")
                        .await
                        .map_err(|e| format!("observe main snapshot: {e}"))?;
                    observer.observe(|| format!("main snapshot: {snapshot}"));
                }
                if let Err(fail) = outcome {
                    first_fail = Some(fail);
                    break 'run;
                }
            }
        }
    }
    let Some(fail) = first_fail else {
        return Ok(session);
    };
    let mut detail = format!("{}: {}", fail.label, fail.message);
    if bless {
        if let Some((span, lines)) = &fail.bless_lines {
            if case.has_loops() {
                detail.push_str("\nbless: refused, the case contains loops");
            } else {
                bless_rewrite(path, *span, lines, &case.input_text)?;
                let _ = write!(
                    detail,
                    "\nbless: expect rewritten in place ({} lines), re-run to confirm",
                    lines.len()
                );
            }
        }
    }
    Err(detail)
}

/// The `expectation` evidence of a step, recorded before it runs on either
/// executor.
fn expectation_evidence(step: &Step) -> Value {
    match step {
        Step::Query(q) => {
            let mut evidence = read_expect_evidence(&q.expect);
            if let Some(plan) = &q.plan {
                evidence["plan"] = serde_json::json!(plan.lines);
            }
            evidence
        }
        Step::List(l) => read_expect_evidence(&l.expect),
        Step::Mutate(m) => {
            let mut evidence = match &m.expect {
                MutateExpect::Ok => serde_json::json!({"kind": "ok"}),
                MutateExpect::Affected { nodes, edges } => {
                    serde_json::json!({"kind": "affected", "nodes": nodes, "edges": edges})
                }
                MutateExpect::Error { needle } => {
                    serde_json::json!({"kind": "error", "contains": needle})
                }
            };
            if let Some(plan) = &m.plan {
                evidence["plan"] = serde_json::json!(
                    plan.lines
                        .iter()
                        .map(load_plan::LoadFact::spell)
                        .collect::<Vec<_>>()
                );
            }
            evidence
        }
        Step::Load(step) => {
            serde_json::json!({"kind": "load", "expectation": format!("{:?}", step.expect)})
        }
        Step::Control(c) => {
            serde_json::json!({"control": c.name, "expectation": format!("{:?}", c.write)})
        }
        Step::Settings(s) => {
            serde_json::json!({"kind": "settings", "statements": format!("{:?}", s.statements)})
        }
        Step::Show(s) => read_expect_evidence(&s.expect),
        Step::BranchRead(r) => read_expect_evidence(&r.expect),
        Step::Restart { .. } => serde_json::json!({"kind": "restart", "storage": "preserved"}),
        Step::ApplySchema(_) => serde_json::json!({"kind": "apply schema", "expectation": "Ok"}),
        Step::Optimize { .. } => serde_json::json!({"kind": "optimize", "branch": MAIN_BRANCH}),
        Step::Concurrent(c) => serde_json::json!({
            "kind": "concurrent",
            "sessions": c.sessions.iter().map(|s| serde_json::json!({"label": s.label, "branch": s.branch, "kind": s.kind.name(), "expect": format!("{:?}", s.expect)})).collect::<Vec<_>>(),
            "order": c.order.iter().map(|e| format!("{} {}", c.sessions[e.session].label, e.event)).collect::<Vec<_>>(),
        }),
    }
}

fn read_expect_evidence(expect: &QueryExpect) -> Value {
    match expect {
        QueryExpect::Rows {
            ordered,
            body_raw,
            shape,
            ..
        } => {
            serde_json::json!({"kind": "rows", "ordered": ordered, "rows_jsonl": body_raw, "shape": format!("{:?}", shape.lines)})
        }
        QueryExpect::Error { needle } => serde_json::json!({"kind": "error", "contains": needle}),
        QueryExpect::Succeeds => serde_json::json!({"kind": "succeeds"}),
    }
}

fn splice_lines(original: &str, span: BodySpan, lines: &[String]) -> String {
    let original_lines: Vec<&str> = original.lines().collect();
    let body = &original_lines[span.start_line..span.start_line + span.len];
    let trailing_blanks = body
        .iter()
        .rev()
        .take_while(|l| l.trim().is_empty())
        .count();
    let mut out: Vec<&str> = original_lines[..span.start_line].to_vec();
    out.extend(lines.iter().map(String::as_str));
    out.extend(std::iter::repeat_n("", trailing_blanks));
    out.extend(&original_lines[span.start_line + span.len..]);
    let mut joined = out.join("\n");
    joined.push('\n');
    joined
}

fn bless_rewrite(
    path: &Path,
    span: BodySpan,
    lines: &[String],
    expected: &str,
) -> Result<(), String> {
    let original =
        std::fs::read_to_string(path).map_err(|e| format!("bless: cannot re-read case: {e}"))?;
    if original != expected {
        return Err("environment_changed: case changed before bless".into());
    }
    std::fs::write(path, splice_lines(&original, span, lines))
        .map_err(|e| format!("bless: cannot write case: {e}"))
}

impl Case {
    /// Keep only what holds on any data: a read expect of rows becomes "the
    /// read succeeds", an `affected:` count and a merge `outcome:` become
    /// `ok`, and the plan, shape and expand checks are
    /// dropped; an `error:` expect stays. For a run that proves a workload
    /// parses, compiles, plans and executes on an empty graph.
    pub fn relax_data_expectations(&mut self) {
        let steps = self.items.iter_mut().flat_map(|item| match item {
            Item::Step(step) => std::slice::from_mut(step).iter_mut(),
            Item::Loop { steps, .. } => steps.iter_mut(),
        });
        for step in steps {
            match step {
                Step::Query(query) => {
                    relax_read_expect(&mut query.expect);
                    query.plan = None;
                    query.expects_expand = false;
                    query.reference_skipped =
                        Some("the run proves the workload executes on an empty graph".into());
                }
                Step::Mutate(mutate) => {
                    if matches!(mutate.expect, MutateExpect::Affected { .. }) {
                        mutate.expect = MutateExpect::Ok;
                    }
                    mutate.plan = None;
                }
                Step::List(list) => relax_read_expect(&mut list.expect),
                Step::Show(show) => relax_read_expect(&mut show.expect),
                Step::BranchRead(read) => relax_read_expect(&mut read.expect),
                Step::Control(control) => match &mut control.write {
                    ControlWrite::Merge { expect, plan, .. } => {
                        if matches!(expect, MergeExpect::Outcome(_)) {
                            *expect = MergeExpect::Write(WriteExpect::Ok);
                        }
                        *plan = None;
                    }
                    ControlWrite::Load { plan, .. } => *plan = None,
                    ControlWrite::Create { .. }
                    | ControlWrite::Delete { .. }
                    | ControlWrite::Publish { .. }
                    | ControlWrite::Drop { .. } => {}
                },
                Step::Load(_)
                | Step::Settings(_)
                | Step::Restart { .. }
                | Step::Optimize { .. }
                | Step::Concurrent(_)
                | Step::ApplySchema(_) => {}
            }
        }
    }

    /// Remove every `load csv` step and every generated `--- load` step, so a
    /// fixture builds its schema, branches and writes without its data; a
    /// loop left with no step goes with them.
    pub fn drop_loads(&mut self) {
        let is_load = |step: &Step| {
            matches!(
                step,
                Step::Load(_)
                    | Step::Control(ControlStep {
                        write: ControlWrite::Load { .. },
                        ..
                    })
            )
        };
        self.items.retain_mut(|item| match item {
            Item::Step(step) => !is_load(step),
            Item::Loop { steps, .. } => {
                steps.retain(|step| !is_load(step));
                !steps.is_empty()
            }
        });
    }
}

fn relax_read_expect(expect: &mut QueryExpect) {
    if matches!(expect, QueryExpect::Rows { .. }) {
        *expect = QueryExpect::Succeeds;
    }
}

impl Step {
    pub fn kind(&self) -> &'static str {
        step_kind(self)
    }

    pub fn source(&self) -> Option<&str> {
        match self {
            Self::Query(step) => Some(&step.source),
            Self::Mutate(step) => Some(&step.source),
            _ => None,
        }
    }
}

impl StepFail {
    pub fn new(label: String, message: String) -> Self {
        Self {
            label,
            message,
            bless_lines: None,
        }
    }
    pub fn message(&self) -> &str {
        &self.message
    }
}

async fn operation<F: Future>(
    observer: &impl Observer,
    ordinal: usize,
    future: F,
) -> Result<F::Output, String> {
    observer.operation_started(ordinal)?;
    let result = future.await;
    observer.operation_finished(ordinal)?;
    Ok(result)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepKind {
    Query,
    Mutate,
    Load,
    BranchCreate,
    BranchDelete,
    BranchMerge,
    BranchList,
    CommitPublish,
    CommitDrop,
    Settings,
    Show,
    BranchRead,
    Restart,
    Optimize,
    Concurrent,
    ApplySchema,
}

#[derive(Clone, Debug)]
pub struct StepDescriptor {
    pub ordinal: usize,
    pub kind: StepKind,
    pub source: String,
    pub in_loop: bool,
}

impl Case {
    pub fn source(&self) -> &str {
        &self.input_text
    }

    pub fn steps(&self) -> Vec<StepDescriptor> {
        let lines: Vec<&str> = self.input_text.lines().collect();
        let (_, sections) = split_sections(&lines);
        self.items
            .iter()
            .flat_map(|item| {
                let (steps, in_loop) = match item {
                    Item::Step(step) => (std::slice::from_ref(step), false),
                    Item::Loop { steps, .. } => (steps.as_slice(), true),
                };
                steps.iter().map(move |step| (step, in_loop))
            })
            .map(|(step, in_loop)| {
                let section = self.source_lines.get(&step.ordinal()).and_then(|line| {
                    sections
                        .iter()
                        .find(|section| section.header_line + 1 == *line)
                });
                let source = section.map_or_else(String::new, |section| {
                    std::iter::once(lines[section.header_line])
                        .chain(section.body.iter().map(|(_, line)| *line))
                        .collect::<Vec<_>>()
                        .join("\n")
                        .trim()
                        .to_string()
                });
                StepDescriptor {
                    ordinal: step.ordinal(),
                    kind: step.operation_kind(),
                    source,
                    in_loop,
                }
            })
            .collect()
    }
}

impl Step {
    /// The step writes an unpublished commit: a mutation declared `as
    /// commit` or a `branch merge … as commit`. Such a write advances no
    /// head, so a graph nobody else writes to is unchanged by it.
    pub fn as_commit(&self) -> bool {
        match self {
            Self::Mutate(step) => step.as_commit,
            Self::Control(step) => {
                matches!(
                    step.write,
                    ControlWrite::Merge {
                        as_commit: true,
                        ..
                    }
                )
            }
            Self::Query(_)
            | Self::Load(_)
            | Self::List(_)
            | Self::Settings(_)
            | Self::Show(_)
            | Self::BranchRead(_)
            | Self::Restart { .. }
            | Self::Optimize { .. }
            | Self::Concurrent(_)
            | Self::ApplySchema(_) => false,
        }
    }

    /// `commit drop "${name}"`: the dropped commit is one this case bound,
    /// never a literal id the case did not create.
    pub fn drops_bound_commit(&self) -> bool {
        match self {
            Self::Control(ControlStep {
                write:
                    ControlWrite::Drop {
                        graph_commit_id, ..
                    },
                ..
            }) => bound_operand(graph_commit_id).is_some(),
            _ => false,
        }
    }

    pub fn operation_kind(&self) -> StepKind {
        match self {
            Self::Query(_) => StepKind::Query,
            Self::Mutate(_) => StepKind::Mutate,
            Self::Load(_) => StepKind::Load,
            Self::Control(step) => match &step.write {
                ControlWrite::Create { .. } => StepKind::BranchCreate,
                ControlWrite::Delete { .. } => StepKind::BranchDelete,
                ControlWrite::Merge { .. } => StepKind::BranchMerge,
                ControlWrite::Publish { .. } => StepKind::CommitPublish,
                ControlWrite::Drop { .. } => StepKind::CommitDrop,
                ControlWrite::Load { .. } => StepKind::Load,
            },
            Self::List(_) => StepKind::BranchList,
            Self::Settings(_) => StepKind::Settings,
            Self::Show(_) => StepKind::Show,
            Self::BranchRead(_) => StepKind::BranchRead,
            Self::Restart { .. } => StepKind::Restart,
            Self::Optimize { .. } => StepKind::Optimize,
            Self::Concurrent(_) => StepKind::Concurrent,
            Self::ApplySchema(_) => StepKind::ApplySchema,
        }
    }
}

#[cfg(test)]
mod tests;
