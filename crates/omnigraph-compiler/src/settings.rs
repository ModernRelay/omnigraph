//! Session settings: the one definition of every setting a GQ file can
//! `set`, `reset` or `show`, the typed value struct a session carries, and
//! the reader of the process environment the two process doors call once.
//!
//! [`DEFINITIONS`] is the list; [`SettingId`] has one variant and
//! [`SessionSettings`] one field per row, and the unit tests hold the three
//! equal in both directions. [`SessionSettings`] carries one further field,
//! `traversal`, which no row names: it is a harness knob reached only through
//! [`SessionSettings::with_traversal`]. Scope is not checked here: whether a `process`
//! setting may be set depends on the door, so the door calls
//! [`SettingId::refuse_from_request`].

use std::fmt;

use serde::{Deserialize, Serialize};

/// The legal values of a setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingKind {
    /// One of the listed identifiers, in GQ spelling.
    Enum(&'static [&'static str]),
    /// An integer from `min` up to `max` inclusive; `None` is unbounded.
    Integer { min: i64, max: Option<i64> },
    /// Any text, in identifier, string or integer spelling.
    Text,
}

/// Who may set a setting: any caller (`request`), or only the process that
/// hosts the engine (`process`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingScope {
    Request,
    Process,
}

impl SettingScope {
    pub fn as_str(self) -> &'static str {
        match self {
            SettingScope::Request => "request",
            SettingScope::Process => "process",
        }
    }
}

/// When a setting's value is read: for each operation, or once when the
/// process starts. A start-only setting is the process's own configuration: a
/// per-command value would show in `show` without ever being in force, so
/// every per-command door refuses it ([`SettingId::refuse_per_command`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadAt {
    Operation,
    Start,
}

impl ReadAt {
    pub fn as_str(self) -> &'static str {
        match self {
            ReadAt::Operation => "operation",
            ReadAt::Start => "start",
        }
    }
}

/// One row of the settings definition.
#[derive(Debug)]
pub struct SettingSpec {
    pub name: &'static str,
    pub kind: SettingKind,
    /// The default in GQ spelling, the `default` column of `show`.
    pub default: &'static str,
    pub scope: SettingScope,
    /// When the value is read; the one place that says so.
    pub read: ReadAt,
    /// The environment variable the process doors read the default from.
    pub env: &'static str,
    /// What the setting chooses, the sentence the user docs table and the
    /// OpenAPI schema print.
    pub doc: &'static str,
}

pub const DEFINITIONS: &[SettingSpec] = &[
    SettingSpec {
        name: "rrf_plan",
        kind: SettingKind::Enum(&["auto", "force_prefilter", "force_postfilter"]),
        default: "auto",
        scope: SettingScope::Process,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_RRF_PLAN",
        doc: "the prefilter gate of a traversal-constrained `nearest`, an `rrf` arm included: decide by size, or force one plan, for diagnosis",
    },
    SettingSpec {
        name: "merge_lineage",
        kind: SettingKind::Enum(&["off", "on", "verify"]),
        default: "on",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_MERGE_LINEAGE",
        doc: "how a merge finds the entities it classifies: the full-scan walk, the lineage path, or both compared",
    },
    SettingSpec {
        name: "change_lineage",
        kind: SettingKind::Enum(&["off", "on", "verify"]),
        default: "on",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_CHANGE_LINEAGE",
        doc: "how a graph diff or commit page finds the entities it compares across a window with no adjacent transaction: the exact ordered merge of both versions, the entities paired by stable identity, or both compared",
    },
    SettingSpec {
        name: "ann_nprobes",
        kind: SettingKind::Integer { min: 0, max: None },
        default: "20",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_ANN_NPROBES",
        doc: "the partition cap per index delta of a `nearest` scan; `0` is no cap",
    },
    SettingSpec {
        name: "cpu_threads",
        kind: SettingKind::Integer {
            min: 0,
            max: Some(1024),
        },
        default: "0",
        scope: SettingScope::Process,
        read: ReadAt::Start,
        env: "OMNIGRAPH_CPU_THREADS",
        doc: "the process CPU budget: the thread count the Tokio runtime, Lance compute, Rayon, scan partitions and the maintenance and load widths are sized from; `0` sets no budget and every pool keeps its own default; read once when the process starts; admission is `compute_inflight_max`",
    },
    SettingSpec {
        name: "compute_inflight_max",
        kind: SettingKind::Integer {
            min: 0,
            max: Some(4096),
        },
        default: "0",
        scope: SettingScope::Process,
        read: ReadAt::Start,
        env: "OMNIGRAPH_COMPUTE_INFLIGHT_MAX",
        doc: "the compute weight a server holds at once, in cores claimed: a read query, mutation, load or merge claims one, an `optimize` the cores one heavy step can use, an `export` one; one more is refused with 429 and, for bulk work, after a bounded wait; `0` is unlimited; read once when the server starts; a claim and not a measurement of cores, and not per actor",
    },
    SettingSpec {
        name: "bulk_compute_max",
        kind: SettingKind::Integer {
            min: 0,
            max: Some(4096),
        },
        default: "0",
        scope: SettingScope::Process,
        read: ReadAt::Start,
        env: "OMNIGRAPH_BULK_COMPUTE_MAX",
        doc: "the most compute weight, in cores claimed, that bulk operations (`optimize` and the index builds it runs, `export`, `changes baseline`) hold at once, so read queries, mutations, loads and merges keep the rest of `compute_inflight_max`; `0` is the derived share: half of `compute_inflight_max` rounded down (so a budget of one admits no bulk operation until this is set), and no limit while `compute_inflight_max` is `0`; read once when the server starts",
    },
    SettingSpec {
        name: "stage_write_concurrency",
        kind: SettingKind::Integer {
            min: 1,
            max: Some(64),
        },
        default: "8",
        scope: SettingScope::Process,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_LOAD_CONCURRENCY",
        doc: "the width of the staged-write fan-out for `load` and `mutate`: tables staged at once, and in one `load csv` overwrite the Lance writers and the streams that parse the source (one per 8 MiB of it, at most this many)",
    },
    SettingSpec {
        name: "traversal_work_limit",
        kind: SettingKind::Integer {
            min: 1,
            max: Some(i64::MAX),
        },
        default: "1000000",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_TRAVERSAL_WORK_LIMIT",
        doc: "the finite work budget shared by edge selections in one query; exhaustion terminates the query with an error",
    },
    SettingSpec {
        name: "read_work_limit",
        kind: SettingKind::Integer {
            min: 1,
            max: Some(i64::MAX),
        },
        default: "100000000",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_READ_WORK_LIMIT",
        doc: "how much work one read may do: the results its expansions and joins produce, the pairs a product forms, the neighbors a hop range examines, every traversal together, and the tokens and term comparisons of its exact lexical scans; exhaustion fails the read with an error naming it, never a partial result",
    },
    SettingSpec {
        name: "plan_budget_limit",
        kind: SettingKind::Integer {
            min: 1,
            max: Some(i64::MAX),
        },
        default: "65536",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_PLAN_BUDGET_LIMIT",
        doc: "the largest plan budget a declaration may declare with `@budget(plan = n)`, the work units its compile and plan may charge; a declaration declaring more is refused (`T89`) before it is compiled, never clamped",
    },
    SettingSpec {
        name: "write_max_bytes",
        kind: SettingKind::Integer { min: 1, max: None },
        default: "33554432",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_WRITE_MAX_BYTES",
        doc: "the byte allowance for bounded writes by mutate, load and branch merge; entity data and materialized Blob payloads each have this independent allowance; lowering it preserves the existing per-type, per-operation and per-chunk scopes; a value raised above the default is held in memory as one typed batch at commit",
    },
    SettingSpec {
        name: "load_source_max_bytes",
        kind: SettingKind::Integer { min: 1, max: None },
        default: "33554432",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_LOAD_SOURCE_MAX_BYTES",
        doc: "the largest source one load reads: a `load csv` object, checked before any payload byte is fetched, and a JSONL source (a file, a request body or an inline `data` string), checked from its length before it is read or parsed, at every door; a served load is additionally bounded by the server's workload admission",
    },
    SettingSpec {
        name: "query_memory_bytes",
        kind: SettingKind::Integer { min: 1, max: None },
        default: "157286400",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_QUERY_MEMORY_BYTES",
        doc: "the memory pool one read query runs under, and the allowance one load statement's retained read-reuse buffers are admitted against; tracked work past it is refused, and a raised value is memory one query or load may hold",
    },
    SettingSpec {
        name: "history_release_bytes",
        kind: SettingKind::Integer {
            min: 1024,
            max: Some(262_144),
        },
        default: "262144",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_HISTORY_RELEASE_BYTES",
        doc: "the byte budget of a branch's buffer of unreleased commits; a mutate, load or branch merge of this session whose buffer and head reach it closes a history block and the publish after it writes the block under `__history`; query results never change, only where settled commits are stored and how many requests a publish makes",
    },
    SettingSpec {
        name: "explain_dump_dir",
        kind: SettingKind::Text,
        default: "",
        scope: SettingScope::Process,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_EXPLAIN_DUMP_DIR",
        doc: "the directory each finished explain document is written into, one `<operation>_<logical_hash>.explain.json` per planned operation; empty disables the write",
    },
];

/// One variant per [`DEFINITIONS`] row, in the table's order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SettingId {
    RrfPlan,
    MergeLineage,
    ChangeLineage,
    AnnNprobes,
    CpuThreads,
    ComputeInflightMax,
    BulkComputeMax,
    StageWriteConcurrency,
    TraversalWorkLimit,
    ReadWorkLimit,
    PlanBudgetLimit,
    WriteMaxBytes,
    LoadSourceMaxBytes,
    QueryMemoryBytes,
    HistoryReleaseBytes,
    ExplainDumpDir,
}

impl SettingId {
    /// Every setting, in definition order.
    pub const ALL: [SettingId; DEFINITIONS.len()] = [
        SettingId::RrfPlan,
        SettingId::MergeLineage,
        SettingId::ChangeLineage,
        SettingId::AnnNprobes,
        SettingId::CpuThreads,
        SettingId::ComputeInflightMax,
        SettingId::BulkComputeMax,
        SettingId::StageWriteConcurrency,
        SettingId::TraversalWorkLimit,
        SettingId::ReadWorkLimit,
        SettingId::PlanBudgetLimit,
        SettingId::WriteMaxBytes,
        SettingId::LoadSourceMaxBytes,
        SettingId::QueryMemoryBytes,
        SettingId::HistoryReleaseBytes,
        SettingId::ExplainDumpDir,
    ];

    /// The setting a name denotes.
    ///
    /// # Errors
    ///
    /// [`SessionSettingsError::UnknownSetting`] for a name outside the
    /// definition.
    pub fn parse(name: &str) -> Result<SettingId, SessionSettingsError> {
        SettingId::ALL
            .into_iter()
            .find(|id| id.name() == name)
            .ok_or_else(|| SessionSettingsError::UnknownSetting {
                name: name.to_string(),
            })
    }

    pub fn spec(self) -> &'static SettingSpec {
        &DEFINITIONS[self as usize]
    }

    pub fn name(self) -> &'static str {
        self.spec().name
    }

    pub fn scope(self) -> SettingScope {
        self.spec().scope
    }

    /// The `process` scope rule: a remote caller may set only a `request`
    /// setting.
    ///
    /// # Errors
    ///
    /// [`SessionSettingsError::ProcessScope`] for a `process` setting.
    pub fn refuse_from_request(self) -> Result<(), SessionSettingsError> {
        match self.scope() {
            SettingScope::Request => Ok(()),
            SettingScope::Process => Err(SessionSettingsError::ProcessScope { setting: self }),
        }
    }

    /// The `read` rule: a setting read only when the process starts may be
    /// given by the environment, never per command. The one check every
    /// per-command door applies: a `set` line, a `--set` flag, a request, a
    /// session.
    ///
    /// # Errors
    ///
    /// [`SessionSettingsError::ReadAtStart`] for a start-only setting.
    pub fn refuse_per_command(self) -> Result<(), SessionSettingsError> {
        match self.spec().read {
            ReadAt::Operation => Ok(()),
            ReadAt::Start => Err(SessionSettingsError::ReadAtStart { setting: self }),
        }
    }

    /// The pair a `name=value` spelling denotes, the name resolved and the
    /// value validated against the row before either is returned: the one
    /// door a `--set` flag or a `set=` query parameter goes through.
    ///
    /// # Errors
    ///
    /// An unknown name, a value of the wrong kind, an unknown enum value or an
    /// integer outside its range.
    pub fn parse_assignment(
        name: &str,
        value: &str,
    ) -> Result<(SettingId, SettingValue), SessionSettingsError> {
        let id = SettingId::parse(name)?;
        id.refuse_per_command()?;
        let value = SettingValue::from_spelling(value);
        SessionSettings::default().set(id, &value)?;
        Ok((id, value))
    }
}

/// The value after `=` in a `set` line: a bare integer, a bare identifier,
/// or a string literal. The definition's kind decides which is legal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettingValue {
    Integer(i64),
    Ident(String),
    Str(String),
}

impl SettingValue {
    /// The value a `--set name=value` flag or an environment variable spells,
    /// the text trimmed first: a digit run under an optional `-` or `+` sign
    /// is an integer, a quoted text is a string, anything else an identifier.
    /// A digit run too large for `i64` stays a string, which the integer rows
    /// refuse as out of range so the message names the spelling.
    pub fn from_spelling(text: &str) -> SettingValue {
        let text = text.trim();
        if let Some(inner) = text
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
        {
            return SettingValue::Str(inner.to_string());
        }
        if is_digit_run(text) {
            if let Ok(value) = text.parse::<i64>() {
                return SettingValue::Integer(value);
            }
            return SettingValue::Str(text.to_string());
        }
        SettingValue::Ident(text.to_string())
    }

    fn kind_word(&self) -> &'static str {
        match self {
            SettingValue::Integer(_) => "an integer",
            SettingValue::Ident(_) => "an identifier",
            SettingValue::Str(_) => "a string",
        }
    }
}

impl fmt::Display for SettingValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SettingValue::Integer(value) => write!(f, "{value}"),
            SettingValue::Ident(text) | SettingValue::Str(text) => f.write_str(text),
        }
    }
}

/// Which multi-hop traversal path an Expand runs. No definition row names it:
/// see [`SessionSettings::with_traversal`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Traversal {
    Auto,
    Indexed,
    Csr,
}

/// `rrf_plan`: the prefilter gate of a traversal-constrained `nearest`, an
/// `rrf` arm included.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RrfPlan {
    Auto,
    ForcePrefilter,
    ForcePostfilter,
}

/// `merge_lineage`: how a merge finds its candidate rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeLineage {
    Off,
    On,
    Verify,
}

macro_rules! enum_spelling {
    ($ty:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        impl $ty {
            pub fn as_str(self) -> &'static str {
                match self {
                    $($ty::$variant => $text,)+
                }
            }

            pub fn from_spelling(text: &str) -> Option<Self> {
                match text {
                    $($text => Some($ty::$variant),)+
                    _ => None,
                }
            }
        }
    };
}

enum_spelling!(Traversal { Auto => "auto", Indexed => "indexed", Csr => "csr" });
enum_spelling!(RrfPlan { Auto => "auto", ForcePrefilter => "force_prefilter", ForcePostfilter => "force_postfilter" });
enum_spelling!(MergeLineage { Off => "off", On => "on", Verify => "verify" });

/// `change_lineage`: how a change read finds the rows it compares across a
/// window with no adjacent transaction. `Off` is the exact ordered merge of
/// both pinned versions; `On` pairs the live rows by stable row id and skips
/// the pairs whose version stamps are equal; `Verify` runs both and refuses
/// a page on which they disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeLineage {
    Off,
    On,
    Verify,
}

enum_spelling!(ChangeLineage { Off => "off", On => "on", Verify => "verify" });

/// Where a setting's current value came from, the `source` column of `show`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Default,
    Env,
    Request,
    File,
}

impl Source {
    pub fn as_str(self) -> &'static str {
        match self {
            Source::Default => "default",
            Source::Env => "env",
            Source::Request => "request",
            Source::File => "file",
        }
    }
}

/// One [`Source`] per definition row, indexed by `SettingId as usize`.
pub type Sources = [Source; DEFINITIONS.len()];

/// The refusal of a stored `.gq` source whose file opens with a settings
/// prefix: a stored query runs under the process defaults.
pub const STORED_QUERY_CARRIES_NO_SETTINGS: &str =
    "a stored query carries no settings; it runs under the process defaults";

/// Every setting's value, validated against [`DEFINITIONS`] by every
/// constructor and mutator, so no field ever holds a value outside its row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSettings {
    traversal: Traversal,
    rrf_plan: RrfPlan,
    merge_lineage: MergeLineage,
    change_lineage: ChangeLineage,
    ann_nprobes: Option<usize>,
    cpu_threads: Option<std::num::NonZeroUsize>,
    compute_inflight_max: Option<std::num::NonZeroU32>,
    bulk_compute_max: Option<std::num::NonZeroU32>,
    stage_write_concurrency: usize,
    traversal_work_limit: u64,
    read_work_limit: u64,
    plan_budget_limit: u64,
    write_max_bytes: u64,
    load_source_max_bytes: u64,
    query_memory_bytes: u64,
    history_release_bytes: usize,
    explain_dump_dir: String,
}

impl Default for SessionSettings {
    /// The definition's defaults; `merge_lineage` and `change_lineage` are
    /// `verify` in a debug build, `on` otherwise.
    fn default() -> Self {
        let mut settings = SessionSettings {
            traversal: Traversal::Auto,
            rrf_plan: RrfPlan::Auto,
            merge_lineage: MergeLineage::On,
            change_lineage: ChangeLineage::On,
            ann_nprobes: None,
            cpu_threads: None,
            compute_inflight_max: None,
            bulk_compute_max: None,
            stage_write_concurrency: 1,
            traversal_work_limit: 1,
            read_work_limit: 1,
            plan_budget_limit: 1,
            write_max_bytes: 1,
            load_source_max_bytes: 1,
            query_memory_bytes: 1,
            history_release_bytes: 1024,
            explain_dump_dir: String::new(),
        };
        for id in SettingId::ALL {
            settings
                .set(id, &SettingValue::from_spelling(id.spec().default))
                .expect("invariant: every DEFINITIONS default parses under its own row");
        }
        if cfg!(debug_assertions) {
            settings.merge_lineage = MergeLineage::Verify;
            settings.change_lineage = ChangeLineage::Verify;
        }
        settings
    }
}

impl SessionSettings {
    /// The defaults, then each `(name, value)` pair in GQ spelling.
    ///
    /// # Errors
    ///
    /// The first pair the definition refuses.
    pub fn try_from_values(values: &[(&str, &str)]) -> Result<Self, SessionSettingsError> {
        values
            .iter()
            .try_fold(SessionSettings::default(), |settings, (name, value)| {
                settings.with(name, value)
            })
    }

    /// Checked builder: `SessionSettings::default().with("merge_lineage", "off")?`.
    ///
    /// # Errors
    ///
    /// An unknown name, a value of the wrong kind, an unknown enum value or an
    /// integer outside its range.
    pub fn with(mut self, name: &str, value: &str) -> Result<Self, SessionSettingsError> {
        let (id, value) = SettingId::parse_assignment(name, value)?;
        self.set(id, &value)?;
        Ok(self)
    }

    /// Assign one setting.
    ///
    /// # Errors
    ///
    /// A value of the wrong kind, an unknown enum value or an integer outside
    /// its range; `self` is unchanged then.
    pub fn set(&mut self, id: SettingId, value: &SettingValue) -> Result<(), SessionSettingsError> {
        match id {
            SettingId::RrfPlan => self.rrf_plan = parse_enum(id, value, RrfPlan::from_spelling)?,
            SettingId::MergeLineage => {
                self.merge_lineage = parse_enum(id, value, MergeLineage::from_spelling)?
            }
            SettingId::ChangeLineage => {
                self.change_lineage = parse_enum(id, value, ChangeLineage::from_spelling)?
            }
            SettingId::AnnNprobes => {
                let probes = parse_integer(id, value)?;
                self.ann_nprobes = usize::try_from(probes).ok().filter(|probes| *probes > 0);
            }
            SettingId::CpuThreads => {
                let threads = parse_integer(id, value)?;
                self.cpu_threads = usize::try_from(threads)
                    .ok()
                    .and_then(std::num::NonZeroUsize::new);
            }
            SettingId::ComputeInflightMax => {
                let cap = parse_integer(id, value)?;
                self.compute_inflight_max =
                    u32::try_from(cap).ok().and_then(std::num::NonZeroU32::new);
            }
            SettingId::BulkComputeMax => {
                let cap = parse_integer(id, value)?;
                self.bulk_compute_max = u32::try_from(cap).ok().and_then(std::num::NonZeroU32::new);
            }
            SettingId::TraversalWorkLimit => {
                self.traversal_work_limit = u64::try_from(parse_integer(id, value)?)
                    .expect("invariant: the row's range is 1..=i64::MAX");
            }
            SettingId::ReadWorkLimit => {
                self.read_work_limit = u64::try_from(parse_integer(id, value)?)
                    .expect("invariant: the row's range is 1..=i64::MAX");
            }
            SettingId::PlanBudgetLimit => {
                self.plan_budget_limit = u64::try_from(parse_integer(id, value)?)
                    .expect("invariant: the row's range is 1..=i64::MAX");
            }
            SettingId::StageWriteConcurrency => {
                let width = parse_integer(id, value)?;
                self.stage_write_concurrency =
                    usize::try_from(width).expect("invariant: the row's range is 1..=64");
            }
            SettingId::WriteMaxBytes => {
                self.write_max_bytes = u64::try_from(parse_integer(id, value)?)
                    .expect("invariant: the row's range is 1..=i64::MAX");
            }
            SettingId::LoadSourceMaxBytes => {
                self.load_source_max_bytes = u64::try_from(parse_integer(id, value)?)
                    .expect("invariant: the row's range is 1..=i64::MAX");
            }
            SettingId::QueryMemoryBytes => {
                self.query_memory_bytes = u64::try_from(parse_integer(id, value)?)
                    .expect("invariant: the row's range is 1..=i64::MAX");
            }
            SettingId::HistoryReleaseBytes => {
                self.history_release_bytes = usize::try_from(parse_integer(id, value)?)
                    .expect("invariant: the row's range is 1024..=262144");
            }
            SettingId::ExplainDumpDir => self.explain_dump_dir = value.to_string(),
        }
        Ok(())
    }

    /// Take one setting's typed value from `from`, no spelling in between:
    /// the field the row names, and no other field.
    pub fn copy_field(&mut self, from: &SessionSettings, id: SettingId) {
        match id {
            SettingId::RrfPlan => self.rrf_plan = from.rrf_plan,
            SettingId::MergeLineage => self.merge_lineage = from.merge_lineage,
            SettingId::ChangeLineage => self.change_lineage = from.change_lineage,
            SettingId::AnnNprobes => self.ann_nprobes = from.ann_nprobes,
            SettingId::CpuThreads => self.cpu_threads = from.cpu_threads,
            SettingId::ComputeInflightMax => self.compute_inflight_max = from.compute_inflight_max,
            SettingId::BulkComputeMax => self.bulk_compute_max = from.bulk_compute_max,
            SettingId::TraversalWorkLimit => self.traversal_work_limit = from.traversal_work_limit,
            SettingId::ReadWorkLimit => self.read_work_limit = from.read_work_limit,
            SettingId::PlanBudgetLimit => self.plan_budget_limit = from.plan_budget_limit,
            SettingId::StageWriteConcurrency => {
                self.stage_write_concurrency = from.stage_write_concurrency;
            }
            SettingId::WriteMaxBytes => self.write_max_bytes = from.write_max_bytes,
            SettingId::LoadSourceMaxBytes => {
                self.load_source_max_bytes = from.load_source_max_bytes;
            }
            SettingId::QueryMemoryBytes => {
                self.query_memory_bytes = from.query_memory_bytes;
            }
            SettingId::HistoryReleaseBytes => {
                self.history_release_bytes = from.history_release_bytes;
            }
            SettingId::ExplainDumpDir => {
                self.explain_dump_dir = from.explain_dump_dir.clone();
            }
        }
    }

    /// The current value in GQ spelling, the `value` column of `show`.
    pub fn get(&self, id: SettingId) -> String {
        match id {
            SettingId::RrfPlan => self.rrf_plan.as_str().to_string(),
            SettingId::MergeLineage => self.merge_lineage.as_str().to_string(),
            SettingId::ChangeLineage => self.change_lineage.as_str().to_string(),
            SettingId::AnnNprobes => self.ann_nprobes.unwrap_or(0).to_string(),
            SettingId::CpuThreads => self.cpu_threads.map_or(0, |n| n.get()).to_string(),
            SettingId::ComputeInflightMax => {
                self.compute_inflight_max.map_or(0, |n| n.get()).to_string()
            }
            SettingId::BulkComputeMax => self.bulk_compute_max.map_or(0, |n| n.get()).to_string(),
            SettingId::StageWriteConcurrency => self.stage_write_concurrency.to_string(),
            SettingId::TraversalWorkLimit => self.traversal_work_limit.to_string(),
            SettingId::ReadWorkLimit => self.read_work_limit.to_string(),
            SettingId::PlanBudgetLimit => self.plan_budget_limit.to_string(),
            SettingId::WriteMaxBytes => self.write_max_bytes.to_string(),
            SettingId::LoadSourceMaxBytes => self.load_source_max_bytes.to_string(),
            SettingId::QueryMemoryBytes => self.query_memory_bytes.to_string(),
            SettingId::HistoryReleaseBytes => self.history_release_bytes.to_string(),
            SettingId::ExplainDumpDir => self.explain_dump_dir.clone(),
        }
    }

    /// The `show` row of one setting under the source the session recorded.
    pub fn row(&self, id: SettingId, source: Source) -> SettingRow {
        let spec = id.spec();
        SettingRow {
            name: spec.name,
            value: self.get(id),
            default: spec.default,
            source,
            scope: spec.scope,
        }
    }

    /// A harness knob, not a definition row: no name, no `set`/`show`, no
    /// environment variable. Tests, DST and the GQT `# traversal:` header pin
    /// choose the expand path with it.
    pub fn with_traversal(mut self, traversal: Traversal) -> Self {
        self.traversal = traversal;
        self
    }

    pub fn traversal(&self) -> Traversal {
        self.traversal
    }

    pub fn rrf_plan(&self) -> RrfPlan {
        self.rrf_plan
    }

    pub fn merge_lineage(&self) -> MergeLineage {
        self.merge_lineage
    }

    pub fn change_lineage(&self) -> ChangeLineage {
        self.change_lineage
    }

    /// The probe cap; `None` is no cap (spelled `0`).
    pub fn ann_nprobes(&self) -> Option<usize> {
        self.ann_nprobes
    }

    /// Compute operations a server runs at once; `None` is unlimited (spelled
    /// `0`).
    pub fn compute_inflight_max(&self) -> Option<std::num::NonZeroU32> {
        self.compute_inflight_max
    }

    /// The `bulk_compute_max` setting; `None` is the derived share.
    pub fn bulk_compute_max(&self) -> Option<std::num::NonZeroU32> {
        self.bulk_compute_max
    }

    /// The process CPU budget; `None` is no budget (spelled `0`).
    pub fn cpu_threads(&self) -> Option<std::num::NonZeroUsize> {
        self.cpu_threads
    }

    pub fn traversal_work_limit(&self) -> u64 {
        self.traversal_work_limit
    }

    /// The rows one read's expansions may produce, all together.
    pub fn read_work_limit(&self) -> u64 {
        self.read_work_limit
    }

    /// The largest plan budget a declaration may declare,
    /// `@budget(plan = n)`; one declaring more is refused before it is
    /// compiled.
    pub fn plan_budget_limit(&self) -> u64 {
        self.plan_budget_limit
    }

    pub fn stage_write_concurrency(&self) -> usize {
        self.stage_write_concurrency
    }

    /// The independent row-data and Blob-payload allowances for bounded writes.
    pub fn write_max_bytes(&self) -> u64 {
        self.write_max_bytes
    }

    /// The largest object one `load csv` statement reads, checked before any
    /// payload byte is fetched.
    pub fn load_source_max_bytes(&self) -> u64 {
        self.load_source_max_bytes
    }

    /// The memory pool one read query runs under; tracked work past it is
    /// refused.
    pub fn query_memory_bytes(&self) -> u64 {
        self.query_memory_bytes
    }

    /// The byte budget of a branch's buffer of unreleased commits for this
    /// session's publishes; the default is the production budget and the
    /// ceiling, so a session may only lower it.
    pub fn history_release_bytes(&self) -> usize {
        self.history_release_bytes
    }

    /// The directory each finished explain document is written into; `None`
    /// when unset.
    pub fn explain_dump_dir(&self) -> Option<&str> {
        (!self.explain_dump_dir.is_empty()).then_some(self.explain_dump_dir.as_str())
    }
}

fn parse_enum<T>(
    id: SettingId,
    value: &SettingValue,
    from_spelling: fn(&str) -> Option<T>,
) -> Result<T, SessionSettingsError> {
    let spelled = match value {
        SettingValue::Ident(text) | SettingValue::Str(text) => from_spelling(text),
        SettingValue::Integer(_) => None,
    };
    spelled.ok_or_else(|| SessionSettingsError::UnknownValue {
        setting: id,
        value: value.to_string(),
    })
}

/// A digit run under an optional `-` or `+` sign, the shape
/// [`SettingValue::from_spelling`] reads as an integer attempt.
fn is_digit_run(text: &str) -> bool {
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

fn parse_integer(id: SettingId, value: &SettingValue) -> Result<i64, SessionSettingsError> {
    let SettingKind::Integer { min, max } = id.spec().kind else {
        unreachable!("parse_integer is called for the integer rows only")
    };
    let SettingValue::Integer(number) = value else {
        return Err(match value {
            SettingValue::Str(text) if is_digit_run(text) && text.parse::<i64>().is_err() => {
                SessionSettingsError::OutOfRange {
                    setting: id,
                    got: text.clone(),
                }
            }
            _ => SessionSettingsError::WrongKind {
                setting: id,
                got: value.kind_word(),
                spelling: value.to_string(),
            },
        });
    };
    if *number < min || max.is_some_and(|max| *number > max) {
        return Err(SessionSettingsError::OutOfRange {
            setting: id,
            got: number.to_string(),
        });
    }
    Ok(*number)
}

/// One row of `show`: `name`, `value`, `default`, `source`, `scope`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingRow {
    pub name: &'static str,
    pub value: String,
    pub default: &'static str,
    pub source: Source,
    pub scope: SettingScope,
}

impl SettingRow {
    /// The five column names, in row order.
    pub const COLUMNS: [&'static str; 5] = ["name", "value", "default", "source", "scope"];
}

/// The process defaults: every row's environment variable read once, an
/// unset or empty variable leaving the definition's default.
///
/// # Errors
///
/// The first variable holding a value its row refuses, or one that is not
/// valid Unicode, named in the message.
pub fn from_env() -> Result<(SessionSettings, Sources), SessionSettingsError> {
    for id in SettingId::ALL {
        let variable = id.spec().env;
        if let Err(std::env::VarError::NotUnicode(_)) = std::env::var(variable) {
            return Err(SessionSettingsError::Environment {
                variable,
                message: "value is not valid Unicode".to_string(),
            });
        }
    }
    from_env_with(|variable| std::env::var(variable).ok())
}

/// [`from_env`] over a caller-supplied lookup, so a test or an embedded host
/// seeds the process defaults without touching the process environment.
///
/// # Errors
///
/// As [`from_env`].
pub fn from_env_with(
    mut lookup: impl FnMut(&'static str) -> Option<String>,
) -> Result<(SessionSettings, Sources), SessionSettingsError> {
    for removed in REMOVED_SETTINGS {
        if lookup(removed.env).is_some_and(|raw| !raw.trim().is_empty()) {
            return Err(SessionSettingsError::Environment {
                variable: removed.env,
                message: format!(
                    "unknown setting `{}`; it was removed ({}), so delete the variable",
                    removed.name, removed.why
                ),
            });
        }
    }
    let mut settings = SessionSettings::default();
    let mut sources = [Source::Default; DEFINITIONS.len()];
    for id in SettingId::ALL {
        let spec = id.spec();
        let Some(raw) = lookup(spec.env) else {
            continue;
        };
        let text = raw.trim();
        if text.is_empty() {
            continue;
        }
        settings
            .set(id, &SettingValue::from_spelling(text))
            .map_err(|error| SessionSettingsError::Environment {
                variable: spec.env,
                message: error.to_string(),
            })?;
        sources[id as usize] = Source::Env;
    }
    Ok((settings, sources))
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SessionSettingsError {
    #[error(
        "unknown setting `{name}`; {}expected one of {}",
        removed_note(name),
        setting_names()
    )]
    UnknownSetting { name: String },
    #[error("unknown value `{value}` for setting `{}`; expected one of {}", setting.name(), enum_values(*setting))]
    UnknownValue { setting: SettingId, value: String },
    #[error("setting `{}` takes {}, got {got} `{spelling}`", setting.name(), integer_range(*setting))]
    WrongKind {
        setting: SettingId,
        got: &'static str,
        spelling: String,
    },
    #[error("setting `{}` takes {}, got {got}", setting.name(), integer_range(*setting))]
    OutOfRange { setting: SettingId, got: String },
    #[error(
        "setting `{}` is a process setting; it is read from the server's environment, not from a request",
        setting.name()
    )]
    ProcessScope { setting: SettingId },
    #[error(
        "setting `{}` is read once when the process starts; set `{}` in its environment and restart, it cannot be set per command",
        setting.name(), setting.spec().env
    )]
    ReadAtStart { setting: SettingId },
    #[error("{variable}: {message}")]
    Environment {
        variable: &'static str,
        message: String,
    },
}

/// A setting a release removed: its name, its environment variable and why
/// it went. Each is refused as an unknown setting, whose fix deletes it.
pub const REMOVED_SETTINGS: &[RemovedSetting] = &[RemovedSetting {
    name: "engine",
    env: "OMNIGRAPH_ENGINE",
    why: "every read runs from its plan, and `v2` was its one value",
}];

/// One row of [`REMOVED_SETTINGS`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemovedSetting {
    pub name: &'static str,
    pub env: &'static str,
    pub why: &'static str,
}

/// The removed setting a name denotes, if any.
pub fn removed_setting(name: &str) -> Option<&'static RemovedSetting> {
    REMOVED_SETTINGS.iter().find(|removed| removed.name == name)
}

fn removed_note(name: &str) -> String {
    removed_setting(name)
        .map(|removed| format!("it was removed ({}), so delete it; ", removed.why))
        .unwrap_or_default()
}

fn setting_names() -> String {
    DEFINITIONS
        .iter()
        .map(|spec| spec.name)
        .collect::<Vec<_>>()
        .join(", ")
}

fn enum_values(id: SettingId) -> String {
    match id.spec().kind {
        SettingKind::Enum(values) => values.join(", "),
        SettingKind::Integer { .. } | SettingKind::Text => integer_range(id),
    }
}

fn integer_range(id: SettingId) -> String {
    match id.spec().kind {
        SettingKind::Integer {
            min,
            max: Some(max),
        } => format!("an integer in {min}..={max}"),
        SettingKind::Integer { min, max: None } => format!("an integer of at least {min}"),
        SettingKind::Enum(values) => format!("one of {}", values.join(", ")),
        SettingKind::Text => "a text value".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn traversal_work_budget_is_positive_and_finite_issue_659() {
        let defaults = SessionSettings::default();
        assert_eq!(defaults.traversal_work_limit(), 1_000_000);
        for value in ["0", "-1", "9223372036854775808"] {
            assert!(
                defaults
                    .clone()
                    .with("traversal_work_limit", value)
                    .is_err()
            );
        }
        let upper = defaults
            .clone()
            .with("traversal_work_limit", "9223372036854775807")
            .unwrap();
        assert_eq!(
            upper.traversal_work_limit(),
            u64::try_from(i64::MAX).unwrap()
        );
        SettingId::TraversalWorkLimit.refuse_from_request().unwrap();
        let mut copied = defaults;
        copied.copy_field(&upper, SettingId::TraversalWorkLimit);
        assert_eq!(copied, upper);
    }

    #[test]
    fn write_max_bytes_row_bounds_and_environment() {
        let id = SettingId::parse("write_max_bytes").unwrap();
        let defaults = SessionSettings::default();
        assert_eq!(defaults.get(id), "33554432");
        id.refuse_from_request().unwrap();
        for value in ["1", "4093", "33554432", "268435456"] {
            let changed = defaults.clone().with("write_max_bytes", value).unwrap();
            assert_eq!(changed.get(id), value);
            let mut copied = defaults.clone();
            copied.copy_field(&changed, id);
            assert_eq!(copied, changed);
        }
        for value in ["0", "-1", "9223372036854775808"] {
            let error = defaults.clone().with("write_max_bytes", value).unwrap_err();
            assert!(error.to_string().contains("an integer of at least 1"));
        }
        for value in ["many", "\"4093\""] {
            assert!(defaults.clone().with("write_max_bytes", value).is_err());
        }
        let (environment, sources) =
            from_env_with(|name| (name == "OMNIGRAPH_WRITE_MAX_BYTES").then(|| "4093".to_string()))
                .unwrap();
        assert_eq!(environment.get(id), "4093");
        assert_eq!(sources[id as usize], Source::Env);
        assert_eq!(
            environment
                .with("write_max_bytes", "33554432")
                .unwrap()
                .get(id),
            "33554432"
        );
        let error =
            from_env_with(|name| (name == "OMNIGRAPH_WRITE_MAX_BYTES").then(|| "0".to_string()))
                .unwrap_err();
        assert!(error.to_string().contains("OMNIGRAPH_WRITE_MAX_BYTES"));
    }

    #[test]
    fn load_source_max_bytes_row_bounds_and_environment() {
        let id = SettingId::parse("load_source_max_bytes").unwrap();
        let defaults = SessionSettings::default();
        assert_eq!(defaults.get(id), "33554432");
        assert_eq!(defaults.load_source_max_bytes(), 33_554_432);
        id.refuse_from_request().unwrap();
        for value in ["1", "4093", "33554432", "268435456"] {
            let changed = defaults
                .clone()
                .with("load_source_max_bytes", value)
                .unwrap();
            assert_eq!(changed.get(id), value);
            let mut copied = defaults.clone();
            copied.copy_field(&changed, id);
            assert_eq!(copied, changed);
        }
        for value in ["0", "-1", "9223372036854775808"] {
            let error = defaults
                .clone()
                .with("load_source_max_bytes", value)
                .unwrap_err();
            assert!(error.to_string().contains("an integer of at least 1"));
        }
        for value in ["many", "\"4093\""] {
            assert!(
                defaults
                    .clone()
                    .with("load_source_max_bytes", value)
                    .is_err()
            );
        }
        let (environment, sources) = from_env_with(|name| {
            (name == "OMNIGRAPH_LOAD_SOURCE_MAX_BYTES").then(|| "4093".to_string())
        })
        .unwrap();
        assert_eq!(environment.get(id), "4093");
        assert_eq!(sources[id as usize], Source::Env);
        let error = from_env_with(|name| {
            (name == "OMNIGRAPH_LOAD_SOURCE_MAX_BYTES").then(|| "0".to_string())
        })
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("OMNIGRAPH_LOAD_SOURCE_MAX_BYTES")
        );
    }

    #[test]
    fn query_memory_bytes_row_bounds_and_environment() {
        let id = SettingId::parse("query_memory_bytes").unwrap();
        let defaults = SessionSettings::default();
        assert_eq!(defaults.get(id), "157286400");
        assert_eq!(defaults.query_memory_bytes(), 157_286_400);
        id.refuse_from_request().unwrap();
        for value in ["1", "4093", "157286400", "1073741824"] {
            let changed = defaults.clone().with("query_memory_bytes", value).unwrap();
            assert_eq!(changed.get(id), value);
            let mut copied = defaults.clone();
            copied.copy_field(&changed, id);
            assert_eq!(copied, changed);
        }
        for value in ["0", "-1", "9223372036854775808"] {
            let error = defaults
                .clone()
                .with("query_memory_bytes", value)
                .unwrap_err();
            assert!(error.to_string().contains("an integer of at least 1"));
        }
        for value in ["many", "\"4093\""] {
            assert!(defaults.clone().with("query_memory_bytes", value).is_err());
        }
        let (environment, sources) = from_env_with(|name| {
            (name == "OMNIGRAPH_QUERY_MEMORY_BYTES").then(|| "4093".to_string())
        })
        .unwrap();
        assert_eq!(environment.get(id), "4093");
        assert_eq!(sources[id as usize], Source::Env);
        let error =
            from_env_with(|name| (name == "OMNIGRAPH_QUERY_MEMORY_BYTES").then(|| "0".to_string()))
                .unwrap_err();
        assert!(error.to_string().contains("OMNIGRAPH_QUERY_MEMORY_BYTES"));
    }

    /// The start-only rows are read from the environment, never per command:
    /// the environment path sets them, every per-command path refuses them.
    #[test]
    fn start_only_rows_come_from_the_environment_and_are_refused_per_command() {
        for (id, name, env, max) in [
            (
                SettingId::CpuThreads,
                "cpu_threads",
                "OMNIGRAPH_CPU_THREADS",
                1024,
            ),
            (
                SettingId::ComputeInflightMax,
                "compute_inflight_max",
                "OMNIGRAPH_COMPUTE_INFLIGHT_MAX",
                4096,
            ),
            (
                SettingId::BulkComputeMax,
                "bulk_compute_max",
                "OMNIGRAPH_BULK_COMPUTE_MAX",
                4096,
            ),
        ] {
            let spec = id.spec();
            assert_eq!(spec.scope, SettingScope::Process);
            assert_eq!(spec.read, ReadAt::Start);
            assert_eq!(spec.env, env);
            let defaults = SessionSettings::default();
            assert_eq!(defaults.get(id), "0", "0 is no budget, or unlimited");
            // The environment is how a value arrives, and `0` clears it.
            let (from_env, sources) =
                from_env_with(|variable| (variable == env).then(|| "4".to_string())).unwrap();
            assert_eq!(from_env.get(id), "4");
            assert_eq!(sources[id as usize], Source::Env);
            for bad in ["-1", "many"] {
                assert!(from_env_with(|v| (v == env).then(|| bad.to_string())).is_err());
            }
            let too_big = (max + 1).to_string();
            assert!(from_env_with(|v| (v == env).then(|| too_big.clone())).is_err());
            // Every per-command door refuses it with the same message.
            let refusal = SessionSettingsError::ReadAtStart { setting: id };
            assert_eq!(id.refuse_per_command().unwrap_err(), refusal);
            assert_eq!(
                SettingId::parse_assignment(name, "2").unwrap_err(),
                refusal,
                "the --set door"
            );
            assert!(
                refusal.to_string().contains(&format!(
                    "setting `{name}` is read once when the process starts; set `{env}`"
                )),
                "{refusal}"
            );
        }
        // Every other row is read for each operation.
        for id in SettingId::ALL {
            if !matches!(
                id,
                SettingId::CpuThreads | SettingId::ComputeInflightMax | SettingId::BulkComputeMax
            ) {
                assert_eq!(id.spec().read, ReadAt::Operation, "{}", id.name());
                id.refuse_per_command().unwrap();
            }
        }
    }

    #[test]
    fn explain_dump_dir_row_is_process_scoped_text() {
        let id = SettingId::parse("explain_dump_dir").unwrap();
        let defaults = SessionSettings::default();
        assert_eq!(defaults.get(id), "");
        assert_eq!(defaults.explain_dump_dir(), None);
        for value in ["/tmp/explains", "\"/tmp/with space\"", "7"] {
            let changed = defaults.clone().with("explain_dump_dir", value).unwrap();
            let text = value.trim_matches('"');
            assert_eq!(changed.get(id), text);
            assert_eq!(changed.explain_dump_dir(), Some(text));
            let mut copied = defaults.clone();
            copied.copy_field(&changed, id);
            assert_eq!(copied, changed);
        }
        let err = id.refuse_from_request().unwrap_err();
        assert_eq!(
            err.to_string(),
            "setting `explain_dump_dir` is a process setting; it is read from the server's environment, not from a request"
        );
        let (environment, sources) = from_env_with(|name| {
            (name == "OMNIGRAPH_EXPLAIN_DUMP_DIR").then(|| "/tmp/explains".to_string())
        })
        .unwrap();
        assert_eq!(environment.explain_dump_dir(), Some("/tmp/explains"));
        assert_eq!(sources[id as usize], Source::Env);
        let (unset, sources) =
            from_env_with(|name| (name == "OMNIGRAPH_EXPLAIN_DUMP_DIR").then(|| "  ".to_string()))
                .unwrap();
        assert_eq!(unset.explain_dump_dir(), None);
        assert_eq!(sources[id as usize], Source::Default);
    }

    #[test]
    fn history_release_bytes_row_bounds() {
        let defaults = SessionSettings::default();
        assert_eq!(defaults.history_release_bytes(), 262_144);
        let err = defaults
            .clone()
            .with("history_release_bytes", "1023")
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "setting `history_release_bytes` takes an integer in 1024..=262144, got 1023"
        );
        let err = defaults
            .clone()
            .with("history_release_bytes", "262145")
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "setting `history_release_bytes` takes an integer in 1024..=262144, got 262145"
        );
        let err = defaults
            .clone()
            .with("history_release_bytes", "\"many\"")
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "setting `history_release_bytes` takes an integer in 1024..=262144, got a string `many`"
        );
        let lowered = defaults
            .clone()
            .with("history_release_bytes", "2048")
            .unwrap();
        assert_eq!(lowered.history_release_bytes(), 2048);
        assert_eq!(lowered.get(SettingId::HistoryReleaseBytes), "2048");
        SettingId::HistoryReleaseBytes
            .refuse_from_request()
            .unwrap();
        let mut copied = defaults;
        copied.copy_field(&lowered, SettingId::HistoryReleaseBytes);
        assert_eq!(copied, lowered);
    }

    #[test]
    fn definitions_ids_and_fields_agree_in_both_directions() {
        assert_eq!(SettingId::ALL.len(), DEFINITIONS.len());
        for (index, id) in SettingId::ALL.into_iter().enumerate() {
            assert_eq!(id as usize, index, "{id:?} sits at its definition row");
            assert_eq!(SettingId::parse(id.name()).unwrap(), id);
            let spelled = SettingValue::from_spelling(id.spec().default);
            SessionSettings::default()
                .set(id, &spelled)
                .unwrap_or_else(|error| panic!("default of {} parses: {error}", id.name()));
        }
        let mut names = DEFINITIONS.iter().map(|spec| spec.name).collect::<Vec<_>>();
        names.dedup();
        assert_eq!(names.len(), DEFINITIONS.len(), "names are unique");
        let defaults = SessionSettings::default();
        for id in SettingId::ALL {
            let expected = if matches!(id, SettingId::MergeLineage | SettingId::ChangeLineage)
                && cfg!(debug_assertions)
            {
                "verify"
            } else {
                id.spec().default
            };
            assert_eq!(defaults.get(id), expected, "{}", id.name());
        }
    }

    #[test]
    fn the_removed_engine_setting_is_refused_with_a_fix_that_deletes_it() {
        let err = SettingId::parse("engine").unwrap_err();
        assert!(
            err.to_string().starts_with(
                "unknown setting `engine`; it was removed (every read runs from its plan, and `v2` was its one value), so delete it; expected one of rrf_plan,"
            ),
            "{err}"
        );
        assert!(SettingId::parse_assignment("engine", "v2").is_err());
        let err =
            from_env_with(|variable| (variable == "OMNIGRAPH_ENGINE").then(|| "v2".to_string()))
                .unwrap_err();
        assert_eq!(
            err.to_string(),
            "OMNIGRAPH_ENGINE: unknown setting `engine`; it was removed (every read runs from its plan, and `v2` was its one value), so delete the variable"
        );
        assert!(
            from_env_with(|variable| (variable == "OMNIGRAPH_ENGINE").then(|| " ".to_string()))
                .is_ok(),
            "an empty variable is unset, as for every row"
        );
    }

    #[test]
    fn messages_follow_the_definition() {
        let err = SettingId::parse("merge_linage").unwrap_err();
        assert_eq!(
            err.to_string(),
            "unknown setting `merge_linage`; expected one of rrf_plan, merge_lineage, change_lineage, ann_nprobes, cpu_threads, compute_inflight_max, bulk_compute_max, stage_write_concurrency, traversal_work_limit, read_work_limit, plan_budget_limit, write_max_bytes, load_source_max_bytes, query_memory_bytes, history_release_bytes, explain_dump_dir"
        );
        let err = SessionSettings::default()
            .with("merge_lineage", "v3")
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "unknown value `v3` for setting `merge_lineage`; expected one of off, on, verify"
        );
        let err = SessionSettings::default()
            .with("ann_nprobes", "\"many\"")
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "setting `ann_nprobes` takes an integer of at least 0, got a string `many`"
        );
        let err = SessionSettings::default()
            .with("stage_write_concurrency", "0")
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "setting `stage_write_concurrency` takes an integer in 1..=64, got 0"
        );
        let err = SessionSettings::default()
            .with("stage_write_concurrency", "65")
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "setting `stage_write_concurrency` takes an integer in 1..=64, got 65"
        );
        let err = SettingId::StageWriteConcurrency
            .refuse_from_request()
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "setting `stage_write_concurrency` is a process setting; it is read from the server's environment, not from a request"
        );
        assert!(SettingId::MergeLineage.refuse_from_request().is_ok());
    }

    #[test]
    fn values_are_typed_and_the_same_under_every_spelling() {
        let settings = SessionSettings::try_from_values(&[
            ("rrf_plan", "\"force_prefilter\""),
            ("merge_lineage", "off"),
            ("ann_nprobes", "0"),
            ("stage_write_concurrency", "64"),
        ])
        .unwrap();
        assert_eq!(settings.rrf_plan(), RrfPlan::ForcePrefilter);
        assert_eq!(settings.merge_lineage(), MergeLineage::Off);
        assert_eq!(settings.ann_nprobes(), None);
        assert_eq!(settings.get(SettingId::AnnNprobes), "0");
        assert_eq!(settings.stage_write_concurrency(), 64);
        let mut again = settings.clone();
        again
            .set(SettingId::AnnNprobes, &SettingValue::Integer(7))
            .unwrap();
        assert_eq!(again.ann_nprobes(), Some(7));
        assert!(
            again
                .set(SettingId::MergeLineage, &SettingValue::Integer(1))
                .is_err()
        );
        assert_eq!(
            again.merge_lineage(),
            MergeLineage::Off,
            "a refused set changes nothing"
        );
        let huge = SessionSettings::default()
            .with("ann_nprobes", "99999999999999999999")
            .unwrap_err();
        assert_eq!(
            huge.to_string(),
            "setting `ann_nprobes` takes an integer of at least 0, got 99999999999999999999"
        );
        let negative = SessionSettings::default()
            .with("ann_nprobes", " -1 ")
            .unwrap_err();
        assert_eq!(
            negative.to_string(),
            "setting `ann_nprobes` takes an integer of at least 0, got -1"
        );
        assert_eq!(
            SettingValue::from_spelling(" +7 "),
            SettingValue::Integer(7)
        );
        assert_eq!(
            SettingId::parse_assignment("merge_lineage", " verify ").unwrap(),
            (
                SettingId::MergeLineage,
                SettingValue::Ident("verify".to_string())
            )
        );
        assert!(SettingId::parse_assignment("merge_lineage", "sometimes").is_err());
        assert!(SettingId::parse_assignment("merge_linage", "on").is_err());
    }

    #[test]
    fn from_env_seeds_defaults_and_refuses_invalid_values() {
        let (settings, sources) = from_env_with(|variable| match variable {
            "OMNIGRAPH_ANN_NPROBES" => Some("5".to_string()),
            "OMNIGRAPH_MERGE_LINEAGE" => Some(" ".to_string()),
            "OMNIGRAPH_RRF_PLAN" => Some("force_prefilter".to_string()),
            _ => None,
        })
        .unwrap();
        assert_eq!(settings.ann_nprobes(), Some(5));
        assert_eq!(settings.rrf_plan(), RrfPlan::ForcePrefilter);
        assert_eq!(sources[SettingId::AnnNprobes as usize], Source::Env);
        assert_eq!(sources[SettingId::RrfPlan as usize], Source::Env);
        assert_eq!(sources[SettingId::MergeLineage as usize], Source::Default);
        assert_eq!(
            sources[SettingId::StageWriteConcurrency as usize],
            Source::Default
        );

        for (variable, value, expected) in [
            (
                "OMNIGRAPH_LOAD_CONCURRENCY",
                "0",
                "OMNIGRAPH_LOAD_CONCURRENCY: setting `stage_write_concurrency` takes an integer in 1..=64, got 0",
            ),
            (
                "OMNIGRAPH_LOAD_CONCURRENCY",
                "128",
                "OMNIGRAPH_LOAD_CONCURRENCY: setting `stage_write_concurrency` takes an integer in 1..=64, got 128",
            ),
            (
                "OMNIGRAPH_RRF_PLAN",
                "prefilter",
                "OMNIGRAPH_RRF_PLAN: unknown value `prefilter` for setting `rrf_plan`; expected one of auto, force_prefilter, force_postfilter",
            ),
            (
                "OMNIGRAPH_MERGE_LINEAGE",
                "OFF",
                "OMNIGRAPH_MERGE_LINEAGE: unknown value `OFF` for setting `merge_lineage`; expected one of off, on, verify",
            ),
            (
                "OMNIGRAPH_ANN_NPROBES",
                "many",
                "OMNIGRAPH_ANN_NPROBES: setting `ann_nprobes` takes an integer of at least 0, got an identifier `many`",
            ),
        ] {
            let err = from_env_with(|candidate| (candidate == variable).then(|| value.to_string()))
                .unwrap_err();
            assert_eq!(err.to_string(), expected);
        }
        let (unbounded, _) = from_env_with(|variable| {
            (variable == "OMNIGRAPH_ANN_NPROBES").then(|| "100000".to_string())
        })
        .unwrap();
        assert_eq!(unbounded.ann_nprobes(), Some(100_000));
    }

    #[cfg(unix)]
    #[test]
    fn from_env_refuses_a_value_that_is_not_unicode() {
        use std::os::unix::ffi::OsStrExt as _;
        let variable = SettingId::MergeLineage.spec().env;
        // SAFETY: no other thread reads the environment; every other environment test here goes through `from_env_with`.
        unsafe { std::env::set_var(variable, std::ffi::OsStr::from_bytes(b"on\xff")) };
        let err = from_env().unwrap_err();
        unsafe { std::env::remove_var(variable) };
        assert_eq!(
            err.to_string(),
            "OMNIGRAPH_MERGE_LINEAGE: value is not valid Unicode"
        );
    }

    #[test]
    fn show_rows_carry_the_definition_columns() {
        let row = SessionSettings::default().row(SettingId::StageWriteConcurrency, Source::File);
        assert_eq!(
            row,
            SettingRow {
                name: "stage_write_concurrency",
                value: "8".to_string(),
                default: "8",
                source: Source::File,
                scope: SettingScope::Process,
            }
        );
        assert_eq!(
            SettingRow::COLUMNS,
            ["name", "value", "default", "source", "scope"]
        );
    }
}
