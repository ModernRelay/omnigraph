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
    /// The default in GQ spelling, the `default` column of `show`. Empty means
    /// *unset*: the setting has no value of its own and the process derives
    /// one (an integer row) or leaves the feature off (a text row). There is no
    /// sentinel integer: `0` is out of range for a row whose default is unset.
    pub default: &'static str,
    pub scope: SettingScope,
    /// When the value is read; the one place that says so.
    pub read: ReadAt,
    /// The environment variable the process doors read the default from.
    pub env: &'static str,
    /// The resource names a refusal raises when this setting's limit is
    /// exceeded (`ResourceLimitExceeded.resource`); empty for a setting that
    /// bounds no resource. The one place that ties a refusal to its setting.
    pub limits: &'static [&'static str],
    /// What the setting chooses, the sentence the user docs table and the
    /// OpenAPI schema print.
    pub doc: &'static str,
}

impl SettingSpec {
    /// The value the row starts with, or `None` for an unset row (its
    /// `default` is empty): the process derives the effective value.
    pub fn default_value(&self) -> Option<SettingValue> {
        (!self.default.is_empty()).then(|| SettingValue::from_spelling(self.default))
    }
}

pub const DEFINITIONS: &[SettingSpec] = &[
    SettingSpec {
        name: "engine",
        kind: SettingKind::Enum(&["v2"]),
        default: "v2",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_ENGINE",
        limits: &[],
        doc: "the engine a read query runs on; `v2`, the plan runner, is the one value; this setting does not change change-feed or merge execution",
    },
    SettingSpec {
        name: "rrf_plan",
        kind: SettingKind::Enum(&["auto", "force_prefilter", "force_postfilter"]),
        default: "auto",
        scope: SettingScope::Process,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_RRF_PLAN",
        limits: &[],
        doc: "the reciprocal rank fusion plan on a traversal-constrained `nearest`, for diagnosis",
    },
    SettingSpec {
        name: "merge_lineage",
        kind: SettingKind::Enum(&["off", "on", "verify"]),
        default: "on",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_MERGE_LINEAGE",
        limits: &[],
        doc: "how a merge finds the entities it classifies: the full-scan walk, the lineage path, or both compared",
    },
    SettingSpec {
        name: "change_lineage",
        kind: SettingKind::Enum(&["off", "on", "verify"]),
        default: "on",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_CHANGE_LINEAGE",
        limits: &[],
        doc: "how a graph diff or commit page finds the entities it compares across a window with no adjacent transaction: the exact ordered merge of both versions, the entities paired by stable identity, or both compared",
    },
    SettingSpec {
        name: "ann_nprobes",
        kind: SettingKind::Integer { min: 0, max: None },
        default: "20",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_ANN_NPROBES",
        limits: &[],
        doc: "the partition cap per index delta of a `nearest` scan; `0` is no cap",
    },
    SettingSpec {
        name: "cpu_cores",
        kind: SettingKind::Integer {
            min: 1,
            max: Some(1024),
        },
        default: "",
        scope: SettingScope::Process,
        read: ReadAt::Start,
        env: "OMNIGRAPH_CPU_CORES",
        limits: &[],
        doc: "the process CPU budget, in cores: the Tokio runtime, Lance compute, Rayon, scan partitions and the maintenance and load widths are sized from it; unset, the budget is the cores the process may use (the container CPU limit, else the host) and every pool keeps its own default; read once when the process starts; admission is `cpu_claim_cores`",
    },
    SettingSpec {
        name: "cpu_claim_cores",
        kind: SettingKind::Integer {
            min: 1,
            max: Some(4096),
        },
        default: "",
        scope: SettingScope::Process,
        read: ReadAt::Start,
        env: "OMNIGRAPH_CPU_CLAIM_CORES",
        limits: &[],
        doc: "the compute weight a server holds at once, in cores claimed: a read query, mutation, load or merge claims one, an `optimize` the cores one heavy step can use, an `export` one; one more is refused with 429 and, for batch work, after a bounded wait; unset is unlimited; read once when the server starts; a claim and not a measurement of cores, and not per actor",
    },
    SettingSpec {
        name: "batch_cpu_claim_cores",
        kind: SettingKind::Integer {
            min: 1,
            max: Some(4096),
        },
        default: "",
        scope: SettingScope::Process,
        read: ReadAt::Start,
        env: "OMNIGRAPH_BATCH_CPU_CLAIM_CORES",
        limits: &[],
        doc: "the most compute weight, in cores claimed, that batch operations (`optimize` and the index builds it runs, `export`, `changes baseline`) hold at once, so read queries, mutations, loads and merges keep the rest of `cpu_claim_cores`; unset is the derived share: half of `cpu_claim_cores` rounded down (so a budget of one admits no batch operation until this is set), and no limit while `cpu_claim_cores` is unset; read once when the server starts",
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
        limits: &[],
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
        limits: &[],
        doc: "the finite work budget shared by edge selections in one query; exhaustion terminates the query with an error",
    },
    SettingSpec {
        name: "write_max_bytes",
        kind: SettingKind::Integer { min: 1, max: None },
        default: "33554432",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_WRITE_MAX_BYTES",
        limits: &[
            "staged_write_input_bytes",
            "strict_input_arrow_bytes",
            "retained keyed batch bytes per operation",
        ],
        doc: "the byte allowance for bounded writes by mutate, load and branch merge; entity data and materialized Blob payloads each have this independent allowance; lowering it preserves the existing per-type, per-operation and per-chunk scopes; a value raised above the default is held in memory as one typed batch at commit",
    },
    SettingSpec {
        name: "load_source_max_bytes",
        kind: SettingKind::Integer { min: 1, max: None },
        default: "33554432",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_LOAD_SOURCE_MAX_BYTES",
        limits: &["load_source_bytes", "csv_source_bytes"],
        doc: "the largest source one load reads: a `load csv` object, checked before any payload byte is fetched, and a JSONL source (a file, a request body or an inline `data` string), checked from its length before it is read or parsed, at every door; a served load is additionally bounded by the server's workload admission",
    },
    SettingSpec {
        name: "query_memory_bytes",
        kind: SettingKind::Integer { min: 1, max: None },
        default: "157286400",
        scope: SettingScope::Request,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_QUERY_MEMORY_BYTES",
        limits: &["query_memory_bytes"],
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
        limits: &[],
        doc: "the byte budget of a branch's buffer of unreleased commits; a mutate, load or branch merge of this session whose buffer and head reach it closes a history block and the publish after it writes the block under `__history`; query results never change, only where settled commits are stored and how many requests a publish makes",
    },
    SettingSpec {
        name: "explain_dump_dir",
        kind: SettingKind::Text,
        default: "",
        scope: SettingScope::Process,
        read: ReadAt::Operation,
        env: "OMNIGRAPH_EXPLAIN_DUMP_DIR",
        limits: &[],
        doc: "the directory each finished explain document is written into, one `<operation>_<logical_hash>.explain.json` per planned operation; empty disables the write",
    },
];

/// What kind of name a [`RemovedName`] was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemovedKind {
    /// A setting name, in a `set` line, a `--set` flag, a `set=` query
    /// parameter or a session.
    Setting,
    /// An environment variable read at process start.
    Env,
}

impl RemovedKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RemovedKind::Setting => "setting",
            RemovedKind::Env => "environment variable",
        }
    }
}

/// One name that no longer exists, and what to use instead. The table
/// [`REMOVED`] is the one place a removal or a rename is recorded: a door that
/// reads an old name refuses it with [`SessionSettingsError::Removed`], whose
/// text is the row, so a stale deployment fails at start naming its
/// replacement instead of silently running on a default.
#[derive(Debug, PartialEq, Eq)]
pub struct RemovedName {
    pub old: &'static str,
    pub kind: RemovedKind,
    /// The name that replaces it, in the same kind of place; `None` when the
    /// capability is gone and `note` says what stands in for it.
    pub replacement: Option<&'static str>,
    /// What changed, in one sentence.
    pub note: &'static str,
}

impl std::fmt::Display for RemovedName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} `{}` was removed", self.kind.as_str(), self.old)?;
        match self.replacement {
            Some(replacement) => write!(f, ": use `{replacement}`; {}", self.note),
            None => write!(f, ": {}", self.note),
        }
    }
}

/// Every setting name and environment variable that was renamed or removed
/// before it shipped in a release. Omnigraph is pre-stable, so there are no
/// aliases: reading one of these is an error. One test iterates the table.
pub const REMOVED: &[RemovedName] = &[
    RemovedName {
        old: "cpu_threads",
        kind: RemovedKind::Setting,
        replacement: Some("cpu_cores"),
        note: "the process CPU budget is counted in cores, and unset (not `0`) derives it",
    },
    RemovedName {
        old: "OMNIGRAPH_CPU_THREADS",
        kind: RemovedKind::Env,
        replacement: Some("OMNIGRAPH_CPU_CORES"),
        note: "the process CPU budget is counted in cores, and unset (not `0`) derives it",
    },
    RemovedName {
        old: "compute_inflight_max",
        kind: RemovedKind::Setting,
        replacement: Some("cpu_claim_cores"),
        note: "the compute weight a server holds at once is counted in cores claimed, and unset (not `0`) is unlimited",
    },
    RemovedName {
        old: "OMNIGRAPH_COMPUTE_INFLIGHT_MAX",
        kind: RemovedKind::Env,
        replacement: Some("OMNIGRAPH_CPU_CLAIM_CORES"),
        note: "the compute weight a server holds at once is counted in cores claimed, and unset (not `0`) is unlimited",
    },
    RemovedName {
        old: "bulk_compute_max",
        kind: RemovedKind::Setting,
        replacement: Some("batch_cpu_claim_cores"),
        note: "the bulk class is the batch class, and unset (not `0`) is the derived share",
    },
    RemovedName {
        old: "OMNIGRAPH_BULK_COMPUTE_MAX",
        kind: RemovedKind::Env,
        replacement: Some("OMNIGRAPH_BATCH_CPU_CLAIM_CORES"),
        note: "the bulk class is the batch class, and unset (not `0`) is the derived share",
    },
];

/// The row that removed `name` as a setting, if any.
pub fn removed_setting(name: &str) -> Option<&'static RemovedName> {
    REMOVED
        .iter()
        .find(|row| row.kind == RemovedKind::Setting && row.old == name)
}

/// The first removed environment variable the lookup finds set, if any.
fn removed_env(
    lookup: &mut impl FnMut(&'static str) -> Option<String>,
) -> Option<&'static RemovedName> {
    REMOVED
        .iter()
        .filter(|row| row.kind == RemovedKind::Env)
        .find(|row| lookup(row.old).is_some())
}

/// One variant per [`DEFINITIONS`] row, in the table's order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SettingId {
    Engine,
    RrfPlan,
    MergeLineage,
    ChangeLineage,
    AnnNprobes,
    CpuCores,
    CpuClaimCores,
    BatchCpuClaimCores,
    StageWriteConcurrency,
    TraversalWorkLimit,
    WriteMaxBytes,
    LoadSourceMaxBytes,
    QueryMemoryBytes,
    HistoryReleaseBytes,
    ExplainDumpDir,
}

impl SettingId {
    /// Every setting, in definition order.
    pub const ALL: [SettingId; DEFINITIONS.len()] = [
        SettingId::Engine,
        SettingId::RrfPlan,
        SettingId::MergeLineage,
        SettingId::ChangeLineage,
        SettingId::AnnNprobes,
        SettingId::CpuCores,
        SettingId::CpuClaimCores,
        SettingId::BatchCpuClaimCores,
        SettingId::StageWriteConcurrency,
        SettingId::TraversalWorkLimit,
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
            .ok_or_else(|| match removed_setting(name) {
                Some(row) => SessionSettingsError::Removed { row },
                None => SessionSettingsError::UnknownSetting {
                    name: name.to_string(),
                },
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

/// `engine`: the route a read query runs on. `V2`, the plan runner, is the
/// only value; a later engine version is a new variant.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Engine {
    #[default]
    V2,
}

/// `rrf_plan`: the reciprocal rank fusion plan on a traversal-constrained
/// `nearest`.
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

enum_spelling!(Engine { V2 => "v2" });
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
    engine: Engine,
    rrf_plan: RrfPlan,
    merge_lineage: MergeLineage,
    change_lineage: ChangeLineage,
    ann_nprobes: Option<usize>,
    cpu_cores: Option<std::num::NonZeroUsize>,
    cpu_claim_cores: Option<std::num::NonZeroU32>,
    batch_cpu_claim_cores: Option<std::num::NonZeroU32>,
    stage_write_concurrency: usize,
    traversal_work_limit: u64,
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
            engine: Engine::V2,
            rrf_plan: RrfPlan::Auto,
            merge_lineage: MergeLineage::On,
            change_lineage: ChangeLineage::On,
            ann_nprobes: None,
            cpu_cores: None,
            cpu_claim_cores: None,
            batch_cpu_claim_cores: None,
            stage_write_concurrency: 1,
            traversal_work_limit: 1,
            write_max_bytes: 1,
            load_source_max_bytes: 1,
            query_memory_bytes: 1,
            history_release_bytes: 1024,
            explain_dump_dir: String::new(),
        };
        for id in SettingId::ALL {
            if let Some(default) = id.spec().default_value() {
                settings
                    .set(id, &default)
                    .expect("invariant: every DEFINITIONS default parses under its own row");
            }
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
            SettingId::Engine => self.engine = parse_enum(id, value, Engine::from_spelling)?,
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
            SettingId::CpuCores => {
                let threads = parse_integer(id, value)?;
                self.cpu_cores = usize::try_from(threads)
                    .ok()
                    .and_then(std::num::NonZeroUsize::new);
            }
            SettingId::CpuClaimCores => {
                let cap = parse_integer(id, value)?;
                self.cpu_claim_cores = u32::try_from(cap).ok().and_then(std::num::NonZeroU32::new);
            }
            SettingId::BatchCpuClaimCores => {
                let cap = parse_integer(id, value)?;
                self.batch_cpu_claim_cores =
                    u32::try_from(cap).ok().and_then(std::num::NonZeroU32::new);
            }
            SettingId::TraversalWorkLimit => {
                self.traversal_work_limit = u64::try_from(parse_integer(id, value)?)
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
            SettingId::Engine => self.engine = from.engine,
            SettingId::RrfPlan => self.rrf_plan = from.rrf_plan,
            SettingId::MergeLineage => self.merge_lineage = from.merge_lineage,
            SettingId::ChangeLineage => self.change_lineage = from.change_lineage,
            SettingId::AnnNprobes => self.ann_nprobes = from.ann_nprobes,
            SettingId::CpuCores => self.cpu_cores = from.cpu_cores,
            SettingId::CpuClaimCores => self.cpu_claim_cores = from.cpu_claim_cores,
            SettingId::BatchCpuClaimCores => {
                self.batch_cpu_claim_cores = from.batch_cpu_claim_cores
            }
            SettingId::TraversalWorkLimit => self.traversal_work_limit = from.traversal_work_limit,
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
            SettingId::Engine => self.engine.as_str().to_string(),
            SettingId::RrfPlan => self.rrf_plan.as_str().to_string(),
            SettingId::MergeLineage => self.merge_lineage.as_str().to_string(),
            SettingId::ChangeLineage => self.change_lineage.as_str().to_string(),
            SettingId::AnnNprobes => self.ann_nprobes.unwrap_or(0).to_string(),
            SettingId::CpuCores => self
                .cpu_cores
                .map_or(String::new(), |n| n.get().to_string()),
            SettingId::CpuClaimCores => self
                .cpu_claim_cores
                .map_or(String::new(), |n| n.get().to_string()),
            SettingId::BatchCpuClaimCores => self
                .batch_cpu_claim_cores
                .map_or(String::new(), |n| n.get().to_string()),
            SettingId::StageWriteConcurrency => self.stage_write_concurrency.to_string(),
            SettingId::TraversalWorkLimit => self.traversal_work_limit.to_string(),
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

    pub fn engine(&self) -> Engine {
        self.engine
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
    pub fn cpu_claim_cores(&self) -> Option<std::num::NonZeroU32> {
        self.cpu_claim_cores
    }

    /// The `batch_cpu_claim_cores` setting; `None` is the derived share.
    pub fn batch_cpu_claim_cores(&self) -> Option<std::num::NonZeroU32> {
        self.batch_cpu_claim_cores
    }

    /// The process CPU budget; `None` is no budget (spelled `0`).
    pub fn cpu_cores(&self) -> Option<std::num::NonZeroUsize> {
        self.cpu_cores
    }

    pub fn traversal_work_limit(&self) -> u64 {
        self.traversal_work_limit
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
    for variable in SettingId::ALL.into_iter().map(|id| id.spec().env).chain(
        REMOVED
            .iter()
            .filter(|row| row.kind == RemovedKind::Env)
            .map(|row| row.old),
    ) {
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
    if let Some(row) = removed_env(&mut lookup) {
        return Err(SessionSettingsError::Removed { row });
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
    #[error("unknown setting `{name}`; expected one of {}", setting_names())]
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
    #[error("{row}")]
    Removed { row: &'static RemovedName },
    #[error("{variable}: {message}")]
    Environment {
        variable: &'static str,
        message: String,
    },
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

    /// Every removed name is refused at every door that can read it, with the
    /// text of its row, and its replacement exists. One table, one test.
    #[test]
    fn removed_names_are_refused_at_every_door_with_their_row() {
        assert!(!REMOVED.is_empty());
        for row in REMOVED {
            let text = row.to_string();
            assert!(
                text.contains(row.old) && text.contains("was removed"),
                "{text}"
            );
            match row.kind {
                RemovedKind::Setting => {
                    assert!(
                        DEFINITIONS.iter().all(|spec| spec.name != row.old),
                        "{} is still a setting",
                        row.old
                    );
                    let replacement = row.replacement.expect("a setting row names its successor");
                    SettingId::parse(replacement).expect("the replacement is a setting");
                    assert!(text.contains(replacement), "{text}");
                    let expected = SessionSettingsError::Removed { row };
                    // The name door (`set` line, session) and the `--set` door.
                    assert_eq!(SettingId::parse(row.old).unwrap_err(), expected);
                    assert_eq!(
                        SettingId::parse_assignment(row.old, "2").unwrap_err(),
                        expected
                    );
                    assert_eq!(expected.to_string(), text);
                    assert!(
                        SessionSettings::default().with(row.old, "2").is_err(),
                        "{}",
                        row.old
                    );
                }
                RemovedKind::Env => {
                    assert!(
                        DEFINITIONS.iter().all(|spec| spec.env != row.old),
                        "{} is still a setting's variable",
                        row.old
                    );
                    let replacement = row.replacement.expect("a variable row names its successor");
                    assert!(
                        DEFINITIONS.iter().any(|spec| spec.env == replacement),
                        "{replacement} is not a setting's variable"
                    );
                    assert!(text.contains(replacement), "{text}");
                    // Startup refuses it, whatever it is set to, and names the row.
                    for value in ["4", "0", "many"] {
                        let error = from_env_with(|variable| {
                            (variable == row.old).then(|| value.to_string())
                        })
                        .unwrap_err();
                        assert_eq!(error, SessionSettingsError::Removed { row });
                        assert_eq!(error.to_string(), text);
                    }
                }
            }
        }
        // Names that are not removed keep the unknown-setting answer.
        assert!(matches!(
            SettingId::parse("not_a_setting").unwrap_err(),
            SessionSettingsError::UnknownSetting { .. }
        ));
    }

    /// The start-only rows are read from the environment, never per command:
    /// the environment path sets them, every per-command path refuses them.
    #[test]
    fn start_only_rows_come_from_the_environment_and_are_refused_per_command() {
        for (id, name, env, max) in [
            (
                SettingId::CpuCores,
                "cpu_cores",
                "OMNIGRAPH_CPU_CORES",
                1024,
            ),
            (
                SettingId::CpuClaimCores,
                "cpu_claim_cores",
                "OMNIGRAPH_CPU_CLAIM_CORES",
                4096,
            ),
            (
                SettingId::BatchCpuClaimCores,
                "batch_cpu_claim_cores",
                "OMNIGRAPH_BATCH_CPU_CLAIM_CORES",
                4096,
            ),
        ] {
            let spec = id.spec();
            assert_eq!(spec.scope, SettingScope::Process);
            assert_eq!(spec.read, ReadAt::Start);
            assert_eq!(spec.env, env);
            let defaults = SessionSettings::default();
            assert_eq!(defaults.get(id), "", "unset: the process derives it");
            assert!(spec.default_value().is_none());
            // The environment is how a value arrives. `0` is not a value: there
            // is no sentinel, unset is how a row is left to its derived default.
            assert!(from_env_with(|v| (v == env).then(|| "0".to_string())).is_err());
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
                SettingId::CpuCores | SettingId::CpuClaimCores | SettingId::BatchCpuClaimCores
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
            if let Some(spelled) = id.spec().default_value() {
                SessionSettings::default()
                    .set(id, &spelled)
                    .unwrap_or_else(|error| panic!("default of {} parses: {error}", id.name()));
            } else {
                assert!(
                    matches!(
                        id.spec().kind,
                        SettingKind::Integer { min, .. } if min >= 1
                    ) || id.spec().kind == SettingKind::Text,
                    "{}: an unset default needs a row with no `0` sentinel",
                    id.name()
                );
            }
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
    fn messages_follow_the_definition() {
        let err = SettingId::parse("merge_linage").unwrap_err();
        assert_eq!(
            err.to_string(),
            "unknown setting `merge_linage`; expected one of engine, rrf_plan, merge_lineage, change_lineage, ann_nprobes, cpu_cores, cpu_claim_cores, batch_cpu_claim_cores, stage_write_concurrency, traversal_work_limit, write_max_bytes, load_source_max_bytes, query_memory_bytes, history_release_bytes, explain_dump_dir"
        );
        let err = SessionSettings::default().with("engine", "v1").unwrap_err();
        assert_eq!(
            err.to_string(),
            "unknown value `v1` for setting `engine`; expected one of v2"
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
            ("engine", "v2"),
            ("rrf_plan", "\"force_prefilter\""),
            ("merge_lineage", "off"),
            ("ann_nprobes", "0"),
            ("stage_write_concurrency", "64"),
        ])
        .unwrap();
        assert_eq!(settings.engine(), Engine::V2);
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
        assert_eq!(settings.engine(), Engine::V2);
        assert_eq!(sources[SettingId::Engine as usize], Source::Default);
        let (v2, sources) =
            from_env_with(|variable| (variable == "OMNIGRAPH_ENGINE").then(|| "v2".to_string()))
                .unwrap();
        assert_eq!(v2.engine(), Engine::V2);
        assert_eq!(sources[SettingId::Engine as usize], Source::Env);

        for (variable, value, expected) in [
            (
                "OMNIGRAPH_ENGINE",
                "v1",
                "OMNIGRAPH_ENGINE: unknown value `v1` for setting `engine`; expected one of v2",
            ),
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
