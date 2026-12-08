use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::io::{BufRead, BufReader, Cursor};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Date64Array, Float32Array, Float64Array,
    Int32Array, Int64Array, ListArray, RecordBatch, StringArray, UInt32Array, UInt64Array,
    builder::{
        ArrayBuilder, BooleanBuilder, Date32Builder, Date64Builder, FixedSizeListBuilder,
        Float32Builder, Float64Builder, Int32Builder, Int64Builder, ListBuilder, StringBuilder,
        UInt32Builder, UInt64Builder,
    },
};
use arrow_schema::{DataType, SchemaRef};
use base64::Engine;
use lance::blob::BlobArrayBuilder;
use omnigraph_compiler::catalog::{Catalog, EdgeType, NodeType};
use omnigraph_compiler::types::PropType;
use omnigraph_compiler::{SYSTEM_COLUMNS_LEGACY, SystemColumns};
use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value as JsonValue;

use omnigraph_compiler::ir::{DeltaClass, LoadCheck, WriteKind, lower_load};
use omnigraph_compiler::query::file::{LoadStmt, LoadStmtMode, LoadTarget};
use omnigraph_planner::{
    BoundPlan, CommittedSide, Decision, MemorySource, Operation, RouteOverride, Side, SideId,
    TableRef, ValueTable, route,
};

use crate::db::manifest::HistoryReleaseBytes;
use crate::db::{Omnigraph, Snapshot, WriteTxn};
use crate::engine::{EngineContext, GraphIndexHandle, LoadFacts, LoadWrite};
use crate::error::{
    ManifestError, ManifestErrorKind, OmniError, Result, missing_graph_type_at_snapshot,
};
use crate::exec::keep_omitted::{OmittedCells, relaxed_schema};
use crate::exec::staging::{MutationStaging, PendingMode, StagedMutation};
use crate::seams::{catalog, decide_seam, fail};
use crate::session::Session;
use crate::storage_layer::{
    DeletedIdBudget, KEYED_WRITE_MAX_BYTES, WriteBudget, retain_keyed_batch,
};
use crate::table_store::CapturedSource;
use crate::validate::load::{JudgedSide, LoadAdmission, RepeatRule, Report, WriteJudge};
use crate::validate::plan::{WriteTable, judgment_rank, node_type_spec};

/// Result of a load operation.
#[derive(Debug, Clone, Default)]
pub struct LoadResult {
    /// Branch the load landed on (`"main"` when no branch was given).
    pub branch: String,
    /// Base branch a fork was requested from (the `base` parameter of
    /// `load_as`), recorded verbatim even when the target branch already
    /// existed and no fork happened.
    pub base_branch: Option<String>,
    /// True when this load created `branch` by forking it from `base_branch`.
    pub branch_created: bool,
    pub nodes_loaded: HashMap<String, usize>,
    pub edges_loaded: HashMap<String, usize>,
}

/// What a load does when a record is faulty. `Fail` (the default) is
/// all-or-nothing: the first fault refuses the whole load. `Skip` rejects each
/// fault one record carries (see [`Fault`]) and loads the rest as one atomic
/// commit, up to `max_rejected` of them: a load with more refuses entirely. A
/// fault of the set as a whole is never skipped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnError {
    #[default]
    Fail,
    Skip {
        max_rejected: usize,
    },
}

/// Options of one load beyond its mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LoadOptions {
    /// Run every validation and resolution the load would, write nothing, and
    /// report what it would have loaded.
    pub check: bool,
    pub on_error: OnError,
}

/// One record a `skip` load rejected: where it sat and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectedRecord {
    /// The 1-based line of the source.
    pub line: usize,
    pub reason: String,
}

/// How long each stage of a load took.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadTimings {
    /// Reading and parsing the source into records.
    pub parse_ms: u64,
    /// Typing the records and judging the whole set against the schema.
    pub validate_ms: u64,
    /// Staging the files and publishing the commit; zero for a check.
    pub commit_ms: u64,
    pub total_ms: u64,
}

/// What a load found beyond its counts: the records a `skip` load rejected
/// (listed up to a bound) and where its time went.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoadDiagnostics {
    pub rejected: Vec<RejectedRecord>,
    /// Records rejected in all; `rejected` lists at most
    /// [`REJECTED_LISTED_MAX`] of them.
    pub rejected_total: usize,
    pub timings: LoadTimings,
}

/// The rejected records a report lists; the count is always exact.
pub const REJECTED_LISTED_MAX: usize = 1000;

/// What a load that published nothing found: the counts it would have loaded
/// (a check) or nothing (every record rejected), the planner's documents, and
/// no commit.
#[derive(Debug, Clone)]
pub struct UnpublishedLoad {
    pub result: LoadResult,
    pub validated: Vec<omnigraph_planner::explain::Explain>,
    pub diagnostics: LoadDiagnostics,
}

/// What a load did. One value per load, built once and consumed at once, so
/// the receipt's size is not boxed.
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum LoadOutcome {
    /// One commit published the accepted records.
    Published(LoadReceipt),
    /// A check ran every validation and published nothing.
    Checked(UnpublishedLoad),
    /// A `skip` load rejected every record, so there was nothing to publish
    /// and no commit was made.
    NothingAccepted(UnpublishedLoad),
}

impl LoadOutcome {
    fn result_mut(&mut self) -> &mut LoadResult {
        match self {
            Self::Published(receipt) => &mut receipt.result,
            Self::Checked(load) | Self::NothingAccepted(load) => &mut load.result,
        }
    }

    /// The receipt of a load that published. Only a check or a `skip` load can
    /// end otherwise, and the wrappers that call this ask for neither.
    fn published(self) -> Result<LoadReceipt> {
        match self {
            Self::Published(receipt) => Ok(receipt),
            Self::Checked(_) | Self::NothingAccepted(_) => Err(OmniError::manifest_internal(
                "a load that asked for neither a check nor skip published nothing",
            )),
        }
    }
}

/// Whose fault an error in the typing of one record is. A `skip` load rejects
/// a [`Fault::Record`] and refuses on a [`Fault::Set`]. One function decides
/// ([`classify`]); the places that type a record alone call it and add no rule
/// of their own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    /// A bad request about the record's own content: it does not parse, names
    /// an unknown type, lacks or misspells a property, carries a value its type
    /// or a constraint on one entity refuses (`@range`, `@check`, an enum).
    Record,
    /// Anything else: a limit, a storage fault, a conflict, an engine fault.
    /// Skipping it would turn a fault of the load or of the engine into a
    /// plausible partial load.
    Set,
}

/// The one rule: an error is a record's fault only when it is a
/// [`ManifestErrorKind::BadRequest`], which the per-record steps raise for the
/// record's own content. An `Internal`, `Conflict` or `NotFound` manifest error,
/// a resource limit and every other error propagate.
pub(crate) fn classify(error: &OmniError) -> Fault {
    match error {
        OmniError::Manifest(ManifestError {
            kind: ManifestErrorKind::BadRequest,
            ..
        }) => Fault::Record,
        _ => Fault::Set,
    }
}

#[derive(Debug, Clone)]
pub struct LoadReceipt {
    pub result: LoadResult,
    pub commit: crate::db::GraphCommit,
    /// The records a `skip` load rejected, and where the time went.
    pub diagnostics: LoadDiagnostics,
    /// The planner's document for a `load csv` statement; a JSONL load has none.
    pub plan: Option<omnigraph_planner::explain::Explain>,
    pub executed: LoadExecuted,
    /// A JSONL load's planner document per table it validated, in table
    /// order; a `load csv` statement's one document is `plan`.
    pub validated: Vec<omnigraph_planner::explain::Explain>,
    /// What the index check after the load found; see [`LoadIndexStatus`].
    pub index_status: LoadIndexStatus,
}

/// The declared indexes of the types a load touched, read from the branch
/// after the load published: a load builds no index, so a loaded type reports
/// `missing` until `index build`. The check is a read of a load that already
/// succeeded, so its failure is a value here, never a failed load, and a
/// failed check is distinguishable from a clean one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum LoadIndexStatus {
    /// The check did not run (a receipt not yet assembled).
    #[default]
    NotChecked,
    /// The check ran: the indexes whose state asks for action
    /// ([`crate::db::IndexState::needs_attention`]); empty when none does.
    Checked(Vec<crate::db::IndexStatus>),
    /// The check failed; the message says why. The load itself succeeded.
    Failed(String),
}

impl LoadIndexStatus {
    /// The indexes asking for action, when the check ran.
    pub fn checked(&self) -> Option<&[crate::db::IndexStatus]> {
        match self {
            Self::Checked(indexes) => Some(indexes),
            Self::NotChecked | Self::Failed(_) => None,
        }
    }
}

impl LoadReceipt {
    /// The measurement of a plan the engine ran: `Some` for a `load csv`
    /// overwrite, whose operators recorded their rows; `None` for an append
    /// or merge, which the keyed adapters run with no plan executed, and for
    /// a JSONL load.
    pub fn executed_plan(&self) -> Option<&LoadExecuted> {
        (self.plan.is_some() && !self.executed.operators.is_empty()).then_some(&self.executed)
    }
}

/// What an executed load measured beside its plan.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadExecuted {
    pub partitions: u32,
    pub rows: u64,
    pub source_bytes: u64,
    /// One entry per node of the executed plan in post-order, the source
    /// first, read from the node's operator after the plan ran; empty for a
    /// load the engine did not run (append and merge).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub operators: Vec<LoadOperatorExecuted>,
}

/// What one operator of an executed load plan did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadOperatorExecuted {
    /// The plan node's `id`, as the explain document numbers it.
    pub id: u64,
    /// The plan node's kind: `CsvSource`, `Validate`, `FragmentWrite`.
    pub node: String,
    /// The operator the node built.
    pub operator: String,
    /// The rows the operator emitted; the sink counts the rows it staged.
    pub rows: u64,
    /// Nanoseconds the operator was computing: the polls of its stream and of
    /// its workers, never the time it waited for its input or for storage.
    pub elapsed_compute_ns: u64,
    /// Nanoseconds from the operator's first poll to its end: the phase's
    /// wall time, waits included; `0` where no end was recorded.
    pub wall_ns: u64,
    /// The output partitions the operator ran, each its own stream: a
    /// `CsvSource`'s parsers, 1 for every other operator.
    #[serde(default = "one_partition")]
    pub partitions: u32,
    /// The slices of the source a `CsvSource` cut and parsed, in slice order;
    /// empty for every other operator.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slices: Vec<LoadSliceExecuted>,
}

fn one_partition() -> u32 {
    1
}

/// What one slice of a `CsvSource` measured: a byte range of the capture
/// parsed whole by one partition.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadSliceExecuted {
    /// The slice's position in the source, from 0; rows of a slice are the
    /// same on every run.
    pub slice: u32,
    /// The partition that claimed the slice; which one varies between runs.
    pub partition: u32,
    /// The records the slice held.
    pub rows: u64,
    /// Nanoseconds the slice's parse and normalization took.
    pub elapsed_compute_ns: u64,
    /// Nanoseconds the slice's partition waited for the source's bytes.
    #[serde(default)]
    pub read_ns: u64,
    /// Nanoseconds after the source's first poll at which the slice was
    /// claimed.
    pub start_ns: u64,
    /// Nanoseconds after the source's first poll at which the slice's last
    /// batch was sent.
    pub end_ns: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestDeclarationResult {
    pub type_key: String,
    pub entities_loaded: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestResult {
    pub branch: String,
    pub base_branch: String,
    pub branch_created: bool,
    pub mode: LoadMode,
    pub declarations: Vec<IngestDeclarationResult>,
}

/// Load mode for data ingestion: the keyed write statements' names, applied
/// to every record of a batch, plus `overwrite`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LoadMode {
    /// Each type the batch holds becomes exactly the batch's rows of it.
    Overwrite,
    /// Creates every record; a record whose key exists fails the load with
    /// `key_conflict` and nothing publishes.
    Insert,
    /// Creates a record whose key is absent, and on an existing key sets the
    /// properties the record names, keeping the others.
    Upsert,
    /// Creates a record whose key is absent, and on an existing key writes
    /// the whole row: a property the record omits becomes null.
    Replace,
}

impl LoadMode {
    /// Every mode's name, in the order a refusal lists them.
    pub const NAMES: [&'static str; 4] = ["insert", "upsert", "replace", "overwrite"];

    /// The mode a name spells. GQ 2's `append` and `merge` are refused
    /// with the name that now means what they meant.
    pub fn parse(name: &str) -> std::result::Result<Self, String> {
        match name {
            "insert" => Ok(Self::Insert),
            "upsert" => Ok(Self::Upsert),
            "replace" => Ok(Self::Replace),
            "overwrite" => Ok(Self::Overwrite),
            "append" => Err(removed_mode_message("append", "insert")),
            "merge" => Err(removed_mode_message("merge", "replace")),
            other => Err(format!(
                "unknown load mode `{other}`; the modes are `insert`, `upsert`, `replace` and `overwrite`"
            )),
        }
    }
}

/// The refusal of a GQ 2 load mode name, naming its replacement.
pub fn removed_mode_message(old: &str, new: &str) -> String {
    format!(
        "the load mode `{old}` was removed; write `{new}`, which means what `{old}` meant \
         (`upsert` sets only the properties a record names)"
    )
}

impl<'de> Deserialize<'de> for LoadMode {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        Self::parse(&name).map_err(serde::de::Error::custom)
    }
}

pub mod csv;
pub(crate) mod read_reuse;
pub use csv::{CSV_SOURCE_BYTES_RESOURCE, CSV_SOURCE_READ_DEADLINE, CsvLoadRequest};

/// How the load input is read: lenient JSON, strict NDJSON envelopes, or
/// one CSV object fetched under the external Blob policy. Every shape ends
/// in the same per-type Arrow batches and the same load transaction.
#[derive(Clone, Copy)]
enum LoadInputShape<'a> {
    LoaderCompatible,
    StrictGraphBatch,
    /// One `load csv` statement, the session's `load_source_max_bytes`, and
    /// the shared graph handle a load plan's write operator owns across its
    /// run; the statement enters only through a `Session`, which holds one.
    Csv(&'a CsvLoadRequest, u64, &'a Arc<Omnigraph>),
}

/// What one attempt of a load statement interprets: the input shape, with a
/// CSV source as the probe every attempt of the statement shares.
#[derive(Clone, Copy)]
enum LoadAttemptInput<'a> {
    LoaderCompatible,
    StrictGraphBatch,
    Csv(&'a CsvLoadRequest, &'a CsvInput, &'a Arc<Omnigraph>),
}

/// The CSV source of one statement across its attempts: probed once before
/// the plan; the plan route reads it by range inside its partitions, the
/// keyed route reads it whole once and replays that capture on every retry.
struct CsvInput {
    bytes: Arc<csv::CsvBytes>,
    source_max_bytes: u64,
    source_charge: Arc<crate::engine::PoolCharge>,
    capture: tokio::sync::OnceCell<CapturedSource>,
}

impl CsvInput {
    async fn capture(&self, request: &CsvLoadRequest) -> Result<&CapturedSource> {
        self.capture
            .get_or_try_init(|| {
                csv::capture_csv_source(
                    &self.bytes,
                    request,
                    self.source_max_bytes,
                    Arc::clone(&self.source_charge),
                )
            })
            .await
    }
}

/// The resource each staged-write input of an overwrite is admitted under:
/// one reader batch of a CSV overwrite over `write_max_bytes` refuses with
/// this name before anything is staged.
pub const STAGED_WRITE_INPUT_BYTES_RESOURCE: &str = "staged_write_input_bytes";

/// Validation state per loaded row: one id entry and one key or endpoint
/// entry, charged before the evaluator builds them.
pub(crate) const VALIDATION_ENTRIES_PER_ROW: usize = 2;

impl Session {
    /// Convenience: load JSONL data onto the handle's *active branch* (`main`
    /// when unbound). Equivalent to `session.load(active_branch, data, mode)`;
    /// use [`Session::load`]/[`Session::load_as`] directly when targeting an
    /// explicit branch or when fork-from-base semantics are needed.
    pub async fn load_jsonl(&self, data: &str, mode: LoadMode) -> Result<LoadResult> {
        let current_branch = self.active_branch().await;
        let branch = current_branch.as_deref().unwrap_or("main");
        self.load(branch, data, mode).await
    }

    /// Convenience: like [`Session::load_jsonl`] but reading from a file path.
    pub async fn load_jsonl_file(&self, path: &str, mode: LoadMode) -> Result<LoadResult> {
        let current_branch = self.active_branch().await;
        let branch = current_branch.as_deref().unwrap_or("main");
        self.load_file(branch, path, mode).await
    }
}

decide_seam! {
    /// The implicit fork-if-missing branch
    /// create completed durably, before any load staging byte is written.
    /// The load "never happened" yet its target branch exists — a failed
    /// load's surviving empty branch.
    pub static LOAD_POST_BRANCH_CREATE_PRE_STAGE = ("load.post_branch_create_pre_stage", Unreachable, [Fail]);
}

impl Omnigraph {
    fn enforce_load_change(&self, branch: &str, actor: Option<&str>) -> Result<()> {
        self.enforce(
            omnigraph_policy::PolicyAction::Change,
            &omnigraph_policy::ResourceScope::Branch(branch.to_string()),
            actor,
        )
    }

    async fn load_destination_missing(&self, branch: &str) -> Result<bool> {
        let branches = self.branch_list().await.map_err(OmniError::before_effect)?;
        Ok(!branches.iter().any(|name| name == branch))
    }

    /// Authorize a direct load before its explicit writer claim can displace
    /// another writer. A load that creates its destination needs both change
    /// on that branch and branch creation from its base, and claims `main`
    /// for the new branch row. An existing destination needs only change.
    pub async fn load_claim_branch<'a>(
        &self,
        branch: &'a str,
        base: Option<&str>,
        actor: Option<&str>,
    ) -> Result<&'a str> {
        self.enforce_load_change(branch, actor)?;
        if let Some(base) = base
            && branch != "main"
            && self.load_destination_missing(branch).await?
        {
            self.enforce_branch_create_from(base, branch, actor)?;
            return Ok("main");
        }
        Ok(branch)
    }

    fn normalize_load_scope(
        branch: &str,
        base: Option<&str>,
    ) -> Result<(Option<String>, Option<String>)> {
        // Branch convention: `None` represents `main`. A requested base keeps
        // the explicit "main" spelling because it is also returned in the DTO.
        let requested = Self::normalize_branch_name(branch)?;
        let base_branch = match base {
            Some(base) => {
                Some(Self::normalize_branch_name(base)?.unwrap_or_else(|| "main".to_string()))
            }
            None => None,
        };
        Ok((requested, base_branch))
    }
}

impl Session {
    #[deprecated(
        note = "use `load_as` with an explicit `base` for new integrations; ingest retains its parser and branch defaults, but its result follows the current canonical vocabulary"
    )]
    pub async fn ingest(
        &self,
        branch: &str,
        from: Option<&str>,
        data: &str,
        mode: LoadMode,
    ) -> Result<IngestResult> {
        #[allow(deprecated)]
        self.ingest_as(branch, from, data, mode, None).await
    }

    /// Deprecated parser/default shim over the unified `load_as`.
    /// Preserves the ingest branch semantics: `from: None` means fork from
    /// `main`, and the base graph branch is recorded even when the target
    /// already existed. Its result uses the current canonical vocabulary.
    #[deprecated(
        note = "use `load_as` with an explicit `base` for new integrations; ingest retains its parser and branch defaults, but its result follows the current canonical vocabulary"
    )]
    pub async fn ingest_as(
        &self,
        branch: &str,
        from: Option<&str>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
    ) -> Result<IngestResult> {
        let result = self
            .load_as(branch, Some(from.unwrap_or("main")), data, mode, actor_id)
            .await?;
        Ok(result.into_ingest_result(mode))
    }

    #[deprecated(
        note = "use `load_file_as` with an explicit `base` for new integrations; ingest retains its parser and branch defaults, but its result follows the current canonical vocabulary"
    )]
    pub async fn ingest_file(
        &self,
        branch: &str,
        from: Option<&str>,
        path: &str,
        mode: LoadMode,
    ) -> Result<IngestResult> {
        #[allow(deprecated)]
        self.ingest_file_as(branch, from, path, mode, None).await
    }

    #[deprecated(
        note = "use `load_file_as` with an explicit `base` for new integrations; ingest retains its parser and branch defaults, but its result follows the current canonical vocabulary"
    )]
    pub async fn ingest_file_as(
        &self,
        branch: &str,
        from: Option<&str>,
        path: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
    ) -> Result<IngestResult> {
        let result = self
            .load_file_as(branch, Some(from.unwrap_or("main")), path, mode, actor_id)
            .await?;
        Ok(result.into_ingest_result(mode))
    }

    pub async fn load(&self, branch: &str, data: &str, mode: LoadMode) -> Result<LoadResult> {
        self.load_as(branch, None, data, mode, None).await
    }

    pub async fn load_with_receipt(
        &self,
        branch: &str,
        data: &str,
        mode: LoadMode,
    ) -> Result<LoadReceipt> {
        self.load_as_with_receipt(branch, None, data, mode, None)
            .await
    }

    /// Load JSONL data onto `branch`.
    ///
    /// `base` selects the branch-creation behavior: with `Some(base)`, a
    /// missing target branch is forked from `base` first (the former
    /// `ingest` semantics); with `None`, the target branch must already
    /// exist — staging fails on an unknown branch when it resolves the
    /// manifest snapshot, so a typo'd branch name can never create one.
    pub async fn load_as(
        &self,
        branch: &str,
        base: Option<&str>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
    ) -> Result<LoadResult> {
        Ok(self
            .load_as_with_receipt(branch, base, data, mode, actor_id)
            .await?
            .result)
    }

    pub async fn load_as_with_receipt(
        &self,
        branch: &str,
        base: Option<&str>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
    ) -> Result<LoadReceipt> {
        // The embedded API applies no source bound of its own: the lenient
        // loader keeps its bulk-replacement contract (an `overwrite` may exceed
        // the keyed envelope) and the strict batch keeps its parse and Arrow
        // accounting. The doors that carry a source (CLI, HTTP, MCP) bound it.
        self.load_input_as(
            branch,
            base,
            data,
            mode,
            actor_id,
            LoadInputShape::LoaderCompatible,
            LoadOptions::default(),
            self.settings().stage_write_concurrency(),
            HistoryReleaseBytes(self.settings().history_release_bytes()),
            WriteBudget::from_settings(self.settings()),
            self.settings().query_memory_bytes(),
        )
        .await?
        .published()
    }

    /// Load a strict graph-shaped NDJSON batch onto `branch`.
    ///
    /// Each nonblank line must be exactly one node or edge envelope. Unlike
    /// [`Self::load_as`], this boundary rejects duplicate JSON members,
    /// unknown or physical fields, noncanonical supplied ids, and compatibility
    /// coercions. Omitted ids retain ordinary loader semantics: node `@key`
    /// values derive canonical ids and other entities receive generated ids. The
    /// operation otherwise uses the same transaction, validation, and
    /// graph-level publication path as the ordinary loader.
    pub async fn load_graph_batch_as(
        &self,
        branch: &str,
        base: Option<&str>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
    ) -> Result<LoadResult> {
        Ok(self
            .load_graph_batch_as_with_receipt(branch, base, data, mode, actor_id)
            .await?
            .result)
    }

    pub async fn load_graph_batch_as_with_receipt(
        &self,
        branch: &str,
        base: Option<&str>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
    ) -> Result<LoadReceipt> {
        self.load_input_as(
            branch,
            base,
            data,
            mode,
            actor_id,
            LoadInputShape::StrictGraphBatch,
            LoadOptions::default(),
            self.settings().stage_write_concurrency(),
            HistoryReleaseBytes(self.settings().history_release_bytes()),
            WriteBudget::from_settings(self.settings()),
            self.settings().query_memory_bytes(),
        )
        .await?
        .published()
    }

    /// Load JSONL data under `options`: the ordinary loader's records, with a
    /// dry run (`check`) that writes nothing and reports what it would load. A
    /// `skip` load is a strict-batch option; the ordinary loader refuses it.
    pub async fn load_with_options_as(
        &self,
        branch: &str,
        base: Option<&str>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
        options: LoadOptions,
    ) -> Result<LoadOutcome> {
        if matches!(options.on_error, OnError::Skip { .. }) {
            return Err(OmniError::manifest(
                "on_error skip applies to the strict NDJSON door (`omnigraph load`, `POST /load/ndjson`); \
                 the ordinary JSON loader reads one stream of values it cannot resynchronize after a fault"
                    .to_string(),
            ));
        }
        self.load_options_inner(
            branch,
            base,
            data,
            mode,
            actor_id,
            LoadInputShape::LoaderCompatible,
            options,
        )
        .await
    }

    /// Load a strict graph-shaped NDJSON batch under `options`: `check` writes
    /// nothing and reports what the load would do, `skip` rejects record-level
    /// faults (bounded, reported) and loads the rest as one atomic commit.
    pub async fn load_graph_batch_with_options_as(
        &self,
        branch: &str,
        base: Option<&str>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
        options: LoadOptions,
    ) -> Result<LoadOutcome> {
        if matches!(options.on_error, OnError::Skip { .. }) && mode == LoadMode::Overwrite {
            return Err(OmniError::manifest(
                "on_error skip is refused with mode overwrite: overwrite makes each type exactly the \
                 batch's rows, so a rejected record would delete the stored entity it was meant to replace"
                    .to_string(),
            ));
        }
        self.load_options_inner(
            branch,
            base,
            data,
            mode,
            actor_id,
            LoadInputShape::StrictGraphBatch,
            options,
        )
        .await
    }

    async fn load_options_inner(
        &self,
        branch: &str,
        base: Option<&str>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
        shape: LoadInputShape<'_>,
        options: LoadOptions,
    ) -> Result<LoadOutcome> {
        self.load_input_as(
            branch,
            base,
            data,
            mode,
            actor_id,
            shape,
            options,
            self.settings().stage_write_concurrency(),
            HistoryReleaseBytes(self.settings().history_release_bytes()),
            WriteBudget::from_settings(self.settings()),
            self.settings().query_memory_bytes(),
        )
        .await
    }

    /// Run one `load csv` statement onto `branch`: the source object is
    /// authorized by the graph's external Blob policy, bounded by the
    /// session's `load_source_max_bytes` before it is read, parsed typed by the
    /// target's `.pg` declaration, and staged through the same transaction,
    /// admission, validation and publication as a strict NDJSON batch. The
    /// branch must exist; a load statement never forks one.
    pub async fn load_csv_as_with_receipt(
        &self,
        branch: &str,
        request: &CsvLoadRequest,
        actor_id: Option<&str>,
    ) -> Result<LoadReceipt> {
        self.load_input_as(
            branch,
            None,
            "",
            request.mode,
            actor_id,
            LoadInputShape::Csv(request, self.settings().load_source_max_bytes(), self.db()),
            LoadOptions::default(),
            self.settings().stage_write_concurrency(),
            HistoryReleaseBytes(self.settings().history_release_bytes()),
            WriteBudget::from_settings(self.settings()),
            self.settings().query_memory_bytes(),
        )
        .await?
        .published()
    }

    /// Convenience wrapper around [`Self::load_graph_batch_as`] without an
    /// actor or implicit branch creation.
    pub async fn load_graph_batch(
        &self,
        branch: &str,
        data: &str,
        mode: LoadMode,
    ) -> Result<LoadResult> {
        self.load_graph_batch_as(branch, None, data, mode, None)
            .await
    }
}

impl Omnigraph {
    #[allow(clippy::too_many_arguments)]
    async fn load_input_as(
        &self,
        branch: &str,
        base: Option<&str>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
        input_shape: LoadInputShape<'_>,
        options: LoadOptions,
        stage_write_concurrency: usize,
        history_release_bytes: HistoryReleaseBytes,
        write_budget: WriteBudget,
        query_memory_bytes: u64,
    ) -> Result<LoadOutcome> {
        // Engine-layer policy gate (MR-722 fan-out / PR #3). Scope is
        // `Branch(branch)` to match the HTTP-layer Change convention.
        // When a fork happens below, `branch_create_from_as` additionally
        // checks `BranchCreate` — both authorities are genuinely needed
        // for "load into a fresh branch", so the layered check is
        // correct, not redundant.
        self.enforce_load_change(branch, actor_id)?;
        let (requested, base_branch) = Self::normalize_load_scope(branch, base)?;
        // Keep the full load state machine off the stack of every public
        // wrapper and its callers; policy and scope checks precede allocation.
        Box::pin(self.load_as_inner(
            requested,
            base_branch,
            data,
            mode,
            actor_id,
            input_shape,
            options,
            stage_write_concurrency,
            history_release_bytes,
            write_budget,
            query_memory_bytes,
        ))
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn load_as_inner(
        &self,
        requested: Option<String>,
        base_branch: Option<String>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
        input_shape: LoadInputShape<'_>,
        options: LoadOptions,
        stage_write_concurrency: usize,
        history_release_bytes: HistoryReleaseBytes,
        write_budget: WriteBudget,
        query_memory_bytes: u64,
    ) -> Result<LoadOutcome> {
        // Schema/catalog authority is captured once via the `WriteTxn` (plus its
        // cheap trailing identity-marker fence); the only second full validation
        // is the required pre-effect recheck under gates. Per-table resolution
        // performs no additional contract reads.
        // Fork-if-missing only when a base branch was explicitly given.
        // `requested == None` is `main`, which always exists.
        let mut branch_created = false;
        // A check writes nothing, so it never forks the branch: against a
        // missing target it reads the base the fork would start from.
        let mut check_reads_base = false;
        if options.check
            && let (Some(target), Some(_)) = (requested.as_deref(), base_branch.as_deref())
            && self.load_destination_missing(target).await?
        {
            check_reads_base = true;
        }
        if !options.check
            && let (Some(target), Some(base_name)) = (requested.as_deref(), base_branch.as_deref())
            && self.load_destination_missing(target).await?
        {
            self.branch_create_from_as(crate::db::ReadTarget::branch(base_name), target, actor_id)
                .await?;
            branch_created = true;
            // The implicit fork is durable before the load stages its rows.
            fail(&LOAD_POST_BRANCH_CREATE_PRE_STAGE)
                .map_err(OmniError::after_earlier_publication)?;
        }
        // Direct-to-target writes: no Run state machine, no `__run__` staging
        // branch. Cross-table OCC is enforced by the publisher's
        // `expected_table_versions` CAS inside the load attempt.
        let read_branch = if check_reads_base {
            base_branch.as_deref()
        } else {
            requested.as_deref()
        };
        let mut outcome = self
            .load_direct_on_branch(
                read_branch,
                data,
                mode,
                actor_id,
                input_shape,
                options,
                stage_write_concurrency,
                history_release_bytes,
                write_budget,
                query_memory_bytes,
            )
            .await
            .map_err(|error| {
                // The fork published on its own, so every failure of the rows
                // follows it.
                if branch_created {
                    error.after_earlier_publication()
                } else {
                    error
                }
            })?;
        {
            let result = outcome.result_mut();
            result.branch = requested.unwrap_or_else(|| "main".to_string());
            result.base_branch = base_branch;
            result.branch_created = branch_created;
        }
        if let LoadOutcome::Published(receipt) = &mut outcome {
            receipt.index_status = self
                .load_index_status(&receipt.result, &receipt.commit.graph_commit_id)
                .await;
        }
        Ok(outcome)
    }
}

impl Omnigraph {
    /// The declared indexes of the types `loaded` touched whose state asks for
    /// action, on the branch it landed on. The load is already published, so a
    /// failed check is logged and reported as [`LoadIndexStatus::Failed`],
    /// never as a failed load.
    async fn load_index_status(&self, loaded: &LoadResult, commit_id: &str) -> LoadIndexStatus {
        let touched: std::collections::BTreeSet<String> = loaded
            .nodes_loaded
            .keys()
            .map(|name| format!("node:{name}"))
            .chain(
                loaded
                    .edges_loaded
                    .keys()
                    .map(|name| format!("edge:{name}")),
            )
            .collect();
        // Unprobed: this runs after every load, so it stays a metadata read.
        // At the load's own commit: a commit that lands afterwards (an index
        // build, another load) is not this load's state.
        match self
            .index_status_unprobed_at_commit(&loaded.branch, commit_id, Some(&touched))
            .await
        {
            Ok(report) => LoadIndexStatus::Checked(report.needing_attention().cloned().collect()),
            Err(error) => {
                tracing::warn!(
                    branch = %loaded.branch,
                    error = %error,
                    "load: the index status check after the load failed"
                );
                LoadIndexStatus::Failed(error.to_string())
            }
        }
    }
}

impl Session {
    pub async fn load_file(&self, branch: &str, path: &str, mode: LoadMode) -> Result<LoadResult> {
        self.load_file_as(branch, None, path, mode, None).await
    }

    /// Read a file into memory and delegate to `load_as`. Used by the CLI's
    /// `omnigraph load` so file-path-based writes flow through the same
    /// engine-layer policy gate as in-memory `load_as` calls.
    pub async fn load_file_as(
        &self,
        branch: &str,
        base: Option<&str>,
        path: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
    ) -> Result<LoadResult> {
        let data = std::fs::read_to_string(path).map_err(OmniError::Io)?;
        self.load_as(branch, base, &data, mode, actor_id).await
    }

    pub async fn load_file_as_with_receipt(
        &self,
        branch: &str,
        base: Option<&str>,
        path: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
    ) -> Result<LoadReceipt> {
        let data = std::fs::read_to_string(path).map_err(OmniError::Io)?;
        self.load_as_with_receipt(branch, base, &data, mode, actor_id)
            .await
    }

    /// [`read_load_source_file`] under this session's `load_source_max_bytes`.
    pub fn read_load_source_file(&self, path: &str) -> Result<String> {
        read_load_source_file(path, self.settings().load_source_max_bytes())
    }
}

/// Read a JSONL source file for a load under the one source rule: its length,
/// from file metadata, is checked against `limit` (`load_source_max_bytes`)
/// before a byte is read, and the read itself stops one byte past the limit,
/// so a file that grows between the check and the read is still refused
/// without being held whole. Needs no open graph, so a caller can refuse
/// before it opens storage.
pub fn read_load_source_file(path: &str, limit: u64) -> Result<String> {
    use std::io::Read;
    let file = std::fs::File::open(path).map_err(OmniError::Io)?;
    check_load_source_len(file.metadata().map_err(OmniError::Io)?.len(), limit)?;
    let mut bytes = Vec::new();
    file.take(limit.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(OmniError::Io)?;
    check_load_source_len(bytes.len() as u64, limit)?;
    String::from_utf8(bytes).map_err(|error| {
        OmniError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            error.utf8_error(),
        ))
    })
}

/// Refuse a load source of `len` bytes over `limit`, the session's
/// `load_source_max_bytes`. Every door that reads a JSONL source calls this
/// before it parses; the refusal is `resource_limit` with the resource
/// `load_source_bytes`, whose text names the setting and the CSV bulk path.
pub fn check_load_source_len(len: u64, limit: u64) -> Result<()> {
    if len > limit {
        return Err(OmniError::load_source_over_budget(limit, len));
    }
    Ok(())
}

impl Omnigraph {
    async fn load_direct_on_branch(
        &self,
        branch: Option<&str>,
        data: &str,
        mode: LoadMode,
        actor_id: Option<&str>,
        input_shape: LoadInputShape<'_>,
        options: LoadOptions,
        stage_write_concurrency: usize,
        history_release_bytes: HistoryReleaseBytes,
        write_budget: WriteBudget,
        query_memory_bytes: u64,
    ) -> Result<LoadOutcome> {
        load_jsonl_data(
            self,
            branch,
            data,
            mode,
            actor_id,
            input_shape,
            options,
            stage_write_concurrency,
            history_release_bytes,
            write_budget,
            query_memory_bytes,
        )
        .await
    }
}

impl LoadMode {
    pub fn as_str(self) -> &'static str {
        match self {
            LoadMode::Overwrite => "overwrite",
            LoadMode::Insert => "insert",
            LoadMode::Upsert => "upsert",
            LoadMode::Replace => "replace",
        }
    }
}

impl LoadResult {
    fn into_ingest_result(self, mode: LoadMode) -> IngestResult {
        let declarations = self.to_ingest_declarations();
        IngestResult {
            branch: self.branch,
            base_branch: self.base_branch.unwrap_or_else(|| "main".to_string()),
            branch_created: self.branch_created,
            mode,
            declarations,
        }
    }

    pub fn to_ingest_declarations(&self) -> Vec<IngestDeclarationResult> {
        let mut declarations = self
            .nodes_loaded
            .iter()
            .map(|(type_name, entities_loaded)| IngestDeclarationResult {
                type_key: format!("node:{type_name}"),
                entities_loaded: *entities_loaded,
            })
            .chain(
                self.edges_loaded
                    .iter()
                    .map(|(edge_name, entities_loaded)| IngestDeclarationResult {
                        type_key: format!("edge:{edge_name}"),
                        entities_loaded: *entities_loaded,
                    }),
            )
            .collect::<Vec<_>>();
        declarations.sort_by(|a, b| a.type_key.cmp(&b.type_key));
        declarations
    }
}

async fn load_jsonl_data(
    db: &Omnigraph,
    branch: Option<&str>,
    data: &str,
    mode: LoadMode,
    actor_id: Option<&str>,
    input_shape: LoadInputShape<'_>,
    options: LoadOptions,
    stage_write_concurrency: usize,
    history_release_bytes: HistoryReleaseBytes,
    write_budget: WriteBudget,
    query_memory_bytes: u64,
) -> Result<LoadOutcome> {
    // Every public load entry point already owns a stable `&str` payload
    // (`load_file_as` reads its file once). Replay that slice directly on a
    // pre-effect retry; copying it into a second raw byte buffer would double
    // peak input memory before the parser's per-type materialization.
    let memory = crate::engine::LoadMemory::new(query_memory_bytes)?;
    let csv_input;
    let input = match input_shape {
        LoadInputShape::LoaderCompatible => LoadAttemptInput::LoaderCompatible,
        LoadInputShape::StrictGraphBatch => LoadAttemptInput::StrictGraphBatch,
        LoadInputShape::Csv(request, source_max_bytes, handle) => {
            csv_input = CsvInput {
                bytes: Arc::new(csv::probe_csv_source(db, request, source_max_bytes).await?),
                source_max_bytes,
                source_charge: Arc::new(memory.charge("load source")?),
                capture: tokio::sync::OnceCell::new(),
            };
            LoadAttemptInput::Csv(request, &csv_input, handle)
        }
    };
    let mut reprepares = crate::db::reprepare::PreEffectReprepares::begin(db, branch, "load");
    loop {
        let replay = BufReader::new(Cursor::new(data.as_bytes()));
        let first_attempt = reprepares.is_first();
        let result = crate::db::write_queue::preparing(load_jsonl_reader_once(
            db,
            branch,
            replay,
            mode,
            actor_id,
            input,
            options,
            stage_write_concurrency,
            history_release_bytes,
            first_attempt,
            write_budget,
            &memory,
            reprepares.attempt(),
        ))
        .await;
        match result {
            Err(err) if reprepares.may_prepare_again(&err) => {
                reprepares.prepare_again().await?;
            }
            result => return result,
        }
    }
}

/// Retain CSV append/merge input against the shared keyed-write ceiling.
fn admit_csv_batches(
    prepared: &csv::PreparedCsvBatch,
    mut prepared_keyed_bytes: u64,
    write_budget: WriteBudget,
) -> Result<u64> {
    for batch in &prepared.batches {
        prepared_keyed_bytes = retain_keyed_batch(prepared_keyed_bytes, batch, write_budget)?;
    }
    Ok(prepared_keyed_bytes)
}

async fn load_jsonl_reader_once<R: BufRead>(
    db: &Omnigraph,
    branch: Option<&str>,
    reader: R,
    mode: LoadMode,
    actor_id: Option<&str>,
    input: LoadAttemptInput<'_>,
    options: LoadOptions,
    stage_write_concurrency: usize,
    history_release_bytes: HistoryReleaseBytes,
    first_attempt: bool,
    write_budget: WriteBudget,
    memory: &crate::engine::LoadMemory,
    attempt: &mut crate::db::reprepare::WriteAttempt,
) -> Result<LoadOutcome> {
    let started = std::time::Instant::now();
    let mut rejects = RejectCollector::new(options.on_error);
    // Capture the manifest/schema authority before interpreting any input. The
    // catalog rides the WriteTxn and was built from the exact accepted IR named
    // by its schema token; a long-lived handle's global catalog may legitimately
    // lag a schema apply completed through another handle.
    let txn = db.open_write_txn(branch).await.map_err(|error| {
        if first_attempt {
            error.before_effect()
        } else {
            error.without_pre_effect_evidence()
        }
    })?;
    // An overwrite replaces the rows it finds; an append or a merge only
    // adds or upserts by key (`WriteAttempt::admit`).
    attempt.admit(&txn, matches!(mode, LoadMode::Overwrite))?;
    let catalog = Arc::clone(&txn.catalog);
    let snapshot = txn.base.clone();
    let mut planning = snapshot.clone();
    planning.set_read_caches(crate::db::manifest::SnapshotReadCaches {
        session: db.read_caches().session.clone(),
        handles: db.read_caches().handles.clone(),
        table_wrapper: None,
    });

    // Phase 1: Parse all lines, spool into per-type collections
    let mut node_rows: HashMap<String, Vec<JsonValue>> = HashMap::new();
    let mut edge_rows: HashMap<String, Vec<(String, String, JsonValue)>> = HashMap::new();
    let mut strict_rows = StrictGraphRows::default();
    let mut keyed_input_budget = KeyedInputBudget {
        write_budget,
        ..KeyedInputBudget::default()
    };
    // Strict syntax is independent of the keyed-write transaction ceiling.
    // Insert/Upsert/Replace route through the bounded keyed adapter; Overwrite stages a
    // Lance replacement transaction and must retain the bulk-replacement
    // contract. Strict normalization still preflights its Arrow allocation.
    let bounded_keyed_input = matches!(
        mode,
        LoadMode::Insert | LoadMode::Upsert | LoadMode::Replace
    );

    let csv_buffers = memory.charge("load CSV input")?;
    let mut csv_batch = None;
    let mut load_plan = None;
    let mut csv_judged = None;
    let mut executed = LoadExecuted::default();
    if let LoadAttemptInput::Csv(request, source, handle) = input {
        executed.partitions = 1;
        executed.source_bytes = source.bytes.size();
        let decision = plan_load(
            &catalog,
            &planning,
            request,
            source.bytes.size(),
            memory.limit(),
            write_budget.bytes(),
            stage_write_concurrency,
        )
        .await?;
        if mode == LoadMode::Overwrite {
            return Box::pin(load_csv_overwrite_plan(
                handle,
                txn,
                &snapshot,
                branch,
                request,
                &source.bytes,
                decision,
                actor_id,
                history_release_bytes,
                write_budget,
                stage_write_concurrency,
                memory,
                executed,
                attempt,
            ))
            .await
            .map(LoadOutcome::Published);
        }
        let (judged, explain) = crate::validate::plan::judged_table(
            decision,
            request.target.table_key(),
            if matches!(mode, LoadMode::Upsert | LoadMode::Replace) {
                DeltaClass::Upsert
            } else {
                DeltaClass::Insert
            },
            Vec::new(),
        )?;
        load_plan = Some(explain);
        csv_judged = Some(judged);
        let capture = source.capture(request).await?;
        let decoding = memory.charge("load CSV decoding")?;
        let prepared = csv::prepare_csv_batches(&catalog, request, capture, &mut |bytes| {
            decoding.grow(bytes)
        })?;
        for batch in &prepared.batches {
            csv_buffers.hold(batch)?;
        }
        csv_batch = Some(prepared);
    } else if matches!(input, LoadAttemptInput::StrictGraphBatch) {
        strict_rows = parse_strict_graph_rows(
            reader,
            &catalog,
            bounded_keyed_input,
            &mut keyed_input_budget,
            &mut rejects,
        )?;
    } else {
        // Parse a stream of JSON values. Accepts both compact JSONL (one object
        // per line) and pretty-printed JSON where a single object spans multiple
        // lines — serde's streaming deserializer treats any whitespace (including
        // newlines) between top-level values as a separator.
        for (idx, parsed) in serde_json::Deserializer::from_reader(reader)
            .into_iter::<JsonValue>()
            .enumerate()
        {
            let record_num = idx + 1;
            let mut value: JsonValue = parsed.map_err(|e| {
                OmniError::manifest(format!("invalid JSON at record {}: {}", record_num, e))
            })?;

            if let Some(type_name) = value
                .get("type")
                .and_then(|v| v.as_str())
                .map(str::to_string)
            {
                if !catalog.node_types.contains_key(&type_name) {
                    return Err(OmniError::manifest(format!(
                        "record {}: unknown node type '{}'",
                        record_num, type_name
                    )));
                }
                let identity = take_lenient_identity(&mut value, record_num)?;
                let mut data = value
                    .get_mut("data")
                    .map(JsonValue::take)
                    .unwrap_or(JsonValue::Object(serde_json::Map::new()));
                let object = data.as_object_mut().ok_or_else(|| {
                    OmniError::manifest(format!("record {record_num}: 'data' must be an object"))
                })?;
                place_identity(
                    format_args!("record {record_num}"),
                    object,
                    identity,
                    &catalog.node_types[&type_name].properties,
                    catalog.system_columns,
                )?;
                if bounded_keyed_input {
                    account_keyed_json_row(
                        &format!("node:{type_name}"),
                        &data,
                        0,
                        &catalog.node_types[&type_name].properties,
                        &mut keyed_input_budget,
                    )?;
                }
                node_rows.entry(type_name).or_default().push(data);
            } else if let Some(edge_name) = value
                .get("edge")
                .and_then(|v| v.as_str())
                .map(str::to_string)
            {
                if catalog.lookup_edge_by_name(&edge_name).is_none() {
                    return Err(OmniError::manifest(format!(
                        "record {}: unknown edge type '{}'",
                        record_num, edge_name
                    )));
                }
                let from = value
                    .get("from")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        OmniError::manifest(format!("record {}: edge missing 'from'", record_num))
                    })?
                    .to_string();
                let to = value
                    .get("to")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        OmniError::manifest(format!("record {}: edge missing 'to'", record_num))
                    })?
                    .to_string();
                let identity = take_lenient_identity(&mut value, record_num)?;
                let mut data = value
                    .get_mut("data")
                    .map(JsonValue::take)
                    .unwrap_or(JsonValue::Object(serde_json::Map::new()));
                let object = data.as_object_mut().ok_or_else(|| {
                    OmniError::manifest(format!("record {record_num}: 'data' must be an object"))
                })?;
                let edge_type = catalog.lookup_edge_by_name(&edge_name).unwrap();
                place_identity(
                    format_args!("record {record_num}"),
                    object,
                    identity,
                    &edge_type.properties,
                    catalog.system_columns,
                )?;
                let canonical = edge_type.name.clone();
                if bounded_keyed_input {
                    account_keyed_json_row(
                        &format!("edge:{canonical}"),
                        &data,
                        from.len().saturating_add(to.len()),
                        &edge_type.properties,
                        &mut keyed_input_budget,
                    )?;
                }
                edge_rows
                    .entry(canonical)
                    .or_default()
                    .push((from, to, data));
            } else {
                return Err(OmniError::manifest(format!(
                    "record {}: expected 'type' or 'edge' field",
                    record_num
                )));
            }
        }
    }

    let parse_elapsed = started.elapsed();
    // Phase 2: Build per-type RecordBatches and accumulate into the
    // staging pipeline. Batches go into an in-memory accumulator and a
    // single `stage_*` + `commit_staged` per touched table runs at
    // end-of-load — a mid-load failure (RI / cardinality violation) leaves
    // Lance HEAD untouched. `LoadMode::Overwrite` uses Lance's staged
    // `Overwrite` transaction rather than the former truncate-then-append
    // inline path.

    let mut result = LoadResult::default();
    // The branch-wide WriteTxn captured above is threaded through every table
    // open and the manifest publish, so the parsed batches, validation catalog,
    // base snapshot, native branch identity, exact graph head, and schema
    // identity form one immutable authority unit.
    let mut staging = MutationStaging::new(write_budget);
    let pending_mode = match mode {
        // An `upsert` load's omitted cells are filled from the stored rows
        // before staging, so it stages through the same whole-row upsert.
        LoadMode::Upsert | LoadMode::Replace => PendingMode::Upsert,
        // Append mode is a strict exact-id insert. Every physical graph table
        // has `id` as its Lance PK in format v6, including edges and node types
        // without a user-declared @key; no keyed table has an Append side door.
        // Merge mode applies last-write-wins source dedupe before fenced upsert.
        LoadMode::Insert => PendingMode::StrictInsert,
        LoadMode::Overwrite => PendingMode::Overwrite,
    };
    // Map LoadMode to the early table-version policy. Append/Merge may stage
    // reclaimable files before the effect gates, then revalidate the complete
    // branch token and fully reprepare on a bounded pre-effect conflict.
    // Overwrite keeps the strict early check because it replaces the image; its
    // later branch-wide mismatch surfaces `ReadSetChanged` without replay.
    let load_op_kind = match mode {
        LoadMode::Insert => crate::db::MutationOpKind::Insert,
        LoadMode::Upsert | LoadMode::Replace => crate::db::MutationOpKind::Merge,
        LoadMode::Overwrite => crate::db::MutationOpKind::SchemaRewrite,
    };
    let StrictGraphRows {
        nodes: mut strict_nodes,
        edges: mut strict_edges,
        node_lines,
        edge_lines,
    } = strict_rows;
    // A `skip` load types each record alone, so a fault one record carries is
    // rejected by its line instead of failing the whole batch.
    if rejects.skipping() {
        reject_faulty_strict_records(
            &catalog,
            &mut strict_nodes,
            &node_lines,
            &mut strict_edges,
            &edge_lines,
            &mut rejects,
            write_budget,
            mode == LoadMode::Upsert,
        )?;
    }
    let validate_started = std::time::Instant::now();

    // Phase 2a: build and validate every node batch up front. Cheap and
    // synchronous — surfaces validation errors before any S3 traffic.
    let mut node_id_remap = TypedNodeIdRemap::default();
    let mut prepared_keyed_bytes = 0;
    // An `upsert` load keeps the properties a record omits on an existing key:
    // each batch is built on its type's relaxed schema beside the cells its
    // records leave out, which Phase 2b fills from the stored rows.
    let keep_omitted = mode == LoadMode::Upsert;
    let mut prepared_nodes: Vec<PreparedTypeBatches> =
        Vec::with_capacity(node_rows.len().saturating_add(strict_nodes.len()));
    let mut __dst_nr: Vec<_> = node_rows.into_iter().collect();
    __dst_nr.sort_by(|a, b| a.0.cmp(&b.0));
    for (type_name, rows) in __dst_nr {
        let (node_type, omitted) = relaxed_node_type(
            &catalog.node_types[&type_name],
            rows.iter(),
            catalog.system_columns,
            keep_omitted,
        );
        let batch = build_node_batch(
            &node_type,
            &rows,
            &mut node_id_remap,
            catalog.system_columns,
            write_budget,
        )?;
        if bounded_keyed_input {
            prepared_keyed_bytes = retain_keyed_batch(prepared_keyed_bytes, &batch, write_budget)?;
        }
        // Validation (value/enum/unique) runs end-of-load via the evaluator.
        let loaded_count = batch.num_rows();
        let table_key = format!("node:{}", type_name);
        let _entry = snapshot
            .dataset(&table_key)
            .ok_or_else(|| OmniError::manifest(missing_graph_type_at_snapshot(&table_key)))?;
        prepared_nodes.push((type_name, table_key, vec![(batch, omitted)], loaded_count));
    }
    let mut __dst_sn: Vec<_> = strict_nodes.into_iter().collect();
    __dst_sn.sort_by(|a, b| a.0.cmp(&b.0));
    for (type_name, rows) in __dst_sn {
        let table_key = format!("node:{type_name}");
        let _entry = snapshot
            .dataset(&table_key)
            .ok_or_else(|| OmniError::manifest(missing_graph_type_at_snapshot(&table_key)))?;
        let (batch, omitted) =
            normalize_strict_json_rows(&catalog, &table_key, &rows, write_budget, keep_omitted)?;
        if bounded_keyed_input {
            prepared_keyed_bytes = retain_keyed_batch(prepared_keyed_bytes, &batch, write_budget)?;
        }
        let loaded_count = batch.num_rows();
        prepared_nodes.push((type_name, table_key, vec![(batch, omitted)], loaded_count));
    }
    if let Some(prepared) = csv_batch.take_if(|prepared| !prepared.is_edge) {
        let _entry = snapshot.dataset(&prepared.table_key).ok_or_else(|| {
            OmniError::manifest(missing_graph_type_at_snapshot(&prepared.table_key))
        })?;
        prepared_keyed_bytes = admit_csv_batches(&prepared, prepared_keyed_bytes, write_budget)?;
        let batches = prepared.batches_with_omitted_cells();
        prepared_nodes.push((
            prepared.type_name,
            prepared.table_key,
            batches,
            prepared.rows,
        ));
    }

    // Phase 2b: accumulate every node type in memory. Fragment writes are
    // delayed until after all validation succeeds.
    let retained = load_plan
        .as_ref()
        .map(|_| memory.charge("load retained input"))
        .transpose()?;
    let mut staged_bytes = 0_u64;
    for (type_name, table_key, batches, loaded_count) in prepared_nodes {
        // The loader only needs the captured expected version (the publisher's
        // CAS fence) for `ensure_path` — it discards the handle. With a
        // non-strict load op (Merge/Append) and a `WriteTxn`, collapse #1 skips
        // the dataset open and returns the pinned base version directly.
        let opened = db
            .open_for_mutation_on_branch(branch, &table_key, load_op_kind, Some(&txn))
            .await?;
        staging.ensure_path(
            &table_key,
            opened.identity,
            opened.full_path,
            opened.table_branch,
            opened.pinned_native_ref,
            opened.entry,
            opened.expected_version,
            load_op_kind,
        )?;
        for (batch, omitted) in batches {
            let batch = if omitted.is_empty() {
                batch
            } else {
                keep_omitted_load_properties(db, &staging, &catalog, &table_key, batch, &omitted)
                    .await?
            };
            if let Some(retained) = &retained {
                retained.hold(&batch)?;
                staged_bytes = staged_bytes
                    .saturating_add(crate::table_store::write_batch_bytes(&batch)?.rows);
            }
            let schema = batch.schema();
            staging.append_batch(&table_key, schema, pending_mode, batch)?;
        }
        result.nodes_loaded.insert(type_name, loaded_count);
    }

    // Phase 2d: build edge batches. Edge referential integrity (and the rest)
    // runs end-of-load via the unified evaluator, below.
    let mut prepared_edges: Vec<PreparedTypeBatches> =
        Vec::with_capacity(edge_rows.len().saturating_add(strict_edges.len()));
    let mut __dst_er: Vec<_> = edge_rows.into_iter().collect();
    __dst_er.sort_by(|a, b| a.0.cmp(&b.0));
    for (edge_name, rows) in __dst_er {
        let (edge_type, omitted) = relaxed_edge_type(
            &catalog.edge_types[&edge_name],
            rows.iter().map(|(_, _, data)| data),
            catalog.system_columns,
            keep_omitted,
        );
        let batch = build_edge_batch(
            &edge_type,
            &rows,
            &node_id_remap,
            catalog.system_columns,
            write_budget,
        )?;
        if bounded_keyed_input {
            prepared_keyed_bytes = retain_keyed_batch(prepared_keyed_bytes, &batch, write_budget)?;
        }
        // Validation (enum/unique, edge-RI, @card) runs end-of-load via the evaluator.
        let loaded_count = batch.num_rows();
        let table_key = format!("edge:{}", edge_name);
        let _entry = snapshot
            .dataset(&table_key)
            .ok_or_else(|| OmniError::manifest(missing_graph_type_at_snapshot(&table_key)))?;
        prepared_edges.push((edge_name, table_key, vec![(batch, omitted)], loaded_count));
    }
    let mut __dst_se: Vec<_> = strict_edges.into_iter().collect();
    __dst_se.sort_by(|a, b| a.0.cmp(&b.0));
    for (edge_name, rows) in __dst_se {
        let table_key = format!("edge:{edge_name}");
        let _entry = snapshot
            .dataset(&table_key)
            .ok_or_else(|| OmniError::manifest(missing_graph_type_at_snapshot(&table_key)))?;
        let (batch, omitted) =
            normalize_strict_json_rows(&catalog, &table_key, &rows, write_budget, keep_omitted)?;
        if bounded_keyed_input {
            prepared_keyed_bytes = retain_keyed_batch(prepared_keyed_bytes, &batch, write_budget)?;
        }
        let loaded_count = batch.num_rows();
        prepared_edges.push((edge_name, table_key, vec![(batch, omitted)], loaded_count));
    }
    if let Some(prepared) = csv_batch.take_if(|prepared| prepared.is_edge) {
        let _entry = snapshot.dataset(&prepared.table_key).ok_or_else(|| {
            OmniError::manifest(missing_graph_type_at_snapshot(&prepared.table_key))
        })?;
        admit_csv_batches(&prepared, prepared_keyed_bytes, write_budget)?;
        let batches = prepared.batches_with_omitted_cells();
        prepared_edges.push((
            prepared.type_name,
            prepared.table_key,
            batches,
            prepared.rows,
        ));
    }

    // Phase 2e: accumulate every edge type. Same dispatch as Phase 2b.
    for (edge_name, table_key, batches, loaded_count) in prepared_edges {
        // Same as the node phase: only the captured expected version is used;
        // collapse #1 skips the open for a non-strict load op under a `WriteTxn`.
        let opened = db
            .open_for_mutation_on_branch(branch, &table_key, load_op_kind, Some(&txn))
            .await?;
        staging.ensure_path(
            &table_key,
            opened.identity,
            opened.full_path,
            opened.table_branch,
            opened.pinned_native_ref,
            opened.entry,
            opened.expected_version,
            load_op_kind,
        )?;
        for (batch, omitted) in batches {
            let batch = if omitted.is_empty() {
                batch
            } else {
                keep_omitted_load_properties(db, &staging, &catalog, &table_key, batch, &omitted)
                    .await?
            };
            if let Some(retained) = &retained {
                retained.hold(&batch)?;
                staged_bytes = staged_bytes
                    .saturating_add(crate::table_store::write_batch_bytes(&batch)?.rows);
            }
            let schema = batch.schema();
            staging.append_batch(&table_key, schema, pending_mode, batch)?;
        }
        result.edges_loaded.insert(edge_name, loaded_count);
    }

    let mut tables: Vec<WriteTable> = staging
        .pending
        .iter()
        .filter(|(_, pending)| !pending.batches.is_empty())
        .map(|(table, pending)| WriteTable {
            table: table.clone(),
            delta: match pending_mode {
                PendingMode::StrictInsert => DeltaClass::Insert,
                PendingMode::Upsert => DeltaClass::Upsert,
                PendingMode::Overwrite => DeltaClass::Replace,
                // A load never stages a column patch; an update's patch of
                // present rows is an upsert to the judge.
                PendingMode::ColumnPatch => DeltaClass::Upsert,
            },
            rows: pending.batches.iter().map(|b| b.num_rows() as u64).sum(),
            deleted_ids: Vec::new(),
        })
        .collect();
    tables.sort_by(|a, b| judgment_rank(&a.table).cmp(&judgment_rank(&b.table)));
    let batches: Vec<Vec<RecordBatch>> = tables
        .iter()
        .map(|table| staging.pending_batches(&table.table).to_vec())
        .collect();
    let (judged, validated): (Vec<_>, Vec<_>) = match csv_judged {
        Some(judged) => {
            if tables.len() != 1 || tables[0].table != judged.table {
                return Err(OmniError::manifest_internal(format!(
                    "load csv into {}: the load staged {} tables",
                    judged.table,
                    tables.len()
                )));
            }
            (vec![judged], Vec::new())
        }
        None if tables.is_empty() => (Vec::new(), Vec::new()),
        None => crate::validate::plan::plan_write(
            &planning,
            &catalog,
            WriteKind::Load,
            CommittedSide::Base,
            tables,
            write_budget.bytes(),
        )
        .await?
        .into_iter()
        .unzip(),
    };
    let loaded_rows: usize = result
        .nodes_loaded
        .values()
        .chain(result.edges_loaded.values())
        .sum();
    let validation = retained
        .as_ref()
        .map(|_| memory.charge("load validation"))
        .transpose()?;
    if let Some(validation) = &validation {
        validation.entries::<String>(loaded_rows.saturating_mul(VALIDATION_ENTRIES_PER_ROW))?;
    }
    if !judged.is_empty() {
        let judge = WriteJudge {
            tables: judged,
            committed: JudgedSide::Base(snapshot.clone()),
            write_budget,
            catalog: Arc::clone(&catalog),
            report: Report::First,
            repeat: RepeatRule::for_write(WriteKind::Load),
        };
        let mut admit_reuse = || {
            memory
                .admit_read_reuse()
                .and_then(|admitted| read_reuse::LoadReadReuse::new(db, &snapshot, admitted))
        };
        let mut removed_id_budget = DeletedIdBudget::new(write_budget);
        let mut admit_removed = |id: &str| removed_id_budget.retain(id);
        let retained_edges = retained
            .as_ref()
            .map(|_| memory.charge("load retained edges"))
            .transpose()?;
        let mut admit_retained = |batch: &RecordBatch| match &retained_edges {
            Some(charge) => charge.hold(batch),
            None => Ok(()),
        };
        judge
            .judge_batches(
                db,
                batches,
                &mut LoadAdmission {
                    phase: None,
                    bytes: None,
                    reuse: Some(&mut admit_reuse),
                    removed: &mut admit_removed,
                    retained: &mut admit_retained,
                },
            )
            .await?;
    }
    drop(validation);
    executed.rows = loaded_rows as u64;
    let validate_elapsed = validate_started.elapsed();
    // A check ends here: every validation and resolution has run against the
    // pinned base, and nothing has been staged or published.
    // A load that rejected every record has nothing to publish: it makes no
    // commit and says so, where an empty load of no records still publishes
    // its empty commit (`G6`).
    let nothing_accepted = rejects.total() > 0 && loaded_rows == 0;
    if options.check || nothing_accepted {
        let timings = LoadTimings {
            parse_ms: parse_elapsed.as_millis() as u64,
            validate_ms: validate_elapsed.as_millis() as u64,
            commit_ms: 0,
            total_ms: started.elapsed().as_millis() as u64,
        };
        let unpublished = UnpublishedLoad {
            result,
            validated,
            diagnostics: rejects.into_diagnostics(timings),
        };
        return Ok(if options.check {
            LoadOutcome::Checked(unpublished)
        } else {
            LoadOutcome::NothingAccepted(unpublished)
        });
    }
    let commit_started = std::time::Instant::now();

    let staging_charge = retained
        .as_ref()
        .map(|_| memory.charge("load staging"))
        .transpose()?;
    if let Some(staging_charge) = &staging_charge {
        staging_charge.grow(staged_bytes)?;
    }
    // From the first staged file to the publisher call nothing is
    // graph-visible: a failure is definite (`Unpublished`) whatever its cause.
    let staged = staging
        .stage_all_with_concurrency(db, branch, stage_write_concurrency)
        .await
        .map_err(OmniError::unpublished)?;
    let commit = publish_staged_load(
        db,
        staged,
        &txn,
        branch,
        actor_id,
        history_release_bytes,
        attempt,
    )
    .await?;

    let timings = LoadTimings {
        parse_ms: parse_elapsed.as_millis() as u64,
        validate_ms: validate_elapsed.as_millis() as u64,
        commit_ms: commit_started.elapsed().as_millis() as u64,
        total_ms: started.elapsed().as_millis() as u64,
    };
    Ok(LoadOutcome::Published(LoadReceipt {
        result,
        commit,
        plan: load_plan,
        executed,
        validated,
        index_status: LoadIndexStatus::NotChecked,
        diagnostics: rejects.into_diagnostics(timings),
    }))
}

/// Type each strict record alone and reject the ones that carry a fault of
/// their own ([`Fault::Record`]), by source line: a value its type refuses, a
/// constraint on the entity's own values (`@range`, `@check`, an enum), a
/// missing required property or key, an unknown property. Then reject each edge
/// whose endpoint was rejected, with the reason `endpoint rejected at line N`:
/// the edge cannot load without its node, and the rejected node is the cause,
/// so the edge counts against the bound too. A fault of the set (a duplicate
/// key, an endpoint that exists nowhere, a cardinality) is the judge's, later,
/// and is never skipped; an error that is not a record's propagates.
///
/// An endpoint is identified only when the rejected record named it (its `id`,
/// or its `@key` values): a record rejected before its identity was read (a
/// line that does not parse) leaves its edges to the judge, which refuses the
/// load for an endpoint that exists nowhere. An edge to a rejected record is
/// rejected even if an older node of that id is stored: the load asked to
/// replace that node and did not.
fn reject_faulty_strict_records(
    catalog: &Catalog,
    nodes: &mut HashMap<String, Vec<JsonValue>>,
    node_lines: &HashMap<String, Vec<usize>>,
    edges: &mut HashMap<String, Vec<JsonValue>>,
    edge_lines: &HashMap<String, Vec<usize>>,
    rejects: &mut RejectCollector,
    write_budget: WriteBudget,
    keep_omitted: bool,
) -> Result<()> {
    let line_of = |lines: &HashMap<String, Vec<usize>>, name: &str, index: usize| {
        lines
            .get(name)
            .and_then(|lines| lines.get(index))
            .copied()
            .unwrap_or(0)
    };
    // (node type, id) of every rejected node, with the line it sat on.
    let mut rejected_nodes: HashMap<(String, String), usize> = HashMap::new();

    let mut names: Vec<String> = nodes.keys().cloned().collect();
    names.sort();
    for name in names {
        let originals = nodes.remove(&name).unwrap_or_default();
        let mut kept = Vec::with_capacity(originals.len());
        for (index, row) in originals.into_iter().enumerate() {
            match record_fault(
                catalog,
                &format!("node:{name}"),
                &row,
                write_budget,
                keep_omitted,
            )? {
                None => kept.push(row),
                Some(reason) => {
                    let line = line_of(node_lines, &name, index);
                    if let Some(id) = rejected_node_id(catalog, &name, &row, write_budget) {
                        rejected_nodes.entry((name.clone(), id)).or_insert(line);
                    }
                    rejects.reject(line, reason)?;
                }
            }
        }
        if !kept.is_empty() {
            nodes.insert(name, kept);
        }
    }

    let columns = catalog.system_columns;
    let mut names: Vec<String> = edges.keys().cloned().collect();
    names.sort();
    for name in names {
        let edge_type = catalog.edge_types.get(&name);
        let originals = edges.remove(&name).unwrap_or_default();
        let mut kept = Vec::with_capacity(originals.len());
        for (index, row) in originals.into_iter().enumerate() {
            let line = line_of(edge_lines, &name, index);
            if let Some(reason) = record_fault(
                catalog,
                &format!("edge:{name}"),
                &row,
                write_budget,
                keep_omitted,
            )? {
                rejects.reject(line, reason)?;
                continue;
            }
            let rejected_endpoint = edge_type.and_then(|edge_type| {
                [
                    (columns.src, &edge_type.from_type),
                    (columns.dst, &edge_type.to_type),
                ]
                .into_iter()
                .find_map(|(column, node_type)| {
                    let id = row.get(column)?.as_str()?;
                    rejected_nodes
                        .get(&(node_type.clone(), id.to_string()))
                        .copied()
                })
            });
            match rejected_endpoint {
                Some(endpoint_line) => {
                    rejects.reject(line, format!("endpoint rejected at line {endpoint_line}"))?
                }
                None => kept.push(row),
            }
        }
        if !kept.is_empty() {
            edges.insert(name, kept);
        }
    }
    Ok(())
}

/// The fault of one record typed alone, if it carries one: the error of its
/// typing or of a constraint on its own values, as long as [`classify`] calls
/// it the record's. `Err` is an error that is not.
fn record_fault(
    catalog: &Catalog,
    table_key: &str,
    row: &JsonValue,
    write_budget: WriteBudget,
    keep_omitted: bool,
) -> Result<Option<String>> {
    // An `upsert` record types against the relaxed schema, as the load types
    // it: a property it omits is kept from the stored row, so omitting a
    // required one is no fault of the record's.
    match normalize_strict_json_rows(
        catalog,
        table_key,
        std::slice::from_ref(row),
        write_budget,
        keep_omitted,
    ) {
        Ok((batch, _)) => {
            let type_name = table_key
                .split_once(':')
                .map_or(table_key, |(_, name)| name);
            Ok(
                crate::validate::load::value_check(table_key, type_name, catalog, &batch)
                    .into_iter()
                    .min_by_key(|(declaration, _, _)| *declaration)
                    .map(|(_, _, error)| error.to_string()),
            )
        }
        Err(error) if classify(&error) == Fault::Record => Ok(Some(error.to_string())),
        Err(error) => Err(error),
    }
}

/// The id a rejected node would have had, when its record names it: the
/// `@key` values of a keyed type, else the id the record gave. `None` when it
/// cannot be told (a key value that does not type).
fn rejected_node_id(
    catalog: &Catalog,
    type_name: &str,
    row: &JsonValue,
    write_budget: WriteBudget,
) -> Option<String> {
    let node_type = catalog.node_types.get(type_name)?;
    let explicit = row
        .get(catalog.system_columns.id)
        .and_then(JsonValue::as_str)
        .map(str::to_string);
    let Some(key) = &node_type.key else {
        return explicit;
    };
    let columns = key
        .iter()
        .map(|property| {
            let field = node_type.arrow_schema.field_with_name(property).ok()?;
            build_column_from_json(
                property,
                field.data_type(),
                true,
                std::slice::from_ref(row),
                JsonConversionMode::Strict,
                write_budget,
            )
            .ok()
        })
        .collect::<Option<Vec<_>>>()?;
    canonical_key_id(&columns, 0).ok().flatten().or(explicit)
}

/// A CSV overwrite as a plan: the operators read, parse, judge and stage, the
/// attempt commits detached and publishes once; a partitioned run that
/// refused reruns as one partition, whose source-numbered refusal is reported.
#[allow(clippy::too_many_arguments)]
async fn load_csv_overwrite_plan(
    db: &Arc<Omnigraph>,
    txn: WriteTxn,
    snapshot: &Snapshot,
    branch: Option<&str>,
    request: &CsvLoadRequest,
    bytes: &Arc<csv::CsvBytes>,
    decision: Decision,
    actor_id: Option<&str>,
    history_release_bytes: HistoryReleaseBytes,
    write_budget: WriteBudget,
    stage_write_concurrency: usize,
    memory: &crate::engine::LoadMemory,
    mut executed: LoadExecuted,
    attempt: &mut crate::db::reprepare::WriteAttempt,
) -> Result<LoadReceipt> {
    let catalog = Arc::clone(&txn.catalog);
    let table_key = request.target.table_key();
    snapshot
        .dataset(&table_key)
        .ok_or_else(|| OmniError::manifest(missing_graph_type_at_snapshot(&table_key)))?;
    let (plan, explain) = match decision {
        Decision::Engine { plan, explain, .. } => (plan, explain),
        other => {
            let route = other.explain().map_or_else(
                || "none".to_string(),
                |explain| explain.to_value()["route"].to_string(),
            );
            return Err(OmniError::manifest_internal(format!(
                "load csv overwrite into {table_key} routed to {route}, not the engine"
            )));
        }
    };
    let bound = BoundPlan {
        plan,
        values: ValueTable::default(),
    };
    let mut single_partition = false;
    let (run, staged) = loop {
        let staged = Arc::new(std::sync::Mutex::new(None));
        let source_refused = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let facts = LoadFacts {
            request: request.clone(),
            bytes: Arc::clone(bytes),
            write: Some(LoadWrite {
                db: Arc::clone(db),
                txn: Arc::new(txn.clone()),
                write_budget,
                writers: stage_write_concurrency,
                staged: Arc::clone(&staged),
            }),
            slice_bytes: crate::engine::csv_slice_bytes(),
            single_partition,
            source_refused: Arc::clone(&source_refused),
        };
        let context = EngineContext {
            snapshot: Some(snapshot),
            catalog: &catalog,
            graph_index: Arc::new(GraphIndexHandle::none()),
            load: Some(&facts),
            planned: Default::default(),
        };
        match crate::engine::execute_load(&bound, &context, memory).await {
            Ok(run) => break (run, staged),
            Err(error)
                if !single_partition
                    && source_refused.load(std::sync::atomic::Ordering::Acquire) =>
            {
                tracing::debug!(
                    source = %request.source,
                    %error,
                    "load csv: a partitioned read refused; rerunning as one partition"
                );
                memory.reopen();
                single_partition = true;
            }
            Err(error) => return Err(error),
        }
    };
    let rows = run.rows;
    executed.operators = run.operators;
    executed.partitions = executed
        .operators
        .iter()
        .map(|operator| operator.partitions)
        .max()
        .unwrap_or(1);
    let staged = staged
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "load csv overwrite into {table_key}: the plan ran without staging a write"
            ))
        })?;
    let commit = publish_staged_load(
        db,
        staged,
        &txn,
        branch,
        actor_id,
        history_release_bytes,
        attempt,
    )
    .await?;
    executed.rows = rows;
    let loaded = usize::try_from(rows)
        .map_err(|_| OmniError::manifest("load csv: row count exceeds usize".to_string()))?;
    let mut result = LoadResult::default();
    match &request.target {
        LoadTarget::Node(name) => {
            result.nodes_loaded.insert(name.clone(), loaded);
        }
        LoadTarget::Edge(name) => {
            result.edges_loaded.insert(name.clone(), loaded);
        }
    }
    Ok(LoadReceipt {
        result,
        commit,
        plan: Some(explain),
        executed,
        validated: Vec::new(),
        index_status: LoadIndexStatus::NotChecked,
        diagnostics: LoadDiagnostics::default(),
    })
}

async fn publish_staged_load(
    db: &Omnigraph,
    staged: StagedMutation,
    txn: &WriteTxn,
    branch: Option<&str>,
    actor_id: Option<&str>,
    history_release_bytes: HistoryReleaseBytes,
    attempt: &mut crate::db::reprepare::WriteAttempt,
) -> Result<crate::db::GraphCommit> {
    fail(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE).map_err(OmniError::unpublished)?;
    let lineage_intent = db
        .new_lineage_intent_for_branch(branch, actor_id, history_release_bytes)
        .await
        .map_err(OmniError::unpublished)?;
    let crate::exec::staging::CommittedMutation {
        updates,
        expected_versions,
        detached: _,
        gates: _held_gates,
        carried_txn,
    } = staged
        .commit_all(db, branch, txn, None, attempt)
        .await
        .map_err(OmniError::unpublished)?;
    // A load carried over row-preserving publications publishes on the head
    // it was re-anchored on.
    let txn = carried_txn.as_ref().unwrap_or(txn);
    fail(&catalog::MUTATION_POST_FINALIZE_PRE_PUBLISHER).map_err(OmniError::unpublished)?;
    // The publisher alone decides between a definite loss and an outcome it
    // could not read back.
    db.commit_updates_on_branch_with_expected(
        branch,
        &updates,
        &expected_versions,
        actor_id,
        txn,
        lineage_intent,
        crate::db::omnigraph::Publication::Publish,
    )
    .await
}

/// The planner's decision for one `load csv` statement under `catalog` at
/// `snapshot`: the statement, the pinned tables and the source's size are
/// all it reads, so an explain and an attempt plan alike.
pub(crate) async fn plan_load(
    catalog: &Catalog,
    snapshot: &Snapshot,
    request: &CsvLoadRequest,
    source_bytes: u64,
    memory_limit: u64,
    write_max_bytes: u64,
    load_workers_max: usize,
) -> Result<Decision> {
    let stmt = LoadStmt {
        source: request.source.clone(),
        target: request.target.clone(),
        mode: match request.mode {
            LoadMode::Overwrite => LoadStmtMode::Overwrite,
            LoadMode::Insert => LoadStmtMode::Insert,
            LoadMode::Upsert => LoadStmtMode::Upsert,
            LoadMode::Replace => LoadStmtMode::Replace,
        },
        delimiter: request.delimiter,
        header: request.header,
        columns: request.columns.clone(),
    };
    let ir = lower_load(catalog, &stmt);
    let table_key = request.target.table_key();
    let tables = load_sides(snapshot, catalog.system_columns, &table_key, &ir.checks);
    let mut source = MemorySource::default().with_schema(
        SideId::Child,
        csv::target_arrow_schema(catalog, &request.target)?,
    );
    for side in &tables {
        let key = &side.table.type_key;
        let endpoint = ir.checks.iter().any(|check| {
            matches!(
                check.check,
                omnigraph_compiler::ir::ValidateCheck::EdgeRi { .. }
            ) && check.consults.as_ref() == Some(key)
        });
        if !endpoint && *key != table_key {
            continue;
        }
        let Some(name) = key.strip_prefix("node:") else {
            continue;
        };
        let Some(node) = catalog.node_types.get(name) else {
            continue;
        };
        let Some(entry) = snapshot.dataset(key) else {
            continue;
        };
        source = source
            .with_node_type(
                name,
                node_type_spec(side, node, catalog, Some(entry.entity_count)),
            )
            .with_index_facts(
                key,
                crate::engine::plan_source::load_index_facts(snapshot, key).await?,
            );
    }
    let operation = Operation::Load {
        ir: Box::new(ir),
        tables,
        source_bytes,
    };
    let bounds = crate::engine::engine_bounds(memory_limit, write_max_bytes, load_workers_max);
    Ok(route(&operation, &source, RouteOverride::Registry, &bounds))
}

/// The target and every consulted table the base pins, each once in check
/// order; a table the base predates has no side.
pub(crate) fn load_sides(
    snapshot: &Snapshot,
    columns: SystemColumns,
    table_key: &str,
    checks: &[LoadCheck],
) -> Vec<Side> {
    let mut keys: Vec<&str> = vec![table_key];
    for table in checks.iter().filter_map(|check| check.consults.as_deref()) {
        if !keys.contains(&table) {
            keys.push(table);
        }
    }
    keys.into_iter()
        .filter_map(|key| {
            let pin = crate::engine::dataset_pin(snapshot.dataset(key)?);
            Some(Side {
                table: TableRef::dataset(key, pin.dataset_path, pin.native_branch),
                version: pin.version,
                columns,
            })
        })
        .collect()
}

#[derive(Default)]
struct StrictGraphRows {
    nodes: HashMap<String, Vec<JsonValue>>,
    edges: HashMap<String, Vec<JsonValue>>,
    /// The source line of each row above, in the same order: a rejected record
    /// is reported by its line.
    node_lines: HashMap<String, Vec<usize>>,
    edge_lines: HashMap<String, Vec<usize>>,
}

/// The records a `skip` load rejects, bounded. A load that is not skipping
/// collects none and fails on its first fault.
struct RejectCollector {
    max: Option<usize>,
    /// The rejects seen so far, kept to the lowest lines: pruned to
    /// [`REJECTED_LISTED_MAX`] whenever twice that many are held, and sorted by
    /// line when the report is built, so the list is the first records of the
    /// source whichever stage found them.
    listed: Vec<RejectedRecord>,
    total: usize,
}

impl RejectCollector {
    fn new(on_error: OnError) -> Self {
        Self {
            max: match on_error {
                OnError::Fail => None,
                OnError::Skip { max_rejected } => Some(max_rejected),
            },
            listed: Vec::new(),
            total: 0,
        }
    }

    fn skipping(&self) -> bool {
        self.max.is_some()
    }

    fn total(&self) -> usize {
        self.total
    }

    /// Reject one record, or refuse the whole load once more than the bound
    /// are rejected: nothing has been staged, so the refusal publishes nothing.
    /// A reason is the fault's text without its own `line N:` prefix, which the
    /// record's `line` already says, so every stage reports one shape.
    fn reject(&mut self, line: usize, reason: String) -> Result<()> {
        let prefix = format!("line {line}: ");
        let reason = reason
            .strip_prefix(&prefix)
            .map(str::to_string)
            .unwrap_or(reason);
        self.total += 1;
        self.listed.push(RejectedRecord { line, reason });
        if self.listed.len() >= REJECTED_LISTED_MAX.saturating_mul(2) {
            self.listed.sort_by_key(|record| record.line);
            self.listed.truncate(REJECTED_LISTED_MAX);
        }
        if let Some(max) = self.max
            && self.total > max
        {
            let first = self
                .listed
                .iter()
                .min_by_key(|record| record.line)
                .expect("invariant: a reject was just listed");
            return Err(OmniError::manifest(format!(
                "more than {max} records were rejected (the `--max-rejected` / `max_rejected` \
                 bound; raise it or fix the source); nothing was loaded. First: line {}: {}",
                first.line, first.reason
            )));
        }
        Ok(())
    }

    fn into_diagnostics(mut self, timings: LoadTimings) -> LoadDiagnostics {
        self.listed.sort_by_key(|record| record.line);
        self.listed.truncate(REJECTED_LISTED_MAX);
        LoadDiagnostics {
            rejected: self.listed,
            rejected_total: self.total,
            timings,
        }
    }
}

const GRAPH_BATCH_MAX_LINE_BYTES: usize = KEYED_WRITE_MAX_BYTES as usize;
const GRAPH_BATCH_JSON_DOM_STRUCTURE_BYTES: u64 = 64 * 1024 * 1024;
const GRAPH_BATCH_JSON_BYTES_PER_STRUCTURAL_SLOT: u64 = 512;
const GRAPH_BATCH_JSON_MAX_STRUCTURAL_SLOTS: u64 =
    GRAPH_BATCH_JSON_DOM_STRUCTURE_BYTES / GRAPH_BATCH_JSON_BYTES_PER_STRUCTURAL_SLOT;

#[derive(Debug, PartialEq, Eq)]
enum BoundedGraphBatchLine {
    Line(Vec<u8>),
    InputTooLarge { limit: usize, actual: usize },
}

/// Read one NDJSON line without ever retaining more than `max_line_bytes`
/// (plus one possible CRLF delimiter byte). Once oversized, the retained
/// prefix is released and the tail is consumed through the next newline so a
/// caller that chooses to continue can frame the following line correctly.
fn read_bounded_graph_batch_line<R: BufRead>(
    reader: &mut R,
    max_line_bytes: usize,
) -> Result<Option<BoundedGraphBatchLine>> {
    let mut line = Vec::new();
    let mut current_line_bytes = 0_usize;
    let mut last_byte_was_cr = false;
    let mut discarding = false;

    loop {
        let available = reader.fill_buf().map_err(OmniError::Io)?;
        if available.is_empty() {
            if current_line_bytes == 0 {
                return Ok(None);
            }
            if discarding || current_line_bytes > max_line_bytes {
                return Ok(Some(BoundedGraphBatchLine::InputTooLarge {
                    limit: max_line_bytes,
                    actual: current_line_bytes,
                }));
            }
            return Ok(Some(BoundedGraphBatchLine::Line(line)));
        }

        let mut consumed = 0_usize;
        let mut delimited = false;
        for &byte in available {
            consumed = consumed.saturating_add(1);
            if byte == b'\n' {
                delimited = true;
                break;
            }

            current_line_bytes = current_line_bytes.saturating_add(1);
            last_byte_was_cr = byte == b'\r';
            if discarding {
                continue;
            }
            line.push(byte);
            if line.len() > max_line_bytes {
                let possible_crlf = line.len() == max_line_bytes + 1 && byte == b'\r';
                if !possible_crlf {
                    discarding = true;
                    line.clear();
                }
            }
        }
        reader.consume(consumed);

        if delimited {
            let delimiter_bytes = usize::from(last_byte_was_cr);
            let actual = current_line_bytes.saturating_sub(delimiter_bytes);
            if discarding || actual > max_line_bytes {
                return Ok(Some(BoundedGraphBatchLine::InputTooLarge {
                    limit: max_line_bytes,
                    actual,
                }));
            }
            if last_byte_was_cr {
                let removed = line.pop();
                debug_assert_eq!(removed, Some(b'\r'));
            }
            return Ok(Some(BoundedGraphBatchLine::Line(line)));
        }
    }
}

fn validate_graph_batch_json_structure(raw_json: &[u8]) -> Result<()> {
    let mut in_string = false;
    let mut escaped = false;
    let mut slots = 1_u64;
    for &byte in raw_json {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }
        if byte == b'"' {
            in_string = true;
            continue;
        }
        if matches!(byte, b'{' | b'}' | b'[' | b']' | b',' | b':') {
            slots = slots.saturating_add(1);
            if slots > GRAPH_BATCH_JSON_MAX_STRUCTURAL_SLOTS {
                return Err(OmniError::resource_limit(
                    "graph_batch_json_structural_slots",
                    GRAPH_BATCH_JSON_MAX_STRUCTURAL_SLOTS,
                    slots,
                ));
            }
        }
    }
    Ok(())
}

/// Decode JSON while refusing duplicate object members at every depth.
/// This performs no graph work; callers retain their own byte and schema bounds.
pub fn parse_unique_json(source: &str) -> std::result::Result<JsonValue, serde_json::Error> {
    serde_json::from_str::<UniqueJsonValue>(source).map(|value| value.0)
}

/// JSON value decoded with duplicate-member rejection at every object depth.
/// `serde_json::Value` normally keeps the last duplicate, which is unsuitable
/// at a write authority boundary because two producers can disagree about the
/// field that owns an id or edge endpoint.
struct UniqueJsonValue(JsonValue);

impl<'de> Deserialize<'de> for UniqueJsonValue {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer
            .deserialize_any(UniqueJsonVisitor)
            .map(UniqueJsonValue)
    }
}

struct UniqueJsonVisitor;

impl<'de> Visitor<'de> for UniqueJsonVisitor {
    type Value = JsonValue;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value without duplicate object members")
    }

    fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
        Ok(JsonValue::Null)
    }

    fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
        Ok(JsonValue::Null)
    }

    fn visit_bool<E>(self, value: bool) -> std::result::Result<Self::Value, E> {
        Ok(JsonValue::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> std::result::Result<Self::Value, E> {
        Ok(JsonValue::Number(value.into()))
    }

    fn visit_u64<E>(self, value: u64) -> std::result::Result<Self::Value, E> {
        Ok(JsonValue::Number(value.into()))
    }

    fn visit_f64<E>(self, value: f64) -> std::result::Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        serde_json::Number::from_f64(value)
            .map(JsonValue::Number)
            .ok_or_else(|| E::custom("non-finite JSON number"))
    }

    fn visit_str<E>(self, value: &str) -> std::result::Result<Self::Value, E> {
        Ok(JsonValue::String(value.to_string()))
    }

    fn visit_string<E>(self, value: String) -> std::result::Result<Self::Value, E> {
        Ok(JsonValue::String(value))
    }

    fn visit_seq<A>(self, mut values: A) -> std::result::Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut out = Vec::new();
        while let Some(UniqueJsonValue(value)) = values.next_element::<UniqueJsonValue>()? {
            out.push(value);
        }
        Ok(JsonValue::Array(out))
    }

    fn visit_map<A>(self, mut values: A) -> std::result::Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut out = serde_json::Map::new();
        while let Some(key) = values.next_key::<String>()? {
            if out.contains_key(&key) {
                return Err(serde::de::Error::custom(format!(
                    "duplicate JSON member '{key}'"
                )));
            }
            let UniqueJsonValue(value) = values.next_value::<UniqueJsonValue>()?;
            out.insert(key, value);
        }
        Ok(JsonValue::Object(out))
    }
}

fn parse_strict_graph_rows<R: BufRead>(
    mut reader: R,
    catalog: &Catalog,
    bounded_keyed_input: bool,
    keyed_input_budget: &mut KeyedInputBudget,
    rejects: &mut RejectCollector,
) -> Result<StrictGraphRows> {
    let mut rows = StrictGraphRows::default();
    let mut line_number = 0_usize;

    while let Some(frame) = read_bounded_graph_batch_line(&mut reader, GRAPH_BATCH_MAX_LINE_BYTES)?
    {
        line_number = line_number.saturating_add(1);
        let line = match frame {
            BoundedGraphBatchLine::Line(line) => line,
            BoundedGraphBatchLine::InputTooLarge { limit, actual } => {
                return Err(OmniError::resource_limit(
                    "graph_batch_line_bytes",
                    u64::try_from(limit).unwrap_or(u64::MAX),
                    u64::try_from(actual).unwrap_or(u64::MAX),
                ));
            }
        };
        if line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        // One record's faults stay its own: a `skip` load rejects the record and
        // goes on, any other load (and any fault that is not the record's) ends.
        let outcome = (|| -> Result<()> {
            validate_graph_batch_json_structure(&line)?;
            let UniqueJsonValue(value) =
                serde_json::from_slice::<UniqueJsonValue>(&line).map_err(|e| {
                    OmniError::manifest(format!("invalid strict JSON at line {line_number}: {e}"))
                })?;
            let mut envelope = match value {
                JsonValue::Object(envelope) => envelope,
                _ => {
                    return Err(OmniError::manifest(format!(
                        "line {line_number}: graph batch record must be one JSON object"
                    )));
                }
            };

            match (envelope.contains_key("type"), envelope.contains_key("edge")) {
                (true, false) => {
                    validate_strict_envelope_fields(
                        line_number,
                        &envelope,
                        &["type", "id", "data"],
                    )?;
                    let type_name = take_required_string(&mut envelope, "type", line_number)?;
                    let identity = take_optional_string(&mut envelope, "id", line_number)?;
                    let mut data = take_object_or_empty(&mut envelope, "data", line_number)?;
                    if !catalog.node_types.contains_key(&type_name) {
                        return Err(OmniError::manifest(format!(
                            "line {line_number}: unknown node type '{type_name}'"
                        )));
                    }
                    place_identity(
                        format_args!("line {line_number}"),
                        &mut data,
                        identity,
                        &catalog.node_types[&type_name].properties,
                        catalog.system_columns,
                    )?;
                    let table_key = format!("node:{type_name}");
                    let row = JsonValue::Object(data);
                    if bounded_keyed_input {
                        account_keyed_json_row(
                            &table_key,
                            &row,
                            0,
                            &catalog.node_types[&type_name].properties,
                            keyed_input_budget,
                        )?;
                    }
                    rows.node_lines
                        .entry(type_name.clone())
                        .or_default()
                        .push(line_number);
                    rows.nodes.entry(type_name).or_default().push(row);
                }
                (false, true) => {
                    validate_strict_envelope_fields(
                        line_number,
                        &envelope,
                        &["edge", "id", "from", "to", "data"],
                    )?;
                    let edge_name = take_required_string(&mut envelope, "edge", line_number)?;
                    let identity = take_optional_string(&mut envelope, "id", line_number)?;
                    let from = take_required_string(&mut envelope, "from", line_number)?;
                    let to = take_required_string(&mut envelope, "to", line_number)?;
                    let mut data = take_object_or_empty(&mut envelope, "data", line_number)?;
                    for reserved in [catalog.system_columns.src, catalog.system_columns.dst] {
                        if data.contains_key(reserved) {
                            return Err(OmniError::manifest(format!(
                                "line {line_number}: edge data field '{reserved}' is reserved structural state"
                            )));
                        }
                    }
                    let edge_type = catalog.lookup_edge_by_name(&edge_name).ok_or_else(|| {
                        OmniError::manifest(format!(
                            "line {line_number}: unknown edge type '{edge_name}'"
                        ))
                    })?;
                    place_identity(
                        format_args!("line {line_number}"),
                        &mut data,
                        identity,
                        &edge_type.properties,
                        catalog.system_columns,
                    )?;
                    let canonical = edge_type.name.clone();
                    let table_key = format!("edge:{canonical}");
                    if bounded_keyed_input {
                        account_keyed_json_row(
                            &table_key,
                            &JsonValue::Object(data.clone()),
                            from.len().saturating_add(to.len()),
                            &edge_type.properties,
                            keyed_input_budget,
                        )?;
                    }
                    data.insert(
                        catalog.system_columns.src.to_string(),
                        JsonValue::String(from),
                    );
                    data.insert(
                        catalog.system_columns.dst.to_string(),
                        JsonValue::String(to),
                    );
                    rows.edge_lines
                        .entry(canonical.clone())
                        .or_default()
                        .push(line_number);
                    rows.edges
                        .entry(canonical)
                        .or_default()
                        .push(JsonValue::Object(data));
                }
                _ => {
                    return Err(OmniError::manifest(format!(
                        "line {line_number}: graph batch record must contain exactly one of 'type' or 'edge'"
                    )));
                }
            }
            Ok(())
        })();
        match outcome {
            Ok(()) => {}
            Err(error) if rejects.skipping() && classify(&error) == Fault::Record => {
                rejects.reject(line_number, error.to_string())?;
            }
            Err(error) => return Err(error),
        }
    }

    Ok(rows)
}

/// Place the envelope identity under the graph's physical spelling. Legacy
/// graphs also accept `data.id`; current graphs reserve it for declared properties.
fn place_identity(
    location: fmt::Arguments<'_>,
    data: &mut serde_json::Map<String, JsonValue>,
    identity: Option<String>,
    properties: &HashMap<String, PropType>,
    system_columns: SystemColumns,
) -> Result<()> {
    if system_columns != SYSTEM_COLUMNS_LEGACY
        && data.contains_key("id")
        && !properties.contains_key("id")
    {
        return Err(OmniError::manifest(format!(
            "{location}: unknown input field 'id': move data.id to the top-level 'id' field; \
             data.id is only valid when the schema declares an 'id' property"
        )));
    }
    if system_columns != SYSTEM_COLUMNS_LEGACY && data.contains_key(system_columns.id) {
        return Err(OmniError::manifest(format!(
            "{location}: data field '{}' is reserved physical state; the entity id \
             is the top-level 'id' field",
            system_columns.id
        )));
    }
    if let Some(identity) = identity {
        if system_columns == SYSTEM_COLUMNS_LEGACY && data.contains_key(system_columns.id) {
            return Err(OmniError::manifest(format!(
                "{location}: the entity id is given both as the top-level 'id' and \
                 as data.{}",
                system_columns.id
            )));
        }
        data.insert(system_columns.id.to_string(), JsonValue::String(identity));
    }
    Ok(())
}

/// The lenient loader's twin of [`take_optional_string`] for the top-level
/// `id`: a record whose `id` is present but not a string is refused.
fn take_lenient_identity(value: &mut JsonValue, record_num: usize) -> Result<Option<String>> {
    match value.get_mut("id").map(JsonValue::take) {
        None => Ok(None),
        Some(JsonValue::String(identity)) => Ok(Some(identity)),
        Some(other) => Err(OmniError::manifest(format!(
            "record {record_num}: top-level field 'id' must be a string, got {other}"
        ))),
    }
}

fn take_optional_string(
    envelope: &mut serde_json::Map<String, JsonValue>,
    field: &str,
    line_number: usize,
) -> Result<Option<String>> {
    match envelope.remove(field) {
        None => Ok(None),
        Some(JsonValue::String(value)) => Ok(Some(value)),
        Some(value) => Err(OmniError::manifest(format!(
            "line {line_number}: top-level field '{field}' must be a string, got {value}"
        ))),
    }
}

fn validate_strict_envelope_fields(
    line_number: usize,
    envelope: &serde_json::Map<String, JsonValue>,
    allowed: &[&str],
) -> Result<()> {
    for field in envelope.keys() {
        if is_reserved_physical_input_field(field) {
            return Err(OmniError::manifest(format!(
                "line {line_number}: top-level field '{field}' is reserved physical state"
            )));
        }
        if !allowed.contains(&field.as_str()) {
            return Err(OmniError::manifest(format!(
                "line {line_number}: unknown top-level graph batch field '{field}'"
            )));
        }
    }
    Ok(())
}

fn take_required_string(
    envelope: &mut serde_json::Map<String, JsonValue>,
    field: &str,
    line_number: usize,
) -> Result<String> {
    match envelope.remove(field) {
        Some(JsonValue::String(value)) => Ok(value),
        Some(value) => Err(OmniError::manifest(format!(
            "line {line_number}: graph batch field '{field}' must be a string, got {value}"
        ))),
        None => Err(OmniError::manifest(format!(
            "line {line_number}: graph batch record requires field '{field}'"
        ))),
    }
}

fn take_object_or_empty(
    envelope: &mut serde_json::Map<String, JsonValue>,
    field: &str,
    line_number: usize,
) -> Result<serde_json::Map<String, JsonValue>> {
    match envelope.remove(field) {
        Some(JsonValue::Object(value)) => Ok(value),
        Some(value) => Err(OmniError::manifest(format!(
            "line {line_number}: graph batch field '{field}' must be an object, got {value}"
        ))),
        None => Ok(serde_json::Map::new()),
    }
}

#[derive(Default)]
struct KeyedInputBudget {
    tables: HashMap<String, KeyedTableInput>,
    bytes: u64,
    payload_bytes: u64,
    write_budget: WriteBudget,
}

#[derive(Default)]
struct KeyedTableInput {
    rows: usize,
    bytes: u64,
}

/// Charge a keyed JSON record before the parse spool retains it: a lower bound
/// on its Arrow payload per table and across tables, taken before base64 is
/// decoded. Not a JSON DOM bound; `MutationStaging::append_batch` is the authority.
fn account_keyed_json_row(
    table_key: &str,
    data: &JsonValue,
    structural_string_bytes: usize,
    properties: &HashMap<String, PropType>,
    budgets: &mut KeyedInputBudget,
) -> Result<()> {
    let entry = budgets.tables.entry(table_key.to_string()).or_default();
    entry.rows = entry
        .rows
        .checked_add(1)
        .ok_or_else(|| OmniError::manifest_internal("keyed input entity count overflow"))?;
    if entry.rows > crate::storage_layer::KEYED_WRITE_MAX_ROWS {
        return Err(OmniError::resource_limit(
            format!("keyed entities for {table_key}"),
            crate::storage_layer::KEYED_WRITE_MAX_ROWS as u64,
            entry.rows as u64,
        ));
    }
    let object = data
        .as_object()
        .ok_or_else(|| OmniError::manifest("input data must be an object"))?;
    let mut estimated = 0_u64;
    let mut payload = 0_u64;
    for (name, value) in object {
        let row_bytes = if properties.get(name).is_some_and(|property| {
            property.scalar == omnigraph_compiler::types::ScalarType::Blob && !property.list
        }) {
            let encoded = value
                .as_str()
                .and_then(|value| value.strip_prefix("base64:"));
            if let Some(encoded) = encoded {
                payload = payload
                    .checked_add(decoded_blob_bytes(encoded)?)
                    .ok_or_else(|| {
                        OmniError::manifest_internal("keyed input Blob payload overflow")
                    })?;
                16
            } else {
                estimate_json_arrow_bytes(value)?.saturating_add(16)
            }
        } else {
            estimate_json_arrow_bytes(value)?
        };
        estimated = estimated
            .checked_add(row_bytes)
            .ok_or_else(|| OmniError::manifest_internal("keyed input row bytes overflow"))?;
    }
    let payload_bytes = budgets
        .payload_bytes
        .checked_add(payload)
        .ok_or_else(|| OmniError::manifest_internal("keyed input Blob payload overflow"))?;
    budgets
        .write_budget
        .check("decoded blob input bytes per operation", payload_bytes)?;
    budgets.payload_bytes = payload_bytes;
    let row_bytes = estimated
        .checked_add(
            u64::try_from(structural_string_bytes)
                .map_err(|_| OmniError::manifest_internal("keyed string bytes exceed u64"))?,
        )
        .ok_or_else(|| OmniError::manifest_internal("keyed input entity bytes overflow"))?;
    entry.bytes = entry
        .bytes
        .checked_add(row_bytes)
        .ok_or_else(|| OmniError::manifest_internal("keyed parsed byte count overflow"))?;
    if entry.bytes > budgets.write_budget.bytes() {
        return Err(OmniError::resource_limit(
            format!("keyed parsed entity bytes for {table_key}"),
            budgets.write_budget.bytes(),
            entry.bytes,
        ));
    }
    let total = budgets.bytes.checked_add(row_bytes).ok_or_else(|| {
        OmniError::manifest_internal("keyed parsed operation byte count overflow")
    })?;
    if total > budgets.write_budget.bytes() {
        return Err(OmniError::resource_limit(
            "keyed parsed entity bytes per operation",
            budgets.write_budget.bytes(),
            total,
        ));
    }
    budgets.bytes = total;
    Ok(())
}

fn estimate_json_arrow_bytes(value: &JsonValue) -> Result<u64> {
    match value {
        JsonValue::Null => Ok(0),
        JsonValue::Bool(_) => Ok(1),
        // Four bytes avoids rejecting valid Float32/Int32 input early. Wider
        // physical scalars are charged exactly by the later Arrow batch check.
        JsonValue::Number(_) => Ok(4),
        JsonValue::String(value) => u64::try_from(value.len())
            .map_err(|_| OmniError::manifest_internal("JSON string bytes exceed u64")),
        // A list cell's item values, plus the four-byte offset each String
        // item has in its child Utf8 array. Numeric items have no offset, and
        // a vector (FixedSizeList) has no offsets at all; the list's own row
        // offset is left out, as a top-level String's is. Charging an offset
        // per element doubled a Float32 vector's estimate, so a load was
        // refused at about half of `write_max_bytes`.
        JsonValue::Array(values) => values.iter().try_fold(0_u64, |bytes, value| {
            let item = estimate_json_arrow_bytes(value)?;
            let item = if value.is_string() {
                item.checked_add(4)
                    .ok_or_else(|| OmniError::manifest_internal("JSON array bytes overflow"))?
            } else {
                item
            };
            bytes
                .checked_add(item)
                .ok_or_else(|| OmniError::manifest_internal("JSON array bytes overflow"))
        }),
        // Property names are schema, not per-row Arrow payload. Count values
        // only so the early lower bound does not reject an otherwise-valid
        // wide schema; exact field buffers are charged after batch building.
        JsonValue::Object(values) => values.values().try_fold(0_u64, |bytes, value| {
            bytes
                .checked_add(estimate_json_arrow_bytes(value)?)
                .ok_or_else(|| OmniError::manifest_internal("JSON object bytes overflow"))
        }),
    }
}

/// Legacy exports may carry a physical node id whose spelling predates the
/// current typed canonical renderer. Edges in the same import still name that
/// old id, so rebuilding canonical node ids also requires an endpoint rewrite.
/// Endpoint identity is type-scoped: two concrete node types may legitimately
/// reuse the same old id string and map it differently.
#[derive(Default)]
struct TypedNodeIdRemap {
    by_node_type: HashMap<String, HashMap<String, String>>,
}

impl TypedNodeIdRemap {
    fn record(&mut self, node_type: &str, old_id: &str, canonical_id: &str) -> Result<()> {
        let by_old_id = self.by_node_type.entry(node_type.to_string()).or_default();
        if let Some(existing) = by_old_id.get(old_id) {
            if existing != canonical_id {
                return Err(OmniError::manifest(format!(
                    "node {node_type} explicit id '{old_id}' maps to both canonical @key ids \
                     '{existing}' and '{canonical_id}'; refusing ambiguous edge endpoint remap"
                )));
            }
            return Ok(());
        }
        by_old_id.insert(old_id.to_string(), canonical_id.to_string());
        Ok(())
    }

    fn endpoint<'a>(&'a self, node_type: &str, old_id: &str) -> Option<&'a str> {
        self.by_node_type
            .get(node_type)
            .and_then(|by_old_id| by_old_id.get(old_id))
            .map(String::as_str)
    }
}

/// One type's prepared load input: its name, table key, batches beside the
/// cells their records omit, and its record count.
type PreparedTypeBatches = (String, String, Vec<(RecordBatch, OmittedCells)>, usize);

/// Fill the cells an `upsert` load's records omit from the committed rows of
/// their keys (a load's records never replace one another), then refuse a
/// required property a new key leaves out; see `exec::keep_omitted`.
async fn keep_omitted_load_properties(
    db: &Omnigraph,
    staging: &MutationStaging,
    catalog: &Catalog,
    table_key: &str,
    batch: RecordBatch,
    omitted: &OmittedCells,
) -> Result<RecordBatch> {
    let schema = if let Some(name) = table_key.strip_prefix("node:") {
        catalog.node_types.get(name).map(|t| t.arrow_schema.clone())
    } else {
        table_key
            .strip_prefix("edge:")
            .and_then(|name| catalog.edge_types.get(name))
            .map(|t| t.arrow_schema.clone())
    }
    .ok_or_else(|| {
        OmniError::manifest_internal(format!("load fills omitted cells of unknown '{table_key}'"))
    })?;
    crate::exec::keep_omitted::keep_omitted_properties(
        db,
        staging,
        table_key,
        &schema,
        batch,
        omitted,
        catalog.system_columns.id,
        crate::exec::keep_omitted::EarlierEffects::Unseen,
        &|property, id, omitted| {
            if omitted {
                OmniError::manifest(format!(
                    "{table_key}: record '{id}' omits required property '{property}' and no \
                     stored row has its key to keep it from"
                ))
            } else {
                OmniError::manifest(format!(
                    "non-nullable property '{property}' has null or invalid values"
                ))
            }
        },
    )
    .await
}

/// The properties each of `rows` (JSON objects keyed by property name)
/// leaves out, over `schema`'s property columns: identity and endpoint
/// columns and the key's members, which every record names, are skipped.
fn json_omitted_cells<'a>(
    schema: &SchemaRef,
    key: Option<&Vec<String>>,
    rows: impl Iterator<Item = &'a JsonValue> + Clone,
    system_columns: SystemColumns,
) -> OmittedCells {
    let mut omitted = OmittedCells::default();
    for field in schema.fields() {
        let name = field.name().as_str();
        if name == system_columns.id
            || name == system_columns.src
            || name == system_columns.dst
            || key.is_some_and(|key| key.iter().any(|k| k == name))
        {
            continue;
        }
        omitted.push(
            name,
            rows.clone()
                .map(|row| {
                    row.as_object()
                        .is_none_or(|object| !object.contains_key(name))
                })
                .collect(),
        );
    }
    omitted
}

/// `node_type` with the columns `rows` omit made nullable, so a `merge`
/// load builds its batch before filling them, and the omitted cells; the
/// type itself and no cells when `keep_omitted` is off.
fn relaxed_node_type<'a>(
    node_type: &NodeType,
    rows: impl Iterator<Item = &'a JsonValue> + Clone,
    system_columns: SystemColumns,
    keep_omitted: bool,
) -> (std::borrow::Cow<'_, NodeType>, OmittedCells) {
    if !keep_omitted {
        return (
            std::borrow::Cow::Borrowed(node_type),
            OmittedCells::default(),
        );
    }
    let omitted = json_omitted_cells(
        &node_type.arrow_schema,
        node_type.key.as_ref(),
        rows,
        system_columns,
    );
    if omitted.is_empty() {
        return (std::borrow::Cow::Borrowed(node_type), omitted);
    }
    let mut relaxed = node_type.clone();
    relaxed.arrow_schema = relaxed_schema(&node_type.arrow_schema, &omitted);
    (std::borrow::Cow::Owned(relaxed), omitted)
}

/// [`relaxed_node_type`] for an edge type.
fn relaxed_edge_type<'a>(
    edge_type: &omnigraph_compiler::catalog::EdgeType,
    rows: impl Iterator<Item = &'a JsonValue> + Clone,
    system_columns: SystemColumns,
    keep_omitted: bool,
) -> (
    std::borrow::Cow<'_, omnigraph_compiler::catalog::EdgeType>,
    OmittedCells,
) {
    if !keep_omitted {
        return (
            std::borrow::Cow::Borrowed(edge_type),
            OmittedCells::default(),
        );
    }
    let omitted = json_omitted_cells(
        &edge_type.arrow_schema,
        edge_type.key.as_ref(),
        rows,
        system_columns,
    );
    if omitted.is_empty() {
        return (std::borrow::Cow::Borrowed(edge_type), omitted);
    }
    let mut relaxed = edge_type.clone();
    relaxed.arrow_schema = relaxed_schema(&edge_type.arrow_schema, &omitted);
    (std::borrow::Cow::Owned(relaxed), omitted)
}

fn build_node_batch(
    node_type: &NodeType,
    rows: &[JsonValue],
    node_id_remap: &mut TypedNodeIdRemap,
    system_columns: SystemColumns,
    write_budget: WriteBudget,
) -> Result<RecordBatch> {
    let schema = node_type.arrow_schema.clone();
    let row_refs = rows.iter().collect::<Vec<_>>();
    preflight_blob_decode_budget(
        &format!("node:{}", node_type.name),
        node_type.blob_properties.iter().map(String::as_str),
        &row_refs,
        write_budget,
    )?;

    // Materialize the typed property columns before deriving physical ids. A
    // scalar @key's identity is the canonical rendering of the value that will
    // actually be stored (including width conversion for F32/I32 and the full
    // U64 range), not an independent rendering of its input JSON token.
    let mut property_columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len() - 1);
    for field in schema.fields().iter().skip(1) {
        if node_type.blob_properties.contains(field.name()) {
            let col = build_blob_column(field.name(), field.is_nullable(), rows, write_budget)?;
            property_columns.push(col);
        } else {
            let col = build_column_from_json(
                field.name(),
                field.data_type(),
                field.is_nullable(),
                rows,
                JsonConversionMode::LoaderCompat,
                write_budget,
            )?;
            property_columns.push(col);
        }
    }

    let key_columns = node_type
        .key
        .as_ref()
        .map(|key_properties| {
            key_properties
                .iter()
                .map(|key_prop| {
                    let schema_index = schema.index_of(key_prop).map_err(|_| {
                        OmniError::manifest_internal(format!(
                            "@key property '{}' is missing from node {} Arrow schema",
                            key_prop, node_type.name
                        ))
                    })?;
                    let property_index = schema_index.checked_sub(1).ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "@key property '{}' aliases reserved physical id",
                            key_prop
                        ))
                    })?;
                    property_columns
                        .get(property_index)
                        .cloned()
                        .ok_or_else(|| {
                            OmniError::manifest_internal(format!(
                                "@key property '{}' has invalid schema position {}",
                                key_prop, schema_index
                            ))
                        })
                })
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?;

    // Build id column: exact explicit id, canonical typed @key value, or a
    // generated ULID. Export always emits the physical id as a JSON string;
    // when present, a non-string explicit id is malformed instead of being
    // silently ignored and replaced.
    let ids: Vec<String> = rows
        .iter()
        .enumerate()
        .map(|(row_index, row)| {
            let explicit_id = match row.get(system_columns.id) {
                None => None,
                Some(JsonValue::String(id)) => Some(id.as_str()),
                Some(value) => {
                    return Err(OmniError::manifest(format!(
                        "node {} explicit id must be a string, got {}",
                        node_type.name, value
                    )));
                }
            };
            if let (Some(key_properties), Some(key_columns)) =
                (node_type.key.as_ref(), key_columns.as_ref())
            {
                let key_description = match key_properties.as_slice() {
                    [key] => format!("@key property '{key}'"),
                    _ => format!("@key properties ({})", key_properties.join(", ")),
                };
                let key_value = canonical_key_id(key_columns, row_index)?.ok_or_else(|| {
                    OmniError::manifest(format!(
                        "node {} missing {key_description}",
                        node_type.name
                    ))
                })?;
                if let Some(explicit_id) = explicit_id {
                    if !explicit_id_matches_node_key(
                        key_columns,
                        row_index,
                        explicit_id,
                        &key_value,
                    )? {
                        return Err(OmniError::manifest(format!(
                            "node {} has explicit id '{}' that does not match {key_description} canonical value '{}'",
                            node_type.name, explicit_id, key_value
                        )));
                    }
                    node_id_remap.record(&node_type.name, explicit_id, &key_value)?;
                }
                Ok(key_value)
            } else if let Some(explicit_id) = explicit_id {
                Ok(explicit_id.to_string())
            } else {
                Ok(generate_id())
            }
        })
        .collect::<Result<Vec<_>>>()?;

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    columns.push(Arc::new(StringArray::from(ids)));
    columns.extend(property_columns);

    RecordBatch::try_new(schema, columns).map_err(OmniError::arrow_internal)
}

fn build_edge_batch(
    edge_type: &omnigraph_compiler::catalog::EdgeType,
    rows: &[(String, String, JsonValue)],
    node_id_remap: &TypedNodeIdRemap,
    system_columns: SystemColumns,
    write_budget: WriteBudget,
) -> Result<RecordBatch> {
    let schema = edge_type.arrow_schema.clone();
    let row_refs = rows.iter().map(|(_, _, data)| data).collect::<Vec<_>>();
    preflight_blob_decode_budget(
        &format!("edge:{}", edge_type.name),
        edge_type.blob_properties.iter().map(String::as_str),
        &row_refs,
        write_budget,
    )?;

    let srcs: Vec<String> = rows
        .iter()
        .map(|(from, _, _)| {
            node_id_remap
                .endpoint(&edge_type.from_type, from)
                .unwrap_or(from)
                .to_string()
        })
        .collect();
    let dsts: Vec<String> = rows
        .iter()
        .map(|(_, to, _)| {
            node_id_remap
                .endpoint(&edge_type.to_type, to)
                .unwrap_or(to)
                .to_string()
        })
        .collect();
    let src_column: ArrayRef = Arc::new(StringArray::from(srcs));
    let dst_column: ArrayRef = Arc::new(StringArray::from(dsts));

    // Build edge property columns (skip id, src, dst at indices 0-2)
    let data_values: Vec<JsonValue> = rows.iter().map(|(_, _, data)| data.clone()).collect();
    let mut property_columns: Vec<ArrayRef> =
        Vec::with_capacity(schema.fields().len().saturating_sub(3));
    for field in schema.fields().iter().skip(3) {
        if edge_type.blob_properties.contains(field.name()) {
            let col = build_blob_column(
                field.name(),
                field.is_nullable(),
                &data_values,
                write_budget,
            )?;
            property_columns.push(col);
        } else {
            let col = build_column_from_json(
                field.name(),
                field.data_type(),
                field.is_nullable(),
                &data_values,
                JsonConversionMode::LoaderCompat,
                write_budget,
            )?;
            property_columns.push(col);
        }
    }

    // Keyed edge types derive the id from the (remapped) key columns; an
    // explicit id must equal the derivation exactly. Unkeyed types keep the
    // explicit-or-generated behavior.
    let key_columns = edge_key_columns(
        edge_type,
        &schema,
        &src_column,
        &dst_column,
        &property_columns,
        system_columns,
    )?;
    let ids = rows
        .iter()
        .enumerate()
        .map(|(row_index, (_, _, data))| {
            if let Some(key_columns) = &key_columns {
                let canonical = canonical_key_id(key_columns, row_index)?.ok_or_else(|| {
                    OmniError::manifest(format!(
                        "edge {} is missing a non-null @key value",
                        edge_type.name
                    ))
                })?;
                match data.get(system_columns.id) {
                    None => {}
                    Some(JsonValue::String(explicit_id)) => {
                        if *explicit_id != canonical {
                            return Err(OmniError::manifest(format!(
                                "edge {} explicit id '{}' does not match its canonical @key id '{}'",
                                edge_type.name, explicit_id, canonical
                            )));
                        }
                    }
                    Some(value) => {
                        return Err(OmniError::manifest(format!(
                            "edge {} explicit id must be a string, got {}",
                            edge_type.name, value
                        )));
                    }
                }
                Ok(canonical)
            } else {
                Ok(data
                    .get(system_columns.id)
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                    .unwrap_or_else(generate_id))
            }
        })
        .collect::<Result<Vec<_>>>()?;

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    columns.push(Arc::new(StringArray::from(ids)));
    columns.push(src_column);
    columns.push(dst_column);
    columns.extend(property_columns);

    RecordBatch::try_new(schema, columns).map_err(OmniError::arrow_internal)
}

/// Resolve a keyed edge type's key columns to their built arrays: endpoints
/// from the src/dst columns, composite members from the property columns
/// (schema positions 3+). `Ok(None)` for unkeyed edge types.
fn edge_key_columns(
    edge_type: &omnigraph_compiler::catalog::EdgeType,
    schema: &SchemaRef,
    src_column: &ArrayRef,
    dst_column: &ArrayRef,
    property_columns: &[ArrayRef],
    system_columns: SystemColumns,
) -> Result<Option<Vec<ArrayRef>>> {
    edge_type
        .key
        .as_ref()
        .map(|columns| {
            columns
                .iter()
                .map(|column| match column.as_str() {
                    endpoint if endpoint == system_columns.src => Ok(src_column.clone()),
                    endpoint if endpoint == system_columns.dst => Ok(dst_column.clone()),
                    property => {
                        let schema_index = schema.index_of(property).map_err(|_| {
                            OmniError::manifest_internal(format!(
                                "@key property '{property}' is missing from edge {} Arrow schema",
                                edge_type.name
                            ))
                        })?;
                        schema_index
                            .checked_sub(3)
                            .and_then(|property_index| property_columns.get(property_index))
                            .cloned()
                            .ok_or_else(|| {
                                OmniError::manifest_internal(format!(
                                    "@key property '{property}' has an invalid schema position"
                                ))
                            })
                    }
                })
                .collect::<Result<Vec<_>>>()
        })
        .transpose()
}

/// Normalize a bounded group of caller-shaped rows into one dense logical
/// Arrow batch. This keeps strict validation at the graph facade without
/// paying one RecordBatch allocation per NDJSON line.
/// Normalize strict rows into one batch. With `keep_omitted` (an `upsert`
/// load), the batch is on the type's relaxed schema and the returned cells
/// name the properties each row leaves out, which the load fills from the
/// stored row before staging.
pub(crate) fn normalize_strict_json_rows(
    catalog: &Catalog,
    table_key: &str,
    rows: &[JsonValue],
    write_budget: WriteBudget,
    keep_omitted: bool,
) -> Result<(RecordBatch, OmittedCells)> {
    if rows.is_empty() {
        return Err(OmniError::manifest_internal(
            "strict entity normalization requires at least one entity",
        ));
    }
    if let Some(type_name) = table_key.strip_prefix("node:") {
        let node_type = catalog
            .node_types
            .get(type_name)
            .ok_or_else(|| OmniError::manifest(format!("unknown node type '{type_name}'")))?;
        let (node_type, omitted) =
            relaxed_node_type(node_type, rows.iter(), catalog.system_columns, keep_omitted);
        let batch =
            normalize_strict_node_rows(&node_type, rows, catalog.system_columns, write_budget)?;
        Ok((batch, omitted))
    } else if let Some(type_name) = table_key.strip_prefix("edge:") {
        let edge_type = catalog
            .edge_types
            .get(type_name)
            .ok_or_else(|| OmniError::manifest(format!("unknown edge type '{type_name}'")))?;
        let (edge_type, omitted) =
            relaxed_edge_type(edge_type, rows.iter(), catalog.system_columns, keep_omitted);
        let batch =
            normalize_strict_edge_rows(&edge_type, rows, catalog.system_columns, write_budget)?;
        Ok((batch, omitted))
    } else {
        Err(OmniError::manifest(format!(
            "invalid table key '{table_key}'"
        )))
    }
}

fn normalize_strict_node_rows(
    node_type: &NodeType,
    rows: &[JsonValue],
    system_columns: SystemColumns,
    write_budget: WriteBudget,
) -> Result<RecordBatch> {
    let objects = strict_row_objects(rows)?;
    let table_key = format!("node:{}", node_type.name);
    for object in &objects {
        validate_strict_input_fields(
            &table_key,
            object,
            &node_type.properties,
            &[],
            system_columns,
        )?;
        validate_optional_row_id(&node_type.name, object, system_columns)?;
    }

    let schema = Arc::clone(&node_type.arrow_schema);
    preflight_strict_rows_arrow_bytes(
        &schema,
        &objects,
        &node_type.blob_properties,
        write_budget.bytes(),
    )?;
    preflight_blob_decode_budget(
        &table_key,
        node_type.blob_properties.iter().map(String::as_str),
        &rows.iter().collect::<Vec<_>>(),
        write_budget,
    )?;

    let mut property_columns = Vec::with_capacity(schema.fields().len().saturating_sub(1));
    for field in schema.fields().iter().skip(1) {
        let column = if node_type.blob_properties.contains(field.name()) {
            build_blob_column(field.name(), field.is_nullable(), rows, write_budget)?
        } else {
            build_column_from_json(
                field.name(),
                field.data_type(),
                field.is_nullable(),
                rows,
                JsonConversionMode::Strict,
                write_budget,
            )?
        };
        property_columns.push(column);
    }

    let key_columns = node_type
        .key
        .as_ref()
        .map(|properties| {
            properties
                .iter()
                .map(|property| {
                    let schema_index = schema.index_of(property).map_err(|_| {
                        OmniError::manifest_internal(format!(
                            "@key property '{property}' is missing from node {} strict schema",
                            node_type.name
                        ))
                    })?;
                    property_columns
                        .get(schema_index.saturating_sub(1))
                        .cloned()
                        .ok_or_else(|| {
                            OmniError::manifest_internal(format!(
                                "@key property '{property}' has an invalid strict schema position"
                            ))
                        })
                })
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?;

    let ids = objects
        .iter()
        .enumerate()
        .map(|(row_index, object)| {
            let explicit_id = optional_row_id(&node_type.name, object, system_columns)?;
            if let Some(key_columns) = &key_columns {
                let canonical = canonical_key_id(key_columns, row_index)?.ok_or_else(|| {
                    OmniError::manifest(format!(
                        "node {} is missing a non-null @key value",
                        node_type.name
                    ))
                })?;
                if let Some(explicit_id) = explicit_id
                    && explicit_id != canonical
                {
                    return Err(OmniError::manifest(format!(
                        "node {} explicit id '{}' does not match its canonical @key id '{}'",
                        node_type.name, explicit_id, canonical
                    )));
                }
                Ok(canonical)
            } else {
                Ok(explicit_id.map(str::to_string).unwrap_or_else(generate_id))
            }
        })
        .collect::<Result<Vec<_>>>()?;

    let mut columns = Vec::with_capacity(schema.fields().len());
    columns.push(Arc::new(StringArray::from(ids)) as ArrayRef);
    columns.extend(property_columns);
    RecordBatch::try_new(schema, columns).map_err(OmniError::arrow_internal)
}

fn normalize_strict_edge_rows(
    edge_type: &EdgeType,
    rows: &[JsonValue],
    system_columns: SystemColumns,
    write_budget: WriteBudget,
) -> Result<RecordBatch> {
    let objects = strict_row_objects(rows)?;
    let table_key = format!("edge:{}", edge_type.name);
    for object in &objects {
        validate_strict_input_fields(
            &table_key,
            object,
            &edge_type.properties,
            &[system_columns.src, system_columns.dst],
            system_columns,
        )?;
        validate_optional_row_id(&edge_type.name, object, system_columns)?;
        validate_required_row_string(&edge_type.name, system_columns.src, object)?;
        validate_required_row_string(&edge_type.name, system_columns.dst, object)?;
    }

    let schema = Arc::clone(&edge_type.arrow_schema);
    preflight_strict_rows_arrow_bytes(
        &schema,
        &objects,
        &edge_type.blob_properties,
        write_budget.bytes(),
    )?;
    preflight_blob_decode_budget(
        &table_key,
        edge_type.blob_properties.iter().map(String::as_str),
        &rows.iter().collect::<Vec<_>>(),
        write_budget,
    )?;

    let srcs = objects
        .iter()
        .map(|object| validate_required_row_string(&edge_type.name, system_columns.src, object))
        .collect::<Result<Vec<_>>>()?;
    let dsts = objects
        .iter()
        .map(|object| validate_required_row_string(&edge_type.name, system_columns.dst, object))
        .collect::<Result<Vec<_>>>()?;
    let src_column: ArrayRef = Arc::new(StringArray::from(srcs));
    let dst_column: ArrayRef = Arc::new(StringArray::from(dsts));

    let mut property_columns = Vec::with_capacity(schema.fields().len().saturating_sub(3));
    for field in schema.fields().iter().skip(3) {
        let column = if edge_type.blob_properties.contains(field.name()) {
            build_blob_column(field.name(), field.is_nullable(), rows, write_budget)?
        } else {
            build_column_from_json(
                field.name(),
                field.data_type(),
                field.is_nullable(),
                rows,
                JsonConversionMode::Strict,
                write_budget,
            )?
        };
        property_columns.push(column);
    }

    // Keyed edge types derive the id from the key columns; an explicit id
    // must equal the derivation exactly. Unkeyed types keep the
    // explicit-or-generated behavior.
    let key_columns = edge_key_columns(
        edge_type,
        &schema,
        &src_column,
        &dst_column,
        &property_columns,
        system_columns,
    )?;
    let ids = objects
        .iter()
        .enumerate()
        .map(|(row_index, object)| {
            let explicit_id = optional_row_id(&edge_type.name, object, system_columns)?;
            if let Some(key_columns) = &key_columns {
                let canonical = canonical_key_id(key_columns, row_index)?.ok_or_else(|| {
                    OmniError::manifest(format!(
                        "edge {} is missing a non-null @key value",
                        edge_type.name
                    ))
                })?;
                if let Some(explicit_id) = explicit_id
                    && explicit_id != canonical
                {
                    return Err(OmniError::manifest(format!(
                        "edge {} explicit id '{}' does not match its canonical @key id '{}'",
                        edge_type.name, explicit_id, canonical
                    )));
                }
                Ok(canonical)
            } else {
                Ok(explicit_id.map(str::to_string).unwrap_or_else(generate_id))
            }
        })
        .collect::<Result<Vec<_>>>()?;

    let mut columns = Vec::with_capacity(schema.fields().len());
    columns.push(Arc::new(StringArray::from(ids)) as ArrayRef);
    columns.push(src_column);
    columns.push(dst_column);
    columns.extend(property_columns);
    RecordBatch::try_new(schema, columns).map_err(OmniError::arrow_internal)
}

fn strict_row_objects(rows: &[JsonValue]) -> Result<Vec<&serde_json::Map<String, JsonValue>>> {
    rows.iter()
        .map(|row| {
            row.as_object()
                .ok_or_else(|| OmniError::manifest("strict input must be one JSON object"))
        })
        .collect()
}

fn validate_strict_input_fields(
    table_key: &str,
    object: &serde_json::Map<String, JsonValue>,
    properties: &HashMap<String, PropType>,
    structural_fields: &[&str],
    system_columns: SystemColumns,
) -> Result<()> {
    for field in object.keys() {
        if is_reserved_physical_input_field(field) {
            return Err(OmniError::manifest(format!(
                "input field '{field}' is reserved physical state"
            )));
        }
        if field == system_columns.id
            || structural_fields.contains(&field.as_str())
            || properties.contains_key(field)
        {
            continue;
        }
        return Err(OmniError::manifest(format!(
            "unknown input field '{field}' for '{table_key}'"
        )));
    }
    Ok(())
}

fn is_reserved_physical_input_field(field: &str) -> bool {
    field == "_tombstone" || lance_core::is_system_column(field)
}

fn validate_optional_row_id(
    type_name: &str,
    object: &serde_json::Map<String, JsonValue>,
    system_columns: SystemColumns,
) -> Result<()> {
    optional_row_id(type_name, object, system_columns).map(|_| ())
}

fn optional_row_id<'a>(
    type_name: &str,
    object: &'a serde_json::Map<String, JsonValue>,
    system_columns: SystemColumns,
) -> Result<Option<&'a str>> {
    match object.get(system_columns.id) {
        Some(JsonValue::String(value)) => Ok(Some(value)),
        Some(value) => Err(OmniError::manifest(format!(
            "input entity of type '{type_name}' field '{}' must be a string, got {value}",
            system_columns.id
        ))),
        None => Ok(None),
    }
}

fn validate_required_row_string<'a>(
    type_name: &str,
    field: &str,
    object: &'a serde_json::Map<String, JsonValue>,
) -> Result<&'a str> {
    match object.get(field) {
        Some(JsonValue::String(value)) => Ok(value),
        Some(JsonValue::Null) => Err(OmniError::manifest(format!(
            "input entity of type '{type_name}' requires non-null string field '{field}'"
        ))),
        Some(value) => Err(OmniError::manifest(format!(
            "input entity of type '{type_name}' field '{field}' must be a string, got {value}"
        ))),
        None => Err(OmniError::manifest(format!(
            "input entity of type '{type_name}' requires explicit field '{field}'"
        ))),
    }
}

#[cfg(test)]
fn preflight_strict_row_arrow_bytes_with_limit(
    schema: &arrow_schema::Schema,
    object: &serde_json::Map<String, JsonValue>,
    limit: u64,
) -> Result<()> {
    let mut projected = 0_u64;
    for field in schema.fields() {
        let value = object.get(field.name()).unwrap_or(&JsonValue::Null);
        projected =
            projected.saturating_add(projected_strict_column_bytes(field.data_type(), value)?);
        if projected > limit {
            return Err(OmniError::resource_limit(
                "strict_input_arrow_bytes",
                limit,
                projected,
            ));
        }
    }
    Ok(())
}

fn preflight_strict_rows_arrow_bytes(
    schema: &arrow_schema::Schema,
    objects: &[&serde_json::Map<String, JsonValue>],
    blob_properties: &std::collections::HashSet<String>,
    limit: u64,
) -> Result<()> {
    let mut projected = 0_u64;
    for object in objects {
        for field in schema.fields() {
            let value = object.get(field.name()).unwrap_or(&JsonValue::Null);
            let field_bytes =
                projected_strict_field_bytes(field, value, blob_properties.contains(field.name()))?;
            projected = projected.saturating_add(field_bytes);
            if projected > limit {
                return Err(OmniError::resource_limit(
                    "strict_input_arrow_bytes",
                    limit,
                    projected,
                ));
            }
        }
    }
    Ok(())
}

fn projected_strict_field_bytes(
    field: &arrow_schema::Field,
    value: &JsonValue,
    blob_property: bool,
) -> Result<u64> {
    if blob_property {
        Ok(16_u64.saturating_add(match value.as_str() {
            Some(value) if value.starts_with("base64:") => 0,
            _ => estimate_json_arrow_bytes(value)?,
        }))
    } else {
        projected_strict_column_bytes(field.data_type(), value)
    }
}

fn projected_strict_column_bytes(data_type: &DataType, value: &JsonValue) -> Result<u64> {
    const ARRAY_BUFFER_OVERHEAD: u64 = 16;
    let bytes = match data_type {
        DataType::Utf8 => ARRAY_BUFFER_OVERHEAD.saturating_add(
            value
                .as_str()
                .and_then(|value| u64::try_from(value.len()).ok())
                .unwrap_or_default(),
        ),
        DataType::Int32 | DataType::Float32 | DataType::Date32 => ARRAY_BUFFER_OVERHEAD + 4,
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Date64 => {
            ARRAY_BUFFER_OVERHEAD + 8
        }
        DataType::UInt32 => ARRAY_BUFFER_OVERHEAD + 4,
        DataType::Boolean => ARRAY_BUFFER_OVERHEAD + 1,
        DataType::List(child) => {
            let mut bytes = ARRAY_BUFFER_OVERHEAD;
            if let Some(items) = value.as_array() {
                for item in items {
                    bytes = bytes
                        .saturating_add(projected_strict_list_item_bytes(child.data_type(), item)?);
                }
            }
            bytes
        }
        DataType::FixedSizeList(child, dimension) => {
            let dimension = u64::try_from(*dimension).map_err(|_| {
                OmniError::manifest_internal(format!(
                    "strict-row vector has invalid dimension {dimension}"
                ))
            })?;
            // The child values at full width, present or null, and one
            // validity bit per child slot: a null vector appends `dimension`
            // null children. A whole byte per slot overstated a Float32
            // vector by a quarter.
            let child_width = projected_strict_fixed_width(child.data_type())?;
            ARRAY_BUFFER_OVERHEAD
                .saturating_add(dimension.saturating_mul(child_width))
                .saturating_add(dimension.div_ceil(8))
        }
        other => {
            return Err(OmniError::manifest(format!(
                "strict input has unsupported Arrow type {other:?}"
            )));
        }
    };
    Ok(bytes)
}

fn projected_strict_list_item_bytes(data_type: &DataType, value: &JsonValue) -> Result<u64> {
    match data_type {
        DataType::Utf8 => Ok(8_u64.saturating_add(
            value
                .as_str()
                .and_then(|value| u64::try_from(value.len()).ok())
                .unwrap_or_default(),
        )),
        other => projected_strict_fixed_width(other).map(|width| width + 1),
    }
}

fn projected_strict_fixed_width(data_type: &DataType) -> Result<u64> {
    match data_type {
        DataType::Boolean => Ok(1),
        DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => Ok(4),
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Date64 => Ok(8),
        other => Err(OmniError::manifest(format!(
            "strict input has unsupported nested Arrow type {other:?}"
        ))),
    }
}

/// Refuse an oversized aggregate base64 payload before any blob bytes are
/// decoded. The later Arrow-sized staging check remains authoritative for all
/// columns and allocator overhead; this guard prevents encoded input from
/// briefly allocating an over-limit decoded copy first.
fn preflight_blob_decode_budget<'a>(
    table_key: &str,
    blob_properties: impl Iterator<Item = &'a str>,
    rows: &[&JsonValue],
    write_budget: WriteBudget,
) -> Result<()> {
    let mut decoded_bytes = 0_u64;
    for property in blob_properties {
        for row in rows {
            let Some(encoded) = row
                .get(property)
                .and_then(JsonValue::as_str)
                .and_then(|value| value.strip_prefix("base64:"))
            else {
                continue;
            };
            let estimate = decoded_blob_bytes(encoded)?;
            decoded_bytes = decoded_bytes.checked_add(estimate).ok_or_else(|| {
                OmniError::manifest_internal("decoded blob input byte count overflow")
            })?;
            if decoded_bytes > write_budget.bytes() {
                return Err(OmniError::resource_limit(
                    format!("decoded blob input bytes for {table_key}"),
                    write_budget.bytes(),
                    decoded_bytes,
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn decoded_blob_bytes(encoded: &str) -> Result<u64> {
    let bytes = base64::decoded_len_estimate(encoded.len()).saturating_sub(
        encoded
            .as_bytes()
            .iter()
            .rev()
            .take_while(|&&byte| byte == b'=')
            .take(2)
            .count(),
    );
    u64::try_from(bytes).map_err(|_| OmniError::manifest_internal("decoded Blob bytes exceed u64"))
}

/// Append a blob value (URI or base64 bytes) to a BlobArrayBuilder.
pub(crate) fn append_blob_value(
    builder: &mut BlobArrayBuilder,
    value: &str,
    write_budget: WriteBudget,
) -> Result<()> {
    if let Some(encoded) = value.strip_prefix("base64:") {
        let decoded_estimate = decoded_blob_bytes(encoded)?;
        if decoded_estimate > write_budget.bytes() {
            return Err(OmniError::resource_limit(
                "decoded blob input bytes",
                write_budget.bytes(),
                decoded_estimate,
            ));
        }
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|e| OmniError::manifest(format!("invalid base64 blob data: {}", e)))?;
        builder.push_bytes(bytes).map_err(OmniError::lance_internal)
    } else {
        // Treat as URI. Bound builder scratch before Lance copies the string;
        // policy/scheme/containment validation remains operation-wide after
        // last-write-wins folding.
        crate::blob::validate_external_blob_uri_builder_input(value)?;
        builder.push_uri(value).map_err(OmniError::lance_internal)
    }
}

/// Build a blob column from JSON values using Lance BlobArrayBuilder.
fn build_blob_column(
    name: &str,
    nullable: bool,
    rows: &[JsonValue],
    write_budget: WriteBudget,
) -> Result<ArrayRef> {
    let mut builder = BlobArrayBuilder::new(rows.len());
    for row in rows {
        match row.get(name) {
            Some(JsonValue::String(s)) => {
                append_blob_value(&mut builder, s, write_budget)?;
            }
            Some(JsonValue::Null) | None if nullable => {
                builder.push_null().map_err(OmniError::lance_internal)?;
            }
            Some(JsonValue::Null) | None => {
                return Err(OmniError::manifest(format!(
                    "non-nullable blob property '{}' has null values",
                    name
                )));
            }
            _ => {
                return Err(OmniError::manifest(format!(
                    "blob property '{}' must be a URI string or base64: prefixed data",
                    name
                )));
            }
        }
    }
    builder.finish().map_err(OmniError::lance_internal)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JsonConversionMode {
    LoaderCompat,
    Strict,
}

fn build_column_from_json(
    name: &str,
    data_type: &DataType,
    nullable: bool,
    rows: &[JsonValue],
    mode: JsonConversionMode,
    write_budget: WriteBudget,
) -> Result<ArrayRef> {
    let array: ArrayRef = match data_type {
        DataType::Utf8 => Arc::new(
            rows.iter()
                .map(|row| row.get(name).and_then(|v| v.as_str()))
                .collect::<StringArray>(),
        ),
        DataType::Int32 => {
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                let value = row.get(name).unwrap_or(&JsonValue::Null);
                let converted = if let Some(value) = value.as_i64() {
                    Some(i32::try_from(value).map_err(|_| {
                        OmniError::manifest(format!(
                            "property '{name}' value {value} exceeds Int32 range"
                        ))
                    })?)
                } else if let Some(value) = value.as_u64() {
                    Some(i32::try_from(value).map_err(|_| {
                        OmniError::manifest(format!(
                            "property '{name}' value {value} exceeds Int32 range"
                        ))
                    })?)
                } else {
                    None
                };
                values.push(converted);
            }
            Arc::new(Int32Array::from(values))
        }
        DataType::Int64 => {
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                let value = row.get(name).unwrap_or(&JsonValue::Null);
                let converted = if let Some(value) = value.as_i64() {
                    Some(value)
                } else if let Some(value) = value.as_u64() {
                    Some(i64::try_from(value).map_err(|_| {
                        OmniError::manifest(format!(
                            "property '{name}' value {value} exceeds Int64 range"
                        ))
                    })?)
                } else {
                    None
                };
                values.push(converted);
            }
            Arc::new(Int64Array::from(values))
        }
        DataType::UInt32 => {
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                let value = row.get(name).unwrap_or(&JsonValue::Null);
                let converted = if let Some(value) = value.as_u64() {
                    Some(u32::try_from(value).map_err(|_| {
                        OmniError::manifest(format!(
                            "property '{name}' value {value} exceeds UInt32 range"
                        ))
                    })?)
                } else if let Some(value) = value.as_i64() {
                    Some(u32::try_from(value).map_err(|_| {
                        OmniError::manifest(format!(
                            "property '{name}' value {value} exceeds UInt32 range"
                        ))
                    })?)
                } else {
                    None
                };
                values.push(converted);
            }
            Arc::new(UInt32Array::from(values))
        }
        DataType::UInt64 => {
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                let value = row.get(name).unwrap_or(&JsonValue::Null);
                let converted = if let Some(value) = value.as_u64() {
                    Some(value)
                } else if let Some(value) = value.as_i64() {
                    Some(u64::try_from(value).map_err(|_| {
                        OmniError::manifest(format!(
                            "property '{name}' value {value} exceeds UInt64 range"
                        ))
                    })?)
                } else {
                    None
                };
                values.push(converted);
            }
            Arc::new(UInt64Array::from(values))
        }
        DataType::Float32 => {
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                let value = row.get(name).unwrap_or(&JsonValue::Null);
                values.push(
                    value
                        .as_f64()
                        .map(|value| checked_json_f32(value, &format!("property '{name}'")))
                        .transpose()?,
                );
            }
            Arc::new(Float32Array::from(values))
        }
        DataType::Float64 => {
            let values: Vec<Option<f64>> = rows
                .iter()
                .map(|row| row.get(name).and_then(|v| v.as_f64()))
                .collect();
            Arc::new(Float64Array::from(values))
        }
        DataType::Boolean => {
            let values: Vec<Option<bool>> = rows
                .iter()
                .map(|row| row.get(name).and_then(|v| v.as_bool()))
                .collect();
            Arc::new(BooleanArray::from(values))
        }
        DataType::Date32 => {
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                values.push(parse_date32_json_value(
                    name,
                    row.get(name).unwrap_or(&JsonValue::Null),
                )?);
            }
            Arc::new(Date32Array::from(values))
        }
        DataType::Date64 => {
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                values.push(parse_date64_json_value(
                    name,
                    row.get(name).unwrap_or(&JsonValue::Null),
                )?);
            }
            Arc::new(Date64Array::from(values))
        }
        DataType::List(field) => {
            let mut builder = ListBuilder::with_capacity(
                make_list_value_builder(field.data_type(), rows.len())?,
                rows.len(),
            )
            .with_field(field.clone());
            for row in rows {
                let value = row.get(name).unwrap_or(&JsonValue::Null);
                if value.is_null() {
                    builder.append(false);
                    continue;
                }
                let items = value.as_array().ok_or_else(|| {
                    OmniError::manifest(format!(
                        "list property '{}' expects a JSON array, got {}",
                        name, value
                    ))
                })?;
                for item in items {
                    append_json_list_item(name, builder.values(), field.data_type(), item)?;
                }
                builder.append(true);
            }
            Arc::new(builder.finish())
        }
        DataType::FixedSizeList(child_field, dim) => {
            // Vector type: parse JSON array of floats into FixedSizeList<Float32>
            let dim = *dim;
            let dim_usize = usize::try_from(dim).map_err(|_| {
                OmniError::manifest_internal(format!(
                    "vector property '{name}' has invalid dimension {dim}"
                ))
            })?;
            if mode == JsonConversionMode::Strict {
                // Strict row normalization must reject malformed input and
                // prove the builder's lower-bound allocation before creating
                // it. A legal compiler dimension can still approach i32::MAX;
                // even one nullable null would otherwise reserve or append
                // billions of child slots before the post-build batch bound.
                for row in rows {
                    let value = row.get(name).unwrap_or(&JsonValue::Null);
                    match value {
                        JsonValue::Array(items) => {
                            if items.len() != dim_usize {
                                return Err(OmniError::manifest(format!(
                                    "vector property '{}' expects {} dimensions, got {}",
                                    name,
                                    dim,
                                    items.len()
                                )));
                            }
                            for item in items {
                                let Some(value) = item.as_f64() else {
                                    return Err(OmniError::manifest(format!(
                                        "vector property '{}' elements must be numeric, got {}",
                                        name, item
                                    )));
                                };
                                checked_json_f32(value, "vector element")?;
                            }
                        }
                        JsonValue::Null if nullable => {}
                        JsonValue::Null => {
                            return Err(OmniError::manifest(format!(
                                "non-nullable vector property '{}' has null values",
                                name
                            )));
                        }
                        other => {
                            return Err(OmniError::manifest(format!(
                                "vector property '{}' expects a JSON array, got {}",
                                name, other
                            )));
                        }
                    }
                }
                let allocation_bytes = u64::try_from(rows.len())
                    .ok()
                    .and_then(|rows| rows.checked_mul(u64::try_from(dim_usize).ok()?))
                    .and_then(|values| values.checked_mul(4))
                    .unwrap_or(u64::MAX);
                if allocation_bytes > write_budget.bytes() {
                    return Err(OmniError::resource_limit(
                        "strict_input_arrow_bytes",
                        write_budget.bytes(),
                        allocation_bytes,
                    ));
                }
            }
            let mut builder = FixedSizeListBuilder::with_capacity(
                Float32Builder::with_capacity(rows.len() * dim_usize),
                dim,
                rows.len(),
            )
            .with_field(child_field.clone());
            for row in rows {
                if let Some(arr) = row.get(name).and_then(|v| v.as_array()) {
                    if arr.len() != dim_usize {
                        return Err(OmniError::manifest(format!(
                            "vector property '{}' expects {} dimensions, got {}",
                            name,
                            dim,
                            arr.len()
                        )));
                    }
                    for val in arr {
                        // Parity with the mutation path: non-numeric elements
                        // (null — what json! emits for a non-finite float —
                        // strings, bools) are rejected loudly, never coerced
                        // to 0.0, which would silently corrupt the vector's
                        // direction while passing every dimension check.
                        let Some(v) = val.as_f64() else {
                            return Err(OmniError::manifest(format!(
                                "vector property '{}' elements must be numeric, got {}",
                                name, val
                            )));
                        };
                        builder
                            .values()
                            .append_value(checked_json_f32(v, "vector element")?);
                    }
                    builder.append(true);
                } else if nullable {
                    for _ in 0..dim_usize {
                        builder.values().append_null();
                    }
                    builder.append(false);
                } else {
                    return Err(OmniError::manifest(format!(
                        "non-nullable vector property '{}' has null values",
                        name
                    )));
                }
            }
            Arc::new(builder.finish())
        }
        _ if mode == JsonConversionMode::Strict => {
            return Err(OmniError::manifest(format!(
                "strict property '{name}' has unsupported Arrow type {data_type:?}"
            )));
        }
        _ => {
            // Unsupported type: fill with nulls
            let values: Vec<Option<&str>> = vec![None; rows.len()];
            Arc::new(StringArray::from(values))
        }
    };

    if mode == JsonConversionMode::Strict {
        for (row_index, row) in rows.iter().enumerate() {
            let input = row.get(name).unwrap_or(&JsonValue::Null);
            if !input.is_null() && array.is_null(row_index) {
                return Err(OmniError::manifest(format!(
                    "strict property '{name}' expects {data_type:?}, got {input}"
                )));
            }
        }
        if matches!(data_type, DataType::List(_)) {
            let list = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "strict list conversion for '{name}' produced a non-list array"
                ))
            })?;
            for row_index in 0..list.len() {
                if !list.is_null(row_index) && list.value(row_index).null_count() != 0 {
                    return Err(OmniError::manifest(format!(
                        "strict list property '{name}' contains a null or invalid item"
                    )));
                }
            }
        }
    }

    if !nullable && array.null_count() > 0 {
        return Err(OmniError::manifest(format!(
            "non-nullable property '{}' has null or invalid values",
            name
        )));
    }

    Ok(array)
}

fn make_list_value_builder(data_type: &DataType, capacity: usize) -> Result<Box<dyn ArrayBuilder>> {
    Ok(match data_type {
        DataType::Utf8 => Box::new(StringBuilder::with_capacity(capacity, capacity * 8)),
        DataType::Boolean => Box::new(BooleanBuilder::with_capacity(capacity)),
        DataType::Int32 => Box::new(Int32Builder::with_capacity(capacity)),
        DataType::Int64 => Box::new(Int64Builder::with_capacity(capacity)),
        DataType::UInt32 => Box::new(UInt32Builder::with_capacity(capacity)),
        DataType::UInt64 => Box::new(UInt64Builder::with_capacity(capacity)),
        DataType::Float32 => Box::new(Float32Builder::with_capacity(capacity)),
        DataType::Float64 => Box::new(Float64Builder::with_capacity(capacity)),
        DataType::Date32 => Box::new(Date32Builder::with_capacity(capacity)),
        DataType::Date64 => Box::new(Date64Builder::with_capacity(capacity)),
        other => {
            return Err(OmniError::manifest(format!(
                "unsupported list element data type {:?}",
                other
            )));
        }
    })
}

fn checked_json_f32(value: f64, context: &str) -> Result<f32> {
    if !value.is_finite() {
        return Err(OmniError::manifest(format!(
            "{context} value {value} must be finite for Float32"
        )));
    }
    // Judge range after IEEE round-to-nearest conversion. A shortest decimal
    // spelling that round-trips through JSON may land just outside the exact
    // f64 value of `f32::MAX` while still converting back to finite
    // `f32::MAX`; rejecting it would make export/import asymmetric.
    let narrowed = value as f32;
    if !narrowed.is_finite() {
        return Err(OmniError::manifest(format!(
            "{context} value {value} exceeds Float32 range"
        )));
    }
    Ok(narrowed)
}

fn append_json_list_item(
    property: &str,
    builder: &mut Box<dyn ArrayBuilder>,
    data_type: &DataType,
    value: &JsonValue,
) -> Result<()> {
    match data_type {
        DataType::Utf8 => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<StringBuilder>()
                .ok_or_else(|| OmniError::manifest("list Utf8 builder downcast failed"))?;
            if let Some(value) = value.as_str() {
                builder.append_value(value);
            } else {
                builder.append_null();
            }
        }
        DataType::Boolean => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<BooleanBuilder>()
                .ok_or_else(|| OmniError::manifest("list Boolean builder downcast failed"))?;
            if let Some(value) = value.as_bool() {
                builder.append_value(value);
            } else {
                builder.append_null();
            }
        }
        DataType::Int32 => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<Int32Builder>()
                .ok_or_else(|| OmniError::manifest("list Int32 builder downcast failed"))?;
            if let Some(value) = value.as_i64() {
                let value = i32::try_from(value).map_err(|_| {
                    OmniError::manifest(format!("list value {} exceeds Int32 range", value))
                })?;
                builder.append_value(value);
            } else if let Some(value) = value.as_u64() {
                let value = i32::try_from(value).map_err(|_| {
                    OmniError::manifest(format!("list value {} exceeds Int32 range", value))
                })?;
                builder.append_value(value);
            } else {
                builder.append_null();
            }
        }
        DataType::Int64 => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<Int64Builder>()
                .ok_or_else(|| OmniError::manifest("list Int64 builder downcast failed"))?;
            if let Some(value) = value.as_i64() {
                builder.append_value(value);
            } else if let Some(value) = value.as_u64() {
                let value = i64::try_from(value).map_err(|_| {
                    OmniError::manifest(format!("list value {} exceeds Int64 range", value))
                })?;
                builder.append_value(value);
            } else {
                builder.append_null();
            }
        }
        DataType::UInt32 => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<UInt32Builder>()
                .ok_or_else(|| OmniError::manifest("list UInt32 builder downcast failed"))?;
            if let Some(value) = value.as_u64() {
                let value = u32::try_from(value).map_err(|_| {
                    OmniError::manifest(format!("list value {} exceeds UInt32 range", value))
                })?;
                builder.append_value(value);
            } else if let Some(value) = value.as_i64() {
                let value = u32::try_from(value).map_err(|_| {
                    OmniError::manifest(format!("list value {} exceeds UInt32 range", value))
                })?;
                builder.append_value(value);
            } else {
                builder.append_null();
            }
        }
        DataType::UInt64 => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<UInt64Builder>()
                .ok_or_else(|| OmniError::manifest("list UInt64 builder downcast failed"))?;
            if let Some(value) = value.as_u64() {
                builder.append_value(value);
            } else if let Some(value) = value.as_i64() {
                let value = u64::try_from(value).map_err(|_| {
                    OmniError::manifest(format!("list value {} exceeds UInt64 range", value))
                })?;
                builder.append_value(value);
            } else {
                builder.append_null();
            }
        }
        DataType::Float32 => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<Float32Builder>()
                .ok_or_else(|| OmniError::manifest("list Float32 builder downcast failed"))?;
            if let Some(value) = value.as_f64() {
                builder.append_value(checked_json_f32(value, "list value")?);
            } else {
                builder.append_null();
            }
        }
        DataType::Float64 => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<Float64Builder>()
                .ok_or_else(|| OmniError::manifest("list Float64 builder downcast failed"))?;
            if let Some(value) = value.as_f64() {
                builder.append_value(value);
            } else {
                builder.append_null();
            }
        }
        DataType::Date32 => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<Date32Builder>()
                .ok_or_else(|| OmniError::manifest("list Date32 builder downcast failed"))?;
            if let Some(value) = parse_date32_json_value(property, value)? {
                builder.append_value(value);
            } else {
                builder.append_null();
            }
        }
        DataType::Date64 => {
            let builder = builder
                .as_any_mut()
                .downcast_mut::<Date64Builder>()
                .ok_or_else(|| OmniError::manifest("list Date64 builder downcast failed"))?;
            if let Some(value) = parse_date64_json_value(property, value)? {
                builder.append_value(value);
            } else {
                builder.append_null();
            }
        }
        other => {
            return Err(OmniError::manifest(format!(
                "unsupported list element data type {:?}",
                other
            )));
        }
    }

    Ok(())
}

fn parse_date32_json_value(property: &str, value: &JsonValue) -> Result<Option<i32>> {
    if value.is_null() {
        return Ok(None);
    }
    if let Some(days) = value.as_i64() {
        let days = i32::try_from(days).map_err(|_| {
            OmniError::manifest(format!(
                "Date value {days} for property '{property}' is outside the i32 day range"
            ))
        })?;
        return Ok(Some(checked_date32(days)?));
    }
    if let Some(days) = value.as_u64() {
        let days = i32::try_from(days).map_err(|_| {
            OmniError::manifest(format!(
                "Date value {days} for property '{property}' is outside the i32 day range"
            ))
        })?;
        return Ok(Some(checked_date32(days)?));
    }
    if let Some(value) = value.as_str() {
        return parse_date32_literal(value)
            .map(Some)
            .map_err(|e| OmniError::manifest(format!("property '{property}': {e}")));
    }
    Err(OmniError::manifest(format!(
        "invalid Date value {value} for property '{property}': expected an integer day count or a date string"
    )))
}

fn parse_date64_json_value(property: &str, value: &JsonValue) -> Result<Option<i64>> {
    if value.is_null() {
        return Ok(None);
    }
    if let Some(ms) = value.as_i64() {
        return Ok(Some(checked_date64(ms)?));
    }
    if let Some(ms) = value.as_u64() {
        let ms = i64::try_from(ms).map_err(|_| {
            OmniError::manifest(format!(
                "DateTime value {ms} for property '{property}' is outside the i64 millisecond range"
            ))
        })?;
        return Ok(Some(checked_date64(ms)?));
    }
    if let Some(value) = value.as_str() {
        return omnigraph_compiler::check_datetime_literal(value)
            .map_err(OmniError::manifest)
            .and_then(|()| parse_date64_literal(value))
            .map(Some)
            .map_err(|e| OmniError::manifest(format!("property '{property}': {e}")));
    }
    Err(OmniError::manifest(format!(
        "invalid DateTime value {value} for property '{property}': expected an integer millisecond count or a datetime string"
    )))
}

fn checked_date32(days: i32) -> Result<i32> {
    if !omnigraph_compiler::json_output::date32_renderable(days) {
        return Err(OmniError::manifest(format!(
            "Date value {days} is outside the range the JSON writer can format"
        )));
    }
    Ok(days)
}

fn checked_date64(ms: i64) -> Result<i64> {
    if !omnigraph_compiler::json_output::date64_renderable(ms) {
        return Err(OmniError::manifest(format!(
            "DateTime value {ms} is outside the range the JSON writer can format"
        )));
    }
    Ok(ms)
}

fn generate_id() -> String {
    crate::dst_ids::new_ulid().to_string()
}

pub(crate) fn parse_date32_literal(value: &str) -> Result<i32> {
    omnigraph_compiler::date_literal_days(value).map_err(OmniError::manifest)
}

/// The bare arrow `Utf8 -> Date32` cast, time-bearing strings read as their UTC day.
/// `parse_date32_literal` fronts it with the check; the legacy explicit-id compare
/// calls it bare, since old writers derived those ids through this very cast.
fn cast_date32_literal(value: &str) -> Result<i32> {
    omnigraph_compiler::cast_date_literal_days(value).map_err(OmniError::manifest)
}

pub(crate) fn parse_date64_literal(value: &str) -> Result<i64> {
    omnigraph_compiler::datetime_literal_millis(value).map_err(OmniError::manifest)
}

// ─── Value constraint validation ─────────────────────────────────────────────

/// Every `@range` and `@check` constraint of `node_type` that `batch`
/// violates: one entry per constraint in declaration order (the range
/// constraints, then the check constraints), the constraint's index, its
/// first violating row and the refusal; a constraint the batch cannot be
/// checked against (an unchecked type, an invalid pattern, a NaN bound)
/// refuses at row 0.
pub(crate) fn value_constraint_failures(
    batch: &RecordBatch,
    node_type: &omnigraph_compiler::catalog::NodeType,
) -> Vec<(usize, usize, OmniError)> {
    let ranges = node_type
        .range_constraints
        .iter()
        .map(|rc| range_constraint_failure(batch, node_type, rc));
    let checks = node_type
        .check_constraints
        .iter()
        .map(|cc| check_constraint_failure(batch, node_type, cc));
    ranges
        .chain(checks)
        .enumerate()
        .filter_map(|(index, failure)| failure.map(|(row, error)| (index, row, error)))
        .collect()
}

/// The first row of `batch` outside `rc`'s bounds; a list property bounds
/// each element, and nulls are never bounded, so an all-null column passes
/// whatever its physical type.
fn range_constraint_failure(
    batch: &RecordBatch,
    node_type: &omnigraph_compiler::catalog::NodeType,
    rc: &omnigraph_compiler::catalog::RangeConstraint,
) -> Option<(usize, OmniError)> {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;

    let col = batch.column_by_name(&rc.property)?;
    if col.logical_null_count() == col.len() {
        return None;
    }
    let bounds = [
        (rc.min.as_ref(), Ordering::Less, "<", "min"),
        (rc.max.as_ref(), Ordering::Greater, ">", "max"),
    ]
    .map(|(bound, refused, relation, name)| {
        (bound.map(RangeOperand::bound), refused, relation, name)
    });
    let check = |value: RangeOperand| -> Result<()> {
        if value.is_nan() {
            return Err(OmniError::manifest(format!(
                "@range violation on {}.{}: value is NaN",
                node_type.name, rc.property
            )));
        }
        for (bound, refused, relation, name) in bounds {
            let Some(bound) = bound else {
                continue;
            };
            let order = value.compare(bound).ok_or_else(|| {
                OmniError::manifest(format!(
                    "@range on {}.{} has a NaN {name} bound",
                    node_type.name, rc.property
                ))
            })?;
            if order == refused {
                return Err(OmniError::manifest(format!(
                    "@range violation on {}.{}: value {value} {relation} {name} {bound}",
                    node_type.name, rc.property
                )));
            }
        }
        Ok(())
    };
    let unchecked = |data_type: &DataType| {
        OmniError::manifest(format!(
            "@range on {}.{} cannot check values of type {data_type}",
            node_type.name, rc.property
        ))
    };
    if let DataType::List(_) = col.data_type() {
        let list = col.as_list::<i32>();
        let elements = list.values();
        let Some(values) = RangeColumn::new(elements) else {
            return Some((0, unchecked(elements.data_type())));
        };
        for (row, span) in list.value_offsets().windows(2).enumerate() {
            if list.is_null(row) {
                continue;
            }
            for index in span[0] as usize..span[1] as usize {
                if !elements.is_null(index) {
                    if let Err(error) = check(values.value(index)) {
                        return Some((row, error));
                    }
                }
            }
        }
    } else {
        let Some(values) = RangeColumn::new(col) else {
            return Some((0, unchecked(col.data_type())));
        };
        for row in 0..col.len() {
            if !col.is_null(row) {
                if let Err(error) = check(values.value(row)) {
                    return Some((row, error));
                }
            }
        }
    }
    None
}

/// The first row of `batch` whose text leaves `cc`'s pattern.
fn check_constraint_failure(
    batch: &RecordBatch,
    node_type: &omnigraph_compiler::catalog::NodeType,
    cc: &omnigraph_compiler::catalog::CheckConstraint,
) -> Option<(usize, OmniError)> {
    use arrow_array::Array;

    let re = match regex::Regex::new(&cc.pattern) {
        Ok(re) => re,
        Err(e) => {
            return Some((
                0,
                OmniError::manifest(format!(
                    "@check on {}.{} has invalid regex '{}': {}",
                    node_type.name, cc.property, cc.pattern, e
                )),
            ));
        }
    };
    let col = batch.column_by_name(&cc.property)?;
    let str_col = col.as_any().downcast_ref::<StringArray>()?;
    (0..str_col.len())
        .filter(|&row| !str_col.is_null(row))
        .find(|&row| !re.is_match(str_col.value(row)))
        .map(|row| {
            (
                row,
                OmniError::manifest(format!(
                    "@check violation on {}.{}: value '{}' does not match pattern '{}'",
                    node_type.name,
                    cc.property,
                    str_col.value(row),
                    cc.pattern
                )),
            )
        })
}

/// Every enum-typed property of `properties` with a value of `batch` outside
/// its declared set: one entry per property, the properties ordered by name,
/// the property's index in that order, its first offending row and the
/// refusal. Scalar string enums are checked directly; a list-of-enum property
/// is checked element by element, the row being the list's.
pub(crate) fn enum_constraint_failures(
    batch: &RecordBatch,
    properties: &HashMap<String, omnigraph_compiler::types::PropType>,
    type_name: &str,
) -> Vec<(usize, usize, OmniError)> {
    use arrow_array::{Array, ListArray};

    let mut __dst_pp: Vec<_> = properties
        .iter()
        .filter_map(|(name, prop_type)| {
            prop_type
                .enum_values
                .as_ref()
                .map(|allowed| (name, prop_type.list, allowed))
        })
        .collect();
    __dst_pp.sort_by(|a, b| a.0.cmp(b.0));
    __dst_pp
        .into_iter()
        .enumerate()
        .filter_map(|(index, (prop_name, list, allowed))| {
            let col = batch.column_by_name(prop_name)?;
            let invalid = |val: &str| {
                OmniError::manifest(format!(
                    "invalid enum value '{}' for {}.{} (expected: {})",
                    val,
                    type_name,
                    prop_name,
                    allowed.join(", ")
                ))
            };
            let found = if list {
                let list_col = col.as_any().downcast_ref::<ListArray>()?;
                (0..list_col.len())
                    .filter(|&row| !list_col.is_null(row))
                    .find_map(|row| {
                        let item_arr = list_col.value(row);
                        let str_arr = item_arr.as_any().downcast_ref::<StringArray>()?;
                        str_arr
                            .iter()
                            .flatten()
                            .find(|val| !allowed.iter().any(|a| a == val))
                            .map(|val| (row, invalid(val)))
                    })
            } else {
                let str_col = col.as_any().downcast_ref::<StringArray>()?;
                (0..str_col.len())
                    .filter(|&row| !str_col.is_null(row))
                    .find(|&row| !allowed.iter().any(|a| a == str_col.value(row)))
                    .map(|row| (row, invalid(str_col.value(row))))
            };
            found.map(|(row, error)| (index, row, error))
        })
        .collect()
}

/// Every vector property of `distances` whose declared distance leaves a
/// zero vector undefined (`cosine`) with a zero vector in `batch`: one entry
/// per property, the properties ordered by name, the property's index in that
/// order, its first offending row and the refusal. A null is not a vector and
/// passes.
pub(crate) fn zero_vector_failures(
    batch: &RecordBatch,
    distances: &HashMap<String, omnigraph_compiler::schema::vector::VectorDistance>,
    type_name: &str,
) -> Vec<(usize, usize, OmniError)> {
    use arrow_array::{Array, FixedSizeListArray, Float32Array};

    let mut refusing: Vec<_> = distances
        .iter()
        .filter(|(_, distance)| distance.refuses_zero_vector())
        .collect();
    refusing.sort_by(|a, b| a.0.cmp(b.0));
    refusing
        .into_iter()
        .enumerate()
        .filter_map(|(index, (property, distance))| {
            let vectors = batch
                .column_by_name(property)?
                .as_any()
                .downcast_ref::<FixedSizeListArray>()?;
            let values = vectors.values().as_any().downcast_ref::<Float32Array>()?;
            let width = usize::try_from(vectors.value_length()).ok()?;
            (0..vectors.len())
                .filter(|&row| !vectors.is_null(row))
                .find(|&row| {
                    let start = vectors.value_offset(row) as usize;
                    omnigraph_compiler::schema::vector::is_zero_vector(
                        &values.values()[start..start + width],
                    )
                })
                .map(|row| {
                    (
                        index,
                        row,
                        OmniError::manifest(format!(
                            "{type_name}.{property} declares the {distance} distance, which \
                             a zero vector leaves undefined; store a vector with a component \
                             that is not zero, or null"
                        )),
                    )
                })
        })
        .collect()
}

/// Build the composite uniqueness key for `row` over a constraint group's
/// already-resolved columns (in declaration order).
///
/// The key is the *tuple* of per-column scalar strings (`Vec<String>`), keyed
/// directly in the dedup map — there is no separator, so no data value can
/// forge a collision (an earlier version joined on `U+001F`, which a value
/// containing that control char could still defeat).
///
/// - `Ok(None)` if any column is null: the row is exempt (a partial tuple
///   can't violate uniqueness under SQL null semantics).
/// - `Ok(Some(tuple))` otherwise.
/// - `Err(..)` propagated from [`canonical_scalar_key`] on an un-keyable value.
///
/// Shared by every write surface through the unified validation evaluator
/// (`crate::validate::evaluate_unique`, used by the loader, mutation, and
/// branch-merge paths) so they derive identical keys and cannot drift on
/// separator or scalar conversion.
pub(crate) fn composite_unique_key(
    group_columns: &[ArrayRef],
    row: usize,
) -> Result<Option<Vec<String>>> {
    let mut parts = Vec::with_capacity(group_columns.len());
    for column in group_columns {
        match canonical_scalar_key(column, row)? {
            Some(value) => parts.push(value),
            None => return Ok(None),
        }
    }
    Ok(Some(parts))
}

/// Derive the exact physical row id for a typed `@key` tuple (node or edge).
///
/// A one-column key retains the historical scalar spelling. Composite keys use
/// a JSON array of the per-column canonical strings: JSON escaping makes the
/// encoding deterministic and unambiguous without inventing a delimiter that
/// user data could forge.
pub(crate) fn canonical_key_id(key_columns: &[ArrayRef], row: usize) -> Result<Option<String>> {
    let Some(parts) = composite_unique_key(key_columns, row)? else {
        return Ok(None);
    };
    match parts.as_slice() {
        [] => Err(OmniError::manifest_internal(
            "cannot derive an id from an empty @key tuple",
        )),
        [scalar] => Ok(Some(scalar.clone())),
        _ => serde_json::to_string(&parts)
            .map(Some)
            .map_err(|error| OmniError::manifest_internal(format!("encode @key tuple: {error}"))),
    }
}

/// Render a constraint's column tuple for error messages: a single item as
/// `col`, a composite as `(a, b)`. Used for both the column list and the
/// offending value tuple, which share the same shape.
pub(crate) fn format_tuple(items: &[String]) -> String {
    match items {
        [single] => single.clone(),
        _ => format!("({})", items.join(", ")),
    }
}

/// Reduce one typed Arrow scalar at (`array`, `row`) to its canonical key
/// string. This one renderer owns both physical node-id derivation for `@key`
/// writes and logical uniqueness tuples, so input surfaces cannot disagree
/// about width conversion, dates, booleans, or unsigned values.
///
/// - `Ok(None)` for a null value: nulls are exempt from uniqueness (standard
///   SQL semantics over nullable columns).
/// - `Ok(Some(s))` for every scalar type a `@unique` / `@key` column can hold.
///   Strings are covered in all three physical Arrow encodings (`Utf8`,
///   `LargeUtf8`, `Utf8View`), so a legal string column is always keyable
///   regardless of how Lance materializes it on read-back.
/// - `Err(..)` for a non-null value whose Arrow type can't be reduced to a key
///   (a list, blob, or vector column). This fails loudly rather than silently
///   exempting the row, and because every legal scalar encoding is handled
///   above, the error fires only for a genuinely un-keyable column type — never
///   for a legal value that merely arrived in an unenumerated encoding.
pub(crate) fn canonical_scalar_key(array: &ArrayRef, row: usize) -> Result<Option<String>> {
    use arrow_array::{Array, LargeStringArray, StringViewArray};
    if array.is_null(row) {
        return Ok(None);
    }
    if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(Some(a.value(row).to_string()));
    }
    if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(Some(a.value(row).to_string()));
    }
    if let Some(a) = array.as_any().downcast_ref::<StringViewArray>() {
        return Ok(Some(a.value(row).to_string()));
    }
    if let Some(a) = array.as_any().downcast_ref::<Int32Array>() {
        return Ok(Some(a.value(row).to_string()));
    }
    if let Some(a) = array.as_any().downcast_ref::<Int64Array>() {
        return Ok(Some(a.value(row).to_string()));
    }
    if let Some(a) = array.as_any().downcast_ref::<UInt32Array>() {
        return Ok(Some(a.value(row).to_string()));
    }
    if let Some(a) = array.as_any().downcast_ref::<UInt64Array>() {
        return Ok(Some(a.value(row).to_string()));
    }
    if let Some(a) = array.as_any().downcast_ref::<Float32Array>() {
        let value = a.value(row);
        if !value.is_finite() {
            return Err(OmniError::manifest(format!(
                "scalar key: non-finite Float32 value {value} cannot identify an entity"
            )));
        }
        return Ok(Some(if value == 0.0 {
            "0".to_string()
        } else {
            value.to_string()
        }));
    }
    if let Some(a) = array.as_any().downcast_ref::<Float64Array>() {
        let value = a.value(row);
        if !value.is_finite() {
            return Err(OmniError::manifest(format!(
                "scalar key: non-finite Float64 value {value} cannot identify an entity"
            )));
        }
        return Ok(Some(if value == 0.0 {
            "0".to_string()
        } else {
            value.to_string()
        }));
    }
    if let Some(a) = array.as_any().downcast_ref::<BooleanArray>() {
        return Ok(Some(a.value(row).to_string()));
    }
    if let Some(a) = array.as_any().downcast_ref::<Date32Array>() {
        return Ok(Some(a.value(row).to_string()));
    }
    if let Some(a) = array.as_any().downcast_ref::<Date64Array>() {
        return Ok(Some(a.value(row).to_string()));
    }
    Err(OmniError::manifest(format!(
        "scalar key: unsupported column type {:?} for @unique/@key enforcement",
        array.data_type()
    )))
}

/// Compare an explicit physical id from an export with the typed key scalar it
/// accompanies. Comparison happens in the declared Arrow type, not by string,
/// because old writers derived some ids from literal text while export emitted
/// the stored value (notably Date/DateTime and rounded F32).
fn explicit_id_matches_scalar_key(array: &ArrayRef, row: usize, explicit: &str) -> Result<bool> {
    use arrow_array::{Array, LargeStringArray, StringViewArray};
    if array.is_null(row) {
        return Ok(false);
    }
    if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(a.value(row) == explicit);
    }
    if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(a.value(row) == explicit);
    }
    if let Some(a) = array.as_any().downcast_ref::<StringViewArray>() {
        return Ok(a.value(row) == explicit);
    }
    if let Some(a) = array.as_any().downcast_ref::<Int32Array>() {
        return Ok(explicit.parse::<i32>().ok() == Some(a.value(row)));
    }
    if let Some(a) = array.as_any().downcast_ref::<Int64Array>() {
        return Ok(explicit.parse::<i64>().ok() == Some(a.value(row)));
    }
    if let Some(a) = array.as_any().downcast_ref::<UInt32Array>() {
        return Ok(explicit.parse::<u32>().ok() == Some(a.value(row)));
    }
    if let Some(a) = array.as_any().downcast_ref::<UInt64Array>() {
        return Ok(explicit.parse::<u64>().ok() == Some(a.value(row)));
    }
    if let Some(a) = array.as_any().downcast_ref::<Float32Array>() {
        return Ok(explicit
            .parse::<f32>()
            .is_ok_and(|value| value == a.value(row)));
    }
    if let Some(a) = array.as_any().downcast_ref::<Float64Array>() {
        return Ok(explicit
            .parse::<f64>()
            .is_ok_and(|value| value == a.value(row)));
    }
    if let Some(a) = array.as_any().downcast_ref::<BooleanArray>() {
        return Ok(explicit
            .parse::<bool>()
            .is_ok_and(|value| value == a.value(row)));
    }
    if let Some(a) = array.as_any().downcast_ref::<Date32Array>() {
        let parsed = explicit
            .parse::<i32>()
            .ok()
            .or_else(|| cast_date32_literal(explicit).ok());
        return Ok(parsed == Some(a.value(row)));
    }
    if let Some(a) = array.as_any().downcast_ref::<Date64Array>() {
        let parsed = explicit
            .parse::<i64>()
            .ok()
            .or_else(|| parse_date64_literal(explicit).ok());
        return Ok(parsed == Some(a.value(row)));
    }
    Err(OmniError::manifest(format!(
        "scalar key: unsupported column type {:?} for explicit id comparison",
        array.data_type()
    )))
}

/// Accept either the current exact tuple id or a legacy id derived from one
/// typed key component. Before composite keys were made physical, writers used
/// whichever component was first in that version's runtime catalog. Supported
/// property renames could change that lexical order, so one old export may
/// legitimately contain scalar ids from different tuple positions. The caller
/// always persists `canonical_id` and records an endpoint remap; accepting an
/// old spelling never weakens the invariant that physical `id` equals the
/// complete typed key. If the same old id names different tuples, the typed
/// remap rejects the import as ambiguous before any effect.
fn explicit_id_matches_node_key(
    key_columns: &[ArrayRef],
    row: usize,
    explicit: &str,
    canonical_id: &str,
) -> Result<bool> {
    if explicit == canonical_id {
        return Ok(true);
    }
    if key_columns.is_empty() {
        return Err(OmniError::manifest_internal(
            "cannot compare an explicit id to an empty @key tuple",
        ));
    }
    for column in key_columns {
        if explicit_id_matches_scalar_key(column, row, explicit)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The values of a `@range` column in their declared type.
enum RangeColumn<'a> {
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
}

impl<'a> RangeColumn<'a> {
    /// `None` for a type `@range` cannot check, which the caller refuses
    /// rather than skips.
    fn new(col: &'a ArrayRef) -> Option<Self> {
        let any = col.as_any();
        Some(match col.data_type() {
            DataType::Int32 => Self::Int32(any.downcast_ref()?),
            DataType::Int64 => Self::Int64(any.downcast_ref()?),
            DataType::UInt32 => Self::UInt32(any.downcast_ref()?),
            DataType::UInt64 => Self::UInt64(any.downcast_ref()?),
            DataType::Float32 => Self::Float32(any.downcast_ref()?),
            DataType::Float64 => Self::Float64(any.downcast_ref()?),
            _ => return None,
        })
    }

    fn value(&self, row: usize) -> RangeOperand {
        match self {
            Self::Int32(values) => RangeOperand::Integer(values.value(row).into()),
            Self::Int64(values) => RangeOperand::Integer(values.value(row).into()),
            Self::UInt32(values) => RangeOperand::Integer(values.value(row).into()),
            Self::UInt64(values) => RangeOperand::Integer(values.value(row).into()),
            Self::Float32(values) => RangeOperand::Float(values.value(row).into()),
            Self::Float64(values) => RangeOperand::Float(values.value(row)),
        }
    }
}

/// A `@range` value or bound, compared without rounding. Integers widen to
/// i128, which holds every I32, I64, U32 and U64 value and every Integer
/// bound; F32 widens to F64 exactly. An integer and a double compare against
/// the double's exact value, so a Float bound on an integer property, or an
/// Integer bound on a float property, rounds neither side.
#[derive(Clone, Copy)]
enum RangeOperand {
    Integer(i128),
    Float(f64),
}

impl RangeOperand {
    fn bound(literal: &omnigraph_compiler::catalog::LiteralValue) -> Self {
        use omnigraph_compiler::catalog::LiteralValue;
        match literal {
            LiteralValue::Integer(value) => Self::Integer((*value).into()),
            LiteralValue::Float(value) => Self::Float(*value),
        }
    }

    fn is_nan(self) -> bool {
        matches!(self, Self::Float(value) if value.is_nan())
    }

    /// `None` when either side is NaN.
    fn compare(self, other: Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Integer(left), Self::Integer(right)) => Some(left.cmp(&right)),
            (Self::Float(left), Self::Float(right)) => left.partial_cmp(&right),
            (Self::Integer(left), Self::Float(right)) => integer_cmp_float(left, right),
            (Self::Float(left), Self::Integer(right)) => {
                integer_cmp_float(right, left).map(Ordering::reverse)
            }
        }
    }
}

impl fmt::Display for RangeOperand {
    /// The exact value compared: an integral double prints as its integer,
    /// since f64's shortest form pads with zeros past 17 digits (2^63 would
    /// read 9223372036854776000).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Integer(value) => write!(f, "{value}"),
            Self::Float(value) if value.fract() == 0.0 && value.abs() < i128::MAX as f64 => {
                write!(f, "{}", value as i128)
            }
            Self::Float(value) => write!(f, "{value}"),
        }
    }
}

/// Orders an integer against a double's exact value: the double's integral
/// part is itself an integer, exact in i128 within i128's range, and when the
/// two integral parts are equal the double's fraction decides. `None` for NaN.
fn integer_cmp_float(integer: i128, float: f64) -> Option<Ordering> {
    if float.is_nan() {
        return None;
    }
    let whole = float.trunc();
    // `i128::MAX as f64` rounds up to 2^127, above every i128;
    // `i128::MIN as f64` is -2^127 exactly. Infinities land here too.
    if whole >= i128::MAX as f64 {
        return Some(Ordering::Less);
    }
    if whole < i128::MIN as f64 {
        return Some(Ordering::Greater);
    }
    Some(integer.cmp(&(whole as i128)).then(whole.total_cmp(&float)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One rule says whose fault an error is, and cases are data: only a
    /// `BadRequest` about a record's content is the record's. An `Internal`,
    /// `Conflict` or `NotFound` manifest fault, a resource limit, a storage
    /// fault and an arrow fault are the set's (or the engine's), whatever the
    /// stage that raised them, so a `skip` load refuses on them.
    // contract: write:8
    #[test]
    fn classify_calls_only_a_bad_request_a_record_fault() {
        let cases: Vec<(&str, OmniError, Fault)> = vec![
            (
                "bad request",
                OmniError::manifest("bad value"),
                Fault::Record,
            ),
            (
                "internal invariant",
                OmniError::manifest_internal("@key property is missing from its schema"),
                Fault::Set,
            ),
            (
                "conflict",
                OmniError::manifest_conflict("the head moved"),
                Fault::Set,
            ),
            (
                "not found",
                OmniError::manifest_not_found("no such branch"),
                Fault::Set,
            ),
            (
                "resource limit",
                OmniError::resource_limit("query_memory_bytes", 1, 2),
                Fault::Set,
            ),
        ];
        for (label, error, fault) in cases {
            assert_eq!(classify(&error), fault, "{label}: {error}");
        }
    }

    /// A rejected record is listed by line whichever stage found it, its reason
    /// carries no `line N:` prefix of its own, the list keeps the lowest lines
    /// when more than the listed bound are rejected, and the count stays exact.
    #[test]
    fn rejects_list_by_line_without_a_line_prefix_and_keep_the_first_lines() {
        let mut rejects = RejectCollector::new(OnError::Skip {
            max_rejected: usize::MAX,
        });
        let total = REJECTED_LISTED_MAX * 3;
        for line in (1..=total).rev() {
            rejects.reject(line, format!("line {line}: bad")).unwrap();
        }
        let diagnostics = rejects.into_diagnostics(LoadTimings::default());
        assert_eq!(diagnostics.rejected_total, total);
        assert_eq!(diagnostics.rejected.len(), REJECTED_LISTED_MAX);
        assert_eq!(diagnostics.rejected[0].line, 1);
        assert_eq!(diagnostics.rejected[0].reason, "bad");
        assert_eq!(
            diagnostics.rejected.last().unwrap().line,
            REJECTED_LISTED_MAX
        );
    }
    use crate::Session;
    use crate::db::Omnigraph;
    use arrow_array::Array;
    use futures::TryStreamExt;
    use omnigraph_compiler::settings::SessionSettings;
    use std::collections::HashMap;
    use std::sync::Arc;

    const TEST_SCHEMA: &str = r#"
node Person {
    name: String @key
    age: I32?
}
node Company {
    name: String @key
}
edge Knows: Person -> Person {
    since: Date?
}
edge WorksAt: Person -> Company
"#;

    const TEST_DATA: &str = r#"{"type": "Person", "data": {"name": "Alice", "age": 30}}
{"type": "Person", "data": {"name": "Bob", "age": 25}}
{"type": "Company", "data": {"name": "Acme"}}
{"edge": "Knows", "from": "Alice", "to": "Bob"}
{"edge": "WorksAt", "from": "Alice", "to": "Acme"}
"#;

    /// A wrong-typed JSON date is refused in both conversion modes, scalar and
    /// list item, nullable or not, naming the property; integer counts, date
    /// strings, and `null` still load with their values intact.
    // FIXME(#628): Rust rather than `.gqt` because a `.gqt` seed failure is a
    // harness error, not an expectable outcome. Once GQ has a `load`
    // statement, this and `load_refuses_float_epoch_in_nullable_date_issue_628`
    // become one `issue_628_*.gqt` case with an `--- expect error:` step.
    #[test]
    fn wrong_typed_date_values_are_refused_in_both_modes_issue_628() {
        let modes = [JsonConversionMode::LoaderCompat, JsonConversionMode::Strict];
        for (data_type, wrong, expected) in [
            (
                DataType::Date32,
                serde_json::json!({"day": 19723.0}),
                "invalid Date value 19723.0 for property 'day'",
            ),
            (
                DataType::Date32,
                serde_json::json!({"day": true}),
                "invalid Date value true for property 'day'",
            ),
            (
                DataType::Date32,
                serde_json::json!({"day": {}}),
                "invalid Date value {} for property 'day'",
            ),
            (
                DataType::Date64,
                serde_json::json!({"day": 1704067200000.0}),
                "invalid DateTime value 1704067200000.0 for property 'day'",
            ),
            (
                DataType::Date64,
                serde_json::json!({"day": true}),
                "invalid DateTime value true for property 'day'",
            ),
            (
                DataType::Date64,
                serde_json::json!({"day": {}}),
                "invalid DateTime value {} for property 'day'",
            ),
        ] {
            let rows = vec![wrong.clone()];
            for mode in modes {
                for nullable in [true, false] {
                    let err = build_column_from_json(
                        "day",
                        &data_type,
                        nullable,
                        &rows,
                        mode,
                        WriteBudget::default(),
                    )
                    .expect_err("a wrong-typed date is refused, never stored as NULL");
                    assert!(
                        err.to_string().contains(expected),
                        "{mode:?} {data_type:?} nullable={nullable} {wrong}: {err}"
                    );
                }
            }
            let list_type = DataType::List(Arc::new(arrow_schema::Field::new(
                "item",
                data_type.clone(),
                true,
            )));
            let list_rows = vec![serde_json::json!({"days": [19723, wrong["day"].clone()]})];
            let list_expected = expected.replace("'day'", "'days'");
            for mode in modes {
                let err = build_column_from_json(
                    "days",
                    &list_type,
                    true,
                    &list_rows,
                    mode,
                    WriteBudget::default(),
                )
                .expect_err("a wrong-typed date list item is refused, never stored as NULL");
                assert!(
                    err.to_string().contains(&list_expected),
                    "{mode:?} {data_type:?}: {err}"
                );
            }
        }
        for (data_type, good, stored) in [
            (
                DataType::Date32,
                serde_json::json!({"day": 19723}),
                Some(19_723_i64),
            ),
            (
                DataType::Date32,
                serde_json::json!({"day": "2024-01-01"}),
                Some(19_723),
            ),
            (DataType::Date32, serde_json::json!({"day": null}), None),
            (
                DataType::Date64,
                serde_json::json!({"day": 1704067200000_i64}),
                Some(1_704_067_200_000),
            ),
            (
                DataType::Date64,
                serde_json::json!({"day": "2024-01-01T00:00:00Z"}),
                Some(1_704_067_200_000),
            ),
            (DataType::Date64, serde_json::json!({"day": null}), None),
        ] {
            let column = build_column_from_json(
                "day",
                &data_type,
                true,
                std::slice::from_ref(&good),
                JsonConversionMode::LoaderCompat,
                WriteBudget::default(),
            )
            .expect("integer counts, date strings, and null still load");
            let value = match data_type {
                DataType::Date32 => column
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .map(|a| (!a.is_null(0)).then(|| i64::from(a.value(0)))),
                _ => column
                    .as_any()
                    .downcast_ref::<Date64Array>()
                    .map(|a| (!a.is_null(0)).then(|| a.value(0))),
            }
            .expect("a date column of the declared type");
            assert_eq!(value, stored, "{good}");
        }
    }

    #[test]
    fn signed_year_datetime_strings_read_back_as_the_writer_spells_them() {
        assert_eq!(
            parse_date64_literal("+10000-01-01T00:00:00").unwrap(),
            253_402_300_800_000
        );
        assert_eq!(
            parse_date64_literal("+10000-01-01T00:00:00.789").unwrap(),
            253_402_300_800_789
        );
        assert_eq!(
            parse_date64_literal("-0001-12-31T00:00:00").unwrap(),
            chrono::NaiveDate::from_ymd_opt(-1, 12, 31)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
                .and_utc()
                .timestamp_millis()
        );
        assert!(parse_date64_literal("+10000-13-01T00:00:00").is_err());
    }

    /// The load surface refuses a `Date` string with a time of day; a Rust test
    /// because a `.gqt` seed refusal is a harness failure, not an expectation.
    /// The param and literal surfaces: `cases/issue_671_date_string_with_time_of_day_refused.gqt`.
    #[tokio::test]
    async fn load_refuses_date_string_with_a_time_of_day() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );
        let version_before = db.version().await;

        let rows = r#"{"type": "Person", "data": {"name": "Alice"}}
{"type": "Person", "data": {"name": "Bob"}}
{"edge": "Knows", "from": "Alice", "to": "Bob", "data": {"since": "2024-01-01T02:00:00+05:00"}}
"#;
        let err = db
            .load_jsonl(rows, LoadMode::Overwrite)
            .await
            .expect_err("a datetime string in a Date? property fails the load");
        assert!(
            err.to_string().contains(
                "invalid Date literal '2024-01-01T02:00:00+05:00': a Date is a calendar day (YYYY-MM-DD); a string with a time of day belongs in a DateTime"
            ),
            "{err}"
        );
        assert_eq!(
            db.version().await,
            version_before,
            "a refused load leaves no commit behind"
        );
    }

    /// The load surface refuses a `DateTime` string with a non-zero digit past the
    /// millisecond, scalar and list item; Rust because a `.gqt` seed refusal is a harness
    /// failure. Params and literals: `cases/issue_857_datetime_sub_millisecond_digits_refused.gqt`.
    #[tokio::test]
    async fn load_refuses_datetime_string_with_sub_millisecond_digits() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let schema = "node Event { name: String @key at: DateTime? ats: [DateTime]? }";
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, schema).await.unwrap()),
            SessionSettings::default(),
        );
        let version_before = db.version().await;

        for rows in [
            r#"{"type": "Event", "data": {"name": "a", "at": "2024-01-01T00:00:00.123456Z"}}"#,
            r#"{"type": "Event", "data": {"name": "a", "ats": ["2024-01-01T00:00:00.123Z", "2024-01-01T00:00:00.123456Z"]}}"#,
        ] {
            let err = db
                .load_jsonl(rows, LoadMode::Overwrite)
                .await
                .expect_err("a sub-millisecond digit fails the load, scalar and list item");
            assert!(
                err.to_string().contains(
                    "invalid DateTime literal '2024-01-01T00:00:00.123456Z': a DateTime has millisecond precision; fractional-second digits past the third must be zero"
                ),
                "{rows}: {err}"
            );
        }
        assert_eq!(
            db.version().await,
            version_before,
            "a refused load leaves no commit behind"
        );

        db.load_jsonl(
            r#"{"type": "Event", "data": {"name": "a", "at": "2024-01-01T00:00:00.123000000Z", "ats": ["2024-01-01T00:00:00.1230Z"]}}"#,
            LoadMode::Overwrite,
        )
        .await
        .expect("zero padding past the millisecond loads");
    }

    /// Pins the premise the refusal rests on: arrow's `Utf8 -> Date32` cast
    /// routes an unsigned string over 10 bytes through its instant parser.
    #[test]
    fn date_string_with_a_time_of_day_takes_arrows_instant_route() {
        let raw: Arc<dyn Array> =
            Arc::new(StringArray::from(vec![Some("2024-01-01T02:00:00+05:00")]));
        let casted = arrow_cast::cast::cast(raw.as_ref(), &DataType::Date32).unwrap();
        let days = casted.as_any().downcast_ref::<Date32Array>().unwrap();
        assert_eq!(days.value(0), 19_722, "arrow keeps the UTC day, 2023-12-31");

        assert!(parse_date32_literal("2024-01-01T02:00:00+05:00").is_err());
        assert!(parse_date32_literal("+2024-01-01T02:00:00+05:00").is_err());
        assert_eq!(parse_date32_literal("+2024-01-01").unwrap(), 19_723);
    }

    #[test]
    fn date_counts_outside_the_render_range_are_refused() {
        assert_eq!(
            parse_date32_json_value("day", &serde_json::json!(19_723)).unwrap(),
            Some(19_723)
        );
        assert_eq!(
            parse_date64_json_value("day", &serde_json::json!(1_704_067_200_000_i64)).unwrap(),
            Some(1_704_067_200_000)
        );
        for days in [i32::MAX, i32::MIN] {
            let err = parse_date32_json_value("day", &serde_json::json!(days)).unwrap_err();
            assert!(
                err.to_string().contains(&format!(
                    "Date value {days} is outside the range the JSON writer can format"
                )),
                "{err}"
            );
        }
        for ms in [i64::MAX, i64::MIN] {
            let err = parse_date64_json_value("day", &serde_json::json!(ms)).unwrap_err();
            assert!(
                err.to_string().contains(&format!(
                    "DateTime value {ms} is outside the range the JSON writer can format"
                )),
                "{err}"
            );
        }
    }

    #[test]
    fn strict_json_conversion_rejects_nullable_wrong_types_and_list_items() {
        let wrong_scalar = vec![serde_json::json!({"score": "not-an-int"})];
        let compatible = build_column_from_json(
            "score",
            &DataType::Int32,
            true,
            &wrong_scalar,
            JsonConversionMode::LoaderCompat,
            WriteBudget::default(),
        )
        .unwrap();
        assert!(
            compatible.is_null(0),
            "bulk-load compatibility keeps its historical nullable coercion"
        );
        let strict = build_column_from_json(
            "score",
            &DataType::Int32,
            true,
            &wrong_scalar,
            JsonConversionMode::Strict,
            WriteBudget::default(),
        )
        .expect_err("strict normalization must not turn a wrong type into null");
        assert!(strict.to_string().contains("expects Int32"), "{strict:?}");

        let list_type = DataType::List(Arc::new(arrow_schema::Field::new(
            "item",
            DataType::Utf8,
            true,
        )));
        let wrong_list = vec![serde_json::json!({"tags": ["valid", 7]})];
        build_column_from_json(
            "tags",
            &list_type,
            false,
            &wrong_list,
            JsonConversionMode::LoaderCompat,
            WriteBudget::default(),
        )
        .expect("bulk-load compatibility retains nullable list-item coercion");
        let strict = build_column_from_json(
            "tags",
            &list_type,
            false,
            &wrong_list,
            JsonConversionMode::Strict,
            WriteBudget::default(),
        )
        .expect_err("strict normalization must reject a wrong list item");
        assert!(
            strict.to_string().contains("null or invalid item"),
            "{strict:?}"
        );

        let missing_nullable = vec![serde_json::json!({})];
        let strict = build_column_from_json(
            "score",
            &DataType::Int32,
            true,
            &missing_nullable,
            JsonConversionMode::Strict,
            WriteBudget::default(),
        )
        .expect("a missing nullable strict-row property remains null");
        assert!(strict.is_null(0));

        let pathological_vector = DataType::FixedSizeList(
            Arc::new(arrow_schema::Field::new("item", DataType::Float32, true)),
            i32::MAX,
        );
        let strict = build_column_from_json(
            "embedding",
            &pathological_vector,
            true,
            &missing_nullable,
            JsonConversionMode::Strict,
            WriteBudget::default(),
        )
        .expect_err("strict normalization must bound vector allocation before building");
        assert!(
            matches!(
                strict,
                OmniError::ResourceLimitExceeded {
                    ref resource,
                    limit: KEYED_WRITE_MAX_BYTES,
                    actual: 8_589_934_588,
                } if resource == "strict_input_arrow_bytes"
            ),
            "{strict:?}"
        );

        let list_schema = arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("__id", DataType::Utf8, false),
            arrow_schema::Field::new(
                "tags",
                DataType::List(Arc::new(arrow_schema::Field::new(
                    "item",
                    DataType::Utf8,
                    false,
                ))),
                false,
            ),
        ]);
        let list_row = serde_json::json!({"__id": "row", "tags": ["one", "two"]});
        let error = preflight_strict_row_arrow_bytes_with_limit(
            &list_schema,
            list_row.as_object().unwrap(),
            32,
        )
        .expect_err("aggregate list buffers must be bounded before builders allocate");
        assert!(matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: 32,
                actual: 57,
            } if resource == "strict_input_arrow_bytes"
        ));
    }

    #[test]
    fn strict_graph_batch_framing_and_structure_are_bounded_before_dom() {
        let mut reader = BufReader::new(Cursor::new(b"abcd\n{}\r\n"));
        assert_eq!(
            read_bounded_graph_batch_line(&mut reader, 3).unwrap(),
            Some(BoundedGraphBatchLine::InputTooLarge {
                limit: 3,
                actual: 4,
            })
        );
        assert_eq!(
            read_bounded_graph_batch_line(&mut reader, 3).unwrap(),
            Some(BoundedGraphBatchLine::Line(b"{}".to_vec())),
            "the oversized tail must be consumed without corrupting the next CRLF line"
        );

        let amplified = format!(
            "[{}0]",
            "0,".repeat(GRAPH_BATCH_JSON_MAX_STRUCTURAL_SLOTS as usize)
        );
        let error = validate_graph_batch_json_structure(amplified.as_bytes())
            .expect_err("many tiny JSON values must fail before DOM allocation");
        assert!(matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: GRAPH_BATCH_JSON_MAX_STRUCTURAL_SLOTS,
                actual,
            } if resource == "graph_batch_json_structural_slots"
                && actual == GRAPH_BATCH_JSON_MAX_STRUCTURAL_SLOTS + 1
        ));
    }

    #[test]
    fn operation_byte_allowances_span_graph_types_and_include_their_ceiling() {
        let row = serde_json::json!({"payload": "x".repeat(17 * 1024 * 1024)});
        let mut budget = KeyedInputBudget::default();
        account_keyed_json_row("node:Person", &row, 0, &HashMap::new(), &mut budget).unwrap();
        let error = account_keyed_json_row("node:Company", &row, 0, &HashMap::new(), &mut budget)
            .expect_err("keyed parse bytes must be aggregated across types");
        assert!(matches!(error,
            OmniError::ResourceLimitExceeded { ref resource, limit: KEYED_WRITE_MAX_BYTES, actual }
                if resource == "keyed parsed entity bytes per operation"
                    && actual > KEYED_WRITE_MAX_BYTES
        ));

        assert_eq!(
            crate::storage_layer::retained_keyed_bytes(
                KEYED_WRITE_MAX_BYTES - 1,
                1,
                WriteBudget::default()
            )
            .unwrap(),
            KEYED_WRITE_MAX_BYTES
        );
        assert!(
            crate::storage_layer::retained_keyed_bytes(
                KEYED_WRITE_MAX_BYTES,
                1,
                WriteBudget::default()
            )
            .is_err()
        );
        let id =
            &row["payload"].as_str().unwrap()[..16 * 1024 * 1024 - std::mem::size_of::<String>()];
        let mut removed = DeletedIdBudget::default();
        removed.retain(id).unwrap();
        removed
            .retain(id)
            .expect("the exact retained-ID byte ceiling is inclusive");
        assert!(
            removed.retain("").is_err(),
            "even an empty ID owns one String slot"
        );
    }

    #[tokio::test]
    async fn strict_graph_batch_loads_graph_rows_with_crlf_and_blank_lines() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );
        let input = concat!(
            "\r\n",
            "{\"type\":\"Person\",\"data\":{\"name\":\"Alice\",\"age\":30}}\r\n",
            "{\"type\":\"Person\",\"data\":{\"name\":\"Bob\"}}\r\n",
            "\r\n",
            "{\"edge\":\"Knows\",\"from\":\"Alice\",\"to\":\"Bob\"}\r\n",
        );

        let result = db
            .load_graph_batch("main", input, LoadMode::Insert)
            .await
            .unwrap();
        assert_eq!(result.nodes_loaded["Person"], 2);
        assert_eq!(result.edges_loaded["Knows"], 1);

        let snapshot = db.snapshot().await;
        assert_eq!(
            snapshot
                .open_dataset("node:Person")
                .await
                .unwrap()
                .count_rows(None)
                .await
                .unwrap(),
            2
        );
        assert_eq!(
            snapshot
                .open_dataset("edge:Knows")
                .await
                .unwrap()
                .count_rows(None)
                .await
                .unwrap(),
            1
        );

        let nullable_dir = tempfile::tempdir().unwrap();
        let nullable_uri = nullable_dir.path().to_str().unwrap();
        let nullable_schema = r#"
node Doc {
    slug: String @key
    body: String?
    embedding: Vector(2)? @embed(body)
}
"#;
        let nullable_db = Session::from_defaults(
            Arc::new(
                Omnigraph::init(nullable_uri, nullable_schema)
                    .await
                    .unwrap(),
            ),
            SessionSettings::default(),
        );
        nullable_db
            .load_graph_batch(
                "main",
                r#"{"type":"Doc","data":{"slug":"doc-1","body":"hello"}}"#,
                LoadMode::Insert,
            )
            .await
            .expect("a nullable @embed target may remain null");
        let nullable_snapshot = nullable_db.snapshot().await;
        let nullable_rows = nullable_snapshot
            .open_dataset("node:Doc")
            .await
            .unwrap()
            .scan()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect::<Vec<RecordBatch>>()
            .await
            .unwrap();
        assert_eq!(nullable_rows.len(), 1);
        assert!(
            nullable_rows[0]
                .column_by_name("embedding")
                .unwrap()
                .is_null(0),
            "strict graph loading must preserve ordinary nullable-vector semantics"
        );
    }

    #[tokio::test]
    async fn strict_graph_batch_rejects_ambiguous_or_noncanonical_json_before_effects() {
        let cases = [
            (
                "recursive duplicate",
                r#"{"type":"Person","id":"Alice","data":{"name":"Alice","extra":{"x":1,"x":2}}}"#,
                "duplicate JSON member 'x'",
            ),
            (
                "two objects on one line",
                r#"{"type":"Person","id":"Alice","data":{"name":"Alice"}} {"type":"Person","id":"Bob","data":{"name":"Bob"}}"#,
                "invalid strict JSON",
            ),
            (
                "node and edge",
                r#"{"type":"Person","edge":"Knows","id":"Alice","data":{"name":"Alice"}}"#,
                "exactly one of 'type' or 'edge'",
            ),
            (
                "unknown top-level field",
                r#"{"type":"Person","id":"Alice","data":{"name":"Alice"},"branch":"main"}"#,
                "unknown top-level graph batch field 'branch'",
            ),
            (
                "reserved top-level field",
                r#"{"type":"Person","id":"Alice","data":{"name":"Alice"},"_rowid":7}"#,
                "reserved physical state",
            ),
            (
                "legacy identity placement",
                r#"{"type":"Person","data":{"id":"Alice","name":"Alice"}}"#,
                "move data.id to the top-level 'id'",
            ),
            (
                "unknown data field",
                r#"{"type":"Person","id":"Alice","data":{"name":"Alice","nickname":"Al"}}"#,
                "unknown input field 'nickname'",
            ),
            (
                "reserved data field",
                r#"{"type":"Person","id":"Alice","data":{"name":"Alice","_rowid":7}}"#,
                "reserved physical state",
            ),
            (
                "non-string supplied id",
                r#"{"type":"Person","id":7,"data":{"name":"Alice"}}"#,
                "top-level field 'id' must be a string",
            ),
            (
                "noncanonical id",
                r#"{"type":"Person","id":"person-1","data":{"name":"Alice"}}"#,
                "does not match its canonical @key id 'Alice'",
            ),
            (
                "nullable wrong type",
                r#"{"type":"Person","id":"Alice","data":{"name":"Alice","age":"old"}}"#,
                "expects Int32",
            ),
            (
                "edge structural field in data",
                r#"{"edge":"Knows","id":"knows-1","from":"Alice","to":"Bob","data":{"__src":"Mallory"}}"#,
                "reserved structural state",
            ),
            (
                "storage identity spelling in data",
                r#"{"type":"Person","data":{"__id":"Alice","name":"Alice"}}"#,
                "reserved physical state",
            ),
        ];

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );
        let before = db.snapshot().await;
        for (case, input, expected) in cases {
            let error = db
                .load_graph_batch("main", input, LoadMode::Insert)
                .await
                .expect_err(case);
            assert!(error.to_string().contains(expected), "{case}: {error}");
            let after = db.snapshot().await;
            assert_eq!(
                after.graph_manifest_version(),
                before.graph_manifest_version(),
                "{case} changed manifest"
            );
            assert_eq!(
                after
                    .open_dataset("node:Person")
                    .await
                    .unwrap()
                    .count_rows(None)
                    .await
                    .unwrap(),
                0,
                "{case} wrote node rows"
            );
        }
    }

    #[tokio::test]
    async fn load_refuses_invalid_identity_envelopes_before_effects() {
        let dir = tempfile::tempdir().unwrap();
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::init(
                    dir.path().to_str().unwrap(),
                    "node Person { name: String? } edge Knows: Person -> Person",
                )
                .await
                .unwrap(),
            ),
            SessionSettings::default(),
        );
        let before = db.version().await;
        let mut cases = [
            (
                r#"{"type":"Person","data":{"id":"alice"}}"#,
                "move data.id to the top-level 'id'",
            ),
            (
                r#"{"edge":"Knows","from":"alice","to":"bob","data":{"id":"knows-1"}}"#,
                "move data.id to the top-level 'id'",
            ),
            (
                r#"{"type":"Person","id":"alice","data":{"id":"other"}}"#,
                "move data.id to the top-level 'id'",
            ),
            (
                r#"{"type":"Person","id":null,"data":{}}"#,
                "top-level field 'id' must be a string",
            ),
            (
                r#"{"edge":"Knows","id":null,"from":"alice","to":"bob","data":{}}"#,
                "top-level field 'id' must be a string",
            ),
            (
                r#"{"type":"Person","id":"alice","data":{"__id":"alice"}}"#,
                "record 1: data field '__id'",
            ),
        ]
        .into_iter()
        .map(|(input, expected)| (input.to_string(), expected))
        .collect::<Vec<_>>();
        for data in ["null", "[]", "7", "\"text\""] {
            for envelope in [
                r#""type":"Person""#,
                r#""edge":"Knows","from":"alice","to":"bob""#,
            ] {
                let input = format!("{{{envelope},\"id\":\"entity-1\",\"data\":{data}}}");
                cases.push((input, "record 1: 'data' must be an object"));
            }
        }
        for (input, expected) in cases {
            let error = db
                .load_jsonl(&input, LoadMode::Overwrite)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            assert_eq!(db.version().await, before);
            let snapshot = db.snapshot().await;
            for table in ["node:Person", "edge:Knows"] {
                let dataset = snapshot.open_dataset(table).await.unwrap();
                assert_eq!(
                    dataset.count_rows(None).await.unwrap(),
                    0,
                    "{input}: {table}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_load_creates_data() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );

        let result = db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();

        assert_eq!(result.nodes_loaded["Person"], 2);
        assert_eq!(result.nodes_loaded["Company"], 1);
        assert_eq!(result.edges_loaded["Knows"], 1);
        assert_eq!(result.edges_loaded["WorksAt"], 1);
    }

    #[tokio::test]
    async fn test_load_data_readable_via_lance() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();

        // Read back via snapshot
        let snap = db.snapshot().await;
        let person_ds = snap.open_dataset("node:Person").await.unwrap();

        assert_eq!(person_ds.count_rows(None).await.unwrap(), 2);

        // Verify data
        let batches: Vec<RecordBatch> = person_ds
            .scan()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let batch = &batches[0];
        let ids = batch
            .column_by_name("__id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        // @key=name, so ids should be "Alice" and "Bob"
        let id_values: Vec<&str> = (0..ids.len()).map(|i| ids.value(i)).collect();
        assert!(id_values.contains(&"Alice"));
        assert!(id_values.contains(&"Bob"));
    }

    #[tokio::test]
    async fn test_load_edges_reference_node_keys() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();

        let snap = db.snapshot().await;
        let knows_ds = snap.open_dataset("edge:Knows").await.unwrap();

        let batches: Vec<RecordBatch> = knows_ds
            .scan()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let batch = &batches[0];
        let srcs = batch
            .column_by_name("__src")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let dsts = batch
            .column_by_name("__dst")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(srcs.value(0), "Alice");
        assert_eq!(dsts.value(0), "Bob");
    }

    #[tokio::test]
    async fn test_load_manifest_version_advances() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );
        let v1 = db.version().await;

        db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();

        assert!(db.version().await > v1);
    }

    #[tokio::test]
    async fn test_load_append_adds_rows() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );

        let batch1 = r#"{"type": "Person", "data": {"name": "Alice", "age": 30}}"#;
        let batch2 = r#"{"type": "Person", "data": {"name": "Bob", "age": 25}}"#;

        db.load_jsonl(batch1, LoadMode::Overwrite).await.unwrap();
        db.load_jsonl(batch2, LoadMode::Insert).await.unwrap();

        let snap = db.snapshot().await;
        let person_ds = snap.open_dataset("node:Person").await.unwrap();
        assert_eq!(person_ds.count_rows(None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_load_unknown_type_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );

        let bad = r#"{"type": "FakeType", "data": {"name": "x"}}"#;
        let result = db.load_jsonl(bad, LoadMode::Overwrite).await;
        assert!(result.is_err());
    }

    /// The compatibility load surface (`load_jsonl`, behind `omnigraph load`
    /// and `POST /graphs/{id}/load`) refuses a float epoch in a nullable
    /// `Date?` edge property and leaves the store version unchanged.
    // FIXME(#628): same conversion as
    // `wrong_typed_date_values_are_refused_in_both_modes_issue_628`.
    #[tokio::test]
    async fn load_refuses_float_epoch_in_nullable_date_issue_628() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );
        let version_before = db.version().await;

        let rows = r#"{"type": "Person", "data": {"name": "Alice"}}
{"type": "Person", "data": {"name": "Bob"}}
{"edge": "Knows", "from": "Alice", "to": "Bob", "data": {"since": 19723.0}}
"#;
        let err = db
            .load_jsonl(rows, LoadMode::Overwrite)
            .await
            .expect_err("a float epoch in a Date? property fails the load");
        assert!(
            err.to_string().contains(
                "invalid Date value 19723.0 for property 'since': expected an integer day count or a date string"
            ),
            "{err}"
        );
        assert_eq!(
            db.version().await,
            version_before,
            "a refused load leaves no commit behind"
        );
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_ingest_creates_branch_and_reports_tables() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );

        let result = db
            .ingest("feature", Some("main"), TEST_DATA, LoadMode::Overwrite)
            .await
            .unwrap();

        assert_eq!(result.branch, "feature");
        assert_eq!(result.base_branch, "main");
        assert!(result.branch_created);
        assert_eq!(result.mode, LoadMode::Overwrite);
        assert_eq!(
            result.declarations,
            vec![
                IngestDeclarationResult {
                    type_key: "edge:Knows".to_string(),
                    entities_loaded: 1
                },
                IngestDeclarationResult {
                    type_key: "edge:WorksAt".to_string(),
                    entities_loaded: 1
                },
                IngestDeclarationResult {
                    type_key: "node:Company".to_string(),
                    entities_loaded: 1
                },
                IngestDeclarationResult {
                    type_key: "node:Person".to_string(),
                    entities_loaded: 2
                },
            ]
        );
        assert!(
            db.branch_list()
                .await
                .unwrap()
                .contains(&"feature".to_string())
        );
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_ingest_existing_branch_ignores_from_and_merges_data() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
        db.branch_create_from(crate::db::ReadTarget::branch("main"), "feature")
            .await
            .unwrap();

        let result = db
            .ingest(
                "feature",
                Some("missing-base"),
                r#"{"type":"Person","data":{"name":"Bob","age":26}}
{"type":"Person","data":{"name":"Eve","age":31}}"#,
                LoadMode::Replace,
            )
            .await
            .unwrap();

        assert_eq!(result.branch, "feature");
        assert_eq!(result.base_branch, "missing-base");
        assert!(!result.branch_created);
        assert_eq!(result.mode, LoadMode::Replace);
        assert_eq!(
            result.declarations,
            vec![IngestDeclarationResult {
                type_key: "node:Person".to_string(),
                entities_loaded: 2
            }]
        );

        let snap = db
            .snapshot_of(crate::db::ReadTarget::branch("feature"))
            .await
            .unwrap();
        let person_ds = snap.open_dataset("node:Person").await.unwrap();
        assert_eq!(person_ds.count_rows(None).await.unwrap(), 3);

        let batches: Vec<RecordBatch> = person_ds
            .scan()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut ages_by_id = HashMap::new();
        for batch in &batches {
            let ids = batch
                .column_by_name("__id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let ages = batch
                .column_by_name("age")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            for idx in 0..ids.len() {
                ages_by_id.insert(ids.value(idx).to_string(), ages.value(idx));
            }
        }

        assert_eq!(ages_by_id.get("Bob"), Some(&26));
        assert_eq!(ages_by_id.get("Eve"), Some(&31));
        assert_eq!(ages_by_id.get("Alice"), Some(&30));
    }

    #[tokio::test]
    #[allow(deprecated)]
    async fn test_ingest_as_stamps_actor_on_branch_head_commit() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );

        db.ingest_as(
            "feature",
            Some("main"),
            TEST_DATA,
            LoadMode::Overwrite,
            Some("act-andrew"),
        )
        .await
        .unwrap();

        let head = db
            .list_commits(Some("feature"))
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        assert_eq!(head.actor_id.as_deref(), Some("act-andrew"));
    }

    #[tokio::test]
    async fn test_load_as_with_base_forks_missing_branch_and_stamps_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );

        let result = db
            .load_as("feature", Some("main"), TEST_DATA, LoadMode::Replace, None)
            .await
            .unwrap();

        assert_eq!(result.branch, "feature");
        assert_eq!(result.base_branch.as_deref(), Some("main"));
        assert!(result.branch_created);
        assert!(
            db.branch_list()
                .await
                .unwrap()
                .contains(&"feature".to_string())
        );

        // Re-loading onto the now-existing branch records the base but
        // performs no fork.
        let again = db
            .load_as(
                "feature",
                Some("main"),
                r#"{"type":"Person","data":{"name":"Bob","age":26}}"#,
                LoadMode::Replace,
                None,
            )
            .await
            .unwrap();
        assert!(!again.branch_created);
        assert_eq!(again.base_branch.as_deref(), Some("main"));
    }

    #[tokio::test]
    async fn test_load_as_without_base_errors_on_missing_branch() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );

        let result = db
            .load_as("nonexistent", None, TEST_DATA, LoadMode::Replace, None)
            .await;
        assert!(
            result.is_err(),
            "load without base must not create branches"
        );
        assert!(
            !db.branch_list()
                .await
                .unwrap()
                .contains(&"nonexistent".to_string()),
            "failed load must not leave a branch behind"
        );

        // Loads to main carry the default branch metadata.
        let main_load = db
            .load("main", TEST_DATA, LoadMode::Overwrite)
            .await
            .unwrap();
        assert_eq!(main_load.branch, "main");
        assert_eq!(main_load.base_branch, None);
        assert!(!main_load.branch_created);
    }

    #[test]
    fn test_range_constraint_rejects_nan() {
        use arrow_array::{Float64Array, RecordBatch, StringArray};
        use omnigraph_compiler::catalog::{LiteralValue, NodeType, RangeConstraint};
        use std::sync::Arc;

        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("score", arrow_schema::DataType::Float64, true),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["bad"])),
                Arc::new(Float64Array::from(vec![f64::NAN])),
            ],
        )
        .unwrap();

        let node_type = NodeType {
            name: "Test".to_string(),
            implements: vec![],
            properties: Default::default(),
            key: None,
            unique_constraints: vec![],
            indices: vec![],
            index_declarations: Default::default(),
            range_constraints: vec![RangeConstraint {
                property: "score".to_string(),
                min: Some(LiteralValue::Float(0.0)),
                max: Some(LiteralValue::Float(1.0)),
            }],
            check_constraints: vec![],
            embed_sources: Default::default(),
            full_text_analysis: Default::default(),
            full_text_fingerprints: Default::default(),
            vector_distances: Default::default(),
            blob_properties: Default::default(),
            arrow_schema: schema,
        };

        let failures = value_constraint_failures(&batch, &node_type);
        let (_, _, err) = failures.first().expect("expected NaN to be rejected");
        let err = err.to_string();
        assert!(err.contains("NaN"), "error should mention NaN: {}", err);
    }

    /// The schema grammar cannot spell an infinite, NaN or negative-zero
    /// bound, nor reach i128's edges, so the comparator's corners and the
    /// spelling of a large integral bound are pinned here; the `.gqt` case
    /// `range_constraint_compares_integers_exactly` owns the observable
    /// refusals.
    #[test]
    fn range_operands_compare_exactly() {
        use RangeOperand::{Float, Integer};
        use std::cmp::Ordering::{Equal, Greater, Less};

        let two_53 = 9_007_199_254_740_992_i128;
        let two_63 = 9_223_372_036_854_775_808_i128;
        for (value, bound, expected) in [
            (Integer(two_53 + 1), Integer(two_53), Some(Greater)),
            (Integer(two_53 + 1), Float(two_53 as f64), Some(Greater)),
            (Integer(two_63), Integer(two_63 - 1), Some(Greater)),
            (
                Integer(u64::MAX.into()),
                Float(18_446_744_073_709_551_616.0),
                Some(Less),
            ),
            (Integer(2), Float(2.5), Some(Less)),
            (Integer(3), Float(2.5), Some(Greater)),
            (Integer(-2), Float(-2.5), Some(Greater)),
            (Integer(-3), Float(-2.5), Some(Less)),
            (Integer(0), Float(-0.0), Some(Equal)),
            (Integer(0), Float(-0.5), Some(Greater)),
            (Integer(-1), Float(-0.5), Some(Less)),
            (Integer(i128::MAX), Float(f64::INFINITY), Some(Less)),
            (Integer(i128::MIN), Float(f64::NEG_INFINITY), Some(Greater)),
            (Integer(i128::MIN), Float(i128::MIN as f64), Some(Equal)),
            (Integer(i128::MAX), Float(i128::MAX as f64), Some(Less)),
            (Integer(0), Float(f64::NAN), None),
            (Float(two_53 as f64), Integer(two_53 + 1), Some(Less)),
            (Float(0.5), Float(0.5), Some(Equal)),
            (Float(f64::NAN), Float(0.0), None),
        ] {
            assert_eq!(value.compare(bound), expected, "{value} against {bound}");
        }
        for (operand, shown) in [
            (Float(9_223_372_036_854_775_808.0), "9223372036854775808"),
            (Float(-2.5), "-2.5"),
            (Float(f64::INFINITY), "inf"),
            (Integer(u64::MAX.into()), "18446744073709551615"),
        ] {
            assert_eq!(operand.to_string(), shown);
        }
    }

    #[test]
    fn composite_unique_key_builds_tuple_and_exempts_null() {
        let a: ArrayRef = Arc::new(StringArray::from(vec![Some("x|y"), Some("x"), None]));
        let b: ArrayRef = Arc::new(StringArray::from(vec![Some("z"), Some("y|z"), Some("q")]));
        let cols = [a, b];

        // Tuple key, so `("x|y", "z")` and `("x", "y|z")` stay distinct —
        // a separator-joined key (the old `|` join) would collapse both to
        // `x|y|z`.
        assert_eq!(
            composite_unique_key(&cols, 0).unwrap(),
            Some(vec!["x|y".to_string(), "z".to_string()])
        );
        assert_eq!(
            composite_unique_key(&cols, 1).unwrap(),
            Some(vec!["x".to_string(), "y|z".to_string()])
        );
        assert_ne!(
            composite_unique_key(&cols, 0).unwrap(),
            composite_unique_key(&cols, 1).unwrap()
        );

        // Any null column → the whole row is exempt (SQL null semantics).
        assert_eq!(composite_unique_key(&cols, 2).unwrap(), None);
    }

    #[test]
    fn unique_key_scalar_errors_loudly_on_unkeyable_type() {
        use arrow_array::LargeBinaryArray;
        // A binary/blob column can't be reduced to a uniqueness key. Before the
        // hardening this returned `None`, so a `@unique` on such a column was
        // silently un-enforced; now it errors instead of weakening the
        // constraint in silence.
        let blob: ArrayRef = Arc::new(LargeBinaryArray::from(vec![Some(&b"abc"[..])]));
        let err = canonical_scalar_key(&blob, 0).unwrap_err();
        assert!(
            err.to_string().contains("unsupported column type"),
            "un-keyable type must fail loudly (got: {err})"
        );
    }

    #[test]
    fn unique_key_scalar_handles_all_string_encodings() {
        use arrow_array::{LargeStringArray, StringViewArray};
        // A legal string column is keyable in every physical Arrow encoding
        // Lance might hand back (Utf8 / LargeUtf8 / Utf8View). None of these may
        // fall through to the loud `Err` path — that branch is reserved for
        // genuinely un-keyable column types, not a legal value in an
        // unenumerated encoding.
        let utf8: ArrayRef = Arc::new(StringArray::from(vec![Some("v")]));
        let large: ArrayRef = Arc::new(LargeStringArray::from(vec![Some("v")]));
        let view: ArrayRef = Arc::new(StringViewArray::from(vec![Some("v")]));
        for array in [&utf8, &large, &view] {
            assert_eq!(
                canonical_scalar_key(array, 0).unwrap(),
                Some("v".to_string()),
                "string array {:?} must render, not error",
                array.data_type()
            );
        }
    }

    #[test]
    fn canonical_scalar_key_handles_every_supported_non_string_key_type() {
        let cases: Vec<(ArrayRef, &str)> = vec![
            (Arc::new(BooleanArray::from(vec![true])), "true"),
            (Arc::new(Int32Array::from(vec![-32])), "-32"),
            (
                Arc::new(Int64Array::from(vec![i64::MIN])),
                "-9223372036854775808",
            ),
            (Arc::new(UInt32Array::from(vec![u32::MAX])), "4294967295"),
            (
                Arc::new(UInt64Array::from(vec![u64::MAX])),
                "18446744073709551615",
            ),
            (Arc::new(Float32Array::from(vec![1.25_f32])), "1.25"),
            (Arc::new(Float64Array::from(vec![-2.5_f64])), "-2.5"),
            (Arc::new(Float32Array::from(vec![-0.0_f32])), "0"),
            (Arc::new(Float64Array::from(vec![-0.0_f64])), "0"),
            (Arc::new(Date32Array::from(vec![19_723])), "19723"),
            (
                Arc::new(Date64Array::from(vec![1_704_067_200_000])),
                "1704067200000",
            ),
        ];

        for (array, expected) in cases {
            assert_eq!(
                canonical_scalar_key(&array, 0).unwrap().as_deref(),
                Some(expected),
                "scalar array {:?} must use its exact stored representation",
                array.data_type()
            );
        }

        for non_finite in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let array: ArrayRef = Arc::new(Float32Array::from(vec![non_finite]));
            assert!(canonical_scalar_key(&array, 0).is_err());
        }
        for non_finite in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let array: ArrayRef = Arc::new(Float64Array::from(vec![non_finite]));
            assert!(canonical_scalar_key(&array, 0).is_err());
        }
    }

    #[test]
    fn explicit_id_comparison_is_typed_for_legacy_spellings() {
        let equivalent: Vec<(ArrayRef, &str)> = vec![
            (Arc::new(BooleanArray::from(vec![true])), "true"),
            (
                Arc::new(Float32Array::from(vec![1.234_567_9_f32])),
                "1.23456789",
            ),
            (Arc::new(Date32Array::from(vec![19_723])), "2024-01-01"),
            (
                Arc::new(Date32Array::from(vec![19_722])),
                "2024-01-01T02:00:00+05:00",
            ),
            (
                Arc::new(Date64Array::from(vec![1_704_067_200_000])),
                "2024-01-01T00:00:00Z",
            ),
            (
                Arc::new(UInt64Array::from(vec![u64::MAX])),
                "18446744073709551615",
            ),
        ];

        for (array, explicit) in equivalent {
            assert!(
                explicit_id_matches_scalar_key(&array, 0, explicit).unwrap(),
                "legacy id {explicit:?} must equal typed {:?} value",
                array.data_type()
            );
        }
        let day: ArrayRef = Arc::new(Date32Array::from(vec![19_723]));
        assert!(!explicit_id_matches_scalar_key(&day, 0, "2024-01-02").unwrap());
    }

    #[test]
    fn composite_node_id_is_deterministic_and_unambiguous() {
        let scalar: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec!["a,b"]))];
        assert_eq!(
            canonical_key_id(&scalar, 0).unwrap().as_deref(),
            Some("a,b"),
            "one-column keys retain their historical scalar id"
        );

        let composite: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec!["a,b"])),
            Arc::new(UInt32Array::from(vec![7])),
            Arc::new(StringArray::from(vec!["quote\"and\\slash"])),
        ];
        assert_eq!(
            canonical_key_id(&composite, 0).unwrap().as_deref(),
            Some(r#"["a,b","7","quote\"and\\slash"]"#)
        );
    }

    #[test]
    fn typed_node_id_remap_disambiguates_types_and_rejects_ambiguity() {
        let mut remap = TypedNodeIdRemap::default();
        remap.record("Exact", "16777217", "16777217").unwrap();
        remap.record("Rounded", "16777217", "16777216").unwrap();
        assert_eq!(remap.endpoint("Exact", "16777217"), Some("16777217"));
        assert_eq!(remap.endpoint("Rounded", "16777217"), Some("16777216"));

        let err = remap.record("Rounded", "16777217", "16777218").unwrap_err();
        assert!(
            err.to_string().contains("ambiguous edge endpoint remap"),
            "same typed old id must not choose a canonical endpoint silently: {err}"
        );
    }

    #[test]
    fn external_blob_uri_builder_checks_raw_limit_before_lance_copy() {
        let prefix = "s3://bucket/";
        let exact = format!(
            "{prefix}{}",
            "x".repeat(crate::blob::EXTERNAL_BLOB_URI_MAX_BYTES as usize - prefix.len())
        );
        let mut builder = BlobArrayBuilder::new(1);
        append_blob_value(&mut builder, &exact, WriteBudget::default()).unwrap();

        let oversized = format!("{exact}x");
        let mut builder = BlobArrayBuilder::new(1);
        assert!(matches!(
            append_blob_value(&mut builder, &oversized, WriteBudget::default(),),
            Err(OmniError::ResourceLimitExceeded {
                resource,
                limit: crate::blob::EXTERNAL_BLOB_URI_MAX_BYTES,
                actual,
            }) if resource == "external Blob URI bytes"
                && actual == crate::blob::EXTERNAL_BLOB_URI_MAX_BYTES + 1
        ));

        let mut builder = BlobArrayBuilder::new(1);
        assert!(matches!(
            append_blob_value(&mut builder, "", WriteBudget::default(),),
            Err(OmniError::ExternalBlobPolicy { uri, reason })
                if uri == "<redacted>"
                    && reason == "external Blob URI must be non-empty"
        ));
    }

    #[test]
    fn write_max_bytes_refuses_excess_base64_padding_before_decode_allocation() {
        let settings = omnigraph_compiler::settings::SessionSettings::default()
            .with("write_max_bytes", "8")
            .unwrap();
        let mut builder = BlobArrayBuilder::new(1);
        let value = format!("base64:{}", "=".repeat(40));
        assert!(matches!(
            append_blob_value(&mut builder, &value, WriteBudget::from_settings(&settings)),
            Err(OmniError::ResourceLimitExceeded { limit: 8, actual, .. }) if actual > 8
        ));
    }

    #[test]
    fn checked_json_f32_accepts_boundary_and_rejects_overflow_and_nonfinite() {
        assert_eq!(checked_json_f32(f32::MAX as f64, "test").unwrap(), f32::MAX);
        assert_eq!(
            checked_json_f32(f32::MAX as f64 * (1.0 + f64::EPSILON), "test").unwrap(),
            f32::MAX
        );
        assert!(checked_json_f32(f32::MAX as f64 * (1.0 + f32::EPSILON as f64), "test").is_err());
        assert!(checked_json_f32(f64::MAX, "test").is_err());
        assert!(checked_json_f32(f64::INFINITY, "test").is_err());
        assert!(checked_json_f32(f64::NAN, "test").is_err());
    }
}
