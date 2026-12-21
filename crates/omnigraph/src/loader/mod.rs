use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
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
use omnigraph_compiler::SystemColumns;
use omnigraph_compiler::catalog::{Catalog, NodeType};
use omnigraph_compiler::types::PropType;
use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value as JsonValue;

use omnigraph_compiler::ir::{DeltaClass, LoadCheck, WriteKind, lower_load};
use omnigraph_compiler::query::file::{LoadStmt, LoadTarget};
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
use crate::exec::staging::{MutationStaging, PendingMode, StagedMutation};
use crate::seams::{catalog, decide_seam, fail};
use crate::session::Session;
use crate::storage_layer::{DeletedIdBudget, KEYED_WRITE_MAX_BYTES, WriteBudget};
use crate::table_store::CapturedSource;
use crate::validate::load::{JudgedSide, LoadAdmission, RepeatRule, Report, WriteJudge};
use crate::validate::plan::{WriteTable, judgment_rank, node_type_spec};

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
    /// overwrite, whose operators recorded their rows; `None` for an append,
    /// replace or upsert, which use the keyed adapters, and for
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
    /// load the engine did not run (insert, replace and upsert).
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

/// The same write intent for JSON loads and GQ CSV statements.
pub use omnigraph_compiler::query::file::{LoadStmtMode as LoadMode, removed_mode_message};

pub mod csv;
mod input;
pub(crate) mod read_reuse;
pub use csv::{CSV_SOURCE_BYTES_RESOURCE, CSV_SOURCE_READ_DEADLINE, CsvLoadRequest};

/// How the load input is read: streamed JSON, strict NDJSON envelopes, or
/// one CSV object fetched under the external Blob policy. Every shape ends
/// in the same per-type Arrow batches and the same load transaction.
#[derive(Clone, Copy)]
enum LoadInputShape<'a> {
    JsonStream,
    Ndjson,
    /// One `load csv` statement, the session's `load_source_max_bytes`, and
    /// the shared graph handle a load plan's write operator owns across its
    /// run; the statement enters only through a `Session`, which holds one.
    Csv(&'a CsvLoadRequest, u64, &'a Arc<Omnigraph>),
}

/// What one attempt of a load statement interprets: the input shape, with a
/// CSV source as the probe every attempt of the statement shares.
#[derive(Clone, Copy)]
enum LoadAttemptInput<'a> {
    JsonStream,
    Ndjson,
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
    /// Only an explicit `base` can fork a missing target. An existing
    /// target keeps its own history regardless of the requested base.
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
        self.load_with_options_as(branch, base, data, mode, actor_id, LoadOptions::default())
            .await?
            .published()
    }

    /// Load a strict graph-shaped NDJSON batch onto `branch`.
    ///
    /// Each nonblank line must be exactly one node or edge envelope. All
    /// modes reject duplicate JSON members, unknown or physical fields,
    /// noncanonical supplied ids and ill-typed values. [`Self::load_as`]
    /// accepts multiline JSON with the same record validation.
    /// Omitted ids derive from `@key` or are generated on unkeyed types.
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
        self.load_graph_batch_with_options_as(
            branch,
            base,
            data,
            mode,
            actor_id,
            LoadOptions::default(),
        )
        .await?
        .published()
    }

    /// Check or load a stream of JSON values. Only NDJSON has a record
    /// boundary at which parsing can resume after an error.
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
            LoadInputShape::JsonStream,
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
            LoadInputShape::Ndjson,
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
        // Engine-layer policy gate. Scope is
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
        let mut read_branch = requested.as_deref();
        if let (Some(target), Some(base_name)) = (requested.as_deref(), base_branch.as_deref())
            && self.load_destination_missing(target).await?
        {
            if options.check {
                // A check reads the base in place of creating the fork.
                // Authorize the same transfer before validating against it.
                self.enforce_branch_create_from(base_name, target, actor_id)?;
                read_branch = Some(base_name);
            } else {
                self.branch_create_from_as(
                    crate::db::ReadTarget::branch(base_name),
                    target,
                    actor_id,
                )
                .await?;
                branch_created = true;
                // The implicit fork is durable before the load stages its rows.
                fail(&LOAD_POST_BRANCH_CREATE_PRE_STAGE)
                    .map_err(OmniError::after_earlier_publication)?;
            }
        }
        // Direct-to-target writes: no Run state machine, no `__run__` staging
        // branch. Cross-table OCC is enforced by the publisher's
        // `expected_table_versions` CAS inside the load attempt.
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
        LoadInputShape::JsonStream => LoadAttemptInput::JsonStream,
        LoadInputShape::Ndjson => LoadAttemptInput::Ndjson,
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
    // Overwrite replaces the rows it finds. Upsert selects the prior row
    // to fill omitted properties. Both depend on the captured identity.
    attempt.admit(&txn, matches!(mode, LoadMode::Overwrite | LoadMode::Upsert))?;
    let mut preparation = input::Preparation {
        db,
        txn: &txn,
        mode,
        write_budget,
        retained: Default::default(),
    };
    let catalog = Arc::clone(&txn.catalog);
    let snapshot = txn.base.clone();
    let mut planning = snapshot.clone();
    planning.set_read_caches(crate::db::manifest::SnapshotReadCaches {
        session: db.read_caches().session.clone(),
        handles: db.read_caches().handles.clone(),
        table_wrapper: None,
    });

    let mut graph_rows = GraphRows::default();
    let mut rejected_nodes = input::RejectedNodes::default();
    let mut keyed_input_budget = KeyedInputBudget {
        write_budget,
        ..KeyedInputBudget::default()
    };
    // Strict syntax is independent of the keyed-write transaction ceiling.
    // Insert, replace and upsert route through the bounded keyed adapter; Overwrite stages a
    // Lance replacement transaction and must retain the bulk-replacement
    // contract. Strict normalization still preflights its Arrow allocation.
    let bounded_keyed_input = mode != LoadMode::Overwrite;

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
            mode.delta(),
            Vec::new(),
        )?;
        load_plan = Some(explain);
        csv_judged = Some(judged);
        let capture = source.capture(request).await?;
        let decoding = memory.charge("load CSV decoding")?;
        let mut prepared = csv::prepare_csv_batches(&catalog, request, capture, &mut |bytes| {
            decoding.grow(bytes)
        })?;
        for batch in &mut prepared.batches {
            if mode == LoadMode::Upsert {
                *batch = preparation
                    .resolve_omissions(
                        &prepared.table_key,
                        batch.clone(),
                        |_, name| prepared.supplied.contains(name),
                        |_, reason| Err(OmniError::manifest(reason)),
                    )
                    .await?;
            }
            preparation.retain(batch)?;
            csv_buffers.hold(batch)?;
        }
        csv_batch = Some(prepared);
    } else if matches!(input, LoadAttemptInput::Ndjson) {
        graph_rows = parse_ndjson(
            reader,
            &catalog,
            bounded_keyed_input,
            &mut keyed_input_budget,
            &mut rejects,
            &mut rejected_nodes,
        )?;
    } else {
        for (index, parsed) in serde_json::Deserializer::from_reader(reader)
            .into_iter::<UniqueJsonValue>()
            .enumerate()
        {
            let record = index + 1;
            let UniqueJsonValue(mut value) = parsed.map_err(|e| {
                OmniError::manifest(format!("invalid JSON at record {record}: {e}"))
            })?;
            push_record(
                &mut graph_rows,
                &catalog,
                &mut value,
                Position::Record(record),
                bounded_keyed_input,
                &mut keyed_input_budget,
            )?;
        }
    }

    let parse_elapsed = started.elapsed();
    let mut result = LoadResult::default();
    // The branch-wide WriteTxn captured above is threaded through every table
    // open and the manifest publish, so the parsed batches, validation catalog,
    // base snapshot, native branch identity, exact graph head, and schema
    // identity form one immutable authority unit.
    let mut staging = MutationStaging::new(write_budget);
    let pending_mode = match mode {
        LoadMode::Replace | LoadMode::Upsert => PendingMode::Upsert,
        // Insert mode is a strict exact-id insert. Every physical graph table
        // has `id` as its Lance PK in format v6, including edges and node types
        // without a user-declared @key; no keyed table has an Append side door.
        LoadMode::Insert => PendingMode::StrictInsert,
        LoadMode::Overwrite => PendingMode::Overwrite,
    };
    let validate_started = std::time::Instant::now();
    let retained = load_plan
        .as_ref()
        .map(|_| memory.charge("load retained input"))
        .transpose()?;
    let mut staged_bytes = 0_u64;

    // Nodes precede edges so a skipped node can reject its dependent edges.
    // Keep table order deterministic within each group for errors and budgets.
    // A streamed overwrite replaces a complete table and can exceed the
    // keyed row budget. NDJSON also bounds the Arrow expansion of each table.
    let arrow_limit = (bounded_keyed_input || matches!(input, LoadAttemptInput::Ndjson))
        .then_some(write_budget.bytes());
    let mut prepared = Vec::new();
    for (target, rows) in graph_rows.into_tables() {
        let table_key = target.table_key();
        let Some(batch) = preparation
            .json_batch(
                &table_key,
                rows.values,
                &rows.lines,
                arrow_limit,
                &mut rejects,
                &mut rejected_nodes,
            )
            .await?
        else {
            continue;
        };
        preparation.retain(&batch)?;
        let count = batch.num_rows();
        match target {
            LoadTarget::Node(name) => result.nodes_loaded.insert(name, count),
            LoadTarget::Edge(name) => result.edges_loaded.insert(name, count),
        };
        prepared.push((table_key, vec![batch]));
    }
    if let Some(csv) = csv_batch {
        let counts = if csv.is_edge {
            &mut result.edges_loaded
        } else {
            &mut result.nodes_loaded
        };
        counts.insert(csv.type_name, csv.rows);
        prepared.push((csv.table_key, csv.batches));
    }

    for (table_key, batches) in prepared {
        if mode == LoadMode::Overwrite {
            staging.open_table(db, &txn, &table_key).await?;
        } else {
            staging.register_table(db, &txn, &table_key)?;
        }
        for batch in batches {
            if let Some(retained) = &retained {
                retained.hold(&batch)?;
                staged_bytes = staged_bytes
                    .saturating_add(crate::table_store::write_batch_bytes(&batch)?.rows);
            }
            staging.append_batch(&table_key, batch.schema(), pending_mode, batch)?;
        }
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
        .stage_all_with_concurrency(db, stage_write_concurrency)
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

/// The fault of one record typed alone, if it carries one: the error of its
/// typing or of a constraint on its own values, as long as [`classify`] calls
/// it the record's. `Err` is an error that is not.
fn record_fault(
    catalog: &Catalog,
    table_key: &str,
    row: &JsonValue,
    schema: &SchemaRef,
    write_budget: WriteBudget,
) -> Result<Option<String>> {
    match normalize_json_rows(
        catalog,
        table_key,
        std::slice::from_ref(row),
        schema,
        write_budget,
        Some(write_budget.bytes()),
    ) {
        Ok(batch) => {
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

/// Recover the typed key of a rejected record even when a non-key field failed.
fn rejected_key_id(
    node_type: &NodeType,
    row: &JsonValue,
    write_budget: WriteBudget,
) -> Option<String> {
    let columns = node_type
        .key
        .as_ref()?
        .iter()
        .map(|property| {
            let field = node_type.arrow_schema.field_with_name(property).ok()?;
            build_column_from_json(
                property,
                field.data_type(),
                true,
                std::slice::from_ref(row),
                write_budget,
            )
            .ok()
        })
        .collect::<Option<Vec<_>>>()?;
    canonical_key_id(&columns, 0).ok().flatten()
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
        mode: request.mode,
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
struct GraphRows {
    nodes: BTreeMap<String, TableRows>,
    edges: BTreeMap<String, TableRows>,
}

impl GraphRows {
    fn into_tables(self) -> impl Iterator<Item = (LoadTarget, TableRows)> {
        self.nodes
            .into_iter()
            .map(|(name, rows)| (LoadTarget::Node(name), rows))
            .chain(
                self.edges
                    .into_iter()
                    .map(|(name, rows)| (LoadTarget::Edge(name), rows)),
            )
    }
}

#[derive(Default)]
struct TableRows {
    values: Vec<JsonValue>,
    lines: Vec<usize>,
}

impl TableRows {
    fn push(&mut self, row: JsonValue, position: Position) {
        self.values.push(row);
        if let Position::Line(line) = position {
            self.lines.push(line);
        }
    }
}

#[derive(Clone, Copy)]
enum Position {
    Record(usize),
    Line(usize),
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Record(n) => write!(f, "record {n}"),
            Self::Line(n) => write!(f, "line {n}"),
        }
    }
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
        deserialize_unique_json(deserializer).map(UniqueJsonValue)
    }
}

/// A cluster record may be deserialized as part of a larger JSON object.
/// Reject duplicate keys before a version probe could lose one of them.
#[doc(hidden)]
pub fn deserialize_unique_json<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<JsonValue, D::Error> {
    deserializer.deserialize_any(UniqueJsonVisitor)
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

fn parse_ndjson<R: BufRead>(
    mut reader: R,
    catalog: &Catalog,
    bounded_keyed_input: bool,
    keyed_input_budget: &mut KeyedInputBudget,
    rejects: &mut RejectCollector,
    rejected_nodes: &mut input::RejectedNodes,
) -> Result<GraphRows> {
    let mut rows = GraphRows::default();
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
        let mut record = JsonValue::Null;
        let outcome = (|| -> Result<()> {
            validate_graph_batch_json_structure(&line)?;
            record = serde_json::from_slice::<UniqueJsonValue>(&line)
                .map_err(|e| {
                    OmniError::manifest(format!("invalid strict JSON at line {line_number}: {e}"))
                })?
                .0;
            push_record(
                &mut rows,
                catalog,
                &mut record,
                Position::Line(line_number),
                bounded_keyed_input,
                keyed_input_budget,
            )
        })();
        match outcome {
            Ok(()) => {}
            Err(error) if rejects.skipping() && classify(&error) == Fault::Record => {
                rejects.reject(line_number, error.to_string())?;
                if record.get("edge").is_none()
                    && let Some(name) = record.get("type").and_then(JsonValue::as_str)
                {
                    rejected_nodes.record(
                        catalog,
                        name,
                        &record["data"],
                        record.get("id").and_then(JsonValue::as_str),
                        line_number,
                        keyed_input_budget.write_budget,
                    );
                }
            }
            Err(error) => return Err(error),
        }
    }

    Ok(rows)
}

/// Keep a parsed envelope intact until validation succeeds. A skipped node
/// can still identify an endpoint even if an envelope field is invalid.
fn push_record(
    rows: &mut GraphRows,
    catalog: &Catalog,
    record: &mut JsonValue,
    position: Position,
    bounded_keyed_input: bool,
    keyed_input_budget: &mut KeyedInputBudget,
) -> Result<()> {
    let envelope = record.as_object_mut().ok_or_else(|| {
        OmniError::manifest(format!(
            "{position}: graph batch record must be one JSON object"
        ))
    })?;
    let system = catalog.system_columns;
    let edge_endpoints = [("from", system.src), ("to", system.dst)];
    let (kind, name, properties, target, endpoints) =
        match (envelope.contains_key("type"), envelope.contains_key("edge")) {
            (true, false) => {
                validate_strict_envelope_fields(position, envelope, &["type", "id", "data"])?;
                let name = required_string(envelope, "type", position)?;
                let node = catalog.node_types.get(name).ok_or_else(|| {
                    OmniError::manifest(format!("{position}: unknown node type '{name}'"))
                })?;
                (
                    "node",
                    &node.name,
                    &node.properties,
                    &mut rows.nodes,
                    &[][..],
                )
            }
            (false, true) => {
                validate_strict_envelope_fields(
                    position,
                    envelope,
                    &["edge", "id", "from", "to", "data"],
                )?;
                let name = required_string(envelope, "edge", position)?;
                let edge = catalog.lookup_edge_by_name(name).ok_or_else(|| {
                    OmniError::manifest(format!("{position}: unknown edge type '{name}'"))
                })?;
                (
                    "edge",
                    &edge.name,
                    &edge.properties,
                    &mut rows.edges,
                    &edge_endpoints[..],
                )
            }
            _ => {
                return Err(OmniError::manifest(format!(
                    "{position}: graph batch record must contain exactly one of 'type' or 'edge'"
                )));
            }
        };

    let mut structural_bytes = match envelope.get("id") {
        None => 0,
        Some(JsonValue::String(id)) => id.len(),
        Some(value) => {
            return Err(OmniError::manifest(format!(
                "{position}: top-level field 'id' must be a string, got {value}"
            )));
        }
    };
    for (field, _) in endpoints {
        structural_bytes =
            structural_bytes.saturating_add(required_string(envelope, field, position)?.len());
    }
    let empty = serde_json::Map::new();
    let data = match envelope.get("data") {
        None => &empty,
        Some(JsonValue::Object(data)) => data,
        Some(value) => {
            return Err(OmniError::manifest(format!(
                "{position}: 'data' must be an object, got {value}"
            )));
        }
    };
    for (_, reserved) in endpoints {
        if data.contains_key(*reserved) {
            return Err(OmniError::manifest(format!(
                "{position}: edge data field '{reserved}' is reserved structural state"
            )));
        }
    }
    if data.contains_key("id") && !properties.contains_key("id") {
        return Err(OmniError::manifest(format!(
            "{position}: unknown input field 'id': move data.id to the top-level 'id' field; \
             data.id is only valid when the schema declares an 'id' property"
        )));
    }
    if data.contains_key(system.id) {
        return Err(OmniError::manifest(format!(
            "{position}: data field '{}' is reserved physical state; the entity id \
             is the top-level 'id' field",
            system.id
        )));
    }
    if bounded_keyed_input {
        account_keyed_json_row(
            &format!("{kind}:{name}"),
            data,
            structural_bytes,
            properties,
            keyed_input_budget,
        )?;
    }
    let mut data = match envelope.remove("data") {
        Some(JsonValue::Object(data)) => data,
        _ => empty,
    };
    if let Some(id) = envelope.remove("id") {
        data.insert(system.id.to_string(), id);
    }
    for (field, column) in endpoints {
        let value = envelope
            .remove(*field)
            .expect("required endpoint checked above");
        data.insert(column.to_string(), value);
    }
    target
        .entry(name.clone())
        .or_default()
        .push(JsonValue::Object(data), position);
    Ok(())
}

fn validate_strict_envelope_fields(
    position: Position,
    envelope: &serde_json::Map<String, JsonValue>,
    allowed: &[&str],
) -> Result<()> {
    for field in envelope.keys() {
        if is_reserved_physical_input_field(field) {
            return Err(OmniError::manifest(format!(
                "{position}: top-level field '{field}' is reserved physical state"
            )));
        }
        if !allowed.contains(&field.as_str()) {
            return Err(OmniError::manifest(format!(
                "{position}: unknown top-level graph batch field '{field}'"
            )));
        }
    }
    Ok(())
}

fn required_string<'a>(
    envelope: &'a serde_json::Map<String, JsonValue>,
    field: &str,
    position: Position,
) -> Result<&'a str> {
    match envelope.get(field) {
        Some(JsonValue::String(value)) => Ok(value),
        Some(value) => Err(OmniError::manifest(format!(
            "{position}: graph batch field '{field}' must be a string, got {value}"
        ))),
        None => Err(OmniError::manifest(format!(
            "{position}: graph batch record requires field '{field}'"
        ))),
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
    object: &serde_json::Map<String, JsonValue>,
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

/// CSV and JSON build every column except the physical id in schema order.
/// Endpoints participate in edge keys exactly like other stored fields.
fn key_columns(
    key: Option<&[String]>,
    schema: &SchemaRef,
    columns: &[ArrayRef],
) -> Result<Option<Vec<ArrayRef>>> {
    key.map(|fields| {
        fields
            .iter()
            .map(|name| {
                schema
                    .index_of(name)
                    .ok()
                    .and_then(|index| index.checked_sub(1))
                    .and_then(|index| columns.get(index))
                    .cloned()
                    .ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "@key field '{name}' has no input column"
                        ))
                    })
            })
            .collect()
    })
    .transpose()
}

fn normalize_json_rows(
    catalog: &Catalog,
    table_key: &str,
    rows: &[JsonValue],
    schema: &SchemaRef,
    write_budget: WriteBudget,
    arrow_limit: Option<u64>,
) -> Result<RecordBatch> {
    if rows.is_empty() {
        return Err(OmniError::manifest_internal(
            "entity normalization requires at least one entity",
        ));
    }
    let system = catalog.system_columns;
    let (kind, name) = table_key
        .split_once(':')
        .ok_or_else(|| OmniError::manifest_internal(format!("invalid table key '{table_key}'")))?;
    let endpoints = [system.src, system.dst];
    let (properties, blobs, key, structural) = match kind {
        "node" => {
            let node = catalog
                .node_types
                .get(name)
                .ok_or_else(|| OmniError::manifest(format!("unknown node type '{name}'")))?;
            (&node.properties, &node.blob_properties, &node.key, &[][..])
        }
        "edge" => {
            let edge = catalog
                .edge_types
                .get(name)
                .ok_or_else(|| OmniError::manifest(format!("unknown edge type '{name}'")))?;
            (
                &edge.properties,
                &edge.blob_properties,
                &edge.key,
                &endpoints[..],
            )
        }
        _ => {
            return Err(OmniError::manifest_internal(format!(
                "invalid table key '{table_key}'"
            )));
        }
    };

    let objects = strict_row_objects(rows)?;
    for object in &objects {
        validate_strict_input_fields(table_key, object, properties, structural, system)?;
    }
    if let Some(limit) = arrow_limit {
        preflight_strict_rows_arrow_bytes(schema, &objects, blobs, limit)?;
    }
    preflight_blob_decode_budget(
        table_key,
        blobs.iter().map(String::as_str),
        rows,
        write_budget,
    )?;

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in structural {
        let values = objects
            .iter()
            .map(|object| validate_required_row_string(name, field, object))
            .collect::<Result<Vec<_>>>()?;
        columns.push(Arc::new(StringArray::from(values)));
    }
    for field in schema.fields().iter().skip(1 + structural.len()) {
        columns.push(if blobs.contains(field.name()) {
            build_blob_column(field.name(), field.is_nullable(), rows, write_budget)?
        } else {
            build_column_from_json(
                field.name(),
                field.data_type(),
                field.is_nullable(),
                rows,
                write_budget,
            )?
        });
    }
    let keys = key_columns(key.as_deref(), schema, &columns)?;
    let ids = objects.iter().enumerate().map(|(row, object)| {
        let explicit = optional_row_id(name, object, system)?;
        let Some(keys) = &keys else {
            return Ok(explicit.map(str::to_string).unwrap_or_else(generate_id));
        };
        let canonical = canonical_key_id(keys, row)?.ok_or_else(|| {
            OmniError::manifest(format!("{kind} {name} is missing a non-null @key value"))
        })?;
        if let Some(id) = explicit && id != canonical {
            return Err(OmniError::manifest(format!(
                "{kind} {name} explicit id '{id}' does not match its canonical @key id '{canonical}'"
            )));
        }
        Ok(canonical)
    }).collect::<Result<Vec<_>>>()?;
    columns.insert(0, Arc::new(StringArray::from(ids)));
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(OmniError::arrow_internal)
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
    rows: &[JsonValue],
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

fn build_column_from_json(
    name: &str,
    data_type: &DataType,
    nullable: bool,
    rows: &[JsonValue],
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
            // Even one nullable null reserves every child slot.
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
            let mut builder = FixedSizeListBuilder::with_capacity(
                Float32Builder::with_capacity(rows.len() * dim_usize),
                dim,
                rows.len(),
            )
            .with_field(child_field.clone());
            for row in rows {
                let value = row.get(name).unwrap_or(&JsonValue::Null);
                if let Some(arr) = value.as_array() {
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
                } else if !value.is_null() {
                    return Err(OmniError::manifest(format!(
                        "vector property '{name}' expects a JSON array, got {value}"
                    )));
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
        _ => {
            return Err(OmniError::manifest(format!(
                "strict property '{name}' has unsupported Arrow type {data_type:?}"
            )));
        }
    };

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
    fn wrong_typed_date_values_are_refused_issue_628() {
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
            for nullable in [true, false] {
                let err = build_column_from_json(
                    "day",
                    &data_type,
                    nullable,
                    &rows,
                    WriteBudget::default(),
                )
                .expect_err("a wrong-typed date is refused, never stored as NULL");
                assert!(
                    err.to_string().contains(expected),
                    "{data_type:?} nullable={nullable} {wrong}: {err}"
                );
            }
            let list_type = DataType::List(Arc::new(arrow_schema::Field::new(
                "item",
                data_type.clone(),
                true,
            )));
            let list_rows = vec![serde_json::json!({"days": [19723, wrong["day"].clone()]})];
            let list_expected = expected.replace("'day'", "'days'");
            let err = build_column_from_json(
                "days",
                &list_type,
                true,
                &list_rows,
                WriteBudget::default(),
            )
            .expect_err("a wrong-typed date list item is refused, never stored as NULL");
            assert!(
                err.to_string().contains(&list_expected),
                "{data_type:?}: {err}"
            );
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
        let strict = build_column_from_json(
            "score",
            &DataType::Int32,
            true,
            &wrong_scalar,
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
        let strict = build_column_from_json(
            "tags",
            &list_type,
            false,
            &wrong_list,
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
        let error = preflight_strict_rows_arrow_bytes(
            &list_schema,
            &[list_row.as_object().unwrap()],
            &Default::default(),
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
        let row = row.as_object().unwrap();
        let mut budget = KeyedInputBudget::default();
        account_keyed_json_row("node:Person", row, 0, &HashMap::new(), &mut budget).unwrap();
        let error = account_keyed_json_row("node:Company", row, 0, &HashMap::new(), &mut budget)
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
    async fn json_loads_reject_ambiguous_or_noncanonical_records_before_effects() {
        let cases = [
            (
                "recursive duplicate",
                r#"{"type":"Person","id":"Alice","data":{"name":"Alice","extra":{"x":1,"x":2}}}"#,
                "duplicate JSON member 'x'",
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
            for mode in [
                LoadMode::Append,
                LoadMode::Replace,
                LoadMode::Overwrite,
                LoadMode::Upsert,
            ] {
                let error = db.load_jsonl(input, mode).await.expect_err(case);
                assert!(
                    error.to_string().contains(expected),
                    "{case} {mode:?}: {error}"
                );
            }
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

        // Only framing differs. NDJSON requires one object per line while
        // the streaming reader accepts whitespace between records.
        let pair = r#"{"type":"Person","id":"Alice","data":{"name":"Alice"}} {"type":"Person","id":"Bob","data":{"name":"Bob"}}"#;
        let error = db
            .load_graph_batch("main", pair, LoadMode::Append)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("invalid strict JSON"), "{error}");
        assert_eq!(
            db.snapshot().await.graph_manifest_version(),
            before.graph_manifest_version()
        );
        let result = db.load_jsonl(pair, LoadMode::Append).await.unwrap();
        assert_eq!(result.nodes_loaded["Person"], 2);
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

    /// A float epoch in a nullable Date edge property fails before publication.
    // FIXME(#628): same conversion as
    // `wrong_typed_date_values_are_refused_issue_628`.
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
            .load_as(
                "feature",
                Some("missing-base"),
                r#"{"type":"Person","data":{"name":"Bob","age":26}}
{"type":"Person","data":{"name":"Eve","age":31}}"#,
                LoadMode::Replace,
                None,
            )
            .await
            .unwrap();

        assert_eq!(result.branch, "feature");
        assert_eq!(result.base_branch.as_deref(), Some("missing-base"));
        assert!(!result.branch_created);
        assert_eq!(result.nodes_loaded["Person"], 2);
        assert!(result.edges_loaded.is_empty());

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
    async fn test_load_as_with_base_forks_missing_branch_and_stamps_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap()),
            SessionSettings::default(),
        );

        let result = db
            .load_as(
                "feature",
                Some("main"),
                TEST_DATA,
                LoadMode::Replace,
                Some("act-andrew"),
            )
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

        let commits = db.list_commits(Some("feature")).await.unwrap();
        assert_eq!(commits[0].actor_id.as_deref(), Some("act-andrew"));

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
    fn composite_node_id_is_deterministic_and_unambiguous() {
        let scalar: Vec<ArrayRef> = vec![Arc::new(StringArray::from(vec!["a,b"]))];
        assert_eq!(
            canonical_key_id(&scalar, 0).unwrap().as_deref(),
            Some("a,b"),
            "one-column keys use their scalar id"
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
