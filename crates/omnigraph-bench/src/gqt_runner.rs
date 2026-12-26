//! The run loop and the host. The run loop (`execute_run` and the owners it
//! calls) resets the fixture and supervises one worker process per
//! repetition; the owner of a server the run starts is `gqt_owned_server`.
//! Inside the worker the host, `BenchHost`, runs the frozen GQT
//! program and times the selected step: one operation, which the executor
//! issues once, or a measured block, which the host hands to the driver
//! ([`crate::driver`]). Dataset building, process supervision, result
//! assertions and archive work are outside its clock.
use crate::case::{Backend, ResetMode};
use crate::counting::LogicalCallCounter;
use crate::dataset_cache::DatasetManifestV1;
use crate::driver::{ConcurrentObservation, Driven, Driver, ReadbackObservation};
use crate::executable::Executable;
use crate::gqt_case::{
    BlockRun, BoundGqt, DatasetBuildPlan, PageCacheTreatment, PlannedGqt, SERVED_READ_KINDS,
    Target, engine_preparation,
};
use crate::gqt_evidence::{
    CloneInput, LocalRoute, LocalRouteKind, OwnedServerInput, PreparationProofV2, RepetitionInputV2,
};
use crate::gqt_served::{ServedInput, ServerDeploymentReceiptV1};
use crate::gqt_supervisor::{outside_the_step, whole_file_ceiling};
use crate::preparation::{PreparationWriteGate, guard_preparation_writes};
use crate::record::ObservedBackendV1;
use crate::reset::{
    MetadataDigest, PhysicalDigest, TraversalLimits, verify_metadata_shape_skipping,
};
use crate::runner::{
    BuildEvidence, ControlCallObservation, ControlSnapshot, LogicalStoreCallObservation,
    MeasurementSignals, RunnerError, RunnerResult, WallClockSummary,
};
use crate::store::{BaseManifestV1, ContentVerified, RunStores, StorageFormatV1, StoreLocation};
use futures::{FutureExt, future::BoxFuture};
use lance::io::WrappingObjectStore;
use omnigraph::db::Omnigraph;
use omnigraph::error::OmniError;
use omnigraph::instrumentation::{
    CountingStorageAdapter, MergeWriteProbes, QueryIoProbes, StorageReadCounts,
    with_merge_write_probes, with_query_io_probes,
};
use omnigraph::storage::StorageAdapter;
use omnigraph_gqt_core::runner_config::SeamDirective;
use omnigraph_gqt_core::{
    Case, ConcurrentStep, ExecutionHost, Observer, Readback, ServedSession, ServerTarget, Step,
    StepFail, StepKind, case_session, execute_steps, readback_acked_rows, run_block_once,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum GqtOperationKind {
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
impl From<StepKind> for GqtOperationKind {
    fn from(kind: StepKind) -> Self {
        match kind {
            StepKind::Query => Self::Query,
            StepKind::Mutate => Self::Mutate,
            StepKind::Load => Self::Load,
            StepKind::BranchCreate => Self::BranchCreate,
            StepKind::BranchDelete => Self::BranchDelete,
            StepKind::BranchMerge => Self::BranchMerge,
            StepKind::BranchList => Self::BranchList,
            StepKind::CommitPublish => Self::CommitPublish,
            StepKind::CommitDrop => Self::CommitDrop,
            StepKind::Settings => Self::Settings,
            StepKind::Show => Self::Show,
            StepKind::BranchRead => Self::BranchRead,
            StepKind::Restart => Self::Restart,
            StepKind::Optimize => Self::Optimize,
            StepKind::Concurrent => Self::Concurrent,
            StepKind::ApplySchema => Self::ApplySchema,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GqtStepObservation {
    pub ordinal: usize,
    pub occurrence: u32,
    pub kind: GqtOperationKind,
    pub elapsed_us: u64,
    /// For a write that produced a graph commit: whether it advanced its
    /// branch head (`true`) or stayed an unpublished `as commit` proposal
    /// (`false`). Absent on reads and on writes that produced no commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published: Option<bool>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GqtVerification {
    pub selected_assertion_passed: bool,
    pub assertions_passed: u32,
    pub following_assertions: u32,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GqtMergeEvidence {
    pub phases: Vec<crate::runner::PhaseObservation>,
    pub route: crate::runner::MergeRouteObservation,
}
/// The witness of a page-cache-cold repetition's eviction: the bytes of the
/// fixture's regular files the kernel held resident (`mincore`) before they
/// were flushed and after they were advised out, and what was advised. The
/// parent writes it after the eviction and before the worker starts; a
/// repetition with a page left resident is rejected before any process reads
/// the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageCacheWitnessV1 {
    pub resident_before_bytes: u64,
    pub resident_after_bytes: u64,
    pub files: u64,
    pub bytes: u64,
}
impl PageCacheWitnessV1 {
    /// Whether the fixture is out of the page cache: files were advised and
    /// none of their bytes stayed resident, the one fact a cold sample stands on.
    pub fn cold(&self) -> bool {
        self.files > 0 && self.resident_after_bytes == 0
    }
}
/// Where a clone-route repetition's time went: microseconds from the
/// repetition's start, the instant before its clone root is witnessed, to each
/// event the run sees in order; absent on every other route, a server-target
/// `--store` run included. On a page-cache-cold point the eviction of the base
/// and the clone root is inside `clone_root_us`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RepetitionPhases {
    pub clone_root_us: u64,
    pub worker_spawned_us: u64,
    pub ready_us: u64,
    pub begin_us: u64,
    pub settled_us: u64,
    pub complete_us: u64,
    pub worker_exited_us: u64,
    pub clone_deleted_us: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GqtRepObservation {
    pub repetition: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_physical_digest_sha256: Option<String>,
    pub elapsed_us: u64,
    pub peak_rss_bytes: Option<u64>,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logical_store_calls: Option<LogicalStoreCallObservation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_store_calls: Option<ControlCallObservation>,
    pub steps: Vec<GqtStepObservation>,
    pub verification: GqtVerification,
    pub merge: Option<GqtMergeEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_receipt_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_peak_rss_bytes: Option<u64>,
    /// The digest of the frozen base's manifest a `--store` repetition read
    /// through; absent on the other routes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_manifest_sha256: Option<String>,
    /// The digest of the `omnigraph-server` binary a repetition ran against
    /// when the run started it; absent on the other routes. On that route
    /// `peak_rss_bytes` is the server's, over its whole life in the
    /// repetition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_executable_sha256: Option<String>,
    /// The measured block's run, when the measured step is a `--- concurrent
    /// measured` block: `elapsed_us` is then the whole block, warmup and
    /// drain included, and the rates are in here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrent: Option<ConcurrentObservation>,
    /// Where the repetition's time went around the measured step: set by the
    /// clone route once the repetition's clone is deleted, absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repetition_phases: Option<RepetitionPhases>,
    /// The eviction's witness on a page-cache-cold point, set by the parent
    /// before the worker starts; absent on every other point.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_cache: Option<PageCacheWitnessV1>,
}
#[derive(Debug, Clone, Default)]
pub struct RunOptions {
    pub scratch_root: Option<PathBuf>,
    pub worker_executable: Option<PathBuf>,
    pub dataset_cache: Option<PathBuf>,
    pub no_build: bool,
    pub fixture_bindings: Vec<String>,
    pub served: Option<ServedInput>,
    /// How each embedded repetition reaches its fixture. Anything but
    /// [`LocalRouteKind::Direct`] is a comparison run and is not archived.
    pub local_route: LocalRouteKind,
    /// The fixture store of a clone-reset run: a local directory or an
    /// `s3://` prefix holding the frozen bases; each repetition runs the
    /// product's `omnigraph` over an empty clone of the point's base.
    pub store: Option<String>,
    /// Where a `--store` run looks its frozen base up, in order, each a local
    /// directory or an `s3://` prefix holding bases alone; a base in none is
    /// built in the last. Empty: the store's own `bases/`.
    pub bases: Vec<String>,
    /// The declared S3 backend of an `s3://` store; the record carries it
    /// as declared, nothing probes it.
    pub backend: Option<Backend>,
    /// The product binary a clone-reset run measures; `omnigraph` beside the
    /// worker executable when unset.
    pub product: Option<PathBuf>,
    /// The commit `run --at` resolved the product from, recorded beside what
    /// the binary says of itself.
    pub product_commit: Option<String>,
    /// The `omnigraph-server` a `--server` run without a URL starts per
    /// repetition on an empty clone root over the frozen cluster root, which
    /// the product binary applied and the server loaded once.
    pub server_product: Option<ServerProduct>,
    /// The base manifests whose content this run has digested already, shared
    /// by every scenario: the whole-graph export runs once per base, and the
    /// listing against the manifest guards every scenario after it.
    pub content_verified: ContentVerified,
}
/// Where a run that starts its server finds the `omnigraph-server`: `--server`
/// bare, or `--server=<path>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerProduct {
    /// `omnigraph-server` in the product binary's directory: the two binaries
    /// of one build.
    Beside,
    Path(PathBuf),
}
/// The product binary a clone-reset run measured: what `omnigraph version
/// --json` said about it and the digest of the file that said it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProductBinary {
    pub path: PathBuf,
    pub package_version: String,
    pub http_contract: String,
    pub internal_schema_writes: u32,
    pub executable_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_commit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub requested_commit: Option<String>,
    /// The server binary of a run that starts its server per repetition.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server: Option<ServerBinary>,
}
/// The `omnigraph-server` a run started per repetition: its resolved path
/// and the digest of the file. The product binary beside it names the build
/// in the record, and a started server that names another commit at
/// `GET /healthz` is refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ServerBinary {
    pub path: PathBuf,
    pub executable_sha256: String,
}
impl ProductBinary {
    /// The commit the run's rows are named by, which a server beside this
    /// product has to answer to: the one the binary names, else the run's.
    pub fn measured_commit(&self) -> Option<&str> {
        self.source_commit
            .as_deref()
            .or(self.requested_commit.as_deref())
    }

    /// The product with the server binary `server` names, read and digested.
    pub fn with_server(mut self, server: &ServerProduct) -> RunnerResult<Self> {
        let named = match server {
            ServerProduct::Path(path) => path.clone(),
            ServerProduct::Beside => self
                .path
                .parent()
                .map(|directory| directory.join("omnigraph-server"))
                .ok_or_else(|| failure("the product binary has no directory"))?,
        };
        let path = std::fs::canonicalize(&named).map_err(|e| {
            RunnerError::new(
                "product_binary_unreadable",
                format!("the server binary {}: {e}", named.display()),
            )
        })?;
        let executable_sha256 = sha256_file(&path)?;
        self.server = Some(ServerBinary {
            path,
            executable_sha256,
        });
        Ok(self)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RunExecution {
    pub runner_output_version: u32,
    pub case_id: String,
    pub case_path: PathBuf,
    pub point_id: String,
    pub point_name: String,
    pub requested_repetitions: u32,
    pub bound: BoundGqt,
    /// The repetition worker build: client evidence for a served target.
    pub build: BuildEvidence,
    pub machine: crate::machine::MachineIdentityV1,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environment: Option<crate::environment::LocalEnvironmentEvidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fixture: Option<DatasetManifestV1>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dataset_cache_hit: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_receipt: Option<ServerDeploymentReceiptV1>,
    /// The frozen base of a clone-reset run, as the store published it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base: Option<BaseManifestV1>,
    /// The frozen cluster root a server the run started read as its base, as
    /// the store published it; a server point under `clone` alone.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster: Option<crate::store::ClusterManifestV1>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub product: Option<ProductBinary>,
    /// The declared backend of a clone-reset run over an `s3://` store; a
    /// local store's backend is probed into `environment` instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_backend: Option<ObservedBackendV1>,
    pub samples: Vec<GqtRepObservation>,
    pub wall_clock: WallClockSummary,
    pub durable_record: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SuiteExecution {
    pub runner_output_version: u32,
    pub suite: String,
    pub suite_path: PathBuf,
    pub runs: Vec<RunExecution>,
}
struct Generation {
    storage: Arc<dyn StorageAdapter>,
    counts: Arc<StorageReadCounts>,
    gate: Option<PreparationWriteGate>,
}
/// Run `future` to completion on a thread of its own with timers and I/O
/// enabled, for a caller that is not async and may be on a runtime's thread.
pub(crate) fn block_on_own_thread<T: Send>(
    future: impl Future<Output = T> + Send,
) -> RunnerResult<T> {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map(|runtime| runtime.block_on(future))
            })
            .join()
    })
    .map_err(|_| failure("storage task panicked"))?
    .map_err(failure)
}
fn generation(uri: &str, route: &LocalRoute, guarded: bool) -> RunnerResult<Generation> {
    let storage = match route {
        LocalRoute::Direct => omnigraph::storage::storage_for_uri(uri),
        LocalRoute::ObjectStore => omnigraph::storage::storage_for_uri_scoped(
            uri,
            omnigraph::storage::StorageIoScope::new(),
        ),
        LocalRoute::ReadThrough { base_root } => {
            let base_uri = base_root
                .to_str()
                .ok_or_else(|| failure("the template's path is not UTF-8"))?;
            block_on_own_thread(omnigraph::storage::storage_read_through_scoped(
                base_uri,
                uri,
                omnigraph::storage::StorageIoScope::new(),
            ))?
        }
    }
    .map_err(|e| failure(e.to_string()))?;
    let (storage, gate) = if guarded {
        let (s, g) = guard_preparation_writes(storage, uri);
        (s, Some(g))
    } else {
        (storage, None)
    };
    let (storage, counts) = CountingStorageAdapter::new(storage);
    Ok(Generation {
        storage,
        counts,
        gate,
    })
}
struct LocalInstrumentation {
    root: PathBuf,
    uri: String,
    route: LocalRoute,
    metadata: MetadataDigest,
    generation: Generation,
    baseline: Option<ControlSnapshot>,
    manifest: LogicalCallCounter,
    table: LogicalCallCounter,
    merge_probes: MergeWriteProbes,
}
struct HostState {
    local: Option<LocalInstrumentation>,
    current: usize,
    started: Option<(usize, Instant)>,
    elapsed: Option<u64>,
    logical: Option<LogicalStoreCallObservation>,
    control: Option<ControlCallObservation>,
    steps: Vec<GqtStepObservation>,
    occurrences: BTreeMap<usize, u32>,
    prefix_reads: u32,
    assertions: u32,
    following: u32,
    selected_assertion: bool,
    error: Option<RunnerError>,
    ready: bool,
    settled: bool,
    /// Set when the worker's whole-file timer stopped the run.
    budget_stop: bool,
    merge: Option<GqtMergeEvidence>,
    /// The `commit` record of the operation in flight, by ordinal: taken
    /// into the step receipt when the operation finishes.
    published: BTreeMap<usize, bool>,
    /// The measured child's peak resident set on the process route, from
    /// its `--stats` document.
    engine_rss: Option<u64>,
    concurrent: Option<ConcurrentObservation>,
}
impl HostState {
    fn new(local: Option<LocalInstrumentation>) -> Self {
        Self {
            local,
            current: 0,
            started: None,
            elapsed: None,
            logical: None,
            control: None,
            steps: Vec::new(),
            occurrences: BTreeMap::new(),
            published: BTreeMap::new(),
            prefix_reads: 0,
            assertions: 0,
            following: 0,
            selected_assertion: false,
            error: None,
            ready: false,
            settled: false,
            budget_stop: false,
            merge: None,
            engine_rss: None,
            concurrent: None,
        }
    }
}
struct BenchHost<'a, S> {
    signals: Mutex<&'a mut S>,
    state: Mutex<HostState>,
    selected: usize,
    kinds: BTreeMap<usize, StepKind>,
    expected_reads: u32,
    attribution: crate::case::Attribution,
    /// The run of the measured block and the swept binding it runs at, when
    /// the selected step is that block.
    block: Option<BlockRun>,
    sweep: BTreeMap<String, u64>,
    /// Against a server the run started: the measured block's sessions in
    /// declaration order, each addressed with its own actor's token.
    sessions: Vec<ServerTarget>,
}
pub(crate) fn failure(message: impl std::fmt::Display) -> RunnerError {
    RunnerError::new("gqt_prepare_failed", message.to_string())
}
impl<S: MeasurementSignals + Send> BenchHost<'_, S> {
    fn start(&self, ordinal: usize) -> RunnerResult<()> {
        let mut state = self.state.lock().unwrap();
        let kind = *self
            .kinds
            .get(&ordinal)
            .ok_or_else(|| failure("unknown operation ordinal"))?;
        if state.started.is_some() {
            return Err(failure("overlapping operation callbacks"));
        }
        let preparing = state.elapsed.is_none();
        if kind == StepKind::Restart
            && let Some(local) = state.local.as_mut()
        {
            if preparing {
                local
                    .generation
                    .gate
                    .as_ref()
                    .ok_or_else(|| failure("missing preparation gate"))?
                    .validate_preparation()
                    .map_err(failure)?;
            }
            local.generation = generation(&local.uri, &local.route, preparing)?;
        }
        if ordinal == self.selected {
            if !preparing {
                return Err(failure("selected operation executed more than once"));
            }
            if state.prefix_reads != self.expected_reads {
                return Err(failure(
                    "prefix read did not execute an operation; cache treatment is unproved",
                ));
            }
            if let Some(local) = &state.local {
                let skip = match local.route {
                    LocalRoute::ReadThrough { .. } => {
                        Some(omnigraph::storage::ReadThroughMount::RESERVED_DIRECTORY)
                    }
                    LocalRoute::Direct | LocalRoute::ObjectStore => None,
                };
                verify_metadata_shape_skipping(
                    &local.root,
                    &local.metadata,
                    TraversalLimits::default(),
                    skip,
                )
                .map_err(failure)?;
            }
            self.signals.lock().unwrap().ready()?;
            state.ready = true;
            if let Some(local) = &mut state.local {
                if local.manifest.take().has_mutations() || local.table.take().has_mutations() {
                    return Err(failure("Lance mutation occurred before selected operation"));
                }
                local.baseline = Some(ControlSnapshot::read(&local.generation.counts));
                if kind != StepKind::Restart {
                    local
                        .generation
                        .gate
                        .as_ref()
                        .ok_or_else(|| failure("missing preparation gate"))?
                        .begin_measurement()
                        .map_err(failure)?;
                }
            }
        } else if ordinal < self.selected && matches!(kind, StepKind::Query | StepKind::BranchList)
        {
            state.prefix_reads += 1;
        }
        state.started = Some((ordinal, Instant::now()));
        Ok(())
    }
    fn finish(&self, ordinal: usize) -> RunnerResult<()> {
        let ended = Instant::now();
        let mut state = self.state.lock().unwrap();
        let (started_ordinal, started) = state
            .started
            .take()
            .ok_or_else(|| failure("operation finished without starting"))?;
        if started_ordinal != ordinal {
            return Err(failure("operation callback ordinal mismatch"));
        }
        let elapsed = u64::try_from(ended.duration_since(started).as_micros())
            .map_err(|_| failure("operation duration overflow"))?;
        let occurrence = {
            let n = state.occurrences.entry(ordinal).or_default();
            *n += 1;
            *n
        };
        let published = state.published.remove(&ordinal);
        state.steps.push(GqtStepObservation {
            ordinal,
            occurrence,
            kind: self.kinds[&ordinal].into(),
            elapsed_us: elapsed,
            published,
        });
        if ordinal == self.selected {
            state.elapsed = Some(elapsed);
            if let Some(local) = &mut state.local {
                let logical = LogicalStoreCallObservation {
                    manifest: local.manifest.take(),
                    table: local.table.take(),
                    physical_attempts_observed: false,
                };
                let control = local
                    .baseline
                    .take()
                    .ok_or_else(|| failure("missing counter baseline"))?
                    .delta(ControlSnapshot::read(&local.generation.counts))?;
                let merge = if self.kinds[&ordinal] == StepKind::BranchMerge
                    && self.attribution == crate::case::Attribution::PerPhase
                {
                    Some(GqtMergeEvidence {
                        phases: crate::runner::phase_observations(
                            local.merge_probes.merge_timing_snapshot(),
                        ),
                        route: crate::runner::MergeRouteObservation::from_probes(
                            &local.merge_probes,
                        ),
                    })
                } else {
                    None
                };
                state.logical = Some(logical);
                state.control = Some(control);
                state.merge = merge;
            }
            self.signals.lock().unwrap().settled(elapsed)?;
            state.settled = true;
            if self.kinds[&ordinal] == StepKind::Restart {
                state
                    .local
                    .as_ref()
                    .ok_or_else(|| failure("served restart is unsupported"))?
                    .generation
                    .gate
                    .as_ref()
                    .ok_or_else(|| failure("missing reopen gate"))?
                    .begin_measurement()
                    .map_err(failure)?;
            }
        }
        Ok(())
    }
    fn callback(&self, result: RunnerResult<()>) -> Result<(), String> {
        result.map_err(|error| {
            let message = error.to_string();
            let mut state = self.state.lock().unwrap();
            state.error = Some(RunnerError::new(stage_code(&state), message.clone()));
            message
        })
    }

    /// Discards what the counters saw of the block's warmup, so the sample's
    /// store calls are the measured window's and its drain's.
    fn rebaseline(&self) -> Result<(), String> {
        let mut state = self.state.lock().unwrap();
        if let Some(local) = &mut state.local {
            local.manifest.take();
            local.table.take();
            local.baseline = Some(ControlSnapshot::read(&local.generation.counts));
        }
        Ok(())
    }

    /// The selected `--- concurrent measured` block: the driver between the
    /// two signals, then the readback of every acknowledged dealt row on a
    /// handle the workers never held.
    async fn measured_block(
        &self,
        session: &omnigraph::Session,
        case: &Case,
        step: &ConcurrentStep,
    ) -> Result<(), String> {
        let run = self
            .block
            .ok_or("the plan carries no run for the measured block")?;
        self.operation_started(step.ordinal)?;
        let runners = step.sessions.iter().map(|_| session.clone()).collect();
        let driven = crate::driver::drive(runners, step, run, || self.rebaseline()).await?;
        self.operation_finished(step.ordinal)?;
        let (uri, route) = {
            let state = self.state.lock().unwrap();
            let local = state
                .local
                .as_ref()
                .ok_or("a measured block runs embedded")?;
            (local.uri.clone(), local.route.clone())
        };
        let fresh = generation(&uri, &route, false).map_err(|error| error.to_string())?;
        let db = Omnigraph::open_with_storage(&uri, fresh.storage)
            .await
            .map_err(|error| format!("the readback's handle failed to open: {error}"))?;
        let reader = case_session(db, case)?;
        let readback = readback_acked_rows(&(), &reader, step, &driven.acked_runs).await?;
        self.observe_block(run, driven, readback);
        Ok(())
    }

    /// [`measured_block`](Self::measured_block) against a server: one client
    /// per session of the block, then the readback on a client no worker
    /// held. The route has no counters to discard where the window opens.
    async fn measured_served_block(
        &self,
        target: &ServerTarget,
        case: &Case,
        step: &ConcurrentStep,
    ) -> Result<(), String> {
        let run = self
            .block
            .ok_or("the plan carries no run for the measured block")?;
        let timeout = Duration::from_millis(case.runner.timeout_ms);
        let runners = self
            .sessions
            .iter()
            .map(|session| ServedSession::open(session, timeout))
            .collect::<Result<Vec<_>, _>>()?;
        let reader = ServedSession::open(target, timeout)?;
        self.operation_started(step.ordinal)?;
        let driven = crate::driver::drive(runners, step, run, || Ok(())).await?;
        self.operation_finished(step.ordinal)?;
        let readback = readback_acked_rows(&(), &reader, step, &driven.acked_runs).await?;
        self.observe_block(run, driven, readback);
        Ok(())
    }

    fn observe_block(&self, run: BlockRun, driven: Driven, readback: Readback) {
        self.state.lock().unwrap().concurrent = Some(ConcurrentObservation {
            driver: Driver::ClosedLoop,
            claim_grade: false,
            warmup_seconds: run.warmup_seconds,
            measured_seconds: run.duration_seconds,
            sweep: self.sweep.clone(),
            window_us: driven.window_us,
            drain_us: driven.drain_us,
            tokio_unstable: cfg!(tokio_unstable),
            readback: ReadbackObservation {
                rows: readback.rows,
                compared: readback.compared,
            },
            labels: driven.labels,
        });
    }
}
impl<S: MeasurementSignals + Send> ExecutionHost for BenchHost<'_, S> {
    type StepGuard = ();
    fn admit_case(&self, case: &Case) -> Result<(), String> {
        crate::gqt_case::admit_case(case)
    }
    /// The selected measured block loops for its run; any other block is
    /// run once, as on a host that measures none.
    fn concurrent_step<'a, O: Observer>(
        &'a self,
        observer: &'a O,
        session: &'a omnigraph::Session,
        case: &'a Case,
        step: &'a ConcurrentStep,
    ) -> BoxFuture<'a, Result<(), StepFail>> {
        if step.measured && step.ordinal == self.selected {
            let label = format!("step {} (concurrent)", step.ordinal);
            return async move {
                self.measured_block(session, case, step)
                    .await
                    .map_err(|message| StepFail::new(label, message))
            }
            .boxed();
        }
        run_block_once(observer, session, step)
    }
    fn served_block<'a>(
        &'a self,
        target: &'a ServerTarget,
        case: &'a Case,
        step: &'a ConcurrentStep,
    ) -> BoxFuture<'a, Result<(), StepFail>> {
        let label = format!("step {} (concurrent)", step.ordinal);
        async move {
            self.measured_served_block(target, case, step)
                .await
                .map_err(|message| StepFail::new(label, message))
        }
        .boxed()
    }
    fn arm_seams(&self, seams: &[SeamDirective], _: &Step) -> Result<(), String> {
        if seams.is_empty() {
            Ok(())
        } else {
            Err("benchmark does not support seams".into())
        }
    }
    fn finish_seams(&self, _: ()) -> Result<(), String> {
        Ok(())
    }
    fn reopen<'a>(
        &'a self,
        uri: &'a str,
        _: Option<Arc<dyn StorageAdapter>>,
    ) -> BoxFuture<'a, Result<Omnigraph, OmniError>> {
        let storage = self
            .state
            .lock()
            .unwrap()
            .local
            .as_ref()
            .map(|l| l.generation.storage.clone());
        async move {
            let storage = storage.ok_or_else(|| {
                OmniError::Io(std::io::Error::other("served restart is unsupported"))
            })?;
            Omnigraph::open_with_storage(uri, storage).await
        }
        .boxed()
    }
}
/// The bench's observer: the two moments around the selected operation are
/// its clock and its integrity checks; the records it keeps are the passed
/// assertions, the commit evidence and the measured step's process stats.
impl<S: MeasurementSignals + Send> Observer for BenchHost<'_, S> {
    fn operation_started(&self, ordinal: usize) -> Result<(), String> {
        self.callback(self.start(ordinal))
    }
    fn operation_finished(&self, ordinal: usize) -> Result<(), String> {
        self.callback(self.finish(ordinal))
    }
    fn begin_operation(&self, value: impl FnOnce() -> serde_json::Value) {
        self.state.lock().unwrap().current = value()["ordinal"].as_u64().unwrap_or(0) as usize;
    }
    fn record(&self, kind: &str, value: impl FnOnce() -> serde_json::Value) {
        match kind {
            "assertion" => {
                if value()["status"] != "passed" {
                    return;
                }
                let mut s = self.state.lock().unwrap();
                s.assertions += 1;
                if s.current == self.selected {
                    s.selected_assertion = true
                }
                if s.current > self.selected
                    && crate::gqt_case::explicit_verification(self.kinds[&s.current])
                {
                    s.following += 1
                }
            }
            "commit" => {
                if let Some(published) = value()["published"].as_bool() {
                    let mut s = self.state.lock().unwrap();
                    let current = s.current;
                    s.published.insert(current, published);
                }
            }
            omnigraph_gqt_core::PROCESS_STATS_RECORD => {
                let document = value();
                if document["ordinal"].as_u64() != Some(self.selected as u64) {
                    return;
                }
                let mut s = self.state.lock().unwrap();
                match process_stats(&document["stats"]) {
                    Ok((logical, rss)) => {
                        s.logical = Some(match s.logical.take() {
                            Some(previous) => sum_logical_calls(previous, logical),
                            None => logical,
                        });
                        s.engine_rss = s.engine_rss.max(rss);
                    }
                    Err(message) => {
                        if s.error.is_none() {
                            s.error = Some(RunnerError::new("gqt_measure_failed", message));
                        }
                    }
                }
            }
            _ => {}
        }
    }
}
pub(crate) async fn execute_gqt_rep_signaled<S: MeasurementSignals + Send>(
    repetition: u32,
    root: &Path,
    route: &LocalRoute,
    input: &PhysicalDigest,
    metadata: &MetadataDigest,
    bound: &BoundGqt,
    signals: &mut S,
) -> RunnerResult<GqtRepObservation> {
    bound.revalidate().map_err(failure)?;
    let case = bound.plan.queries.parse().map_err(failure)?;
    let uri = root
        .to_str()
        .ok_or_else(|| failure("non-UTF8 store path"))?;
    let whole_file_started = Instant::now();
    let manifest = LogicalCallCounter::default();
    let table = LogicalCallCounter::default();
    let probes = QueryIoProbes {
        manifest_wrapper: Some(Arc::new(manifest.clone()) as Arc<dyn WrappingObjectStore>),
        table_wrapper: Some(Arc::new(table.clone()) as Arc<dyn WrappingObjectStore>),
        ..Default::default()
    };
    with_query_io_probes(probes, async {
        let generation = generation(uri, route, true)?;
        let db = tokio::time::timeout(
            file_ceiling(bound, &case),
            Omnigraph::open_with_storage(uri, generation.storage.clone()),
        )
        .await
        .map_err(|_| failure("whole-file timeout during open"))?
        .map_err(failure)?;
        let merge_probes = MergeWriteProbes::default();
        let session = case_session(db, &case).map_err(failure)?;
        let host = BenchHost {
            signals: Mutex::new(signals),
            selected: bound.plan.definition.workload.measured_step.ordinal,
            kinds: case
                .steps()
                .into_iter()
                .map(|s| (s.ordinal, s.kind))
                .collect(),
            expected_reads: bound.plan.cache_condition.iterations,
            attribution: bound.plan.definition.protocol.attribution,
            block: bound.plan.block,
            sweep: bound.plan.queries.sweep.clone(),
            sessions: Vec::new(),
            state: Mutex::new(HostState::new(Some(LocalInstrumentation {
                root: root.into(),
                uri: uri.into(),
                route: route.clone(),
                metadata: metadata.clone(),
                generation,
                baseline: None,
                manifest,
                table,
                merge_probes: merge_probes.clone(),
            }))),
        };
        let executed = execute_steps(
            &case,
            Path::new(&bound.plan.queries.stem),
            false,
            session,
            uri,
            None,
            &host,
            &host,
        );
        let executed = if host.kinds[&host.selected] == StepKind::BranchMerge
            && host.attribution == crate::case::Attribution::PerPhase
        {
            with_merge_write_probes(merge_probes, executed).boxed()
        } else {
            executed
        };
        let result = tokio::time::timeout(
            file_ceiling(bound, &case).saturating_sub(whole_file_started.elapsed()),
            executed,
        )
        .await
        .unwrap_or_else(|_| Err(whole_file_stop(&host)));

        finish_execution(
            &host,
            result.map(|_| ()),
            bound,
            repetition,
            &PreparationProofV2::Embedded {
                physical_digest: input.clone(),
                metadata_digest: metadata.clone(),
            },
        )
    })
    .await
}

pub(crate) async fn execute_served_rep_signaled<S: MeasurementSignals + Send>(
    repetition: u32,
    bound: &BoundGqt,
    input: &ServedInput,
    signals: &mut S,
) -> RunnerResult<GqtRepObservation> {
    bound.revalidate().map_err(failure)?;
    input.validate(bound).map_err(failure)?;
    if bound.identity.environment.target != Target::Server {
        return Err(failure("served input requires a server point"));
    }
    let case = with_client_timeout(bound.plan.queries.parse().map_err(failure)?, bound);
    let host = BenchHost {
        signals: Mutex::new(signals),
        selected: bound.plan.definition.workload.measured_step.ordinal,
        kinds: case
            .steps()
            .into_iter()
            .map(|s| (s.ordinal, s.kind))
            .collect(),
        expected_reads: bound.plan.cache_condition.iterations,
        attribution: bound.plan.definition.protocol.attribution,
        block: None,
        sweep: BTreeMap::new(),
        sessions: Vec::new(),
        state: Mutex::new(HostState::new(None)),
    };
    let result = tokio::time::timeout(
        file_ceiling(bound, &case),
        omnigraph_gqt_core::execute_measured_served(
            &case,
            &input.target,
            &host,
            &host,
            bound.plan.definition.workload.measured_step.ordinal,
        ),
    )
    .await
    .unwrap_or_else(|_| Err(whole_file_stop(&host)))
    .map_err(|message| crate::gqt_served::redact_error(message, input.target.token.as_deref()));
    let proof = PreparationProofV2::Served {
        server_receipt_sha256: input.receipt.digest().map_err(failure)?,
    };
    finish_execution(&host, result, bound, repetition, &proof)
}

/// One repetition against the server the parent started for it on a clone
/// root over the frozen cluster root: the workload alone, its measured block
/// one client per session; the graph is the frozen root's, loaded once at
/// its build.
pub(crate) async fn execute_owned_server_rep_signaled<S: MeasurementSignals + Send>(
    repetition: u32,
    bound: &BoundGqt,
    input: &OwnedServerInput,
    signals: &mut S,
) -> RunnerResult<GqtRepObservation> {
    bound.revalidate().map_err(failure)?;
    if bound.identity.environment.target != Target::Server
        || bound.plan.definition.protocol.reset != ResetMode::Clone
    {
        return Err(failure(
            "an owned server input requires a server point under reset: clone",
        ));
    }
    let redact = |message: String| {
        input.tokens().fold(message, |message, token| {
            crate::gqt_served::redact_error(message, Some(token))
        })
    };
    let case = with_client_timeout(bound.plan.queries.parse().map_err(failure)?, bound);
    let selected = bound.plan.definition.workload.measured_step.ordinal;
    let host = BenchHost {
        signals: Mutex::new(signals),
        selected,
        kinds: case
            .steps()
            .into_iter()
            .map(|s| (s.ordinal, s.kind))
            .collect(),
        expected_reads: bound.plan.cache_condition.iterations,
        attribution: bound.plan.definition.protocol.attribution,
        block: bound.plan.block,
        sweep: bound.plan.queries.sweep.clone(),
        sessions: input
            .session_tokens
            .iter()
            .map(|token| ServerTarget {
                token: Some(token.clone()),
                ..input.target.clone()
            })
            .collect(),
        state: Mutex::new(HostState::new(None)),
    };
    let result = tokio::time::timeout(
        file_ceiling(bound, &case),
        omnigraph_gqt_core::execute_measured_served(&case, &input.target, &host, &host, selected),
    )
    .await
    .unwrap_or_else(|_| Err(whole_file_stop(&host)))
    .map_err(redact);
    let proof = PreparationProofV2::OwnedServer {
        server_sha256: input.server_sha256.clone(),
    };
    finish_execution(&host, result, bound, repetition, &proof)
}

/// One measured step may run as several children (a generated load, one per
/// batch): their documents sum per plane.
fn sum_logical_calls(
    a: LogicalStoreCallObservation,
    b: LogicalStoreCallObservation,
) -> LogicalStoreCallObservation {
    fn plane(
        a: omnigraph::instrumentation::LogicalCallCounts,
        b: omnigraph::instrumentation::LogicalCallCounts,
    ) -> omnigraph::instrumentation::LogicalCallCounts {
        omnigraph::instrumentation::LogicalCallCounts {
            get: a.get.saturating_add(b.get),
            put: a.put.saturating_add(b.put),
            put_part: a.put_part.saturating_add(b.put_part),
            head: a.head.saturating_add(b.head),
            list: a.list.saturating_add(b.list),
            delete: a.delete.saturating_add(b.delete),
            copy: a.copy.saturating_add(b.copy),
            rename: a.rename.saturating_add(b.rename),
            multipart_complete: a.multipart_complete.saturating_add(b.multipart_complete),
            multipart_abort: a.multipart_abort.saturating_add(b.multipart_abort),
        }
    }
    LogicalStoreCallObservation {
        manifest: plane(a.manifest, b.manifest),
        table: plane(a.table, b.table),
        physical_attempts_observed: a.physical_attempts_observed || b.physical_attempts_observed,
    }
}

/// The measured child's `--stats` document as the sample's logical store
/// calls (its two Lance planes) and its peak resident set.
fn process_stats(
    stats: &serde_json::Value,
) -> Result<(LogicalStoreCallObservation, Option<u64>), String> {
    #[derive(Deserialize)]
    struct Planes {
        manifest: omnigraph::instrumentation::LogicalCallCounts,
        table: omnigraph::instrumentation::LogicalCallCounts,
    }
    #[derive(Deserialize)]
    struct Stats {
        storage: Planes,
        peak_rss_bytes: Option<u64>,
    }
    let stats: Stats = serde_json::from_value(stats.clone()).map_err(|e| {
        format!("the measured step's --stats document has an unexpected shape: {e}")
    })?;
    Ok((
        LogicalStoreCallObservation {
            manifest: stats.storage.manifest,
            table: stats.storage.table,
            physical_attempts_observed: false,
        },
        stats.peak_rss_bytes,
    ))
}

/// The names a `--store` run's child processes inherit from the run: what
/// the object-store client, Lance and the locale read; everything else is
/// cleared so the product sees one declared environment.
pub const CHILD_ENVIRONMENT: [&str; 25] = [
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_ENDPOINT",
    "AWS_ENDPOINT_URL",
    "AWS_ENDPOINT_URL_S3",
    "AWS_ALLOW_HTTP",
    "AWS_S3_FORCE_PATH_STYLE",
    "AWS_PROFILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_CONFIG_FILE",
    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST",
    "LANCE_MEM_POOL_SIZE",
    "LC_ALL",
    "LANG",
    "PATH",
    "HOME",
];

pub(crate) fn child_environment() -> Vec<(String, String)> {
    CHILD_ENVIRONMENT
        .iter()
        .filter_map(|name| {
            std::env::var(name)
                .ok()
                .map(|value| (name.to_string(), value))
        })
        .collect()
}

/// One `--store` repetition: the product's `omnigraph` once per step over
/// the clone the parent handed out, judged like the served route, its
/// measured child's `--stats` document the sample's counts and memory.
pub(crate) async fn execute_clone_rep_signaled<S: MeasurementSignals + Send>(
    repetition: u32,
    bound: &BoundGqt,
    input: &CloneInput,
    scratch: &Path,
    signals: &mut S,
) -> RunnerResult<GqtRepObservation> {
    bound.revalidate().map_err(failure)?;
    if bound.identity.environment.target != Target::Engine
        || bound.plan.definition.protocol.reset != ResetMode::Clone
    {
        return Err(failure(
            "clone input requires an embedded point under the clone reset level",
        ));
    }
    let digest = sha256_file(&input.product)?;
    if digest != input.product_sha256 {
        return Err(RunnerError::new(
            "worker_identity_mismatch",
            format!(
                "product binary {} has digest {digest}, the run attested {}",
                input.product.display(),
                input.product_sha256
            ),
        ));
    }
    let case = with_client_timeout(bound.plan.queries.parse().map_err(failure)?, bound);
    let host = BenchHost {
        signals: Mutex::new(signals),
        selected: bound.plan.definition.workload.measured_step.ordinal,
        kinds: case
            .steps()
            .into_iter()
            .map(|s| (s.ordinal, s.kind))
            .collect(),
        expected_reads: bound.plan.cache_condition.iterations,
        attribution: bound.plan.definition.protocol.attribution,
        block: None,
        sweep: BTreeMap::new(),
        sessions: Vec::new(),
        state: Mutex::new(HostState::new(None)),
    };
    let mut environment = input.environment.clone();
    environment.push((
        "TMPDIR".to_string(),
        scratch
            .to_str()
            .ok_or_else(|| failure("non-UTF8 worker scratch path"))?
            .to_string(),
    ));
    let target = omnigraph_gqt_core::ProcessTarget {
        executable: input.product.clone(),
        target: input.clone.uri.clone(),
        base: input.base_root_uri.clone(),
        scratch: scratch.to_path_buf(),
        environment,
    };
    let result = tokio::time::timeout(
        file_ceiling(bound, &case),
        omnigraph_gqt_core::execute_measured_process(
            &case,
            &target,
            &host,
            &host,
            bound.plan.definition.workload.measured_step.ordinal,
        ),
    )
    .await
    .unwrap_or_else(|_| Err(whole_file_stop(&host)));
    let proof = PreparationProofV2::Clone {
        base_manifest_sha256: input.base_manifest_sha256.clone(),
    };
    finish_execution(&host, result, bound, repetition, &proof)
}

fn sha256_file(path: &Path) -> RunnerResult<String> {
    use sha2::Digest as _;
    let bytes = std::fs::read(path).map_err(|e| {
        RunnerError::new(
            "product_binary_unreadable",
            format!("{}: {e}", path.display()),
        )
    })?;
    Ok(format!("{:x}", sha2::Sha256::digest(bytes)))
}

/// The worker's own stop when the file runs past its ceiling.
pub(crate) const WHOLE_FILE_TIMEOUT: &str = "queries whole-file timeout exceeded";

/// The code the worker's whole-file stop reports during the measured step: a
/// backstop under the supervisor's deadline, which holds the step to the budget.
pub(crate) const BUDGET_EXCEEDED: &str = "gqt_budget_exceeded";

/// The measured step's ceiling as the supervisor holds it: the plan's budget in
/// whole seconds, past a block's declared run.
fn supervised_step(bound: &BoundGqt, case: &Case) -> Duration {
    let budget = bound.plan.definition.protocol.deadline_seconds.map_or(
        Duration::from_millis(case.runner.timeout_ms),
        Duration::from_secs,
    );
    bound.plan.past_declared_run(budget)
}

/// The worker's ceiling over the whole file (`gqt_supervisor::whole_file_ceiling`):
/// the budget bounds the measured step alone, and a store open or a
/// verification read is never charged to it.
fn file_ceiling(bound: &BoundGqt, case: &Case) -> Duration {
    whole_file_ceiling(supervised_step(bound, case))
}

/// The case with a GQT client's per-request timeout set to the ceiling of a
/// phase outside the step, never the budget: a request past the budget then
/// ends on the supervisor's deadline, a not-finished row, not on the client.
fn with_client_timeout(mut case: Case, bound: &BoundGqt) -> Case {
    let ceiling = outside_the_step(supervised_step(bound, &case));
    case.runner.timeout_ms = u64::try_from(ceiling.as_millis()).unwrap_or(u64::MAX);
    case
}

/// The whole-file timer fired: the stop is marked on the host's state, typed,
/// and the message is what the step's error carries.
fn whole_file_stop<S>(host: &BenchHost<'_, S>) -> String {
    host.state.lock().unwrap().budget_stop = true;
    WHOLE_FILE_TIMEOUT.to_owned()
}

fn finish_execution<S: MeasurementSignals + Send>(
    host: &BenchHost<'_, S>,
    result: Result<(), String>,
    bound: &BoundGqt,
    repetition: u32,
    proof: &PreparationProofV2,
) -> RunnerResult<GqtRepObservation> {
    let mut state = host.state.lock().unwrap();
    let error = state.error.take().or_else(|| {
        result.err().map(|message| {
            let code = if state.budget_stop && state.ready && !state.settled {
                BUDGET_EXCEEDED
            } else {
                stage_code(&state)
            };
            RunnerError::new(code, message)
        })
    });
    let Some(elapsed_us) = state.elapsed else {
        return Err(error.unwrap_or_else(|| failure("selected operation never executed")));
    };
    let (physical, receipt, base, server) = match proof {
        PreparationProofV2::Embedded {
            physical_digest, ..
        } => (
            Some(physical_digest.digest_sha256.clone()),
            None,
            None,
            None,
        ),
        PreparationProofV2::Served {
            server_receipt_sha256,
        } => (None, Some(server_receipt_sha256.clone()), None, None),
        PreparationProofV2::Clone {
            base_manifest_sha256,
        } => (None, None, Some(base_manifest_sha256.clone()), None),
        PreparationProofV2::OwnedServer { server_sha256 } => {
            (None, None, None, Some(server_sha256.clone()))
        }
    };
    let mut sample = GqtRepObservation {
        repetition,
        input_physical_digest_sha256: physical,
        elapsed_us,
        peak_rss_bytes: state.engine_rss.take(),
        outcome: if error.is_some() {
            "verification-failed"
        } else {
            "expectations-passed"
        }
        .into(),
        logical_store_calls: state.logical.take(),
        control_store_calls: state.control.take(),
        steps: std::mem::take(&mut state.steps),
        merge: state.merge.take(),
        verification: GqtVerification {
            selected_assertion_passed: state.selected_assertion,
            assertions_passed: state.assertions,
            following_assertions: state.following,
        },
        server_receipt_sha256: receipt,
        client_peak_rss_bytes: None,
        base_manifest_sha256: base,
        server_executable_sha256: server,
        repetition_phases: None,
        page_cache: None,
        concurrent: state.concurrent.take(),
    };
    if let Some(error) = error {
        return Err(if state.settled {
            error.with_gqt_settled_sample(sample)
        } else {
            error
        });
    }
    if let Err(error) = validate_sample(&sample, bound, repetition, proof, elapsed_us, false) {
        sample.outcome = "verification-failed".into();
        return Err(
            RunnerError::new("gqt_verification_failed", error.to_string())
                .with_gqt_settled_sample(sample),
        );
    }
    Ok(sample)
}
pub(crate) fn validate_sample(
    sample: &GqtRepObservation,
    bound: &BoundGqt,
    repetition: u32,
    input: &PreparationProofV2,
    elapsed: u64,
    parent: bool,
) -> RunnerResult<()> {
    validate_evidence(sample, bound, repetition, input, elapsed, parent, false)
}
pub(crate) fn validate_failed_sample(
    sample: &GqtRepObservation,
    bound: &BoundGqt,
    repetition: u32,
    input: &PreparationProofV2,
    elapsed: u64,
) -> RunnerResult<()> {
    validate_evidence(sample, bound, repetition, input, elapsed, false, true)
}
fn validate_evidence(
    sample: &GqtRepObservation,
    bound: &BoundGqt,
    repetition: u32,
    input: &PreparationProofV2,
    elapsed: u64,
    parent: bool,
    failed: bool,
) -> RunnerResult<()> {
    let reset = bound.plan.definition.protocol.reset;
    let paired = match (input, bound.identity.environment.target) {
        (PreparationProofV2::Embedded { .. }, Target::Engine) => reset != ResetMode::Clone,
        (PreparationProofV2::Clone { .. }, Target::Engine) => reset == ResetMode::Clone,
        (PreparationProofV2::Served { .. }, Target::Server) => reset == ResetMode::None,
        (PreparationProofV2::OwnedServer { .. }, Target::Server) => reset == ResetMode::Clone,
        _ => false,
    };
    if !paired {
        return Err(failure("sample proof target mismatch"));
    }
    let selected = bound.plan.definition.workload.measured_step.ordinal;
    let receipts: Vec<_> = sample
        .steps
        .iter()
        .filter(|s| s.ordinal == selected)
        .collect();
    if sample.repetition != repetition
        || sample.elapsed_us != elapsed
        || sample.outcome
            != if failed {
                "verification-failed"
            } else {
                "expectations-passed"
            }
        || receipts.len() != 1
        || receipts[0].elapsed_us != elapsed
        || receipts[0].occurrence != 1
        || (!failed
            && (!sample.verification.selected_assertion_passed
                || sample.verification.following_assertions == 0
                || sample.verification.assertions_passed < 2))
        || !sample_evidence_matches(sample, input, parent)
    {
        return Err(failure(
            "GQT sample evidence disagrees with the admitted operation",
        ));
    }
    let case = bound.plan.queries.parse().map_err(failure)?;
    let kinds: BTreeMap<_, _> = case
        .steps()
        .into_iter()
        .map(|s| (s.ordinal, s.kind))
        .collect();
    match (&sample.concurrent, bound.plan.block, case.measured_block()) {
        (None, None, _) => {}
        (None, Some(_), _) if failed => {}
        (Some(observed), Some(run), Some(step)) => crate::driver::validate(
            observed,
            step,
            run,
            &bound.plan.queries.sweep,
            sample.elapsed_us,
        )
        .map_err(failure)?,
        _ => {
            return Err(failure(
                "a block observation belongs to a sample whose measured step is the block, and to no other",
            ));
        }
    }
    if let (Some(logical), Some(control)) =
        (&sample.logical_store_calls, &sample.control_store_calls)
    {
        crate::record::validate_call_totals(
            repetition as usize,
            logical.manifest,
            logical.table,
            control,
        )
        .map_err(failure)?;
    }
    validate_merge_evidence(
        sample.merge.as_ref(),
        kinds[&selected],
        bound.plan.definition.protocol.attribution,
    )
    .map_err(failure)?;
    validate_receipt_treatment(&sample.steps, selected, &bound.identity.cache_condition)
        .map_err(failure)?;
    let mut occurrences = BTreeMap::new();
    if sample.steps.len() > crate::gqt_case::MAX_EXPANDED_STEPS {
        return Err(failure("too many operation receipts"));
    }
    for step in &sample.steps {
        if kinds
            .get(&step.ordinal)
            .is_none_or(|kind| GqtOperationKind::from(*kind) != step.kind)
        {
            return Err(failure("unknown receipt ordinal"));
        }
        let n = occurrences.entry(step.ordinal).or_insert(0);
        *n += 1;
        if *n != step.occurrence {
            return Err(failure("receipt occurrence sequence mismatch"));
        }
    }
    Ok(())
}

pub(crate) fn sample_evidence_matches(
    sample: &GqtRepObservation,
    input: &PreparationProofV2,
    parent: bool,
) -> bool {
    let rss_matches = |rss: Option<u64>| {
        if parent {
            rss.is_some_and(|n| n > 0)
        } else {
            rss.is_none()
        }
    };
    if sample.repetition_phases.is_some()
        && !(parent && matches!(input, PreparationProofV2::Clone { .. }))
    {
        return false;
    }
    if sample.page_cache.is_some()
        && !(parent
            && matches!(
                input,
                PreparationProofV2::Embedded { .. } | PreparationProofV2::Clone { .. }
            ))
    {
        return false;
    }
    match input {
        PreparationProofV2::Embedded {
            physical_digest, ..
        } => {
            sample.input_physical_digest_sha256.as_ref() == Some(&physical_digest.digest_sha256)
                && sample
                    .logical_store_calls
                    .as_ref()
                    .is_some_and(|c| !c.physical_attempts_observed)
                && sample.control_store_calls.is_some()
                && sample.server_receipt_sha256.is_none()
                && sample.base_manifest_sha256.is_none()
                && sample.server_executable_sha256.is_none()
                && sample.client_peak_rss_bytes.is_none()
                && rss_matches(sample.peak_rss_bytes)
        }
        PreparationProofV2::Served {
            server_receipt_sha256,
        } => {
            sample.server_receipt_sha256.as_ref() == Some(server_receipt_sha256)
                && sample.input_physical_digest_sha256.is_none()
                && sample.base_manifest_sha256.is_none()
                && sample.server_executable_sha256.is_none()
                && sample.logical_store_calls.is_none()
                && sample.control_store_calls.is_none()
                && sample.peak_rss_bytes.is_none()
                && sample.merge.is_none()
                && rss_matches(sample.client_peak_rss_bytes)
                && sample.steps.iter().all(served_receipt_admitted)
        }
        PreparationProofV2::Clone {
            base_manifest_sha256,
        } => {
            sample.base_manifest_sha256.as_ref() == Some(base_manifest_sha256)
                && sample.input_physical_digest_sha256.is_none()
                && sample.server_receipt_sha256.is_none()
                && sample.server_executable_sha256.is_none()
                && sample
                    .logical_store_calls
                    .as_ref()
                    .is_some_and(|c| !c.physical_attempts_observed)
                && sample.control_store_calls.is_none()
                && sample.merge.is_none()
                && sample.peak_rss_bytes.is_some_and(|n| n > 0)
                && rss_matches(sample.client_peak_rss_bytes)
        }
        PreparationProofV2::OwnedServer { server_sha256 } => {
            sample.server_executable_sha256.as_ref() == Some(server_sha256)
                && sample.input_physical_digest_sha256.is_none()
                && sample.server_receipt_sha256.is_none()
                && sample.base_manifest_sha256.is_none()
                && sample.logical_store_calls.is_none()
                && sample.control_store_calls.is_none()
                && sample.merge.is_none()
                && sample.peak_rss_bytes.is_none_or(|n| parent && n > 0)
                && rss_matches(sample.client_peak_rss_bytes)
        }
    }
}

/// A served receipt is a read, an unpublished write (its commit advanced no
/// head), the drop of such a commit, or the no-op restart after the measured
/// step: the mirror of `gqt_case::served_step_refusal` over what actually
/// executed.
pub(crate) fn served_receipt_admitted(step: &GqtStepObservation) -> bool {
    if SERVED_READ_KINDS
        .into_iter()
        .any(|kind| GqtOperationKind::from(kind) == step.kind)
    {
        return true;
    }
    match step.kind {
        GqtOperationKind::Mutate | GqtOperationKind::BranchMerge => step.published == Some(false),
        GqtOperationKind::CommitDrop | GqtOperationKind::Restart => step.published.is_none(),
        _ => false,
    }
}

pub async fn execute_suite(
    suite: &crate::suite::ResolvedSuite,
    options: &RunOptions,
) -> RunnerResult<SuiteExecution> {
    for run in &suite.runs {
        validate_run_options(&run.case, options)?;
    }
    let mut runs = Vec::new();
    let mut identities = std::collections::BTreeSet::new();
    for run in &suite.runs {
        let executed = execute_run(run, options).await?;
        if !identities.insert(executed.point_id.clone()) {
            return Err(failure("suite contains duplicate bound point identity"));
        }
        runs.push(executed)
    }
    Ok(SuiteExecution {
        runner_output_version: 1,
        suite: suite.definition.name.clone(),
        suite_path: suite.suite_path.clone(),
        runs,
    })
}
/// Canonical bytes: manifest <=1 MiB, run identity <512 KiB, SUT <=8 KiB,
/// machine <32 KiB, backend <16 KiB and remaining bounded fields <8 KiB.
/// Each component is admitted by record validation; pretty diagnostics are excluded.
pub(crate) const GQT_RECORD_ENVELOPE_RESERVE: usize = 2 * 1024 * 1024;

pub(crate) fn sample_byte_upper_bound(plan: &PlannedGqt) -> RunnerResult<usize> {
    let case = plan.queries.parse().map_err(failure)?;
    let selected = plan.definition.workload.measured_step.ordinal;
    let selected_kind = case
        .steps()
        .into_iter()
        .find(|s| s.ordinal == selected)
        .ok_or_else(|| failure("selected operation is missing"))?
        .kind;
    let mut steps = Vec::new();
    for item in &case.items {
        let (body, times) = match item {
            omnigraph_gqt_core::Item::Step(step) => (std::slice::from_ref(step), 1),
            omnigraph_gqt_core::Item::Loop { steps, values, .. } => {
                (steps.as_slice(), values.len())
            }
        };
        let count = body
            .len()
            .checked_mul(times)
            .and_then(|n| n.checked_add(steps.len()))
            .ok_or_else(|| failure("receipt count overflow"))?;
        if count > crate::gqt_case::MAX_EXPANDED_STEPS {
            return Err(failure("receipt count exceeds admitted program bound"));
        }
        for _ in 0..times {
            for step in body {
                steps.push(GqtStepObservation {
                    ordinal: step.ordinal(),
                    occurrence: u32::MAX,
                    kind: step.operation_kind().into(),
                    elapsed_us: u64::MAX,
                    published: None,
                });
            }
        }
    }
    let counts = crate::counting::LogicalCallCounts {
        get: u64::MAX,
        put: u64::MAX,
        put_part: u64::MAX,
        head: u64::MAX,
        list: u64::MAX,
        delete: u64::MAX,
        copy: u64::MAX,
        rename: u64::MAX,
        multipart_complete: u64::MAX,
        multipart_abort: u64::MAX,
    };
    let merge = if selected_kind == StepKind::BranchMerge
        && plan.definition.protocol.attribution == crate::case::Attribution::PerPhase
    {
        let mut phases =
            crate::runner::phase_observations(MergeWriteProbes::default().merge_timing_snapshot());
        for p in &mut phases {
            p.total_us = u64::MAX;
            p.max_us = u64::MAX;
            p.interval_count = u64::MAX;
        }
        Some(GqtMergeEvidence {
            phases,
            route: crate::runner::MergeRouteObservation {
                table_walk_intervals: u64::MAX,
                stage_merge_insert_calls: u64::MAX,
                stage_merge_insert_rows: u64::MAX,
                stage_known_present_update_calls: u64::MAX,
                stage_known_present_update_rows: u64::MAX,
                stage_fenced_insert_calls: u64::MAX,
                stage_fenced_insert_rows: u64::MAX,
                strict_insert_preflight_calls: u64::MAX,
            },
        })
    } else {
        None
    };
    let sample = GqtRepObservation {
        repetition: u32::MAX,
        input_physical_digest_sha256: Some("0".repeat(64)),
        elapsed_us: u64::MAX,
        peak_rss_bytes: Some(u64::MAX),
        outcome: "expectations-passed".into(),
        logical_store_calls: Some(LogicalStoreCallObservation {
            manifest: counts,
            table: counts,
            physical_attempts_observed: false,
        }),
        control_store_calls: Some(ControlCallObservation {
            read_text: u64::MAX,
            read_text_if_exists: u64::MAX,
            read_text_versioned: u64::MAX,
            exists: u64::MAX,
            list_dir: u64::MAX,
            mutation_calls: u64::MAX,
            write_text: u64::MAX,
            delete: u64::MAX,
        }),
        server_receipt_sha256: Some("0".repeat(64)),
        client_peak_rss_bytes: Some(u64::MAX),
        base_manifest_sha256: Some("0".repeat(64)),
        server_executable_sha256: Some("0".repeat(64)),
        repetition_phases: Some(RepetitionPhases {
            clone_root_us: u64::MAX,
            worker_spawned_us: u64::MAX,
            ready_us: u64::MAX,
            begin_us: u64::MAX,
            settled_us: u64::MAX,
            complete_us: u64::MAX,
            worker_exited_us: u64::MAX,
            clone_deleted_us: u64::MAX,
        }),
        page_cache: Some(PageCacheWitnessV1 {
            resident_before_bytes: u64::MAX,
            resident_after_bytes: u64::MAX,
            files: u64::MAX,
            bytes: u64::MAX,
        }),
        steps,
        verification: GqtVerification {
            selected_assertion_passed: false,
            assertions_passed: u32::MAX,
            following_assertions: u32::MAX,
        },
        merge,
        concurrent: plan
            .block
            .zip(case.measured_block())
            .map(|(run, step)| crate::driver::upper_bound(step, run)),
    };
    serde_json::to_vec(&sample)
        .map(|v| v.len())
        .map_err(failure)
}

pub(crate) fn preflight_acquisition_budget(
    plan: &PlannedGqt,
    repetitions: u32,
) -> RunnerResult<()> {
    let sample = sample_byte_upper_bound(plan)?;
    let bytes = sample
        .checked_add(1)
        .and_then(|n| n.checked_mul(repetitions as usize))
        .and_then(|n| n.checked_add(GQT_RECORD_ENVELOPE_RESERVE))
        .ok_or_else(|| {
            RunnerError::new("gqt_record_budget_exceeded", "receipt byte bound overflow")
        })?;
    if bytes > crate::record::MAX_RECORD_BYTES {
        return Err(RunnerError::new(
            "gqt_record_budget_exceeded",
            format!(
                "{repetitions} repetitions require a worst-case canonical receipt budget of {bytes} bytes; limit is {}; reduce repetitions",
                crate::record::MAX_RECORD_BYTES
            ),
        ));
    }
    Ok(())
}

pub async fn execute_run(
    run: &crate::suite::ResolvedRun,
    options: &RunOptions,
) -> RunnerResult<RunExecution> {
    crate::runner::enforce_release_build().map_err(|mut error| {
        error.context.case_id = Some(run.case.definition.id.clone());
        error
    })?;
    crate::runner::refuse_unmodeled_runtime_overrides()?;
    let plan = run.case.clone();
    plan.revalidate().map_err(failure)?;
    validate_run_options(&plan, options)?;
    if run.repetitions == 0 || run.repetitions > crate::suite::MAX_REPETITIONS_PER_CASE {
        return Err(failure("invalid repetition count"));
    }
    preflight_acquisition_budget(&plan, run.repetitions)?;
    let run = run.clone();
    let options = options.clone();
    tokio::task::spawn_blocking(move || {
        std::thread::Builder::new()
            .name("gqt-run-owner".into())
            .stack_size(64 * 1024 * 1024)
            .spawn(move || execute_owned(run, plan, options))
            .map_err(|e| failure(e.to_string()))?
            .join()
            .map_err(|_| failure("run owner panicked"))?
    })
    .await
    .map_err(|e| failure(e.to_string()))?
}
fn execute_owned(
    run: crate::suite::ResolvedRun,
    plan: PlannedGqt,
    options: RunOptions,
) -> RunnerResult<RunExecution> {
    if let Some(input) = &options.served {
        return execute_served_owned(run, plan, &options, input);
    }
    if let Some(store) = &options.store {
        if plan.definition.environment.target == Target::Server {
            return execute_owned_server(run, plan, &options, store);
        }
        return execute_clone_owned(run, plan, &options, store);
    }
    let cache = options
        .dataset_cache
        .clone()
        .or_else(|| options.scratch_root.as_ref().map(|p| p.join("datasets")))
        .ok_or_else(|| failure("--dataset-cache or --scratch-root is required"))?;
    std::fs::create_dir_all(&cache).map_err(|e| failure(e.to_string()))?;
    let Backend::LocalFs {
        filesystem,
        storage_class,
    } = plan.definition.environment.backend
    else {
        return Err(failure("local backend required"));
    };
    let environment =
        crate::environment::verify_local_environment(&cache, filesystem, storage_class)
            .map_err(failure)?;
    let workspace = tempfile::Builder::new()
        .prefix("gqt-run-")
        .tempdir_in(&cache)
        .map_err(|e| failure(e.to_string()))?;
    let source = crate::runner::resolve_bound_worker(
        options
            .worker_executable
            .as_deref()
            .ok_or_else(|| failure("worker executable required"))?,
    )?;
    let worker = crate::runner::stage_bound_worker(source, workspace.path())?;
    crate::gqt_supervisor::preflight_plan(&plan, &cache.canonicalize().map_err(failure)?)?;
    let binding = binding(&plan.dataset, &options.fixture_bindings)?;
    let lease = crate::dataset_cache::acquire(
        &plan.dataset_build_plan().map_err(failure)?,
        &cache,
        &worker.executable,
        options.no_build,
        binding,
    )?;
    let bound = plan
        .bind(
            &lease.manifest.handoff.summary.logical_content_sha256,
            &lease.manifest.handoff.summary.algorithm,
        )
        .map_err(failure)?;
    let mut samples = Vec::new();
    let mut machine = None;
    let mut build = None;
    let evicting = plan.definition.environment.page_cache == PageCacheTreatment::Evicted;
    let acquisition = (|| -> RunnerResult<()> {
        for repetition in 1..=run.repetitions {
            let metadata = match options.local_route {
                LocalRouteKind::ReadThrough => lease.empty_active()?,
                LocalRouteKind::Direct | LocalRouteKind::ObjectStore => lease.restore()?,
            };
            let evicted = evicting
                .then(|| {
                    evict_fixture_pages(
                        repetition,
                        &[match options.local_route {
                            LocalRouteKind::ReadThrough => lease.template.as_path(),
                            LocalRouteKind::Direct | LocalRouteKind::ObjectStore => {
                                lease.active.as_path()
                            }
                        }],
                    )
                })
                .transpose();
            let page_cache = match evicted {
                Ok(page_cache) => page_cache,
                Err(mut error) => {
                    if let Err(removal) = lease.remove_active() {
                        error.message.push_str(&format!(
                            "; active root {} could not be removed: {}",
                            lease.active.display(),
                            removal.message
                        ));
                    }
                    return Err(error);
                }
            };
            let scratch = lease.root.join(format!("worker-scratch-{repetition:08}"));
            std::fs::create_dir(&scratch).map_err(|e| failure(e.to_string()))?;
            let input = crate::gqt_supervisor::SupervisionInput {
                worker_executable: Executable::at(&worker.executable),
                expected_worker_executable_sha256: worker.executable_sha256.clone(),
                expected_machine: machine.clone(),
                repetition,
                repetition_started: Instant::now(),
                case: bound.clone(),
                worker_scratch_root: scratch.clone(),
                execution: RepetitionInputV2::Embedded {
                    fixture_manifest_sha256: crate::model::typed_sha256(&lease.manifest)
                        .map_err(failure)?,
                    repetition_root: lease.active.clone(),
                    physical_digest: lease.physical().clone(),
                    metadata_digest: metadata.clone(),
                    route: options.local_route.over(&lease.template),
                },
                deadline: plan
                    .definition
                    .protocol
                    .deadline_seconds
                    .map(Duration::from_secs),
                #[cfg(test)]
                auxiliary_deadline_override: None,
            };
            match crate::gqt_supervisor::supervise_repetition(input) {
                Ok(observed) => {
                    validate_sample(
                        &observed.sample,
                        &bound,
                        repetition,
                        &PreparationProofV2::Embedded {
                            physical_digest: lease.physical().clone(),
                            metadata_digest: metadata.clone(),
                        },
                        observed.sample.elapsed_us,
                        true,
                    )?;
                    machine = Some(observed.machine);
                    build = Some(observed.worker_build);
                    let mut sample = observed.sample;
                    sample.page_cache = page_cache;
                    samples.push(sample);
                    lease.remove_active()?;
                    std::fs::remove_dir_all(&scratch).map_err(|e| failure(e.to_string()))?;
                }
                Err(mut error) => {
                    if crate::dataset_cache::contained(&error) {
                        lease.remove_active()?;
                        let _ = std::fs::remove_dir_all(&scratch);
                    } else {
                        let marker = lease.quarantine(&error.message);
                        let _ = workspace.keep();
                        if let Err(marker) = marker {
                            error.message.push_str(&format!(
                                "; quarantine marker failed: {}",
                                marker.message
                            ));
                        }
                    }
                    return Err(error);
                }
            }
        }
        if options.local_route == LocalRouteKind::ReadThrough {
            lease.verify_template_bytes()?;
        }
        lease.verify()?;
        Ok(())
    })();
    if samples.is_empty() {
        return Err(acquisition
            .err()
            .unwrap_or_else(|| failure("empty acquisition")));
    }
    let wall_clock = summarize_wall_clock(&samples);
    let execution = RunExecution {
        runner_output_version: 1,
        case_id: plan.definition.id.clone(),
        case_path: run.case_path,
        point_id: bound.point_id.clone(),
        point_name: bound.point_name.clone(),
        requested_repetitions: run.repetitions,
        bound,
        build: crate::runner::build_evidence(build.as_ref())?,
        machine: machine.ok_or_else(|| failure("no worker identity"))?,
        environment: Some(environment),
        fixture: Some(lease.manifest.clone()),
        dataset_cache_hit: Some(lease.cache_hit),
        server_receipt: None,
        base: None,
        cluster: None,
        product: None,
        observed_backend: None,
        samples,
        wall_clock,
        durable_record: false,
    };
    match acquisition {
        Ok(()) => Ok(execution),
        Err(mut error) => {
            error.context.gqt_partial_run = Some(Box::new(execution));
            Err(error)
        }
    }
}

/// The eviction before a page-cache-cold repetition with its witness; a page
/// left resident rejects the repetition before its worker starts.
fn evict_fixture_pages(repetition: u32, roots: &[&Path]) -> RunnerResult<PageCacheWitnessV1> {
    let mut witness = PageCacheWitnessV1 {
        resident_before_bytes: 0,
        resident_after_bytes: 0,
        files: 0,
        bytes: 0,
    };
    for root in roots {
        let evicted =
            crate::reset::evict_page_cache(root, TraversalLimits::default()).map_err(|error| {
                RunnerError::new(
                    "page_cache_eviction_failed",
                    format!("repetition {repetition}: {}: {error}", root.display()),
                )
            })?;
        witness.files = witness.files.saturating_add(evicted.files);
        witness.bytes = witness.bytes.saturating_add(evicted.bytes);
        witness.resident_before_bytes = witness
            .resident_before_bytes
            .saturating_add(evicted.resident_before_bytes);
        witness.resident_after_bytes = witness
            .resident_after_bytes
            .saturating_add(evicted.resident_after_bytes);
    }
    if !witness.cold() {
        let roots: Vec<String> = roots
            .iter()
            .map(|root| root.display().to_string())
            .collect();
        let PageCacheWitnessV1 {
            resident_before_bytes,
            resident_after_bytes,
            files,
            bytes,
        } = witness;
        return Err(RunnerError::new(
            "page_cache_not_evicted",
            format!(
                "repetition {repetition}: {resident_after_bytes} bytes of the {files} files ({bytes} bytes, {resident_before_bytes} resident before) under {} stayed in the page cache after they were flushed and advised out; a tree on tmpfs keeps its pages, a page another process holds mapped stays, a file this user neither owns nor can write reads as resident whatever the kernel holds, and a tree with no regular file has nothing to evict",
                roots.join(", ")
            ),
        ));
    }
    Ok(witness)
}

/// Every `--bases` location is of the store's kind, as the declared backend is.
fn bases_of_the_stores_kind(options: &RunOptions, s3: bool) -> RunnerResult<()> {
    if options
        .bases
        .iter()
        .any(|location| location.starts_with("s3://") != s3)
    {
        return Err(failure(
            "every --bases location is of the store's kind: all local paths or all s3:// prefixes, under the one declared backend",
        ));
    }
    Ok(())
}

pub fn validate_run_options(plan: &PlannedGqt, options: &RunOptions) -> RunnerResult<()> {
    plan.revalidate().map_err(failure)?;
    if plan.definition.environment.page_cache == PageCacheTreatment::Evicted {
        crate::reset::require_page_cache_eviction_platform()
            .map_err(|error| failure(format!("--page-cache-cold: {error}")))?;
    }
    match (plan.definition.environment.target, &options.served) {
        (Target::Engine, None) => {
            if options.server_product.is_some() {
                return Err(failure(
                    "--server without a URL starts the server of a server scenario; this point runs embedded",
                ));
            }
            let clone = plan.definition.protocol.reset == ResetMode::Clone;
            let s3 = matches!(plan.definition.environment.backend, Backend::S3 { .. });
            match (&options.store, clone) {
                (Some(store), true) => {
                    if options.local_route != LocalRouteKind::Direct {
                        return Err(failure(
                            "a clone-reset run reaches its base through the product binary; a local route applies to the restored-copy reset levels only",
                        ));
                    }
                    if store.starts_with("s3://") != s3 {
                        return Err(failure(
                            "an s3:// store declares an S3 backend (--backend) and a local store a local one",
                        ));
                    }
                    bases_of_the_stores_kind(options, s3)
                }
                (None, false) => {
                    if options.backend.is_some()
                        || options.product.is_some()
                        || !options.bases.is_empty()
                    {
                        return Err(failure(
                            "--backend, --product and --bases describe a --store run",
                        ));
                    }
                    Ok(())
                }
                (Some(_), false) => Err(failure(
                    "--store runs the clone reset level; this point resets another way",
                )),
                (None, true) => Err(failure("the clone reset level requires --store")),
            }
        }
        (Target::Server, None) => {
            let clone = plan.definition.protocol.reset == ResetMode::Clone;
            let Some(store) = options.store.as_deref().filter(|_| clone) else {
                return Err(failure(
                    "a server scenario runs against a provisioned server (--server=<url> with its deployment receipt) or, under reset: clone, against a server the run starts (--store with --server)",
                ));
            };
            if options.server_product.is_none() {
                return Err(failure(
                    "a server started per repetition requires --server without a URL (the build's omnigraph-server beside the product binary) or --server=<path>",
                ));
            }
            let s3 = matches!(plan.definition.environment.backend, Backend::S3 { .. });
            if store.starts_with("s3://") != s3 {
                return Err(failure(
                    "an s3:// store declares an S3 backend (--backend) and a local store a local one",
                ));
            }
            bases_of_the_stores_kind(options, s3)?;
            if options.local_route != LocalRouteKind::Direct {
                return Err(failure(
                    "a server the run starts is reached over HTTP; a local route applies to engine-target scenarios only",
                ));
            }
            Ok(())
        }
        (Target::Server, Some(input)) => {
            if options.store.is_some()
                || options.backend.is_some()
                || options.product.is_some()
                || options.server_product.is_some()
            {
                return Err(failure(
                    "served graphs are pre-provisioned; a fixture store does not apply",
                ));
            }
            if options.no_build || !options.fixture_bindings.is_empty() {
                return Err(failure(
                    "served graphs are pre-provisioned; local dataset acquisition options do not apply",
                ));
            }
            if options.local_route != LocalRouteKind::Direct {
                return Err(failure(
                    "served graphs are reached through their server; a local route applies to engine-target scenarios only",
                ));
            }
            let bound = input.receipt.bind(plan).map_err(failure)?;
            input.validate(&bound).map_err(failure)
        }
        _ => Err(failure(
            "server scenarios require exactly one matching server target and deployment receipt; embedded scenarios refuse them",
        )),
    }
}

fn execute_served_owned(
    run: crate::suite::ResolvedRun,
    plan: PlannedGqt,
    options: &RunOptions,
    input: &ServedInput,
) -> RunnerResult<RunExecution> {
    let bound = input.receipt.bind(&plan).map_err(failure)?;
    input.validate(&bound).map_err(failure)?;
    let scratch = options
        .scratch_root
        .as_ref()
        .or(options.dataset_cache.as_ref())
        .ok_or_else(|| failure("served acquisition requires a client scratch directory"))?;
    std::fs::create_dir_all(scratch).map_err(failure)?;
    let scratch = scratch.canonicalize().map_err(failure)?;
    let workspace = tempfile::Builder::new()
        .prefix("gqt-served-")
        .tempdir_in(scratch)
        .map_err(failure)?;
    let worker = crate::runner::stage_bound_worker(
        crate::runner::resolve_bound_worker(
            options
                .worker_executable
                .as_deref()
                .ok_or_else(|| failure("worker executable required"))?,
        )?,
        workspace.path(),
    )?;
    let execution_input = RepetitionInputV2::Served {
        input: Box::new(input.clone()),
    };
    let proof = execution_input.proof().map_err(failure)?;
    let mut samples = Vec::new();
    let mut machine = None;
    let mut build = None;
    let mut contained = true;
    let acquisition = (|| -> RunnerResult<()> {
        for repetition in 1..=run.repetitions {
            let worker_scratch_root = workspace
                .path()
                .join(format!("worker-scratch-{repetition:08}"));
            std::fs::create_dir(&worker_scratch_root).map_err(failure)?;
            let observed = crate::gqt_supervisor::supervise_repetition(
                crate::gqt_supervisor::SupervisionInput {
                    worker_executable: Executable::at(&worker.executable),
                    expected_worker_executable_sha256: worker.executable_sha256.clone(),
                    expected_machine: machine.clone(),
                    repetition,
                    repetition_started: Instant::now(),
                    case: bound.clone(),
                    execution: execution_input.clone(),
                    worker_scratch_root: worker_scratch_root.clone(),
                    deadline: plan
                        .definition
                        .protocol
                        .deadline_seconds
                        .map(Duration::from_secs),
                    #[cfg(test)]
                    auxiliary_deadline_override: None,
                },
            );
            match observed {
                Ok(observed) => {
                    validate_sample(
                        &observed.sample,
                        &bound,
                        repetition,
                        &proof,
                        observed.sample.elapsed_us,
                        true,
                    )?;
                    machine = Some(observed.machine);
                    build = Some(observed.worker_build);
                    samples.push(observed.sample);
                    std::fs::remove_dir_all(worker_scratch_root).map_err(failure)?;
                }
                Err(mut error) => {
                    contained = crate::dataset_cache::contained(&error);
                    if !contained {
                        if let Err(marker) = crate::dataset_cache::quarantine_directory(
                            workspace.path(),
                            &error.message,
                        ) {
                            error.message.push_str(&format!(
                                "; quarantine marker failed: {}",
                                marker.message
                            ));
                        }
                    }
                    return Err(error);
                }
            }
        }
        Ok(())
    })();
    if !contained {
        let _ = workspace.keep();
    }
    if samples.is_empty() {
        return Err(acquisition
            .err()
            .unwrap_or_else(|| failure("empty acquisition")));
    }
    let wall_clock = summarize_wall_clock(&samples);
    let execution = RunExecution {
        runner_output_version: 1,
        case_id: plan.definition.id.clone(),
        case_path: run.case_path,
        point_id: bound.point_id.clone(),
        point_name: bound.point_name.clone(),
        requested_repetitions: run.repetitions,
        bound,
        build: crate::runner::build_evidence(build.as_ref())?,
        machine: machine.ok_or_else(|| failure("no client identity"))?,
        environment: None,
        fixture: None,
        dataset_cache_hit: None,
        server_receipt: Some(input.receipt.clone()),
        base: None,
        cluster: None,
        product: None,
        observed_backend: None,
        samples,
        wall_clock,
        durable_record: false,
    };
    match acquisition {
        Ok(()) => Ok(execution),
        Err(mut error) => {
            error.context.gqt_partial_run = Some(Box::new(execution));
            Err(error)
        }
    }
}

/// The product binary of a `--store` run (`--product`, else `omnigraph`
/// beside the worker executable), inspected once so the record names what it
/// measured and a binary writing another storage format is refused.
pub(crate) fn resolve_product(
    options: &RunOptions,
    environment: &[(String, String)],
) -> RunnerResult<ProductBinary> {
    let path = match &options.product {
        Some(path) => path.clone(),
        None => options
            .worker_executable
            .as_deref()
            .and_then(Path::parent)
            .map(|directory| directory.join("omnigraph"))
            .ok_or_else(|| {
                failure("--product or a worker executable with a directory is required")
            })?,
    };
    let product = inspect_product(&path, options.product_commit.clone(), environment)?;
    match &options.server_product {
        Some(server) => product.with_server(server),
        None => Ok(product),
    }
}

/// How long a product's `version --json` may take before the binary is
/// unreadable.
const PRODUCT_VERSION_DEADLINE: Duration = Duration::from_secs(30);

/// `Command::output` with a deadline: the child is killed when it outlives
/// it, and the error names the deadline.
pub(crate) fn output_within(
    mut command: std::process::Command,
    deadline: Duration,
) -> std::io::Result<std::process::Output> {
    let mut child = command
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    let started = Instant::now();
    while child.try_wait()?.is_none() {
        if started.elapsed() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("did not exit within {} s", deadline.as_secs()),
            ));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    child.wait_with_output()
}

/// What a product binary says of itself: `version --json` once, the file's
/// digest, a refusal when it writes a storage format the store's bases (built
/// by this harness) are not in, and a refusal when the commit it was built
/// from is not the one the run names; a binary that names no commit (a
/// development build) is admitted under any ref.
pub fn inspect_product(
    path: &Path,
    requested_commit: Option<String>,
    environment: &[(String, String)],
) -> RunnerResult<ProductBinary> {
    if let Some(commit) = &requested_commit
        && !crate::record::valid_lower_hex(commit, &[40, 64])
    {
        return Err(failure(format!(
            "`{commit}` is not a full lowercase commit sha"
        )));
    }
    let path = std::fs::canonicalize(path).map_err(|e| {
        RunnerError::new(
            "product_binary_unreadable",
            format!("{}: {e}", path.display()),
        )
    })?;
    let executable_sha256 = sha256_file(&path)?;
    let mut command = std::process::Command::new(&path);
    command
        .args(["version", "--json"])
        .env_clear()
        .envs(environment.iter().map(|(k, v)| (k, v)));
    let output = output_within(command, PRODUCT_VERSION_DEADLINE).map_err(|e| {
        RunnerError::new(
            "product_binary_unreadable",
            format!("could not run `{} version --json`: {e}", path.display()),
        )
    })?;
    if !output.status.success() {
        return Err(RunnerError::new(
            "product_binary_unreadable",
            format!(
                "`{} version --json` exited {}; stderr: {}",
                path.display(),
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ),
        ));
    }
    #[derive(Deserialize)]
    struct InternalSchema {
        writes: u32,
    }
    #[derive(Deserialize)]
    struct Version {
        version: String,
        commit: Option<String>,
        http_contract: String,
        internal_schema: InternalSchema,
    }
    let version: Version = serde_json::from_slice(&output.stdout).map_err(|e| {
        RunnerError::new(
            "product_binary_unreadable",
            format!(
                "`{} version --json` exited {} without a version document: {e}; stderr: {}",
                path.display(),
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ),
        )
    })?;
    let expected = StorageFormatV1::current().internal_schema_version;
    if version.internal_schema.writes != expected {
        return Err(RunnerError::new(
            "product_schema_mismatch",
            format!(
                "{} writes internal schema v{}; the store's bases are built by this harness at v{expected}",
                path.display(),
                version.internal_schema.writes
            ),
        ));
    }
    if let (Some(requested), Some(built)) = (&requested_commit, &version.commit)
        && requested != built
    {
        return Err(RunnerError::new(
            "product_commit_mismatch",
            format!(
                "{} says it was built from {built}; the run names {requested}",
                path.display()
            ),
        ));
    }
    Ok(ProductBinary {
        path,
        package_version: version.version,
        http_contract: version.http_contract,
        internal_schema_writes: version.internal_schema.writes,
        executable_sha256,
        source_commit: version.commit,
        requested_commit,
        server: None,
    })
}

/// The environment a `--store` run's children and the product's `version`
/// call inherit from this process.
pub fn product_environment() -> Vec<(String, String)> {
    child_environment()
}

/// The backend evidence of a `--store` run: a local store is probed for the
/// declared filesystem and storage class, an object store carries the run's
/// declaration, marked `declared`.
pub(crate) fn store_evidence(
    backend: &Backend,
    location: &StoreLocation,
) -> RunnerResult<(
    Option<crate::environment::LocalEnvironmentEvidence>,
    Option<ObservedBackendV1>,
)> {
    match (backend, location) {
        (
            Backend::LocalFs {
                filesystem,
                storage_class,
            },
            StoreLocation::Local { path },
        ) => Ok((
            Some(
                crate::environment::verify_local_environment(path, *filesystem, *storage_class)
                    .map_err(failure)?,
            ),
            None,
        )),
        (
            Backend::S3 {
                implementation,
                implementation_version,
                region,
                storage_class,
                versioning,
                image_digest,
            },
            StoreLocation::S3 { .. },
        ) => Ok((
            None,
            Some(ObservedBackendV1::S3 {
                implementation: *implementation,
                implementation_version: implementation_version.clone(),
                region: region.clone(),
                storage_class: storage_class.clone(),
                versioning: *versioning,
                image_digest: image_digest.clone(),
                probe: "declared".into(),
            }),
        )),
        _ => Err(failure(
            "the store's kind and the point's declared backend disagree",
        )),
    }
}

/// A `--store` run: the point's frozen base acquired from the store (built
/// there when absent), then one empty clone per repetition handed to a worker
/// that drives the product binary over it and deleted once its sample holds.
fn execute_clone_owned(
    run: crate::suite::ResolvedRun,
    plan: PlannedGqt,
    options: &RunOptions,
    store_text: &str,
) -> RunnerResult<RunExecution> {
    if plan.definition.protocol.reset != ResetMode::Clone {
        return Err(failure("--store runs the clone reset level only"));
    }
    let scratch = options
        .scratch_root
        .as_ref()
        .or(options.dataset_cache.as_ref())
        .ok_or_else(|| failure("a clone-reset run requires a scratch directory"))?;
    std::fs::create_dir_all(scratch).map_err(failure)?;
    let scratch = scratch.canonicalize().map_err(failure)?;
    let workspace = tempfile::Builder::new()
        .prefix("gqt-clone-")
        .tempdir_in(scratch)
        .map_err(failure)?;
    let worker = crate::runner::stage_bound_worker(
        crate::runner::resolve_bound_worker(
            options
                .worker_executable
                .as_deref()
                .ok_or_else(|| failure("worker executable required"))?,
        )?,
        workspace.path(),
    )?;
    let stores = RunStores::open(store_text, &options.bases, options.content_verified.clone())?;
    let store = stores.store();
    let (environment, observed_backend) =
        store_evidence(&plan.definition.environment.backend, store.location())?;
    let child_environment = child_environment();
    let product = resolve_product(options, &child_environment)?;
    let binding = binding(&plan.dataset, &options.fixture_bindings)?;
    let build_plan = plan.dataset_build_plan().map_err(failure)?;
    let base = block_on_own_thread(stores.acquire_base(
        &build_plan,
        workspace.path(),
        binding,
        options.no_build,
    ))??;
    if let (
        Backend::LocalFs {
            filesystem,
            storage_class,
        },
        StoreLocation::Local { path },
    ) = (
        &plan.definition.environment.backend,
        stores.home_of(&base)?.location(),
    ) {
        crate::environment::verify_local_environment(path, *filesystem, *storage_class)
            .map_err(failure)?;
    }
    let base_manifest_sha256 = crate::model::typed_sha256(&base.manifest).map_err(failure)?;
    let bound = plan
        .bind(
            &base.manifest.summary.logical_content_sha256,
            &base.manifest.summary.algorithm,
        )
        .map_err(failure)?;
    let run_id = ulid::Ulid::new().to_string();
    let mut samples = Vec::new();
    let mut machine = None;
    let mut build = None;
    let mut contained = true;
    let evicting = plan.definition.environment.page_cache == PageCacheTreatment::Evicted;
    let acquisition = (|| -> RunnerResult<()> {
        for repetition in 1..=run.repetitions {
            let repetition_started = Instant::now();
            let clone = block_on_own_thread(store.empty_clone(&run_id, repetition))??;
            let evicted = evicting
                .then(|| {
                    evict_fixture_pages(
                        repetition,
                        &[Path::new(&base.root_uri), Path::new(&clone.uri)],
                    )
                })
                .transpose();
            let page_cache = match evicted {
                Ok(page_cache) => page_cache,
                Err(mut error) => {
                    if let Err(removal) =
                        block_on_own_thread(store.delete_clone(&clone)).and_then(|inner| inner)
                    {
                        error.message.push_str(&format!(
                            "; clone {} could not be removed: {}",
                            clone.uri, removal.message
                        ));
                    }
                    return Err(error);
                }
            };
            let clone_root_us = crate::gqt_supervisor::duration_us(repetition_started.elapsed());
            let worker_scratch_root = workspace
                .path()
                .join(format!("worker-scratch-{repetition:08}"));
            std::fs::create_dir(&worker_scratch_root).map_err(failure)?;
            let execution = RepetitionInputV2::Clone {
                input: Box::new(CloneInput {
                    store_uri: store.uri(),
                    base_root_uri: base.root_uri.clone(),
                    base_manifest_sha256: base_manifest_sha256.clone(),
                    clone: clone.clone(),
                    product: product.path.clone(),
                    product_sha256: product.executable_sha256.clone(),
                    environment: child_environment.clone(),
                }),
            };
            let proof = execution.proof().map_err(failure)?;
            let observed = crate::gqt_supervisor::supervise_repetition(
                crate::gqt_supervisor::SupervisionInput {
                    worker_executable: Executable::at(&worker.executable),
                    expected_worker_executable_sha256: worker.executable_sha256.clone(),
                    expected_machine: machine.clone(),
                    repetition,
                    repetition_started,
                    case: bound.clone(),
                    execution,
                    worker_scratch_root: worker_scratch_root.clone(),
                    deadline: plan
                        .definition
                        .protocol
                        .deadline_seconds
                        .map(Duration::from_secs),
                    #[cfg(test)]
                    auxiliary_deadline_override: None,
                },
            );
            match observed {
                Ok(observed) => {
                    validate_sample(
                        &observed.sample,
                        &bound,
                        repetition,
                        &proof,
                        observed.sample.elapsed_us,
                        true,
                    )?;
                    machine = Some(observed.machine);
                    build = Some(observed.worker_build);
                    let supervised = observed.phases;
                    let mut sample = observed.sample;
                    sample.page_cache = page_cache;
                    samples.push(sample);
                    std::fs::remove_dir_all(worker_scratch_root).map_err(failure)?;
                    block_on_own_thread(store.delete_clone(&clone))??;
                    if let Some(sample) = samples.last_mut() {
                        sample.repetition_phases = Some(RepetitionPhases {
                            clone_root_us,
                            worker_spawned_us: supervised.worker_spawned_us,
                            ready_us: supervised.ready_us,
                            begin_us: supervised.begin_us,
                            settled_us: supervised.settled_us,
                            complete_us: supervised.complete_us,
                            worker_exited_us: supervised.worker_exited_us,
                            clone_deleted_us: crate::gqt_supervisor::duration_us(
                                repetition_started.elapsed(),
                            ),
                        });
                    }
                }
                Err(mut error) => {
                    contained = crate::dataset_cache::contained(&error);
                    if contained {
                        if let Err(removal) =
                            block_on_own_thread(store.delete_clone(&clone)).and_then(|inner| inner)
                        {
                            error.message.push_str(&format!(
                                "; clone {} could not be removed: {}",
                                clone.uri, removal.message
                            ));
                        }
                    } else {
                        if let Err(marker) = crate::dataset_cache::quarantine_directory(
                            workspace.path(),
                            &error.message,
                        ) {
                            error.message.push_str(&format!(
                                "; quarantine marker failed: {}",
                                marker.message
                            ));
                        }
                        error
                            .message
                            .push_str(&format!("; clone {} is left for inspection", clone.uri));
                    }
                    return Err(error);
                }
            }
        }
        block_on_own_thread(stores.verify_base_once(&base))??;
        Ok(())
    })();
    if !contained {
        let _ = workspace.keep();
    }
    if samples.is_empty() {
        return Err(acquisition
            .err()
            .unwrap_or_else(|| failure("empty acquisition")));
    }
    let wall_clock = summarize_wall_clock(&samples);
    let execution = RunExecution {
        runner_output_version: 1,
        case_id: plan.definition.id.clone(),
        case_path: run.case_path,
        point_id: bound.point_id.clone(),
        point_name: bound.point_name.clone(),
        requested_repetitions: run.repetitions,
        bound,
        build: crate::runner::build_evidence(build.as_ref())?,
        machine: machine.ok_or_else(|| failure("no worker identity"))?,
        environment,
        fixture: None,
        dataset_cache_hit: Some(base.cache_hit),
        server_receipt: None,
        base: Some(base.manifest),
        cluster: None,
        product: Some(product),
        observed_backend,
        samples,
        wall_clock,
        durable_record: false,
    };
    match acquisition {
        Ok(()) => Ok(execution),
        Err(mut error) => {
            error.context.gqt_partial_run = Some(Box::new(execution));
            Err(error)
        }
    }
}

#[cfg(unix)]
use crate::gqt_owned_server::execute_owned_server;

#[cfg(not(unix))]
fn execute_owned_server(
    _: crate::suite::ResolvedRun,
    _: PlannedGqt,
    _: &RunOptions,
    _: &str,
) -> RunnerResult<RunExecution> {
    Err(RunnerError::new(
        "unsupported_worker_platform",
        "starting a server per repetition is unavailable on this platform",
    ))
}

pub(crate) fn summarize_wall_clock(samples: &[GqtRepObservation]) -> WallClockSummary {
    let mut times: Vec<_> = samples.iter().map(|s| s.elapsed_us).collect();
    times.sort_unstable();
    let count = times.len();
    WallClockSummary {
        observed_repetitions: count as u32,
        min_us: times[0],
        p50_us: times[(count - 1) / 2],
        max_us: times[count - 1],
        p95_us: (count >= 20).then(|| times[(count * 95).div_ceil(100) - 1]),
        p95_supported: count >= 20,
    }
}
pub(crate) fn binding<'a>(
    recipe: &crate::gqt_case::DatasetRecipe,
    bindings: &'a [String],
) -> RunnerResult<Option<&'a str>> {
    if let crate::gqt_case::DatasetRecipe::Registered { reference, .. } = recipe {
        let matches: Vec<_> = bindings
            .iter()
            .filter(|b| {
                b.split_once('=')
                    .is_some_and(|(id, _)| id == reference.definition.fixture_id)
            })
            .collect();
        if matches.len() != 1 {
            return Err(failure(
                "registered dataset requires exactly one matching --fixture ID=BUNDLE",
            ));
        }
        Ok(Some(matches[0]))
    } else {
        if !bindings.is_empty() {
            return Err(failure("--fixture supplied for an authored dataset"));
        }
        Ok(None)
    }
}
pub async fn build_dataset(
    plan: &DatasetBuildPlan,
    options: &RunOptions,
) -> RunnerResult<DatasetManifestV1> {
    crate::runner::enforce_release_build()?;
    crate::runner::refuse_unmodeled_runtime_overrides()?;
    plan.revalidate().map_err(failure)?;
    let plan = plan.clone();
    let options = options.clone();
    tokio::task::spawn_blocking(move || {
        let cache = options
            .dataset_cache
            .as_deref()
            .ok_or_else(|| failure("--dataset-cache is required"))?;
        std::fs::create_dir_all(cache).map_err(|e| failure(e.to_string()))?;
        let Backend::LocalFs {
            filesystem,
            storage_class,
        } = plan.environment.backend
        else {
            return Err(failure("local backend required"));
        };
        crate::environment::verify_local_environment(cache, filesystem, storage_class)
            .map_err(failure)?;
        let workspace = tempfile::Builder::new()
            .prefix("gqt-build-")
            .tempdir_in(cache)
            .map_err(|e| failure(e.to_string()))?;
        let worker = crate::runner::stage_bound_worker(
            crate::runner::resolve_bound_worker(
                options
                    .worker_executable
                    .as_deref()
                    .ok_or_else(|| failure("worker executable required"))?,
            )?,
            workspace.path(),
        )?;
        let binding = binding(&plan.dataset, &options.fixture_bindings)?;
        crate::dataset_cache::acquire(&plan, cache, &worker.executable, options.no_build, binding)
            .map(|lease| lease.manifest.clone())
    })
    .await
    .map_err(|e| failure(e.to_string()))?
}

fn stage_code(state: &HostState) -> &'static str {
    if state.settled {
        "gqt_verification_failed"
    } else if state.ready {
        "gqt_measure_failed"
    } else {
        "gqt_prepare_failed"
    }
}
pub(crate) fn validate_merge_evidence(
    evidence: Option<&GqtMergeEvidence>,
    kind: StepKind,
    attribution: crate::case::Attribution,
) -> Result<(), String> {
    if kind != StepKind::BranchMerge || attribution == crate::case::Attribution::Off {
        if evidence.is_some() {
            return Err("unrequested merge phase evidence".into());
        }
        return Ok(());
    }
    let evidence = evidence.ok_or("missing selected merge phase snapshot")?;
    let mut names = std::collections::BTreeSet::new();
    for phase in &evidence.phases {
        if phase.phase.is_empty()
            || phase.phase.len() > 128
            || !names.insert(&phase.phase)
            || phase.max_us > phase.total_us
            || (phase.interval_count == 0 && (phase.total_us != 0 || phase.max_us != 0))
        {
            return Err("invalid merge phase snapshot".into());
        }
    }
    if evidence.phases.len() > 64 {
        return Err("merge phase inventory exceeds bound".into());
    }
    Ok(())
}

/// Durable receipts independently attest the cache preparation actually executed.
pub(crate) fn validate_receipt_treatment(
    steps: &[GqtStepObservation],
    selected: usize,
    condition: &crate::case::CacheCondition,
) -> Result<(), String> {
    let selected_at = steps
        .iter()
        .position(|s| s.ordinal == selected)
        .ok_or("missing selected receipt")?;
    let mut reads = 0u32;
    let mut reopened = false;
    for step in &steps[..selected_at] {
        if step.ordinal >= selected {
            return Err("prefix receipt crosses selected ordinal".into());
        }
        match step.kind {
            GqtOperationKind::Query | GqtOperationKind::BranchList if !reopened => {
                reads = reads
                    .checked_add(1)
                    .ok_or("prefix receipt count overflow")?
            }
            GqtOperationKind::Restart if reads > 0 && !reopened => reopened = true,
            GqtOperationKind::Show | GqtOperationKind::Settings => {}
            _ => {
                return Err("receipt prefix contains an inadmissible preparation operation".into());
            }
        }
    }
    if steps[selected_at + 1..]
        .iter()
        .any(|s| s.ordinal <= selected)
    {
        return Err("suffix receipt precedes or repeats selected ordinal".into());
    }
    let engine = engine_preparation(reopened, reads, condition.process);
    if reads != condition.iterations || engine != condition.engine {
        return Err("operation receipts disagree with derived cache preparation".into());
    }
    Ok(())
}

#[cfg(test)]
mod budget_stop_tests {
    use super::*;

    struct Quiet;
    impl MeasurementSignals for Quiet {
        fn ready(&mut self) -> RunnerResult<()> {
            Ok(())
        }
        fn settled(&mut self, _elapsed: u64) -> RunnerResult<()> {
            Ok(())
        }
    }

    fn bound() -> BoundGqt {
        crate::catalog::Catalog::load(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../benchmarks/benchmarks.yaml"),
        )
        .unwrap()
        .plan_in(
            "tiny-read",
            &crate::gqt_case::GqtEnvironment::embedded(Backend::LocalFs {
                filesystem: crate::case::LocalFilesystem::Apfs,
                storage_class: crate::case::LocalStorageClass::NvmeSsd,
            }),
        )
        .unwrap()
        .bind(
            &"a".repeat(64),
            crate::dataset_identity::DATASET_LOGICAL_ALGORITHM,
        )
        .unwrap()
    }

    fn stop(
        bound: &BoundGqt,
        ready: bool,
        settled: bool,
        budget_stop: bool,
        message: &str,
    ) -> RunnerError {
        let mut signals = Quiet;
        let host = BenchHost {
            signals: Mutex::new(&mut signals),
            state: Mutex::new(HostState::new(None)),
            selected: bound.plan.definition.workload.measured_step.ordinal,
            kinds: BTreeMap::new(),
            expected_reads: 0,
            attribution: bound.plan.definition.protocol.attribution,
            block: None,
            sweep: BTreeMap::new(),
            sessions: Vec::new(),
        };
        {
            let mut state = host.state.lock().unwrap();
            state.ready = ready;
            state.settled = settled;
            state.budget_stop = budget_stop;
        }
        finish_execution(
            &host,
            Err(message.to_owned()),
            bound,
            1,
            &PreparationProofV2::Clone {
                base_manifest_sha256: String::new(),
            },
        )
        .unwrap_err()
    }

    #[test]
    fn the_whole_file_stop_during_the_measured_step_is_the_budget_code() {
        let bound = bound();
        let during = stop(&bound, true, false, true, WHOLE_FILE_TIMEOUT);
        assert_eq!(during.code, BUDGET_EXCEEDED);
        assert_eq!(during.message, WHOLE_FILE_TIMEOUT);
        assert!(during.context.gqt_settled_sample.is_none());
        assert_eq!(
            stop(&bound, false, false, true, WHOLE_FILE_TIMEOUT).code,
            "gqt_prepare_failed",
            "a stop before the measured step began is a setup defect"
        );
        assert_eq!(
            stop(&bound, true, true, true, WHOLE_FILE_TIMEOUT).code,
            "gqt_verification_failed",
            "a stop after the step settled is a verification failure"
        );
        assert_eq!(
            stop(&bound, true, false, false, "engine error").code,
            "gqt_measure_failed",
            "another failure during the step is a measure defect"
        );
        assert_eq!(
            stop(&bound, true, false, true, "redacted: the message changed").code,
            BUDGET_EXCEEDED,
            "the code is keyed on the stop, not on the message's text"
        );
        assert_eq!(
            stop(&bound, false, false, false, WHOLE_FILE_TIMEOUT).code,
            "gqt_prepare_failed",
            "the whole-file text before Begin without the flag is a setup defect too"
        );
        assert_ne!(
            stop(&bound, true, false, false, WHOLE_FILE_TIMEOUT).code,
            BUDGET_EXCEEDED,
            "the whole-file text during the step without the flag is not the budget code"
        );
    }

    /// On a catalog plan the worker's ceiling is the supervisor's three, built
    /// from the plan's whole-second budget, and the GQT client's per-request
    /// timeout is the ceiling of a phase outside the step, never the budget.
    #[test]
    fn the_workers_ceilings_follow_the_supervisors_on_the_catalog_plan() {
        use crate::gqt_supervisor::{AUXILIARY_DEADLINE_FLOOR, outside_the_step};
        let bound = bound();
        let case = bound.plan.queries.parse().unwrap();
        assert!(
            bound.plan.block.is_none(),
            "tiny-read measures one operation"
        );
        let declared = Duration::from_secs(
            bound
                .plan
                .definition
                .protocol
                .deadline_seconds
                .expect("every workload declares a budget"),
        );
        assert_eq!(declared, Duration::from_secs(600));
        for budget in [
            Duration::from_millis(1),
            declared,
            Duration::from_millis(600_000),
        ] {
            assert_eq!(bound.plan.past_declared_run(budget), budget, "{budget:?}");
        }
        let step = bound.plan.past_declared_run(declared);
        let outside = outside_the_step(step);
        assert_eq!(supervised_step(&bound, &case), step);
        assert_eq!(file_ceiling(&bound, &case), outside + step + outside);
        assert!(
            file_ceiling(&bound, &case)
                >= whole_file_ceiling(Duration::from_millis(case.runner.timeout_ms))
        );
        let timed = with_client_timeout(case, &bound);
        assert_eq!(Duration::from_millis(timed.runner.timeout_ms), outside);
        assert!(
            timed.runner.timeout_ms >= u64::try_from(AUXILIARY_DEADLINE_FLOOR.as_millis()).unwrap()
        );
        assert!(timed.runner.timeout_ms >= u64::try_from(declared.as_millis()).unwrap());
        assert_eq!(
            timed.steps().len(),
            bound.plan.queries.parse().unwrap().steps().len()
        );
        assert_eq!(
            supervised_step(&bound, &timed),
            step,
            "the ceiling is read off the plan, not the client timeout"
        );
    }
}
