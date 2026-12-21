//! Shared benchmark observations, worker attestation and process isolation.

use std::error::Error;
use std::ffi::{OsStr, OsString};
use std::fmt::{Display, Formatter};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use omnigraph::instrumentation::{MergeTimingReading, MergeWriteProbes, StorageReadCounts};
use serde::{Deserialize, Serialize};

use crate::counting::LogicalCallCounts;
use crate::gqt_protocol::{
    WorkerBuildV1, digest_worker_executable, open_and_digest_worker_executable,
};

pub const RUNNER_OUTPUT_VERSION: u32 = 2;
const BUILD_PROFILE: &str = env!("OMNIGRAPH_BENCH_BUILD_PROFILE");
const BUILD_OPT_LEVEL: &str = env!("OMNIGRAPH_BENCH_BUILD_OPT_LEVEL");
const SOURCE_COMMIT: &str = env!("OMNIGRAPH_BENCH_SOURCE_GIT_COMMIT");
const SOURCE_DIRTY: &str = env!("OMNIGRAPH_BENCH_SOURCE_WORKTREE_DIRTY");
const DECLARED_ENGINE_FEATURES: &str = env!("OMNIGRAPH_BENCH_DECLARED_ENGINE_FEATURES");
const TARGET_TRIPLE: &str = env!("OMNIGRAPH_BENCH_TARGET_TRIPLE");
const RUSTC_VERSION: &str = env!("OMNIGRAPH_BENCH_RUSTC_VERSION");
const DECLARED_RELEASE_LTO: &str = env!("OMNIGRAPH_BENCH_DECLARED_RELEASE_LTO");
const DECLARED_RELEASE_CODEGEN_UNITS: &str = env!("OMNIGRAPH_BENCH_DECLARED_RELEASE_CODEGEN_UNITS");
const DECLARED_RELEASE_STRIP: &str = env!("OMNIGRAPH_BENCH_DECLARED_RELEASE_STRIP");
const CARGO_ENCODED_RUSTFLAGS_PRESENT: &str =
    env!("OMNIGRAPH_BENCH_CARGO_ENCODED_RUSTFLAGS_PRESENT");
const RELEASE_PROFILE_ENVIRONMENT_OVERRIDES: &str =
    env!("OMNIGRAPH_BENCH_RELEASE_PROFILE_ENVIRONMENT_OVERRIDES");
const EFFECTIVE_CODEGEN_OPTIONS_PROVED: &str =
    env!("OMNIGRAPH_BENCH_EFFECTIVE_CODEGEN_OPTIONS_PROVED");

/// Machine-readable runner failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RunnerError {
    pub code: String,
    pub message: String,
    #[serde(flatten)]
    pub context: Box<RunnerErrorContext>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct RunnerErrorContext {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gqt_settled_elapsed_us: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gqt_partial_run: Option<Box<crate::gqt_runner::RunExecution>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub case_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repetition: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gqt_settled_sample: Option<Box<crate::gqt_runner::GqtRepObservation>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub child_process: Option<ChildProcessEvidence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(serialize_with = "serialize_optional_path_lossy")]
    pub quarantined_workspace: Option<PathBuf>,
}

impl RunnerErrorContext {
    /// Remove completed evidence after a receipt or recovery envelope takes ownership.
    pub fn clear_completed_prefix(&mut self) {
        self.gqt_partial_run = None;
    }
}

impl RunnerError {
    pub(crate) fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            context: Box::default(),
        }
    }

    pub(crate) fn with_repetition(mut self, repetition: u32) -> Self {
        self.context.repetition.get_or_insert(repetition);
        self
    }

    pub(crate) fn with_gqt_settled_elapsed(mut self, elapsed_us: u64) -> Self {
        self.context.gqt_settled_elapsed_us = Some(elapsed_us);
        self
    }
    pub(crate) fn with_gqt_settled_sample(
        mut self,
        sample: crate::gqt_runner::GqtRepObservation,
    ) -> Self {
        self.context.gqt_settled_elapsed_us = Some(sample.elapsed_us);
        self.context.gqt_settled_sample = Some(Box::new(sample));
        self
    }

    pub(crate) fn with_child_process(mut self, evidence: ChildProcessEvidence) -> Self {
        self.context.child_process = Some(evidence);
        self
    }
}

impl Display for RunnerError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl Error for RunnerError {}

pub type RunnerResult<T> = Result<T, RunnerError>;

/// Containment evidence retained when a fixture or repetition child fails.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct ChildProcessEvidence {
    pub stage: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub declared_deadline_us: Option<u64>,
    pub measurement_watchdog_us: u64,
    pub supervisor_elapsed_us: u64,
    pub termination: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signal: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_rss_bytes: Option<u64>,
    pub direct_child_reaped: bool,
    pub process_group_gone: bool,
    pub stdio_closed_cleanly: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub stderr_tail: String,
    pub stderr_truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(serialize_with = "serialize_optional_path_lossy")]
    pub quarantined_workspace: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BuildEvidence {
    pub source_commit: String,
    pub source_tree_dirty: bool,
    pub cargo_profile: String,
    pub cargo_opt_level: String,
    pub debug_assertions: bool,
    /// Effective `LANCE_MEM_POOL_SIZE` environment condition inherited by the
    /// measured process, retained in a bounded representation.
    pub effective_lance_mem_pool_size: EffectiveEnvironmentValue,
    pub target_triple: String,
    pub rustc_version: String,
    pub declared_release_lto: String,
    pub declared_release_codegen_units: u32,
    pub declared_release_strip: bool,
    pub cargo_encoded_rustflags_present: bool,
    pub release_profile_environment_overrides_supported: bool,
    pub effective_codegen_options_proved: bool,
    pub engine_feature_flags: Vec<String>,
    pub enabled_techniques: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub worker_executable_sha256: Option<String>,
}

/// Bounded evidence for one effective process environment value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "kebab-case", deny_unknown_fields)]
pub enum EffectiveEnvironmentValue {
    Unset,
    Bytes { bytes: u64 },
}

fn serialize_optional_path_lossy<S>(
    path: &Option<PathBuf>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    path.as_deref()
        .map(Path::to_string_lossy)
        .serialize(serializer)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhaseObservation {
    pub phase: String,
    pub total_us: u64,
    pub max_us: u64,
    pub interval_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergeRouteObservation {
    pub table_walk_intervals: u64,
    pub stage_merge_insert_calls: u64,
    pub stage_merge_insert_rows: u64,
    pub stage_known_present_update_calls: u64,
    pub stage_known_present_update_rows: u64,
    pub stage_fenced_insert_calls: u64,
    pub stage_fenced_insert_rows: u64,
    pub strict_insert_preflight_calls: u64,
}

impl MergeRouteObservation {
    pub(crate) fn from_probes(probes: &MergeWriteProbes) -> Self {
        Self {
            table_walk_intervals: probes.table_walk_interval_count(),
            stage_merge_insert_calls: probes.stage_merge_insert_calls(),
            stage_merge_insert_rows: probes.stage_merge_insert_rows(),
            stage_known_present_update_calls: probes.stage_known_present_update_calls(),
            stage_known_present_update_rows: probes.stage_known_present_update_rows(),
            stage_fenced_insert_calls: probes.stage_fenced_insert_calls(),
            stage_fenced_insert_rows: probes.stage_fenced_insert_rows(),
            strict_insert_preflight_calls: probes.strict_insert_preflight_calls(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogicalStoreCallObservation {
    /// Calls against graph-manifest Lance datasets.
    pub manifest: LogicalCallCounts,
    /// Calls against user-table Lance datasets.
    pub table: LogicalCallCounts,
    pub physical_attempts_observed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlCallObservation {
    pub read_text: u64,
    pub read_text_if_exists: u64,
    pub read_text_versioned: u64,
    pub exists: u64,
    pub list_dir: u64,
    pub mutation_calls: u64,
    pub write_text: u64,
    pub delete: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WallClockSummary {
    pub observed_repetitions: u32,
    pub min_us: u64,
    pub p50_us: u64,
    pub max_us: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p95_us: Option<u64>,
    pub p95_supported: bool,
}

pub(crate) fn enforce_release_build() -> RunnerResult<()> {
    let build = worker_build_attestation(String::new())?;
    if let Err(configuration) = validate_supported_build_configuration(&build) {
        return Err(RunnerError::new(
            "release_build_required",
            format!(
                "wall-clock execution requires Cargo profile=release, Cargo-reported opt-level=2, debug-assertions=false, the checked-in release-profile declaration, no build-script-visible encoded Rust flags, and no unsupported release-profile environment overrides: {}; effective LTO/codegen/strip options remain explicitly unproved until a controlled build receipt is available; run `RUSTFLAGS= cargo run --release --locked -p omnigraph-bench -- suite run ...` (the workspace .cargo/config.toml sets --cfg tokio_unstable for development builds; the empty RUSTFLAGS clears it)",
                configuration.message
            ),
        ));
    }
    Ok(())
}

/// Perform every process-local eligibility check required before an archive
/// root may be created or modified. Execution repeats these checks at the run
/// boundary; this entry point exists to keep refused recording side-effect
/// free.
#[doc(hidden)]
pub fn validate_durable_recording_process() -> RunnerResult<()> {
    enforce_release_build()?;
    refuse_unmodeled_runtime_overrides()
}

/// Admit only runtime configuration with an explicit typed SUT-identity slot.
///
/// Values from fail-closed namespaces are never echoed: some supported
/// variables can carry credentials. `LANCE_MEM_POOL_SIZE` is the first narrow
/// exception and is captured in bounded form by every worker attestation.
pub(crate) fn refuse_unmodeled_runtime_overrides() -> RunnerResult<()> {
    validate_runtime_overrides(std::env::vars_os())
}

pub(crate) fn is_omnigraph_runtime_override(name: &OsStr) -> bool {
    name.to_string_lossy().starts_with("OMNIGRAPH_")
}

pub(crate) fn is_lance_runtime_override(name: &OsStr) -> bool {
    name.to_string_lossy().starts_with("LANCE_")
}

fn is_process_runtime_override(name: &OsStr) -> bool {
    matches!(
        name.to_str(),
        Some("TOKIO_WORKER_THREADS" | "RAYON_NUM_THREADS")
    )
}

fn validate_runtime_overrides(
    variables: impl IntoIterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> RunnerResult<()> {
    validate_runtime_overrides_with_scratch(variables, None)
}

pub(crate) fn validate_benchmark_child_runtime_overrides(
    worker_scratch_root: &Path,
) -> RunnerResult<()> {
    validate_runtime_overrides_with_scratch(
        std::env::vars_os(),
        Some(ChildScratchExpectation::Worker(
            worker_scratch_root.as_os_str(),
        )),
    )
}

pub(crate) fn validate_fixture_child_runtime_overrides(
    fixture_scratch_root: &Path,
) -> RunnerResult<()> {
    validate_runtime_overrides_with_scratch(
        std::env::vars_os(),
        Some(ChildScratchExpectation::Fixture(
            fixture_scratch_root.as_os_str(),
        )),
    )
}

#[derive(Debug, Clone, Copy)]
enum ChildScratchExpectation<'a> {
    Fixture(&'a OsStr),
    Worker(&'a OsStr),
}

impl<'a> ChildScratchExpectation<'a> {
    fn root(self) -> &'a OsStr {
        match self {
            Self::Fixture(root) | Self::Worker(root) => root,
        }
    }

    fn requires_merge_staging(self) -> bool {
        matches!(self, Self::Worker(_))
    }
}

fn validate_runtime_overrides_with_scratch(
    variables: impl IntoIterator<Item = (OsString, OsString)>,
    expected_scratch: Option<ChildScratchExpectation<'_>>,
) -> RunnerResult<()> {
    let mut tmpdir_seen = false;
    let mut merge_staging_seen = false;
    for (name, value) in variables {
        if is_process_runtime_override(&name) {
            return Err(RunnerError::new(
                "unsupported_runtime_override",
                "runner-v1 does not admit process-runtime thread-count overrides; unset TOKIO_WORKER_THREADS and RAYON_NUM_THREADS before execution",
            ));
        }
        if name == OsStr::new("LANCE_MEM_POOL_SIZE") {
            parse_effective_lance_mem_pool_size(Some(&value))?;
            continue;
        }
        if name == OsStr::new("TMPDIR") {
            let Some(expected) = expected_scratch else {
                continue;
            };
            if value != expected.root() {
                return Err(RunnerError::new(
                    "unsupported_runtime_override",
                    "TMPDIR must exactly name the harness-owned child scratch path",
                ));
            }
            tmpdir_seen = true;
            continue;
        }
        if name == OsStr::new("OMNIGRAPH_MERGE_STAGING_DIR") {
            if expected_scratch.is_some_and(|expected| {
                expected.requires_merge_staging() && value == expected.root()
            }) {
                merge_staging_seen = true;
                continue;
            }
            return Err(RunnerError::new(
                "unsupported_runtime_override",
                "OMNIGRAPH_MERGE_STAGING_DIR is reserved for the harness-owned measured-worker scratch path",
            ));
        }
        if is_lance_runtime_override(&name) {
            return Err(RunnerError::new(
                "unsupported_runtime_override",
                "runner-v1 does not represent this LANCE_* runtime override in its SUT identity; unset it before execution",
            ));
        }
        if is_omnigraph_runtime_override(&name) {
            let Some(expected) = expected_build_attestation_environment(&name) else {
                return Err(RunnerError::new(
                    "unsupported_runtime_override",
                    "runner-v1 does not represent this OMNIGRAPH_* runtime override in its SUT identity; unset it before execution",
                ));
            };
            if value != OsStr::new(expected) {
                return Err(RunnerError::new(
                    "build_attestation_environment_mismatch",
                    "a runtime OMNIGRAPH_BENCH_* build-attestation value differs from the facts compiled into this executable",
                ));
            }
        }
    }
    if let Some(expected) = expected_scratch {
        if !tmpdir_seen {
            return Err(RunnerError::new(
                "unsupported_runtime_override",
                "benchmark child TMPDIR is missing from the closed child environment",
            ));
        }
        if expected.requires_merge_staging() && !merge_staging_seen {
            return Err(RunnerError::new(
                "unsupported_runtime_override",
                "measured worker OMNIGRAPH_MERGE_STAGING_DIR is missing from the closed child environment",
            ));
        }
    }
    Ok(())
}

/// Give benchmark child processes a closed, versioned base environment.
///
/// The executable path is already absolute, workers do not launch tools, and
/// scratch paths travel through the private protocols. Clearing inheritance
/// prevents allocator, runtime, loader, locale, and dependency knobs from
/// changing a measurement without entering identity. The one admitted engine
/// setting is retained byte-for-byte and reported in bounded SUT evidence.
fn configure_closed_child_environment(command: &mut Command) {
    let admitted = admitted_child_environment(std::env::vars_os());
    command.env_clear().env("LC_ALL", "C").env("LANG", "C");
    command.envs(admitted);
}

pub(crate) fn configure_benchmark_worker_environment(command: &mut Command, root: &Path) {
    configure_closed_child_environment(command);
    command
        .current_dir(root)
        .env("TMPDIR", root)
        .env("OMNIGRAPH_MERGE_STAGING_DIR", root);
}

pub(crate) fn configure_fixture_child_environment(command: &mut Command, root: &Path) {
    configure_closed_child_environment(command);
    command.current_dir(root).env("TMPDIR", root);
}

fn admitted_child_environment(
    variables: impl IntoIterator<Item = (OsString, OsString)>,
) -> Vec<(OsString, OsString)> {
    variables
        .into_iter()
        .filter(|(name, _value)| name == OsStr::new("LANCE_MEM_POOL_SIZE"))
        .collect()
}

fn expected_build_attestation_environment(name: &OsStr) -> Option<&'static str> {
    match name.to_str()? {
        "OMNIGRAPH_BENCH_BUILD_PROFILE" => Some(BUILD_PROFILE),
        "OMNIGRAPH_BENCH_BUILD_OPT_LEVEL" => Some(BUILD_OPT_LEVEL),
        "OMNIGRAPH_BENCH_SOURCE_GIT_COMMIT" => Some(SOURCE_COMMIT),
        "OMNIGRAPH_BENCH_SOURCE_WORKTREE_DIRTY" => Some(SOURCE_DIRTY),
        "OMNIGRAPH_BENCH_DECLARED_ENGINE_FEATURES" => Some(DECLARED_ENGINE_FEATURES),
        "OMNIGRAPH_BENCH_TARGET_TRIPLE" => Some(TARGET_TRIPLE),
        "OMNIGRAPH_BENCH_RUSTC_VERSION" => Some(RUSTC_VERSION),
        "OMNIGRAPH_BENCH_DECLARED_RELEASE_LTO" => Some(DECLARED_RELEASE_LTO),
        "OMNIGRAPH_BENCH_DECLARED_RELEASE_CODEGEN_UNITS" => Some(DECLARED_RELEASE_CODEGEN_UNITS),
        "OMNIGRAPH_BENCH_DECLARED_RELEASE_STRIP" => Some(DECLARED_RELEASE_STRIP),
        "OMNIGRAPH_BENCH_CARGO_ENCODED_RUSTFLAGS_PRESENT" => Some(CARGO_ENCODED_RUSTFLAGS_PRESENT),
        "OMNIGRAPH_BENCH_RELEASE_PROFILE_ENVIRONMENT_OVERRIDES" => {
            Some(RELEASE_PROFILE_ENVIRONMENT_OVERRIDES)
        }
        "OMNIGRAPH_BENCH_EFFECTIVE_CODEGEN_OPTIONS_PROVED" => {
            Some(EFFECTIVE_CODEGEN_OPTIONS_PROVED)
        }
        _ => None,
    }
}

pub(crate) fn build_evidence(worker: Option<&WorkerBuildV1>) -> RunnerResult<BuildEvidence> {
    let build = match worker {
        Some(worker) => worker.clone(),
        None => worker_build_attestation(String::new())?,
    };
    let source_tree_dirty = build.source_tree_dirty.ok_or_else(|| {
        RunnerError::new(
            "worker_build_attestation_invalid",
            "worker build-time source-tree state is unavailable",
        )
    })?;
    if worker.is_some() {
        validate_worker_build_attestation(&build, &build.executable_sha256)?;
    } else {
        validate_build_text(&build.source_commit, "source commit")?;
        validate_build_text(&build.target_triple, "target triple")?;
        validate_build_text(&build.rustc_version, "rustc version")?;
    }
    let declared_release_codegen_units = build.declared_release_codegen_units.ok_or_else(|| {
        RunnerError::new(
            "worker_build_attestation_invalid",
            "worker checked-in release-profile codegen-unit declaration is unavailable",
        )
    })?;
    let declared_release_strip = build.declared_release_strip.ok_or_else(|| {
        RunnerError::new(
            "worker_build_attestation_invalid",
            "worker checked-in release-profile strip declaration is unavailable",
        )
    })?;
    let cargo_encoded_rustflags_present =
        build.cargo_encoded_rustflags_present.ok_or_else(|| {
            RunnerError::new(
                "worker_build_attestation_invalid",
                "worker build-script observation of CARGO_ENCODED_RUSTFLAGS is unavailable",
            )
        })?;
    let release_profile_environment_overrides_supported = build
        .release_profile_environment_overrides_supported
        .ok_or_else(|| {
            RunnerError::new(
                "worker_build_attestation_invalid",
                "worker build-script observation of release-profile environment overrides is unavailable",
            )
        })?;
    Ok(BuildEvidence {
        source_commit: build.source_commit,
        source_tree_dirty,
        cargo_profile: build.cargo_profile,
        cargo_opt_level: build.cargo_opt_level,
        debug_assertions: build.debug_assertions,
        effective_lance_mem_pool_size: *build.effective_lance_mem_pool_size,
        target_triple: build.target_triple,
        rustc_version: build.rustc_version,
        declared_release_lto: build.declared_release_lto,
        declared_release_codegen_units,
        declared_release_strip,
        cargo_encoded_rustflags_present,
        release_profile_environment_overrides_supported,
        effective_codegen_options_proved: build.effective_codegen_options_proved,
        engine_feature_flags: build.engine_feature_flags,
        enabled_techniques: build.enabled_techniques,
        worker_executable_sha256: worker.map(|build| build.executable_sha256.clone()),
    })
}

pub(crate) fn worker_build_attestation(executable_sha256: String) -> RunnerResult<WorkerBuildV1> {
    validate_engine_feature_registry()?;
    let engine_feature_flags = omnigraph::instrumentation::enabled_engine_cargo_features()
        .iter()
        .map(|feature| (*feature).to_string())
        .collect();
    Ok(WorkerBuildV1 {
        source_commit: SOURCE_COMMIT.to_string(),
        source_tree_dirty: match SOURCE_DIRTY {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        },
        cargo_profile: BUILD_PROFILE.to_string(),
        cargo_opt_level: BUILD_OPT_LEVEL.to_string(),
        debug_assertions: cfg!(debug_assertions),
        effective_lance_mem_pool_size: Box::new(parse_effective_lance_mem_pool_size(
            std::env::var_os("LANCE_MEM_POOL_SIZE").as_deref(),
        )?),
        target_triple: TARGET_TRIPLE.to_string(),
        rustc_version: RUSTC_VERSION.to_string(),
        declared_release_lto: DECLARED_RELEASE_LTO.to_string(),
        declared_release_codegen_units: DECLARED_RELEASE_CODEGEN_UNITS.parse().ok(),
        declared_release_strip: match DECLARED_RELEASE_STRIP {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        },
        cargo_encoded_rustflags_present: match CARGO_ENCODED_RUSTFLAGS_PRESENT {
            "false" => Some(false),
            "true" => Some(true),
            _ => None,
        },
        release_profile_environment_overrides_supported: match RELEASE_PROFILE_ENVIRONMENT_OVERRIDES
        {
            "supported" => Some(true),
            "unsupported" => Some(false),
            _ => None,
        },
        effective_codegen_options_proved: EFFECTIVE_CODEGEN_OPTIONS_PROVED == "true",
        engine_feature_flags,
        // Runner-v1 exposes no runtime technique selector, and the runtime
        // override gate refuses the environment-based engine controls.
        enabled_techniques: Vec::new(),
        executable_sha256,
    })
}

fn parse_effective_lance_mem_pool_size(
    value: Option<&OsStr>,
) -> RunnerResult<EffectiveEnvironmentValue> {
    let Some(value) = value else {
        return Ok(EffectiveEnvironmentValue::Unset);
    };
    let Some(value) = value.to_str() else {
        return Err(RunnerError::new(
            "invalid_lance_mem_pool_size",
            "LANCE_MEM_POOL_SIZE must be a canonical decimal u64 byte count",
        ));
    };
    if value.is_empty()
        || (value.len() > 1 && value.starts_with('0'))
        || !value.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(RunnerError::new(
            "invalid_lance_mem_pool_size",
            "LANCE_MEM_POOL_SIZE must be a canonical decimal u64 byte count",
        ));
    }
    let bytes = value.parse::<u64>().map_err(|_| {
        RunnerError::new(
            "invalid_lance_mem_pool_size",
            "LANCE_MEM_POOL_SIZE must be a canonical decimal u64 byte count",
        )
    })?;
    Ok(EffectiveEnvironmentValue::Bytes { bytes })
}

pub(crate) fn validate_worker_build_attestation(
    build: &WorkerBuildV1,
    expected_executable_sha256: &str,
) -> RunnerResult<()> {
    validate_supported_build_configuration(build)?;
    if build.source_tree_dirty.is_none() {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            "worker build-time source-tree state is unavailable",
        ));
    }
    if !valid_lower_hex(&build.source_commit, &[40, 64]) {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            "worker source commit must be exactly 40 or 64 lowercase hexadecimal characters",
        ));
    }
    validate_build_text(&build.target_triple, "target triple")?;
    validate_build_text(&build.rustc_version, "rustc version")?;
    if !valid_lower_hex(&build.executable_sha256, &[64])
        || build.executable_sha256 != expected_executable_sha256
    {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            "worker executable digest does not match the parent-attested executable",
        ));
    }
    Ok(())
}

fn validate_supported_build_configuration(build: &WorkerBuildV1) -> RunnerResult<()> {
    validate_engine_feature_registry()?;
    if build.cargo_profile != "release"
        || build.cargo_opt_level != "2"
        || build.debug_assertions
        || build.declared_release_lto != "thin"
        || build.declared_release_codegen_units != Some(16)
        || build.declared_release_strip != Some(true)
    {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            "worker must report Cargo profile=release, Cargo opt-level=2, debug-assertions=false, and the checked-in release declaration lto=thin/codegen-units=16/strip=true",
        ));
    }
    if build.cargo_encoded_rustflags_present != Some(false) {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            "runner-v1 refuses build-script-visible CARGO_ENCODED_RUSTFLAGS",
        ));
    }
    if build.release_profile_environment_overrides_supported != Some(true) {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            "runner-v1 refuses unsupported CARGO_PROFILE_RELEASE_* overrides",
        ));
    }
    if build.effective_codegen_options_proved {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            "runner-v1 has no controlled build receipt and must not claim that effective codegen options were proved",
        ));
    }
    let expected_engine_features = omnigraph::instrumentation::enabled_engine_cargo_features();
    if build.engine_feature_flags.len() != expected_engine_features.len()
        || !build
            .engine_feature_flags
            .iter()
            .map(String::as_str)
            .eq(expected_engine_features.iter().copied())
    {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            "worker engine feature flags do not match the linked omnigraph-engine build",
        ));
    }
    if !build.enabled_techniques.is_empty() {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            "runner-v1 does not admit configured engine techniques",
        ));
    }
    Ok(())
}

fn validate_engine_feature_registry() -> RunnerResult<()> {
    let declared_by_engine = omnigraph::instrumentation::declared_engine_cargo_features();
    let declared_by_manifest = DECLARED_ENGINE_FEATURES.split(',').collect::<Vec<_>>();
    if DECLARED_ENGINE_FEATURES == "unknown"
        || declared_by_manifest
            .iter()
            .any(|feature| feature.is_empty())
        || declared_by_manifest != declared_by_engine
    {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            "omnigraph-engine Cargo features do not match the benchmark attestation registry",
        ));
    }
    Ok(())
}

fn validate_build_text(value: &str, noun: &str) -> RunnerResult<()> {
    if value.is_empty()
        || value == "unknown"
        || value.len() > 1024
        || value.trim() != value
        || value.chars().any(char::is_control)
    {
        return Err(RunnerError::new(
            "worker_build_attestation_invalid",
            format!("worker {noun} is unavailable or non-canonical"),
        ));
    }
    Ok(())
}

fn valid_lower_hex(value: &str, lengths: &[usize]) -> bool {
    lengths.contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(Debug, Clone)]
pub(crate) struct BoundWorkerSource {
    configured_executable: PathBuf,
    executable_file: Arc<File>,
    executable_bytes: u64,
    executable_sha256: String,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedWorker {
    pub(crate) executable: PathBuf,
    pub(crate) executable_sha256: String,
}

pub(crate) fn resolve_bound_worker(executable: &Path) -> RunnerResult<BoundWorkerSource> {
    let executable = std::fs::canonicalize(executable).map_err(|error| {
        RunnerError::new(
            "worker_executable_error",
            format!(
                "could not resolve worker executable {}: {error}",
                executable.display()
            ),
        )
    })?;
    let (executable_file, executable_bytes, executable_sha256) =
        open_and_digest_worker_executable(&executable).map_err(|error| {
            RunnerError::new(
                "worker_executable_error",
                format!(
                    "could not attest worker executable {}: {error}",
                    executable.display()
                ),
            )
        })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        if executable_file
            .metadata()
            .map_err(|error| {
                RunnerError::new(
                    "worker_executable_error",
                    format!(
                        "could not inspect worker executable permissions {}: {error}",
                        executable.display()
                    ),
                )
            })?
            .permissions()
            .mode()
            & 0o111
            == 0
        {
            return Err(RunnerError::new(
                "worker_executable_error",
                format!(
                    "configured worker is not executable: {}",
                    executable.display()
                ),
            ));
        }
    }
    Ok(BoundWorkerSource {
        configured_executable: executable,
        executable_file: Arc::new(executable_file),
        executable_bytes,
        executable_sha256,
    })
}

pub(crate) fn stage_bound_worker(
    source: BoundWorkerSource,
    workspace: &Path,
) -> RunnerResult<ResolvedWorker> {
    let executable = workspace.join("bound-worker-v1");
    let mut input = source.executable_file.try_clone().map_err(|error| {
        RunnerError::new(
            "worker_executable_error",
            format!(
                "could not retain the attested worker {}: {error}",
                source.configured_executable.display()
            ),
        )
    })?;
    input.rewind().map_err(|error| {
        RunnerError::new(
            "worker_executable_error",
            format!(
                "could not rewind the attested worker {}: {error}",
                source.configured_executable.display()
            ),
        )
    })?;
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&executable)
        .map_err(|error| {
            RunnerError::new(
                "worker_executable_error",
                format!(
                    "could not create run-owned worker {}: {error}",
                    executable.display()
                ),
            )
        })?;
    let copy_limit = source.executable_bytes.checked_add(1).ok_or_else(|| {
        RunnerError::new(
            "worker_executable_error",
            "attested worker size cannot be bounded for staging",
        )
    })?;
    let copied = std::io::copy(&mut input.take(copy_limit), &mut output).map_err(|error| {
        RunnerError::new(
            "worker_executable_error",
            format!(
                "could not stage attested worker {} as {}: {error}",
                source.configured_executable.display(),
                executable.display()
            ),
        )
    })?;
    if copied != source.executable_bytes {
        return Err(RunnerError::new(
            "worker_executable_changed",
            format!(
                "attested worker {} changed length before its run-owned copy was sealed: expected {} bytes, copied {copied}",
                source.configured_executable.display(),
                source.executable_bytes
            ),
        ));
    }
    output
        .flush()
        .and_then(|()| output.sync_all())
        .map_err(|error| {
            RunnerError::new(
                "worker_executable_error",
                format!(
                    "could not seal run-owned worker {}: {error}",
                    executable.display()
                ),
            )
        })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o500)).map_err(
            |error| {
                RunnerError::new(
                    "worker_executable_error",
                    format!(
                        "could not make run-owned worker {} read/execute-only: {error}",
                        executable.display()
                    ),
                )
            },
        )?;
    }
    #[cfg(not(unix))]
    {
        let mut permissions = output
            .metadata()
            .map_err(|error| {
                RunnerError::new(
                    "worker_executable_error",
                    format!(
                        "could not inspect run-owned worker {}: {error}",
                        executable.display()
                    ),
                )
            })?
            .permissions();
        permissions.set_readonly(true);
        std::fs::set_permissions(&executable, permissions).map_err(|error| {
            RunnerError::new(
                "worker_executable_error",
                format!(
                    "could not make run-owned worker {} read-only: {error}",
                    executable.display()
                ),
            )
        })?;
    }
    output.sync_all().map_err(|error| {
        RunnerError::new(
            "worker_executable_error",
            format!(
                "could not sync run-owned worker metadata {}: {error}",
                executable.display()
            ),
        )
    })?;
    drop(output);
    let observed_sha256 = digest_worker_executable(&executable).map_err(|error| {
        RunnerError::new(
            "worker_executable_error",
            format!(
                "could not verify run-owned worker {}: {error}",
                executable.display()
            ),
        )
    })?;
    if observed_sha256 != source.executable_sha256 {
        return Err(RunnerError::new(
            "worker_executable_changed",
            format!(
                "run-owned worker {} does not match the configured executable attestation",
                executable.display()
            ),
        ));
    }
    Ok(ResolvedWorker {
        executable,
        executable_sha256: source.executable_sha256,
    })
}

pub(crate) fn phase_observations(readings: Vec<MergeTimingReading>) -> Vec<PhaseObservation> {
    readings
        .into_iter()
        .map(|reading| PhaseObservation {
            phase: reading.phase.to_string(),
            total_us: reading.total_us,
            max_us: reading.max_us,
            interval_count: reading.interval_count,
        })
        .collect()
}

pub(crate) trait MeasurementSignals {
    fn ready(&mut self) -> RunnerResult<()>;
    fn settled(&mut self, elapsed_us: u64) -> RunnerResult<()>;
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct ControlSnapshot {
    read_text: u64,
    read_text_if_exists: u64,
    read_text_versioned: u64,
    exists: u64,
    list_dir: u64,
    mutation_calls: u64,
    write_text: u64,
    delete: u64,
}

impl ControlSnapshot {
    pub(crate) fn read(counts: &StorageReadCounts) -> Self {
        Self {
            read_text: counts.read_text(),
            read_text_if_exists: counts.read_text_if_exists(),
            read_text_versioned: counts.read_text_versioned(),
            exists: counts.exists(),
            list_dir: counts.list_dir(),
            mutation_calls: counts.mutation_calls(),
            write_text: counts.write_text(),
            delete: counts.delete(),
        }
    }

    pub(crate) fn delta(self, after: Self) -> RunnerResult<ControlCallObservation> {
        fn checked(after: u64, before: u64, field: &str) -> RunnerResult<u64> {
            after.checked_sub(before).ok_or_else(|| {
                RunnerError::new(
                    "counter_regression",
                    format!("control-store counter '{field}' decreased during measurement"),
                )
            })
        }

        Ok(ControlCallObservation {
            read_text: checked(after.read_text, self.read_text, "read_text")?,
            read_text_if_exists: checked(
                after.read_text_if_exists,
                self.read_text_if_exists,
                "read_text_if_exists",
            )?,
            read_text_versioned: checked(
                after.read_text_versioned,
                self.read_text_versioned,
                "read_text_versioned",
            )?,
            exists: checked(after.exists, self.exists, "exists")?,
            list_dir: checked(after.list_dir, self.list_dir, "list_dir")?,
            mutation_calls: checked(after.mutation_calls, self.mutation_calls, "mutation_calls")?,
            write_text: checked(after.write_text, self.write_text, "write_text")?,
            delete: checked(after.delete, self.delete, "delete")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gqt_supervisor::test_support::worker_build;

    #[cfg(unix)]
    #[test]
    fn recovery_evidence_serializes_non_utf8_quarantine_paths_lossily() {
        use std::os::unix::ffi::OsStringExt;

        let path = PathBuf::from(std::ffi::OsString::from_vec(b"quarantined-\xff".to_vec()));
        let mut error = RunnerError::new("worker_failed", "worker failed").with_child_process(
            ChildProcessEvidence {
                quarantined_workspace: Some(path.clone()),
                ..ChildProcessEvidence::default()
            },
        );

        error.context.quarantined_workspace = Some(path);
        let encoded = serde_json::to_value(error).expect("recovery evidence JSON");
        assert!(
            encoded["quarantined_workspace"]
                .as_str()
                .expect("lossy outer quarantine path")
                .contains("quarantined-")
        );
        assert!(
            encoded["child_process"]["quarantined_workspace"]
                .as_str()
                .expect("lossy child quarantine path")
                .contains("quarantined-")
        );
    }

    #[test]
    fn worker_build_attestation_requires_every_worker_reported_fact() {
        let valid = worker_build();
        validate_worker_build_attestation(&valid, &valid.executable_sha256).unwrap();

        let mut invalid = valid.clone();
        invalid.source_commit = "unknown".to_string();
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        let mut invalid = valid.clone();
        invalid.source_tree_dirty = None;
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        let mut invalid = valid.clone();
        invalid.cargo_opt_level = "3".to_string();
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        let mut invalid = valid.clone();
        invalid.target_triple = "unknown".to_string();
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        let mut invalid = valid.clone();
        invalid.rustc_version = "unknown".to_string();
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        let mut invalid = valid.clone();
        invalid.declared_release_lto = "fat".to_string();
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        let mut invalid = valid.clone();
        invalid.cargo_encoded_rustflags_present = Some(true);
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        let mut invalid = valid.clone();
        invalid.release_profile_environment_overrides_supported = Some(false);
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        let mut invalid = valid.clone();
        invalid.effective_codegen_options_proved = true;
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        let mut invalid = valid.clone();
        invalid.engine_feature_flags.push("invented".to_string());
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        let mut invalid = valid.clone();
        invalid.enabled_techniques.push("invented".to_string());
        assert!(validate_worker_build_attestation(&invalid, &valid.executable_sha256).is_err());

        assert!(validate_worker_build_attestation(&valid, &"c".repeat(64)).is_err());
    }

    #[test]
    fn worker_reports_features_from_the_linked_engine_artifact() {
        let build = worker_build_attestation("b".repeat(64)).unwrap();
        assert_eq!(
            build.engine_feature_flags,
            omnigraph::instrumentation::enabled_engine_cargo_features()
                .iter()
                .map(|feature| (*feature).to_string())
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn engine_feature_registry_matches_the_cargo_manifest_attestation() {
        validate_engine_feature_registry().unwrap();
        assert_eq!(
            DECLARED_ENGINE_FEATURES.split(',').collect::<Vec<_>>(),
            omnigraph::instrumentation::declared_engine_cargo_features()
        );
    }

    #[test]
    fn isolated_worker_is_bound_to_the_configured_executable_digest() {
        let directory = tempfile::tempdir().unwrap();
        let worker = directory.path().join("worker");
        std::fs::write(&worker, b"other-build").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            std::fs::set_permissions(&worker, std::fs::Permissions::from_mode(0o700)).unwrap();
        }

        let resolved = resolve_bound_worker(&worker).unwrap();
        assert_eq!(
            resolved.executable_sha256,
            digest_worker_executable(&worker).unwrap()
        );
        assert_eq!(resolved.executable_bytes, 11);
    }

    #[cfg(unix)]
    #[test]
    fn run_owned_worker_survives_configured_path_replacement() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let configured = directory.path().join("worker");
        std::fs::write(&configured, b"attested-build").unwrap();
        std::fs::set_permissions(&configured, std::fs::Permissions::from_mode(0o700)).unwrap();
        let source = resolve_bound_worker(&configured).unwrap();

        let replacement = directory.path().join("replacement");
        std::fs::write(&replacement, b"different-build").unwrap();
        std::fs::set_permissions(&replacement, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::rename(&replacement, &configured).unwrap();

        let workspace = tempfile::tempdir().unwrap();
        let staged = stage_bound_worker(source, workspace.path()).unwrap();
        assert_eq!(
            std::fs::read(&staged.executable).unwrap(),
            b"attested-build"
        );
        assert_eq!(
            staged.executable_sha256,
            digest_worker_executable(&staged.executable).unwrap()
        );
        assert_eq!(
            std::fs::metadata(&staged.executable)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o500
        );
    }

    #[test]
    fn runtime_override_namespace_is_fail_closed() {
        assert!(is_omnigraph_runtime_override(OsStr::new(
            "OMNIGRAPH_TRAVERSAL_MODE"
        )));
        assert!(is_omnigraph_runtime_override(OsStr::new(
            "OMNIGRAPH_MERGE_STAGING_DIR"
        )));
        assert!(!is_omnigraph_runtime_override(OsStr::new(
            "AWS_ENDPOINT_URL"
        )));
        assert!(!is_omnigraph_runtime_override(OsStr::new("OMNIGRAPH")));
        assert!(is_lance_runtime_override(OsStr::new("LANCE_MEM_POOL_SIZE")));
        assert!(is_process_runtime_override(OsStr::new(
            "TOKIO_WORKER_THREADS"
        )));
        assert!(is_process_runtime_override(OsStr::new("RAYON_NUM_THREADS")));

        let names = [
            "OMNIGRAPH_BENCH_BUILD_PROFILE",
            "OMNIGRAPH_BENCH_BUILD_OPT_LEVEL",
            "OMNIGRAPH_BENCH_SOURCE_GIT_COMMIT",
            "OMNIGRAPH_BENCH_SOURCE_WORKTREE_DIRTY",
            "OMNIGRAPH_BENCH_TARGET_TRIPLE",
            "OMNIGRAPH_BENCH_RUSTC_VERSION",
            "OMNIGRAPH_BENCH_DECLARED_RELEASE_LTO",
            "OMNIGRAPH_BENCH_DECLARED_RELEASE_CODEGEN_UNITS",
            "OMNIGRAPH_BENCH_DECLARED_RELEASE_STRIP",
            "OMNIGRAPH_BENCH_CARGO_ENCODED_RUSTFLAGS_PRESENT",
            "OMNIGRAPH_BENCH_RELEASE_PROFILE_ENVIRONMENT_OVERRIDES",
            "OMNIGRAPH_BENCH_EFFECTIVE_CODEGEN_OPTIONS_PROVED",
        ];
        let exact = names
            .iter()
            .map(|name| {
                (
                    std::ffi::OsString::from(name),
                    std::ffi::OsString::from(
                        expected_build_attestation_environment(OsStr::new(name)).unwrap(),
                    ),
                )
            })
            .collect::<Vec<_>>();
        validate_runtime_overrides(exact.clone()).unwrap();

        let mut mismatched = exact;
        mismatched[0].1 = std::ffi::OsString::from("forged");
        assert_eq!(
            validate_runtime_overrides(mismatched).unwrap_err().code,
            "build_attestation_environment_mismatch"
        );
        assert_eq!(
            validate_runtime_overrides([(
                std::ffi::OsString::from("OMNIGRAPH_TRAVERSAL_MODE"),
                std::ffi::OsString::from("indexed"),
            )])
            .unwrap_err()
            .code,
            "unsupported_runtime_override"
        );
        validate_runtime_overrides([(
            std::ffi::OsString::from("LANCE_MEM_POOL_SIZE"),
            std::ffi::OsString::from("805306368"),
        )])
        .unwrap();
        assert_eq!(
            validate_runtime_overrides([(
                std::ffi::OsString::from("LANCE_CACHE_CAPACITY"),
                std::ffi::OsString::from("secret-not-reported"),
            )])
            .unwrap_err()
            .code,
            "unsupported_runtime_override"
        );
        for name in ["TOKIO_WORKER_THREADS", "RAYON_NUM_THREADS"] {
            assert_eq!(
                validate_runtime_overrides([(
                    std::ffi::OsString::from(name),
                    std::ffi::OsString::from("17"),
                )])
                .unwrap_err()
                .code,
                "unsupported_runtime_override"
            );
        }
    }

    #[test]
    fn child_environment_inherits_only_the_modeled_engine_setting() {
        let admitted = admitted_child_environment([
            (OsString::from("PATH"), OsString::from("/untrusted")),
            (OsString::from("TOKIO_WORKER_THREADS"), OsString::from("17")),
            (OsString::from("RAYON_NUM_THREADS"), OsString::from("19")),
            (
                OsString::from("AWS_SECRET_ACCESS_KEY"),
                OsString::from("secret"),
            ),
            (
                OsString::from("LANCE_MEM_POOL_SIZE"),
                OsString::from("805306368"),
            ),
        ]);

        assert_eq!(
            admitted,
            vec![(
                OsString::from("LANCE_MEM_POOL_SIZE"),
                OsString::from("805306368")
            )]
        );
    }

    #[test]
    fn benchmark_children_run_from_their_verified_scratch_directory() {
        let worker_root = tempfile::tempdir().unwrap();
        let mut worker = Command::new("unused-worker");
        configure_benchmark_worker_environment(&mut worker, worker_root.path());
        assert_eq!(worker.get_current_dir(), Some(worker_root.path()));

        let fixture_root = tempfile::tempdir().unwrap();
        let mut fixture = Command::new("unused-fixture-worker");
        configure_fixture_child_environment(&mut fixture, fixture_root.path());
        assert_eq!(fixture.get_current_dir(), Some(fixture_root.path()));
    }

    #[test]
    fn child_runtime_requires_exact_protocol_owned_scratch() {
        let worker_root = OsStr::new("/verified/worker-scratch-00000003");
        validate_runtime_overrides_with_scratch(
            [
                (OsString::from("TMPDIR"), OsString::from(worker_root)),
                (
                    OsString::from("OMNIGRAPH_MERGE_STAGING_DIR"),
                    OsString::from(worker_root),
                ),
            ],
            Some(ChildScratchExpectation::Worker(worker_root)),
        )
        .unwrap();
        assert_eq!(
            validate_runtime_overrides_with_scratch(
                [(OsString::from("TMPDIR"), OsString::from(worker_root))],
                Some(ChildScratchExpectation::Worker(worker_root)),
            )
            .unwrap_err()
            .code,
            "unsupported_runtime_override"
        );

        let fixture_root = OsStr::new("/verified/fixture-scratch-v1");
        validate_runtime_overrides_with_scratch(
            [(OsString::from("TMPDIR"), OsString::from(fixture_root))],
            Some(ChildScratchExpectation::Fixture(fixture_root)),
        )
        .unwrap();
        assert_eq!(
            validate_runtime_overrides_with_scratch(
                [
                    (OsString::from("TMPDIR"), OsString::from(fixture_root)),
                    (
                        OsString::from("OMNIGRAPH_MERGE_STAGING_DIR"),
                        OsString::from(fixture_root),
                    ),
                ],
                Some(ChildScratchExpectation::Fixture(fixture_root)),
            )
            .unwrap_err()
            .code,
            "unsupported_runtime_override"
        );
    }

    #[test]
    fn lance_memory_evidence_accepts_only_effective_decimal_bytes() {
        assert_eq!(
            parse_effective_lance_mem_pool_size(None).unwrap(),
            EffectiveEnvironmentValue::Unset
        );
        assert_eq!(
            parse_effective_lance_mem_pool_size(Some(OsStr::new("1073741824"))).unwrap(),
            EffectiveEnvironmentValue::Bytes {
                bytes: 1_073_741_824
            }
        );
        for invalid in ["", "01", "+1", "1GiB", "18446744073709551616"] {
            assert_eq!(
                parse_effective_lance_mem_pool_size(Some(OsStr::new(invalid)))
                    .unwrap_err()
                    .code,
                "invalid_lance_mem_pool_size"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_lance_memory_setting_is_refused() {
        use std::os::unix::ffi::OsStrExt;

        let value = OsStr::from_bytes(b"1\xffGiB");
        assert_eq!(
            parse_effective_lance_mem_pool_size(Some(value))
                .unwrap_err()
                .code,
            "invalid_lance_mem_pool_size"
        );
    }

    #[test]
    fn run_build_evidence_is_derived_from_the_measured_worker() {
        let mut worker = worker_build();
        *worker.effective_lance_mem_pool_size =
            EffectiveEnvironmentValue::Bytes { bytes: 805_306_368 };
        worker.executable_sha256 = "3".repeat(64);

        let evidence = build_evidence(Some(&worker)).unwrap();
        assert_eq!(evidence.cargo_profile, "release");
        assert_eq!(evidence.cargo_opt_level, "2");
        assert!(!evidence.debug_assertions);
        assert_eq!(evidence.source_commit, worker.source_commit);
        assert!(!evidence.source_tree_dirty);
        assert_eq!(
            evidence.effective_lance_mem_pool_size,
            EffectiveEnvironmentValue::Bytes { bytes: 805_306_368 }
        );
        assert_eq!(evidence.worker_executable_sha256, Some("3".repeat(64)));
    }

    #[test]
    fn missing_child_evidence_never_authorizes_cleanup() {
        let error = RunnerError::new("worker_spawn_failed", "no child was contained");
        assert!(!crate::dataset_cache::contained(&error));

        let contained = error.with_child_process(ChildProcessEvidence {
            direct_child_reaped: true,
            process_group_gone: true,
            stdio_closed_cleanly: true,
            ..ChildProcessEvidence::default()
        });
        assert!(crate::dataset_cache::contained(&contained));
    }
}
