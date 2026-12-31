//! Durable, content-addressable benchmark run records.
//!
//! A record contains one resolved experiment, one system under test, and every
//! successful repetition from one invocation.  It deliberately excludes host
//! paths and suite presentation: the full typed point identity is the natural
//! series key, while the invocation ULID identifies this one acquisition.
//!
//! JSON is a storage encoding, not an alternate schema.  Readers accept only
//! the compact typed serialization emitted by [`crate::gqt_record::canonical_bytes`].
//! Rejecting reordered, duplicate, unknown, or otherwise non-canonical input
//! makes the SHA-256 content address unambiguous.

use std::error::Error;
use std::fmt::{Display, Formatter};

use serde::{Deserialize, Serialize};

use crate::case::{Backend, LocalFilesystem, LocalStorageClass, S3Implementation, S3Versioning};
use crate::counting::LogicalCallCounts;
use crate::runner::{ControlCallObservation, EffectiveEnvironmentValue};

/// Version of the durable run-record contract.
///
/// ADR 0039 permits semantic corrections in place before the first published
/// citation. After that boundary, any validity-rule change requires a new
/// record version.
pub const RUN_RECORD_FORMAT_VERSION: u32 = 1;
/// Rule-7 default: a claim must exceed two times its applicable floor.
pub const DEFAULT_FLOOR_MULTIPLIER_MILLIS: u32 = 2_000;

/// Maximum canonical bytes accepted for one run-record-v1 authority object.
pub const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;
const MAX_TEXT_BYTES: usize = 1_024;
const MAX_ACQUISITION_ERROR_CODE_BYTES: usize = 128;
// The projection stores the complete SUT JSON as one escaped field beside
// selected normalized SUT fields in a 64 KiB RunRow. Keeping the canonical SUT
// identity at or below 8 KiB leaves bounded headroom for that second escaping,
// the independently bounded machine/backend facts, and the remaining row
// fields. Changing either side requires a record/projection contract review.
const MAX_SUT_IDENTITY_BYTES: usize = 8 * 1024;

/// Globally unique invocation identity and its containing machine session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvocationIdentityV1 {
    pub invocation_id: String,
    pub session_id: String,
    /// UTC milliseconds since the Unix epoch.  Ordering only; the ULID is the
    /// identity and carries the same timestamp prefix.
    pub invoked_at_unix_ms: u64,
}

/// The system under test.  It is intentionally outside the point identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SutIdentityV1 {
    pub package_version: String,
    pub source_commit: String,
    pub source_tree_dirty: bool,
    pub build: BuildIdentityV1,
    pub engine: EngineConfigurationV1,
}

/// Build facts tied to the exact worker binary used for every repetition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildIdentityV1 {
    pub profile: String,
    pub cargo_opt_level: String,
    pub debug_assertions: bool,
    pub target_triple: String,
    pub rustc_version: String,
    /// Checked-in `[profile.release]` declarations. Cargo build scripts cannot
    /// prove that these survived config files or direct target rustc flags.
    pub declared_release_lto: String,
    pub declared_release_codegen_units: u32,
    pub declared_release_strip: bool,
    pub cargo_encoded_rustflags_present: bool,
    pub release_profile_environment_overrides_supported: bool,
    /// Explicit absence statement until a digest-bound controlled build
    /// receipt captures the final target rustc invocation.
    pub effective_codegen_options_proved: bool,
    pub worker_executable_sha256: String,
}

/// Engine settings whose presence can change the measured implementation.
///
/// Both lists are canonical sorted sets.  An empty list explicitly means that
/// no setting in that class was enabled; prose labels never substitute for
/// configuration identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfigurationV1 {
    pub feature_flags: Vec<String>,
    pub enabled_techniques: Vec<String>,
    pub lance_mem_pool_size: EffectiveEnvironmentValue,
}

/// Backend facts observed by a trusted probe, separate from the declaration
/// already carried in the point identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum ObservedBackendV1 {
    LocalFs {
        filesystem: LocalFilesystem,
        storage_class: LocalStorageClass,
        storage_protocol: String,
        probe: String,
    },
    S3 {
        implementation: S3Implementation,
        implementation_version: String,
        region: String,
        storage_class: String,
        versioning: S3Versioning,
        image_digest: Option<String>,
        probe: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcquisitionV1 {
    pub status: AcquisitionStatusV1,
    pub requested_repetitions: u32,
    pub observed_repetitions: u32,
    pub terminal: Option<AcquisitionTerminalV1>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AcquisitionStatusV1 {
    Complete,
    Censored,
}

/// Stable terminal evidence for an acquisition that stopped after a verified
/// prefix. Prose and stderr are intentionally excluded from durable identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcquisitionTerminalV1 {
    /// Zero-based index of the first repetition that did not become a verified
    /// sample. It therefore equals `observed_repetitions` for a censored run.
    pub failed_repetition: u32,
    pub stage: AcquisitionTerminalStageV1,
    /// Stable lowercase identifier: underscore-delimited segments beginning
    /// with an ASCII letter, with a total encoded length of at most 128 bytes.
    pub code: String,
}

/// Closed acquisition-stage vocabulary persisted by run-record-v1.
///
/// Worker stages name structured worker failures. The remaining stages are
/// exact supervisor boundaries that can stop an acquisition after an earlier
/// repetition has been fully verified. `Runner` covers failures outside a
/// live child-process boundary, such as reset or fixture-integrity checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AcquisitionTerminalStageV1 {
    Runner,
    SupervisorPanic,
    Bootstrap,
    Prepare,
    Measure,
    Verify,
    Finalize,
    Protocol,
    PipeSetup,
    WriterSetup,
    ReaderSetup,
    RequestWrite,
    PrepareTimeout,
    PrepareProtocol,
    BeginWrite,
    MeasureTimeout,
    MeasureProtocol,
    VerifyTimeout,
    VerifyProtocol,
    FinalizeProtocol,
    ExitTimeout,
    GroupProof,
    FinalizeExit,
    StructuredFailureReap,
}

impl AcquisitionTerminalStageV1 {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Runner => "runner",
            Self::SupervisorPanic => "supervisor-panic",
            Self::Bootstrap => "bootstrap",
            Self::Prepare => "prepare",
            Self::Measure => "measure",
            Self::Verify => "verify",
            Self::Finalize => "finalize",
            Self::Protocol => "protocol",
            Self::PipeSetup => "pipe-setup",
            Self::WriterSetup => "writer-setup",
            Self::ReaderSetup => "reader-setup",
            Self::RequestWrite => "request-write",
            Self::PrepareTimeout => "prepare-timeout",
            Self::PrepareProtocol => "prepare-protocol",
            Self::BeginWrite => "begin-write",
            Self::MeasureTimeout => "measure-timeout",
            Self::MeasureProtocol => "measure-protocol",
            Self::VerifyTimeout => "verify-timeout",
            Self::VerifyProtocol => "verify-protocol",
            Self::FinalizeProtocol => "finalize-protocol",
            Self::ExitTimeout => "exit-timeout",
            Self::GroupProof => "group-proof",
            Self::FinalizeExit => "finalize-exit",
            Self::StructuredFailureReap => "structured-failure-reap",
        }
    }
}

impl AcquisitionTerminalV1 {
    /// Construct terminal evidence while enforcing the record's stable code
    /// grammar before any archive publication is attempted.
    pub fn new(
        failed_repetition: u32,
        stage: AcquisitionTerminalStageV1,
        code: impl Into<String>,
    ) -> RecordResult<Self> {
        let terminal = Self {
            failed_repetition,
            stage,
            code: code.into(),
        };
        validate_acquisition_error_code(&terminal.code, "acquisition.terminal.code")?;
        Ok(terminal)
    }
}

impl AcquisitionV1 {
    /// Whether acquisition itself reached its requested verified sample count.
    /// Record-level claim eligibility has additional SUT/build gates.
    pub const fn is_complete(&self) -> bool {
        matches!(self.status, AcquisitionStatusV1::Complete)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WallClockSummaryV1 {
    pub min_us: u64,
    pub p50_us: u64,
    pub max_us: u64,
    pub p95_us: Option<u64>,
    pub p95_supported: bool,
    pub evidence: EvidenceStrengthV1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EvidenceStrengthV1 {
    Directional,
    DistributionSupported,
}

/// Whether each measurement is present in each layer (ADR 0039), and whether the
/// page-cache eviction of a page-cache-cold point ran. The eviction statement is
/// written only when it is not the default absence, so every earlier record reads
/// and re-serializes unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MeasurementLayerPresenceV1 {
    pub logical: LayerMeasurementsV1,
    pub physical: LayerMeasurementsV1,
    #[serde(
        default = "page_cache_eviction_not_requested",
        skip_serializing_if = "is_page_cache_eviction_not_requested"
    )]
    pub page_cache_eviction: MeasurementPresenceV1,
}

/// The presence an earlier record carries for the page-cache eviction: none
/// asked for it.
pub(crate) fn page_cache_eviction_not_requested() -> MeasurementPresenceV1 {
    MeasurementPresenceV1::Absent {
        reason: MeasurementAbsenceReasonV1::PageCacheEvictionNotRequested,
    }
}

fn is_page_cache_eviction_not_requested(presence: &MeasurementPresenceV1) -> bool {
    *presence == page_cache_eviction_not_requested()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LayerMeasurementsV1 {
    pub counts: MeasurementPresenceV1,
    pub calibration: MeasurementPresenceV1,
    pub request_timing: MeasurementPresenceV1,
    pub concurrency_witness: MeasurementPresenceV1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "kebab-case", deny_unknown_fields)]
pub enum MeasurementPresenceV1 {
    Observed,
    Absent { reason: MeasurementAbsenceReasonV1 },
    NotApplicable { reason: MeasurementAbsenceReasonV1 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MeasurementAbsenceReasonV1 {
    ServerCountersNotExposed,
    PhysicalAttemptsNotObservableAtLogicalWrappingSeam,
    LogicalCalibrationNotRun,
    PhysicalCalibrationNotRun,
    LogicalRequestTimingNotCaptured,
    PhysicalRequestTimingNotCaptured,
    LogicalConcurrencyWitnessUndefined,
    PhysicalConcurrencyWitnessNotCaptured,
    /// The run did not ask for page-cache-cold; the page cache held whatever
    /// the restore or the previous repetition left in it.
    PageCacheEvictionNotRequested,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimPolicyV1 {
    pub floor_multiplier_millis: u32,
}

/// Stable, path-addressed refusal from record construction or loading.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RecordError {
    pub code: &'static str,
    pub path: String,
    pub message: String,
}

impl RecordError {
    pub(crate) fn new(
        code: &'static str,
        path: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            path: path.into(),
            message: message.into(),
        }
    }
}

impl Display for RecordError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} at {}: {}",
            self.code, self.path, self.message
        )
    }
}

impl Error for RecordError {}

pub type RecordResult<T> = Result<T, RecordError>;

/// Bind durable SUT identity to the exact worker build attested by the runner.
pub(crate) fn sut_identity_for_build(
    build: &crate::runner::BuildEvidence,
) -> RecordResult<SutIdentityV1> {
    let sut = sut_identity_from_build(build)?;
    validate_sut(&sut)?;
    Ok(sut)
}

pub(crate) fn sut_identity_from_build(
    build: &crate::runner::BuildEvidence,
) -> RecordResult<SutIdentityV1> {
    let worker_executable_sha256 = build.worker_executable_sha256.clone().ok_or_else(|| {
        RecordError::new(
            "missing_worker_attestation",
            "build.worker_executable_sha256",
            "a durable timing record requires an attested worker executable",
        )
    })?;
    let sut = SutIdentityV1 {
        package_version: env!("CARGO_PKG_VERSION").to_string(),
        source_commit: build.source_commit.clone(),
        source_tree_dirty: build.source_tree_dirty,
        build: BuildIdentityV1 {
            profile: build.cargo_profile.clone(),
            cargo_opt_level: build.cargo_opt_level.clone(),
            debug_assertions: build.debug_assertions,
            target_triple: build.target_triple.clone(),
            rustc_version: build.rustc_version.clone(),
            declared_release_lto: build.declared_release_lto.clone(),
            declared_release_codegen_units: build.declared_release_codegen_units,
            declared_release_strip: build.declared_release_strip,
            cargo_encoded_rustflags_present: build.cargo_encoded_rustflags_present,
            release_profile_environment_overrides_supported: build
                .release_profile_environment_overrides_supported,
            effective_codegen_options_proved: build.effective_codegen_options_proved,
            worker_executable_sha256,
        },
        engine: EngineConfigurationV1 {
            feature_flags: build.engine_feature_flags.clone(),
            enabled_techniques: build.enabled_techniques.clone(),
            lance_mem_pool_size: build.effective_lance_mem_pool_size.clone(),
        },
    };
    Ok(sut)
}

pub(crate) fn validate_invocation(invocation: &InvocationIdentityV1) -> RecordResult<()> {
    let invocation_time = ulid_timestamp_ms(&invocation.invocation_id).ok_or_else(|| {
        RecordError::new(
            "invalid_invocation_id",
            "invocation.invocation_id",
            "invocation id must be a canonical 26-character uppercase Crockford ULID",
        )
    })?;
    let session_time = ulid_timestamp_ms(&invocation.session_id).ok_or_else(|| {
        RecordError::new(
            "invalid_session_id",
            "invocation.session_id",
            "session id must be a canonical 26-character uppercase Crockford ULID",
        )
    })?;
    if invocation.invocation_id == invocation.session_id {
        return Err(RecordError::new(
            "invocation_session_collision",
            "invocation",
            "invocation id and session id must be distinct",
        ));
    }
    if invocation_time != invocation.invoked_at_unix_ms {
        return Err(RecordError::new(
            "invocation_timestamp_mismatch",
            "invocation.invoked_at_unix_ms",
            format!(
                "timestamp is {}, but the invocation ULID encodes {invocation_time}",
                invocation.invoked_at_unix_ms
            ),
        ));
    }
    if session_time > invocation_time {
        return Err(RecordError::new(
            "session_after_invocation",
            "invocation.session_id",
            "session ULID timestamp cannot be later than its invocation",
        ));
    }
    Ok(())
}

pub(crate) fn validate_sut(sut: &SutIdentityV1) -> RecordResult<()> {
    if sut.source_tree_dirty {
        return Err(RecordError::new(
            "dirty_source_tree",
            "sut.source_tree_dirty",
            "source-commit provenance is incomplete for a binary built from an uncommitted tree",
        ));
    }
    validate_harness(sut)
}

/// The harness build that drove a product binary: a release worker with
/// complete provenance, its `source_tree_dirty` recorded as it was, since the
/// measured binary is the product's, not this one.
pub(crate) fn validate_harness(sut: &SutIdentityV1) -> RecordResult<()> {
    validate_text(&sut.package_version, "sut.package_version")?;
    if !valid_lower_hex(&sut.source_commit, &[40, 64]) {
        return Err(RecordError::new(
            "invalid_source_commit",
            "sut.source_commit",
            "source commit must be exactly 40 or 64 lowercase hexadecimal characters",
        ));
    }
    if sut.build.profile != "release"
        || sut.build.cargo_opt_level != "2"
        || sut.build.debug_assertions
        || sut.build.declared_release_lto != "thin"
        || sut.build.declared_release_codegen_units != 16
        || !sut.build.declared_release_strip
        || sut.build.cargo_encoded_rustflags_present
        || !sut.build.release_profile_environment_overrides_supported
        || sut.build.effective_codegen_options_proved
    {
        return Err(RecordError::new(
            "non_release_timing_record",
            "sut.build",
            "wall-clock records require Cargo profile=release, Cargo opt-level=2, debug-assertions=false, the checked-in release declaration, no build-script-visible encoded Rust flags, supported release-profile environment overrides, and an explicit false effective-codegen proof until controlled receipts exist",
        ));
    }
    validate_text(&sut.build.target_triple, "sut.build.target_triple")?;
    validate_text(&sut.build.rustc_version, "sut.build.rustc_version")?;
    validate_sha256(
        &sut.build.worker_executable_sha256,
        "sut.build.worker_executable_sha256",
    )?;
    validate_engine_configuration(&sut.engine)?;
    let canonical = serde_json::to_vec(sut).map_err(|error| {
        RecordError::new(
            "sut_identity_serialization_failed",
            "sut",
            format!("could not serialize the canonical SUT identity: {error}"),
        )
    })?;
    if canonical.len() > MAX_SUT_IDENTITY_BYTES {
        return Err(RecordError::new(
            "sut_identity_too_large",
            "sut",
            format!(
                "canonical SUT identity is {} bytes; record-v1 permits at most {MAX_SUT_IDENTITY_BYTES} so every valid record remains projectable",
                canonical.len()
            ),
        ));
    }
    Ok(())
}

pub(crate) fn validate_engine_configuration(engine: &EngineConfigurationV1) -> RecordResult<()> {
    validate_sorted_strings(&engine.feature_flags, "sut.engine.feature_flags")?;
    validate_sorted_strings(&engine.enabled_techniques, "sut.engine.enabled_techniques")
}

pub(crate) fn validate_backend(
    declared: &Backend,
    observed: &ObservedBackendV1,
) -> RecordResult<()> {
    match (declared, observed) {
        (
            Backend::LocalFs {
                filesystem: declared_filesystem,
                storage_class: declared_storage,
            },
            ObservedBackendV1::LocalFs {
                filesystem,
                storage_class,
                storage_protocol,
                probe,
            },
        ) if declared_filesystem == filesystem && declared_storage == storage_class => {
            validate_text(storage_protocol, "backend.storage_protocol")?;
            validate_text(probe, "backend.probe")?;
            Ok(())
        }
        (
            Backend::S3 {
                implementation: declared_implementation,
                implementation_version: declared_version,
                region: declared_region,
                storage_class: declared_class,
                versioning: declared_versioning,
                image_digest: declared_digest,
            },
            ObservedBackendV1::S3 {
                implementation,
                implementation_version,
                region,
                storage_class,
                versioning,
                image_digest,
                probe,
            },
        ) if declared_implementation == implementation
            && declared_version == implementation_version
            && declared_region == region
            && declared_class == storage_class
            && declared_versioning == versioning
            && declared_digest == image_digest =>
        {
            for (value, path) in [
                (implementation_version, "backend.implementation_version"),
                (region, "backend.region"),
                (storage_class, "backend.storage_class"),
                (probe, "backend.probe"),
            ] {
                validate_text(value, path)?;
            }
            if let Some(digest) = image_digest {
                validate_image_digest(digest, "backend.image_digest")?;
            }
            Ok(())
        }
        _ => Err(RecordError::new(
            "backend_identity_mismatch",
            "backend",
            "observed backend identity does not exactly match the run-spec declaration",
        )),
    }
}

/// Revalidate the counter algebra consumed by the V1 projection.
///
/// This keeps archive validity at least as strict as projection input: a
/// canonical record must not overflow either projected per-plane total, and
/// control mutation subcategories must remain a partitioned subset of the
/// aggregate mutation counter emitted by the engine wrapper.
pub(crate) fn validate_call_totals(
    index: usize,
    manifest: LogicalCallCounts,
    table: LogicalCallCounts,
    control: &ControlCallObservation,
) -> RecordResult<()> {
    let sample_path = format!("measurements.raw_samples[{index}]");
    let manifest = checked_lance_call_total(
        manifest,
        &format!("{sample_path}.logical_store_calls.manifest"),
    )?;
    let table =
        checked_lance_call_total(table, &format!("{sample_path}.logical_store_calls.table"))?;
    manifest.checked_add(table).ok_or_else(|| {
        RecordError::new(
            "logical_call_count_overflow",
            format!("{sample_path}.logical_store_calls"),
            "projected Lance data-plane logical call total does not fit u64",
        )
    })?;

    let classified_mutations = control
        .write_text
        .checked_add(control.delete)
        .ok_or_else(|| {
            RecordError::new(
                "control_call_count_inconsistent",
                format!("{sample_path}.control_store_calls"),
                "write_text + delete mutation subcategories do not fit u64",
            )
        })?;
    if classified_mutations > control.mutation_calls {
        return Err(RecordError::new(
            "control_call_count_inconsistent",
            format!("{sample_path}.control_store_calls"),
            "write_text + delete must not exceed the aggregate mutation_calls counter",
        ));
    }
    checked_call_sum(
        [
            control.read_text,
            control.read_text_if_exists,
            control.read_text_versioned,
            control.exists,
            control.list_dir,
            control.mutation_calls,
        ],
        &format!("{sample_path}.control_store_calls"),
        "projected control-plane logical call total",
    )?;
    Ok(())
}

fn checked_lance_call_total(counts: LogicalCallCounts, path: &str) -> RecordResult<u64> {
    checked_call_sum(
        [
            counts.get,
            counts.put,
            counts.put_part,
            counts.head,
            counts.list,
            counts.delete,
            counts.copy,
            counts.rename,
            counts.multipart_complete,
            counts.multipart_abort,
        ],
        path,
        "projected Lance logical call total",
    )
}

fn checked_call_sum(
    values: impl IntoIterator<Item = u64>,
    path: &str,
    noun: &str,
) -> RecordResult<u64> {
    let mut total = 0_u64;
    for value in values {
        total = total.checked_add(value).ok_or_else(|| {
            RecordError::new(
                "logical_call_count_overflow",
                path,
                format!("{noun} does not fit u64"),
            )
        })?;
    }
    Ok(total)
}

pub(crate) fn v1_layer_presence() -> MeasurementLayerPresenceV1 {
    MeasurementLayerPresenceV1 {
        logical: LayerMeasurementsV1 {
            counts: MeasurementPresenceV1::Observed,
            calibration: MeasurementPresenceV1::Absent {
                reason: MeasurementAbsenceReasonV1::LogicalCalibrationNotRun,
            },
            request_timing: MeasurementPresenceV1::Absent {
                reason: MeasurementAbsenceReasonV1::LogicalRequestTimingNotCaptured,
            },
            concurrency_witness: MeasurementPresenceV1::NotApplicable {
                reason: MeasurementAbsenceReasonV1::LogicalConcurrencyWitnessUndefined,
            },
        },
        physical: LayerMeasurementsV1 {
            counts: MeasurementPresenceV1::Absent {
                reason:
                    MeasurementAbsenceReasonV1::PhysicalAttemptsNotObservableAtLogicalWrappingSeam,
            },
            calibration: MeasurementPresenceV1::Absent {
                reason: MeasurementAbsenceReasonV1::PhysicalCalibrationNotRun,
            },
            request_timing: MeasurementPresenceV1::Absent {
                reason: MeasurementAbsenceReasonV1::PhysicalRequestTimingNotCaptured,
            },
            concurrency_witness: MeasurementPresenceV1::Absent {
                reason: MeasurementAbsenceReasonV1::PhysicalConcurrencyWitnessNotCaptured,
            },
        },
        page_cache_eviction: page_cache_eviction_not_requested(),
    }
}

fn validate_sorted_strings(values: &[String], path: &str) -> RecordResult<()> {
    for (index, value) in values.iter().enumerate() {
        validate_text(value, &format!("{path}[{index}]"))?;
    }
    if values.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(RecordError::new(
            "non_canonical_string_set",
            path,
            "values must be strictly sorted and unique",
        ));
    }
    Ok(())
}

pub(crate) fn validate_text(value: &str, path: &str) -> RecordResult<()> {
    if value.is_empty()
        || value.len() > MAX_TEXT_BYTES
        || value.trim() != value
        || value.chars().any(char::is_control)
    {
        return Err(RecordError::new(
            "invalid_record_text",
            path,
            format!(
                "value must be non-empty, trimmed, control-free UTF-8 of at most {MAX_TEXT_BYTES} bytes"
            ),
        ));
    }
    Ok(())
}

pub(crate) fn validate_acquisition_error_code(value: &str, path: &str) -> RecordResult<()> {
    if value.is_empty() || value.len() > MAX_ACQUISITION_ERROR_CODE_BYTES || !value.is_ascii() {
        return Err(RecordError::new(
            "invalid_acquisition_error_code",
            path,
            format!(
                "error code must be a non-empty canonical ASCII token of at most {MAX_ACQUISITION_ERROR_CODE_BYTES} bytes"
            ),
        ));
    }

    let mut segment_start = true;
    for byte in value.bytes() {
        if segment_start {
            if !byte.is_ascii_lowercase() {
                return Err(RecordError::new(
                    "invalid_acquisition_error_code",
                    path,
                    "error-code segments must start with a lowercase ASCII letter",
                ));
            }
            segment_start = false;
        } else if byte == b'_' {
            segment_start = true;
        } else if !byte.is_ascii_lowercase() && !byte.is_ascii_digit() {
            return Err(RecordError::new(
                "invalid_acquisition_error_code",
                path,
                "error codes may contain only lowercase ASCII letters, digits, and single underscores between segments",
            ));
        }
    }
    if segment_start {
        return Err(RecordError::new(
            "invalid_acquisition_error_code",
            path,
            "error codes must not end with an underscore or contain empty segments",
        ));
    }
    Ok(())
}

pub(crate) fn validate_sha256(value: &str, path: &str) -> RecordResult<()> {
    if !valid_lower_hex(value, &[64]) {
        return Err(RecordError::new(
            "invalid_sha256",
            path,
            "digest must be exactly 64 lowercase hexadecimal characters",
        ));
    }
    Ok(())
}

fn validate_image_digest(value: &str, path: &str) -> RecordResult<()> {
    let Some(digest) = value.strip_prefix("sha256:") else {
        return Err(RecordError::new(
            "invalid_image_digest",
            path,
            "image digest must be exactly lowercase sha256:<64hex>",
        ));
    };
    if !valid_lower_hex(digest, &[64]) {
        return Err(RecordError::new(
            "invalid_image_digest",
            path,
            "image digest must be exactly lowercase sha256:<64hex>",
        ));
    }
    Ok(())
}

pub(crate) fn valid_lower_hex(value: &str, lengths: &[usize]) -> bool {
    lengths.contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn ulid_timestamp_ms(value: &str) -> Option<u64> {
    if value.len() != 26 || !value.is_ascii() {
        return None;
    }
    let mut timestamp = 0_u64;
    for (index, byte) in value.bytes().enumerate() {
        let digit = crockford_value(byte)?;
        if index == 0 && digit > 7 {
            return None;
        }
        if index < 10 {
            timestamp = timestamp.checked_mul(32)?.checked_add(u64::from(digit))?;
        }
    }
    Some(timestamp)
}

fn crockford_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'A'..=b'H' => Some(byte - b'A' + 10),
        b'J'..=b'K' => Some(byte - b'J' + 18),
        b'M'..=b'N' => Some(byte - b'M' + 20),
        b'P'..=b'T' => Some(byte - b'P' + 22),
        b'V'..=b'Z' => Some(byte - b'V' + 27),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {

    use super::*;
    use crate::gqt_record::{GqtRunRecordV1, GqtSutIdentityV1, canonical_bytes, parse, validate};
    use crate::machine::{MACHINE_IDENTITY_FORMAT_VERSION, MachineIdentityV1};

    pub(crate) fn invocation(entropy: u8) -> InvocationIdentityV1 {
        const INVOCATION_TIME_MS: u64 = 1_700_000_000_000;
        InvocationIdentityV1 {
            invocation_id: ulid(INVOCATION_TIME_MS, entropy),
            session_id: ulid(INVOCATION_TIME_MS - 10, b'B'),
            invoked_at_unix_ms: INVOCATION_TIME_MS,
        }
    }

    pub(crate) fn backend() -> ObservedBackendV1 {
        ObservedBackendV1::LocalFs {
            filesystem: LocalFilesystem::Apfs,
            storage_class: LocalStorageClass::NvmeSsd,
            storage_protocol: "Apple Fabric".to_string(),
            probe: "macos-df-diskutil-v1".to_string(),
        }
    }

    pub(crate) fn sut() -> SutIdentityV1 {
        SutIdentityV1 {
            package_version: env!("CARGO_PKG_VERSION").to_string(),
            source_commit: "a".repeat(40),
            source_tree_dirty: false,
            build: BuildIdentityV1 {
                profile: "release".to_string(),
                cargo_opt_level: "2".to_string(),
                debug_assertions: false,
                target_triple: "aarch64-apple-darwin".to_string(),
                rustc_version: "rustc 1.97.1".to_string(),
                declared_release_lto: "thin".to_string(),
                declared_release_codegen_units: 16,
                declared_release_strip: true,
                cargo_encoded_rustflags_present: false,
                release_profile_environment_overrides_supported: true,
                effective_codegen_options_proved: false,
                worker_executable_sha256: "b".repeat(64),
            },
            engine: EngineConfigurationV1 {
                feature_flags: Vec::new(),
                enabled_techniques: Vec::new(),
                lance_mem_pool_size: EffectiveEnvironmentValue::Unset,
            },
        }
    }

    pub(crate) fn machine() -> MachineIdentityV1 {
        MachineIdentityV1 {
            format_version: MACHINE_IDENTITY_FORMAT_VERSION,
            os_name: "macos".to_string(),
            os_version: "15.6".to_string(),
            kernel_version: "24.6.0".to_string(),
            architecture: "aarch64".to_string(),
            cpu_model: "Apple M3".to_string(),
            logical_cores: 8,
            physical_cores: 8,
            total_memory_bytes: 16 * 1024 * 1024 * 1024,
            resource_control: crate::machine::ResourceControlV1::MacosNative,
            scheduling: crate::machine::SchedulingIdentityV1 {
                nice_level: 0,
                policy: crate::machine::SchedulerPolicyV1::Other,
                priority: 31,
                reset_on_fork: false,
            },
            resource_limits: crate::machine::ResourceLimitIdentityV1 {
                scope_version: crate::machine::RESOURCE_LIMIT_SCOPE_VERSION,
                values_sha256: "c".repeat(64),
            },
            machine_label: format!("hostname-sha256:{}", "0".repeat(64)),
        }
    }

    fn ulid(timestamp_ms: u64, entropy: u8) -> String {
        const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
        let mut encoded = [b'0'; 26];
        let mut remaining = timestamp_ms;
        for index in (0..10).rev() {
            encoded[index] = ALPHABET[(remaining % 32) as usize];
            remaining /= 32;
        }
        encoded[10..].fill(entropy);
        String::from_utf8(encoded.to_vec()).unwrap()
    }

    /// Build one real, verified GQT sample for the persistence tests. Keep its
    /// runtime separate from any runtime or fault injection owned by the test.
    pub(crate) fn valid_record_fixture() -> GqtRunRecordV1 {
        static RECORD: std::sync::LazyLock<GqtRunRecordV1> = std::sync::LazyLock::new(|| {
            std::thread::spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(crate::gqt_tests::authority_fixture())
            })
            .join()
            .unwrap()
        });
        RECORD.clone()
    }

    #[test]
    fn censored_terminal_code_is_a_bounded_canonical_token() {
        for valid in ["worker_timeout", "worker_v2_timeout", "a", "a1"] {
            AcquisitionTerminalV1::new(1, AcquisitionTerminalStageV1::Runner, valid).unwrap();
        }

        for invalid in [
            "",
            "Worker_timeout",
            "worker-timeout",
            "worker__timeout",
            "worker_timeout_",
            "worker timeout",
            "worker_2timeout",
            "wörker_timeout",
        ] {
            assert_eq!(
                AcquisitionTerminalV1::new(1, AcquisitionTerminalStageV1::Runner, invalid,)
                    .unwrap_err()
                    .code,
                "invalid_acquisition_error_code",
                "invalid token {invalid:?} must fail closed",
            );
        }

        assert_eq!(
            AcquisitionTerminalV1::new(
                1,
                AcquisitionTerminalStageV1::Runner,
                "a".repeat(MAX_ACQUISITION_ERROR_CODE_BYTES + 1),
            )
            .unwrap_err()
            .code,
            "invalid_acquisition_error_code",
        );
    }

    #[test]
    fn acquisition_terminal_stage_serialization_is_closed_and_canonical() {
        assert_eq!(
            serde_json::to_string(&AcquisitionTerminalStageV1::StructuredFailureReap).unwrap(),
            r#""structured-failure-reap""#,
        );
        assert!(
            serde_json::from_str::<AcquisitionTerminalStageV1>(r#""arbitrary prose""#).is_err()
        );
    }

    #[test]
    fn invocation_ulid_timestamp_and_sorted_configuration_are_enforced() {
        let mut id = invocation(b'A');
        id.invoked_at_unix_ms += 1;
        assert_eq!(
            validate_invocation(&id).unwrap_err().code,
            "invocation_timestamp_mismatch"
        );
        let mut build = sut();
        build.engine.feature_flags = vec!["z".into(), "a".into()];
        assert_eq!(
            validate_sut(&build).unwrap_err().code,
            "non_canonical_string_set"
        );
        for (mutate, expected) in [
            (
                (|s: &mut SutIdentityV1| s.source_tree_dirty = true) as fn(&mut SutIdentityV1),
                "dirty_source_tree",
            ),
            (
                |s| s.build.cargo_encoded_rustflags_present = true,
                "non_release_timing_record",
            ),
            (
                |s| s.build.effective_codegen_options_proved = true,
                "non_release_timing_record",
            ),
        ] {
            let mut build = sut();
            mutate(&mut build);
            assert_eq!(validate_sut(&build).unwrap_err().code, expected);
        }
    }

    #[test]
    fn sut_identity_budget_keeps_every_valid_record_projectable() {
        let mut build = sut();
        build.engine.feature_flags = (0..12)
            .map(|index| format!("feature-{index:04}-{}", "x".repeat(980)))
            .collect();
        assert_eq!(
            validate_sut(&build).unwrap_err().code,
            "sut_identity_too_large"
        );
    }

    #[test]
    fn compatible_s3_image_digest_uses_the_case_contract() {
        let digest = format!("sha256:{}", "d".repeat(64));
        let declared = Backend::S3 {
            implementation: S3Implementation::Minio,
            implementation_version: "RELEASE.2026-08-26".to_string(),
            region: "local".to_string(),
            storage_class: "erasure-coded".to_string(),
            versioning: S3Versioning::Enabled,
            image_digest: Some(digest.clone()),
        };
        let observed = ObservedBackendV1::S3 {
            implementation: S3Implementation::Minio,
            implementation_version: "RELEASE.2026-08-26".to_string(),
            region: "local".to_string(),
            storage_class: "erasure-coded".to_string(),
            versioning: S3Versioning::Enabled,
            image_digest: Some(digest),
            probe: "minio-admin-info-v1".to_string(),
        };

        validate_backend(&declared, &observed).unwrap();
    }

    #[tokio::test]
    async fn maximum_escaped_identities_publish_and_rebuild_the_projection() {
        let mut record = crate::gqt_tests::authority_fixture().await;
        let escaped_fact = "\\".repeat(MAX_TEXT_BYTES);
        record.run.case_id = "a".repeat(128);
        record.backend = Some(ObservedBackendV1::LocalFs {
            filesystem: LocalFilesystem::Apfs,
            storage_class: LocalStorageClass::NvmeSsd,
            storage_protocol: escaped_fact.clone(),
            probe: escaped_fact.clone(),
        });
        let GqtSutIdentityV1::Embedded(sut) = &mut record.sut else {
            panic!("embedded fixture")
        };
        // Fill every repeated SUT string first, then use a feature flag to
        // approach the aggregate cap. Backslashes are the worst JSON case:
        // serde escapes them once in `sut_json` and again in the RunRow.
        sut.package_version = escaped_fact.clone();
        sut.source_commit = "a".repeat(64);
        sut.build.target_triple = escaped_fact.clone();
        sut.build.rustc_version = escaped_fact.clone();
        let mut feature = "f".to_string();
        loop {
            let candidate = format!("{feature}\\");
            if candidate.len() > MAX_TEXT_BYTES {
                break;
            }
            sut.engine.feature_flags = vec![candidate.clone()];
            if serde_json::to_vec(sut).unwrap().len() > MAX_SUT_IDENTITY_BYTES {
                break;
            }
            feature = candidate;
        }
        sut.engine.feature_flags = vec![feature];
        let sut_bytes = serde_json::to_vec(sut).unwrap().len();
        assert!(sut_bytes <= MAX_SUT_IDENTITY_BYTES);
        assert!(
            sut_bytes >= MAX_SUT_IDENTITY_BYTES - 2,
            "adversarial SUT should reach the byte boundary, got {sut_bytes}"
        );

        // Machine facts are projected individually. Maximize every free-form
        // fact that remains semantically valid for the macOS identity shape.

        let machine = record.machine.as_mut().unwrap();
        machine.os_version = escaped_fact.clone();
        machine.kernel_version = escaped_fact.clone();
        machine.architecture = escaped_fact.clone();
        machine.cpu_model = escaped_fact;
        machine.total_memory_bytes = u64::MAX;

        // Maximize the scalar widths which survive into RunRow summaries. The
        // full sample vector is intentionally not projected.

        let ordinal = record.run.run_spec.measured_step.ordinal;
        for sample in &mut record.measurements.raw_samples {
            sample.elapsed_us = u64::MAX;
            sample
                .steps
                .iter_mut()
                .find(|step| step.ordinal == ordinal)
                .unwrap()
                .elapsed_us = u64::MAX;
            let calls = sample.logical_store_calls.as_mut().unwrap();
            calls.manifest = LogicalCallCounts {
                get: u64::MAX,
                ..Default::default()
            };
            calls.table = LogicalCallCounts::default();
            sample.control_store_calls = Some(ControlCallObservation {
                read_text: u64::MAX,
                read_text_if_exists: 0,
                read_text_versioned: 0,
                exists: 0,
                list_dir: 0,
                mutation_calls: 0,
                write_text: 0,
                delete: 0,
            });
        }
        record.measurements.wall_clock =
            crate::gqt_record::summarize(&record.measurements.raw_samples).unwrap();
        validate(&record).unwrap();
        let archive = tempfile::tempdir().unwrap();
        crate::archive::publish_record(archive.path(), &record).unwrap();
        let projection_parent = tempfile::tempdir().unwrap();
        let projection = projection_parent.path().join("projection");
        let built = crate::projection::rebuild_projection(archive.path(), &projection)
            .await
            .unwrap();
        assert_eq!(built.record_count, 1);
        assert_eq!(built.point_count, 1);
    }

    #[test]
    fn canonical_record_rejects_reencoding_unknown_fields_and_duplicate_members() {
        let record = valid_record_fixture();
        let bytes = canonical_bytes(&record).unwrap();
        assert_eq!(parse(&bytes).unwrap().record(), &record);
        assert_eq!(bytes, canonical_bytes(&record).unwrap());
        assert!(parse(&serde_json::to_vec_pretty(&record).unwrap()).is_err());
        let mut value = serde_json::to_value(&record).unwrap();
        value["unexpected"] = true.into();
        assert!(parse(&serde_json::to_vec(&value).unwrap()).is_err());
        let text = String::from_utf8(bytes).unwrap();
        let duplicate = text.replacen('{', r#"{"format_version":1,"#, 1);
        assert!(parse(duplicate.as_bytes()).is_err());
    }

    #[test]
    fn twenty_samples_upgrade_tail_and_summary_evidence_together() {
        let mut record = valid_record_fixture();
        let ordinal = record.run.run_spec.measured_step.ordinal;
        for repetition in 2..=20 {
            let mut sample = record.measurements.raw_samples[0].clone();
            sample.repetition = repetition;
            sample.elapsed_us = u64::from(repetition) + 10;
            sample
                .steps
                .iter_mut()
                .find(|step| step.ordinal == ordinal)
                .unwrap()
                .elapsed_us = sample.elapsed_us;
            record.measurements.raw_samples.push(sample);
        }
        record.acquisition.requested_repetitions = 20;
        record.acquisition.observed_repetitions = 20;
        record.measurements.wall_clock =
            crate::gqt_record::summarize(&record.measurements.raw_samples).unwrap();

        validate(&record).unwrap();
        assert!(record.measurements.wall_clock.p95_supported);
        assert!(record.measurements.wall_clock.p95_us.is_some());
        assert_eq!(
            record.measurements.wall_clock.evidence,
            EvidenceStrengthV1::DistributionSupported
        );
    }
}
