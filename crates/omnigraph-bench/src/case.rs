//! A case binds a GQT dataset and workload to an environment and protocol.
use std::path::Path;

use serde::{Deserialize, Deserializer, Serialize};

use crate::gqt_case::{self, GqtCaseV1, PlannedGqt};
use crate::model::{Diagnostic, ValidationOutcome, declared_version, read_yaml_file, strict_yaml};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Backend {
    LocalFs {
        filesystem: LocalFilesystem,
        storage_class: LocalStorageClass,
    },
    S3 {
        implementation: S3Implementation,
        implementation_version: String,
        region: String,
        storage_class: String,
        versioning: S3Versioning,
        image_digest: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LocalFilesystem {
    Apfs,
    Ext4,
    Xfs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LocalStorageClass {
    NvmeSsd,
    SataSsd,
    NetworkBlock,
    RamDisk,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum S3Implementation {
    AwsS3,
    Minio,
    Rustfs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum S3Versioning {
    Enabled,
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum NetworkPosition {
    SameHost,
    SameRegion,
    Remote,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheCondition {
    pub process: ProcessLifecycle,
    pub engine: EnginePreparation,
    pub page_cache: PageCacheCondition,
    pub program: WarmupProgram,
    pub iterations: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProcessLifecycle {
    FreshPerRepetition,
    LongRunningServer,
    /// The clone reset level: every step of the program is its own
    /// `omnigraph` process, so the measured step always opens the graph
    /// anew and a preparation read warms only the page cache.
    FreshPerStep,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EnginePreparation {
    Uncontrolled,
    PreparationOnly,
    WarmedByProgram,
    ReopenedAfterProgram,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PageCacheCondition {
    Uncontrolled,
    ProgramConditioned,
    /// The fixture's pages were evicted from the kernel's page cache before
    /// the repetition's process started, and none was left resident, so the
    /// measured step read its storage.
    Evicted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WarmupProgram {
    None,
    GqtReadSetV1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Protocol {
    /// Measured-operation deadline. An explicit YAML `null` means no
    /// measurement deadline; the runner's independent supervisor watchdog
    /// remains bounded either way.
    #[serde(deserialize_with = "deserialize_required_optional_deadline")]
    pub deadline_seconds: Option<u64>,
    pub attribution: Attribution,
    pub schedule: Schedule,
    pub reset: ResetMode,
    pub timer: Timer,
}

fn deserialize_required_optional_deadline<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<u64>::deserialize(deserializer)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Attribution {
    PerPhase,
    Off,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Schedule {
    Manual,
    Earned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ResetMode {
    None,
    PlainCopy,
    LocalClonefile,
    S3Versioning,
    /// Each repetition opens an empty graph shallow clone over a frozen
    /// fixture that nothing writes to (under a server the run starts, over a
    /// frozen cluster root); a new point beside the restore levels.
    Clone,
}

impl ResetMode {
    /// The levels that restore the fixture's bytes between repetitions.
    pub fn restores(self) -> bool {
        matches!(self, Self::PlainCopy | Self::LocalClonefile)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Timer {
    Monotonic,
}

impl CacheCondition {
    pub(crate) fn display_label(&self) -> &'static str {
        match (self.engine, self.page_cache) {
            (EnginePreparation::Uncontrolled, _) => "server-uncontrolled",
            (EnginePreparation::PreparationOnly, PageCacheCondition::Evicted) => "page-cache-cold",
            (EnginePreparation::PreparationOnly, _) => "process-cold",
            (EnginePreparation::WarmedByProgram, _) => "warm",
            (EnginePreparation::ReopenedAfterProgram, _) => "post-reopen",
        }
    }
}

pub fn parse_case(source: &str) -> ValidationOutcome<GqtCaseV1> {
    match declared_version(source, "case") {
        Ok(crate::CASE_FORMAT_VERSION) => {}
        Ok(version) => {
            return ValidationOutcome::failure(vec![Diagnostic::error(
                "unsupported_case_version",
                "version",
                format!(
                    "unsupported case version {version}; expected {}",
                    crate::CASE_FORMAT_VERSION
                ),
            )]);
        }
        Err(error) => return ValidationOutcome::failure(vec![error]),
    }
    match strict_yaml(source, "case") {
        Ok(c) => validate_case(c),
        Err(e) => ValidationOutcome::failure(vec![e]),
    }
}

pub fn validate_case(case: GqtCaseV1) -> ValidationOutcome<GqtCaseV1> {
    match gqt_case::validate_definition(&case) {
        Ok(()) => ValidationOutcome::success(case),
        Err(e) => refusal(e),
    }
}

pub fn load_case(path: &Path) -> ValidationOutcome<PlannedGqt> {
    let source = match read_yaml_file(path, "case") {
        Ok(source) => source,
        Err(e) => return ValidationOutcome::failure(vec![e]),
    };
    let case = match parse_case(&source).into_result() {
        Ok(case) => case,
        Err(e) => return ValidationOutcome::failure(e),
    };
    match gqt_case::load(path, case) {
        Ok(plan) => ValidationOutcome::success(plan),
        Err(e) => refusal(e),
    }
}

fn refusal<T>(message: String) -> ValidationOutcome<T> {
    ValidationOutcome::failure(vec![Diagnostic::error("invalid_case", "$", message)])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn case_fields_are_strict_and_the_deadline_is_explicit() {
        let (_directory, catalog) = crate::catalog_tests::setup();
        let case = catalog.plan("custom-tiny-read").unwrap().definition;
        let source = yaml_serde::to_string(&case).unwrap();
        assert_eq!(parse_case(&source).into_result().unwrap(), case);
        for invalid in [
            format!("version: 1\n{source}"),
            format!("unknown: true\n{source}"),
            source.replace("kind: local-fs", "kind: local-fs\n    endpoint: surprise"),
            source.replace("deadline_seconds: 600", ""),
        ] {
            assert_eq!(
                parse_case(&invalid).diagnostics[0].code,
                "invalid_case_yaml"
            );
        }
        let unbounded = source.replace("deadline_seconds: 600", "deadline_seconds: null");
        assert_eq!(
            parse_case(&unbounded)
                .into_result()
                .unwrap()
                .protocol
                .deadline_seconds,
            None
        );
        for seconds in [0, 3601] {
            let invalid = source.replace(
                "deadline_seconds: 600",
                &format!("deadline_seconds: {seconds}"),
            );
            assert_eq!(parse_case(&invalid).diagnostics[0].code, "invalid_case");
        }
    }
}
