//! Local credential and version reports.

use crate::output::write_json;
use color_eyre::eyre::Result;
use serde::Serialize;
use std::io::Write;

/// The version this binary reports, `omnigraph --version` included
/// ([`omnigraph_api_types::build`]).
pub(crate) static PACKAGE_VERSION: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    omnigraph_api_types::build::reported_version(env!("CARGO_PKG_VERSION"))
});

/// What this binary speaks, learned without contacting a server: the
/// `omnigraph-api` value a server must match exactly, and the storage
/// formats it writes and serves.
#[derive(Debug, Serialize)]
pub(crate) struct VersionOutput {
    pub(crate) version: String,
    /// `stable` or `edge` for a release archive; null for any other build.
    pub(crate) channel: Option<&'static str>,
    /// The full commit a packaged build was compiled from; null otherwise.
    pub(crate) commit: Option<&'static str>,
    /// The declaration `/healthz` serves: API envelope range, GQ
    /// language, storage range and capabilities, from one table.
    #[serde(flatten)]
    pub(crate) declaration: omnigraph_api_types::compat::Declaration,
    /// Versions of the machine-readable CLI command contracts.
    pub(crate) protocols: ProtocolVersionsOutput,
    /// The process CPU budget and the size of every pool derived from it.
    pub(crate) cpu_budget: Option<omnigraph_api_types::CpuBudgetOutput>,
}

#[derive(Debug, Serialize)]
pub(crate) struct ProtocolVersionsOutput {
    pub(crate) studio: u32,
    pub(crate) target: u32,
    pub(crate) credential: u32,
    pub(crate) access: u32,
}

impl VersionOutput {
    pub(crate) fn current() -> Self {
        Self {
            version: PACKAGE_VERSION.clone(),
            channel: omnigraph_api_types::build::RELEASE_CHANNEL,
            commit: omnigraph_api_types::build::SOURCE_COMMIT,
            declaration: omnigraph_api_types::compat::Declaration::cli(),
            protocols: ProtocolVersionsOutput {
                studio: crate::targets::STUDIO_PROTOCOL,
                target: crate::targets::TARGET_PROTOCOL,
                credential: crate::targets::CREDENTIAL_PROTOCOL,
                access: crate::targets::ACCESS_PROTOCOL,
            },
            cpu_budget: omnigraph::cpu_budget::installed()
                .and_then(omnigraph_api_types::CpuBudgetOutput::from_report),
        }
    }
}

/// `omnigraph version`: the JSON object, or the report
/// `omnigraph-server --version` prints too.
pub(crate) fn write_version(json: bool, stdout: &mut dyn Write) -> Result<()> {
    if json {
        return write_json(&VersionOutput::current(), stdout);
    }
    writeln!(
        stdout,
        "omnigraph {}",
        omnigraph_api_types::build::version_report(
            env!("CARGO_PKG_VERSION"),
            &omnigraph_api_types::compat::Declaration::cli().api,
        )
    )?;
    Ok(())
}
