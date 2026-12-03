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
/// `omnigraph-http-api` value a server must match exactly, and the storage
/// formats it writes and serves.
#[derive(Debug, Serialize)]
pub(crate) struct VersionOutput {
    pub(crate) version: String,
    /// `stable` or `edge` for a release archive; null for any other build.
    pub(crate) channel: Option<&'static str>,
    /// The full commit a packaged build was compiled from; null otherwise.
    pub(crate) commit: Option<&'static str>,
    pub(crate) http_contract: &'static str,
    /// Versions of the machine-readable CLI command contracts.
    pub(crate) protocols: ProtocolVersionsOutput,
    pub(crate) internal_schema: InternalSchemaOutput,
    /// The process CPU budget and the size of every pool derived from it.
    pub(crate) cpu_budget: Option<omnigraph_api_types::CpuBudgetOutput>,
    /// The allocator this binary was built with.
    pub(crate) allocator: AllocatorOutput,
}

#[derive(Debug, Serialize)]
pub(crate) struct ProtocolVersionsOutput {
    pub(crate) studio: u32,
    pub(crate) target: u32,
    pub(crate) credential: u32,
    pub(crate) access: u32,
}

#[derive(Debug, Serialize)]
pub(crate) struct InternalSchemaOutput {
    /// The stamp of a graph this binary creates, the highest it writes.
    pub(crate) writes: u32,
    /// The inclusive range of stamps normal open serves, lowest first.
    pub(crate) serves: [u32; 2],
}

#[derive(Debug, Serialize)]
pub(crate) struct AllocatorOutput {
    /// `jemalloc`, or `system` for the platform allocator.
    pub(crate) name: &'static str,
    /// The page size jemalloc was built for, in bytes; null for `system`.
    pub(crate) page_size: Option<usize>,
}

impl VersionOutput {
    pub(crate) fn current() -> Self {
        Self {
            version: PACKAGE_VERSION.clone(),
            channel: omnigraph_api_types::build::RELEASE_CHANNEL,
            commit: omnigraph_api_types::build::SOURCE_COMMIT,
            http_contract: omnigraph_api_types::HTTP_API_CONTRACT,
            protocols: ProtocolVersionsOutput {
                studio: crate::targets::STUDIO_PROTOCOL,
                target: crate::targets::TARGET_PROTOCOL,
                credential: crate::targets::CREDENTIAL_PROTOCOL,
                access: crate::targets::ACCESS_PROTOCOL,
            },
            internal_schema: InternalSchemaOutput {
                writes: omnigraph_api_types::build::INTERNAL_SCHEMA_WRITES,
                serves: omnigraph_api_types::build::INTERNAL_SCHEMA_SERVES,
            },
            cpu_budget: omnigraph::cpu_budget::installed()
                .and_then(omnigraph_api_types::CpuBudgetOutput::from_report),
            allocator: {
                let report = omnigraph_allocator::report();
                AllocatorOutput {
                    name: report.name,
                    page_size: report.page_size,
                }
            },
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
        "omnigraph {}\nallocator {}",
        omnigraph_api_types::build::version_report(env!("CARGO_PKG_VERSION")),
        omnigraph_allocator::report()
    )?;
    Ok(())
}
