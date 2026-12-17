use clap::{Args, Subcommand};
use std::path::PathBuf;

#[derive(Debug, Args)]
pub(crate) struct InitArgs {
    #[arg(long)]
    pub(crate) schema: PathBuf,
    /// Local graph path, `file://` URI or inline `s3://` graph address; a
    /// graph in a cluster is created by `cluster apply`.
    pub(crate) uri: Option<String>,
    /// Replace orphan schema artifacts only after proving that the URI
    /// has no `__manifest`. Without this flag, init refuses a URI that
    /// already holds a graph manifest or any schema artifact. This flag never
    /// overwrites an initialized graph or purges its Lance datasets.
    #[arg(long)]
    pub(crate) force: bool,
}

#[derive(Debug, Args)]
pub(crate) struct LintArgs {
    /// Check one .gq file without changing it
    #[arg(long)]
    pub(crate) query: PathBuf,
    /// Check against this schema file or, if omitted, the target graph's schema
    #[arg(long)]
    pub(crate) schema: Option<PathBuf>,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Debug, Subcommand)]
pub(crate) enum SchemaCommand {
    /// Plan a schema migration against the accepted persisted schema
    Plan {
        #[arg(long)]
        schema: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Apply a supported schema migration to a standalone graph.
    /// Deploy served schemas with `cluster apply --target NAME --config DIR`.
    ///
    /// A drop removes the property or type from the current graph-manifest
    /// version and reclaims nothing at apply: older commits still read the
    /// dropped data until `omnigraph cleanup` stops retaining them, after
    /// which it cannot be recovered.
    Apply {
        #[arg(long)]
        schema: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Show the current accepted schema source
    Show {
        #[arg(long)]
        json: bool,
    },
    /// Respell a legacy graph's system columns in place (`id`/`src`/`dst` to
    /// `__id`/`__src`/`__dst`); the storage layout is unchanged (RFC 0040)
    #[command(name = "upgrade-system-columns")]
    UpgradeSystemColumns {
        /// Run the preflight only; write nothing
        #[arg(long)]
        check: bool,
        #[arg(long)]
        json: bool,
    },
}
