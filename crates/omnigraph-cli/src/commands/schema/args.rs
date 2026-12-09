use clap::{Args, Subcommand};
use std::path::PathBuf;

#[derive(Debug, Args)]
#[command(group(clap::ArgGroup::new("source").required(true).args(["schema", "cookbook"])))]
pub(crate) struct InitArgs {
    /// Create an empty standalone graph from this `.pg` schema.
    #[arg(long, value_name = "FILE")]
    pub(crate) schema: Option<PathBuf>,
    /// Create a working local graph from a cookbook: the NAME of one at the
    /// commit of the cookbooks repository this CLI pins (`omnigraph cookbook
    /// list`), fetched over HTTPS, or the PATH of a cookbook folder, read as
    /// it is (a value with a `/`, or `.` or `..`). Writes DIR (default
    /// `./<NAME>`, which must be absent or empty): the cookbook's
    /// `cluster.yaml` without policies, schema, queries and seed, a
    /// `.gitignore`, and the cluster's storage, its seed loaded once. Registers
    /// no target and starts no server; the output says how to query, serve and
    /// open it.
    #[arg(long, value_name = "NAME|PATH", conflicts_with = "force")]
    pub(crate) cookbook: Option<String>,
    /// Local graph path or `file://` URI. Inline access supports local
    /// storage only; a graph in a cluster is created by `cluster apply`.
    /// With --cookbook, the directory to write, by default `./<NAME>`.
    pub(crate) uri: Option<String>,
    /// Replace orphan schema artifacts only after proving that the URI
    /// has no `__manifest`. Without this flag, init refuses a URI that
    /// already holds a graph manifest or any schema artifact. This flag never
    /// overwrites an initialized graph or purges its Lance datasets.
    #[arg(long)]
    pub(crate) force: bool,
    /// With --cookbook, report the outcome as one JSON object.
    #[arg(long, requires = "cookbook")]
    pub(crate) json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct LintArgs {
    #[arg(long)]
    pub(crate) query: PathBuf,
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
