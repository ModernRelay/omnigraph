//! Arguments for direct graph maintenance.

use clap::{Args, Subcommand, ValueEnum};

#[derive(Debug, Subcommand)]
pub(crate) enum IndexCommand {
    /// Build the declared indexes a branch lacks and rebuild any BTREE or
    /// vector index that leaves its rows uncovered
    ///
    /// Full-text coverage and vector properties without vectors stay pending;
    /// `index rebuild --kind full-text` refreshes full-text coverage.
    Build(IndexBuildArgs),
    /// Report declared index states and coverage at a branch head or graph commit
    ///
    /// Status works against direct storage and served graphs. Build missing indexes
    /// with direct `index build` on the affected branch or, on main, with the
    /// served `optimize` operation when enabled. An incompatible
    /// full-text index requires an operator with direct storage access to run
    /// `index rebuild --kind full-text`.
    Status(IndexStatusArgs),
    /// Rebuild one kind of index from a branch's current rows
    ///
    /// Requires direct storage access. `--kind full-text` uses the default
    /// English analyzer and replaces any custom tokenizer settings.
    Rebuild(IndexRebuildArgs),
}

#[derive(Debug, Args)]
pub(crate) struct IndexBuildArgs {
    /// Branch whose indexes to build; other branches and historical snapshots are unchanged
    #[arg(long, default_value = "main")]
    pub(crate) branch: String,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct IndexStatusArgs {
    /// Branch whose indexes to report (defaults to main)
    #[arg(long, conflicts_with = "snapshot")]
    pub(crate) branch: Option<String>,
    /// Inspect the indexes declared at this full graph commit id
    #[arg(long, value_name = "COMMIT_ID", conflicts_with = "branch")]
    pub(crate) snapshot: Option<String>,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct IndexRebuildArgs {
    /// The kind of index to rebuild
    #[arg(long, value_enum)]
    pub(crate) kind: IndexRebuildKind,
    /// Branch to rebuild; other branches and historical snapshots are unchanged
    #[arg(long, default_value = "main")]
    pub(crate) branch: String,
    #[arg(long)]
    pub(crate) json: bool,
}

/// Required, so a later kind can be added without changing what a bare
/// `index rebuild` means.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum IndexRebuildKind {
    /// Every full-text index, with the engine's analyzer
    FullText,
}

#[derive(Debug, Args)]
pub(crate) struct UpgradeArgs {
    /// Report whether the conversion can run; writes nothing
    #[arg(long)]
    pub(crate) check: bool,
    /// Requested storage format (defaults to the format this binary serves)
    #[arg(long, value_name = "N")]
    pub(crate) to_format: Option<u32>,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct OptimizeArgs {
    /// Only these datasets, in this order: `node:<Type>` or `edge:<Type>`,
    /// comma-separated or repeated. Default: every table on main.
    #[arg(long, value_delimiter = ',')]
    pub(crate) datasets: Vec<String>,
    /// Direct targets: start a full-catalog run at this table (`node:<Type>`
    /// or `edge:<Type>`) and wrap around, so every table is still visited
    /// once. Pass the `resume_at` a bounded run reported to continue where
    /// it stopped; a server keeps that position itself.
    #[arg(long, value_name = "TABLE")]
    pub(crate) start_at: Option<String>,
    /// Stop starting tables once the run has held main's writer gates this
    /// long, and report the rest deferred. The first table always runs.
    /// Accepts Go-style durations: `30s`, `5m`.
    #[arg(long)]
    pub(crate) max_gate_hold: Option<String>,
    /// Server targets: return once the server has accepted the run, without
    /// waiting for its terminal record.
    #[arg(long)]
    pub(crate) no_wait: bool,
    /// Server targets: observe the operation with this id instead of
    /// submitting a new one. It ran with what it was submitted with, so
    /// `--datasets` and `--max-gate-hold` are refused beside it.
    #[arg(long, value_name = "ID")]
    pub(crate) operation: Option<String>,
    /// Server targets: stop waiting after this long (`10m`); the operation
    /// keeps running and `--operation` observes it.
    #[arg(long)]
    pub(crate) timeout: Option<String>,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct RebuildFullTextIndexesArgs {
    /// Branch to rebuild; other branches and historical snapshots are unchanged
    #[arg(long, default_value = "main")]
    pub(crate) branch: String,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct CleanupArgs {
    /// Number of recent graph commits to keep on every live branch. Either
    /// `--keep` or `--older-than` (or both) must be set.
    #[arg(long)]
    pub(crate) keep: Option<u32>,
    /// Only remove versions older than this duration. Accepts Go-style
    /// durations: `7d`, `24h`, `90m`. At least one of --keep / --older-than.
    #[arg(long)]
    pub(crate) older_than: Option<String>,
    /// Required to actually run. Without it, cleanup only echoes the
    /// retention policy and exits before opening the graph; it lists no
    /// candidates.
    #[arg(long)]
    pub(crate) confirm: bool,
    #[arg(long)]
    pub(crate) json: bool,
}
