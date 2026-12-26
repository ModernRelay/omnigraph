//! Clap arguments owned by the query command family.

use std::path::PathBuf;

use clap::Args;

use crate::read_format::ReadOutputFormat;

#[derive(Debug, Args)]
pub(crate) struct CatalogueArgs {
    /// GQ source file to query against the local engine catalogue.
    #[arg(
        long,
        conflicts_with = "query_string",
        required_unless_present = "query_string"
    )]
    pub(crate) query: Option<PathBuf>,
    /// Inline GQ source to query against the local engine catalogue.
    #[arg(
        short = 'e',
        long = "query-string",
        value_name = "GQ",
        conflicts_with = "query",
        required_unless_present = "query"
    )]
    pub(crate) query_string: Option<String>,
    /// Print the read result as JSON.
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct QueryArgs {
    /// Query name. With no `--query`/`-e`, the stored query to invoke from
    /// the catalog (served — addressed via --target). With
    /// `--query`/`-e`, selects which query in that ad-hoc source to run.
    pub(crate) name: Option<String>,
    /// Ad-hoc query file (a `.gq` you're authoring / break-glass), one branch read statement
    /// (`branch list`, `branch diff`, `branch merge-base`, `branch merge … dry run`), or one `explain query …`
    /// or `explain load csv …` statement, answering the plan as results (a load plan reads no source byte).
    #[arg(long, conflicts_with = "query_string")]
    pub(crate) query: Option<PathBuf>,
    /// Inline ad-hoc GQ source — alternative to `--query <path>`. May be a branch read statement,
    /// which takes no name, params, --branch or --snapshot, or an `explain query …` or
    /// `explain load csv …` statement.
    #[arg(
        short = 'e',
        long = "query-string",
        value_name = "GQ",
        conflicts_with = "query"
    )]
    pub(crate) query_string: Option<String>,
    #[command(flatten)]
    pub(crate) params: ParamsArgs,
    #[arg(long, conflicts_with = "snapshot")]
    pub(crate) branch: Option<String>,
    #[arg(long, conflicts_with = "branch")]
    pub(crate) snapshot: Option<String>,
    /// Session setting for this invocation (repeatable): `name=value` in
    /// GQ spelling, e.g. `--set merge_lineage=off` — the request's
    /// `settings` field (the Session settings RFC).
    #[arg(long = "set", value_name = "NAME=VALUE")]
    pub(crate) settings: Vec<String>,
    #[arg(long, conflicts_with = "json")]
    pub(crate) format: Option<ReadOutputFormat>,
    #[arg(long, conflicts_with = "format")]
    pub(crate) json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct MutateArgs {
    /// Query name. With no `--query`/`-e`, the stored mutation to invoke
    /// from the catalog (served — addressed via --target). With
    /// `--query`/`-e`, selects which query in that ad-hoc source to run.
    pub(crate) name: Option<String>,
    /// Ad-hoc mutation file (a `.gq` you're authoring / break-glass), or
    /// one `branch create`/`branch delete`/`branch merge` statement.
    #[arg(long, conflicts_with = "query_string")]
    pub(crate) query: Option<PathBuf>,
    /// Inline ad-hoc GQ source — alternative to `--query <path>`. May be
    /// one `branch create`/`branch delete`/`branch merge` statement, which
    /// takes no name, params, --branch, --from or --if-commit.
    #[arg(
        short = 'e',
        long = "query-string",
        value_name = "GQ",
        conflicts_with = "query"
    )]
    pub(crate) query_string: Option<String>,
    #[command(flatten)]
    pub(crate) params: ParamsArgs,
    #[arg(long)]
    pub(crate) branch: Option<String>,
    /// Base branch to create --branch from when it doesn't exist yet, before the
    /// mutation runs on it. Without this flag a missing branch is an error, never a
    /// new branch. With --if-commit, a missing branch is created only while this
    /// base's head is that commit.
    #[arg(long)]
    pub(crate) from: Option<String>,
    /// Compare-and-swap: run only while the branch head still equals this commit id
    /// (from `omnigraph query --json` or `omnigraph commit list`). In both embedded
    /// and served modes, a verified mismatch exits 4 only if the command had no
    /// earlier effects. `--json` prints `precondition_failure`.
    #[arg(long = "if-commit", value_name = "COMMIT_ID")]
    pub(crate) if_commit: Option<String>,
    /// Session setting for this invocation (repeatable): `name=value` in
    /// GQ spelling, e.g. `--set merge_lineage=off` — the request's
    /// `settings` field (the Session settings RFC).
    #[arg(long = "set", value_name = "NAME=VALUE")]
    pub(crate) settings: Vec<String>,
    #[arg(long)]
    pub(crate) json: bool,
}

#[derive(Debug, Args)]
pub(crate) struct AliasArgs {
    /// Alias name (a key under `aliases:` in ~/.omnigraph/config.yaml).
    pub(crate) name: String,
    #[command(flatten)]
    pub(crate) params: ParamsArgs,
    // An alias invokes a stored query on a server, which answers JSON, so
    // `arrow` is not offered.
    #[arg(
        long,
        conflicts_with = "json",
        value_parser = crate::read_format::rendered_format_parser()
    )]
    pub(crate) format: Option<ReadOutputFormat>,
    #[arg(long, conflicts_with = "format")]
    pub(crate) json: bool,
}

#[derive(Debug, Args, Clone)]
pub(crate) struct ParamsArgs {
    #[arg(long, conflicts_with = "params_file")]
    pub(crate) params: Option<String>,
    #[arg(long, conflicts_with = "params")]
    pub(crate) params_file: Option<PathBuf>,
}
