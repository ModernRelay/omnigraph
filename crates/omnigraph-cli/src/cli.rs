//! The clap surface: every command, subcommand, and argument struct
//! Profiles select control operations; targets select resources.

pub(crate) use crate::commands::cluster::{ClusterCommand, ClusterMembersCommand, ClusterRunArgs};
pub(crate) use crate::commands::control::{GraphsCommand, PolicyCommand, QueriesCommand};
pub(crate) use crate::commands::local::SkillCommand;
pub(crate) use crate::commands::mcp::McpArgs;
pub(crate) use crate::commands::studio::StudioArgs;
pub(crate) use crate::commands::targets::{AccessArgs, CredentialCommand, TargetCommand};
pub(crate) use crate::managed::args::{
    OrganizationArgs, OrganizationCommand, OrganizationInvitationsCommand,
    OrganizationM2mApplicationSecretCommand, OrganizationM2mApplicationsCommand,
    OrganizationMembersCommand,
};
use clap::{Parser, Subcommand};

pub(crate) use crate::commands::history::{BranchCommand, ChangesCommand, CommitCommand};
use crate::commands::history::{DiffArgs, SnapshotArgs};
pub(crate) use crate::commands::maintenance::IndexCommand;
use crate::commands::maintenance::{CleanupArgs, OptimizeArgs, RebuildFullTextIndexesArgs};
use crate::commands::query::{AliasArgs, CatalogueArgs, MutateArgs, QueryArgs};
pub(crate) use crate::commands::schema::SchemaCommand;
use crate::commands::schema::{InitArgs, LintArgs};
pub(crate) use crate::commands::transfer::{BlobCommand, CliLoadMode};
use crate::commands::transfer::{ExportArgs, LoadArgs};
use crate::embed::EmbedArgs;

/// What top-level help opens with: the commands that answer a question from a
/// graph. Agents read top-level help before their first data command; this
/// block is what turns them from printing the whole graph to querying it
/// (ModernRelay/omnigraph-evals, results/cli-opus).
pub const START_HERE: &str = "Answer a question from a graph:
  omnigraph schema show --target <graph>     the types, properties and edges
  omnigraph query --target <graph> -e '...'  select, count and order what you need
  omnigraph skill show                       the guide to the query language and commands";

#[derive(Debug, Parser)]
#[command(name = "omnigraph")]
#[command(about = "Omnigraph graph database CLI")]
#[command(before_help = START_HERE)]
#[command(version = crate::commands::local::output::PACKAGE_VERSION.as_str(), disable_version_flag = true)]
#[command(
    after_help = "Select resources with --target and account operations with --profile.
--operator-config selects one operator file.
--config supplies deployment sources. Use config validate and target inspect for offline checks.
First time using Omnigraph: call the omnigraph skill (`omnigraph skill show`) before a schema or query."
)]
pub(crate) struct Cli {
    #[arg(long, global = true, help = "Named profile for control-plane operations; otherwise defaults.profile", conflicts_with = "target", value_parser = crate::invocation::single_selector("--profile"))]
    pub(crate) profile: Option<String>,
    #[arg(long, global = true, help = "Use this operator configuration file instead of the default, without merging", value_parser = crate::invocation::single_selector("--operator-config"))]
    pub(crate) operator_config: Option<String>,
    /// Named resource target or inline local storage address; otherwise defaults.target.
    #[arg(long, global = true, value_name = "NAME|ADDRESS", value_parser = crate::invocation::single_selector("--target"))]
    pub(crate) target: Option<String>,

    /// Open the direct target as a graph shallow clone of the graph at URI:
    /// a read falls through to this base where the target has no object of
    /// its own, every write lands in the target, and the base is never
    /// written. Both are local directories or `s3://` prefixes of one
    /// endpoint; an S3 pair reads the standard `AWS_*` environment.
    #[arg(long, global = true, value_name = "URI", value_parser = crate::invocation::single_selector("--base"))]
    pub(crate) base: Option<String>,

    /// Write this invocation's statistics as JSON to PATH when it ends:
    /// elapsed wall-clock, logical object-store calls by class for the
    /// `__manifest` and table planes of a direct target, and peak RSS.
    #[arg(long, global = true, value_name = "PATH")]
    pub(crate) stats: Option<std::path::PathBuf>,

    /// Claim the destination branch before a direct publication, or main before confirmed cleanup.
    /// On a cluster graph this requires the cluster writer admission and branch_claim.
    #[arg(long, global = true)]
    pub(crate) claim: bool,

    /// Actor id for direct-engine writes and actor-bound cluster operations;
    /// On a served write, and on every request `mcp` relays, it is an assertion:
    /// the request carries `omnigraph-if-actor`, and the server refuses it
    /// before anything runs when the bearer token resolves to another actor.
    /// A direct write to a cluster graph is judged by the policy the cluster
    /// applied to that graph, and with one but no actor set it is denied —
    /// see docs/user/operations/policy.md.
    #[arg(long = "as", global = true, value_name = "ACTOR", value_parser = crate::invocation::single_selector("--as"))]
    pub(crate) as_actor: Option<String>,

    /// Graph within a server or direct-root target; overrides default_graph.
    #[arg(long, global = true, value_name = "GRAPH_ID", value_parser = crate::invocation::single_selector("--graph"))]
    pub(crate) graph: Option<String>,

    /// Skip the confirmation prompt for a destructive write (`cleanup`,
    /// overwrite `load`, `branch delete`, `organization m2m-applications delete`)
    /// against a non-local scope.
    /// Without it, a non-local destructive write prompts on a TTY
    /// and refuses (errors) when there is no TTY or `--json` is set.
    #[arg(long, global = true)]
    pub(crate) yes: bool,

    #[command(subcommand)]
    pub(crate) command: Command,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Manage people, invitations and M2M applications in the selected organization.
    #[command(visible_alias = "org")]
    Organization {
        #[command(flatten)]
        args: OrganizationArgs,
        #[command(subcommand)]
        command: OrganizationCommand,
    },
    // Graph operations.
    /// Execute a read query, a branch read (`branch list`, `branch diff`, `branch merge-base`, `branch merge … dry run`), or an `explain` statement against a branch or snapshot.
    ///
    /// Run a read query.
    Query(QueryArgs),
    /// Query this binary's engine catalogue without storage, configuration or credentials.
    Catalogue(CatalogueArgs),
    /// Execute a mutation, or one `branch create`/`delete`/`merge` statement.
    ///
    /// Run a mutation.
    Mutate(MutateArgs),
    /// Invoke an operator alias.
    ///
    /// An alias is a personal binding under `aliases:` in
    /// ~/.omnigraph/config.yaml — name → (target, graph, stored-query name,
    /// default params). `omnigraph alias <name> --params '{"key":"value"}'` invokes the bound
    /// stored query on its server. Living in its own namespace, an alias can
    /// never shadow or be shadowed by a built-in verb. Replaces the removed
    /// `--alias` flag on `query`/`mutate`.
    Alias(AliasArgs),
    /// Load data into a graph (local, remote, or the selected managed cluster)
    Load(LoadArgs),
    /// Branch operations
    Branch {
        #[command(subcommand)]
        command: BranchCommand,
    },
    /// Show graph snapshot
    Snapshot(SnapshotArgs),
    /// Write every node and edge as JSONL, for backup or moving a graph; to answer a question, query it
    Export(ExportArgs),
    /// Read, replace or clear one logical node or edge Blob cell.
    Blob {
        #[command(subcommand)]
        command: BlobCommand,
    },
    /// Net entity changes between two read targets: a branch (its head now)
    /// or a graph commit id. Auto-paginates; `branch diff` reviews a branch
    /// against its merge base, `commit changes` reports one commit with its
    /// cause.
    Diff(DiffArgs),
    /// Commit history operations
    Commit {
        #[command(subcommand)]
        command: CommitCommand,
    },
    /// Follow a graph's change feed
    Changes {
        #[command(subcommand)]
        command: ChangesCommand,
    },
    /// Schema planning operations
    Schema {
        #[command(subcommand)]
        command: SchemaCommand,
    },
    /// Manage graphs on a multi-graph server
    Graphs {
        #[command(subcommand)]
        command: GraphsCommand,
    },

    // ── Storage / local graph ops ── direct storage or local files.
    /// Initialize a new graph from a schema
    Init(InitArgs),
    /// Compact small Lance fragments in every backing dataset of the graph
    Optimize(OptimizeArgs),
    /// Build or rebuild one branch's declared indexes
    Index {
        #[command(subcommand)]
        command: IndexCommand,
    },
    /// Deprecated spelling of `index rebuild --kind full-text`
    #[command(hide = true)]
    RebuildFullTextIndexes(RebuildFullTextIndexesArgs),
    /// Remove old Lance versions from every backing dataset of the graph (destructive)
    Cleanup(CleanupArgs),
    /// Validate queries against a schema (offline) or repo (repo-backed).
    Lint(LintArgs),
    /// Operate on the server-side stored-query registry (`queries:`).
    Queries {
        #[command(subcommand)]
        command: QueriesCommand,
    },

    // ── Control plane ── manage a cluster directory (--config <dir>).
    /// Deploy and inspect the selected cluster target.
    Cluster {
        #[command(subcommand)]
        command: ClusterCommand,
    },

    /// Policy administration and diagnostics against a cluster's applied bundles
    Policy {
        #[command(subcommand)]
        command: PolicyCommand,
    },
    /// Generate, clean, or refresh explicit seed embeddings
    Embed(EmbedArgs),
    /// Sign in to an existing managed profile, or explicitly create one.
    Login {
        #[arg(long, conflicts_with_all = ["create_profile", "api", "organization"])]
        replace_principal: Option<String>,
        /// Create a new local profile after verifying login and organization selection.
        #[arg(long, value_name = "NAME", conflicts_with_all = ["profile", "target"], value_parser = crate::invocation::single_selector("--create-profile"))]
        create_profile: Option<String>,
        /// Control-plane endpoint for the new profile; defaults to https://platform.omnigraph.dev.
        #[arg(long, requires = "create_profile", conflicts_with_all = ["profile", "target"])]
        api: Option<String>,
        /// Organization to verify when creating the profile; otherwise discover it during login.
        #[arg(long, requires = "create_profile", conflicts_with_all = ["profile", "target"])]
        organization: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Remove the selected managed session and attempt remote revocation.
    Logout {
        #[arg(long)]
        json: bool,
    },
    /// Inspect or edit complete target entries in operator configuration.
    Target {
        #[command(subcommand)]
        command: TargetCommand,
    },
    /// Say who you are at a target and what you may do there: the actions
    /// the graph's policy grants, graph-wide and on a branch.
    Access(AccessArgs),
    /// Manage an explicitly selected owner/profile credential or export access through a pipe.
    #[command(name = "credentials")]
    Credential {
        #[command(subcommand)]
        command: CredentialCommand,
    },
    /// Relay an agent's MCP over stdio to an existing server or managed target's `/mcp`.
    ///
    /// For agents that start their tools as child processes. The bridge sends
    /// the target's stored credential, which the agent never sees, and is
    /// bound to one graph: `--graph`, else the target's `default_graph`.
    /// It only connects: a direct target refuses, and it never starts,
    /// discovers or hosts a server. stdout carries only MCP messages and
    /// diagnostics go to stderr.
    Mcp(McpArgs),
    /// Open Omnigraph Studio on a graph of a server or managed target, print
    /// its link and exit.
    ///
    /// The `omnigraph-studio://graph` link names the graph (`--graph`, else
    /// the target's `default_graph`) by its address: a server target's
    /// endpoint, or a managed target's control plane, organization, cluster
    /// and incarnation. It carries no secret and acquires no credential.
    /// Direct targets refuse. Without Studio, or anything on this platform
    /// that handles its links, it prints the link and refuses with
    /// `studio_unavailable`; it never opens a browser.
    Studio(StudioArgs),
    #[command(
        about = "Validate operator configuration, rename bindings, or recover interrupted edits"
    )]
    Config {
        #[command(subcommand)]
        command: crate::commands::targets::ConfigCommand,
    },
    /// Export or print the agent skill built into this binary, which matches
    /// this CLI's commands and HTTP contract.
    Skill {
        #[command(subcommand)]
        command: SkillCommand,
    },
    /// List the internal format versions this binary reads and writes by operation.
    ///
    /// Needs no target, operator configuration or credentials. A dash means
    /// the operation has no versions in that column. Use snapshot --json
    /// to inspect the storage version of a specific graph.
    Formats {
        /// Print one JSON object with a formats array. Empty sets are empty arrays.
        #[arg(long)]
        json: bool,
    },
    /// Print the CLI version, the HTTP contract it speaks, and the storage
    /// formats it writes and serves.
    Version {
        /// Emit the same facts as one JSON object.
        #[arg(long)]
        json: bool,
    },
}
