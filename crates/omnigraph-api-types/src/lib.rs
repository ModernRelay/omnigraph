//! Shared HTTP wire DTOs (RFC-009 Phase 2) — moved from
//! omnigraph-server's api module so server and CLI share one definition
//! and one engine-result -> DTO mapping per verb. Plain serde/utoipa
//! types; no transport, no server internals.

use omnigraph::db::{
    GraphCommit, GraphCommitKind, MergeOutcome, ReadTarget, SchemaApplyResult, Snapshot,
};
use omnigraph::error::{MergeConflict, MergeConflictKind as EngineMergeConflictKind};
use omnigraph::loader::{LoadExecuted, LoadMode, LoadOperatorExecuted, LoadOutcome, LoadResult};
use omnigraph_compiler::SchemaMigrationStep;
use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::error::CompilerError;
use omnigraph_compiler::query::ast::Param;
use omnigraph_compiler::result::{QueryResult, Ranking, SearchFunction as ResultSearchFunction};
use omnigraph_compiler::settings::{
    ChangeLineage, Engine, MergeLineage, SettingId, SettingKind, SettingRow, SettingValue,
};
use omnigraph_compiler::types::{PropType, ScalarType};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;
use utoipa::openapi::schema::{ObjectBuilder, Type};
use utoipa::{IntoParams, ToSchema};

/// The settings definition every door reads (the Session settings RFC),
/// re-exported so a wire consumer needs no second dependency for it.
pub use omnigraph_compiler::settings;

pub mod compat;
pub mod operations;

/// The request header that names the envelope version a request speaks, and
/// the response header that names the version it was answered in. The envelope
/// covers only what every request depends on (headers, authentication, error
/// shape, framing). Decoupled from release numbers; admitted as a range.
pub const API_VERSION_HEADER: &str = "omnigraph-api";
/// The text of [`compat::API_MAX`]: the envelope version this build is built to
/// send and the one it answers a request with none in. A compile-time
/// assertion ties the two.
pub const API_VERSION: &str = "1";
const _: () = {
    let text = API_VERSION.as_bytes();
    assert!(text.len() == 1 && (text[0] - b'0') as u32 == compat::API_MAX);
};
/// The legacy request header: `omnigraph-http-api: 0.14` names envelope `0`,
/// served for the deprecation window and answered in the same header.
pub const LEGACY_API_HEADER: &str = "omnigraph-http-api";
/// The request header that carries the names a request relies on
/// ([`compat::REQUIREMENTS`]). The server refuses an unknown name with 400
/// before any graph work.
pub const REQUIRE_HEADER: &str = "omnigraph-require";
/// The request header that names the GQ language version of the query text;
/// absent means the lowest this build compiles.
pub const GQ_HEADER: &str = "omnigraph-gq";
/// An optional request header naming the actor the caller expects its
/// credential to resolve to. The server refuses a mismatch with
/// [`ErrorCode::ActorMismatch`] before graph lookup or effects; a matching
/// value changes nothing, so the header can only narrow a request. Contract
/// An envelope-1 server enforces it; a server before the envelope refused the
/// request before reading the header.
pub const IF_ACTOR_HEADER: &str = "omnigraph-if-actor";

/// How a binary identifies its build: the one derivation the CLI's
/// `omnigraph version`, the server's `/healthz` and its MCP server info all
/// report. The release workflows (`.github/workflows/build-release-archives.yml`
/// and `publish-image.yml`) stamp both values at compile time; a local or
/// source build carries neither, and a malformed stamp fails the build.
pub mod build {
    /// `stable` or `edge` for a release build; none for any other build.
    pub const RELEASE_CHANNEL: Option<&str> = option_env!("OMNIGRAPH_RELEASE_CHANNEL");
    /// The full commit a packaged build was compiled from.
    pub const SOURCE_COMMIT: Option<&str> = option_env!("OMNIGRAPH_SOURCE_VERSION");

    pub(crate) const fn is_full_commit(value: &str) -> bool {
        let bytes = value.as_bytes();
        if bytes.len() != 40 {
            return false;
        }
        let mut index = 0;
        while index < bytes.len() {
            if !matches!(bytes[index], b'0'..=b'9' | b'a'..=b'f') {
                return false;
            }
            index += 1;
        }
        true
    }

    pub(crate) const fn is_release_channel(value: &[u8]) -> bool {
        matches!(value, b"stable" | b"edge")
    }

    // A malformed stamp fails the build instead of reporting a version no
    // release has.
    const _: () = {
        if let Some(commit) = SOURCE_COMMIT {
            assert!(
                is_full_commit(commit),
                "OMNIGRAPH_SOURCE_VERSION must be a full lowercase commit id"
            );
        }
        if let Some(channel) = RELEASE_CHANNEL {
            assert!(
                is_release_channel(channel.as_bytes()),
                "OMNIGRAPH_RELEASE_CHANNEL must be stable or edge"
            );
            assert!(
                SOURCE_COMMIT.is_some(),
                "OMNIGRAPH_RELEASE_CHANNEL requires OMNIGRAPH_SOURCE_VERSION"
            );
        }
    };

    /// The version a binary of `package` reports. An edge build is a SemVer
    /// pre-release of the package version, `0.14.0-edge+9c2b367`, naming its
    /// commit; the edge publisher refuses a build whose package version is not
    /// above the latest stable release, so it also sorts after that release.
    pub fn reported_version(package: &str) -> String {
        versioned(package, RELEASE_CHANNEL, SOURCE_COMMIT)
    }

    pub(crate) fn versioned(package: &str, channel: Option<&str>, commit: Option<&str>) -> String {
        match (channel, commit) {
            (Some("edge"), Some(commit)) => format!("{package}-edge+{}", &commit[..7]),
            _ => package.to_string(),
        }
    }

    /// The repository revision whose documentation a build of `package`
    /// links: the release tag of a stable build, the commit of any other
    /// stamped build, and none for a local or source build, which cannot
    /// name a revision that has its pages.
    pub fn docs_revision(package: &str) -> Option<String> {
        revision(package, RELEASE_CHANNEL, SOURCE_COMMIT)
    }

    pub(crate) fn revision(
        package: &str,
        channel: Option<&str>,
        commit: Option<&str>,
    ) -> Option<String> {
        match (channel, commit) {
            (Some("stable"), Some(_)) => Some(format!("v{package}")),
            (_, Some(commit)) => Some(commit.to_owned()),
            (_, None) => None,
        }
    }

    /// The internal-schema stamp of a graph this build creates, the highest
    /// it writes.
    pub const INTERNAL_SCHEMA_WRITES: u32 =
        omnigraph::db::manifest::INTERNAL_MANIFEST_SCHEMA_VERSION;
    /// The inclusive range of internal-schema stamps normal open serves,
    /// lowest first.
    pub const INTERNAL_SCHEMA_SERVES: [u32; 2] = [
        omnigraph::db::manifest::MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION,
        omnigraph::db::manifest::INTERNAL_MANIFEST_SCHEMA_VERSION,
    ];

    /// The storage-format line of [`version_report`]; the agent skill states
    /// it verbatim.
    pub fn internal_schema_line() -> String {
        let [lowest, highest] = INTERNAL_SCHEMA_SERVES;
        format!("internal-schema {INTERNAL_SCHEMA_WRITES} (serves v{lowest} to v{highest})")
    }

    /// The envelope versions of [`version_report`]: `1`, or `0 to 1`.
    pub fn api_line(api: &super::compat::ApiRange) -> String {
        if api.min == api.max {
            api.min.to_string()
        } else {
            format!("{} to {}", api.min, api.max)
        }
    }

    /// What a binary of `package` prints after its own name to report its
    /// build, one fact per line: the version it reports, the internal-schema
    /// stamps it writes and serves, the API envelope versions it admits and, for a
    /// packaged build, its commit. `omnigraph version` and
    /// `omnigraph-server --version` both print it, so a CLI and a server can
    /// be compared without a request.
    pub fn version_report(package: &str, api: &super::compat::ApiRange) -> String {
        let mut report = format!(
            "{}\n{}\napi {}",
            reported_version(package),
            internal_schema_line(),
            api_line(api)
        );
        if let Some(commit) = SOURCE_COMMIT {
            report.push_str("\ncommit ");
            report.push_str(commit);
        }
        report
    }
}

/// Lowercase wire name for the raw graph-head conditional-write token.
/// Documentation presents the canonical spelling
/// `Omnigraph-If-Graph-Commit`; HTTP header names are case-insensitive.
pub const GRAPH_COMMIT_PRECONDITION_HEADER: &str = "omnigraph-if-graph-commit";

/// The `Accept` / `Content-Type` value that selects an Arrow IPC stream on the
/// query routes (RFC 0051); JSON is the default.
pub const ARROW_STREAM_MEDIA_TYPE: &str = "application/vnd.apache.arrow.stream";
/// Response header carrying `ReadOutput.query_name` beside an Arrow IPC body.
pub const QUERY_NAME_HEADER: &str = "omnigraph-query-name";
/// Response header carrying `ReadOutput.target.branch` beside an Arrow IPC body.
pub const BRANCH_HEADER: &str = "omnigraph-branch";
/// Response header carrying `ReadOutput.target.snapshot` beside an Arrow IPC body.
pub const SNAPSHOT_ID_HEADER: &str = "omnigraph-snapshot-id";
/// Response header carrying `ReadOutput.graph_commit_id` beside an Arrow IPC body.
pub const GRAPH_COMMIT_ID_HEADER: &str = "omnigraph-graph-commit-id";

/// The refusal texts a branch statement can answer with, shared by the server
/// handlers and the CLI so the two fronts cannot drift apart. The server's HTTP
/// tests and the CLI's tests keep literal copies as the pins.
pub mod branch_statement_refusals {
    /// A control write sent to a read door. `{statement}` is the statement's
    /// two keywords.
    pub const CONTROL_WRITE_AT_READ_DOOR: &str =
        "statement '{statement}' is a control write; use POST /mutate";
    /// A read sent to a write door. `{statement}` is the statement's two
    /// keywords.
    pub const READ_AT_WRITE_DOOR: &str = "statement '{statement}' is a read; use POST /query";
    /// A request target (branch or snapshot) beside a statement.
    pub const REQUEST_TARGET: &str =
        "a branch statement names its branches itself; drop the request target";
    /// A query name or parameters beside a statement.
    pub const NAME_OR_PARAMS: &str = "a branch statement takes no name and no parameters";
    /// An expected head beside a statement.
    pub const COMMIT_PRECONDITION: &str = "a branch statement takes no commit precondition";
    /// Fill the `{statement}` placeholder of the two door refusals.
    pub fn with_statement(template: &str, statement: &str) -> String {
        template.replace("{statement}", statement)
    }
}

/// The refusal both fronts answer for a source that holds no declaration.
pub mod query_file_refusals {
    /// An empty or declaration-less source, from which no query can be picked.
    pub const NO_QUERY: &str = "query file contains no query";
    /// A source whose only lines are `set` and `reset`: legal as a `.gqt`
    /// step, refused at every HTTP route and CLI verb since nothing follows
    /// the prefix in the same request.
    pub const ONLY_SETTINGS: &str = "a file of only settings lines carries no statement";
}

/// The `settings` field of a request: one optional value per `request`-scope
/// setting of the definition, applied to the request's session before the
/// source's own `set` lines, so a `set` line in the request's text overrides
/// the field. An absent field is empty. A `process` setting has no field
/// here, so `{"stage_write_concurrency": 64}` is refused as an unknown field.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub struct SettingsRequest {
    /// `engine`: `v1` or `v2`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(schema_with = engine_schema)]
    pub engine: Option<Engine>,
    /// `merge_lineage`: `off`, `on` or `verify`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(schema_with = merge_lineage_schema)]
    pub merge_lineage: Option<MergeLineage>,
    /// `change_lineage`: `off`, `on` or `verify`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(schema_with = change_lineage_schema)]
    pub change_lineage: Option<ChangeLineage>,
    /// `ann_nprobes`: the partition cap per index delta of a `nearest` scan, `0`
    /// is no cap. An `i64`, the settings model's integer: a value above its
    /// range fails to decode, a negative one is refused by the settings
    /// validation with its own spelling.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(schema_with = ann_nprobes_schema)]
    pub ann_nprobes: Option<i64>,
    /// Positive query-wide traversal row-work cap for statements using edge selectors.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(schema_with = traversal_work_limit_schema)]
    pub traversal_work_limit: Option<i64>,
    /// `write_max_bytes`: independent row-data and Blob-payload allowances, at
    /// least `1`; a value raised above the default is held in memory as one
    /// typed batch at commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(schema_with = write_max_bytes_schema)]
    pub write_max_bytes: Option<i64>,
    /// `load_source_max_bytes`: the largest source one load reads
    /// (a `load csv` object or a JSONL source), at least `1`; an `i64` like `traversal_work_limit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(schema_with = load_source_max_bytes_schema)]
    pub load_source_max_bytes: Option<i64>,
    /// `query_memory_bytes`: the memory pool one read query runs under, and
    /// the allowance a load statement's read-reuse buffers are admitted
    /// against, at least `1`; an `i64` like `traversal_work_limit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(schema_with = query_memory_bytes_schema)]
    pub query_memory_bytes: Option<i64>,
    /// `history_release_bytes`: the byte budget of a branch's buffer of
    /// unreleased commits for this request's mutate or merge publishes, `1024..=262144`; an
    /// `i64` like `traversal_work_limit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(schema_with = history_release_bytes_schema)]
    pub history_release_bytes: Option<i64>,
}

impl SettingsRequest {
    /// The assignments the field carries, in definition order, as the pairs
    /// a session applies with source `request`.
    pub fn assignments(&self) -> Vec<(SettingId, SettingValue)> {
        let mut assignments = Vec::new();
        if let Some(engine) = self.engine {
            assignments.push((
                SettingId::Engine,
                SettingValue::Ident(engine.as_str().to_string()),
            ));
        }
        if let Some(merge_lineage) = self.merge_lineage {
            assignments.push((
                SettingId::MergeLineage,
                SettingValue::Ident(merge_lineage.as_str().to_string()),
            ));
        }
        if let Some(change_lineage) = self.change_lineage {
            assignments.push((
                SettingId::ChangeLineage,
                SettingValue::Ident(change_lineage.as_str().to_string()),
            ));
        }
        if let Some(ann_nprobes) = self.ann_nprobes {
            assignments.push((SettingId::AnnNprobes, SettingValue::Integer(ann_nprobes)));
        }
        if let Some(limit) = self.traversal_work_limit {
            assignments.push((SettingId::TraversalWorkLimit, SettingValue::Integer(limit)));
        }
        if let Some(bytes) = self.write_max_bytes {
            assignments.push((SettingId::WriteMaxBytes, SettingValue::Integer(bytes)));
        }
        if let Some(bytes) = self.load_source_max_bytes {
            assignments.push((SettingId::LoadSourceMaxBytes, SettingValue::Integer(bytes)));
        }
        if let Some(bytes) = self.query_memory_bytes {
            assignments.push((SettingId::QueryMemoryBytes, SettingValue::Integer(bytes)));
        }
        if let Some(bytes) = self.history_release_bytes {
            assignments.push((SettingId::HistoryReleaseBytes, SettingValue::Integer(bytes)));
        }
        assignments
    }
}

/// The OpenAPI schema of one setting, read from its definition row so the
/// contract shows the row's values or range and its description.
fn setting_schema(id: SettingId) -> utoipa::openapi::schema::Object {
    let spec = id.spec();
    let builder = ObjectBuilder::new().description(Some(spec.doc));
    match spec.kind {
        SettingKind::Enum(values) => builder
            .schema_type(Type::String)
            .enum_values(Some(values.iter().copied()))
            .build(),
        SettingKind::Integer { min, max } => builder
            .schema_type(Type::Integer)
            .minimum(Some(min))
            .maximum(max)
            .build(),
        SettingKind::Text => builder.schema_type(Type::String).build(),
    }
}

fn engine_schema() -> utoipa::openapi::schema::Object {
    setting_schema(SettingId::Engine)
}

fn merge_lineage_schema() -> utoipa::openapi::schema::Object {
    setting_schema(SettingId::MergeLineage)
}

fn change_lineage_schema() -> utoipa::openapi::schema::Object {
    setting_schema(SettingId::ChangeLineage)
}

fn ann_nprobes_schema() -> utoipa::openapi::schema::Object {
    setting_schema(SettingId::AnnNprobes)
}

fn traversal_work_limit_schema() -> utoipa::openapi::schema::Object {
    setting_schema(SettingId::TraversalWorkLimit)
}

fn write_max_bytes_schema() -> utoipa::openapi::schema::Object {
    setting_schema(SettingId::WriteMaxBytes)
}

fn load_source_max_bytes_schema() -> utoipa::openapi::schema::Object {
    setting_schema(SettingId::LoadSourceMaxBytes)
}

fn query_memory_bytes_schema() -> utoipa::openapi::schema::Object {
    setting_schema(SettingId::QueryMemoryBytes)
}

fn history_release_bytes_schema() -> utoipa::openapi::schema::Object {
    setting_schema(SettingId::HistoryReleaseBytes)
}

/// Shadow enum for documenting [`LoadMode`] in the OpenAPI schema.
#[derive(ToSchema)]
#[schema(as = LoadMode)]
#[allow(dead_code)]
enum LoadModeSchema {
    /// Overwrite existing data.
    #[schema(rename = "overwrite")]
    Overwrite,
    /// Append to existing data.
    #[schema(rename = "append")]
    Append,
    /// Merge by id key (upsert).
    #[schema(rename = "merge")]
    Merge,
}

/// Logical graph entity namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum EntityKind {
    Node,
    Edge,
}

impl EntityKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Node => "node",
            Self::Edge => "edge",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "node" => Some(Self::Node),
            "edge" => Some(Self::Edge),
            _ => None,
        }
    }
}

/// Error returned when an engine-internal selector cannot be projected into a
/// logical node or edge type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntityTypeMappingError;

impl std::fmt::Display for EntityTypeMappingError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("dataset metadata does not identify a node or edge type")
    }
}

impl std::error::Error for EntityTypeMappingError {}

/// Project an engine-internal type selector into its logical kind and accepted
/// schema name. The internal spelling is deliberately not returned.
pub fn entity_type_parts(selector: &str) -> Result<(EntityKind, &str), EntityTypeMappingError> {
    if let Some(type_name) = selector.strip_prefix("node:") {
        (!type_name.is_empty())
            .then_some((EntityKind::Node, type_name))
            .ok_or(EntityTypeMappingError)
    } else if let Some(type_name) = selector.strip_prefix("edge:") {
        (!type_name.is_empty())
            .then_some((EntityKind::Edge, type_name))
            .ok_or(EntityTypeMappingError)
    } else {
        Err(EntityTypeMappingError)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SnapshotDatasetOutput {
    pub entity_kind: EntityKind,
    pub type_name: String,
    pub dataset_path: String,
    pub published_dataset_version: u64,
    pub native_dataset_branch: Option<String>,
    pub entity_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SnapshotOutput {
    pub graph_branch: String,
    pub graph_manifest_version: u64,
    /// The on-disk internal-schema (storage-format) version this graph's branch
    /// is stamped at. It may be below the version the binary writes (the
    /// `internal_schema_version` of `GET /healthz`): normal open serves a range
    /// of versions, and a branch in that range takes the current one at its
    /// first publish.
    pub internal_schema_version: u32,
    pub datasets: Vec<SnapshotDatasetOutput>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BranchCreateRequest {
    /// Parent branch to fork from; the new branch starts at its head.
    /// Mutually exclusive with `from_commit`. Defaults to `main`.
    pub from: Option<String>,
    /// A published graph commit id to start the new branch at, with that
    /// commit's data and history. Mutually exclusive with `from`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_commit: Option<String>,
    /// Name of the new branch. Must not already exist.
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BranchCreateOutput {
    pub uri: String,
    pub from: String,
    pub name: String,
    pub actor_id: Option<String>,
    /// The graph commit the new branch starts at: `from`'s head when the
    /// branch was created, or the commit `from_commit` named. For a commit
    /// start, `from` is the branch that wrote the commit.
    pub from_commit_id: String,
}

/// Query parameters for listing branches.
#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct BranchListQuery {
    /// `true` adds `details`: each branch's head, the branch and commit it
    /// started from, when it was created, and when it last moved. Defaults
    /// to `false`. Reads each listed branch's latest version, and the version
    /// it was created from once it has written a commit, never its commit
    /// history; the names alone read neither.
    #[serde(default)]
    pub detailed: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BranchListOutput {
    /// Every branch the graph holds, sorted by name in byte order, a branch
    /// that is not ready or whose retirement is pending included.
    pub branches: Vec<String>,
    /// Present only with `detailed=true`: one entry per branch the caller
    /// may `read`, in the order of `branches`. A branch the caller may not
    /// read is listed in `branches` alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Vec<BranchDetailOutput>>,
}

/// One live branch as `GET /branches?detailed=true` reports it. `from` and
/// `from_commit_id` say where the branch started, as its `POST /branches`
/// receipt did. A branch deleted and created again under the same name is a
/// new lifetime: its start and creation time are the later creation's. The
/// optional fields are absent on `main`; `head`, `from_commit_id` and
/// `updated_at` are absent on a branch that is not ready (a create that
/// registered the branch and wrote no tree) and on one whose retirement is
/// pending.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BranchDetailOutput {
    pub name: String,
    /// The current writer epoch on this branch incarnation, zero before its first claim.
    pub writer_epoch: u64,
    /// Whether the answering process holds that epoch under its current admission.
    pub held: bool,
    /// The commit a read of the branch sees: its newest commit, or the commit
    /// it started at while it has written none. Absent while the branch has
    /// no tree to read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<CommitOutput>,
    /// The branch this one started from, as that branch was named then; it
    /// may since have been deleted or recreated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// The commit the branch started at. A later merge does not move it;
    /// `GET /branches/merge-base` answers where two branches last met.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_commit_id: Option<String>,
    /// When the branch was created, as Unix epoch microseconds recorded to
    /// the second.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(example = 1714000000000000i64)]
    pub created_at: Option<i64>,
    /// When the head last moved, as Unix epoch microseconds: the time of the
    /// branch's newest commit, or `created_at` while it has written none.
    /// Absent with `head`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(example = 1714000000000000i64)]
    pub updated_at: Option<i64>,
    /// `true` when the branch's tree carries a tombstone: a delete crashed
    /// before it retired the branch, or finished after this listing read the
    /// branch set. Reads of the branch refuse with `branch_deleted`; the next
    /// `DELETE /branches/{branch_name}` finishes the retirement.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retirement_pending: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BranchDeleteOutput {
    pub uri: String,
    pub name: String,
    pub actor_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BranchMergeRequest {
    /// Source branch whose commits will be merged.
    pub source: String,
    /// Target branch that will receive the merge. Defaults to `main`.
    pub target: Option<String>,
    /// Delete the source branch after a successful merge. The deletion runs
    /// under its own `branch_delete` policy check; a refusal or failure is
    /// reported via `branch_deleted` / `branch_delete_error_details` on the response
    /// and never fails the already-landed merge.
    #[serde(default)]
    pub delete_branch: bool,
    /// Publish the merge as an unpublished commit (`branch merge … as commit`):
    /// the target head is unchanged until `commit publish`. Refused together
    /// with `delete_branch`, whose source the proposal still holds.
    #[serde(default)]
    pub as_commit: bool,
    /// Run the merge through classification and validation and stop: the
    /// response reports the outcome the merge would have now, a conflict
    /// fails with the same `409` a merge returns, and nothing is written.
    /// A read of both branches; refused together with `as_commit` and
    /// `delete_branch`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
    /// Session settings for this request (the Session settings RFC); see [`SettingsRequest`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<SettingsRequest>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BranchMergeOutcome {
    AlreadyUpToDate,
    FastForward,
    Merged,
}

impl From<MergeOutcome> for BranchMergeOutcome {
    fn from(value: MergeOutcome) -> Self {
        match value {
            MergeOutcome::AlreadyUpToDate => Self::AlreadyUpToDate,
            MergeOutcome::FastForward => Self::FastForward,
            MergeOutcome::Merged => Self::Merged,
        }
    }
}

impl BranchMergeOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AlreadyUpToDate => "already_up_to_date",
            Self::FastForward => "fast_forward",
            Self::Merged => "merged",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BranchMergeOutput {
    pub source: String,
    pub target: String,
    pub outcome: BranchMergeOutcome,
    /// This merge's own publication, including for a fast-forward. Always
    /// present on the wire; `null` only when already up to date.
    #[serde(deserialize_with = "Option::deserialize")]
    #[schema(required = true)]
    pub commit: Option<CommitOutput>,
    pub actor_id: Option<String>,
    /// Result of the requested post-merge source-branch deletion. Absent when
    /// `delete_branch` was not requested; `true` when the source branch was
    /// deleted; `false` when the deletion was refused or failed (the merge
    /// itself still succeeded — see `branch_delete_error_details`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_deleted: Option<bool>,
    /// Why the requested source-branch deletion did not happen. Present iff
    /// `branch_deleted` is `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_delete_error_details: Option<ErrorOutput>,
    /// `true` for a dry run: `outcome` is what the merge would do now, and
    /// `commit` is `null` because nothing was written.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum MergeConflictKind {
    DivergentInsert,
    DivergentUpdate,
    DeleteVsUpdate,
    OrphanEdge,
    UniqueViolation,
    CardinalityViolation,
    ValueConstraintViolation,
}

impl MergeConflictKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DivergentInsert => "divergent_insert",
            Self::DivergentUpdate => "divergent_update",
            Self::DeleteVsUpdate => "delete_vs_update",
            Self::OrphanEdge => "orphan_edge",
            Self::UniqueViolation => "unique_violation",
            Self::CardinalityViolation => "cardinality_violation",
            Self::ValueConstraintViolation => "value_constraint_violation",
        }
    }
}

impl From<EngineMergeConflictKind> for MergeConflictKind {
    fn from(value: EngineMergeConflictKind) -> Self {
        match value {
            EngineMergeConflictKind::DivergentInsert => Self::DivergentInsert,
            EngineMergeConflictKind::DivergentUpdate => Self::DivergentUpdate,
            EngineMergeConflictKind::DeleteVsUpdate => Self::DeleteVsUpdate,
            EngineMergeConflictKind::OrphanEdge => Self::OrphanEdge,
            EngineMergeConflictKind::UniqueViolation => Self::UniqueViolation,
            EngineMergeConflictKind::CardinalityViolation => Self::CardinalityViolation,
            EngineMergeConflictKind::ValueConstraintViolation => Self::ValueConstraintViolation,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct MergeConflictOutput {
    pub entity_kind: EntityKind,
    pub type_name: String,
    pub entity_id: Option<String>,
    pub kind: MergeConflictKind,
    pub message: String,
}

pub fn merge_conflict_output(
    value: &MergeConflict,
) -> Result<MergeConflictOutput, EntityTypeMappingError> {
    let (entity_kind, type_name) = entity_type_parts(&value.type_key)?;
    Ok(MergeConflictOutput {
        entity_kind,
        type_name: type_name.to_string(),
        entity_id: value.entity_id.clone(),
        kind: value.kind.into(),
        message: value.message.clone(),
    })
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ReadTargetOutput {
    pub branch: Option<String>,
    pub snapshot: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ReadOutput {
    pub query_name: String,
    pub target: ReadTargetOutput,
    pub row_count: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    #[schema(value_type = Value)]
    pub rows: Box<RawValue>,
    /// Effective graph head commit id of the exact snapshot this read was
    /// served from. On a fresh named branch this is the inherited source head,
    /// so it is immediately usable as `Omnigraph-If-Graph-Commit` (CLI:
    /// `--if-commit`) for the branch's first conditional write. The id and rows
    /// come from one pinned version, so no separate id fetch is needed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub graph_commit_id: Option<String>,
    /// Page state of a paged control read (`branch diff`); absent for every
    /// other answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page: Option<ReadPageOutput>,
    /// How the read ordered its rows when its order is a search: the
    /// search function, the direction its score ranks, whether the run's
    /// search was exhaustive, and the returned columns holding the score.
    /// Absent when the order is no search.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ranking: Option<RankingOutput>,
}

/// The ranking a read ordered its rows by.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RankingOutput {
    /// The search function the leading `order` key names.
    pub by: SearchFunction,
    /// `ascending` for a `nearest` distance (smaller is nearer),
    /// `descending` for a `bm25` or `rrf` score (larger is more relevant).
    pub order: RankOrder,
    /// Whether no row the search admitted and did not return outranks a
    /// returned one. `bm25` scores every match, so it is always exhaustive.
    /// `nearest` is exhaustive when the run searched every partition of the
    /// vector index, scored every row flat or returned every row it
    /// admitted, and `false` when a probe cap left partitions unsearched, so
    /// a nearer row may exist. `rrf` is exhaustive when its `nearest` arms
    /// are.
    pub exhaustive: bool,
    /// The returned columns that hold the ranking's own score, in return
    /// order; empty when the read returns none. A column computed from the
    /// score is not one.
    pub score_columns: Vec<String>,
}

/// The search function a ranked read orders by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SearchFunction {
    Nearest,
    Bm25,
    Rrf,
}

/// The direction a ranking's score orders rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RankOrder {
    Ascending,
    Descending,
}

/// The page state a `branch diff` answer carries: the exact commits it
/// compares, and the token `after page "<token>"` continues it with, absent
/// on its last page.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ReadPageOutput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_commit_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_commit_id: Option<String>,
    /// The merge base, for a branch's diff since it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

/// The effect of a branch statement sent to `POST /mutate`, tagged by `kind`.
/// A merge conflict has no kind: it is the 409 `POST /branches/merge` answers.
/// The statement grammar is `BranchStmt` in `omnigraph-compiler`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BranchOutcomeOutput {
    /// `name` was forked off `from` at the commit `from_commit_id`: the
    /// head of `from`, or the commit a `from commit "<id>"` start named,
    /// which `from` wrote.
    Created {
        from: String,
        name: String,
        from_commit_id: String,
    },
    /// `name` was removed.
    Deleted { name: String },
    /// `source` was merged into `target`; `merge` is the three-way result,
    /// one of `already_up_to_date`, `fast_forward`, `merged`.
    Merged {
        source: String,
        target: String,
        merge: BranchMergeOutcome,
    },
    /// `commit publish`: the receipt's `commit` is the now-published commit.
    Published,
    /// `commit drop`: the unpublished commit `graph_commit_id` is gone.
    Dropped { graph_commit_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ChangeOutput {
    /// The branch that received the effect, or the recorded target of an
    /// unattached write (a child inherits its base's target whatever the
    /// request named). For a branch statement: the created branch, the
    /// deleted branch (gone by the time this is read), or the merge target.
    pub branch: String,
    /// The declared mutation's name, or a branch statement's two keywords
    /// (`branch create`, `branch delete`, `branch merge`).
    pub query_name: String,
    /// Nodes the mutation touched. Not reported for a branch statement,
    /// which moves refs, not nodes or edges: `0` whenever `outcome` is present.
    pub affected_nodes: usize,
    /// Edges the mutation touched, under the `affected_nodes` rule.
    pub affected_edges: usize,
    pub actor_id: Option<String>,
    /// This write's own publication, including for a fast-forward merge.
    /// Always present on the wire; `null` for branch creation, deletion, or
    /// an already-up-to-date merge, which publish no graph content commit.
    #[serde(deserialize_with = "Option::deserialize")]
    #[schema(required = true)]
    pub commit: Option<CommitOutput>,
    /// Present only when the request was a branch statement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<BranchOutcomeOutput>,
    /// Present only when the request was a `load csv` statement whose plan
    /// the engine ran (`mode overwrite`): what the plan measured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executed: Option<LoadExecutedOutput>,
    /// The declared indexes of the touched types whose state asks for action
    /// (`missing`, `lagging`, `incompatible` or `unbuildable`; not `current`,
    /// not the standing `unsupported`), read after the load published. A load
    /// builds no index, so a loaded type lists its indexes as `missing` until
    /// `index build` (or a served `optimize`) builds them; answers are
    /// unchanged. An empty list means every index is in order. Absent when the
    /// check did not succeed: see `index_check_error`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexes_not_current: Option<Vec<IndexStatusOutput>>,
    /// Why the index check after the load failed. Present only then, and then
    /// `indexes_not_current` is absent: a failed check is not "no index to
    /// build". The load itself succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_check_error: Option<String>,
}

/// Load capability for a batch touching a node type with declared `@embed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum LoadEmbeddingGeneration {
    /// Loads never generate vectors, including with a configured provider.
    /// Supplied vectors are preserved; omissions follow schema nullability.
    Unsupported,
}

impl LoadEmbeddingGeneration {
    pub fn for_load(catalog: &Catalog, result: &LoadResult) -> Option<Self> {
        result
            .nodes_loaded
            .keys()
            .any(|name| {
                catalog
                    .node_types
                    .get(name)
                    .is_some_and(|node| !node.embed_sources.is_empty())
            })
            .then_some(Self::Unsupported)
    }

    pub const fn message(self) -> &'static str {
        match self {
            Self::Unsupported => {
                "Loads do not generate embeddings. Supplied vectors are preserved; omitted vectors follow schema nullability. Supply vectors in the input or prepare them with omnigraph embed."
            }
        }
    }
}

/// The state of one declared index. `lagging` costs time (entities written
/// since the build are read by a scan); `incompatible` refuses full-text
/// searches until the index is rebuilt; `unsupported` is a declaration no
/// index is built for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum IndexState {
    /// Built, and covers every current entity.
    Current,
    /// Declared and never built: lookups scan.
    Missing,
    /// Built, but entities written since are not covered, or coverage is unknown.
    Lagging,
    /// Built, and must be rebuilt before it serves: a full-text index whose
    /// analyzer does not match this server.
    Incompatible,
    /// Declared, and cannot be built yet because of the data (a vector
    /// property with no vectors); clears when the data allows and `index build`
    /// runs.
    Unbuildable,
    /// Declared, and Omnigraph builds no such index (a multi-property `@index`,
    /// or a property whose type has no index kind). No command clears it; a
    /// schema change does. A standing fact, not an alarm.
    Unsupported,
}

/// One declared index of one type and what a read finds of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct IndexStatusOutput {
    /// The type: `node:<Type>` or `edge:<Type>`.
    pub type_key: String,
    /// The indexed property: a declared property (several, comma-joined, for a
    /// composite), or `@id`, `@src` or `@dst` for the identity and endpoint
    /// indexes every type has. Always these logical names, however the graph
    /// was created.
    pub property: String,
    /// `btree`, `full_text` or `vector`.
    pub kind: String,
    pub state: IndexState,
    /// A machine-readable cause of a state other than `current`; an open set
    /// of tokens (`not_built`, `uncovered_entities`, `coverage_unknown`,
    /// `multiple_segments`, `full_text_index_rebuild_required`,
    /// `no_trainable_vectors`, `composite_unsupported`, `type_unindexable`,
    /// `edge_index_unsupported`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// What clears the state, as a closed token: `index_build`,
    /// `full_text_rebuild`, `load_vectors`, `schema_change` or `none` (no
    /// command repairs it yet). Absent for `current`. A key's full-text index
    /// reads `lagging` with `full_text_rebuild` after every later load, because
    /// an ordinary build never folds full-text: that is its steady state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remedy: Option<String>,
    /// The reason in words, with its remedy where there is one. For people,
    /// not for scripts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Entities the index covers; absent when coverage is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entities_indexed: Option<u64>,
    /// Entities the index does not cover; absent when coverage is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entities_unindexed: Option<u64>,
}

/// The status of every declared index of a branch, from one pinned snapshot
/// (`GET /graphs/{graph_id}/index-status`, `omnigraph index status`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct IndexStatusReportOutput {
    pub graph_branch: String,
    pub graph_manifest_version: u64,
    pub indexes: Vec<IndexStatusOutput>,
}

/// How many declared indexes are in each state, over the ready graphs' `main`
/// (`GET /readyz`): counts only, with no graph, type or property name.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct IndexStateCountsOutput {
    pub current: u64,
    pub missing: u64,
    pub lagging: u64,
    pub incompatible: u64,
    pub unbuildable: u64,
    /// A standing count of schema declarations Omnigraph builds nothing for;
    /// alert on the other four, not on this one.
    pub unsupported: u64,
}

impl From<omnigraph::db::IndexStateCounts> for IndexStateCountsOutput {
    fn from(counts: omnigraph::db::IndexStateCounts) -> Self {
        Self {
            current: counts.current,
            missing: counts.missing,
            lagging: counts.lagging,
            incompatible: counts.incompatible,
            unbuildable: counts.unbuildable,
            unsupported: counts.unsupported,
        }
    }
}

pub fn index_status_output(index: &omnigraph::db::IndexStatus) -> IndexStatusOutput {
    use omnigraph::db::IndexState as Engine;
    IndexStatusOutput {
        type_key: index.type_key.clone(),
        property: index.property.clone(),
        kind: index.kind.as_str().to_string(),
        state: match index.state {
            Engine::Current => IndexState::Current,
            Engine::Missing => IndexState::Missing,
            Engine::Lagging => IndexState::Lagging,
            Engine::Incompatible => IndexState::Incompatible,
            Engine::Unbuildable => IndexState::Unbuildable,
            Engine::Unsupported => IndexState::Unsupported,
        },
        reason: index.reason.map(str::to_string),
        remedy: index.remedy.map(|remedy| remedy.as_str().to_string()),
        message: index.message.clone(),
        entities_indexed: index.entities_indexed,
        entities_unindexed: index.entities_unindexed,
    }
}

pub fn index_status_report_output(
    report: &omnigraph::db::IndexStatusReport,
) -> IndexStatusReportOutput {
    IndexStatusReportOutput {
        graph_branch: report.graph_branch.clone(),
        graph_manifest_version: report.graph_manifest_version,
        indexes: report.indexes.iter().map(index_status_output).collect(),
    }
}

/// The two receipt fields a load's index check fills: the indexes asking for
/// action, or the reason the check failed. Neither when it did not run.
pub fn load_index_check_output(
    status: &omnigraph::loader::LoadIndexStatus,
) -> (Option<Vec<IndexStatusOutput>>, Option<String>) {
    use omnigraph::loader::LoadIndexStatus as Check;
    match status {
        Check::NotChecked => (None, None),
        Check::Checked(indexes) => (
            Some(indexes.iter().map(index_status_output).collect()),
            None,
        ),
        Check::Failed(error) => (None, Some(error.clone())),
    }
}

/// One record a `skip` load rejected: where it sat in the source and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RejectedRecordOutput {
    /// The 1-based line of the source.
    pub line: usize,
    pub reason: String,
}

/// How long each stage of a load took, in milliseconds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LoadTimingsOutput {
    /// Reading and parsing the source into records.
    pub parse_ms: u64,
    /// Typing the records and judging the whole set against the schema.
    pub validate_ms: u64,
    /// Staging the files and publishing the commit; `0` for a check.
    pub commit_ms: u64,
    pub total_ms: u64,
}

/// How a load ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum LoadStatus {
    /// One commit published the accepted records; `commit` names it.
    Published,
    /// The load only checked: every validation ran, nothing was written,
    /// `commit` is `null`, and the counts are what it would load.
    Checked,
    /// The load rejected every record, so it made no commit: `commit` is
    /// `null` and the counts are zero.
    NothingPublished,
}

/// The one report every load door answers (the CLI's `--json`, `POST /load`,
/// `POST /load/ndjson` and the MCP `load` tool), built from the engine's
/// outcome by [`load_report`]: the counts per type, the commit, the index
/// states, the records a `skip` load rejected and the stage timings.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct LoadReportOutput {
    /// The graph the load ran on, as the door was asked for it; absent where
    /// the route addresses the graph by its path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    pub branch: String,
    /// Base branch a fork was requested from (the request's `from`), echoed
    /// even when the branch already existed. `null` when `from` was absent.
    pub base_branch: Option<String>,
    pub branch_created: bool,
    #[schema(value_type = LoadModeSchema)]
    pub mode: LoadMode,
    /// Logical node declarations touched by this load, sorted by name.
    pub nodes: Vec<GraphBatchDeclarationOutput>,
    /// Logical edge declarations touched by this load, sorted by name.
    pub edges: Vec<GraphBatchDeclarationOutput>,
    pub total_entities: usize,
    /// `unsupported` when a loaded node type declares `@embed`, including
    /// when all vectors were supplied; `null` otherwise.
    #[serde(deserialize_with = "Option::deserialize")]
    #[schema(required = true)]
    pub embedding_generation: Option<LoadEmbeddingGeneration>,
    pub actor_id: Option<String>,
    pub status: LoadStatus,
    /// The commit the load published; `null` unless `status` is `published`.
    pub commit: Option<CommitOutput>,
    /// The declared indexes of the touched types that are not current
    /// (`missing`, `lagging`, `incompatible` or `unbuildable`), read after the
    /// load published. A load builds no index, so a loaded type lists its
    /// indexes as `missing` until `index build` (or a served `optimize`)
    /// builds them; answers are unchanged. An empty list means every index is
    /// in order. Absent unless the load published, and when the check did not
    /// succeed: see `index_check_error`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexes_not_current: Option<Vec<IndexStatusOutput>>,
    /// Why the index check after the load failed. Present only then, and then
    /// `indexes_not_current` is absent: a failed check is not "no index to
    /// build". The load itself succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_check_error: Option<String>,
    /// Records the load rejected (`on_error=skip`); always exact.
    #[serde(default)]
    pub rejected_count: usize,
    /// The rejected records, at most the first 1000, by source line.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rejected: Vec<RejectedRecordOutput>,
    /// How long each stage of the load took.
    #[serde(default)]
    pub timings: LoadTimingsOutput,
}

/// Build the report of a load from what the engine returned, the one place
/// any door does so. `uri` is the graph a route echoes back, if it does.
pub fn load_report(
    uri: Option<&str>,
    outcome: &LoadOutcome,
    catalog: &Catalog,
    mode: LoadMode,
    actor_id: Option<String>,
) -> LoadReportOutput {
    let (result, diagnostics, status, commit, (indexes_not_current, index_check_error)) =
        match outcome {
            LoadOutcome::Published(receipt) => (
                &receipt.result,
                &receipt.diagnostics,
                LoadStatus::Published,
                Some(commit_output(&receipt.commit)),
                load_index_check_output(&receipt.index_status),
            ),
            LoadOutcome::Checked(load) => (
                &load.result,
                &load.diagnostics,
                LoadStatus::Checked,
                None,
                (None, None),
            ),
            LoadOutcome::NothingAccepted(load) => (
                &load.result,
                &load.diagnostics,
                LoadStatus::NothingPublished,
                None,
                (None, None),
            ),
        };
    let (nodes, edges, total_entities) = load_declaration_outputs(result);
    LoadReportOutput {
        uri: uri.map(str::to_string),
        branch: result.branch.clone(),
        base_branch: result.base_branch.clone(),
        branch_created: result.branch_created,
        mode,
        nodes,
        edges,
        total_entities,
        embedding_generation: LoadEmbeddingGeneration::for_load(catalog, result),
        actor_id,
        status,
        commit,
        indexes_not_current,
        index_check_error,
        rejected_count: diagnostics.rejected_total,
        rejected: diagnostics
            .rejected
            .iter()
            .map(|record| RejectedRecordOutput {
                line: record.line,
                reason: record.reason.clone(),
            })
            .collect(),
        timings: LoadTimingsOutput {
            parse_ms: diagnostics.timings.parse_ms,
            validate_ms: diagnostics.timings.validate_ms,
            commit_ms: diagnostics.timings.commit_ms,
            total_ms: diagnostics.timings.total_ms,
        },
    }
}

/// What a `load csv` statement's plan measured as it ran, beside the
/// statement's [`ChangeOutput`]: the source partitions and bytes it read, the
/// count its sink staged, and what each operator did. Absent for an append
/// or merge load, which the keyed adapters run, and for every other change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LoadExecutedOutput {
    /// Source partitions the plan read.
    pub partitions: u32,
    /// Entities the sink staged.
    pub rows: u64,
    /// Bytes of the captured source.
    pub source_bytes: u64,
    /// One entry per node of the executed plan in post-order, the source
    /// first.
    pub operators: Vec<LoadOperatorExecutedOutput>,
}

/// What one operator of an executed load plan did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LoadOperatorExecutedOutput {
    /// The plan node's `id`, as the explain document numbers it.
    pub id: u64,
    /// The plan node's kind: `CsvSource`, `Validate`, `FragmentWrite`.
    pub node: String,
    /// The operator the node built.
    pub operator: String,
    /// What the operator emitted; the sink counts what it staged.
    pub rows: u64,
    /// Nanoseconds the operator was computing: the polls of its stream and of
    /// its workers, never the time it waited for its input or for storage.
    pub elapsed_compute_ns: u64,
    /// Nanoseconds from the operator's first poll to its end, waits included;
    /// `0` where no end was recorded.
    pub wall_ns: u64,
    /// The output partitions the operator ran, each its own stream: a
    /// `CsvSource`'s parsers, 1 for every other operator.
    #[serde(default = "one_partition")]
    pub partitions: u32,
    /// The slices of the source a `CsvSource` cut and parsed, in slice order;
    /// absent for every other operator.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slices: Vec<LoadSliceExecutedOutput>,
}

fn one_partition() -> u32 {
    1
}

/// What one slice of a `CsvSource` measured: a byte range of the capture
/// parsed whole by one partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LoadSliceExecutedOutput {
    /// The slice's position in the source, from 0; a slice's rows are the
    /// same on every run.
    pub slice: u32,
    /// The partition that claimed the slice; which one varies between runs.
    pub partition: u32,
    /// The records the slice held.
    pub rows: u64,
    /// Nanoseconds the slice's parse and normalization took.
    pub elapsed_compute_ns: u64,
    /// Nanoseconds the slice's partition waited for the source's bytes.
    #[serde(default)]
    pub read_ns: u64,
    /// Nanoseconds after the source's first poll at which the slice was
    /// claimed.
    pub start_ns: u64,
    /// Nanoseconds after the source's first poll at which the slice's last
    /// batch was sent.
    pub end_ns: u64,
}

/// One logical declaration touched by a graph-batch load.
///
/// This deliberately carries the accepted-schema name, not a backing dataset
/// selector, path, or Lance identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct GraphBatchDeclarationOutput {
    pub name: String,
    pub entities_loaded: usize,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct CommitOutput {
    pub graph_commit_id: String,
    pub graph_branch: Option<String>,
    pub graph_manifest_version: u64,
    pub parent_commit_id: Option<String>,
    pub merged_parent_commit_id: Option<String>,
    pub actor_id: Option<String>,
    /// Commit creation time as Unix epoch microseconds.
    #[schema(example = 1714000000000000i64)]
    pub created_at: i64,
    /// `false` for an unpublished commit (a write `as commit`) or an
    /// unattached snapshot (a write `as unattached branch`): readable by its
    /// id, invisible to every branch read; only the former publishes.
    /// `graph_manifest_version` is then the detached version holding it.
    /// Always `kind == published`.
    #[serde(default = "published_by_default")]
    pub published: bool,
    /// Which kind of commit this is. Required on the wire; a legacy receipt
    /// without it derives `published` or `unpublished` from `published`.
    #[serde(default)]
    #[schema(required = true)]
    pub kind: CommitKind,
    /// The root of an unattached snapshot's chain, the snapshot's own id on
    /// a root; `null` for the other kinds.
    #[serde(default)]
    pub root_commit_id: Option<String>,
}

impl<'de> Deserialize<'de> for CommitOutput {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Receipt {
            graph_commit_id: String,
            graph_branch: Option<String>,
            graph_manifest_version: u64,
            parent_commit_id: Option<String>,
            merged_parent_commit_id: Option<String>,
            actor_id: Option<String>,
            created_at: i64,
            #[serde(default = "published_by_default")]
            published: bool,
            #[serde(default, deserialize_with = "deserialize_commit_kind")]
            kind: Option<CommitKind>,
            #[serde(default)]
            root_commit_id: Option<String>,
        }

        let receipt = Receipt::deserialize(deserializer)?;
        let kind = receipt.kind.unwrap_or(if receipt.published {
            CommitKind::Published
        } else {
            CommitKind::Unpublished
        });
        Ok(Self {
            graph_commit_id: receipt.graph_commit_id,
            graph_branch: receipt.graph_branch,
            graph_manifest_version: receipt.graph_manifest_version,
            parent_commit_id: receipt.parent_commit_id,
            merged_parent_commit_id: receipt.merged_parent_commit_id,
            actor_id: receipt.actor_id,
            created_at: receipt.created_at,
            published: receipt.published,
            kind,
            root_commit_id: receipt.root_commit_id,
        })
    }
}

fn deserialize_commit_kind<'de, D>(deserializer: D) -> Result<Option<CommitKind>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    CommitKind::deserialize(deserializer).map(Some)
}

fn published_by_default() -> bool {
    true
}

/// `published`: a commit of a branch's lineage. `unpublished`: a proposal
/// (`as commit`) awaiting `commit publish`. `unattached`: an unattached
/// snapshot (`as unattached branch`), which never publishes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum CommitKind {
    #[default]
    Published,
    Unpublished,
    Unattached,
}

impl From<GraphCommitKind> for CommitKind {
    fn from(kind: GraphCommitKind) -> Self {
        match kind {
            GraphCommitKind::Published => Self::Published,
            GraphCommitKind::Unpublished => Self::Unpublished,
            GraphCommitKind::Unattached => Self::Unattached,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CommitListOutput {
    pub commits: Vec<CommitOutput>,
    /// The head a paged listing's first page resolved; every later page
    /// answers for its first-parent chain and repeats it as its page token
    /// carries it, unchecked. Present only when the request set `limit` or
    /// `page_token`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_commit_id: Option<String>,
    /// Continue THIS listing below the last commit of the page. Absent on the
    /// last page and on an unpaged listing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

/// Logical operation of one change. Ordering rank is frozen:
/// insert before update before delete within one entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChangeOp {
    Insert,
    Update,
    Delete,
}

impl ChangeOp {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "insert" => Some(Self::Insert),
            "update" => Some(Self::Update),
            "delete" => Some(Self::Delete),
            _ => None,
        }
    }
}

/// Graph-scoped type identity. `id` is opaque: it survives a supported rename
/// and changes after drop/re-add. It is not a type-name selector or path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChangeTypeOutput {
    pub id: String,
    pub name: String,
}

/// Edge endpoints as graph references. Endpoints belong to each image, so an
/// endpoint-moving update has distinct before and after endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChangeEndpointsOutput {
    pub from: String,
    pub to: String,
}

/// One exact logical entity image, decoded with the commit-era schema.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct ChangeImageOutput {
    /// Exact logical property values, user-schema keys verbatim; a null cell
    /// keeps its key, an absent key was outside that commit's schema.
    pub properties: Value,
    /// Present for edge images only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoints: Option<ChangeEndpointsOutput>,
}

/// One entity change. Cause is stated once on the enclosing block, never here.
/// An insert carries only `after`, an update exact `before` and `after`, a
/// delete only `before`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct EntityChangeOutput {
    pub kind: EntityKind,
    pub r#type: ChangeTypeOutput,
    pub id: String,
    pub op: ChangeOp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<ChangeImageOutput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<ChangeImageOutput>,
}

/// The commit cause of one change block, stated once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChangeCauseOutput {
    pub graph_commit_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_commit_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merged_parent_commit_id: Option<String>,
    /// The branch the commit originally landed on (not the requested branch).
    pub authored_branch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor_id: Option<String>,
    /// Authorship time as Unix epoch microseconds — minted before dataset
    /// effects and stable across retries; deliberately not labeled a commit or
    /// publication time.
    #[schema(example = 1714000000000000i64)]
    pub authored_at: i64,
}

/// One bounded page of the finite commit entity diff.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct CommitChangesOutput {
    pub cause: ChangeCauseOutput,
    pub changes: Vec<EntityChangeOutput>,
    /// Continue THIS bounded response. Absent on the final page. Never a feed
    /// cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

/// One commit block inside a feed page.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ChangeBlockOutput {
    pub cause: ChangeCauseOutput,
    pub changes: Vec<EntityChangeOutput>,
}

/// One bounded feed poll result.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ChangeFeedOutput {
    pub blocks: Vec<ChangeBlockOutput>,
    /// Continue this poll's captured cut. Absent on a terminal page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
    /// Durable caller-owned cursor, advanced only over complete commits and
    /// returned only on a terminal page — an interrupted poll never advances
    /// it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Present with `cursor` on a terminal page: true when the page reached
    /// its captured head, false when more complete commits already wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caught_up: Option<bool>,
}

/// Query parameters for the finite commit entity diff.
#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct CommitChangesQuery {
    /// Opaque continuation from the preceding page of this response.
    pub page_token: Option<String>,
    /// Maximum changes per page, 1 to 8192; defaults to 1000. Above 8192
    /// the request fails with 413; zero is refused with 400.
    #[param(minimum = 1, maximum = 8192, default = 1000)]
    pub limit: Option<usize>,
    /// Repeatable filter: node | edge.
    #[serde(default)]
    pub kind: Vec<EntityKind>,
    /// Repeatable filter: accepted-schema type name.
    #[serde(default)]
    pub r#type: Vec<String>,
    /// Repeatable filter: insert | update | delete.
    #[serde(default)]
    pub op: Vec<ChangeOp>,
    /// Repeatable session setting, `name=value` in GQ spelling
    /// (`set=merge_lineage=off`); only `request`-scope settings are accepted.
    /// Values are validated as session settings; `engine` does not change
    /// change-feed execution.
    #[serde(default)]
    pub set: Vec<String>,
}

/// One bounded page of a graph diff: the net entity changes between two
/// resolved commits, in the commit diff's entity shape and order. There is no
/// cause: a range has no single author.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct DiffOutput {
    /// The commit the `from` side resolved to; for a branch diff, the merge
    /// base.
    pub from_commit_id: String,
    /// The commit the `to` side resolved to; for a branch diff, the source
    /// head.
    pub to_commit_id: String,
    /// The merge base, present only for a branch diff.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_commit_id: Option<String>,
    pub changes: Vec<EntityChangeOutput>,
    /// Continue THIS bounded response; later pages answer for the same two
    /// commits. Absent on the final page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
}

/// Query parameters for a two-point graph diff.
#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct DiffQuery {
    /// Read target the diff starts from: a branch name (its head now) or a
    /// graph commit id. A string naming both is refused.
    pub from: String,
    /// Read target the diff ends at, spelled as `from`.
    pub to: String,
    /// Opaque continuation from the preceding page of this response.
    pub page_token: Option<String>,
    /// Maximum changes per page, 1 to 8192; defaults to 1000. Above 8192
    /// the request fails with 413; zero is refused with 400.
    #[param(minimum = 1, maximum = 8192, default = 1000)]
    pub limit: Option<usize>,
    /// Repeatable filter: node | edge.
    #[serde(default)]
    pub kind: Vec<EntityKind>,
    /// Repeatable filter: accepted-schema type name.
    #[serde(default)]
    pub r#type: Vec<String>,
    /// Repeatable filter: insert | update | delete.
    #[serde(default)]
    pub op: Vec<ChangeOp>,
}

/// Query parameters for a branch diff: what `source` changed since its merge
/// base with `target`.
#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct BranchDiffQuery {
    /// Branch whose changes are reported.
    pub source: String,
    /// Branch the source is compared against. Defaults to `main`.
    pub target: Option<String>,
    /// Opaque continuation from the preceding page of this response.
    pub page_token: Option<String>,
    /// Maximum changes per page, 1 to 8192; defaults to 1000. Above 8192
    /// the request fails with 413; zero is refused with 400.
    #[param(minimum = 1, maximum = 8192, default = 1000)]
    pub limit: Option<usize>,
    /// Repeatable filter: node | edge.
    #[serde(default)]
    pub kind: Vec<EntityKind>,
    /// Repeatable filter: accepted-schema type name.
    #[serde(default)]
    pub r#type: Vec<String>,
    /// Repeatable filter: insert | update | delete.
    #[serde(default)]
    pub op: Vec<ChangeOp>,
}

/// Query parameters for the merge base of two branches.
#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct MergeBaseQuery {
    /// Branch that would be merged.
    pub source: String,
    /// Branch that would receive the merge. Defaults to `main`.
    pub target: Option<String>,
}

/// The commit a merge of `source` into `target` would classify against, and
/// the two heads it was computed from.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct MergeBaseOutput {
    pub source: String,
    pub target: String,
    pub source_commit_id: String,
    pub target_commit_id: String,
    pub merge_base: CommitOutput,
}

/// Query parameters for the change feed poll.
#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ChangeFeedQuery {
    /// Branch whose first-parent history is polled. Defaults to `main`.
    pub branch: Option<String>,
    /// Durable cursor from a prior terminal page. Mutually exclusive with
    /// `start` and `page_token`.
    pub cursor: Option<String>,
    /// Explicit start mode: `now` (default) | `beginning` |
    /// `after:<commit_id>`. Mutually exclusive with `cursor` and `page_token`.
    pub start: Option<String>,
    /// Continuation of one bounded poll (keeps its captured cut). Mutually
    /// exclusive with `cursor` and `start`.
    pub page_token: Option<String>,
    /// Maximum changes per page, 1 to 8192; defaults to 1000. Above 8192
    /// the request fails with 413; zero is refused with 400.
    #[param(minimum = 1, maximum = 8192, default = 1000)]
    pub limit: Option<usize>,
    /// Repeatable filter: node | edge.
    #[serde(default)]
    pub kind: Vec<EntityKind>,
    /// Repeatable filter: accepted-schema type name.
    #[serde(default)]
    pub r#type: Vec<String>,
    /// Repeatable filter: insert | update | delete.
    #[serde(default)]
    pub op: Vec<ChangeOp>,
    /// Repeatable session setting, `name=value` in GQ spelling
    /// (`set=merge_lineage=off`); only `request`-scope settings are accepted.
    /// Values are validated as session settings; `engine` does not change
    /// change-feed execution.
    #[serde(default)]
    pub set: Vec<String>,
}

/// Body for the change baseline handshake.
#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ChangeBaselineRequest {
    /// Branch to capture. Defaults to `main`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    /// Feed scope the resume cursor is bound to. The snapshot honors `kind`
    /// and `type`; `op` constrains only subsequent polls.
    #[serde(default)]
    pub kind: Vec<EntityKind>,
    #[serde(default)]
    pub r#type: Vec<String>,
    #[serde(default)]
    pub op: Vec<ChangeOp>,
}

/// Terminal payload of a baseline stream: the captured snapshot commit and
/// the cursor that resumes the feed immediately after it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChangeBaselineOutput {
    pub snapshot_commit_id: String,
    pub resume_cursor: String,
}

/// Wire envelope of the FINAL baseline stream line: `{"baseline": {...}}`,
/// distinguishable from snapshot records (which carry `type`/`edge` keys).
/// Emitted exactly once, only after every snapshot record — an interrupted
/// stream has no terminal record and therefore no usable cursor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChangeBaselineRecord {
    pub baseline: ChangeBaselineOutput,
}

/// Error envelope for the read-only change surfaces (`…/changes`,
/// `…/changes/baseline`, `…/commits/{commit_id}/changes`): a wire-compatible
/// projection of [`ErrorOutput`] restricted to the graph-vocabulary details
/// those routes can produce after their error projection. The write-path
/// conflict shapes (key / published-dataset-version / merge / read-set) are
/// structurally absent because change routes cannot produce them. Servers
/// serialize [`ErrorOutput`]; every field a change route can populate appears
/// here with the same name and meaning, and absent optionals are wire-compatible.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ChangeErrorOutput {
    pub error: String,
    /// The failure's registry code, as on [`ErrorOutput`].
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = ErrorCode, required = true)]
    pub code: Option<ErrorCode>,
    /// What the request did and what to do next, as on [`ErrorOutput`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = DispositionOutput, required = true)]
    pub disposition: Option<DispositionOutput>,
    /// Set with HTTP 400 and `api_contract_mismatch`, as on [`ErrorOutput`]:
    /// contract admission refuses before a change route runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_contract: Option<compat::ApiRange>,
    /// Set with `api_contract_mismatch` when `Omnigraph-Require` named
    /// something this server does not understand: the names, so a client can
    /// say which behaviour it asked for. Nothing ran.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unknown_requirements: Vec<String>,
    /// Set when a requested limit exceeds a public ceiling, or a single change
    /// exceeds the poll's own byte ceiling.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_limit: Option<ResourceLimitOutput>,
    /// Set with HTTP 503 when the graph has a durable recovery intent that
    /// must be resolved before the requested change read can proceed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_required: Option<RecoveryRequiredOutput>,
    /// Set with HTTP 410 when retained history can no longer reconstruct a
    /// change continuation. Recover via the baseline handshake.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_feed_gap: Option<ChangeFeedGapOutput>,
    /// Set with HTTP 409 when a commit entity diff is refused (parentless
    /// commit or an unprovable schema boundary).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_diff_refusal: Option<ChangeDiffRefusalOutput>,
}

/// Inline read-query request for `POST /query`.
///
/// Mutations are rejected with 400 — use `POST /mutate` for write queries.
/// Field names are deliberately short (`query`, `name`) to match the GQ
/// keyword and the CLI `-e` flag.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct QueryRequest {
    /// GQ read-query source. May declare one or more named queries; pick one
    /// with `name` when more than one is declared. Mutations
    /// (`insert`/`update`/`delete`) get 400 — use `POST /mutate` instead. May be the branch
    /// statement `branch list` or a branch control read (`branch diff …`,
    /// `branch merge-base …`, `branch merge … dry run`), sent with no `name`,
    /// `params`, `branch`, or `snapshot`; or one `explain` statement (`explain query …`), which
    /// answers the v2 plan instead of
    /// running it, as one result per plan node (fields `tree`, `depth`, `node`,
    /// `detail`: the logical, physical and available DataFusion trees, then `plan` entries for
    /// the passes and the document's other fields), under the same `params`,
    /// `branch`, or `snapshot` as the query itself. `explain load csv …` answers the accepted
    /// load plan as the same results (`logical_initial`, `logical`, `physical`, then `plan`
    /// entries), under `branch` alone: `snapshot`, `name` and `params` are refused.
    /// It requires the load's `change` permission before probing source metadata,
    /// reads no payload byte, and publishes nothing.
    #[schema(
        example = "query get_person($name: String) {\n    match {\n        $p: Person { name: $name }\n    }\n    return { $p.name, $p.age }\n}"
    )]
    pub query: String,
    /// Name of the query to run when `query` declares multiple. Optional when
    /// only one query is declared.
    pub name: Option<String>,
    /// JSON object whose keys match the query's declared parameters.
    pub params: Option<Value>,
    /// Branch to read from. Mutually exclusive with `snapshot`. Defaults to `main`.
    pub branch: Option<String>,
    /// Snapshot id to read from. Mutually exclusive with `branch`.
    pub snapshot: Option<String>,
    /// Session settings for this request (the Session settings RFC); see [`SettingsRequest`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<SettingsRequest>,
}

/// Query parameters shared by `GET` and `HEAD /graphs/{graph_id}/blob`.
#[derive(Debug, Clone, Serialize, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct BlobReadQuery {
    /// Select a logical node or edge cell.
    pub entity: EntityKind,
    /// Accepted-schema node or edge type name.
    pub r#type: String,
    /// Logical entity id within the selected type.
    pub id: String,
    /// Accepted-schema Blob property name.
    pub property: String,
    /// Branch to read. Mutually exclusive with `snapshot`; defaults to `main`.
    pub branch: Option<String>,
    /// Immutable graph snapshot id. Mutually exclusive with `branch`.
    pub snapshot: Option<String>,
}

/// One logical graph Blob cell.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BlobSelectorOutput {
    pub entity: EntityKind,
    pub r#type: String,
    pub id: String,
    pub property: String,
}

impl From<&BlobReadQuery> for BlobSelectorOutput {
    fn from(query: &BlobReadQuery) -> Self {
        Self {
            entity: query.entity,
            r#type: query.r#type.clone(),
            id: query.id.clone(),
            property: query.property.clone(),
        }
    }
}

/// Descriptor classification returned by `blob stat`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BlobContentKindOutput {
    Managed,
    External,
}

/// The caller's requested read target together with the immutable graph
/// snapshot that was actually resolved.
///
/// `branch` and `snapshot` echo the request and are mutually exclusive. Both
/// are absent when the caller accepted the default branch. `resolved_snapshot`
/// is always present so embedded and remote clients can identify the exact
/// graph view with the same output shape.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BlobResolvedTargetOutput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<String>,
    pub resolved_snapshot: String,
}

impl BlobResolvedTargetOutput {
    pub fn from_read_query(query: &BlobReadQuery, resolved_snapshot: impl Into<String>) -> Self {
        Self {
            branch: query.branch.clone(),
            snapshot: query.snapshot.clone(),
            resolved_snapshot: resolved_snapshot.into(),
        }
    }
}

/// Transport-neutral metadata for one non-null Blob cell.
///
/// Managed content carries `size` and `etag`; external content carries `uri`.
/// Inapplicable fields are omitted rather than serialized as JSON nulls.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BlobStatOutput {
    pub selector: BlobSelectorOutput,
    pub kind: BlobContentKindOutput,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    pub target: BlobResolvedTargetOutput,
}

impl BlobStatOutput {
    pub fn managed(
        query: &BlobReadQuery,
        resolved_snapshot: impl Into<String>,
        size: u64,
        etag: impl Into<String>,
    ) -> Self {
        Self {
            selector: query.into(),
            kind: BlobContentKindOutput::Managed,
            size: Some(size),
            etag: Some(etag.into()),
            uri: None,
            target: BlobResolvedTargetOutput::from_read_query(query, resolved_snapshot),
        }
    }

    pub fn external(
        query: &BlobReadQuery,
        resolved_snapshot: impl Into<String>,
        uri: impl Into<String>,
    ) -> Self {
        Self {
            selector: query.into(),
            kind: BlobContentKindOutput::External,
            size: None,
            etag: None,
            uri: Some(uri.into()),
            target: BlobResolvedTargetOutput::from_read_query(query, resolved_snapshot),
        }
    }
}

/// Query parameters of `PUT` and `DELETE /graphs/{graph_id}/blob`.
///
/// A write names a branch and never a snapshot; an unknown parameter,
/// `snapshot` included, is refused.
#[derive(Debug, Clone, Serialize, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(deny_unknown_fields)]
pub struct BlobWriteQuery {
    /// Select a logical node or edge cell.
    pub entity: EntityKind,
    /// Accepted-schema node or edge type name.
    pub r#type: String,
    /// Logical id of an existing entity within the selected type.
    pub id: String,
    /// Accepted-schema Blob property name.
    pub property: String,
    /// Branch to write. Defaults to `main`.
    pub branch: Option<String>,
}

impl From<&BlobWriteQuery> for BlobSelectorOutput {
    fn from(query: &BlobWriteQuery) -> Self {
        Self {
            entity: query.entity,
            r#type: query.r#type.clone(),
            id: query.id.clone(),
            property: query.property.clone(),
        }
    }
}

/// The state a Blob write left its cell in. Separate from
/// [`BlobContentKindOutput`]: a write can leave the cell null, a stat never
/// describes one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BlobWriteState {
    Managed,
    Null,
}

/// Receipt of a Blob put or clear.
///
/// A put leaves managed bytes, with their `size` and `etag`; a clear leaves
/// null, with neither. The `etag` is the one a read at `commit` reports.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BlobWriteOutput {
    pub selector: BlobSelectorOutput,
    /// The branch the write published to.
    pub branch: String,
    pub kind: BlobWriteState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    pub actor_id: Option<String>,
    /// The write's own publication. Always present on the wire; `null` only
    /// for a clear of a cell that was already null, which publishes nothing.
    #[serde(deserialize_with = "Option::deserialize")]
    #[schema(required = true)]
    pub commit: Option<CommitOutput>,
}

/// Map an engine Blob write outcome to its receipt. The server and the CLI's
/// embedded writes share it, so both report the same receipt.
pub fn blob_write_output(
    selector: BlobSelectorOutput,
    branch: impl Into<String>,
    outcome: &omnigraph::BlobWriteOutcome,
    actor_id: Option<String>,
) -> BlobWriteOutput {
    let branch = branch.into();
    match outcome {
        omnigraph::BlobWriteOutcome::Managed {
            length,
            etag,
            commit,
        } => BlobWriteOutput {
            selector,
            branch,
            kind: BlobWriteState::Managed,
            size: Some(*length),
            etag: Some(etag.as_str().to_string()),
            actor_id,
            commit: Some(commit_output(commit)),
        },
        omnigraph::BlobWriteOutcome::Null { commit } => BlobWriteOutput {
            selector,
            branch,
            kind: BlobWriteState::Null,
            size: None,
            etag: None,
            actor_id,
            commit: commit.as_ref().map(commit_output),
        },
    }
}

/// Parse the `If-Match` field lines of a Blob write into its precondition.
///
/// Returns `Ok(None)` when no line is present. A field of exactly `*` is
/// [`omnigraph::BlobPrecondition::AnyExisting`]; otherwise the comma-separated
/// entity tags of every line form [`omnigraph::BlobPrecondition::Tags`]. Weak
/// tags never match a strong comparison, so they are dropped: a list of only
/// weak tags matches nothing. A malformed field, an empty one, or `*` beside
/// another element is refused, so a write never runs under a precondition it
/// misread. The server and the CLI share this parser.
pub fn parse_blob_if_match<'a>(
    lines: impl IntoIterator<Item = &'a [u8]>,
) -> Result<Option<omnigraph::BlobPrecondition>, String> {
    fn skip_ows(mut rest: &[u8]) -> &[u8] {
        while let [b' ' | b'\t', tail @ ..] = rest {
            rest = tail;
        }
        rest
    }
    let malformed = || "If-Match must be `*` or a list of quoted entity tags".to_string();

    let mut present = false;
    let mut any = false;
    let mut elements = 0_usize;
    let mut tags = Vec::new();
    for line in lines {
        present = true;
        let mut rest = skip_ows(line);
        while !rest.is_empty() {
            if let [b',', tail @ ..] = rest {
                rest = skip_ows(tail);
                continue;
            }
            if let [b'*', tail @ ..] = rest {
                any = true;
                rest = tail;
            } else {
                let (weak, quoted) = match rest.strip_prefix(b"W/") {
                    Some(quoted) => (true, quoted),
                    None => (false, rest),
                };
                let [b'"', body @ ..] = quoted else {
                    return Err(malformed());
                };
                let close = body
                    .iter()
                    .position(|byte| *byte == b'"')
                    .ok_or_else(malformed)?;
                let opaque = &body[..close];
                if !opaque
                    .iter()
                    .all(|byte| matches!(byte, 0x21 | 0x23..=0x7e | 0x80..=0xff))
                {
                    return Err(malformed());
                }
                // A tag that is not UTF-8 can never equal an engine-issued
                // ETag, so leaving it out changes no outcome.
                if !weak && let Ok(opaque) = std::str::from_utf8(opaque) {
                    tags.push(omnigraph::BlobEtag::from_tag(format!("\"{opaque}\"")));
                }
                rest = &body[close + 1..];
            }
            elements += 1;
            rest = skip_ows(rest);
            match rest {
                [] => {}
                [b',', tail @ ..] => rest = skip_ows(tail),
                _ => return Err(malformed()),
            }
        }
    }
    if !present {
        return Ok(None);
    }
    match (any, elements) {
        (_, 0) => Err(malformed()),
        (true, 1) => Ok(Some(omnigraph::BlobPrecondition::AnyExisting)),
        (true, _) => Err(malformed()),
        (false, _) => Ok(Some(omnigraph::BlobPrecondition::Tags(tags))),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ChangeRequest {
    /// GQ mutation source containing `insert`, `update`, or `delete` statements.
    /// May declare multiple named mutations; pick one with `name`. May instead
    /// be one branch statement (grammar: `BranchStmt` in `omnigraph-compiler`),
    /// sent with no `name`, `params`, or `branch`.
    #[schema(
        example = "query insert_person($name: String, $age: I32) {\n    insert Person { name: $name, age: $age }\n}"
    )]
    pub query: String,
    /// Name of the mutation to run when `query` declares multiple.
    #[serde(default)]
    pub name: Option<String>,
    /// JSON object whose keys match the mutation's declared parameters.
    #[serde(default)]
    pub params: Option<Value>,
    /// Target branch. Defaults to `main`.
    #[serde(default)]
    pub branch: Option<String>,
    /// Session settings for this request (the Session settings RFC); see [`SettingsRequest`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<SettingsRequest>,
}

/// Body for `POST /queries/{name}` — invokes the server-side stored query
/// named in the path. The query source and name come from the registry,
/// never the body; only the runtime inputs are supplied here.
#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct InvokeStoredQueryRequest {
    /// JSON object whose keys match the stored query's declared parameters.
    #[serde(default)]
    pub params: Option<Value>,
    /// Branch to run against. Defaults to `main`; for a stored mutation the
    /// write targets this branch.
    #[serde(default)]
    pub branch: Option<String>,
    /// Snapshot id to read from (read queries only — rejected for a stored
    /// mutation). Mutually exclusive with `branch`.
    #[serde(default)]
    pub snapshot: Option<String>,
    /// The kind the caller expects: `Some(false)` for
    /// `omnigraph query <name>`, `Some(true)` for `omnigraph mutate <name>`.
    /// When set and it disagrees with the stored query's actual kind, the
    /// server rejects the call (400) so the verb asserts the kind. `None`
    /// (the default) skips the check — preserving older clients and aliases.
    #[serde(default)]
    pub expect_mutation: Option<bool>,
}

/// Response for `POST /queries/{name}`: the read envelope for a stored
/// read, or the mutation envelope for a stored mutation. Serialized
/// **untagged**, so the wire shape is exactly [`ReadOutput`] or
/// [`ChangeOutput`] — classification follows the stored query, not a
/// wrapper field.
#[derive(Debug, Serialize, ToSchema)]
#[serde(untagged)]
pub enum InvokeStoredQueryOutput {
    Read(ReadOutput),
    Change(ChangeOutput),
}

/// The kind of a stored-query parameter, decomposed so a client (e.g. an
/// MCP server) can build a typed input schema with a closed `match` and
/// never re-parse omnigraph's type spelling. `bigint`/`date`/`datetime`/
/// `blob` are carried as JSON strings on the wire: a 64-bit integer past
/// 2^53 loses precision as a JSON number, and Date/DateTime are ISO
/// strings, Blob a blob-URI string.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ParamKind {
    String,
    Bool,
    Int,
    #[serde(rename = "bigint")]
    BigInt,
    Float,
    Date,
    #[serde(rename = "datetime")]
    DateTime,
    Blob,
    Vector,
    List,
}

/// One declared parameter of a stored query, projected for the catalog.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ParamDescriptor {
    pub name: String,
    pub kind: ParamKind,
    /// Element kind when `kind == list` (always a scalar — the grammar
    /// forbids lists of vectors or nested lists).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub item_kind: Option<ParamKind>,
    /// Dimension when `kind == vector`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vector_dim: Option<u32>,
    /// `false` → the caller must supply it; `true` → optional.
    pub nullable: bool,
}

/// One entry in the stored-query catalog (`GET /queries`).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct QueryCatalogEntry {
    /// Registry key / invoke path segment (`POST /queries/{name}`).
    pub name: String,
    /// MCP tool id (the `tool_name` override, else `name`).
    pub tool_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instruction: Option<String>,
    /// `true` for a stored mutation → an MCP read-only hint of `false`.
    pub mutation: bool,
    pub params: Vec<ParamDescriptor>,
}

/// Response for `GET /queries`: every stored query in a graph's
/// registry, each with typed parameters.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct QueriesCatalogOutput {
    pub queries: Vec<QueryCatalogEntry>,
}

/// Total map from a resolved scalar to its catalog kind. Exhaustive on
/// purpose: a new `ScalarType` is a compile error here until catalogued.
fn scalar_kind(scalar: ScalarType) -> ParamKind {
    match scalar {
        ScalarType::String => ParamKind::String,
        ScalarType::Bool => ParamKind::Bool,
        ScalarType::I32 | ScalarType::U32 => ParamKind::Int,
        ScalarType::I64 | ScalarType::U64 => ParamKind::BigInt,
        ScalarType::F32 | ScalarType::F64 => ParamKind::Float,
        ScalarType::Date => ParamKind::Date,
        ScalarType::DateTime => ParamKind::DateTime,
        ScalarType::Blob => ParamKind::Blob,
        ScalarType::Vector(_) => ParamKind::Vector,
    }
}

pub fn param_descriptor(param: &Param) -> ParamDescriptor {
    match PropType::from_param_type_name(&param.type_name, param.nullable) {
        Some(pt) if pt.list => ParamDescriptor {
            name: param.name.clone(),
            kind: ParamKind::List,
            item_kind: Some(scalar_kind(pt.scalar)),
            vector_dim: None,
            nullable: param.nullable,
        },
        Some(pt) => {
            let (kind, vector_dim) = match pt.scalar {
                ScalarType::Vector(dim) => (ParamKind::Vector, Some(dim)),
                other => (scalar_kind(other), None),
            };
            ParamDescriptor {
                name: param.name.clone(),
                kind,
                item_kind: None,
                vector_dim,
                nullable: param.nullable,
            }
        }
        // Unreachable for a parsed query (every declared param type is
        // grammatical); fall back to an opaque string so the field is still
        // usable rather than dropped.
        None => ParamDescriptor {
            name: param.name.clone(),
            kind: ParamKind::String,
            item_kind: None,
            vector_dim: None,
            nullable: param.nullable,
        },
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SchemaApplyOutput {
    pub uri: String,
    pub supported: bool,
    pub applied: bool,
    pub step_count: usize,
    pub graph_manifest_version: u64,
    #[schema(value_type = Vec<Value>)]
    pub steps: Vec<SchemaMigrationStep>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SchemaOutput {
    pub schema_source: String,
    /// The graph's physical system column spellings: `__id`/`__src`/`__dst`
    /// on current-vintage graphs, `id`/`src`/`dst` on legacy ones. This is
    /// storage discovery for loaders, exports and raw readers of mixed
    /// vintages; query results address identity and endpoints through the
    /// meta-fields `@id`, `@src` and `@dst` on every vintage. Optional for
    /// compatibility with servers predating the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_columns: Option<SystemColumnsOutput>,
    /// The engine catalogue's built-in `@` types as `.pg`-style
    /// declarations, listed beside the graph's own schema: read-only rows
    /// the binary derives from its registries, never part of the schema
    /// source above. Optional for compatibility with servers predating it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalogue_source: Option<String>,
}

/// A graph's system column spellings (see `SchemaOutput::system_columns`).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct SystemColumnsOutput {
    pub id: String,
    pub src: String,
    pub dst: String,
}

impl From<omnigraph_compiler::SystemColumns> for SystemColumnsOutput {
    fn from(columns: omnigraph_compiler::SystemColumns) -> Self {
        Self {
            id: columns.id.to_string(),
            src: columns.src.to_string(),
            dst: columns.dst.to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct IngestRequest {
    /// Target branch. Defaults to `main`. Without `from`, the branch must
    /// already exist — a missing branch is a 404, never an implicit fork.
    pub branch: Option<String>,
    /// Parent branch used to create `branch` if it does not exist. Branch
    /// creation is opt-in by presence of this field; omit it to require an
    /// existing branch.
    pub from: Option<String>,
    /// How existing entities are handled. Defaults to `merge`.
    #[schema(value_type = Option<LoadModeSchema>)]
    pub mode: Option<LoadMode>,
    /// NDJSON payload: one record per line, each shaped
    /// `{"type": "<TypeName>", "data": {...}}`.
    #[schema(
        example = "{\"type\": \"Person\", \"data\": {\"name\": \"Alice\", \"age\": 30}}\n{\"type\": \"Person\", \"data\": {\"name\": \"Bob\", \"age\": 25}}"
    )]
    pub data: String,
    /// Run every validation and resolution the load would, write nothing, and
    /// report what it would load (`check: true` in the report, no commit).
    /// Defaults to `false`.
    #[serde(default)]
    pub check: Option<bool>,
}

/// Query parameters for `POST /load/ndjson`.
#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct GraphBatchLoadQuery {
    /// Target branch. Defaults to `main`. Without `from`, it must exist.
    pub branch: Option<String>,
    /// Parent branch used to create a missing target branch.
    pub from: Option<String>,
    /// How existing entities are handled. Defaults to `merge`.
    #[param(value_type = Option<LoadModeSchema>)]
    pub mode: Option<LoadMode>,
    /// Run every validation and resolution the load would, write nothing, and
    /// report what it would load. Defaults to `false`.
    #[serde(default)]
    pub check: Option<bool>,
    /// What a faulty record does: `fail` (the default) refuses the whole load,
    /// `skip` rejects record-level faults (an unparseable line, an unknown
    /// type, a value of the wrong type), loads the rest as one atomic commit,
    /// and lists the rejected records. A fault of the set as a whole (a
    /// duplicate key, an edge with no endpoint) is never skipped. `skip` is
    /// refused with `mode=overwrite`.
    #[serde(default)]
    pub on_error: Option<LoadOnError>,
    /// With `on_error=skip`, the most records a load may reject before it
    /// refuses entirely and loads nothing. Defaults to 100.
    #[serde(default)]
    pub max_rejected: Option<usize>,
}

/// What a faulty record does in a load.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum LoadOnError {
    /// Refuse the whole load (the default).
    Fail,
    /// Reject the record and load the rest, up to `max_rejected`.
    Skip,
}

/// The most records a `skip` load rejects when the request names no bound.
pub const DEFAULT_MAX_REJECTED: usize = 100;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ExportRequest {
    /// Branch to export. Defaults to `main`.
    pub branch: Option<String>,
    /// Restrict the export to these node/edge type names. Empty exports all types.
    #[serde(default)]
    pub type_names: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct SnapshotQuery {
    /// Branch whose snapshot to read. Defaults to `main`.
    pub branch: Option<String>,
}

/// Query parameters for `GET /graphs/{graph_id}/index-status`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(deny_unknown_fields)]
pub struct IndexStatusQuery {
    /// Branch whose indexes to report. Defaults to `main`.
    pub branch: Option<String>,
}

/// Query parameters for `GET /graphs/{graph_id}/access`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(deny_unknown_fields)]
pub struct AccessQuery {
    /// A branch whose actions to report, by name; it need not exist.
    pub branch: Option<String>,
    /// With `branch`, the branch `branch_create` would create and
    /// `branch_merge` would merge into, by name.
    pub target_branch: Option<String>,
}

/// A graph action a policy decides, as the access route reports it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AccessAction {
    Read,
    Export,
    Change,
    SchemaApply,
    BranchCreate,
    BranchDelete,
    BranchMerge,
    CommitPublish,
    CommitDrop,
    InvokeQuery,
    Maintain,
}

impl AccessAction {
    /// Every action the access report names, in report order.
    pub const ALL: [AccessAction; 11] = [
        AccessAction::Read,
        AccessAction::Export,
        AccessAction::Change,
        AccessAction::SchemaApply,
        AccessAction::BranchCreate,
        AccessAction::BranchDelete,
        AccessAction::BranchMerge,
        AccessAction::CommitPublish,
        AccessAction::CommitDrop,
        AccessAction::InvokeQuery,
        AccessAction::Maintain,
    ];

    /// Whether the report decides this action from `branch` into
    /// `target_branch` (`branch_create`, `branch_merge`), rather than on
    /// `branch` alone.
    pub fn is_transition(self) -> bool {
        access_slot(self.into()) == Some(AccessSlot::Transition)
    }
}

/// Where the access report puts a named branch for an action: the slot of
/// the policy request the route that performs it builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AccessSlot {
    /// Decided only graph-wide: the action names no branch.
    GraphWide,
    /// The named branch is the source (`read`, `export`, `change`,
    /// `maintain`).
    Source,
    /// The named branch is the target (`schema_apply`, `branch_delete`,
    /// `commit_publish`, `commit_drop`).
    Target,
    /// From the named branch into `target_branch` (`branch_create`,
    /// `branch_merge`).
    Transition,
}

/// Each policy action's slot in the access report, or `None` for one no
/// graph's report names. The match is exhaustive, so a new policy action is
/// classified here before it compiles, for the route and the CLI at once.
fn access_slot(action: omnigraph_policy::PolicyAction) -> Option<AccessSlot> {
    use omnigraph_policy::PolicyAction as P;
    match action {
        // `maintain` is decided on main, as the served optimize route asks it.
        P::Read | P::Export | P::Change | P::Maintain => Some(AccessSlot::Source),
        P::SchemaApply | P::BranchDelete | P::CommitPublish | P::CommitDrop => {
            Some(AccessSlot::Target)
        }
        P::BranchCreate | P::BranchMerge => Some(AccessSlot::Transition),
        P::InvokeQuery => Some(AccessSlot::GraphWide),
        // Server- or operator-scoped: no graph's access report names them.
        P::Admin | P::GraphList | P::ConfigManage => None,
        // Cleanup runs only through the direct CLI and embedded callers; no
        // served operation performs it, so the report does not name it.
        P::Reclaim => None,
        P::BranchClaim => None,
    }
}

impl From<AccessAction> for omnigraph_policy::PolicyAction {
    fn from(access: AccessAction) -> Self {
        use omnigraph_policy::PolicyAction as P;
        match access {
            AccessAction::Read => P::Read,
            AccessAction::Export => P::Export,
            AccessAction::Change => P::Change,
            AccessAction::SchemaApply => P::SchemaApply,
            AccessAction::BranchCreate => P::BranchCreate,
            AccessAction::BranchDelete => P::BranchDelete,
            AccessAction::BranchMerge => P::BranchMerge,
            AccessAction::CommitPublish => P::CommitPublish,
            AccessAction::CommitDrop => P::CommitDrop,
            AccessAction::InvokeQuery => P::InvokeQuery,
            AccessAction::Maintain => P::Maintain,
        }
    }
}

/// What the caller's own credential may do on one graph, by the graph's
/// installed policy. It names actions, never the rules that allow them, and
/// says nothing about any other actor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AccessOutput {
    /// The actor the credential resolves to. Absent only on a server that runs
    /// without authentication.
    pub actor_id: Option<String>,
    /// The OAuth client the credential was issued to, when it is a verified
    /// OIDC access token. The actor stays the person's principal across
    /// clients. Opaque text the client chose: render it escaped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    pub graph_id: String,
    /// Actions allowed with no branch named: the graph-scoped ones, and the
    /// branch-scoped ones a single rule allows on every branch (a rule with no
    /// branch scope, `branch_scope: any` or `target_branch_scope: any`).
    /// Rules that cover every branch only together, one for protected
    /// branches and one for the rest, allow each named branch but leave the
    /// action out of this list; read `actions` for a branch.
    pub graph_wide: Vec<AccessAction>,
    /// The branch asked about, when one was.
    pub branch: Option<String>,
    /// The target branch asked about, when one was.
    pub target_branch: Option<String>,
    /// With `branch`, the actions allowed on it, including `branch_delete`,
    /// `commit_publish`, `commit_drop` and `schema_apply` with it as their
    /// target. With `target_branch` as well, also `branch_create` and
    /// `branch_merge` from `branch` into it. Empty without `branch`.
    pub actions: Vec<AccessAction>,
}

impl AccessOutput {
    /// Decide every action in the shape a policy decides it: graph-wide; on
    /// `branch` (`read`, `export`, `change` and `maintain` as the request's
    /// branch, the branch-targeted actions as its target); and from `branch` to
    /// `target_branch` for `branch_create` and `branch_merge`. `allowed`
    /// is the decision for one action with its branch and target branch.
    pub fn evaluate<E>(
        actor: Option<String>,
        graph_id: String,
        branch: Option<String>,
        target_branch: Option<String>,
        mut allowed: impl FnMut(AccessAction, Option<&str>, Option<&str>) -> Result<bool, E>,
    ) -> Result<Self, E> {
        let mut graph_wide = Vec::new();
        for access in AccessAction::ALL {
            if allowed(access, None, None)? {
                graph_wide.push(access);
            }
        }
        let mut actions = Vec::new();
        if let Some(branch) = branch.as_deref() {
            for slot in [
                AccessSlot::Source,
                AccessSlot::Target,
                AccessSlot::Transition,
            ] {
                for access in AccessAction::ALL {
                    if access_slot(access.into()) != Some(slot) {
                        continue;
                    }
                    let (source, target) = match slot {
                        AccessSlot::Source => (Some(branch), None),
                        AccessSlot::Target => (None, Some(branch)),
                        AccessSlot::Transition => match target_branch.as_deref() {
                            Some(target) => (Some(branch), Some(target)),
                            None => continue,
                        },
                        AccessSlot::GraphWide => continue,
                    };
                    if allowed(access, source, target)? {
                        actions.push(access);
                    }
                }
            }
        }
        Ok(Self {
            actor_id: actor,
            client_id: None,
            graph_id,
            graph_wide,
            branch,
            target_branch,
            actions,
        })
    }
}

/// Which commit collection to list. Only branch history supports pagination.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum CommitListing {
    #[default]
    History,
    Unpublished,
    Unattached,
}

#[derive(Debug, Clone, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct CommitListQuery {
    /// Branch whose commits to list. Defaults to `main`.
    pub branch: Option<String>,
    /// Collection to list: `history` (default), `unpublished` proposals, or
    /// `unattached` snapshots whose recorded target is `branch`, newest first.
    #[param(default = "history", required = false)]
    pub listing: CommitListing,
    /// Commits per page of the branch's history, 1 to 1000; defaults to 100
    /// when `page_token` is supplied. The page names the head it resolved
    /// and a `next_page_token`. Without `limit` and
    /// `page_token` the whole history is listed. Refused with a `listing` other
    /// than `history`; above 1000 the request fails with 413.
    #[param(minimum = 1, maximum = 1000)]
    pub limit: Option<usize>,
    /// Opaque continuation from the preceding page of this listing, sent with
    /// the same `branch`; 100 commits per page unless `limit` is set. Later
    /// pages answer for the head the first page resolved.
    pub page_token: Option<String>,
}

impl<'de> Deserialize<'de> for CommitListQuery {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // Retired selectors are recognized only to refuse them with their own
        // message. Keeping this helper private excludes them from IntoParams and
        // the public query type. Any other undeclared parameter is refused by
        // the server before this runs.
        #[derive(Deserialize)]
        struct Raw {
            branch: Option<String>,
            #[serde(default)]
            listing: CommitListing,
            limit: Option<usize>,
            page_token: Option<String>,
            #[serde(
                default,
                rename = "unpublished",
                deserialize_with = "retired_commit_listing"
            )]
            _unpublished: (),
            #[serde(
                default,
                rename = "unattached",
                deserialize_with = "retired_commit_listing"
            )]
            _unattached: (),
        }

        let query = Raw::deserialize(deserializer)?;
        Ok(Self {
            branch: query.branch,
            listing: query.listing,
            limit: query.limit,
            page_token: query.page_token,
        })
    }
}

fn retired_commit_listing<'de, D>(_: D) -> Result<(), D::Error>
where
    D: serde::Deserializer<'de>,
{
    Err(serde::de::Error::custom(
        "`unpublished` and `unattached` query parameters were replaced by `listing`; use `listing=unpublished` or `listing=unattached`",
    ))
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct HealthOutput {
    pub status: String,
    pub version: String,
    /// The internal-schema (storage-format) version this binary writes, the
    /// highest it serves. Normal open serves every version from the binary's
    /// lowest supported one up to this one; a graph below that range is
    /// refused until it is upgraded offline or rebuilt, and a graph above it
    /// needs a newer binary.
    pub internal_schema_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_version: Option<String>,
    // The discovery document's fields, spelled out so the schema stays one flat
    // object. [`HealthOutput::new`] fills them from [`compat::Declaration`], the
    // one source. A convenience for interfaces that grey out features; no
    // request depends on having read it.
    /// The envelope versions this build admits.
    pub api: compat::ApiRange,
    /// The GQ language versions this build compiles.
    pub gq: compat::VersionRange,
    /// The storage-format stamps this build writes and serves.
    pub internal_schema: compat::InternalSchemaDeclaration,
    /// Sorted names of the requirements this build understands: what a request
    /// may carry in `Omnigraph-Require`. It describes the build, never its
    /// configuration.
    pub requirements: Vec<String>,
}

impl HealthOutput {
    /// The health body of a build with `declaration`.
    pub fn new(
        version: String,
        source_version: Option<String>,
        declaration: compat::Declaration,
    ) -> Self {
        Self {
            status: "ok".to_string(),
            version,
            internal_schema_version: declaration.internal_schema.writes,
            source_version,
            api: declaration.api,
            gq: declaration.gq,
            internal_schema: declaration.internal_schema,
            requirements: declaration.requirements,
        }
    }

    /// The declaration this body states.
    pub fn declaration(&self) -> compat::Declaration {
        compat::Declaration {
            api: self.api.clone(),
            gq: self.gq,
            internal_schema: self.internal_schema,
            requirements: self.requirements.clone(),
        }
    }
}

/// The process CPU budget a process reports: the `cpu_threads` setting, the
/// CPUs the process may use and who chose them, and the size of every pool
/// derived from the budget. It sizes pools; admission is `compute_inflight_max`. The derivation lives in
/// `crates/omnigraph/src/cpu_budget.rs`; this carries its result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CpuBudgetOutput {
    /// The `cpu_threads` setting; absent when no budget is set, in which case
    /// every pool keeps its own default.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_threads: Option<u64>,
    /// The CPUs this process may use.
    pub allowance: CpuAllowanceOutput,
    pub pools: Vec<CpuPoolOutput>,
}

/// The CPUs a process may use, and who chose that number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CpuAllowanceOutput {
    pub threads: u64,
    /// `configured` (the `cpu_threads` setting), `container` (a CPU quota or
    /// affinity mask leaves fewer CPUs than the host has) or `host`.
    pub source: String,
}

impl CpuBudgetOutput {
    /// The output of an engine budget report, which serializes to this shape
    /// (`omnigraph::cpu_budget::CpuBudget`); `None` if the shapes ever drift,
    /// which the engine's report test pins.
    pub fn from_report(report: &impl Serialize) -> Option<Self> {
        serde_json::from_value(serde_json::to_value(report).ok()?).ok()
    }
}

/// One pool's effective size.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CpuPoolOutput {
    /// `tokio_workers`, `lance_cpu`, `lance_io`, `rayon`, `scan_partitions`,
    /// `maintenance_concurrency` or `load_concurrency`.
    pub pool: String,
    /// Absent when the library chooses the size per use.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub threads: Option<u64>,
    /// `budget`, `environment` or `default`.
    pub source: String,
}

/// The readiness witness of one replica (`GET /readyz`, RFC 0049): whether
/// it is serving or draining, the applied revision it booted from, and how
/// many graphs it does and does not serve. Unauthenticated, so it carries
/// no graph id: those stay behind `GET /graphs`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ReadinessOutput {
    /// False during shutdown or when a nonempty inventory has no ready graph.
    pub ready: bool,
    /// `loading`, `serving`, `degraded`, `blocked` or `draining`.
    pub status: String,
    /// The `config_digest` of the applied revision this process booted from.
    /// Fixed for the life of the process: the server never reloads.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub booted_serving_digest: Option<String>,
    /// The ledger revision the process booted from.
    pub state_revision: u64,
    /// The ledger CAS (`sha256:<hex>`) the process booted from.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state_cas: Option<String>,
    /// Number of registered graphs, including blocked entries.
    pub served_graph_count: usize,
    /// Registered graphs whose startup completed successfully.
    pub ready_graph_count: usize,
    /// Registered graphs waiting for their initial startup admission.
    pub loading_graph_count: usize,
    /// Unavailable graphs outside startup, including closed transitions.
    pub blocked_graph_count: usize,
    /// The bound on graceful shutdown, after which the process exits 2.
    pub shutdown_grace_seconds: u64,
    /// How many declared indexes of the ready graphs' `main` are in each
    /// state (a load builds none, so freshly loaded types count as `missing`):
    /// the figure the last background probe found, at most about a minute old.
    /// Absent until the first probe finishes, and when a graph could not be
    /// probed. Counts only: a load's receipt and `GET .../index-status` name
    /// the indexes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_counts: Option<IndexStateCountsOutput>,
    /// The `compute_inflight_max` setting: how many compute operations (read
    /// queries, mutations, loads, merges) the server runs at once; absent when
    /// unlimited.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compute_inflight_max: Option<u64>,
    /// The most compute weight bulk operations (`optimize`, `export`, a change
    /// baseline) hold at once, from the `bulk_compute_max` setting or its
    /// derived share; absent when unlimited.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bulk_compute_max: Option<u64>,
    /// The compute weight held now, in cores claimed.
    pub compute_held: u64,
    /// The part of `compute_held` held by bulk operations.
    pub bulk_compute_held: u64,
    /// Bulk operations waiting for weight.
    pub bulk_compute_waiting: u64,
    /// The process CPU budget and the pool sizes derived from it. Absent when
    /// the host embedding the server did not install one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_budget: Option<CpuBudgetOutput>,
}

/// Declares [`ErrorCode`] from one list: each code's wire name, the HTTP
/// status a server sends it under, and its documentation. The published
/// description and every server's status come from this list, so a code
/// cannot be sent under a status its documentation does not name.
macro_rules! error_codes {
    ($( $(#[doc = $doc:literal])+ $code:ident = $name:literal, [$($status:literal),*]; )+) => {
        /// The registry of error codes. A server sends each code under the
        /// HTTP statuses the list names; a code with none never appears in an
        /// HTTP response.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub enum ErrorCode {
            $( $(#[doc = $doc])+ #[serde(rename = $name)] $code, )+
        }

        impl ErrorCode {
            /// Every code, in registry order.
            pub const ALL: &'static [ErrorCode] = &[$(ErrorCode::$code),+];

            /// The code's wire spelling.
            pub const fn as_str(self) -> &'static str {
                match self { $(ErrorCode::$code => $name,)+ }
            }

            /// The HTTP statuses a server answers this code with, the usual
            /// one first; empty for a code no HTTP response carries. See
            /// [`ErrorOutput::http_status`] for a response body's status.
            pub const fn http_statuses(self) -> &'static [u16] {
                match self { $(ErrorCode::$code => &[$($status),*],)+ }
            }

            /// What the code means, as its registry entry documents it.
            pub fn description(self) -> String {
                let doc: &'static [&'static str] = match self { $(ErrorCode::$code => &[$($doc),+],)+ };
                doc.iter().map(|line| line.trim()).collect::<Vec<_>>().join(" ")
            }
        }
    };
}

error_codes! {
    /// The request carries no credential the server accepts: a bearer token
    /// is missing, unknown or expired. Supply one the server is configured
    /// to verify.
    Unauthorized = "unauthorized", [401];
    /// The credential's actor may not do this: policy denies the action, or
    /// the action needs a policy permit the server has not been given.
    Forbidden = "forbidden", [403];
    /// The OIDC access token is valid, but the server admits no principal for
    /// its subject. Signing in again issues a token for the same subject and
    /// cannot help; the server's operator must admit the identity.
    NotAdmitted = "not_admitted", [403];
    /// The request is malformed or invalid: a body, query string, path
    /// parameter or header that does not decode, a query the compiler
    /// refuses (see `diagnostic`), or a value refused before any effect.
    BadRequest = "bad_request", [400];
    /// The request lacks exactly one `Omnigraph-Api` header naming the
    /// contract this server speaks. Authentication and this check precede
    /// graph access and effects.
    ApiContractMismatch = "api_contract_mismatch", [400];
    /// The request's `Omnigraph-If-Actor` header names another actor
    /// than its credential resolves to. Nothing ran.
    ActorMismatch = "actor_mismatch", [412];
    /// A write whose completion the server could not settle: it may or may
    /// not have published. Read the target before writing again; never
    /// replay the write blindly. An MCP write call that was cancelled or
    /// passed its deadline answers it too.
    OutcomeUnknown = "outcome_unknown", [500];
    /// A request precondition no longer holds: the branch head moved past
    /// `Omnigraph-If-Graph-Commit` (see `precondition_failure`), or a Blob's
    /// `If-Match` names a value the cell no longer holds (a write's
    /// `blob_precondition_failure` names the current one). Nothing was
    /// written.
    PreconditionFailed = "precondition_failed", [412];
    /// An overlapping durable recovery intent must be resolved first; see
    /// `recovery_required`.
    RecoveryRequired = "recovery_required", [503];
    /// An admitted external Blob source could not be probed or read; see
    /// `external_blob_source`.
    ExternalBlobSource = "external_blob_source", [424];
    /// Retained history can no longer reconstruct a change continuation; see
    /// `change_feed_gap`. Resume from a new baseline.
    ChangeFeedGap = "change_feed_gap", [410];
    /// A completed cleanup release excludes the requested graph snapshot.
    /// Select a retained commit or branch head.
    SnapshotReleased = "snapshot_released", [410];
    /// The graph, branch, commit, query, entity or route the request names
    /// does not exist, or the caller may not learn that it does.
    NotFound = "not_found", [404];
    /// The request path is served, but not with the request's method.
    MethodNotAllowed = "method_not_allowed", [405];
    /// The request body did not arrive before its deadline; nothing was
    /// admitted.
    RequestTimeout = "request_timeout", [408];
    /// The request conflicts with the graph's current state: a concurrent
    /// change, an existing id, a merge conflict, an index that must be built
    /// first, or a commit that cannot be diffed. The details say which.
    Conflict = "conflict", [409];
    /// `branch create` could not start the branch at the commit
    /// `from_commit` named, and nothing was created; see
    /// `branch_start_refusal` for the reason.
    BranchStartRefusal = "branch_start_refusal", [409];
    /// The commit is an unattached snapshot, a kind that never publishes.
    /// Distinct from `conflict`, the authority-moved refusal of a publishable
    /// proposal.
    UnattachedCannotPublish = "unattached_cannot_publish", [409];
    /// The branch's writer epoch refused the write: another process claimed
    /// the branch, or the serving process holds no claim on it; see
    /// `writer_fenced`. Nothing was written.
    WriterFenced = "writer_fenced", [409];
    /// A staged file the write added was collected, or is old enough that a
    /// `cleanup` may collect it, before the write could publish; see
    /// `cleanup`'s seven-day rule. The write was refused and nothing was
    /// published, so sending it again stages fresh files and can succeed.
    StagedObjectExpired = "staged_object_expired", [409];
    /// `branch create` names a branch that exists: a live branch has the
    /// name, or one above or below it in the `/` hierarchy. Nothing was
    /// created.
    BranchExists = "branch_exists", [409];
    /// The branch was deleted: a read or write of a branch whose delete has
    /// begun, or a `branch create` whose source was deleted under it. Nothing
    /// was written.
    BranchDeleted = "branch_deleted", [409];
    /// The branch is not ready: its create wrote the branch and no tree, so
    /// reads and writes refuse until `branch delete` removes it and a new
    /// `branch create` starts it again. Nothing was written.
    BranchNotReady = "branch_not_ready", [409];
    /// The request body, or the work it asks for, exceeds a bounded limit;
    /// `resource_limit` names the limit when it is the operation's. Split or
    /// reduce the request.
    PayloadTooLarge = "payload_too_large", [413];
    /// The request body's content type is not one the route accepts.
    UnsupportedMediaType = "unsupported_media_type", [415];
    /// The requested Blob byte range lies outside the value; see
    /// `blob_range`.
    RangeNotSatisfiable = "range_not_satisfiable", [416];
    /// Admission capacity is exhausted: an actor's, the server's, or the MCP
    /// endpoint's concurrent tool calls. Nothing started; retry after
    /// `Retry-After`.
    TooManyRequests = "too_many_requests", [429];
    /// Operation admission is closed, or a deployment observation raced an
    /// owner change. Nothing started; retry after `Retry-After`, reconciling
    /// any earlier write first.
    ServiceUnavailable = "service_unavailable", [503];
    /// A known graph is not being served. The request did not start, so it
    /// may be retried once the graph is served again.
    GraphUnavailable = "graph_unavailable", [503];
    /// The server failed. An error before any write took no effect; see the
    /// server log.
    Internal = "internal", [500];
    /// MCP only: the client cancelled a read tool call. A cancelled write
    /// answers `outcome_unknown`.
    Cancelled = "cancelled", [];
    /// MCP only: a read tool call passed its deadline. A write that does
    /// answers `outcome_unknown`.
    DeadlineExceeded = "deadline_exceeded", [];
    /// MCP only: a tool result exceeds the result limit. Narrow the read.
    ResultTooLarge = "result_too_large", [];
}

impl utoipa::PartialSchema for ErrorCode {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        let mut description = String::from(
            "The registry of error codes. A server sends each code under the HTTP statuses \
             named with it; a code without one never appears in an HTTP response.\n",
        );
        for code in Self::ALL {
            let status = statuses_label(code.http_statuses());
            description.push_str(&format!(
                "\n- `{}` ({status}): {}",
                code.as_str(),
                code.description()
            ));
        }
        ObjectBuilder::new()
            .schema_type(Type::String)
            .description(Some(description))
            .enum_values(Some(Self::ALL.iter().map(|code| code.as_str())))
            .into()
    }
}

impl ToSchema for ErrorCode {}

/// The statuses a code is sent under, as the published registry lists them.
fn statuses_label(statuses: &[u16]) -> String {
    if statuses.is_empty() {
        return "no HTTP status".to_string();
    }
    statuses
        .iter()
        .map(u16::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

impl ErrorCode {
    /// What a refusal with this code asks of its caller. A server's
    /// disposition takes it unless the error names something to recover, or
    /// the request's effects are unknown and must be reconciled first.
    pub const fn action(self) -> DispositionAction {
        match self {
            Self::TooManyRequests
            | Self::ServiceUnavailable
            | Self::GraphUnavailable
            | Self::StagedObjectExpired => DispositionAction::Retry,
            Self::RecoveryRequired => DispositionAction::Recover,
            Self::OutcomeUnknown => DispositionAction::Reconcile,
            Self::RequestTimeout | Self::Cancelled | Self::DeadlineExceeded => {
                DispositionAction::Retry
            }
            // The request itself is wrong; no state it could read changes that.
            Self::Unauthorized
            | Self::NotAdmitted
            | Self::BadRequest
            | Self::ApiContractMismatch
            | Self::ActorMismatch
            | Self::NotFound
            | Self::MethodNotAllowed
            | Self::UnattachedCannotPublish
            | Self::BranchStartRefusal
            | Self::SnapshotReleased
            | Self::PayloadTooLarge
            | Self::UnsupportedMediaType
            | Self::RangeNotSatisfiable
            | Self::ResultTooLarge => DispositionAction::Fix,
            // The state the request met refused it, or the server failed.
            Self::Forbidden
            | Self::PreconditionFailed
            | Self::Conflict
            | Self::WriterFenced
            | Self::BranchExists
            | Self::BranchDeleted
            | Self::BranchNotReady
            | Self::ExternalBlobSource
            | Self::ChangeFeedGap
            | Self::Internal => DispositionAction::Refresh,
        }
    }
}

/// Structured details for a publisher-level OCC failure. Surfaces alongside
/// HTTP 409 when a write was rejected because the caller's pre-write view of
/// one backing dataset's published version was stale relative to the current
/// head. The expected/actual fields tell the client which dataset to refresh.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PublishedDatasetVersionConflictOutput {
    pub entity_kind: EntityKind,
    pub type_name: String,
    pub expected_published_dataset_version: u64,
    pub actual_published_dataset_version: u64,
}

/// Structured authority mismatch for a prepared write. Values are
/// strings because members include optional graph commit ids and future
/// authority tokens, not only numeric published dataset versions.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ReadSetConflictOutput {
    pub member: String,
    pub expected: Option<String>,
    pub actual: Option<String>,
}

/// The writer epochs of a publish or claim a claimed branch refused. `held`
/// is the serving process's epoch, absent when it holds none; `read` is the
/// epoch a refused claim read; `current` is the branch's epoch.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct WriterFencedOutput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read: Option<u64>,
    pub current: u64,
    /// The refused handle's cluster admission, if it had one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub admission: Option<u64>,
    /// The newer cluster admission proven by the branch's durable claim.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_admission: Option<u64>,
}

/// A strict insert rejected because `entity_id` already names an entity in the
/// selected node or edge type. The refused write changed nothing; an earlier
/// step of the same request, such as the branch a load forks, may already have
/// published, which the error's `disposition` states. Partial or ambiguous
/// attempts surface `recovery_required` instead.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct KeyConflictOutput {
    pub entity_kind: EntityKind,
    pub type_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entity_id: Option<String>,
}

/// A write rejected before durable recovery ownership because its bounded
/// physical plan exceeded an explicit entity, byte, or transaction-chain ceiling.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ResourceLimitOutput {
    pub resource: String,
    pub limit: u64,
    pub actual: u64,
}

/// Which class of compute work a refusal is about: *serving* work (a read
/// query, a mutation, a load, a merge) or *bulk* work (`optimize`, `export`,
/// `changes baseline`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ComputeClass {
    Serving,
    Bulk,
}

/// A request refused with HTTP 429 because the compute weight in flight is at
/// its limit. The operation did not start. A serving refusal is immediate and
/// worth retrying soon; a bulk refusal came after `waited_ms` in the bulk
/// queue. `retry_after_ms` is an estimate from how long operations of that
/// class recently held their weight, and `Retry-After` carries it in seconds.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ComputeRefusalOutput {
    pub class: ComputeClass,
    /// The class capacity in cores claimed; `0` is a class that admits nothing
    /// until `bulk_compute_max` is set.
    pub cap: u64,
    pub waited_ms: u64,
    /// When to come back. Absent when no retry can succeed until the operator
    /// changes the configuration (`class: bulk` with `cap: 0`); the response
    /// then has no `Retry-After` either.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
}

/// Normalized half-open range details for an unsatisfiable managed Blob read.
///
/// HTTP also returns `Content-Range: bytes */N`; these fields let SDKs inspect
/// the failure without parsing either that header or the human-readable text.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BlobRangeOutput {
    pub start: u64,
    pub end: u64,
    pub length: u64,
}

/// Structured details for an allowed external Blob source that could not be
/// probed or read, sent with [`ErrorCode::ExternalBlobSource`].
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ExternalBlobSourceOutput {
    /// Normalized, credential-free URI spelling (or a redacted placeholder).
    pub uri: String,
    /// Source-side failure diagnosis. Clients should branch on the presence of
    /// `external_blob_source`, not parse this human-readable text.
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct RecoveryRequiredOutput {
    pub operation_id: String,
}

/// A Blob write's `If-Match` did not hold for the cell (HTTP 412). The write
/// had no effect. `current_etag` is the cell's validator when it holds a
/// managed value; it is absent for a null or external value, which no tag
/// matches. Distinct from [`PreconditionFailureOutput`], the graph-commit
/// precondition.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BlobPreconditionFailureOutput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_etag: Option<String>,
}

/// Structured details for a caller write-precondition failure: HTTP 412, a
/// mutation carried `Omnigraph-If-Graph-Commit: <commit_id>`, and the branch
/// head no longer matches that id. The write had no effect; the caller re-reads
/// the branch and decides again. `actual` is `None` on a branch with no commits.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct PreconditionFailureOutput {
    pub expected: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub actual: Option<String>,
}

/// A change continuation can no longer be reconstructed from retained history
/// (HTTP 410), sent with [`ErrorCode::ChangeFeedGap`]. Recovery is the
/// baseline handshake; retrying the same cursor cannot succeed.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ChangeFeedGapOutput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    pub first_unreadable_commit_id: String,
}

/// Why a well-formed entity-diff request was refused (HTTP 409).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChangeDiffRefusalReason {
    /// The commit has no first parent; bootstrap from a baseline instead.
    ParentlessCommit,
    /// The parent/child pair crosses an unprovable schema boundary.
    SchemaBoundary,
    /// A reason added by a newer server; treat like a schema boundary.
    #[serde(other)]
    Unknown,
}

/// A well-formed entity-diff request this commit cannot satisfy (HTTP 409).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ChangeDiffRefusalOutput {
    pub reason: ChangeDiffRefusalReason,
    pub graph_commit_id: String,
    /// The graph type at the schema boundary, when the reason names one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub type_name: Option<String>,
}

/// Why a branch could not start at the graph commit `from_commit` named.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BranchStartRefusalReason {
    /// HTTP 409: the commit was written under an earlier schema.
    SchemaChanged,
    /// HTTP 409: the commit was written before the storage upgrade.
    EarlierStorageFormat,
    /// HTTP 409: the branch that wrote the commit was deleted, and may have
    /// been created again under the same name since.
    BranchDeleted,
    /// HTTP 409: the commit is unpublished; publish it first.
    UnpublishedCommit,
    /// HTTP 409: the commit is an unattached snapshot, never branch history.
    UnattachedSnapshot,
    /// A reason added by a newer server; the branch was not created.
    #[serde(other)]
    Unknown,
}

/// A branch create refused at the graph commit `from_commit` named; nothing
/// was created.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BranchStartRefusalOutput {
    pub reason: BranchStartRefusalReason,
    pub graph_commit_id: String,
    /// For `branch_deleted`, the branch that wrote the commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

/// A selected full-text index cannot safely serve the current analyzer (HTTP 409).
/// This is not a retryable write conflict: an operator must rebuild the live
/// branch's indexes. Historical snapshots stay unchanged; branch old content
/// and rebuild that branch to search it.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct FullTextIndexRebuildRequiredOutput {
    pub index: String,
    /// Human-readable diagnosis; branch on the enclosing detail's presence,
    /// not this text, to distinguish the operator-action-required condition.
    pub reason: String,
}

/// A full-text call read a declared full-text index that has no segment at
/// the query's snapshot (HTTP 409), so no segment carries its analyzer. This
/// is not a retryable conflict: an operator builds the branch's index
/// (`omnigraph index build --branch <branch>`). Historical snapshots stay
/// unchanged.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct FullTextIndexRequiredOutput {
    /// The index's property as `Type.property`.
    pub index: String,
}

/// A source position: 1-based line and column (in characters) and the byte
/// offset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PositionOutput {
    pub line: u32,
    pub column: u32,
    pub byte: u32,
}

/// Whether a suggested source edit can be applied mechanically.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Applicability {
    MachineApplicable,
    NeedsReview,
}

/// A UTF-8 byte range in the original source, with an exclusive end.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TextEditOutput {
    pub start: usize,
    pub end: usize,
    pub replacement: String,
}

/// Non-overlapping edits against the original request source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SuggestionOutput {
    pub applicability: Applicability,
    pub edits: Vec<TextEditOutput>,
}

/// The diagnostics contract for a refused query (RFC 0047): a stable code
/// (`Q…` parse, `T…` typecheck); where the failure is, as a source position
/// or as the stage and expression when it is post-parse; what was expected or
/// violated; and one concrete fix, absent when `expected` names the decision.
/// Rides `ErrorOutput.diagnostic` as an additive detail because
/// [`ErrorCode`] is a closed compatibility contract.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DiagnosticOutput {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<PositionOutput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expression: Option<String>,
    pub expected: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fix: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggestion: Option<SuggestionOutput>,
}

impl From<&omnigraph_compiler::QueryDiagnostic> for DiagnosticOutput {
    fn from(diagnostic: &omnigraph_compiler::QueryDiagnostic) -> Self {
        Self {
            code: diagnostic.code.as_str().to_string(),
            position: diagnostic.position.map(|at| PositionOutput {
                line: at.line,
                column: at.column,
                byte: at.byte,
            }),
            stage: diagnostic
                .stage
                .as_ref()
                .map(|stage| stage.name.to_string()),
            expression: diagnostic
                .stage
                .as_ref()
                .and_then(|stage| stage.expression.clone()),
            expected: diagnostic.message.clone(),
            fix: diagnostic.fix.clone(),
            suggestion: diagnostic
                .suggestion
                .as_ref()
                .map(|suggestion| SuggestionOutput {
                    applicability: match suggestion.applicability {
                        omnigraph_compiler::Applicability::MachineApplicable => {
                            Applicability::MachineApplicable
                        }
                        omnigraph_compiler::Applicability::NeedsReview => {
                            Applicability::NeedsReview
                        }
                    },
                    edits: suggestion
                        .edits
                        .iter()
                        .map(|edit| TextEditOutput {
                            start: edit.start,
                            end: edit.end,
                            replacement: edit.replacement.clone(),
                        })
                        .collect(),
                }),
        }
    }
}

/// What a refused or failed request did and what its caller should do next.
/// A server states it on every error response, computed where that knowledge
/// is; a client that lost the response knows less, and says so.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DispositionOutput {
    pub effects: DispositionEffects,
    pub action: DispositionAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum DispositionEffects {
    /// The operation took no effect: it was refused, or lost to another before
    /// anything it staged became reachable.
    None,
    /// An earlier step of the same operation published, as the branch a load
    /// forks before its data does, and the failing step was refused before it
    /// wrote anything. Read the target to see what the earlier step left.
    Partial,
    /// The operation may have taken effect; the server cannot say.
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum DispositionAction {
    /// Correct the request first: its credential, input, path or client.
    /// Sent again unchanged, it fails the same way.
    Fix,
    /// Read the current state, then decide whether and how to send the
    /// request again; the state it met refused it.
    Refresh,
    /// Repeat the same request later, honoring `Retry-After` when present.
    Retry,
    /// Resolve what the error names first: a durable recovery intent, or a
    /// full-text index to build.
    Recover,
    /// Find out whether the operation took effect before writing again.
    Reconcile,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ErrorOutput {
    pub error: String,
    /// The failure's registry code. Servers set it on every error response; it
    /// is absent only from a body built outside a server.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = ErrorCode, required = true)]
    pub code: Option<ErrorCode>,
    /// What the request did and what to do next. Servers set it on every error
    /// response; it is absent only from a body built outside a server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = DispositionOutput, required = true)]
    pub disposition: Option<DispositionOutput>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub merge_conflicts: Vec<MergeConflictOutput>,
    /// Set when the conflict is a publisher CAS rejection. The caller's
    /// pre-write view named the expected published dataset version, but the
    /// graph manifest now publishes the actual version. Refresh and retry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_dataset_version_conflict: Option<PublishedDatasetVersionConflictOutput>,
    /// Set when a prepared write's logical authority changed before effects.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_set_conflict: Option<ReadSetConflictOutput>,
    /// Set with HTTP 409 and `writer_fenced` when the branch's writer epoch
    /// refused a publish or a claim. Nothing was written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_fenced: Option<WriterFencedOutput>,
    /// Set when a strict keyed insert found an existing or concurrently
    /// inserted logical id.  The caller may choose a different id; replaying
    /// the same strict operation will not convert it into an upsert.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_conflict: Option<KeyConflictOutput>,
    /// Set when the request must be split into smaller graph commits. The
    /// rejected attempt has no durable effect.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resource_limit: Option<ResourceLimitOutput>,
    /// Set with HTTP 400 and `api_contract_mismatch`: the envelope versions
    /// this server admits, so a refused client can name both sides. It never
    /// echoes the received header value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_contract: Option<compat::ApiRange>,
    /// Set with `api_contract_mismatch` when `Omnigraph-Require` named
    /// something this server does not understand: the names, so a client can
    /// say which behaviour it asked for. Nothing ran.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unknown_requirements: Vec<String>,
    /// Set with HTTP 429 when the compute weight in flight is at its limit:
    /// which class refused, its capacity, the wait, and when to come back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute_refusal: Option<ComputeRefusalOutput>,
    /// Set with HTTP 416 for a valid but unsatisfiable managed Blob byte range.
    /// `start..end` is half-open and `length` is the selected Blob length.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blob_range: Option<BlobRangeOutput>,
    /// Set with HTTP 424 and `external_blob_source` when an external Blob URI
    /// passed admission policy but its source could not be probed or read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_blob_source: Option<ExternalBlobSourceOutput>,
    /// Set when an overlapping durable recovery intent must be resolved before
    /// retry. Its dataset effects may or may not have started.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recovery_required: Option<RecoveryRequiredOutput>,
    /// Set with HTTP 412 and `precondition_failed` when a mutation's
    /// graph-commit precondition failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub precondition_failure: Option<PreconditionFailureOutput>,
    /// Set with HTTP 412 when a Blob write's `If-Match` did not hold for the
    /// cell. The `ETag` response header repeats `current_etag` when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blob_precondition_failure: Option<BlobPreconditionFailureOutput>,
    /// Set with HTTP 410 when retained history can no longer reconstruct a
    /// change continuation. Recover via the baseline handshake.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_feed_gap: Option<ChangeFeedGapOutput>,
    /// Set with HTTP 409 when a commit entity diff is refused (parentless
    /// commit or an unprovable schema boundary).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change_diff_refusal: Option<ChangeDiffRefusalOutput>,
    /// Set with HTTP 409 when `branch create`
    /// cannot start a branch at the commit `from_commit` named.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_start_refusal: Option<BranchStartRefusalOutput>,
    /// Set with HTTP 409 when a selected full-text index requires an explicit
    /// rebuild before search can succeed. Unlike a write-authority conflict,
    /// this condition is not cleared by retrying. This additive discriminator
    /// preserves the closed [`ErrorCode`] contract.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_text_index_rebuild_required: Option<FullTextIndexRebuildRequiredOutput>,
    /// Set with HTTP 409 when a full-text call reads a declared index that
    /// has no segment at the query's snapshot. Building the index clears it;
    /// retrying does not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_text_index_required: Option<FullTextIndexRequiredOutput>,
    /// Set for a refused query: the diagnostics contract's code, position or
    /// stage, expectation and fix. `error` keeps the one-line rendering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostic: Option<DiagnosticOutput>,
}

impl ErrorOutput {
    /// The HTTP status of this body's error code. `None`
    /// for a body without a code, or one whose code no HTTP response carries.
    pub fn http_status(&self) -> Option<u16> {
        self.code?.http_statuses().first().copied()
    }

    /// An error body carrying `error` and nothing else; every typed detail is
    /// absent.
    pub fn message(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            code: None,
            disposition: None,
            merge_conflicts: Vec::new(),
            published_dataset_version_conflict: None,
            read_set_conflict: None,
            writer_fenced: None,
            key_conflict: None,
            resource_limit: None,
            api_contract: None,
            unknown_requirements: Vec::new(),
            compute_refusal: None,
            blob_range: None,
            external_blob_source: None,
            recovery_required: None,
            precondition_failure: None,
            blob_precondition_failure: None,
            change_feed_gap: None,
            change_diff_refusal: None,
            branch_start_refusal: None,
            full_text_index_rebuild_required: None,
            full_text_index_required: None,
            diagnostic: None,
        }
    }
}

pub fn snapshot_payload(
    branch: &str,
    snapshot: &Snapshot,
    internal_schema_version: u32,
) -> Result<SnapshotOutput, EntityTypeMappingError> {
    let mut entries: Vec<_> = snapshot.datasets().cloned().collect();
    entries.sort_by(|a, b| a.type_key.cmp(&b.type_key));
    let datasets = entries
        .iter()
        .map(|entry| {
            let (entity_kind, type_name) = entity_type_parts(&entry.type_key)?;
            Ok(SnapshotDatasetOutput {
                entity_kind,
                type_name: type_name.to_string(),
                dataset_path: entry.dataset_path.clone(),
                published_dataset_version: entry.published_dataset_version,
                native_dataset_branch: entry.native_dataset_branch.clone(),
                entity_count: entry.entity_count,
            })
        })
        .collect::<Result<Vec<_>, EntityTypeMappingError>>()?;
    Ok(SnapshotOutput {
        graph_branch: branch.to_string(),
        graph_manifest_version: snapshot.graph_manifest_version(),
        internal_schema_version,
        datasets,
    })
}

pub fn schema_apply_output(uri: &str, result: SchemaApplyResult) -> SchemaApplyOutput {
    SchemaApplyOutput {
        uri: uri.to_string(),
        supported: result.supported,
        applied: result.applied,
        step_count: result.steps.len(),
        graph_manifest_version: result.graph_manifest_version,
        steps: result.steps,
    }
}

pub fn commit_output(commit: &GraphCommit) -> CommitOutput {
    CommitOutput {
        graph_commit_id: commit.graph_commit_id.clone(),
        graph_branch: commit.graph_branch.clone(),
        graph_manifest_version: commit.graph_manifest_version,
        parent_commit_id: commit.parent_commit_id.clone(),
        merged_parent_commit_id: commit.merged_parent_commit_id.clone(),
        actor_id: commit.actor_id.clone(),
        created_at: commit.created_at,
        published: commit.published,
        kind: commit.kind.into(),
        root_commit_id: commit.root_commit_id.clone(),
    }
}

/// The receipt's measurement on the wire, for a load whose plan ran.
pub fn load_executed_output(executed: &LoadExecuted) -> LoadExecutedOutput {
    LoadExecutedOutput {
        partitions: executed.partitions,
        rows: executed.rows,
        source_bytes: executed.source_bytes,
        operators: executed
            .operators
            .iter()
            .map(
                |operator: &LoadOperatorExecuted| LoadOperatorExecutedOutput {
                    id: operator.id,
                    node: operator.node.clone(),
                    operator: operator.operator.clone(),
                    rows: operator.rows,
                    elapsed_compute_ns: operator.elapsed_compute_ns,
                    wall_ns: operator.wall_ns,
                    partitions: operator.partitions,
                    slices: operator
                        .slices
                        .iter()
                        .map(|slice| LoadSliceExecutedOutput {
                            slice: slice.slice,
                            partition: slice.partition,
                            rows: slice.rows,
                            elapsed_compute_ns: slice.elapsed_compute_ns,
                            read_ns: slice.read_ns,
                            start_ns: slice.start_ns,
                            end_ns: slice.end_ns,
                        })
                        .collect(),
                },
            )
            .collect(),
    }
}

impl From<omnigraph::changes::ChangeEntityKind> for EntityKind {
    fn from(kind: omnigraph::changes::ChangeEntityKind) -> Self {
        match kind {
            omnigraph::changes::ChangeEntityKind::Node => Self::Node,
            omnigraph::changes::ChangeEntityKind::Edge => Self::Edge,
        }
    }
}

impl From<EntityKind> for omnigraph::changes::ChangeEntityKind {
    fn from(kind: EntityKind) -> Self {
        match kind {
            EntityKind::Node => Self::Node,
            EntityKind::Edge => Self::Edge,
        }
    }
}

impl From<omnigraph::changes::ChangeOpKind> for ChangeOp {
    fn from(op: omnigraph::changes::ChangeOpKind) -> Self {
        match op {
            omnigraph::changes::ChangeOpKind::Insert => Self::Insert,
            omnigraph::changes::ChangeOpKind::Update => Self::Update,
            omnigraph::changes::ChangeOpKind::Delete => Self::Delete,
        }
    }
}

impl From<ChangeOp> for omnigraph::changes::ChangeOpKind {
    fn from(op: ChangeOp) -> Self {
        match op {
            ChangeOp::Insert => Self::Insert,
            ChangeOp::Update => Self::Update,
            ChangeOp::Delete => Self::Delete,
        }
    }
}

/// Wire filter vocabulary → the engine's feed scope. Shared by the server
/// handlers and the CLI's embedded arm so both translate identically.
pub fn change_scope(
    kinds: &[EntityKind],
    type_names: &[String],
    ops: &[ChangeOp],
) -> omnigraph::changes::ChangeFeedScope {
    omnigraph::changes::ChangeFeedScope {
        kinds: (!kinds.is_empty()).then(|| kinds.iter().map(|kind| (*kind).into()).collect()),
        type_names: (!type_names.is_empty()).then(|| type_names.to_vec()),
        ops: (!ops.is_empty()).then(|| ops.iter().map(|op| (*op).into()).collect()),
    }
}

pub fn change_cause_output(cause: &omnigraph::changes::ChangeCause) -> ChangeCauseOutput {
    ChangeCauseOutput {
        graph_commit_id: cause.graph_commit_id.clone(),
        parent_commit_id: cause.parent_commit_id.clone(),
        merged_parent_commit_id: cause.merged_parent_commit_id.clone(),
        authored_branch: cause
            .authored_branch
            .clone()
            .unwrap_or_else(|| "main".to_string()),
        actor_id: cause.actor_id.clone(),
        authored_at: cause.authored_at,
    }
}

fn change_image_output(image: &omnigraph::changes::EntityImage) -> ChangeImageOutput {
    ChangeImageOutput {
        properties: Value::Object(image.properties.clone()),
        endpoints: image
            .endpoints
            .as_ref()
            .map(|endpoints| ChangeEndpointsOutput {
                from: endpoints.from.clone(),
                to: endpoints.to.clone(),
            }),
    }
}

pub fn entity_change_output(change: &omnigraph::changes::GraphEntityChange) -> EntityChangeOutput {
    EntityChangeOutput {
        kind: change.kind.into(),
        r#type: ChangeTypeOutput {
            id: change.entity_type.id.clone(),
            name: change.entity_type.name.clone(),
        },
        id: change.id.clone(),
        op: change.op.into(),
        before: change.before.as_ref().map(change_image_output),
        after: change.after.as_ref().map(change_image_output),
    }
}

pub fn change_block_output(block: &omnigraph::changes::GraphChangeBlock) -> ChangeBlockOutput {
    ChangeBlockOutput {
        cause: change_cause_output(&block.cause),
        changes: block.changes.iter().map(entity_change_output).collect(),
    }
}

pub fn commit_changes_output(page: &omnigraph::changes::CommitChangesPage) -> CommitChangesOutput {
    CommitChangesOutput {
        cause: change_cause_output(&page.block.cause),
        changes: page
            .block
            .changes
            .iter()
            .map(entity_change_output)
            .collect(),
        next_page_token: page.next_page_token.clone(),
    }
}

pub fn diff_output(page: &omnigraph::changes::GraphDiffPage) -> DiffOutput {
    DiffOutput {
        from_commit_id: page.from_commit_id.clone(),
        to_commit_id: page.to_commit_id.clone(),
        base_commit_id: page.base_commit_id.clone(),
        changes: page.changes.iter().map(entity_change_output).collect(),
        next_page_token: page.next_page_token.clone(),
    }
}

/// A detailed branch listing (`detailed=true`): names and details, each in
/// byte order.
pub fn branch_list_output(listing: &omnigraph::db::BranchListing) -> BranchListOutput {
    let mut branches = listing.branches.clone();
    branches.sort();
    let mut details: Vec<_> = listing.details.iter().map(branch_detail_output).collect();
    details.sort_by(|left, right| left.name.cmp(&right.name));
    BranchListOutput {
        branches,
        details: Some(details),
    }
}

pub fn branch_detail_output(detail: &omnigraph::db::BranchDetail) -> BranchDetailOutput {
    BranchDetailOutput {
        name: detail.name.clone(),
        writer_epoch: detail.writer_epoch,
        held: detail.held,
        head: detail.head.as_ref().map(commit_output),
        from: detail.from.clone(),
        from_commit_id: detail.from_commit_id.clone(),
        created_at: detail.created_at,
        updated_at: detail.updated_at,
        retirement_pending: detail.retirement_pending,
    }
}

pub fn merge_base_output(
    source: &str,
    target: &str,
    base: &omnigraph::changes::MergeBase,
) -> MergeBaseOutput {
    MergeBaseOutput {
        source: source.to_string(),
        target: target.to_string(),
        source_commit_id: base.source_commit_id.clone(),
        target_commit_id: base.target_commit_id.clone(),
        merge_base: commit_output(&base.merge_base),
    }
}

pub fn change_feed_output(page: &omnigraph::changes::ChangeFeedPage) -> ChangeFeedOutput {
    let (next_page_token, cursor, caught_up) = match &page.continuation {
        omnigraph::changes::ChangeFeedContinuation::MidBlock { page_token } => {
            (Some(page_token.clone()), None, None)
        }
        omnigraph::changes::ChangeFeedContinuation::AtBlockBoundary { cursor, caught_up } => {
            (None, Some(cursor.clone()), Some(*caught_up))
        }
    };
    ChangeFeedOutput {
        blocks: page.blocks.iter().map(change_block_output).collect(),
        next_page_token,
        cursor,
        caught_up,
    }
}

pub fn change_baseline_output(
    baseline: &omnigraph::changes::ChangeBaseline,
) -> ChangeBaselineOutput {
    ChangeBaselineOutput {
        snapshot_commit_id: baseline.snapshot_commit_id.clone(),
        resume_cursor: baseline.resume_cursor.clone(),
    }
}

pub fn read_output(
    query_name: String,
    target: &ReadTarget,
    result: QueryResult,
    graph_commit_id: Option<String>,
) -> Result<ReadOutput, CompilerError> {
    let columns = result
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let rows = String::from_utf8(result.to_json_bytes()?).map_err(|err| {
        CompilerError::Execution(format!("query result rendered invalid UTF-8: {err}"))
    })?;
    let rows = RawValue::from_string(rows).map_err(|err| {
        CompilerError::Execution(format!("query result rendered invalid JSON: {err}"))
    })?;
    let ranking = result.ranking().map(ranking_output);
    Ok(ReadOutput {
        query_name,
        target: read_target_output(target),
        row_count: result.num_rows(),
        columns,
        rows,
        graph_commit_id,
        page: None,
        ranking,
    })
}

fn ranking_output(ranking: &Ranking) -> RankingOutput {
    RankingOutput {
        by: match ranking.by {
            ResultSearchFunction::Nearest => SearchFunction::Nearest,
            ResultSearchFunction::Bm25 => SearchFunction::Bm25,
            ResultSearchFunction::Rrf => SearchFunction::Rrf,
        },
        order: if ranking.by.descending() {
            RankOrder::Descending
        } else {
            RankOrder::Ascending
        },
        exhaustive: ranking.exhaustive,
        score_columns: ranking.score_columns.clone(),
    }
}

/// The `branch list` answer: one `{"name": ..}` row per branch in the order
/// given, column `name`, no target and no graph commit (the statement reads
/// the ref list, not a branch).
pub fn branch_list_read_output(branches: &[String]) -> Result<ReadOutput, serde_json::Error> {
    #[derive(Serialize)]
    struct Row<'a> {
        name: &'a str,
    }
    let rows = branches.iter().map(|name| Row { name }).collect::<Vec<_>>();
    Ok(ReadOutput {
        query_name: "branch list".to_string(),
        target: ReadTargetOutput {
            branch: None,
            snapshot: None,
        },
        row_count: branches.len(),
        columns: vec!["name".to_string()],
        rows: serde_json::value::to_raw_value(&rows)?,
        graph_commit_id: None,
        page: None,
        ranking: None,
    })
}

/// The answer of a branch control read: rows in the order given, no target
/// (the statement names its own branches) and no graph commit.
fn branch_read_rows_output(
    query_name: &str,
    columns: &[&str],
    rows: Vec<serde_json::Value>,
    page: Option<ReadPageOutput>,
) -> Result<ReadOutput, serde_json::Error> {
    Ok(ReadOutput {
        query_name: query_name.to_string(),
        target: ReadTargetOutput {
            branch: None,
            snapshot: None,
        },
        row_count: rows.len(),
        columns: columns.iter().map(|column| column.to_string()).collect(),
        rows: serde_json::value::to_raw_value(&rows)?,
        graph_commit_id: None,
        page,
        ranking: None,
    })
}

/// The answer of any branch control read, rendered by its family.
pub fn branch_read_output(
    answer: &omnigraph::changes::BranchReadAnswer,
) -> Result<ReadOutput, serde_json::Error> {
    use omnigraph::changes::BranchReadAnswer;
    match answer {
        BranchReadAnswer::Diff(page) => branch_diff_read_output(page),
        BranchReadAnswer::MergeBase {
            source,
            target,
            base,
        } => branch_merge_base_read_output(source, target, base),
        BranchReadAnswer::MergeDryRun {
            source,
            target,
            outcome,
        } => branch_merge_dry_run_read_output(source, target, (*outcome).into()),
    }
}

/// The `branch diff` answer: one row per entity change in the diff's order,
/// columns `kind`, `type`, `id`, `op`, `before`, `after`, the HTTP change
/// shape with the type named by its name (`GET /diff` also carries its
/// per-graph opaque id); the compared commits and the continuation token
/// travel in `page`.
pub fn branch_diff_read_output(
    page: &omnigraph::changes::GraphDiffPage,
) -> Result<ReadOutput, serde_json::Error> {
    let rows = page
        .changes
        .iter()
        .map(|change| {
            let mut row = serde_json::to_value(entity_change_output(change))?;
            row["type"] = serde_json::Value::String(change.entity_type.name.clone());
            Ok(row)
        })
        .collect::<Result<Vec<_>, serde_json::Error>>()?;
    branch_read_rows_output(
        "branch diff",
        &["kind", "type", "id", "op", "before", "after"],
        rows,
        Some(ReadPageOutput {
            from_commit_id: Some(page.from_commit_id.clone()),
            to_commit_id: Some(page.to_commit_id.clone()),
            base_commit_id: page.base_commit_id.clone(),
            next_page_token: page.next_page_token.clone(),
        }),
    )
}

/// The `branch merge-base` answer: one row naming the two branches, their
/// heads and the merge base commit.
pub fn branch_merge_base_read_output(
    source: &str,
    target: &str,
    base: &omnigraph::changes::MergeBase,
) -> Result<ReadOutput, serde_json::Error> {
    branch_read_rows_output(
        "branch merge-base",
        &[
            "source",
            "target",
            "source_commit_id",
            "target_commit_id",
            "merge_base_commit_id",
        ],
        vec![serde_json::json!({
            "source": source,
            "target": target,
            "source_commit_id": base.source_commit_id,
            "target_commit_id": base.target_commit_id,
            "merge_base_commit_id": base.merge_base.graph_commit_id,
        })],
        None,
    )
}

/// The `branch merge … dry run` answer: one row naming the two branches and
/// the outcome the merge would have.
pub fn branch_merge_dry_run_read_output(
    source: &str,
    target: &str,
    outcome: BranchMergeOutcome,
) -> Result<ReadOutput, serde_json::Error> {
    branch_read_rows_output(
        "branch merge dry run",
        &["source", "target", "outcome"],
        vec![serde_json::json!({
            "source": source,
            "target": target,
            "outcome": outcome,
        })],
        None,
    )
}

/// The `show` answer: one row per setting in the order given, the five
/// string columns `name`, `value`, `default`, `source`, `scope`; no target
/// and no graph commit (the statement reads the session, not the store).
pub fn show_read_output(rows: &[SettingRow]) -> Result<ReadOutput, serde_json::Error> {
    #[derive(Serialize)]
    struct Row<'a> {
        name: &'a str,
        value: &'a str,
        default: &'a str,
        source: &'a str,
        scope: &'a str,
    }
    let rendered = rows
        .iter()
        .map(|row| Row {
            name: row.name,
            value: &row.value,
            default: row.default,
            source: row.source.as_str(),
            scope: row.scope.as_str(),
        })
        .collect::<Vec<_>>();
    Ok(ReadOutput {
        query_name: "show".to_string(),
        target: ReadTargetOutput {
            branch: None,
            snapshot: None,
        },
        row_count: rows.len(),
        columns: SettingRow::COLUMNS
            .iter()
            .map(|name| name.to_string())
            .collect(),
        rows: serde_json::value::to_raw_value(&rendered)?,
        graph_commit_id: None,
        page: None,
        ranking: None,
    })
}

fn load_declaration_outputs(
    result: &LoadResult,
) -> (
    Vec<GraphBatchDeclarationOutput>,
    Vec<GraphBatchDeclarationOutput>,
    usize,
) {
    let declarations = |counts: &std::collections::HashMap<String, usize>| {
        let mut declarations = counts
            .iter()
            .map(|(name, entities_loaded)| GraphBatchDeclarationOutput {
                name: name.clone(),
                entities_loaded: *entities_loaded,
            })
            .collect::<Vec<_>>();
        declarations.sort_by(|left, right| left.name.cmp(&right.name));
        declarations
    };
    let nodes = declarations(&result.nodes_loaded);
    let edges = declarations(&result.edges_loaded);
    let total_entities = nodes
        .iter()
        .chain(&edges)
        .map(|declaration| declaration.entities_loaded)
        .sum();
    (nodes, edges, total_entities)
}

pub fn read_target_output(target: &ReadTarget) -> ReadTargetOutput {
    match target {
        ReadTarget::Branch(branch) => ReadTargetOutput {
            branch: Some(branch.clone()),
            snapshot: None,
        },
        ReadTarget::Snapshot(snapshot) => ReadTargetOutput {
            branch: None,
            snapshot: Some(snapshot.as_str().to_string()),
        },
    }
}

// ─── MR-668 — management endpoint shapes ──────────────────────────────────

/// One entry in the response from `GET /graphs`. Cluster operators
/// consume this list to discover which graphs the server is currently
/// serving. This legacy metadata includes the storage `uri`; identity-only
/// existence discovery uses [`GraphDiscoveryEntry`] instead.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct GraphInfo {
    pub graph_id: String,
    pub uri: String,
    pub state: GraphAvailability,
    /// Runtime availability; actor policy still gates every operation.
    pub read_available: bool,
    pub write_available: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<GraphStartupFailure>,
    pub action: GraphAvailabilityAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum GraphAvailability {
    Loading,
    Ready,
    Transitioning,
    Blocked,
    Stopping,
}

impl std::fmt::Display for GraphAvailability {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Loading => "loading",
            Self::Ready => "ready",
            Self::Transitioning => "transitioning",
            Self::Blocked => "blocked",
            Self::Stopping => "stopping",
        })
    }
}

/// Bounded startup classification, without storage paths or error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum GraphStartupFailure {
    InvalidConfiguration,
    InvalidPolicy,
    InvalidExternalBlobPolicy,
    OpenFailed,
    InvalidStoredQueries,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum GraphAvailabilityAction {
    None,
    WaitForStartup,
    WaitForTransition,
    ApplyCorrectionOrRestart,
    WaitForRestart,
}

/// Response from `GET /graphs`. Lists every graph registered with the
/// server in alphabetical order by `graph_id` (sorted server-side so
/// clients get deterministic output across requests).
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct GraphListOutput {
    pub graphs: Vec<GraphInfo>,
}

/// A graph's existence, without storage, schema, data, or serving metadata.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct GraphDiscoveryEntry {
    pub graph_id: String,
    /// Currently the graph identifier; no separate display name is configured.
    pub display_name: String,
}

/// Authenticated minimal inventory from `GET /graphs/discovery`.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct GraphDiscoveryOutput {
    pub graphs: Vec<GraphDiscoveryEntry>,
}

#[cfg(test)]
mod tests {
    /// The one report carries every field of the engine's outcome, whichever
    /// way the load ended: the status, the commit, the counts, the rejected
    /// records (exact count and the listed lines) and each stage's timing.
    // contract: write:8
    #[test]
    fn load_report_carries_the_outcome_whichever_way_the_load_ended() {
        use omnigraph::loader::{
            LoadDiagnostics, LoadOutcome, LoadTimings, RejectedRecord, UnpublishedLoad,
        };
        let catalog = omnigraph_compiler::catalog::build_catalog(
            &omnigraph_compiler::schema::parser::parse_schema("node Doc { slug: String @key }")
                .unwrap(),
        )
        .unwrap();
        let unpublished = UnpublishedLoad {
            result: LoadResult {
                branch: "main".to_string(),
                nodes_loaded: [("Doc".to_string(), 3)].into(),
                ..LoadResult::default()
            },
            validated: Vec::new(),
            diagnostics: LoadDiagnostics {
                rejected: vec![RejectedRecord {
                    line: 7,
                    reason: "bad".to_string(),
                }],
                rejected_total: 9,
                timings: LoadTimings {
                    parse_ms: 1,
                    validate_ms: 2,
                    commit_ms: 0,
                    total_ms: 4,
                },
            },
        };
        for (outcome, status) in [
            (
                LoadOutcome::Checked(unpublished.clone()),
                LoadStatus::Checked,
            ),
            (
                LoadOutcome::NothingAccepted(unpublished),
                LoadStatus::NothingPublished,
            ),
        ] {
            let report = load_report(
                Some("graph"),
                &outcome,
                &catalog,
                LoadMode::Merge,
                Some("actor".to_string()),
            );
            assert_eq!(report.status, status);
            assert!(report.commit.is_none() && report.indexes_not_current.is_none());
            assert_eq!(report.uri.as_deref(), Some("graph"));
            assert_eq!(report.total_entities, 3);
            assert_eq!(report.rejected_count, 9);
            assert_eq!(
                report.rejected,
                [RejectedRecordOutput {
                    line: 7,
                    reason: "bad".to_string()
                }]
            );
            assert_eq!(
                (
                    report.timings.parse_ms,
                    report.timings.validate_ms,
                    report.timings.commit_ms,
                    report.timings.total_ms
                ),
                (1, 2, 0, 4)
            );
            let json = serde_json::to_value(&report).unwrap();
            assert_eq!(json["rejected_count"], 9);
            assert_eq!(json["timings"]["total_ms"], 4);
            assert_eq!(json["rejected"][0]["line"], 7);
        }
    }

    // A failed index check after a load is a value on the receipt, never `none missing`.
    #[test]
    fn a_load_receipt_tells_a_failed_index_check_from_no_index_to_build() {
        use super::load_index_check_output;
        use omnigraph::loader::LoadIndexStatus;
        assert_eq!(
            load_index_check_output(&LoadIndexStatus::Checked(Vec::new())),
            (Some(Vec::new()), None)
        );
        assert_eq!(
            load_index_check_output(&LoadIndexStatus::Failed("storage unreachable".into())),
            (None, Some("storage unreachable".to_string()))
        );
        assert_eq!(
            load_index_check_output(&LoadIndexStatus::NotChecked),
            (None, None)
        );
    }

    /// Every code says what it means and whether a server sends it, under
    /// which status; one that no HTTP response carries names the surface that
    /// sends it. The published enum lists every code once, in its wire
    /// spelling, beside its status.
    #[test]
    fn every_reported_access_action_has_a_slot() {
        use super::{AccessAction, access_slot};
        for access in AccessAction::ALL {
            assert!(
                access_slot(access.into()).is_some(),
                "{access:?} is reported but has no slot"
            );
        }
        let transitions: Vec<AccessAction> = AccessAction::ALL
            .into_iter()
            .filter(|access| access.is_transition())
            .collect();
        assert_eq!(
            transitions,
            [AccessAction::BranchCreate, AccessAction::BranchMerge]
        );
    }

    /// No route performs the claim, so no access report names it and the
    /// report's wire enum has no variant for it.
    #[test]
    fn branch_claim_is_named_by_no_access_report() {
        use super::{AccessAction, access_slot};
        assert_eq!(
            access_slot(omnigraph_policy::PolicyAction::BranchClaim),
            None
        );
        assert!(serde_json::from_str::<AccessAction>("\"branch_claim\"").is_err());
    }

    /// The writer epoch's refusal is the state's, not the request's: its own
    /// 409 code, asking for a refresh.
    #[test]
    fn branch_claim_refusal_code_is_a_409_that_asks_for_a_refresh() {
        use super::{DispositionAction, ErrorCode};
        let fenced: ErrorCode = serde_json::from_str("\"writer_fenced\"").unwrap();
        assert_eq!(fenced.http_statuses(), [409]);
        assert_eq!(fenced.action(), DispositionAction::Refresh);
    }

    #[test]
    fn every_error_code_documents_its_status() {
        use super::ErrorCode;
        use utoipa::openapi::RefOr;
        use utoipa::openapi::schema::Schema;

        let mut names = std::collections::BTreeSet::new();
        for code in ErrorCode::ALL {
            assert!(names.insert(code.as_str()), "{code:?} listed twice");
            assert_eq!(
                serde_json::to_value(code).unwrap(),
                serde_json::json!(code.as_str())
            );
            let description = code.description();
            assert!(description.len() > 20, "{code:?}: {description}");
            let statuses = code.http_statuses();
            assert!(
                statuses.iter().all(|status| (400..600).contains(status)),
                "{code:?}: {statuses:?}"
            );
            if statuses.is_empty() {
                assert!(
                    description.starts_with("MCP only:") || description.starts_with("CLI only"),
                    "{code:?} has no HTTP status, so it names the surface that sends it: \
                     {description}"
                );
            }
            // A body answers under one of its code's statuses.
            let mut body = super::ErrorOutput::message("refused");
            body.code = Some(*code);
            assert_eq!(body.http_status(), statuses.first().copied(), "{code:?}");
        }
        let RefOr::T(Schema::Object(schema)) = <ErrorCode as utoipa::PartialSchema>::schema()
        else {
            panic!("ErrorCode is a string enum");
        };
        assert_eq!(schema.enum_values.unwrap().len(), ErrorCode::ALL.len());
        let description = schema.description.unwrap();
        for code in ErrorCode::ALL {
            let status = super::statuses_label(code.http_statuses());
            assert!(
                description.contains(&format!("- `{}` ({status}): ", code.as_str())),
                "{description}"
            );
        }
        assert!(description.contains("- `branch_start_refusal` (409): "));
    }

    #[test]
    fn edge_builds_report_a_prerelease_naming_their_commit() {
        use super::build::versioned;
        let commit = "9c2b3679e8f66062252e7ed6270a9478b4b77413";
        assert_eq!(
            versioned("0.14.0", Some("edge"), Some(commit)),
            "0.14.0-edge+9c2b367"
        );
        assert_eq!(versioned("0.14.0", Some("stable"), Some(commit)), "0.14.0");
        assert_eq!(versioned("0.14.0", None, Some(commit)), "0.14.0");
        assert_eq!(versioned("0.14.0", None, None), "0.14.0");
    }

    #[test]
    fn docs_links_name_the_release_tag_the_commit_or_nothing() {
        use super::build::revision;
        let commit = "9c2b3679e8f66062252e7ed6270a9478b4b77413";
        assert_eq!(
            revision("0.16.1", Some("stable"), Some(commit)).as_deref(),
            Some("v0.16.1")
        );
        assert_eq!(
            revision("0.16.1", Some("edge"), Some(commit)).as_deref(),
            Some(commit)
        );
        assert_eq!(
            revision("0.16.1", None, Some(commit)).as_deref(),
            Some(commit)
        );
        assert_eq!(revision("0.16.1", None, None), None);
    }

    #[test]
    fn build_stamps_accept_only_full_commits_and_known_channels() {
        use super::build::{is_full_commit, is_release_channel};
        assert!(is_full_commit("9c2b3679e8f66062252e7ed6270a9478b4b77413"));
        for commit in [
            "9c2b367",
            "9C2B3679E8F66062252E7ED6270A9478B4B77413",
            "9c2b3679e8f66062252e7ed6270a9478b4b7741g",
            "",
        ] {
            assert!(!is_full_commit(commit), "{commit:?}");
        }
        assert!(is_release_channel(b"stable"));
        assert!(is_release_channel(b"edge"));
        for channel in ["nightly", "Edge", ""] {
            assert!(!is_release_channel(channel.as_bytes()), "{channel:?}");
        }
    }

    use super::*;
    use omnigraph_compiler::settings::SettingScope;
    use serde_json::json;

    #[test]
    fn blob_if_match_parses_any_tag_lists_and_weak_tags_and_refuses_malformed_fields() {
        use omnigraph::{BlobEtag, BlobPrecondition};
        let parse = |lines: &[&str]| parse_blob_if_match(lines.iter().map(|line| line.as_bytes()));
        let tags = |list: &[&str]| {
            Some(BlobPrecondition::Tags(
                list.iter().map(|tag| BlobEtag::from_tag(*tag)).collect(),
            ))
        };

        assert_eq!(parse(&[]), Ok(None));
        assert_eq!(parse(&["*"]), Ok(Some(BlobPrecondition::AnyExisting)));
        assert_eq!(parse(&[" * "]), Ok(Some(BlobPrecondition::AnyExisting)));
        assert_eq!(parse(&["\"a\""]), Ok(tags(&["\"a\""])));
        // Lists across and within lines, empty elements and OWS; a comma
        // inside a tag is part of the tag.
        assert_eq!(
            parse(&["\"a\" ,, \"b,c\"", "\t\"d\""]),
            Ok(tags(&["\"a\"", "\"b,c\"", "\"d\""]))
        );
        // Weak tags never match strongly: dropped, so only-weak matches nothing.
        assert_eq!(parse(&["W/\"a\", \"b\""]), Ok(tags(&["\"b\""])));
        assert_eq!(parse(&["W/\"a\""]), Ok(tags(&[])));
        assert_eq!(parse(&["\"\""]), Ok(tags(&["\"\""])));

        for malformed in [
            &[""][..],
            &[" , "],
            &["a"],
            &["\"a"],
            &["\"a\"b"],
            &["\"a\" \"b\""],
            &["w/\"a\""],
            &["*, \"a\""],
            &["*", "\"a\""],
            &["*", "*"],
            &["\"a b\""],
        ] {
            assert!(parse(malformed).is_err(), "{malformed:?} must be refused");
        }
    }

    #[test]
    fn blob_write_output_reports_a_managed_put_and_a_no_op_clear() {
        let selector = BlobSelectorOutput {
            entity: EntityKind::Node,
            r#type: "Document".to_string(),
            id: "readme".to_string(),
            property: "content".to_string(),
        };
        let cleared = blob_write_output(
            selector.clone(),
            "main",
            &omnigraph::BlobWriteOutcome::Null { commit: None },
            Some("act-alice".to_string()),
        );
        let wire = serde_json::to_value(&cleared).unwrap();
        assert_eq!(wire["kind"], "null");
        assert!(
            wire["commit"].is_null(),
            "a no-op clear reports `commit: null`"
        );
        assert!(wire.get("size").is_none() && wire.get("etag").is_none());
        let read_back: BlobWriteOutput = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(&read_back).unwrap(), wire);
    }

    #[test]
    fn diagnostic_suggestions_round_trip_and_old_payloads_remain_valid() {
        let old = json!({"code": "Q002", "expected": "missing parameters", "fix": "query q()"});
        let decoded: DiagnosticOutput = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), old);

        let source = "query q { match { $p: Person } return { $p.name } }";
        let error = omnigraph_compiler::query::parser::parse_query(source).unwrap_err();
        let output = DiagnosticOutput::from(error.diagnostic().unwrap());
        let json = serde_json::to_value(&output).unwrap();
        assert_eq!(
            json["suggestion"],
            json!({
                "applicability": "machine_applicable",
                "edits": [{"start": 7, "end": 7, "replacement": "()"}]
            })
        );
        assert_eq!(
            serde_json::from_value::<DiagnosticOutput>(json).unwrap(),
            output
        );
        let mut reviewed = output;
        reviewed.suggestion.as_mut().unwrap().applicability = Applicability::NeedsReview;
        let json = serde_json::to_value(&reviewed).unwrap();
        assert_eq!(json["suggestion"]["applicability"], "needs_review");
        assert_eq!(
            serde_json::from_value::<DiagnosticOutput>(json).unwrap(),
            reviewed
        );
    }

    /// A read's ranking renders in the RFC 0047 wire shape, its order read
    /// off the search function; the envelope reads back unchanged (the
    /// remote CLI prints what it decoded), and an envelope without one stays
    /// without one.
    #[test]
    fn read_ranking_renders_and_round_trips() {
        use omnigraph_compiler::result::{Ranking, SearchFunction};
        let result =
            || QueryResult::new(std::sync::Arc::new(arrow_schema::Schema::empty()), vec![]);
        let rendered = |ranking| {
            let output = read_output(
                "q".to_string(),
                &ReadTarget::branch("main"),
                result().with_ranking(Some(ranking)),
                None,
            )
            .unwrap();
            let json = serde_json::to_value(&output).unwrap();
            let decoded: ReadOutput = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(serde_json::to_value(&decoded).unwrap(), json);
            json["ranking"].clone()
        };
        assert_eq!(
            rendered(Ranking {
                by: SearchFunction::Nearest,
                exhaustive: false,
                score_columns: vec!["d._distance".to_string(), "again".to_string()],
            }),
            json!({
                "by": "nearest", "order": "ascending", "exhaustive": false,
                "score_columns": ["d._distance", "again"]
            })
        );
        assert_eq!(
            rendered(Ranking {
                by: SearchFunction::Bm25,
                exhaustive: true,
                score_columns: Vec::new(),
            }),
            json!({"by": "bm25", "order": "descending", "exhaustive": true, "score_columns": []})
        );
        assert_eq!(
            rendered(Ranking {
                by: SearchFunction::Rrf,
                exhaustive: true,
                score_columns: vec!["score".to_string()],
            }),
            json!({"by": "rrf", "order": "descending", "exhaustive": true, "score_columns": ["score"]})
        );

        let unranked = serde_json::to_value(
            read_output("q".to_string(), &ReadTarget::branch("main"), result(), None).unwrap(),
        )
        .unwrap();
        assert!(unranked.get("ranking").is_none());
        let decoded: ReadOutput = serde_json::from_value(unranked).unwrap();
        assert!(decoded.ranking.is_none());
    }

    /// `SettingsRequest` has one field per `request` row of the definition,
    /// in definition order, spelled as the row's name; a `process` row has
    /// none and is refused as an unknown field.
    #[test]
    fn settings_request_fields_are_the_request_rows_in_order() {
        let request_rows: Vec<&str> = settings::DEFINITIONS
            .iter()
            .filter(|spec| spec.scope == SettingScope::Request)
            .map(|spec| spec.name)
            .collect();
        let populated = SettingsRequest {
            engine: Some(Engine::V2),
            merge_lineage: Some(MergeLineage::Off),
            change_lineage: Some(ChangeLineage::Off),
            ann_nprobes: Some(7),
            traversal_work_limit: Some(123),
            write_max_bytes: Some(4093),
            load_source_max_bytes: Some(8186),
            query_memory_bytes: Some(524288),
            history_release_bytes: Some(2048),
        };
        let expected = format!(
            "{{\"{}\":\"v2\",\"{}\":\"off\",\"{}\":\"off\",\"{}\":7,\"{}\":123,\"{}\":4093,\"{}\":8186,\"{}\":524288,\"{}\":2048}}",
            request_rows[0],
            request_rows[1],
            request_rows[2],
            request_rows[3],
            request_rows[4],
            request_rows[5],
            request_rows[6],
            request_rows[7],
            request_rows[8]
        );
        assert_eq!(request_rows.len(), 9);
        assert_eq!(serde_json::to_string(&populated).unwrap(), expected);
        assert_eq!(
            populated
                .assignments()
                .iter()
                .map(|(id, _)| id.name())
                .collect::<Vec<_>>(),
            request_rows
        );
        assert!(SettingsRequest::default().assignments().is_empty());
        for spec in settings::DEFINITIONS
            .iter()
            .filter(|spec| spec.scope == SettingScope::Process)
        {
            let body = format!("{{\"{}\": \"{}\"}}", spec.name, spec.default);
            let err = serde_json::from_str::<SettingsRequest>(&body).unwrap_err();
            assert!(
                err.to_string().contains("unknown field"),
                "{}: {err}",
                spec.name
            );
        }
        let parsed: SettingsRequest =
            serde_json::from_str("{\"merge_lineage\": \"verify\"}").unwrap();
        assert_eq!(parsed.merge_lineage, Some(MergeLineage::Verify));
        assert!(serde_json::from_str::<SettingsRequest>("{\"merge_lineage\": \"both\"}").is_err());
        let parsed: SettingsRequest = serde_json::from_str("{\"ann_nprobes\": 4}").unwrap();
        assert_eq!(parsed.ann_nprobes, Some(4));
        assert!(serde_json::from_str::<SettingsRequest>("{\"ann_nprobes\": \"many\"}").is_err());
        assert!(
            serde_json::from_str::<SettingsRequest>("{\"ann_nprobes\": 9223372036854775808}")
                .is_err(),
            "a cap above the settings model's integer range fails to decode, never saturates"
        );
        let negative: SettingsRequest = serde_json::from_str("{\"ann_nprobes\": -1}").unwrap();
        assert_eq!(
            negative.assignments(),
            vec![(SettingId::AnnNprobes, SettingValue::Integer(-1))],
            "a negative cap reaches the settings validation with its own spelling"
        );
        assert!(serde_json::from_str::<SettingsRequest>("{\"traversal\": \"csr\"}").is_err());
        let parsed: SettingsRequest =
            serde_json::from_str("{\"traversal_work_limit\": 123}").unwrap();
        assert_eq!(
            parsed.assignments(),
            vec![(SettingId::TraversalWorkLimit, SettingValue::Integer(123))]
        );
        assert!(
            serde_json::from_str::<SettingsRequest>("{\"traversal_work_limit\": \"many\"}")
                .is_err()
        );
        assert!(
            serde_json::from_str::<SettingsRequest>(
                "{\"traversal_work_limit\": 9223372036854775808}"
            )
            .is_err()
        );
    }

    #[test]
    fn entity_type_parts_projects_only_logical_node_and_edge_selectors() {
        assert_eq!(EntityKind::parse("node"), Some(EntityKind::Node));
        assert_eq!(EntityKind::parse("edge"), Some(EntityKind::Edge));
        assert_eq!(EntityKind::parse("table"), None);
        assert_eq!(
            entity_type_parts("node:Person"),
            Ok((EntityKind::Node, "Person"))
        );
        assert_eq!(
            entity_type_parts("edge:Knows"),
            Ok((EntityKind::Edge, "Knows"))
        );
        for invalid in ["Person", "node:", "edge:", "table:Person"] {
            assert_eq!(entity_type_parts(invalid), Err(EntityTypeMappingError));
        }
    }

    #[test]
    fn merge_and_change_receipts_require_commit_even_when_null() {
        let mut merge = json!({
            "source": "feature", "target": "main", "outcome": "already_up_to_date",
            "actor_id": null, "commit": null
        });
        let decoded: BranchMergeOutput = serde_json::from_value(merge.clone()).unwrap();
        assert!(decoded.commit.is_none());
        assert_eq!(serde_json::to_value(decoded).unwrap(), merge);
        merge.as_object_mut().unwrap().remove("commit");
        assert!(
            serde_json::from_value::<BranchMergeOutput>(merge)
                .unwrap_err()
                .to_string()
                .contains("missing field `commit`")
        );
        let mut change = json!({
            "branch": "main", "query_name": "branch merge",
            "affected_nodes": 0, "affected_edges": 0, "actor_id": null, "commit": null,
            "outcome": {"kind": "merged", "source": "feature", "target": "main", "merge": "already_up_to_date"}
        });
        let decoded: ChangeOutput = serde_json::from_value(change.clone()).unwrap();
        assert!(decoded.commit.is_none());
        assert_eq!(serde_json::to_value(decoded).unwrap(), change);
        change.as_object_mut().unwrap().remove("commit");
        assert!(
            serde_json::from_value::<ChangeOutput>(change)
                .unwrap_err()
                .to_string()
                .contains("missing field `commit`")
        );
    }

    /// A `load csv` change carries the plan's measurement as `executed`,
    /// absent from the wire for every other change.
    #[test]
    fn change_receipts_carry_the_executed_load_plan_only_when_it_ran() {
        let executed = load_executed_output(&LoadExecuted {
            partitions: 1,
            rows: 2,
            source_bytes: 19,
            operators: vec![LoadOperatorExecuted {
                id: 0,
                node: "CsvSource".to_string(),
                operator: "CsvSourceExec".to_string(),
                rows: 2,
                elapsed_compute_ns: 12,
                wall_ns: 34,
                partitions: 1,
                slices: vec![omnigraph::loader::LoadSliceExecuted {
                    slice: 0,
                    partition: 0,
                    rows: 2,
                    elapsed_compute_ns: 10,
                    read_ns: 0,
                    start_ns: 1,
                    end_ns: 30,
                }],
            }],
        });
        let change = json!({
            "branch": "main", "query_name": "load csv",
            "affected_nodes": 2, "affected_edges": 0, "actor_id": null, "commit": null,
            "executed": {
                "partitions": 1, "rows": 2, "source_bytes": 19,
                "operators": [{"id": 0, "node": "CsvSource", "operator": "CsvSourceExec",
                               "rows": 2, "elapsed_compute_ns": 12, "wall_ns": 34,
                               "partitions": 1,
                               "slices": [{"slice": 0, "partition": 0, "rows": 2,
                                           "elapsed_compute_ns": 10, "read_ns": 0,
                                           "start_ns": 1, "end_ns": 30}]}]
            }
        });
        let decoded: ChangeOutput = serde_json::from_value(change.clone()).unwrap();
        assert_eq!(decoded.executed.as_ref(), Some(&executed));
        assert_eq!(serde_json::to_value(decoded).unwrap(), change);
        let plain = json!({
            "branch": "main", "query_name": "insert_person",
            "affected_nodes": 1, "affected_edges": 0, "actor_id": null, "commit": null
        });
        let decoded: ChangeOutput = serde_json::from_value(plain.clone()).unwrap();
        assert!(decoded.executed.is_none());
        assert_eq!(serde_json::to_value(decoded).unwrap(), plain);
    }

    #[test]
    fn commit_receipts_infer_legacy_kind_and_preserve_explicit_kind() {
        let receipt = || {
            json!({
                "graph_commit_id": "commit",
                "graph_branch": "feature",
                "graph_manifest_version": 9_223_372_036_854_775_809u64,
                "parent_commit_id": "parent",
                "merged_parent_commit_id": "merged_parent",
                "actor_id": "actor",
                "created_at": 1714000000000000i64
            })
        };
        for (published, kind, expected) in [
            (None, None, CommitKind::Published),
            (Some(true), None, CommitKind::Published),
            (Some(false), None, CommitKind::Unpublished),
            (
                Some(false),
                Some(CommitKind::Published),
                CommitKind::Published,
            ),
            (
                Some(true),
                Some(CommitKind::Unpublished),
                CommitKind::Unpublished,
            ),
            (
                Some(false),
                Some(CommitKind::Unattached),
                CommitKind::Unattached,
            ),
        ] {
            let mut wire = receipt();
            if let Some(published) = published {
                wire["published"] = json!(published);
            }
            if let Some(kind) = kind {
                wire["kind"] = json!(kind);
                if kind == CommitKind::Unattached {
                    wire["root_commit_id"] = json!("root");
                }
            }
            let decoded: CommitOutput = serde_json::from_value(wire.clone()).unwrap();
            assert_eq!(decoded.kind, expected, "{wire}");
            wire["published"] = json!(published.unwrap_or(true));
            wire["kind"] = json!(expected);
            wire.as_object_mut()
                .unwrap()
                .entry("root_commit_id")
                .or_insert(json!(null));
            assert_eq!(serde_json::to_value(decoded).unwrap(), wire);
        }

        let mut wire = receipt();
        wire["future_field"] = json!("ignored");
        let decoded = CommitOutput::deserialize(wire).unwrap();
        assert_eq!(decoded.kind, CommitKind::Published);

        for kind in [json!(null), json!("unknown")] {
            let mut wire = receipt();
            wire["kind"] = kind;
            assert!(serde_json::from_value::<CommitOutput>(wire).is_err());
        }
    }

    #[test]
    fn export_request_rejects_removed_table_key_selector() {
        let error = serde_json::from_value::<ExportRequest>(json!({
            "branch": "main",
            "type_names": [],
            "table_keys": ["node:Person"]
        }))
        .unwrap_err();
        assert!(error.to_string().contains("unknown field `table_keys`"));
    }

    #[test]
    fn blob_stat_output_has_one_shared_shape_and_omits_inapplicable_fields() {
        let managed_query = BlobReadQuery {
            entity: EntityKind::Node,
            r#type: "Document".to_string(),
            id: "doc-1".to_string(),
            property: "payload".to_string(),
            branch: Some("review".to_string()),
            snapshot: None,
        };
        let managed = BlobStatOutput::managed(
            &managed_query,
            "snapshot-review-exact",
            0,
            "\"etag-managed\"",
        );
        assert_eq!(
            serde_json::to_value(managed).unwrap(),
            json!({
                "selector": {
                    "entity": "node",
                    "type": "Document",
                    "id": "doc-1",
                    "property": "payload"
                },
                "kind": "managed",
                "size": 0,
                "etag": "\"etag-managed\"",
                "target": {
                    "branch": "review",
                    "resolved_snapshot": "snapshot-review-exact"
                }
            })
        );

        let external_query = BlobReadQuery {
            entity: EntityKind::Edge,
            r#type: "Attachment".to_string(),
            id: "edge-1".to_string(),
            property: "payload".to_string(),
            branch: None,
            snapshot: Some("snapshot-requested".to_string()),
        };
        let external = BlobStatOutput::external(
            &external_query,
            "snapshot-requested",
            "s3://example/blob.bin",
        );
        assert_eq!(
            serde_json::to_value(external).unwrap(),
            json!({
                "selector": {
                    "entity": "edge",
                    "type": "Attachment",
                    "id": "edge-1",
                    "property": "payload"
                },
                "kind": "external",
                "uri": "s3://example/blob.bin",
                "target": {
                    "snapshot": "snapshot-requested",
                    "resolved_snapshot": "snapshot-requested"
                }
            })
        );
    }

    /// The envelope range has one source, `compat::API_MIN..=API_MAX`. Every
    /// place a guide or the skill spells a version as the value a client sends
    /// must be inside it, so a change of range that misses one fails here.
    #[test]
    fn documented_envelope_versions_are_in_the_range() {
        const MARKERS: [&str; 1] = ["Omnigraph-Api: "];
        fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, out);
                } else if path.extension().is_some_and(|e| e == "md") {
                    out.push(path);
                }
            }
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let mut files = vec![root.join("README.md"), root.join("openapi.json")];
        for dir in ["docs/user", "docs/dev", "skills"] {
            walk(&root.join(dir), &mut files);
        }
        let mut seen = 0;
        for file in files {
            // The 0.14 upgrade checklist is the record of that release.
            if file.ends_with("upgrade-0.14.md") {
                continue;
            }
            let text = std::fs::read_to_string(&file).unwrap();
            for marker in MARKERS {
                for (at, _) in text.match_indices(marker) {
                    let rest = &text[at + marker.len()..];
                    let value: String = rest.chars().take_while(char::is_ascii_digit).collect();
                    if value.is_empty() {
                        continue;
                    }
                    seen += 1;
                    let version: u32 = value.parse().unwrap();
                    assert!(
                        (super::compat::API_MIN..=super::compat::API_MAX).contains(&version),
                        "{} spells envelope version {value:?} after {marker:?}",
                        file.display()
                    );
                }
            }
        }
        assert!(seen > 5, "the scan found only {seen} spellings");
    }
}
