//! Graph operations execute through one captured direct or served target.
use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use color_eyre::Result;
use color_eyre::eyre::{bail, eyre};
use omnigraph::db::{ReadTarget, SnapshotId};
use omnigraph::settings::{SessionSettings, SettingId, SettingValue, Source};
use omnigraph::storage::CapturedStorageBinding;
use omnigraph::{BLOB_READ_RANGE_MAX_BYTES, BlobContent, Session};
use omnigraph_api_types::{
    AccessOutput, BlobReadQuery, BlobStatOutput, BlobWriteOutput, BlobWriteQuery,
    BranchCreateOutput, BranchCreateRequest, BranchDeleteOutput, BranchListOutput,
    BranchMergeOutcome, BranchMergeOutput, BranchMergeRequest, BranchOutcomeOutput,
    ChangeBaselineOutput, ChangeBaselineRecord, ChangeBaselineRequest, ChangeFeedOutput, ChangeOp,
    ChangeOutput, ChangeRequest, CommitChangesOutput, CommitListOutput, CommitOutput, DiffOutput,
    EntityKind, ExportRequest, GraphDiscoveryOutput, GraphListOutput, InvokeStoredQueryRequest,
    LoadReportOutput, LoadStatus, MergeBaseOutput, QueriesCatalogOutput, QueryRequest, ReadOutput,
    SchemaApplyOutput, SchemaOutput, SettingsRequest, SnapshotOutput, branch_list_output,
    branch_list_read_output, branch_read_output, change_baseline_output, change_feed_output,
    change_scope, commit_changes_output, commit_output, diff_output, load_executed_output,
    load_index_check_output, merge_base_output, read_output, schema_apply_output, show_read_output,
    snapshot_payload,
};
use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::query::ast::{BranchCreateFrom, BranchRead, BranchWrite, CommitWrite};
use omnigraph_compiler::query::parser::parse_query;
use omnigraph_compiler::result::QueryResult;
use reqwest::header::{CONTENT_RANGE, RANGE};
use reqwest::{Method, StatusCode};
use serde_json::Value;

use crate::blob_cli::{
    BlobRangeRequest, blob_cell, blob_read_target, blob_url, blob_write_cell, blob_write_url,
    external_response_headers, managed_response_headers, map_embedded_blob_error,
    remote_blob_error, whole_external_uri,
};
use crate::command_outcome::{EngineWrite as _, EngineWriteError};
#[cfg(test)]
use crate::graph_http::ApiContractError;
use crate::graph_http::{GraphHttpClient, RequestDeadline};
use crate::helpers::{
    ContradictoryReply, PreconditionFailedCli, apply_bearer_token, branch_statement_change_request,
    branch_statement_query_request, missing_credential, precondition_failed_cli,
    query_params_from_json, remote_json_bounded, remote_json_bounded_within, remote_no_content,
    remote_response_json_bounded, remote_url, resolve_actor_with_config, select_named_query,
};
use crate::operator::InvocationConfig;
use crate::targets::{ResolvedTarget, TargetBinding};
use omnigraph::loader::LoadMode;

/// What a load does beyond its mode: a dry run, and bounded skipping of
/// record-level faults.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct LoadRequestOptions {
    pub(crate) check: bool,
    /// `Some(max)`: skip record-level faults, refusing the load past `max`.
    pub(crate) skip_max: Option<usize>,
}

const REMOTE_LOAD_REQUEST_LIMIT: usize = 32 * 1024 * 1024;

/// A merge compares both sides since their base, so its time grows with what
/// they changed. Every merge request, published or previewed, through the
/// dedicated route or a GQ statement, gets the data deadline (#1457).
const MERGE_DEADLINE: RequestDeadline = RequestDeadline::Data;

/// The deadline of a GQ branch write sent to `/mutate`.
fn branch_write_deadline(write: &BranchWrite) -> RequestDeadline {
    match write {
        BranchWrite::Merge { .. } => MERGE_DEADLINE,
        BranchWrite::Create { .. } | BranchWrite::Delete { .. } => RequestDeadline::Standard,
    }
}

/// The deadline of a GQ branch read sent to `/query`.
fn branch_read_deadline(read: &BranchRead) -> RequestDeadline {
    match read {
        BranchRead::MergeDryRun { .. } => MERGE_DEADLINE,
        BranchRead::Diff { .. } | BranchRead::MergeBase { .. } => RequestDeadline::Standard,
    }
}

/// A success response must describe the merge that was submitted. A receipt
/// cannot be recovered by reading a mutable HEAD after receiving bad evidence.
fn validate_merge_receipt(
    outcome: BranchMergeOutcome,
    commit: Option<&CommitOutput>,
    target: &str,
    actor: Option<&str>,
) -> Result<()> {
    match (outcome, commit) {
        (BranchMergeOutcome::AlreadyUpToDate, None) => Ok(()),
        (BranchMergeOutcome::FastForward | BranchMergeOutcome::Merged, Some(commit))
            if !commit.graph_commit_id.is_empty()
                && commit.graph_manifest_version > 0
                && commit.graph_branch.as_deref().unwrap_or("main") == target
                && commit
                    .parent_commit_id
                    .as_deref()
                    .is_some_and(|id| !id.is_empty())
                && commit
                    .merged_parent_commit_id
                    .as_deref()
                    .is_some_and(|id| !id.is_empty())
                && commit.actor_id.as_deref() == actor =>
        {
            Ok(())
        }
        _ => Err(ContradictoryReply::report(
            "invalid merge response: outcome and commit disagree; effects are unknown; reconcile before retrying",
        )),
    }
}

fn validate_merge_output(
    output: &BranchMergeOutput,
    source: &str,
    target: &str,
    delete_branch: bool,
    as_commit: bool,
    dry_run: bool,
) -> Result<()> {
    if output.source != source || output.target != target {
        return Err(ContradictoryReply::report(
            "invalid merge response: source or target differs from the request; effects are unknown; reconcile before retrying",
        ));
    }
    if output.dry_run != dry_run {
        return Err(ContradictoryReply::report(
            "invalid merge response: the dry-run flag contradicts the request; effects are unknown; reconcile before retrying",
        ));
    }
    if dry_run {
        // A dry run writes nothing: no commit, no deletion.
        if output.commit.is_some()
            || output.branch_deleted.is_some()
            || output.branch_delete_error_details.is_some()
        {
            return Err(ContradictoryReply::report(
                "invalid merge response: a dry run reported a write; effects are unknown; reconcile before retrying",
            ));
        }
        return Ok(());
    }
    validate_merge_receipt(
        output.outcome,
        output.commit.as_ref(),
        target,
        output.actor_id.as_deref(),
    )?;
    if output
        .commit
        .as_ref()
        .is_some_and(|commit| commit.published == as_commit)
    {
        return Err(ContradictoryReply::report(
            "invalid merge response: the commit's publication state contradicts the request; effects are unknown; reconcile before retrying",
        ));
    }
    match (
        delete_branch,
        output.branch_deleted,
        &output.branch_delete_error_details,
    ) {
        (false, None, None) | (true, Some(true), None) => Ok(()),
        (true, Some(false), Some(error)) if !error.error.is_empty() => Ok(()),
        _ => Err(ContradictoryReply::report(
            "invalid merge response: optional deletion result is incomplete or inconsistent; effects are unknown; reconcile before retrying",
        )),
    }
}

/// Read the NDJSON file a remote load sends, under the one source rule: the
/// file's length is checked against the server's fixed ingest ceiling before a
/// byte is read, and the read stops one byte past it. The engine owns the
/// parsed-table limits; this bound covers only the exact UTF-8 body sent to
/// the existing server route, before any request.
fn read_remote_load_data(path: &str) -> Result<String> {
    use std::io::Read;

    let limit = REMOTE_LOAD_REQUEST_LIMIT as u64;
    let file = std::fs::File::open(path)?;
    omnigraph::loader::check_load_source_len(file.metadata()?.len(), limit)?;
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes)?;
    omnigraph::loader::check_load_source_len(bytes.len() as u64, limit)?;
    String::from_utf8(bytes).map_err(|_| eyre!("load input must be valid UTF-8"))
}

fn load_request(request: reqwest::RequestBuilder, data: String) -> reqwest::RequestBuilder {
    request
        .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
        .body(data)
}

/// Only a verified native body timeout proves that this attempt could not
/// have created a branch or committed data. Keep the captured request and
/// bound all attempts, discovery and receipt reads by the managed load budget.
async fn send_load(
    http: &GraphHttpClient,
    request: reqwest::RequestBuilder,
    token: Option<&str>,
    response_limit: Option<usize>,
) -> Result<LoadReportOutput> {
    use omnigraph_api_types::{
        DispositionAction, DispositionEffects, DispositionOutput, ErrorCode,
    };
    use tokio::time::{Instant, sleep_until, timeout_at};

    if response_limit.is_none() {
        return remote_response_json_bounded(http.send(request).await?, token, response_limit)
            .await;
    }
    let deadline = Instant::now() + RequestDeadline::Data.managed();
    let mut backoffs = [Duration::from_millis(250), Duration::from_millis(500)].into_iter();
    loop {
        let attempt = request
            .try_clone()
            .ok_or_else(|| eyre!("load request body could not be retained"))?;
        let response = timeout_at(deadline, http.send(attempt)).await??;
        let retry_after: Vec<_> = response
            .headers()
            .get_all(reqwest::header::RETRY_AFTER)
            .iter()
            .cloned()
            .collect();
        let result = timeout_at(
            deadline,
            remote_response_json_bounded(response, token, response_limit),
        )
        .await?;
        let Err(error) = &result else { return result };
        let Some(refusal) = error.downcast_ref::<crate::helpers::RemoteErrorCli>() else {
            return result;
        };
        if refusal.status != StatusCode::REQUEST_TIMEOUT
            || refusal.output.code != Some(ErrorCode::RequestTimeout)
            || refusal.output.disposition
                != Some(DispositionOutput {
                    effects: DispositionEffects::None,
                    action: DispositionAction::Retry,
                })
            || refusal.output.error.trim().is_empty()
            || !crate::command_outcome::is_plain_refusal(&refusal.output)
        {
            return result;
        }
        let Some(delay) = backoffs
            .next()
            .and_then(|backoff| crate::command_outcome::retry_delay(&retry_after, backoff))
        else {
            return result;
        };
        let now = Instant::now();
        if delay >= deadline.saturating_duration_since(now) {
            return result;
        }
        crate::command_outcome::settle_ineffective_request();
        sleep_until(now + delay).await;
    }
}

fn blob_transport_error(error: color_eyre::Report) -> color_eyre::Report {
    if error.downcast_ref::<reqwest::Error>().is_some() {
        eyre!("Blob server request failed")
    } else {
        error
    }
}

/// No served load route carries a `settings` field. Refuse a `--set`
/// here so its value can never be silently dropped.
const SETTINGS_AT_SERVED_LOAD: &str = "load takes --set only on an embedded store; \
                                       the served load routes carry no settings field";

/// The `--set name=value` flags of one invocation, each checked against the
/// settings definition (the Session settings RFC). Scope is the transport's: the embedded
/// session accepts every setting, a remote request refuses a `process` one.
pub(crate) fn parse_set_flags(flags: &[String]) -> Result<Vec<(SettingId, SettingValue)>> {
    let mut settings = Vec::with_capacity(flags.len());
    for flag in flags {
        let Some((name, value)) = flag.split_once('=') else {
            bail!("--set takes NAME=VALUE, got '{flag}'");
        };
        settings.push(SettingId::parse_assignment(name, value)?);
    }
    Ok(settings)
}

pub(crate) const MANAGED_JSON_BYTES: usize = 8 * 1024 * 1024;

pub(crate) enum GraphClient {
    /// Local engine at `uri`. Reads (`resolve()`) leave `actor` empty;
    /// writes (`resolve_with_policy()`) attribute the resolved actor.
    /// A writable open of a cluster graph installs the policy the cluster
    /// applied to it (RFC-011: direct means no HTTP boundary, not unpoliced);
    /// a standalone graph has none.
    Embedded {
        uri: String,
        actor: Option<String>,
        binding: Box<CapturedStorageBinding>,
        /// The base of a graph shallow clone (`--base`): every open of
        /// `uri` reads through this root and never writes it.
        base: Option<String>,
    },
    /// Remote HTTP server. The actor is resolved server-side from the
    /// token; the client never sets identity.
    Remote {
        http: Box<GraphHttpClient>,
        base_url: String,
        token: Option<String>,
        response_limit: Option<usize>,
        catalogue: bool,
    },
    /// The engine catalogue scope `og_catalog`: the binary's own registries
    /// read as `@` types, with no store opened. Serves read queries and
    /// `schema show`; every other verb is refused.
    Catalogue,
}

/// An ad-hoc read the engine in this process answered, on a direct target's
/// store or on the catalogue scope, before any rendering.
pub(crate) struct EngineRead {
    query_name: String,
    /// The target the read used; `None` on the catalogue scope, which has
    /// no branches or snapshots.
    target: Option<ReadTarget>,
    pub(crate) result: QueryResult,
    graph_commit_id: Option<String>,
}

impl EngineRead {
    /// The `ReadOutput` a server renders for the same answer.
    fn into_read_output(self) -> Result<ReadOutput> {
        let Some(target) = self.target else {
            let mut output = read_output(
                self.query_name,
                &ReadTarget::branch("main"),
                self.result,
                None,
            )?;
            output.target = omnigraph_api_types::ReadTargetOutput {
                branch: None,
                snapshot: None,
            };
            return Ok(output);
        };
        Ok(read_output(
            self.query_name,
            &target,
            self.result,
            self.graph_commit_id,
        )?)
    }
}

/// An embedded mutation's failure as the command reports it: a named head that
/// did not hold is the typed precondition failure unless the command created
/// its branch first, and every other error keeps the engine's evidence.
fn embedded_mutation_error(error: omnigraph::error::OmniError) -> color_eyre::Report {
    use omnigraph::error::{CompletionEvidence, OmniError};
    let message = error.to_string();
    match error.into_completion_evidence() {
        (
            OmniError::PreconditionFailed {
                branch,
                expected,
                actual,
            },
            None | Some(CompletionEvidence::BeforeEffect),
        ) => precondition_failed_cli(message, branch, expected, actual).into(),
        (source, Some(evidence)) => {
            EngineWriteError(source.with_completion_evidence(evidence)).into()
        }
        (source, None) => EngineWriteError(source).into(),
    }
}

/// The refusal every verb outside the catalogue scope's reads answers.
pub(crate) fn catalogue_scope_refusal(verb: &str) -> color_eyre::Report {
    eyre!(
        "`{verb}` is not available under `{}`: the engine catalogue scope serves read queries, `explain` and `schema show` only",
        omnigraph::catalogue::CATALOGUE_SCOPE
    )
}

/// Whether an addressed store is the exact catalogue scope token; `./og_catalog`,
/// an absolute path and a `file://` URI stay ordinary store addresses.
pub(crate) fn is_catalogue_scope(uri: Option<&str>) -> bool {
    uri == Some(omnigraph::catalogue::CATALOGUE_SCOPE)
}

impl GraphClient {
    /// A validated managed credential does not resolve operator profiles or tokens.
    pub(crate) fn managed(
        endpoint: &str,
        graph: &str,
        credential: crate::credential_sources::AcquiredCredential,
    ) -> Result<Self> {
        Self::managed_url(
            endpoint,
            remote_url(endpoint, &["graphs", graph], &[])?,
            credential,
            is_catalogue_scope(Some(graph)),
        )
    }

    pub(crate) fn managed_registry(
        endpoint: &str,
        credential: crate::credential_sources::AcquiredCredential,
    ) -> Result<Self> {
        Self::managed_url(endpoint, endpoint.to_owned(), credential, false)
    }

    fn managed_url(
        endpoint: &str,
        base_url: String,
        credential: crate::credential_sources::AcquiredCredential,
        catalogue: bool,
    ) -> Result<Self> {
        let token = credential
            .bearer_for(credential.request(), time::OffsetDateTime::now_utc())?
            .expose()
            .to_owned();
        Ok(Self::Remote {
            http: Box::new(GraphHttpClient::managed(endpoint)?.with_credential(credential)?),
            base_url,
            token: Some(token),
            response_limit: Some(MANAGED_JSON_BYTES),
            catalogue,
        })
    }

    /// Construct the registry transport without graph discovery or default-graph selection.
    pub(crate) async fn registry_from_target(
        input: &InvocationConfig,
        target: &ResolvedTarget,
        _stderr: &mut dyn Write,
    ) -> Result<Self> {
        if let TargetBinding::Managed(binding) = &target.binding {
            return Ok(crate::managed::data::resource(binding, None).await?);
        }
        let TargetBinding::Server { endpoint, auth, .. } = &target.binding else {
            bail!("graph discovery requires a server target");
        };
        let token = crate::targets::resolve_server_token(input, auth, endpoint)?;
        Ok(Self::Remote {
            http: Box::new(GraphHttpClient::server_target(input, target)?),
            base_url: endpoint.clone(),
            token,
            response_limit: None,
            catalogue: false,
        })
    }

    /// Applicability is validated before entry. The target alone supplies the destination.
    pub(crate) async fn from_target(
        input: &InvocationConfig,
        target: &ResolvedTarget,
        graph: Option<&str>,
        actor: Option<&str>,
        stderr: &mut dyn Write,
    ) -> Result<Self> {
        match &target.binding {
            TargetBinding::DirectCatalogue => Ok(Self::Catalogue),
            TargetBinding::DirectGraph { .. } | TargetBinding::DirectRoot { .. } => {
                let uri = crate::scope::direct_graph_uri(target, graph).await?;
                let actor = resolve_actor_with_config(input.get(stderr)?, actor);
                let binding = crate::scope::capture_storage_binding(target)?.for_uri(&uri)?;
                Ok(Self::Embedded {
                    uri: binding.uri().to_owned(),
                    actor,
                    binding: Box::new(binding),
                    base: target.base.clone(),
                })
            }
            TargetBinding::Server { endpoint, auth, .. } => {
                // A served write's actor is the one its credential resolves
                // to. `--as` cannot set it: it is sent as an assertion, and
                // the server refuses the request when the credential resolves
                // to another actor. `operator.actor` names the direct actor
                // and is not asserted against servers.
                let graph =
                    crate::scope::graph_selection(target, graph)?.expect("server graph selection");
                let base_url = remote_url(endpoint, &["graphs", graph], &[])?;
                let token =
                    crate::targets::resolve_server_token_for(input, auth, endpoint, &base_url)?;
                Ok(Self::Remote {
                    http: Box::new(
                        GraphHttpClient::server_target(input, target)?.with_expected_actor(actor),
                    ),
                    base_url,
                    token,
                    response_limit: None,
                    catalogue: is_catalogue_scope(Some(graph)),
                })
            }
            TargetBinding::Managed(binding) => {
                let graph =
                    crate::scope::graph_selection(target, graph)?.expect("managed graph selection");
                Ok(crate::managed::data::resource(binding, Some(graph)).await?)
            }
        }
    }

    pub(crate) fn storage_binding(&self) -> Option<&CapturedStorageBinding> {
        match self {
            Self::Embedded { binding, .. } => Some(binding),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn embedded_test(uri: String, actor: Option<String>) -> Self {
        let binding =
            CapturedStorageBinding::capture(&uri, &omnigraph::storage::StorageDestination::Local)
                .unwrap();
        Self::Embedded {
            uri,
            actor,
            binding: Box::new(binding),
            base: None,
        }
    }

    /// The graph URI (local path / remote base URL) this client addresses.
    pub(crate) fn uri(&self) -> &str {
        match self {
            GraphClient::Embedded { uri, .. } => uri,
            GraphClient::Remote { base_url, .. } => base_url,
            GraphClient::Catalogue => omnigraph::catalogue::CATALOGUE_SCOPE,
        }
    }

    pub(crate) fn is_catalogue(&self) -> bool {
        matches!(
            self,
            Self::Catalogue
                | Self::Remote {
                    catalogue: true,
                    ..
                }
        )
    }

    /// The catalogue scope under the environment's defaults and the `--set`
    /// values, the one session the embedded CLI is.
    fn catalogue_scope(
        settings: &[(SettingId, SettingValue)],
    ) -> Result<omnigraph::catalogue::CatalogueScope> {
        let (defaults, _) = omnigraph::settings::from_env()?;
        let mut scope = omnigraph::catalogue::CatalogueScope::new(defaults)?;
        for (id, value) in settings {
            scope.set(*id, value)?;
        }
        Ok(scope)
    }

    pub(crate) fn is_remote(&self) -> bool {
        matches!(self, GraphClient::Remote { .. })
    }

    /// Writable verbs alone acquire durable cluster admission. A cluster
    /// graph's applied policy is installed on the handle, and the declared
    /// actor rides the `_as` APIs into it.
    async fn open_write(
        binding: &CapturedStorageBinding,
        base: Option<&str>,
        stderr: &mut dyn Write,
    ) -> Result<Session> {
        Self::open_write_session(binding, base, &[], stderr).await
    }

    /// Read dispatch uses no writable opener or retained writer admission.
    /// Settings are still checked before storage access, as for write dispatch.
    pub(crate) async fn open_read_session(
        uri: &str,
        binding: &CapturedStorageBinding,
        base: Option<&str>,
        settings: &[(SettingId, SettingValue)],
    ) -> Result<Session> {
        Self::open_read_session_with_external_blob_policy(uri, binding, base, settings, None).await
    }

    /// An embedded read session, with `external_blob_policy` installed on
    /// its fresh handle when given: `explain load csv "file://…"` probes its
    /// source under the same base a direct load installs, and refuses the
    /// same base over the storage root that holds the graph.
    async fn open_read_session_with_external_blob_policy(
        _uri: &str,
        binding: &CapturedStorageBinding,
        base: Option<&str>,
        settings: &[(SettingId, SettingValue)],
        external_blob_policy: Option<omnigraph::ExternalBlobPolicy>,
    ) -> Result<Session> {
        let (defaults, sources) = omnigraph::settings::from_env()?;
        if let Some(policy) = &external_blob_policy {
            crate::admission::refuse_source_over_holding_root(binding, policy).await?;
        }
        let db = crate::admission::open_read_only_with_binding(binding, base, None).await?;
        let db = match external_blob_policy {
            Some(policy) => db.with_external_blob_policy(policy)?,
            None => db,
        };
        let mut session = Arc::new(db).session(defaults, sources);
        for (id, value) in settings {
            session.set(*id, value, Source::Request)?;
        }
        Ok(session)
    }

    /// The embedded CLI is the process (the Session settings RFC): one session over the
    /// environment's defaults and the `--set` values, every setting accepted;
    /// the source's own `set` lines apply per call, on top.
    async fn open_write_session(
        binding: &CapturedStorageBinding,
        base: Option<&str>,
        settings: &[(SettingId, SettingValue)],
        stderr: &mut dyn Write,
    ) -> Result<Session> {
        Self::open_write_session_with_external_blob_policy(binding, base, settings, None, stderr)
            .await
    }

    /// An embedded write session, with `external_blob_policy` installed on
    /// its fresh handle when given: the one way a CLI run admits a source
    /// outside the graph (a `load csv "file://…"` statement run directly).
    async fn open_write_session_with_external_blob_policy(
        binding: &CapturedStorageBinding,
        base: Option<&str>,
        settings: &[(SettingId, SettingValue)],
        external_blob_policy: Option<omnigraph::ExternalBlobPolicy>,
        stderr: &mut dyn Write,
    ) -> Result<Session> {
        let (defaults, sources) = omnigraph::settings::from_env()?;
        let storage = crate::admission::embedded_storage(binding, base);
        let db =
            crate::admission::open_writable(binding, storage, external_blob_policy, stderr).await?;
        let mut session = Arc::new(db).session(defaults, sources);
        for (id, value) in settings {
            session.set(*id, value, Source::Request)?;
        }
        Ok(session)
    }

    /// The request's `settings` field for the `--set` values. A `process`
    /// setting is refused here, before anything is sent: the typed field
    /// cannot carry it.
    fn remote_settings(settings: &[(SettingId, SettingValue)]) -> Result<Option<SettingsRequest>> {
        if settings.is_empty() {
            return Ok(None);
        }
        let mut given = SessionSettings::default();
        let mut request = SettingsRequest::default();
        for (id, value) in settings {
            id.refuse_from_request()?;
            given.set(*id, value)?;
            match id {
                SettingId::Engine => request.engine = Some(given.engine()),
                SettingId::MergeLineage => request.merge_lineage = Some(given.merge_lineage()),
                SettingId::ChangeLineage => request.change_lineage = Some(given.change_lineage()),
                SettingId::AnnNprobes => {
                    request.ann_nprobes = Some(given.get(SettingId::AnnNprobes).parse()?)
                }
                SettingId::TraversalWorkLimit => {
                    request.traversal_work_limit =
                        Some(given.get(SettingId::TraversalWorkLimit).parse()?)
                }
                SettingId::WriteMaxBytes => {
                    request.write_max_bytes = Some(given.get(SettingId::WriteMaxBytes).parse()?)
                }
                SettingId::LoadSourceMaxBytes => {
                    request.load_source_max_bytes =
                        Some(given.get(SettingId::LoadSourceMaxBytes).parse()?)
                }
                SettingId::QueryMemoryBytes => {
                    request.query_memory_bytes =
                        Some(given.get(SettingId::QueryMemoryBytes).parse()?)
                }
                SettingId::HistoryReleaseBytes => {
                    request.history_release_bytes =
                        Some(given.get(SettingId::HistoryReleaseBytes).parse()?)
                }
                SettingId::RrfPlan
                | SettingId::StageWriteConcurrency
                | SettingId::ExplainDumpDir => {
                    bail!(
                        "setting `{}` has request scope but no request field; add it to \
                         `SettingsRequest`",
                        id.name()
                    )
                }
            }
        }
        Ok(Some(request))
    }

    /// The `set=<name>=<value>` query parameters of a remote change surface,
    /// under the same scope rule as `remote_settings`.
    fn set_query_values(settings: &[(SettingId, SettingValue)]) -> Result<Vec<String>> {
        settings
            .iter()
            .map(|(id, value)| {
                id.refuse_from_request()?;
                Ok(format!("{}={value}", id.name()))
            })
            .collect()
    }

    /// Apply the source's `set` and `reset` lines to `session`, for the
    /// statements the engine does not parse itself (`branch merge`, `show`).
    fn apply_prefix(session: &mut Session, source: &str) -> Result<()> {
        let prefixed = session.with_prefix(&parse_query(source)?.settings)?;
        *session = prefixed;
        Ok(())
    }

    pub(crate) async fn branch_list(&self) -> Result<BranchListOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(base_url, &["branches"], &[])?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let session = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let mut branches = session.branch_list().await?;
                branches.sort();
                Ok(BranchListOutput {
                    branches,
                    details: None,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("branch list")),
        }
    }

    /// [`Self::branch_list`] with each readable branch's details
    /// (`GET /branches?detailed=true`).
    pub(crate) async fn branch_list_detailed(&self) -> Result<BranchListOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(base_url, &["branches"], &[("detailed", "true")])?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let session = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let listing = session.branch_list_detailed(&mut |_| true).await?;
                Ok(branch_list_output(&listing))
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("branch list")),
        }
    }

    pub(crate) async fn snapshot(&self, branch: &str) -> Result<SnapshotOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(base_url, &["snapshot"], &[("branch", branch)])?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let snapshot = db.snapshot_of(ReadTarget::branch(branch)).await?;
                let internal_schema_version = db.internal_schema_version_at(&snapshot).await?;
                snapshot_payload(branch, &snapshot, internal_schema_version)
                    .map_err(|error| eyre!(error))
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("snapshot")),
        }
    }

    /// `index status`: the state of every declared index of `branch`, read
    /// from one pinned snapshot. Both arms return the route's body: the remote
    /// arm as the server sent it, the embedded arm built by the constructor the
    /// route uses.
    pub(crate) async fn index_status(
        &self,
        branch: &str,
    ) -> Result<omnigraph_api_types::IndexStatusReportOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(base_url, &["index-status"], &[("branch", branch)])?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let report = db.index_status(branch, None).await?;
                Ok(omnigraph_api_types::index_status_report_output(&report))
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("index status")),
        }
    }

    pub(crate) async fn schema_source(&self) -> Result<SchemaOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(base_url, &["schema"], &[])?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                Ok(SchemaOutput {
                    schema_source: db.schema_source().to_string(),
                    system_columns: db.catalog().system_columns.into(),
                    catalogue_source: omnigraph_compiler::catalogue_declarations(),
                })
            }
            GraphClient::Catalogue => {
                let scope = Self::catalogue_scope(&[])?;
                Ok(SchemaOutput {
                    schema_source: String::new(),
                    system_columns: scope.catalog().system_columns.into(),
                    catalogue_source: scope.schema_source(),
                })
            }
        }
    }

    /// The served graph's current authority, evaluated by its server.
    pub(crate) async fn access(
        &self,
        branch: Option<&str>,
        target_branch: Option<&str>,
    ) -> Result<AccessOutput> {
        let Self::Remote {
            http,
            base_url,
            token,
            response_limit,
            ..
        } = self
        else {
            bail!("remote access introspection requires a served graph");
        };
        let mut query = Vec::new();
        if let Some(branch) = branch {
            query.push(("branch", branch));
        }
        if let Some(target_branch) = target_branch {
            query.push(("target_branch", target_branch));
        }
        remote_json_bounded(
            http,
            Method::GET,
            remote_url(base_url, &["access"], &query)?,
            None,
            token.as_deref(),
            None,
            *response_limit,
        )
        .await
    }

    /// A served graph's stored-query catalog, the body of `GET …/queries`.
    /// A direct root reads its registry from the applied cluster state
    /// instead, so only a server or managed target reaches this.
    pub(crate) async fn list_queries(&self) -> Result<QueriesCatalogOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(base_url, &["queries"], &[])?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded { .. } => {
                bail!("a direct graph has no stored queries; list them from its cluster root")
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("queries list")),
        }
    }

    pub(crate) async fn list_commits(&self, branch: Option<&str>) -> Result<CommitListOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let url = match branch {
                    Some(branch) => remote_url(base_url, &["commits"], &[("branch", branch)])?,
                    None => remote_url(base_url, &["commits"], &[])?,
                };
                remote_json_bounded(
                    http,
                    Method::GET,
                    url,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let commits = db
                    .list_commits(branch)
                    .await?
                    .iter()
                    .map(commit_output)
                    .collect::<Vec<_>>();
                Ok(CommitListOutput {
                    commits,
                    head_commit_id: None,
                    next_page_token: None,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("list commits")),
        }
    }

    /// `commit list --limit`/`--page-token`: one page of the branch's history
    /// (`None` = main), `GET /commits?limit=&page_token=` or the engine's
    /// paged listing.
    pub(crate) async fn list_commits_page(
        &self,
        branch: Option<&str>,
        page_token: Option<&str>,
        limit: Option<usize>,
    ) -> Result<CommitListOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let limit_value = limit.map(|limit| limit.to_string());
                let mut query = Vec::new();
                if let Some(branch) = branch {
                    query.push(("branch", branch));
                }
                if let Some(page_token) = page_token {
                    query.push(("page_token", page_token));
                }
                if let Some(limit) = limit_value.as_deref() {
                    query.push(("limit", limit));
                }
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(base_url, &["commits"], &query)?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let page = db.list_commits_page(branch, page_token, limit).await?;
                Ok(CommitListOutput {
                    commits: page.commits.iter().map(commit_output).collect(),
                    head_commit_id: Some(page.head_commit_id),
                    next_page_token: page.next_page_token,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("list commits")),
        }
    }

    /// `commit list --unpublished`: the proposals whose recorded target is
    /// `branch` (`None` = main), `GET /commits?listing=unpublished` or the
    /// engine's listing.
    pub(crate) async fn list_unpublished_commits(
        &self,
        branch: Option<&str>,
    ) -> Result<CommitListOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let url = match branch {
                    Some(branch) => remote_url(
                        base_url,
                        &["commits"],
                        &[("branch", branch), ("listing", "unpublished")],
                    )?,
                    None => remote_url(base_url, &["commits"], &[("listing", "unpublished")])?,
                };
                remote_json_bounded(
                    http,
                    Method::GET,
                    url,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let commits = db
                    .list_unpublished_commits(branch)
                    .await?
                    .iter()
                    .map(commit_output)
                    .collect::<Vec<_>>();
                Ok(CommitListOutput {
                    commits,
                    head_commit_id: None,
                    next_page_token: None,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("list unpublished commits")),
        }
    }

    /// `commit list --unattached`: the live unattached snapshots whose
    /// recorded target is `branch` (`None` = main),
    /// `GET /commits?listing=unattached` or the engine's listing.
    pub(crate) async fn list_unattached_commits(
        &self,
        branch: Option<&str>,
    ) -> Result<CommitListOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let url = match branch {
                    Some(branch) => remote_url(
                        base_url,
                        &["commits"],
                        &[("branch", branch), ("listing", "unattached")],
                    )?,
                    None => remote_url(base_url, &["commits"], &[("listing", "unattached")])?,
                };
                remote_json_bounded(
                    http,
                    Method::GET,
                    url,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let commits = db
                    .list_unattached_commits(branch)
                    .await?
                    .iter()
                    .map(commit_output)
                    .collect::<Vec<_>>();
                Ok(CommitListOutput {
                    commits,
                    head_commit_id: None,
                    next_page_token: None,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("list unattached commits")),
        }
    }

    pub(crate) async fn get_commit(&self, commit_id: &str) -> Result<CommitOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(base_url, &["commits", commit_id], &[])?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let session = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                Ok(commit_output(&session.get_commit(commit_id).await?))
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("get commit")),
        }
    }

    /// Fetch one bounded page of a commit's entity diff. Auto-pagination is
    /// deliberately owned by the command output loop, which emits each page
    /// before fetching the next one instead of rebuilding an unbounded result.
    pub(crate) async fn commit_changes_page(
        &self,
        commit_id: &str,
        page_token: Option<&str>,
        limits: ChangePageLimits,
        filter: &ChangeFilterArgs<'_>,
        settings: &[(SettingId, SettingValue)],
    ) -> Result<crate::output::Received<CommitChangesOutput>> {
        let limit = limits.limit;
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let limit_value = limit.map(|limit| limit.to_string());
                let set_values = Self::set_query_values(settings)?;
                let mut query = Vec::new();
                if let Some(page_token) = page_token {
                    query.push(("page_token", page_token));
                }
                if let Some(limit) = limit_value.as_deref() {
                    query.push(("limit", limit));
                }
                let filter_pairs = filter.query_pairs();
                query.extend(
                    filter_pairs
                        .iter()
                        .map(|(name, value)| (*name, value.as_str())),
                );
                query.extend(set_values.iter().map(|value| ("set", value.as_str())));
                crate::output::receive(
                    http,
                    remote_url(base_url, &["commits", commit_id, "changes"], &query)?,
                    token.as_deref(),
                    *response_limit,
                    limits.max_spool_bytes,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let session =
                    Self::open_read_session(uri, binding, base.as_deref(), settings).await?;
                let scope = change_scope(filter.kinds, filter.types, filter.ops);
                let page = session
                    .db()
                    .prepare_commit_changes(
                        commit_id,
                        &scope,
                        page_token,
                        limit,
                        None,
                        session.settings().change_lineage(),
                    )
                    .await?;
                if !page.has_deferred_images() {
                    let output = page.collect().await?;
                    return Ok(commit_changes_output(&output).into());
                }
                crate::output::receive_embedded(limits.max_spool_bytes, |tx| {
                    omnigraph_api_types::write_commit_changes(page, move |chunk| {
                        crate::output::send_chunk(tx.clone(), chunk)
                    })
                })
                .await
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("commit changes page")),
        }
    }

    /// Fetch one bounded page of a captured feed poll. The caller continues
    /// with `next_page_token`; this method never aggregates pages in memory.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn poll_changes_page(
        &self,
        branch: Option<&str>,
        cursor: Option<&str>,
        start: Option<&str>,
        page_token: Option<&str>,
        limits: ChangePageLimits,
        filter: &ChangeFilterArgs<'_>,
        settings: &[(SettingId, SettingValue)],
    ) -> Result<crate::output::Received<ChangeFeedOutput>> {
        let limit = limits.limit;
        // A page token continues one poll and supersedes the start position.
        let (cursor, start) = if page_token.is_some() {
            (None, None)
        } else {
            (cursor, start)
        };
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let limit_value = limit.map(|limit| limit.to_string());
                let set_values = Self::set_query_values(settings)?;
                let mut query = Vec::new();
                if let Some(branch) = branch {
                    query.push(("branch", branch));
                }
                if let Some(cursor) = cursor {
                    query.push(("cursor", cursor));
                }
                if let Some(start) = start {
                    query.push(("start", start));
                }
                if let Some(page_token) = page_token {
                    query.push(("page_token", page_token));
                }
                if let Some(limit) = limit_value.as_deref() {
                    query.push(("limit", limit));
                }
                let filter_pairs = filter.query_pairs();
                query.extend(
                    filter_pairs
                        .iter()
                        .map(|(name, value)| (*name, value.as_str())),
                );
                query.extend(set_values.iter().map(|value| ("set", value.as_str())));
                crate::output::receive(
                    http,
                    remote_url(base_url, &["changes"], &query)?,
                    token.as_deref(),
                    *response_limit,
                    limits.max_spool_bytes,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let session =
                    Self::open_read_session(uri, binding, base.as_deref(), settings).await?;
                let position = if let Some(token) = page_token {
                    omnigraph::changes::ChangeFeedPosition::PageToken(token.to_string())
                } else if let Some(cursor) = cursor {
                    omnigraph::changes::ChangeFeedPosition::Cursor(cursor.to_string())
                } else {
                    omnigraph::changes::ChangeFeedPosition::Start(parse_change_feed_start(
                        start.unwrap_or("now"),
                    )?)
                };
                let page = session
                    .db()
                    .prepare_change_feed(
                        omnigraph::changes::ChangeFeedRequest {
                            branch: branch.map(str::to_string),
                            position,
                            scope: change_scope(filter.kinds, filter.types, filter.ops),
                            max_changes: limit,
                            max_bytes: None,
                            max_commits: None,
                        },
                        &mut |_| true,
                        session.settings().change_lineage(),
                    )
                    .await?;
                if !page.has_deferred_images() {
                    let output = page.collect().await?;
                    return Ok(change_feed_output(&output).into());
                }
                crate::output::receive_embedded(limits.max_spool_bytes, |tx| {
                    omnigraph_api_types::write_change_feed(page, move |chunk| {
                        crate::output::send_chunk(tx.clone(), chunk)
                    })
                })
                .await
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("poll changes page")),
        }
    }

    /// Capture a change baseline: stream the snapshot records into `writer`
    /// and return the terminal handshake. The terminal record itself is NOT
    /// written to `writer` — a stream that ends without one is an error, so a
    /// usable cursor never outlives a broken snapshot.
    pub(crate) async fn change_baseline<W: Write>(
        &self,
        branch: Option<&str>,
        filter: &ChangeFilterArgs<'_>,
        writer: &mut W,
    ) -> Result<ChangeBaselineOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let request = apply_bearer_token(
                    http.request(
                        Method::POST,
                        remote_url(base_url, &["changes", "baseline"], &[])?,
                    )?,
                    token.as_deref(),
                )
                .json(&ChangeBaselineRequest {
                    branch: branch.map(str::to_string),
                    kind: filter.kinds.to_vec(),
                    r#type: filter.types.to_vec(),
                    op: filter.ops.to_vec(),
                });
                let mut response = http.send(request).await?;
                let status = response.status();
                if !status.is_success() {
                    // Share structured status/backoff handling with JSON responses.
                    return remote_response_json_bounded(
                        response,
                        token.as_deref(),
                        *response_limit,
                    )
                    .await;
                }
                // Hold back the most recent complete line while streaming: at
                // EOF it must be the terminal handshake record. Everything
                // before it is snapshot data.
                let mut pending: Vec<u8> = Vec::new();
                let mut held: Option<Vec<u8>> = None;
                while let Some(chunk) = response.chunk().await? {
                    pending.extend_from_slice(&chunk);
                    while let Some(newline) = pending.iter().position(|byte| *byte == b'\n') {
                        let mut line: Vec<u8> = pending.drain(..=newline).collect();
                        line.pop();
                        if let Some(previous) = held.replace(line) {
                            writer.write_all(&previous)?;
                            writer.write_all(b"\n")?;
                        }
                    }
                }
                writer.flush()?;
                if !pending.is_empty() {
                    bail!("baseline stream ended mid-record — no usable cursor");
                }
                let terminal =
                    held.ok_or_else(|| eyre!("baseline stream carried no terminal record"))?;
                let record: ChangeBaselineRecord =
                    serde_json::from_slice(&terminal).map_err(|_| {
                        eyre!("baseline stream ended without a terminal record — no usable cursor")
                    })?;
                Ok(record.baseline)
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let scope = change_scope(filter.kinds, filter.types, filter.ops);
                let baseline = db
                    .capture_change_baseline(branch.unwrap_or("main"), &scope, writer)
                    .await?;
                writer.flush()?;
                Ok(change_baseline_output(&baseline))
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("change baseline")),
        }
    }

    /// `load` — bulk-load `data` (a file path) onto `branch`, forking from
    /// `from` if missing. Both arms return the load route's body: the remote
    /// arm as the server sent it, the embedded arm built from the engine
    /// receipt by the constructor the route uses, attributed to this
    /// process's actor.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn load(
        &self,
        branch: &str,
        from: Option<&str>,
        data: &str,
        mode: LoadMode,
        settings: &[(SettingId, SettingValue)],
        stderr: &mut dyn Write,
    ) -> Result<LoadReportOutput> {
        self.load_with_options(
            branch,
            from,
            data,
            mode,
            settings,
            LoadRequestOptions::default(),
            stderr,
        )
        .await
    }

    /// [`Self::load`] under `options`: a dry run (`check`) and/or `skip` of
    /// record-level faults, reported in the same envelope.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn load_with_options(
        &self,
        branch: &str,
        from: Option<&str>,
        data: &str,
        mode: LoadMode,
        settings: &[(SettingId, SettingValue)],
        options: LoadRequestOptions,
        stderr: &mut dyn Write,
    ) -> Result<LoadReportOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                if !settings.is_empty() {
                    bail!("{}", SETTINGS_AT_SERVED_LOAD);
                }
                let data = read_remote_load_data(data)?;
                let mut query = vec![("branch", branch), ("mode", mode.as_str())];
                if let Some(from) = from {
                    query.push(("from", from));
                }
                let max_rejected = options.skip_max.map(|max| max.to_string());
                if let Some(max) = &max_rejected {
                    query.push(("on_error", "skip"));
                    query.push(("max_rejected", max));
                }
                // A server can ignore an unknown query parameter and publish.
                // A check must never target a route that can write.
                let path: &[&str] = if options.check {
                    &["load", "ndjson", "check"]
                } else {
                    &["load", "ndjson"]
                };
                let request = load_request(
                    apply_bearer_token(
                        http.request_within(
                            Method::POST,
                            remote_url(base_url, path, &query)?,
                            RequestDeadline::Data,
                        )?,
                        token.as_deref(),
                    ),
                    data,
                );
                let report = send_load(http, request, token.as_deref(), *response_limit).await?;
                if options.check
                    && (report.status != LoadStatus::Checked
                        || report.commit.is_some()
                        || report.branch_created
                        || report.indexes_not_current.is_some()
                        || report.index_check_error.is_some()
                        || report.branch != branch
                        || report.base_branch.as_deref() != from
                        || report.mode != mode)
                {
                    return Err(ContradictoryReply::report(
                        "invalid load check response. Effects are unknown. Check branch history before retrying.",
                    ));
                }
                Ok(report)
            }
            GraphClient::Embedded {
                uri: _,
                actor,
                binding,
                base,
            } => {
                refuse_noncanonical_branches([Some(branch), from])?;
                // The effective `load_source_max_bytes` (environment, then
                // `--set`) refuses an oversized file from its metadata, and
                // the file is read, before storage is opened or claimed.
                let mut effective = omnigraph::settings::from_env()?.0;
                for (id, value) in settings {
                    effective.set(*id, value)?;
                }
                let data = match omnigraph::loader::read_load_source_file(
                    data,
                    effective.load_source_max_bytes(),
                ) {
                    Ok(data) => data,
                    Err(omnigraph::error::OmniError::Io(error)) => return Err(error.into()),
                    Err(error) => return Err(error).engine_write(),
                };
                let session =
                    Self::open_write_session(binding, base.as_deref(), settings, stderr).await?;
                // A check writes nothing, so it claims nothing.
                if !options.check {
                    crate::admission::claim_for_load(&session, branch, from, actor.as_deref())
                        .await?;
                }
                // A missing branch is forked first, which publishes on its
                // own; the engine marks a later refusal as following it.
                let engine_options = omnigraph::loader::LoadOptions {
                    check: options.check,
                    on_error: match options.skip_max {
                        Some(max_rejected) => omnigraph::loader::OnError::Skip { max_rejected },
                        None => omnigraph::loader::OnError::Fail,
                    },
                };
                let outcome = session
                    .load_graph_batch_with_options_as(
                        branch,
                        from,
                        &data,
                        mode,
                        actor.as_deref(),
                        engine_options,
                    )
                    .await
                    .engine_write()?;
                Ok(omnigraph_api_types::load_report(
                    None,
                    &outcome,
                    &session.catalog(),
                    mode,
                    actor.clone(),
                ))
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("load")),
        }
    }

    /// Run a mutation against `branch`.
    ///
    /// `expected_head` is the `--if-commit` compare-and-swap precondition:
    /// the write runs only if the branch head commit still equals it. A
    /// mismatch preserves typed precondition details on both transports.
    /// The command boundary reserves exit 4 for verified refusals, served or
    /// embedded, without earlier whole-command effects.
    ///
    /// A `--set` value travels in the `settings` field of `POST /mutate`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn mutate(
        &self,
        branch: Option<&str>,
        from: Option<&str>,
        query_source: &str,
        query_name: Option<&str>,
        params_json: Option<&Value>,
        expected_head: Option<&str>,
        settings: &[(SettingId, SettingValue)],
        stderr: &mut dyn Write,
    ) -> Result<ChangeOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let route: &[&str] = if expected_head.is_some() {
                    &["mutate", "if-graph-commit"]
                } else {
                    &["mutate"]
                };
                let url = remote_url(base_url, route, &[])?;
                let body = serde_json::to_value(ChangeRequest {
                    query: query_source.to_string(),
                    name: query_name.map(ToOwned::to_owned),
                    params: params_json.cloned(),
                    branch: branch.map(str::to_string),
                    from: from.map(str::to_string),
                    settings: Self::remote_settings(settings)?,
                })?;
                remote_json_bounded(
                    http,
                    Method::POST,
                    url,
                    Some(body),
                    token.as_deref(),
                    expected_head,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri: _,
                actor,
                binding,
                base,
            } => {
                let (selected_name, query_params) =
                    select_named_query(parse_query(query_source)?, query_name)?;
                let params = query_params_from_json(&query_params, params_json)?;
                refuse_noncanonical_branches([branch, from])?;
                if crate::admission::explicit_claim() {
                    let decl = omnigraph_compiler::find_named_query(query_source, &selected_name)?;
                    crate::admission::require_publishing(
                        !decl.mutations.is_empty()
                            && matches!(
                                decl.write_mode,
                                omnigraph_compiler::query::ast::MutationWriteMode::Publish
                            ),
                    )?;
                }
                let hints_base = from.is_none()
                    && omnigraph_compiler::find_named_query(query_source, &selected_name)
                        .is_ok_and(|decl| {
                            !decl.mutations.is_empty()
                                && decl.write_mode
                                    == omnigraph_compiler::query::ast::MutationWriteMode::Publish
                        });
                let session =
                    Self::open_write_session(binding, base.as_deref(), settings, stderr).await?;
                let actor = actor.as_deref();
                if let Err(refusal) = crate::admission::claim_for_mutation(
                    &session,
                    branch.unwrap_or("main"),
                    from,
                    actor,
                )
                .await
                {
                    let missing = refusal
                        .downcast_ref::<EngineWriteError>()
                        .and_then(|error| error.0.missing_branch());
                    if hints_base && let Some(missing) = missing {
                        hint_base_for_missing_branch(stderr, missing);
                    }
                    return Err(refusal);
                }
                let outcome = match from {
                    Some(base) => {
                        session
                            .mutate_as_with_base_receipt(
                                branch,
                                base,
                                query_source,
                                &selected_name,
                                &params,
                                actor,
                                expected_head,
                            )
                            .await
                    }
                    None => {
                        session
                            .mutate_as_with_optional_branch_receipt(
                                branch,
                                query_source,
                                &selected_name,
                                &params,
                                actor,
                                expected_head,
                            )
                            .await
                    }
                };
                if hints_base
                    && let Err(error) = &outcome
                    && let Some(missing) = error.missing_branch()
                {
                    hint_base_for_missing_branch(stderr, missing);
                }
                let receipt = outcome.map_err(embedded_mutation_error)?;
                Ok(ChangeOutput {
                    branch: receipt.branch,
                    query_name: selected_name,
                    affected_nodes: receipt.result.affected_nodes,
                    affected_edges: receipt.result.affected_edges,
                    actor_id: actor.map(String::from),
                    commit: receipt.commit.as_ref().map(commit_output),
                    base_branch: Some(receipt.base_branch),
                    branch_created: Some(receipt.branch_created),
                    outcome: None,
                    executed: None,
                    indexes_not_current: None,
                    index_check_error: None,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("mutate")),
        }
    }

    /// A control write statement (`branch create`, `branch delete`, `branch
    /// merge`) from `-e`/`--query`: `POST /mutate` with the source alone, or
    /// the engine call the matching `branch` verb makes, answered as the
    /// server answers it (`branch` received the effect, both counts `0`,
    /// `commit` the merge's own publication). The `--set`
    /// values and the source's `set` lines reach the merge, the one control
    /// write that consults a setting.
    pub(crate) async fn branch_write_statement(
        &self,
        query_source: &str,
        write: BranchWrite,
        settings: &[(SettingId, SettingValue)],
        stderr: &mut dyn Write,
    ) -> Result<ChangeOutput> {
        crate::admission::require_publishing(!matches!(
            write,
            BranchWrite::Merge {
                as_commit: true,
                ..
            }
        ))?;
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let mut request = branch_statement_change_request(query_source);
                request.settings = Self::remote_settings(settings)?;
                let output: ChangeOutput = remote_json_bounded_within(
                    http,
                    Method::POST,
                    remote_url(base_url, &["mutate"], &[])?,
                    Some(serde_json::to_value(request)?),
                    token.as_deref(),
                    None,
                    *response_limit,
                    branch_write_deadline(&write),
                )
                .await?;
                if let BranchWrite::Merge {
                    source,
                    into,
                    as_commit,
                } = &write
                {
                    let target = into.as_deref().unwrap_or("main");
                    let Some(BranchOutcomeOutput::Merged {
                        source: actual_source,
                        target: actual_target,
                        merge,
                    }) = &output.outcome
                    else {
                        return Err(ContradictoryReply::report(
                            "invalid merge response: missing merge outcome; effects are unknown; reconcile before retrying",
                        ));
                    };
                    if actual_source != source || actual_target != target || output.branch != target
                    {
                        return Err(ContradictoryReply::report(
                            "invalid merge response: source or target differs from the request; effects are unknown; reconcile before retrying",
                        ));
                    }
                    validate_merge_receipt(
                        *merge,
                        output.commit.as_ref(),
                        target,
                        output.actor_id.as_deref(),
                    )?;
                    if output
                        .commit
                        .as_ref()
                        .is_some_and(|commit| commit.published == *as_commit)
                    {
                        return Err(ContradictoryReply::report(
                            "invalid merge response: the commit's publication state contradicts the request; effects are unknown; reconcile before retrying",
                        ));
                    }
                }
                Ok(output)
            }
            GraphClient::Embedded {
                uri: _,
                actor,
                binding,
                base,
            } => {
                let query_name = write.statement_name().to_string();
                let (branch, commit, outcome) = match write {
                    BranchWrite::Create { name, from } => {
                        let start = match from {
                            Some(BranchCreateFrom::Commit(commit)) => {
                                ReadTarget::snapshot(SnapshotId::new(commit))
                            }
                            Some(BranchCreateFrom::Branch(branch)) => ReadTarget::branch(branch),
                            None => ReadTarget::branch("main"),
                        };
                        let created = self.branch_create(start, &name, stderr).await?;
                        (
                            name.clone(),
                            None,
                            BranchOutcomeOutput::Created {
                                from: created.from,
                                name,
                                from_commit_id: created.from_commit_id,
                            },
                        )
                    }
                    BranchWrite::Delete { name } => {
                        self.branch_delete(&name, stderr).await?;
                        (name.clone(), None, BranchOutcomeOutput::Deleted { name })
                    }
                    BranchWrite::Merge {
                        source,
                        into,
                        as_commit,
                    } => {
                        let target = into.unwrap_or_else(|| "main".to_string());
                        let mut session =
                            Self::open_write_session(binding, base.as_deref(), settings, stderr)
                                .await?;
                        Self::apply_prefix(&mut session, query_source)?;
                        crate::admission::claim_for_write(&session, &target, actor.as_deref())
                            .await?;
                        let result = session
                            .branch_merge_as_with_options(
                                &source,
                                &target,
                                actor.as_deref(),
                                as_commit,
                            )
                            .await
                            .engine_write()?;
                        let commit = result.commit.as_ref().map(commit_output);
                        (
                            target.clone(),
                            commit,
                            BranchOutcomeOutput::Merged {
                                source,
                                target,
                                merge: result.outcome.into(),
                            },
                        )
                    }
                };
                Ok(ChangeOutput {
                    branch,
                    query_name,
                    affected_nodes: 0,
                    affected_edges: 0,
                    actor_id: actor.clone(),
                    commit,
                    base_branch: None,
                    branch_created: None,
                    outcome: Some(outcome),
                    executed: None,
                    indexes_not_current: None,
                    index_check_error: None,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("branch write statement")),
        }
    }

    /// A commit statement (`commit publish`, `commit drop`) from `-e`/`--query`:
    /// `POST /mutate` with the source alone, or the engine call, answered as
    /// the server answers it (`branch` is the proposal's recorded target, both
    /// counts `0`, `commit` the published commit or null after a drop).
    pub(crate) async fn commit_write_statement(
        &self,
        query_source: &str,
        write: CommitWrite,
        settings: &[(SettingId, SettingValue)],
        stderr: &mut dyn Write,
    ) -> Result<ChangeOutput> {
        crate::admission::require_publishing(!matches!(write, CommitWrite::Drop { .. }))?;
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let mut request = branch_statement_change_request(query_source);
                request.settings = Self::remote_settings(settings)?;
                let output: ChangeOutput = remote_json_bounded(
                    http,
                    Method::POST,
                    remote_url(base_url, &["mutate"], &[])?,
                    Some(serde_json::to_value(request)?),
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await?;
                let answered = match (&write, &output.outcome, &output.commit) {
                    (
                        CommitWrite::Publish { graph_commit_id },
                        Some(BranchOutcomeOutput::Published),
                        Some(commit),
                    ) => commit.published && commit.graph_commit_id == *graph_commit_id,
                    (
                        CommitWrite::Drop { graph_commit_id },
                        Some(BranchOutcomeOutput::Dropped {
                            graph_commit_id: dropped,
                        }),
                        None,
                    ) => dropped == graph_commit_id,
                    _ => false,
                };
                if !answered {
                    return Err(ContradictoryReply::report(format!(
                        "invalid `{}` response: the outcome does not describe the requested commit; effects are unknown; reconcile before retrying",
                        write.statement_name()
                    )));
                }
                Ok(output)
            }
            GraphClient::Embedded {
                uri: _,
                actor,
                binding,
                base,
            } => {
                let query_name = write.statement_name().to_string();
                let mut session =
                    Self::open_write_session(binding, base.as_deref(), settings, stderr).await?;
                Self::apply_prefix(&mut session, query_source)?;
                let target = session
                    .get_commit(write.graph_commit_id())
                    .await
                    .engine_write()?
                    .graph_branch
                    .unwrap_or_else(|| "main".to_string());
                let (commit, outcome) = match write {
                    CommitWrite::Publish { graph_commit_id } => {
                        crate::admission::claim_for_write(&session, &target, actor.as_deref())
                            .await?;
                        let published = session
                            .publish_commit_as(&graph_commit_id, actor.as_deref())
                            .await
                            .engine_write()?;
                        (
                            Some(commit_output(&published)),
                            BranchOutcomeOutput::Published,
                        )
                    }
                    CommitWrite::Drop { graph_commit_id } => {
                        session
                            .drop_commit_as(&graph_commit_id, actor.as_deref())
                            .await
                            .engine_write()?;
                        (None, BranchOutcomeOutput::Dropped { graph_commit_id })
                    }
                };
                Ok(ChangeOutput {
                    branch: target,
                    query_name,
                    affected_nodes: 0,
                    affected_edges: 0,
                    actor_id: actor.clone(),
                    commit,
                    base_branch: None,
                    branch_created: None,
                    outcome: Some(outcome),
                    executed: None,
                    indexes_not_current: None,
                    index_check_error: None,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("commit write statement")),
        }
    }

    /// A `load csv` statement from `-e`/`--query`: `POST /mutate` with the
    /// source and the request `branch`, or the engine call on the branch
    /// (`main` when unspelled), answered as the server answers it: the
    /// branch that received the load, `load csv` as the name, the loaded
    /// node and edge counts, and the load's own publication.
    pub(crate) async fn load_statement(
        &self,
        branch: Option<&str>,
        query_source: &str,
        stmt: omnigraph_compiler::query::ast::LoadStmt,
        external_blob_policy: Option<omnigraph::ExternalBlobPolicy>,
        settings: &[(SettingId, SettingValue)],
        stderr: &mut dyn Write,
    ) -> Result<ChangeOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let mut request = branch_statement_change_request(query_source);
                request.branch = branch.map(str::to_string);
                request.settings = Self::remote_settings(settings)?;
                remote_json_bounded(
                    http,
                    Method::POST,
                    remote_url(base_url, &["mutate"], &[])?,
                    Some(serde_json::to_value(request)?),
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri: _,
                actor,
                binding,
                base,
            } => {
                let query_name = stmt.statement_name().to_string();
                let request = omnigraph::loader::CsvLoadRequest::from_statement(&stmt);
                let mut session = Self::open_write_session_with_external_blob_policy(
                    binding,
                    base.as_deref(),
                    settings,
                    external_blob_policy,
                    stderr,
                )
                .await?;
                Self::apply_prefix(&mut session, query_source)?;
                crate::admission::claim_for_write(
                    &session,
                    branch.unwrap_or("main"),
                    actor.as_deref(),
                )
                .await?;
                let receipt = session
                    .load_csv_as_with_receipt(branch.unwrap_or("main"), &request, actor.as_deref())
                    .await
                    .engine_write()?;
                let executed = receipt.executed_plan().map(load_executed_output);
                let (indexes_not_current, index_check_error) =
                    load_index_check_output(&receipt.index_status);
                Ok(ChangeOutput {
                    branch: receipt.result.branch,
                    query_name,
                    affected_nodes: receipt.result.nodes_loaded.values().sum(),
                    affected_edges: receipt.result.edges_loaded.values().sum(),
                    actor_id: actor.clone(),
                    commit: Some(commit_output(&receipt.commit)),
                    base_branch: None,
                    branch_created: None,
                    outcome: None,
                    executed,
                    indexes_not_current,
                    index_check_error,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("load statement")),
        }
    }

    /// `commit publish <id>`: `POST /commits/{id}/publish`, or the engine
    /// call; the answer is the published commit, checked to be the one asked.
    pub(crate) async fn commit_publish(
        &self,
        commit_id: &str,
        stderr: &mut dyn Write,
    ) -> Result<CommitOutput> {
        let published: CommitOutput = match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::POST,
                    remote_url(base_url, &["commits", commit_id, "publish"], &[])?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await?
            }
            GraphClient::Embedded {
                uri: _,
                actor,
                binding,
                base,
            } => {
                let session =
                    Self::open_write_session(binding, base.as_deref(), &[], stderr).await?;
                if crate::admission::explicit_claim() {
                    let commit = session.get_commit(commit_id).await.engine_write()?;
                    crate::admission::claim_for_write(
                        &session,
                        commit.graph_branch.as_deref().unwrap_or("main"),
                        actor.as_deref(),
                    )
                    .await?;
                }
                commit_output(
                    &session
                        .publish_commit_as(commit_id, actor.as_deref())
                        .await
                        .engine_write()?,
                )
            }
            GraphClient::Catalogue => return Err(catalogue_scope_refusal("commit publish")),
        };
        if !published.published || published.graph_commit_id != commit_id {
            return Err(ContradictoryReply::report(
                "invalid `commit publish` response: the answer does not describe the requested commit as published; effects are unknown; reconcile before retrying",
            ));
        }
        Ok(published)
    }

    /// `commit drop <id>`: `DELETE /commits/{id}` (204), or the engine call.
    pub(crate) async fn commit_drop(&self, commit_id: &str, stderr: &mut dyn Write) -> Result<()> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_no_content(
                    http,
                    Method::DELETE,
                    remote_url(base_url, &["commits", commit_id], &[])?,
                    token.as_deref(),
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri: _,
                actor,
                binding,
                base,
            } => {
                let session =
                    Self::open_write_session(binding, base.as_deref(), &[], stderr).await?;
                session
                    .drop_commit_as(commit_id, actor.as_deref())
                    .await
                    .engine_write()
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("commit drop")),
        }
    }

    /// The `branch list` statement from `-e`/`--query`: `POST /query` with
    /// the source and the `--set` values, or the engine's ref list in byte
    /// order, both as the one `ReadOutput` shape (`branch_list_read_output`).
    /// Nothing in `branch list` consults a setting: the remote arm still runs
    /// the scope refusal on the `--set` values, so a `process` one is never
    /// sent; the embedded arm applies none.
    pub(crate) async fn branch_list_statement(
        &self,
        query_source: &str,
        settings: &[(SettingId, SettingValue)],
    ) -> Result<ReadOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let mut request = branch_statement_query_request(query_source);
                request.settings = Self::remote_settings(settings)?;
                remote_json_bounded(
                    http,
                    Method::POST,
                    remote_url(base_url, &["query"], &[])?,
                    Some(serde_json::to_value(request)?),
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded { .. } => Ok(branch_list_read_output(
                &self.branch_list().await?.branches,
            )?),
            GraphClient::Catalogue => Err(catalogue_scope_refusal("branch list statement")),
        }
    }

    /// A branch control read from `-e`/`--query` (`branch diff`,
    /// `branch merge-base`, `branch merge … dry run`): `POST /query` with the
    /// source and the `--set` values, or the embedded engine's answer in the
    /// one `ReadOutput` shape the server renders.
    pub(crate) async fn branch_read_statement(
        &self,
        query_source: &str,
        read: BranchRead,
        settings: &[(SettingId, SettingValue)],
    ) -> Result<ReadOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let mut request = branch_statement_query_request(query_source);
                request.settings = Self::remote_settings(settings)?;
                remote_json_bounded_within(
                    http,
                    Method::POST,
                    remote_url(base_url, &["query"], &[])?,
                    Some(serde_json::to_value(request)?),
                    token.as_deref(),
                    None,
                    *response_limit,
                    branch_read_deadline(&read),
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let session =
                    Self::open_read_session(uri, binding, base.as_deref(), settings).await?;
                Ok(branch_read_output(&session.branch_read(&read).await?)?)
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("branch read statement")),
        }
    }

    /// The `show` statement from `-e`/`--query`: `POST /query` with the
    /// source and the `--set` values, or the embedded session's rows after
    /// the source's prefix, both as the one `ReadOutput` shape
    /// (`show_read_output`).
    pub(crate) async fn show_statement(
        &self,
        query_source: &str,
        id: Option<SettingId>,
        settings: &[(SettingId, SettingValue)],
    ) -> Result<ReadOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let mut request = branch_statement_query_request(query_source);
                request.settings = Self::remote_settings(settings)?;
                remote_json_bounded(
                    http,
                    Method::POST,
                    remote_url(base_url, &["query"], &[])?,
                    Some(serde_json::to_value(request)?),
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let mut session =
                    Self::open_read_session(uri, binding, base.as_deref(), settings).await?;
                Self::apply_prefix(&mut session, query_source)?;
                Ok(show_read_output(&session.show(id))?)
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("show statement")),
        }
    }

    /// Run a read query with an optional explicit target. An omitted target
    /// lets the selected scope choose its default; only a stored graph has
    /// a default branch. Reads resolve through `resolve()` without policy.
    pub(crate) async fn query(
        &self,
        target: Option<ReadTarget>,
        query_source: &str,
        query_name: Option<&str>,
        params_json: Option<&Value>,
        settings: &[(SettingId, SettingValue)],
    ) -> Result<ReadOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let (branch, snapshot) = match &target {
                    Some(ReadTarget::Branch(branch)) => (Some(branch.clone()), None),
                    Some(ReadTarget::Snapshot(snapshot)) => {
                        (None, Some(snapshot.as_str().to_string()))
                    }
                    None => (None, None),
                };
                remote_json_bounded(
                    http,
                    Method::POST,
                    remote_url(base_url, &["query"], &[])?,
                    Some(serde_json::to_value(QueryRequest {
                        query: query_source.to_string(),
                        name: query_name.map(ToOwned::to_owned),
                        params: params_json.cloned(),
                        branch,
                        snapshot,
                        settings: Self::remote_settings(settings)?,
                    })?),
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded { .. } | GraphClient::Catalogue => self
                .engine_query(target, query_source, query_name, params_json, settings)
                .await?
                .into_read_output(),
        }
    }

    /// Run an ad-hoc read on the engine in this process, a direct target's or
    /// the catalogue scope's, and keep its answer as the engine gave it: the
    /// batches every format renders, under the session's read limits.
    /// `--format arrow` writes them unrendered. A served target runs the read
    /// on its server, which answers JSON, so it has no engine answer.
    pub(crate) async fn engine_query(
        &self,
        target: Option<ReadTarget>,
        query_source: &str,
        query_name: Option<&str>,
        params_json: Option<&Value>,
        settings: &[(SettingId, SettingValue)],
    ) -> Result<EngineRead> {
        match self {
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let (selected_name, query_params) =
                    select_named_query(parse_query(query_source)?, query_name)?;
                let params = query_params_from_json(&query_params, params_json)?;
                let session =
                    Self::open_read_session(uri, binding, base.as_deref(), settings).await?;
                let target = target.unwrap_or_else(|| ReadTarget::branch("main"));
                let (result, graph_commit_id) = session
                    .query_with_head(target.clone(), query_source, &selected_name, &params)
                    .await?;
                Ok(EngineRead {
                    query_name: selected_name,
                    target: Some(target),
                    result,
                    graph_commit_id,
                })
            }
            GraphClient::Catalogue => {
                if target.is_some() {
                    bail!(
                        "`{}` has no branches or snapshots; drop --branch and --snapshot",
                        omnigraph::catalogue::CATALOGUE_SCOPE
                    );
                }
                let (selected_name, query_params) =
                    select_named_query(parse_query(query_source)?, query_name)?;
                let params = query_params_from_json(&query_params, params_json)?;
                let scope = Self::catalogue_scope(settings)?;
                let result = scope.query(query_source, &selected_name, &params).await?;
                Ok(EngineRead {
                    query_name: selected_name,
                    target: None,
                    result,
                    graph_commit_id: None,
                })
            }
            GraphClient::Remote { .. } => {
                Err(crate::read_format::arrow_has_no_batches("a served answer"))
            }
        }
    }

    /// `explain load csv …` against `target`: `POST /query` when served; the
    /// embedded arm opens read-only with `external_blob_policy` installed so
    /// the source's metadata probe is authorized as a direct load's would be.
    pub(crate) async fn explain_load(
        &self,
        target: ReadTarget,
        query_source: &str,
        stmt: omnigraph_compiler::query::ast::LoadStmt,
        external_blob_policy: Option<omnigraph::ExternalBlobPolicy>,
        settings: &[(SettingId, SettingValue)],
    ) -> Result<ReadOutput> {
        match self {
            GraphClient::Remote { .. } => {
                self.query(Some(target), query_source, None, None, settings)
                    .await
            }
            GraphClient::Embedded { .. } | GraphClient::Catalogue => self
                .engine_explain_load(target, query_source, stmt, external_blob_policy, settings)
                .await?
                .into_read_output(),
        }
    }

    /// `explain load csv …` on a direct target's engine, its plan rows kept
    /// as the engine gave them; see [`Self::engine_query`].
    pub(crate) async fn engine_explain_load(
        &self,
        target: ReadTarget,
        query_source: &str,
        stmt: omnigraph_compiler::query::ast::LoadStmt,
        external_blob_policy: Option<omnigraph::ExternalBlobPolicy>,
        settings: &[(SettingId, SettingValue)],
    ) -> Result<EngineRead> {
        match self {
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let mut session = Self::open_read_session_with_external_blob_policy(
                    uri,
                    binding,
                    base.as_deref(),
                    settings,
                    external_blob_policy,
                )
                .await?;
                Self::apply_prefix(&mut session, query_source)?;
                let (result, graph_commit_id) = session.explain_load(target.clone(), &stmt).await?;
                Ok(EngineRead {
                    query_name: stmt.statement_name().to_string(),
                    target: Some(target),
                    result,
                    graph_commit_id,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("explain load")),
            GraphClient::Remote { .. } => {
                Err(crate::read_format::arrow_has_no_batches("a served answer"))
            }
        }
    }

    /// `invoke_named` — run a stored query **by catalog name** (RFC-011 D3).
    /// Served-only: the catalog is server-owned, so a direct target
    /// scope has nothing to resolve the name against. `expect_mutation` carries
    /// the verb's asserted kind; the server rejects a mismatch (400) before
    /// running, so the response is exactly the expected envelope — the caller
    /// deserializes it as the concrete `T` (`ReadOutput` for `query`,
    /// `ChangeOutput` for `mutate`), sidestepping the untagged wire enum.
    pub(crate) async fn invoke_named<T: serde::de::DeserializeOwned>(
        &self,
        name: &str,
        expect_mutation: bool,
        params_json: Option<&Value>,
        branch: Option<String>,
        from: Option<String>,
        snapshot: Option<String>,
        expected_head: Option<&str>,
    ) -> Result<T> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let body = InvokeStoredQueryRequest {
                    params: params_json.cloned(),
                    branch,
                    from,
                    snapshot,
                    expect_mutation,
                };
                remote_json_bounded(
                    http,
                    Method::POST,
                    if expected_head.is_some() {
                        remote_url(base_url, &["queries", name, "if-graph-commit"], &[])?
                    } else {
                        remote_url(base_url, &["queries", name], &[])?
                    },
                    Some(serde_json::to_value(body)?),
                    token.as_deref(),
                    expected_head,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded { .. } => bail!(
                "by-name invocation needs a server (the stored-query catalog is \
                 server-owned); use -e '<gq>' or --query <file> for an ad-hoc query \
                 against a direct --target, or select a server target"
            ),
            GraphClient::Catalogue => Err(catalogue_scope_refusal("invoke named")),
        }
    }

    /// Create `name` at `start`: a branch's head, or a published graph commit.
    /// Submit a recorded optimize; the record, or the server's refusal.
    pub(crate) async fn start_optimize(&self, body: Value) -> Result<Value> {
        let GraphClient::Remote {
            http,
            base_url,
            token,
            response_limit,
            ..
        } = self
        else {
            bail!("a recorded operation needs a server target");
        };
        remote_json_bounded(
            http,
            Method::POST,
            remote_url(base_url, &["operations", "optimize"], &[])?,
            Some(body),
            token.as_deref(),
            None,
            *response_limit,
        )
        .await
    }

    /// Look a recorded operation up by its id.
    pub(crate) async fn operation(&self, operation_id: &str) -> Result<Value> {
        let GraphClient::Remote {
            http,
            base_url,
            token,
            response_limit,
            ..
        } = self
        else {
            bail!("a recorded operation needs a server target");
        };
        remote_json_bounded(
            http,
            Method::GET,
            remote_url(base_url, &["operations", operation_id], &[])?,
            None,
            token.as_deref(),
            None,
            *response_limit,
        )
        .await
    }

    pub(crate) async fn branch_create(
        &self,
        start: ReadTarget,
        name: &str,
        stderr: &mut dyn Write,
    ) -> Result<BranchCreateOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::POST,
                    remote_url(base_url, &["branches"], &[])?,
                    Some(serde_json::to_value(match start {
                        ReadTarget::Branch(branch) => BranchCreateRequest {
                            from: Some(branch),
                            from_commit: None,
                            name: name.to_string(),
                        },
                        ReadTarget::Snapshot(commit) => BranchCreateRequest {
                            from: None,
                            from_commit: Some(commit.as_str().to_string()),
                            name: name.to_string(),
                        },
                    })?),
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri,
                actor,
                binding,
                base,
            } => {
                let db = Self::open_write(binding, base.as_deref(), stderr).await?;
                let actor = actor.as_deref();
                crate::admission::claim_for_write(&db, "main", actor).await?;
                let created = db
                    .branch_create_from_as(start, name, actor)
                    .await
                    .engine_write()?;
                Ok(BranchCreateOutput {
                    uri: uri.clone(),
                    from: created.from,
                    name: name.to_string(),
                    actor_id: actor.map(String::from),
                    from_commit_id: created.from_commit_id,
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("branch create from")),
        }
    }

    pub(crate) async fn branch_delete(
        &self,
        name: &str,
        stderr: &mut dyn Write,
    ) -> Result<BranchDeleteOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::DELETE,
                    remote_url(base_url, &["branches", name], &[])?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri,
                actor,
                binding,
                base,
            } => {
                let db = Self::open_write(binding, base.as_deref(), stderr).await?;
                let actor = actor.as_deref();
                crate::admission::claim_for_write(&db, "main", actor).await?;
                db.branch_delete_as(name, actor).await.engine_write()?;
                Ok(BranchDeleteOutput {
                    uri: uri.clone(),
                    name: name.to_string(),
                    actor_id: actor.map(String::from),
                })
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("branch delete")),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn branch_merge(
        &self,
        source: &str,
        into: &str,
        delete_branch: bool,
        as_commit: bool,
        dry_run: bool,
        settings: &[(SettingId, SettingValue)],
        stderr: &mut dyn Write,
    ) -> Result<BranchMergeOutput> {
        // Dispatch, receipt validation and optional deletion all use the names
        // as given, so refuse one the engine and the server would refuse before
        // any storage or HTTP work: none can then fail after publication.
        crate::admission::require_publishing(!as_commit && !dry_run)?;
        refuse_noncanonical_branches([Some(source), Some(into)])?;
        let output = match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded_within(
                    http,
                    Method::POST,
                    remote_url(base_url, &["branches", "merge"], &[])?,
                    Some(serde_json::to_value(BranchMergeRequest {
                        source: source.to_string(),
                        target: Some(into.to_string()),
                        delete_branch,
                        as_commit,
                        dry_run,
                        settings: Self::remote_settings(settings)?,
                    })?),
                    token.as_deref(),
                    None,
                    *response_limit,
                    MERGE_DEADLINE,
                )
                .await?
            }
            GraphClient::Embedded {
                uri,
                actor,
                binding,
                base,
            } if dry_run => {
                // A read of both branches, composed as the server's dry run.
                let session =
                    Self::open_read_session(uri, binding, base.as_deref(), settings).await?;
                let result = session.branch_merge_dry_run(source, into).await?;
                BranchMergeOutput {
                    source: source.to_string(),
                    target: into.to_string(),
                    outcome: result.outcome.into(),
                    commit: None,
                    actor_id: actor.clone(),
                    branch_deleted: None,
                    branch_delete_error_details: None,
                    dry_run: true,
                }
            }
            GraphClient::Embedded {
                uri: _,
                actor,
                binding,
                base,
            } => {
                let session =
                    Self::open_write_session(binding, base.as_deref(), settings, stderr).await?;
                let actor = actor.as_deref();
                // Only a named source can publish a retired row on `main`.
                let claims: &[&str] = if delete_branch && source != "main" {
                    &[into, "main"]
                } else {
                    &[into]
                };
                crate::admission::claim_for_writes(&session, claims, actor).await?;
                let result = session
                    .branch_merge_as_with_options(source, into, actor, as_commit)
                    .await
                    .engine_write()?;
                // Composed exactly like the server handler: the merge is
                // durable, so a deletion refusal/failure is reported in the
                // payload, never as an error (parity_matrix pins the two
                // composition sites against drift).
                let (branch_deleted, branch_delete_error_details) = if delete_branch {
                    match session.branch_delete_merged_as(&result, actor).await {
                        Ok(()) => (Some(true), None),
                        Err(err) => (
                            Some(false),
                            Some(omnigraph_server::engine_error_output(err)),
                        ),
                    }
                } else {
                    (None, None)
                };
                BranchMergeOutput {
                    source: source.to_string(),
                    target: into.to_string(),
                    outcome: result.outcome.into(),
                    commit: result.commit.as_ref().map(commit_output),
                    actor_id: actor.map(String::from),
                    branch_deleted,
                    branch_delete_error_details,
                    dry_run: false,
                }
            }
            GraphClient::Catalogue => return Err(catalogue_scope_refusal("branch merge")),
        };
        validate_merge_output(&output, source, into, delete_branch, as_commit, dry_run)?;
        Ok(output)
    }

    /// Fetch one bounded page of a graph diff. Auto-pagination is owned by the
    /// command output loop, as for `commit_changes_page`.
    pub(crate) async fn diff_page(
        &self,
        sides: DiffSidesArg<'_>,
        page_token: Option<&str>,
        limits: ChangePageLimits,
        filter: &ChangeFilterArgs<'_>,
    ) -> Result<crate::output::Received<DiffOutput>> {
        let limit = limits.limit;
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let limit_value = limit.map(|limit| limit.to_string());
                let (segments, sides): (&[&str], [(&str, &str); 2]) = match sides {
                    DiffSidesArg::Between { from, to } => (&["diff"], [("from", from), ("to", to)]),
                    DiffSidesArg::Branch { source, target } => (
                        &["branches", "diff"],
                        [("source", source), ("target", target)],
                    ),
                };
                let mut query: Vec<(&str, &str)> = sides.to_vec();
                if let Some(page_token) = page_token {
                    query.push(("page_token", page_token));
                }
                if let Some(limit) = limit_value.as_deref() {
                    query.push(("limit", limit));
                }
                let filter_pairs = filter.query_pairs();
                query.extend(
                    filter_pairs
                        .iter()
                        .map(|(name, value)| (*name, value.as_str())),
                );
                crate::output::receive(
                    http,
                    remote_url(base_url, segments, &query)?,
                    token.as_deref(),
                    *response_limit,
                    limits.max_spool_bytes,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let session = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let sides = match sides {
                    DiffSidesArg::Between { from, to } => {
                        omnigraph::changes::GraphDiffSides::Between {
                            from: from.to_string(),
                            to: to.to_string(),
                        }
                    }
                    DiffSidesArg::Branch { source, target } => {
                        omnigraph::changes::GraphDiffSides::Branch {
                            source: source.to_string(),
                            target: target.to_string(),
                        }
                    }
                };
                let page = session
                    .db()
                    .prepare_diff_page(
                        &omnigraph::changes::GraphDiffRequest {
                            sides,
                            scope: change_scope(filter.kinds, filter.types, filter.ops),
                            page_token: page_token.map(str::to_string),
                            max_changes: limit,
                            max_bytes: None,
                        },
                        None,
                        session.settings().change_lineage(),
                    )
                    .await?;
                if !page.has_deferred_images() {
                    let output = page.collect().await?;
                    return Ok(diff_output(&output).into());
                }
                crate::output::receive_embedded(limits.max_spool_bytes, |tx| {
                    omnigraph_api_types::write_diff(page, move |chunk| {
                        crate::output::send_chunk(tx.clone(), chunk)
                    })
                })
                .await
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("diff page")),
        }
    }

    /// The merge base of `source` and `target`, with the heads it was
    /// computed from.
    pub(crate) async fn merge_base(&self, source: &str, target: &str) -> Result<MergeBaseOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(
                        base_url,
                        &["branches", "merge-base"],
                        &[("source", source), ("target", target)],
                    )?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let session = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let base = session.merge_base(source, target).await?;
                Ok(merge_base_output(source, target, &base))
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("merge base")),
        }
    }

    /// Apply a standalone graph's schema with the caller's catalog validator.
    /// Served schemas are deployed through the cluster configuration.
    pub(crate) async fn apply_schema<F>(
        &self,
        schema_source: &str,
        validate: F,
        stderr: &mut dyn Write,
    ) -> Result<SchemaApplyOutput>
    where
        F: FnOnce(&Catalog) -> omnigraph::error::Result<()>,
    {
        match self {
            GraphClient::Remote { .. } => bail!(
                "schema apply requires a standalone storage URI; deploy a served schema with \
                 `cluster apply --target <SERVER> --config <CONFIG>`"
            ),
            GraphClient::Embedded {
                uri,
                actor,
                binding,
                base,
            } => {
                let db = Self::open_write(binding, base.as_deref(), stderr).await?;
                crate::admission::claim_for_write(&db, "main", actor.as_deref()).await?;
                let result = db
                    .apply_schema_as_with_catalog_check(schema_source, actor.as_deref(), validate)
                    .await
                    .engine_write()?;
                Ok(schema_apply_output(uri, result))
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("apply schema")),
        }
    }

    /// `export` — stream the branch as JSONL into `writer`. The streaming
    /// shape (a `W: Write`, not a returned DTO) is why this lands in 3c
    /// rather than 3b. Opens WITHOUT policy (like reads), so it is reached
    /// via `resolve()`; the Embedded arm opens bare. The Remote arm streams
    /// the chunked response body straight through (no buffering the whole
    /// export in memory).
    pub(crate) async fn export<W: Write>(
        &self,
        branch: &str,
        type_names: &[String],
        writer: &mut W,
    ) -> Result<()> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let request = apply_bearer_token(
                    http.request(Method::POST, remote_url(base_url, &["export"], &[])?)?,
                    token.as_deref(),
                )
                .json(&ExportRequest {
                    branch: Some(branch.to_string()),
                    type_names: type_names.to_vec(),
                });
                let mut response = http.send(request).await?;
                let status = response.status();
                if !status.is_success() {
                    // Share structured status/backoff handling with JSON responses.
                    return remote_response_json_bounded(
                        response,
                        token.as_deref(),
                        *response_limit,
                    )
                    .await;
                }
                while let Some(chunk) = response.chunk().await? {
                    writer.write_all(&chunk)?;
                }
                writer.flush()?;
                Ok(())
            }
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                db.export_jsonl_to_writer(branch, type_names, writer)
                    .await?;
                writer.flush()?;
                Ok(())
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("export")),
        }
    }

    /// Stream one managed Blob without buffering the whole value. External
    /// descriptors are reported but never followed or dereferenced.
    pub(crate) async fn blob_get<W: Write + ?Sized>(
        &self,
        query: &BlobReadQuery,
        range: Option<BlobRangeRequest>,
        writer: &mut W,
    ) -> Result<()> {
        match self {
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let read = db
                    .read_blob_at(blob_read_target(query), blob_cell(query))
                    .await
                    .map_err(map_embedded_blob_error)?;
                match read.content {
                    BlobContent::Managed { length, reader, .. } => {
                        let selected = match range {
                            Some(range) => range.resolve(length)?,
                            None => 0..length,
                        };
                        let mut cursor = selected.start;
                        while cursor < selected.end {
                            let end = selected
                                .end
                                .min(cursor.saturating_add(BLOB_READ_RANGE_MAX_BYTES));
                            let bytes = reader
                                .read_range(cursor..end)
                                .await
                                .map_err(map_embedded_blob_error)?;
                            let expected = usize::try_from(end - cursor)
                                .map_err(|_| color_eyre::eyre::eyre!("Blob delivery failed"))?;
                            if bytes.len() != expected {
                                bail!("Blob delivery failed: managed range length mismatch");
                            }
                            writer.write_all(&bytes)?;
                            cursor = end;
                        }
                        writer.flush()?;
                        Ok(())
                    }
                    BlobContent::External(reference) => {
                        let uri = whole_external_uri(&reference)?;
                        bail!(
                            "external Blob is not downloaded; URI: {uri}; use `blob stat --json` \
                             to inspect the descriptor"
                        )
                    }
                }
            }
            GraphClient::Remote {
                http,
                base_url,
                token,
                ..
            } => {
                let http = http.blob_delivery()?;
                let mut request = apply_bearer_token(
                    http.request(Method::GET, blob_url(base_url, query)?)?,
                    token.as_deref(),
                );
                if let Some(range) = range {
                    request = request.header(RANGE, range.header_value());
                }
                let mut response = http.send(request).await.map_err(blob_transport_error)?;
                let status = response.status();
                if status == StatusCode::FOUND {
                    let (uri, _snapshot_id) = external_response_headers(response.headers())?;
                    bail!(
                        "external Blob is not downloaded; URI: {uri}; use `blob stat --json` \
                         to inspect the descriptor"
                    );
                }
                let expected_status = if range.is_some() {
                    StatusCode::PARTIAL_CONTENT
                } else {
                    StatusCode::OK
                };
                if status != expected_status {
                    return Err(remote_blob_error(status, missing_credential(&response)));
                }
                let headers = managed_response_headers(response.headers())?;
                if let Some(range) = range {
                    validate_content_range(response.headers(), range, headers.length)?;
                }
                let mut written = 0_u64;
                while let Some(chunk) = response
                    .chunk()
                    .await
                    .map_err(|_| color_eyre::eyre::eyre!("Blob delivery stream failed"))?
                {
                    writer.write_all(&chunk)?;
                    written = written
                        .checked_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX))
                        .ok_or_else(|| color_eyre::eyre::eyre!("Blob delivery failed"))?;
                }
                if written != headers.length {
                    bail!(
                        "Blob delivery stream ended after {written} bytes; expected {}",
                        headers.length
                    );
                }
                writer.flush()?;
                Ok(())
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("blob get")),
        }
    }

    /// Inspect one Blob descriptor. Neither arm reads managed payload bytes;
    /// external references are classified without probing their target.
    pub(crate) async fn blob_stat(&self, query: &BlobReadQuery) -> Result<BlobStatOutput> {
        match self {
            GraphClient::Embedded {
                uri, binding, base, ..
            } => {
                let db = Self::open_read_session(uri, binding, base.as_deref(), &[]).await?;
                let read = db
                    .read_blob_at(blob_read_target(query), blob_cell(query))
                    .await
                    .map_err(map_embedded_blob_error)?;
                let resolved_snapshot = read.resolved_target.snapshot_id.to_string();
                match read.content {
                    BlobContent::Managed { length, etag, .. } => Ok(BlobStatOutput::managed(
                        query,
                        resolved_snapshot,
                        length,
                        etag.into_string(),
                    )),
                    BlobContent::External(reference) => Ok(BlobStatOutput::external(
                        query,
                        resolved_snapshot,
                        whole_external_uri(&reference)?.to_string(),
                    )),
                }
            }
            GraphClient::Remote {
                http,
                base_url,
                token,
                ..
            } => {
                let http = http.blob_delivery()?;
                let request = apply_bearer_token(
                    http.request(Method::HEAD, blob_url(base_url, query)?)?,
                    token.as_deref(),
                );
                let response = http.send(request).await.map_err(blob_transport_error)?;
                match response.status() {
                    StatusCode::OK => {
                        let headers = managed_response_headers(response.headers())?;
                        Ok(BlobStatOutput::managed(
                            query,
                            headers.snapshot_id,
                            headers.length,
                            headers.etag,
                        ))
                    }
                    StatusCode::FOUND => {
                        let (uri, snapshot_id) = external_response_headers(response.headers())?;
                        Ok(BlobStatOutput::external(query, snapshot_id, uri))
                    }
                    status => Err(remote_blob_error(status, missing_credential(&response))),
                }
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("blob stat")),
        }
    }

    /// `blob put` (with `payload`) or `blob clear` (without): one Blob cell
    /// write, sent once. The embedded arm calls the engine with the parsed
    /// precondition; the served arm sends `if_match` as the `If-Match` header
    /// the server parses the same way. Both answer the same receipt.
    pub(crate) async fn blob_write(
        &self,
        query: &BlobWriteQuery,
        payload: Option<crate::blob_cli::PutInput>,
        if_match: Option<&str>,
        precondition: Option<omnigraph::BlobPrecondition>,
        stderr: &mut dyn Write,
    ) -> Result<BlobWriteOutput> {
        let branch = query.branch.as_deref().unwrap_or("main");
        match self {
            GraphClient::Embedded {
                uri: _,
                actor,
                binding,
                base,
            } => {
                // The engine takes one buffer; read it before the graph opens.
                let bytes = payload
                    .map(crate::blob_cli::PutInput::into_bytes)
                    .transpose()?;
                let session =
                    Self::open_write_session(binding, base.as_deref(), &[], stderr).await?;
                crate::admission::claim_for_write(&session, branch, actor.as_deref()).await?;
                let cell = blob_write_cell(query);
                let outcome = match bytes {
                    Some(bytes) => {
                        session
                            .put_blob_at_as(branch, cell, bytes, precondition, actor.as_deref())
                            .await
                    }
                    None => {
                        session
                            .clear_blob_at_as(branch, cell, precondition, actor.as_deref())
                            .await
                    }
                }
                .map_err(|error| match error {
                    // The body a server answers, so `--json` is transport-uniform.
                    error @ omnigraph::error::OmniError::BlobWritePreconditionFailed { .. } => {
                        PreconditionFailedCli {
                            output: omnigraph_server::engine_error_output(error),
                            http_status: None,
                            retry_after: None,
                        }
                        .into()
                    }
                    other => color_eyre::eyre::Report::from(EngineWriteError(other)),
                })?;
                Ok(omnigraph_api_types::blob_write_output(
                    query.into(),
                    branch,
                    &outcome,
                    actor.clone(),
                ))
            }
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                let url = blob_write_url(base_url, query)?;
                // A put streams its captured input under its exact length;
                // nothing holds the whole value in memory.
                let (request, body_failure) = match payload {
                    Some(payload) => {
                        let length = payload.len();
                        let (body, failure) = payload.into_body();
                        let request = http
                            .request(Method::PUT, url)?
                            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
                            .header(reqwest::header::CONTENT_LENGTH, length)
                            .body(body);
                        (request, Some(failure))
                    }
                    None => (http.request(Method::DELETE, url)?, None),
                };
                let request = apply_bearer_token(request, token.as_deref());
                let request = match if_match {
                    Some(tags) => request.header(reqwest::header::IF_MATCH, tags),
                    None => request,
                };
                let response = match http.send(request).await {
                    Ok(response) => response,
                    Err(error) => {
                        // The body failed before its last byte, so the server
                        // never held a complete request and published nothing.
                        if let Some(cause) = body_failure.as_ref().and_then(|f| f.take()) {
                            crate::command_outcome::settle_ineffective_request();
                            return Err(cause);
                        }
                        return Err(error);
                    }
                };
                remote_response_json_bounded(response, token.as_deref(), *response_limit)
                    .await
                    .map_err(verified_blob_precondition)
            }
            GraphClient::Catalogue => Err(catalogue_scope_refusal("blob write")),
        }
    }

    /// `graphs list` — enumerate the graphs a multi-graph server serves
    /// (`GET /graphs`). Reached only through registry-addressed clients
    /// (`registry_from_target`), which always builds the Remote variant.
    /// The Embedded arm is unreachable by
    /// construction and kept as a defensive internal-invariant bail.
    pub(crate) async fn list_graphs(&self) -> Result<GraphListOutput> {
        match self {
            GraphClient::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(base_url, &["graphs"], &[])?,
                    None,
                    token.as_deref(),
                    None,
                    *response_limit,
                )
                .await
            }
            GraphClient::Embedded { .. } => bail!(
                "internal error: `graphs list` reached an embedded client — registry \
                 addressing always resolves a server"
            ),
            GraphClient::Catalogue => Err(catalogue_scope_refusal("list graphs")),
        }
    }

    /// Minimal existence inventory. No fallback to the metadata-bearing catalog.
    pub(crate) async fn discover_graphs(&self) -> Result<GraphDiscoveryOutput> {
        match self {
            Self::Remote {
                http,
                base_url,
                token,
                response_limit,
                ..
            } => {
                remote_json_bounded(
                    http,
                    Method::GET,
                    remote_url(base_url, &["graphs", "discovery"], &[])?,
                    None,
                    token.as_deref(),
                    None,
                    response_limit.or(Some(MANAGED_JSON_BYTES)),
                )
                .await
            }
            Self::Embedded { .. } => bail!("graph discovery requires a server"),
            GraphClient::Catalogue => Err(catalogue_scope_refusal("discover graphs")),
        }
    }
}

fn validate_content_range(
    headers: &reqwest::header::HeaderMap,
    requested: BlobRangeRequest,
    served_length: u64,
) -> Result<()> {
    let raw = headers
        .get(CONTENT_RANGE)
        .ok_or_else(|| color_eyre::eyre::eyre!("Blob server response omitted Content-Range"))?
        .to_str()
        .map_err(|_| color_eyre::eyre::eyre!("Blob server returned an invalid Content-Range"))?;
    let Some(spec) = raw.strip_prefix("bytes ") else {
        bail!("Blob server returned an invalid Content-Range");
    };
    let Some((bounds, total)) = spec.split_once('/') else {
        bail!("Blob server returned an invalid Content-Range");
    };
    let Some((start, end)) = bounds.split_once('-') else {
        bail!("Blob server returned an invalid Content-Range");
    };
    let start = start
        .parse::<u64>()
        .map_err(|_| color_eyre::eyre::eyre!("Blob server returned an invalid Content-Range"))?;
    let end = end
        .parse::<u64>()
        .map_err(|_| color_eyre::eyre::eyre!("Blob server returned an invalid Content-Range"))?;
    let total = total
        .parse::<u64>()
        .map_err(|_| color_eyre::eyre::eyre!("Blob server returned an invalid Content-Range"))?;
    let actual = end
        .checked_sub(start)
        .and_then(|length| length.checked_add(1))
        .ok_or_else(|| color_eyre::eyre::eyre!("Blob server returned an invalid Content-Range"))?;
    let available = total.checked_sub(requested.start()).ok_or_else(|| {
        color_eyre::eyre::eyre!("Blob server returned an inconsistent Content-Range")
    })?;
    let expected = requested
        .requested_length()
        .map_or(available, |length| length.min(available));
    if start != requested.start() || actual != served_length || actual != expected || end >= total {
        bail!("Blob server returned an inconsistent Content-Range");
    }
    Ok(())
}

/// A served Blob write's 412 whose only detail is `blob_precondition_failure`
/// is a verified request precondition, treated as a graph-commit one is: the
/// whole command exits 4 when it was the command's only effectful request.
fn verified_blob_precondition(error: color_eyre::eyre::Report) -> color_eyre::eyre::Report {
    match error.downcast::<crate::helpers::RemoteErrorCli>() {
        Ok(remote)
            if remote.status == StatusCode::PRECONDITION_FAILED
                && remote.output.blob_precondition_failure.is_some()
                && remote.output.code
                    == Some(omnigraph_api_types::ErrorCode::PreconditionFailed)
                && crate::command_outcome::single_request()
                && {
                    let mut rest = remote.output.clone();
                    rest.blob_precondition_failure = None;
                    crate::command_outcome::is_plain_refusal(&rest)
                } =>
        {
            PreconditionFailedCli {
                output: remote.output,
                http_status: Some(StatusCode::PRECONDITION_FAILED.as_u16()),
                retry_after: remote.retry_after,
            }
            .into()
        }
        Ok(remote) => remote.into(),
        Err(error) => error,
    }
}

/// The two sides of a graph diff, as the command spelled them.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DiffSidesArg<'a> {
    /// Two read targets: branches or commit ids.
    Between { from: &'a str, to: &'a str },
    /// A source branch against its merge base with a target branch.
    Branch { source: &'a str, target: &'a str },
}

// Keep the initial read allowance for a pair of 32 MiB images independent of PUT policy.
pub(crate) const DEFAULT_SPOOL_BYTES: u64 = 2 * (32_u64 * 1024 * 1024).div_ceil(3) * 4;

/// The page length travels to the engine. Scratch space belongs only to the receiver.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::Args)]
pub(crate) struct ChangePageLimits {
    /// Changes per page, up to 8192. Automatic paging requests the maximum.
    /// A single-page fetch uses the server default unless set.
    #[arg(long)]
    pub(crate) limit: Option<usize>,
    /// Maximum temporary file bytes per change page for encoded image data.
    /// Zero disables temporary file writes.
    #[arg(long,default_value_t=DEFAULT_SPOOL_BYTES)]
    pub(crate) max_spool_bytes: u64,
}

/// Shared spelling of the change-surface filters across the three verbs; one
/// translation (`change_scope`) is used by the embedded arm and the server.
pub(crate) struct ChangeFilterArgs<'a> {
    pub kinds: &'a [EntityKind],
    pub types: &'a [String],
    pub ops: &'a [ChangeOp],
}

impl ChangeFilterArgs<'_> {
    fn query_pairs(&self) -> Vec<(&'static str, String)> {
        let mut pairs = Vec::new();
        for kind in self.kinds {
            pairs.push(("kind", kind.as_str().to_string()));
        }
        for type_name in self.types {
            pairs.push(("type", type_name.clone()));
        }
        for op in self.ops {
            pairs.push(("op", op.as_str().to_string()));
        }
        pairs
    }
}

/// The embedded arm's twin of the served start-mode parser.
fn parse_change_feed_start(start: &str) -> Result<omnigraph::changes::ChangeFeedStart> {
    match start {
        "now" => Ok(omnigraph::changes::ChangeFeedStart::Now),
        "beginning" => Ok(omnigraph::changes::ChangeFeedStart::Beginning),
        other => other
            .strip_prefix("after:")
            .filter(|commit_id| !commit_id.is_empty())
            .map(|commit_id| {
                omnigraph::changes::ChangeFeedStart::AfterCommit(commit_id.to_string())
            })
            .ok_or_else(|| eyre!("start must be now | beginning | after:<commit_id>")),
    }
}

/// Refuse a branch name the engine refuses, with the engine's own error,
/// before any storage open or request: the refusal then proves that nothing
/// ran.
fn refuse_noncanonical_branches<'a>(
    names: impl IntoIterator<Item = Option<&'a str>>,
) -> Result<()> {
    for name in names.into_iter().flatten() {
        omnigraph_policy::ensure_canonical_branch_name(name)
            .map_err(|error| omnigraph::error::OmniError::manifest(error.to_string()))?;
    }
    Ok(())
}

/// Tell the caller of a mutation with no base that `--from` creates the
/// branch `missing`. A failed write of the hint is dropped, so the refusal
/// it follows is the one reported.
fn hint_base_for_missing_branch(stderr: &mut dyn Write, missing: &str) {
    let _ = writeln!(
        stderr,
        "hint: pass --from <BASE> to create branch '{missing}' before the write"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::helpers::RemoteErrorCli;
    use crate::managed_http_fixture::{IntentApiFixture, IntentReply};
    use serde_json::json;

    fn contract_reply(status: u16, body: Value) -> IntentReply {
        let mut reply = IntentReply::json(status, body);
        reply.headers.push((
            omnigraph_api_types::HTTP_API_CONTRACT_HEADER.into(),
            omnigraph_api_types::HTTP_API_CONTRACT.into(),
        ));
        reply
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn graph_http_refuses_credential_expired_during_discovery() {
        use time::{OffsetDateTime, format_description::well_known::Rfc3339};

        let directory = tempfile::tempdir().unwrap();
        let expiry = std::sync::Arc::new(std::sync::Mutex::new(None::<OffsetDateTime>));
        let server = IntentApiFixture::graph_with_discovery_hook(
            vec![IntentReply::json(
                200,
                json!({"unexpected": "mutation dispatched"}),
            )],
            {
                let expiry = expiry.clone();
                move || {
                    let expiry = expiry.lock().unwrap().unwrap();
                    while OffsetDateTime::now_utc() < expiry {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                    }
                }
            },
        );
        let helper = directory.path().join("helper.sh");
        let response = directory.path().join("response.json");
        let calls = directory.path().join("calls");
        std::fs::write(
            &helper,
            "IFS= read -r request\nprintf 'called\\n' >> \"$2\"\ncat \"$1\"\n",
        )
        .unwrap();
        let configuration = json!({"version": 1, "targets": {"served": {
            "kind": "server", "endpoint": server.origin, "default_graph": "knowledge",
            "auth": {
                "provider": "exec", "command": ["/bin/sh", helper, response, calls]
            }
        }}});
        std::fs::write(
            directory.path().join("config.yaml"),
            configuration.to_string(),
        )
        .unwrap();
        let input = InvocationConfig::at(Some(directory.path().to_owned()), None);
        let cli =
            crate::invocation::parse_from(["omnigraph", "mutate", "write", "--target", "served"])
                .unwrap()
                .cli;
        let target = crate::scope::resolve(&cli, &input, directory.path(), false, &mut Vec::new())
            .unwrap()
            .unwrap();
        let authentication = crate::operator_routing::authentication(&cli, &input, Some(&target))
            .unwrap()
            .unwrap();
        crate::operator_routing::test_transport_scope(&[&server.origin], async {
            crate::operator_routing::AUTH
                .scope(Some(authentication.clone()), async {
                    let expires = OffsetDateTime::now_utc() + time::Duration::seconds(2);
                    *expiry.lock().unwrap() = Some(expires);
                    std::fs::write(
                        &response,
                        json!({"version": 1,
                            "credential": {"type": "bearer", "token": "expiring-test-only"},
                            "expires_at": expires.format(&Rfc3339).unwrap()
                        })
                        .to_string(),
                    )
                    .unwrap();
                    authentication.token().await.unwrap();
                    let client = GraphClient::from_target(
                        &input,
                        &target,
                        Some("knowledge"),
                        None,
                        &mut Vec::new(),
                    )
                    .await
                    .unwrap();
                    let result = client
                        .invoke_named::<Value>("write", true, None, None, None, None, None)
                        .await;
                    let requests = server.requests();
                    assert_eq!(
                        requests.len(),
                        1,
                        "expired credentials must never reach the mutation endpoint"
                    );
                    assert_eq!(requests[0].method, "HEAD");
                    assert!(!requests[0].headers.contains_key("authorization"));
                    let error = result.unwrap_err();
                    assert_eq!(
                        error.downcast_ref::<crate::credential_sources::CredentialError>(),
                        Some(&crate::credential_sources::CredentialError::Expired)
                    );
                    assert!(!format!("{error:?}").contains("expiring-test-only"));
                    assert_eq!(
                        std::fs::read_to_string(&calls).unwrap(),
                        "called\n",
                        "expiry must not rerun the helper"
                    );
                })
                .await;
        })
        .await;
    }

    #[tokio::test]
    async fn commit_listing_sends_the_enum_selector_on_both_http_transports() {
        for managed in [false, true] {
            let server = IntentApiFixture::graph(
                (0..6)
                    .map(|_| IntentReply::json(200, json!({"commits": []})))
                    .collect(),
            );
            crate::operator_routing::test_transport_scope(&[&server.origin], async {
                let client = if managed {
                    GraphClient::managed(
                        &server.origin,
                        "knowledge",
                        crate::credential_sources::test_credential(&server.origin, "credential"),
                    )
                    .unwrap()
                } else {
                    GraphClient::Remote {
                        http: Box::new(GraphHttpClient::new(&server.origin).unwrap()),
                        base_url: remote_url(&server.origin, &["graphs", "knowledge"], &[])
                            .unwrap(),
                        token: None,
                        response_limit: None,
                        catalogue: false,
                    }
                };
                for branch in [None, Some("review")] {
                    assert!(
                        client
                            .list_commits(branch)
                            .await
                            .unwrap()
                            .commits
                            .is_empty()
                    );
                    assert!(
                        client
                            .list_unpublished_commits(branch)
                            .await
                            .unwrap()
                            .commits
                            .is_empty()
                    );
                    assert!(
                        client
                            .list_unattached_commits(branch)
                            .await
                            .unwrap()
                            .commits
                            .is_empty()
                    );
                }
                let requests = server.workflow_requests();
                assert_eq!(requests.len(), 6);
                for (request, expected) in requests.iter().zip([
                    "/graphs/knowledge/commits",
                    "/graphs/knowledge/commits?listing=unpublished",
                    "/graphs/knowledge/commits?listing=unattached",
                    "/graphs/knowledge/commits?branch=review",
                    "/graphs/knowledge/commits?branch=review&listing=unpublished",
                    "/graphs/knowledge/commits?branch=review&listing=unattached",
                ]) {
                    assert_eq!(request.method, "GET");
                    assert_eq!(request.path, expected);
                }
                server.assert_complete();
            })
            .await;
        }
    }

    #[tokio::test]
    async fn graph_http_discovery_refuses_before_data_dispatch() {
        use omnigraph_api_types::{
            HTTP_API_CONTRACT as CONTRACT, HTTP_API_CONTRACT_HEADER as HEADER,
        };

        let target = IntentApiFixture::new(vec![]);
        crate::operator_routing::test_transport_scope(&[&target.origin], async {
            let cases: [(u16, Vec<(String, String)>); _] = [
                (200, vec![]),
                (200, vec![(HEADER.into(), "0.11".into())]),
                (200, vec![(HEADER.into(), "0.12".into())]),
                (200, vec![(HEADER.into(), "0.13".into())]),
                (200, vec![(HEADER.into(), "0.14".into())]),
                (200, vec![(HEADER.into(), "0.15".into())]),
                (200, vec![(HEADER.into(), "0.16".into())]),
                (200, vec![(HEADER.into(), "01".into())]),
                (200, vec![(HEADER.into(), "1.0".into())]),
                (200, vec![(HEADER.into(), "v1".into())]),
                (200, vec![(HEADER.into(), "2".into())]),
                (
                    200,
                    vec![(HEADER.into(), format!("{CONTRACT}, {CONTRACT}"))],
                ),
                (
                    200,
                    vec![
                        (HEADER.into(), CONTRACT.into()),
                        (HEADER.into(), CONTRACT.into()),
                    ],
                ),
                (401, vec![(HEADER.into(), CONTRACT.into())]),
                (503, vec![(HEADER.into(), CONTRACT.into())]),
                (
                    302,
                    vec![
                        (HEADER.into(), CONTRACT.into()),
                        ("Location".into(), target.origin.clone()),
                    ],
                ),
            ];
            for managed in [false, true] {
                let server = IntentApiFixture::new(
                    cases
                        .iter()
                        .map(|(status, headers)| IntentReply {
                            status: *status,
                            headers: headers.clone(),
                            body: b"secret untrusted body".to_vec(),
                        })
                        .collect(),
                );
                crate::operator_routing::test_transport_scope(&[&server.origin], async {
                    let mut endpoint = url::Url::parse(&server.origin).unwrap();
                    endpoint.set_username("secret-user").unwrap();
                    endpoint.set_password(Some("secret-password")).unwrap();
                    let http = crate::operator_routing::test_transport_scope(
                        &[endpoint.as_str()],
                        async {
                            if managed {
                                GraphHttpClient::managed(endpoint.as_str())
                            } else {
                                GraphHttpClient::new(endpoint.as_str())
                            }
                        },
                    )
                    .await
                    .unwrap();
                    for (i, (status, _)) in cases.iter().enumerate() {
                        let error = remote_json_bounded::<Value>(
                            &http,
                            Method::POST,
                            format!("{}/graphs/knowledge/mutate", server.origin),
                            Some(json!({"query":"mutation m() {}"})),
                            Some("secret-bearer"),
                            None,
                            None,
                        )
                        .await
                        .unwrap_err();
                        let contract = error.downcast_ref::<ApiContractError>().unwrap();
                        assert!(!contract.request_dispatched);
                        assert_eq!(contract.http_status, Some(*status));
                        assert!(!format!("{error:?}").contains("secret"));
                        let requests = server.requests();
                        assert_eq!(requests.len(), i + 1);
                        assert_eq!(requests[i].method, "HEAD");
                        assert_eq!(requests[i].path, "/healthz");
                        assert!(!requests[i].headers.contains_key("authorization"));
                    }
                    server.assert_complete();
                })
                .await;
            }
            assert!(
                target.requests().is_empty(),
                "discovery never follows redirects"
            );
            let server = IntentApiFixture::new(vec![IntentReply::json(200, json!(null))]);
            crate::operator_routing::test_transport_scope(&[&server.origin], async {
                let input = InvocationConfig::at(None, None);
                let target = server_target(&server.origin);
                let probe = GraphClient::registry_from_target(&input, &target, &mut Vec::new())
                    .await
                    .unwrap();
                let error = probe.list_graphs().await.unwrap_err();
                assert!(error.downcast_ref::<ApiContractError>().is_some());
                server.assert_complete();
            })
            .await;
        })
        .await;
    }

    #[tokio::test]
    async fn graph_http_discovery_keeps_proxy_prefix_and_probes_every_request() {
        let server = IntentApiFixture::new(vec![
            contract_reply(200, json!(null)),
            contract_reply(200, json!({"one": 1})),
            contract_reply(204, json!(null)),
            contract_reply(200, json!({"two": 2})),
        ]);
        crate::operator_routing::test_transport_scope(&[&server.origin], async {
            let endpoint = format!("{}/proxy/graphs/front/", server.origin);
            let client = crate::operator_routing::test_transport_scope(&[&endpoint], async {
                GraphClient::managed(
                    &endpoint,
                    "knowledge",
                    crate::credential_sources::test_credential(&endpoint, "data-bearer"),
                )
            })
            .await
            .unwrap();
            for expected in [json!({"one":1}), json!({"two":2})] {
                let value: Value = client
                    .invoke_named("read", false, None, None, None, None, None)
                    .await
                    .unwrap();
                assert_eq!(value, expected);
            }
            let requests = server.requests();
            assert_eq!(requests.len(), 4);
            for pair in requests.chunks_exact(2) {
                assert_eq!(pair[0].method, "HEAD");
                assert_eq!(pair[0].path, "/proxy/graphs/front/healthz");
                assert!(!pair[0].headers.contains_key("authorization"));
                assert_eq!(
                    pair[1].path,
                    "/proxy/graphs/front/graphs/knowledge/queries/read"
                );
                assert_eq!(pair[1].headers["authorization"], "Bearer data-bearer");
                assert_eq!(
                    pair[1].headers[omnigraph_api_types::HTTP_API_CONTRACT_HEADER],
                    omnigraph_api_types::HTTP_API_CONTRACT
                );
            }
            server.assert_complete();
        })
        .await;
    }

    #[tokio::test]
    #[ignore = "nightly: waits out the real 5 s discovery bound"]
    async fn graph_http_discovery_has_its_own_five_second_bound() {
        let server = IntentApiFixture::with_response_delay(
            vec![contract_reply(200, json!(null))],
            std::time::Duration::from_millis(5_250),
        );
        crate::operator_routing::test_transport_scope(&[&server.origin], async {
            let http = GraphHttpClient::new(&server.origin).unwrap();
            let started = std::time::Instant::now();
            let error = remote_json_bounded::<Value>(
                &http,
                Method::GET,
                format!("{}/graphs", server.origin),
                None,
                Some("secret"),
                None,
                None,
            )
            .await
            .unwrap_err();
            assert!(started.elapsed() >= std::time::Duration::from_secs(5));
            assert!(started.elapsed() < std::time::Duration::from_secs(10));
            let contract = error.downcast_ref::<ApiContractError>().unwrap();
            assert!(!contract.request_dispatched);
            assert_eq!(contract.http_status, None);
            assert!(contract.error.contains("timed out"), "{error:?}");
            server.assert_complete();
        })
        .await;
    }

    #[tokio::test]
    async fn graph_http_discovery_preserves_connection_failure_without_credentials() {
        let server = IntentApiFixture::new(vec![]);
        let origin = server.origin.clone();
        crate::operator_routing::test_transport_scope(&[&origin], async {
            let mut endpoint = url::Url::parse(&server.origin).unwrap();
            endpoint.set_username("secret-user").unwrap();
            endpoint.set_password(Some("secret-password")).unwrap();
            endpoint.set_query(Some("api_key=secret-query"));
            drop(server);

            let http = crate::operator_routing::test_transport_scope(&[endpoint.as_str()], async {
                GraphHttpClient::new(endpoint.as_str())
            })
            .await
            .unwrap();
            let error = remote_json_bounded::<Value>(
                &http,
                Method::POST,
                remote_url(endpoint.as_str(), &["graphs", "knowledge", "change"], &[]).unwrap(),
                Some(json!({})),
                Some("secret-bearer"),
                None,
                None,
            )
            .await
            .unwrap_err();
            let contract = error.downcast_ref::<ApiContractError>().unwrap();
            assert!(!contract.request_dispatched);
            assert_eq!(
                contract.code,
                omnigraph_api_types::ErrorCode::ConnectionFailed
            );
            assert_eq!(contract.http_status, None);
            assert!(contract.error.contains("could not connect to"), "{error:?}");
            assert!(
                !contract
                    .error
                    .contains(omnigraph_api_types::HTTP_API_CONTRACT_HEADER)
            );
            assert!(!format!("{error:?}").contains("secret"));
            assert!(!serde_json::to_string(contract).unwrap().contains("secret"));
        })
        .await;
    }

    /// A `unix://` root's whole path names the socket: the server receives
    /// only the HTTP target after the root, with the same discovery, bearer
    /// and contract rules as over TCP. A URL outside the root is never sent.
    #[cfg(unix)]
    #[tokio::test]
    async fn graph_http_over_a_unix_socket_sends_root_relative_targets_issue_979() {
        let server = IntentApiFixture::graph(vec![contract_reply(200, json!({"ok": true}))]);
        crate::operator_routing::test_transport_scope(&[&server.origin], async {
            let gateway = crate::unix_gateway_fixture::UnixGateway::new(&server.origin);
            let root = gateway.url();
            let http = GraphHttpClient::new(&root).unwrap();
            crate::helpers::require_graph_segment("knowledge").unwrap();
            let base = remote_url(&root, &["graphs", "knowledge"], &[]).unwrap();
            let value: Value = remote_json_bounded(
                &http,
                Method::GET,
                remote_url(&base, &["branches", "etl/run 1"], &[("branch", "a b")]).unwrap(),
                None,
                Some("data-bearer"),
                None,
                None,
            )
            .await
            .unwrap();
            assert_eq!(value, json!({"ok": true}));
            let requests = server.requests();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[0].method, "HEAD");
            assert_eq!(requests[0].path, "/healthz");
            assert!(!requests[0].headers.contains_key("authorization"));
            assert_eq!(
                requests[1].path,
                "/graphs/knowledge/branches/etl%2Frun%201?branch=a+b"
            );
            assert_eq!(requests[1].headers["host"], "localhost");
            assert_eq!(requests[1].headers["authorization"], "Bearer data-bearer");
            assert_eq!(
                requests[1].headers[omnigraph_api_types::HTTP_API_CONTRACT_HEADER],
                omnigraph_api_types::HTTP_API_CONTRACT
            );
            assert_eq!(gateway.connections(), 2, "both requests used the socket");
            server.assert_complete();

            // `--graph` refuses anything but one plain segment before any URL is
            // composed; the transport still refuses a composed URL that climbs
            // out of the root.
            let refusal = crate::helpers::require_graph_segment("../..").unwrap_err();
            assert!(
                refusal
                    .to_string()
                    .contains("a graph name is one path segment"),
                "{refusal}"
            );
            for outside in [
                format!("{root}2/graphs"),
                remote_url(&format!("{root}/graphs/../.."), &["snapshot"], &[]).unwrap(),
            ] {
                let error = http.request(Method::GET, outside.clone()).unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("outside the Unix-socket server root"),
                    "{outside}: {error}"
                );
            }
            assert_eq!(server.requests().len(), 2);

            // Removing the socket fails discovery before the data request.
            drop(gateway);
            let error = remote_json_bounded::<Value>(
                &http,
                Method::GET,
                remote_url(&base, &["snapshot"], &[]).unwrap(),
                None,
                Some("data-bearer"),
                None,
                None,
            )
            .await
            .unwrap_err();
            let contract = error.downcast_ref::<ApiContractError>().unwrap();
            assert!(!contract.request_dispatched);
            assert_eq!(
                contract.code,
                omnigraph_api_types::ErrorCode::ConnectionFailed
            );
            assert!(
                contract.error.contains("could not connect to")
                    && contract.error.contains("(Unix socket)"),
                "{error:?}"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn graph_http_checks_json_ndjson_and_streams_before_exposing_any_body() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "{}\n").unwrap();
        let blob = BlobReadQuery {
            entity: omnigraph_api_types::EntityKind::Node,
            r#type: "Document".into(),
            id: "document-one".into(),
            property: "data".into(),
            branch: None,
            snapshot: None,
        };
        let forms = [
            "json",
            "ndjson",
            "baseline",
            "export",
            "blob-get",
            "blob-head",
        ];
        let mut replies = Vec::new();
        for _ in forms {
            for dispatched in [false, true] {
                if dispatched {
                    replies.push(contract_reply(200, json!(null)));
                }
                replies.push(IntentReply {
                    status: 200,
                    headers: vec![],
                    body: b"untrusted body must not escape\n".to_vec(),
                });
            }
        }
        let server = IntentApiFixture::new(replies);
        crate::operator_routing::test_transport_scope(&[&server.origin], async {
            let client = GraphClient::managed(
                &server.origin,
                "knowledge",
                crate::credential_sources::test_credential(&server.origin, "data-bearer"),
            )
            .unwrap();
            let mut served = 0;
            for form in forms {
                for dispatched in [false, true] {
                    let mut output = Vec::new();
                    let result = match form {
                        "json" => client
                            .invoke_named::<Value>("write", true, None, None, None, None, None)
                            .await
                            .map(|_| ()),
                        "ndjson" => client
                            .load(
                                "main",
                                None,
                                file.path().to_str().unwrap(),
                                LoadMode::Append,
                                &[],
                                &mut std::io::sink(),
                            )
                            .await
                            .map(|_| ()),
                        "baseline" => client
                            .change_baseline(
                                None,
                                &ChangeFilterArgs {
                                    kinds: &[],
                                    types: &[],
                                    ops: &[],
                                },
                                &mut output,
                            )
                            .await
                            .map(|_| ()),
                        "export" => client.export("main", &[], &mut output).await,
                        "blob-get" => client.blob_get(&blob, None, &mut output).await,
                        "blob-head" => client.blob_stat(&blob).await.map(|_| ()),
                        _ => unreachable!(),
                    };
                    let error = result.unwrap_err();
                    let contract = error
                        .downcast_ref::<ApiContractError>()
                        .unwrap_or_else(|| panic!("{form}: {error:?}"));
                    assert_eq!(contract.request_dispatched, dispatched, "{form}");
                    assert_eq!(contract.http_status, Some(200));
                    assert!(
                        output.is_empty(),
                        "{form} must validate before writing any bytes"
                    );
                    served += if dispatched { 2 } else { 1 };
                    assert_eq!(server.requests().len(), served, "{form}");
                }
            }
            server.assert_complete();
        })
        .await;
    }

    #[tokio::test]
    async fn graph_http_preserves_data_errors_without_following_redirects() {
        // These statuses exercise response forwarding and redirect refusal.
        // They are not reqwest's retryable HTTP/2 or HTTP/3 transport faults.
        let target = IntentApiFixture::new(vec![]);
        crate::operator_routing::test_transport_scope(&[&target.origin], async {
            for status in [302, 429, 503] {
                let mut reply = contract_reply(status, json!({"error":"stop"}));
                reply
                    .headers
                    .push(("Location".into(), target.origin.clone()));
                let server = IntentApiFixture::graph(vec![reply]);
                crate::operator_routing::test_transport_scope(&[&server.origin], async {
                    let http = GraphHttpClient::new(&server.origin).unwrap();
                    let error = remote_json_bounded::<Value>(
                        &http,
                        Method::POST,
                        format!("{}/graphs/knowledge/mutate", server.origin),
                        Some(json!({})),
                        Some("data-bearer"),
                        None,
                        None,
                    )
                    .await
                    .unwrap_err();
                    assert!(error.downcast_ref::<RemoteErrorCli>().is_some());
                    assert_eq!(
                        server.requests().len(),
                        2,
                        "one discovery and one data request"
                    );
                    server.assert_complete();
                })
                .await;
            }
            assert!(target.requests().is_empty());
        })
        .await;
    }

    #[tokio::test]
    async fn command_outcome_keeps_earlier_effects_and_scopes_independent_invocations() {
        #[derive(Clone, Copy)]
        enum Refusal {
            Busy,
            Condition,
            Denied,
        }
        async fn attempt(
            earlier_request: bool,
            read_refusal: bool,
            kind: Refusal,
        ) -> crate::command_outcome::Failure {
            let conditional = matches!(kind, Refusal::Condition);
            let mut refusal = match kind {
                Refusal::Busy => contract_reply(
                    429,
                    json!({"error":"actor is busy", "code":"too_many_requests"}),
                ),
                Refusal::Condition => contract_reply(
                    412,
                    json!({"error":"head changed", "precondition_failure":{"expected":"head-a","actual":"head-b"}}),
                ),
                Refusal::Denied => contract_reply(
                    403,
                    json!({"error":"change denied by current policy", "code":"forbidden"}),
                ),
            };
            refusal
                .headers
                .push(("Retry-After".into(), "Wed, 21 Oct 2026 07:28:00 GMT".into()));
            let replies = if earlier_request {
                vec![contract_reply(200, json!({"created":true})), refusal]
            } else {
                vec![refusal]
            };
            let server = IntentApiFixture::graph(replies);
            crate::operator_routing::test_transport_scope(&[&server.origin], async {
                let http = GraphHttpClient::new(&server.origin).unwrap();
                let (error, evidence) = crate::command_outcome::observe(
                    crate::command_outcome::CommandKind::Write,
                    async {
                        if earlier_request {
                            remote_json_bounded::<Value>(
                                &http,
                                Method::POST,
                                format!("{}/graphs/knowledge/branches", server.origin),
                                Some(json!({"name":"review"})),
                                None,
                                None,
                                None,
                            )
                            .await
                            .unwrap();
                        }
                        remote_json_bounded::<Value>(
                            &http,
                            if read_refusal {
                                Method::GET
                            } else {
                                Method::POST
                            },
                            format!("{}/graphs/knowledge/mutate", server.origin),
                            Some(json!({"query":"mutation m() {}"})),
                            None,
                            conditional.then_some("head-a"),
                            None,
                        )
                        .await
                        .unwrap_err()
                    },
                )
                .await;
                assert_eq!(
                    server.workflow_requests().len(),
                    if earlier_request { 2 } else { 1 }
                );
                server.assert_complete();
                crate::command_outcome::Failure::classify(error, evidence)
            })
            .await
        }
        // Poll concurrently: invocation evidence must never leak to a peer.
        let (compound, single) = tokio::join!(
            attempt(true, false, Refusal::Busy),
            attempt(false, false, Refusal::Busy)
        );
        assert_eq!(compound.exit, 2);
        assert_eq!(single.exit, 75);
        assert_eq!(
            serde_json::to_value(compound).unwrap()["disposition"],
            json!({
                "effects":"unknown", "action":"reconcile"
            })
        );
        let single = serde_json::to_value(single).unwrap();
        assert_eq!(single["retry_after"], "Wed, 21 Oct 2026 07:28:00 GMT");
        assert_eq!(
            single["disposition"],
            json!({
                "effects":"none", "action":"retry"
            })
        );
        // A later read's typed refusal cannot erase an earlier successful
        // write; likewise a later conditional refusal or policy denial closes
        // only its request.
        for (read_refusal, kind) in [
            (true, Refusal::Busy),
            (false, Refusal::Condition),
            (true, Refusal::Condition),
            (false, Refusal::Denied),
        ] {
            let compound = attempt(true, read_refusal, kind).await;
            assert_eq!(compound.exit, 2);
            assert_eq!(
                serde_json::to_value(compound).unwrap()["disposition"]["effects"],
                "unknown"
            );
        }
        let conditional = attempt(false, false, Refusal::Condition).await;
        assert_eq!(conditional.exit, 4);
        assert_eq!(
            serde_json::to_value(conditional).unwrap()["disposition"],
            json!({"effects":"none","action":"refresh"})
        );
        let denied = attempt(false, false, Refusal::Denied).await;
        assert_eq!(denied.exit, 1);
        assert_eq!(
            serde_json::to_value(denied).unwrap()["disposition"],
            json!({"effects":"none","action":"refresh"})
        );
    }

    #[tokio::test]
    #[ignore = "nightly: waits out the real 30 s managed deadline for five mutation forms"]
    async fn managed_mutations_use_thirty_second_deadline_without_retrying() {
        // Exercise every mutation request owner through actual HTTP. Receipts
        // can arrive after ten seconds, but the total thirty-second deadline
        // still bounds uncertain writes without replaying them.
        futures::future::join_all(
            [
                "ad-hoc",
                "conditional",
                "branch",
                "stored",
                "stored-conditional",
            ]
            .into_iter()
            .flat_map(|form| {
                [
                    (form, std::time::Duration::from_millis(10_250), false),
                    (form, std::time::Duration::from_millis(30_250), true),
                ]
            })
            .map(|(form, delay, expect_timeout)| {
                let commit = json!({
                    "graph_commit_id": "head-after", "graph_branch": "main",
                    "graph_manifest_version": 7, "parent_commit_id": "head-before",
                    "merged_parent_commit_id": "head-source",
                    "actor_id": "principal:alice", "created_at": 12345,
                    "published": true, "kind": "published", "root_commit_id": null
                });
                let mut reply = json!({
                    "branch": "main", "query_name": "m", "affected_nodes": 1,
                    "affected_edges": 0, "actor_id": "principal:alice", "commit": commit
                });
                if form == "branch" {
                    // A branch create publishes no graph commit: the server
                    // answers `commit: null` with the `created` outcome.
                    reply["branch"] = json!("review");
                    reply["query_name"] = json!("branch create");
                    reply["affected_nodes"] = json!(0);
                    reply["commit"] = Value::Null;
                    reply["outcome"] = json!({
                        "kind": "created",
                        "from": "main",
                        "name": "review",
                        "from_commit_id": "head-before"
                    });
                }
                let server = IntentApiFixture::graph_with_response_delay(
                    vec![IntentReply::json(200, reply)],
                    delay,
                );
                let client =
                    crate::operator_routing::test_transport_scope_sync(&[&server.origin], || {
                        GraphClient::managed(
                            &server.origin,
                            "knowledge",
                            crate::credential_sources::test_credential(
                                &server.origin,
                                "data-credential",
                            ),
                        )
                    })
                    .unwrap();
                // Finish synchronous client setup before join_all polls requests.
                async move {
                    let started = std::time::Instant::now();
                    let (result, path) = match form {
                        "branch" => (
                            client
                                .branch_write_statement(
                                    "branch create review from main",
                                    BranchWrite::Create {
                                        name: "review".into(),
                                        from: Some(BranchCreateFrom::Branch("main".into())),
                                    },
                                    &[],
                                    &mut std::io::sink(),
                                )
                                .await,
                            "/graphs/knowledge/mutate",
                        ),
                        "stored" | "stored-conditional" => (
                            client
                                .invoke_named::<ChangeOutput>(
                                    "m",
                                    true,
                                    None,
                                    Some("main".into()),
                                    None,
                                    None,
                                    (form == "stored-conditional").then_some("head-before"),
                                )
                                .await,
                            if form == "stored-conditional" {
                                "/graphs/knowledge/queries/m/if-graph-commit"
                            } else {
                                "/graphs/knowledge/queries/m"
                            },
                        ),
                        _ => (
                            client
                                .mutate(
                                    Some("main"),
                                    None,
                                    "mutation m() {}",
                                    Some("m"),
                                    None,
                                    (form == "conditional").then_some("head-before"),
                                    &[],
                                    &mut std::io::sink(),
                                )
                                .await,
                            if form == "conditional" {
                                "/graphs/knowledge/mutate/if-graph-commit"
                            } else {
                                "/graphs/knowledge/mutate"
                            },
                        ),
                    };
                    if !expect_timeout {
                        let result = result.unwrap_or_else(|error| panic!("{form}: {error}"));
                        assert!(started.elapsed() >= std::time::Duration::from_secs(10));
                        if form == "branch" {
                            assert!(result.commit.is_none(), "{form}");
                            assert_eq!(
                                serde_json::to_value(&result.outcome).unwrap(),
                                json!({
                                    "kind": "created", "from": "main", "name": "review",
                                    "from_commit_id": "head-before"
                                })
                            );
                        } else {
                            assert_eq!(serde_json::to_value(result.commit).unwrap(), commit);
                        }
                        assert_eq!(result.actor_id.as_deref(), Some("principal:alice"));
                    } else {
                        let error =
                            result.expect_err("mutation must stop at its thirty-second deadline");
                        assert!(
                            error
                                .downcast_ref::<reqwest::Error>()
                                .is_some_and(reqwest::Error::is_timeout),
                            "{form}: {error}"
                        );
                        assert!(started.elapsed() >= std::time::Duration::from_secs(30));
                    }
                    let requests = server.workflow_requests();
                    assert_eq!(requests.len(), 1, "{form} must not retry");
                    assert_eq!(requests[0].path, path);
                    assert_eq!(
                        requests[0].headers["authorization"],
                        "Bearer data-credential"
                    );
                    if form.ends_with("conditional") {
                        assert_eq!(
                            requests[0].headers["omnigraph-if-graph-commit"],
                            "head-before"
                        );
                    }
                    if form.starts_with("stored") {
                        assert_eq!(requests[0].body["expect_mutation"], true);
                    }
                    server.assert_complete();
                }
            }),
        )
        .await;
    }

    #[tokio::test]
    #[ignore = "nightly: waits out the real 30 s managed deadline for four read operations"]
    async fn managed_reads_use_thirty_second_deadline_without_retrying() {
        futures::future::join_all(
            ["ad-hoc", "stored", "commit-list", "commit-show"]
                .into_iter()
                .flat_map(|operation| {
                    [
                        (operation, std::time::Duration::from_millis(10_250), false),
                        (operation, std::time::Duration::from_millis(30_250), true),
                    ]
                })
                .map(|(operation, delay, expect_timeout)| {
                    let commit = json!({
                        "graph_commit_id": "commit-a", "graph_branch": "main",
                        "graph_manifest_version": 7, "parent_commit_id": "prior",
                        "merged_parent_commit_id": null, "actor_id": "principal:alice",
                        "created_at": 12345, "published": true, "kind": "published",
                        "root_commit_id": null
                    });
                    let reply = match operation {
                        "commit-list" => json!({"commits": [commit]}),
                        "commit-show" => commit,
                        _ => json!({
                            "query_name": "q", "target": {"branch":"main", "snapshot":null},
                            "row_count": 1, "columns": ["value"], "rows": [{"value":42}],
                            "graph_commit_id": "head"
                        }),
                    };
                    let server = IntentApiFixture::graph_with_response_delay(
                        vec![IntentReply::json(200, reply.clone())],
                        delay,
                    );
                    let client = crate::operator_routing::test_transport_scope_sync(
                        &[&server.origin],
                        || {
                            GraphClient::managed(
                                &server.origin,
                                "knowledge",
                                crate::credential_sources::test_credential(
                                    &server.origin,
                                    "data-credential",
                                ),
                            )
                        },
                    )
                    .unwrap();
                    // Finish synchronous client setup before join_all polls requests.
                    async move {
                        let started = std::time::Instant::now();
                        let (result, path) = match operation {
                            "stored" => (
                                client
                                    .invoke_named::<ReadOutput>(
                                        "q",
                                        false,
                                        None,
                                        Some("main".into()),
                                        None,
                                        None,
                                        None,
                                    )
                                    .await
                                    .map(|output| serde_json::to_value(output).unwrap()),
                                "/graphs/knowledge/queries/q",
                            ),
                            "commit-list" => (
                                client
                                    .list_commits(Some("main"))
                                    .await
                                    .map(|output| serde_json::to_value(output).unwrap()),
                                "/graphs/knowledge/commits?branch=main",
                            ),
                            "commit-show" => (
                                client
                                    .get_commit("commit-a")
                                    .await
                                    .map(|output| serde_json::to_value(output).unwrap()),
                                "/graphs/knowledge/commits/commit-a",
                            ),
                            _ => (
                                client
                                    .query(
                                        Some(ReadTarget::branch("main")),
                                        "query q() {}",
                                        Some("q"),
                                        None,
                                        &[],
                                    )
                                    .await
                                    .map(|output| serde_json::to_value(output).unwrap()),
                                "/graphs/knowledge/query",
                            ),
                        };
                        if expect_timeout {
                            let error =
                                result.expect_err("read must stop at its thirty-second deadline");
                            assert!(
                                error
                                    .downcast_ref::<reqwest::Error>()
                                    .is_some_and(reqwest::Error::is_timeout),
                                "{operation}: {error}"
                            );
                            assert!(started.elapsed() >= std::time::Duration::from_secs(30));
                        } else {
                            let output =
                                result.unwrap_or_else(|error| panic!("{operation}: {error}"));
                            assert!(started.elapsed() >= std::time::Duration::from_secs(10));
                            assert_eq!(output, reply);
                        }
                        let requests = server.workflow_requests();
                        assert_eq!(requests.len(), 1, "read must not retry");
                        assert_eq!(requests[0].path, path);
                        assert_eq!(
                            requests[0].headers["authorization"],
                            "Bearer data-credential"
                        );
                        server.assert_complete();
                    }
                }),
        )
        .await;
    }

    #[tokio::test]
    async fn process_setting_is_refused_before_any_request_is_sent() {
        let server = IntentApiFixture::new(vec![]);
        crate::operator_routing::test_transport_scope(&[&server.origin], async {
            let client = GraphClient::managed(
                &server.origin,
                "knowledge",
                crate::credential_sources::test_credential(&server.origin, "data-credential"),
            )
            .unwrap();
            let settings = parse_set_flags(&["stage_write_concurrency=4".to_string()]).unwrap();
            const REFUSAL: &str = "setting `stage_write_concurrency` is a process setting; it is \
                               read from the server's environment, not from a request";
            let refused = [
                (
                    "query",
                    client
                        .query(
                            Some(ReadTarget::branch("main")),
                            "query q() {}",
                            Some("q"),
                            None,
                            &settings,
                        )
                        .await
                        .map(|_| ()),
                ),
                (
                    "mutate",
                    client
                        .mutate(
                            Some("main"),
                            None,
                            "mutation m() {}",
                            Some("m"),
                            None,
                            None,
                            &settings,
                            &mut std::io::sink(),
                        )
                        .await
                        .map(|_| ()),
                ),
                (
                    "branch list",
                    client
                        .branch_list_statement("branch list", &settings)
                        .await
                        .map(|_| ()),
                ),
                (
                    "branch merge",
                    client
                        .branch_merge(
                            "review",
                            "main",
                            false,
                            false,
                            false,
                            &settings,
                            &mut std::io::sink(),
                        )
                        .await
                        .map(|_| ()),
                ),
                (
                    "changes poll",
                    client
                        .poll_changes_page(
                            Some("main"),
                            None,
                            None,
                            None,
                            ChangePageLimits {
                                limit: None,
                                max_spool_bytes: DEFAULT_SPOOL_BYTES,
                            },
                            &ChangeFilterArgs {
                                kinds: &[],
                                types: &[],
                                ops: &[],
                            },
                            &settings,
                        )
                        .await
                        .map(|_| ()),
                ),
            ];
            for (owner, result) in refused {
                let error = result.expect_err(owner);
                assert_eq!(error.to_string(), REFUSAL, "{owner}");
            }
            assert!(
                server.requests().is_empty(),
                "the scope refusal precedes the round trip"
            );
            server.assert_complete();
        })
        .await;
    }

    #[tokio::test]
    async fn request_setting_travels_in_the_settings_field_of_query_mutate_and_merge() {
        let read = json!({
            "query_name": "q", "target": {"branch":"main", "snapshot":null},
            "row_count": 0, "columns": [], "rows": [], "graph_commit_id": "head"
        });
        let change = json!({
            "branch": "main", "query_name": "m", "affected_nodes": 1,
            "affected_edges": 0, "actor_id": "principal:alice", "commit": {
                "graph_commit_id": "head-after", "graph_branch": "main",
                "graph_manifest_version": 7, "parent_commit_id": "head-before",
                "merged_parent_commit_id": null,
                "actor_id": "principal:alice", "created_at": 12345,
                "published": true, "kind": "published", "root_commit_id": null
            }
        });
        let merged = json!({
            "source": "review", "target": "main", "outcome": "merged",
            "actor_id": "principal:alice", "commit": {
                "graph_commit_id": "merge", "graph_branch": null,
                "graph_manifest_version": 8, "parent_commit_id": "target",
                "merged_parent_commit_id": "source",
                "actor_id": "principal:alice", "created_at": 12345,
                "published": true, "kind": "published", "root_commit_id": null
            }
        });
        let server = IntentApiFixture::graph(vec![
            IntentReply::json(200, read),
            IntentReply::json(200, change.clone()),
            IntentReply::json(200, change.clone()),
            IntentReply::json(200, merged),
            IntentReply::json(200, change.clone()),
            IntentReply::json(200, change.clone()),
            IntentReply::json(200, change),
        ]);
        crate::operator_routing::test_transport_scope(&[&server.origin], async {
            let client = GraphClient::managed(
                &server.origin,
                "knowledge",
                crate::credential_sources::test_credential(&server.origin, "data-credential"),
            )
            .unwrap();
            let settings = parse_set_flags(&[
                "merge_lineage=off".to_string(),
                "ann_nprobes=1".to_string(),
                "write_max_bytes=4093".to_string(),
            ])
            .unwrap();
            client
                .query(
                    Some(ReadTarget::branch("main")),
                    "query q() {}",
                    Some("q"),
                    None,
                    &settings,
                )
                .await
                .unwrap();
            client
                .mutate(
                    Some("main"),
                    None,
                    "mutation m() {}",
                    Some("m"),
                    None,
                    None,
                    &settings,
                    &mut std::io::sink(),
                )
                .await
                .unwrap();
            client
                .mutate(
                    Some("review"),
                    Some("main"),
                    "mutation m() {}",
                    Some("m"),
                    None,
                    Some("head-before"),
                    &settings,
                    &mut std::io::sink(),
                )
                .await
                .unwrap();
            client
                .branch_merge(
                    "review",
                    "main",
                    false,
                    false,
                    false,
                    &settings,
                    &mut std::io::sink(),
                )
                .await
                .unwrap();

            client
                .mutate(
                    Some("main"),
                    None,
                    "mutation m() {}",
                    Some("m"),
                    None,
                    None,
                    &[],
                    &mut std::io::sink(),
                )
                .await
                .unwrap();
            for from in [Some("main".to_string()), None] {
                client
                    .invoke_named::<ChangeOutput>(
                        "m",
                        true,
                        None,
                        Some("review".into()),
                        from,
                        None,
                        None,
                    )
                    .await
                    .unwrap();
            }
            let requests = server.workflow_requests();
            assert_eq!(requests.len(), 7);
            assert_eq!(requests[5].path, "/graphs/knowledge/queries/m");
            assert_eq!(requests[5].body["branch"], "review");
            assert_eq!(
                requests[5].body["from"], "main",
                "a stored mutation carries the base its command named"
            );
            assert_eq!(requests[4].path, "/graphs/knowledge/mutate");
            assert_eq!(requests[4].body["query"], "mutation m() {}");
            assert_eq!(requests[4].body["name"], "m");
            assert!(requests[4].body.get("query_source").is_none());
            assert!(requests[4].body.get("query_name").is_none());
            assert!(requests[4].body.get("settings").is_none());
            for plain in [1, 4, 6] {
                assert!(
                    requests[plain].body.get("from").is_none(),
                    "a request that names no base sends no `from` key, so a server that \
                     predates the field accepts it"
                );
            }
            assert_eq!(requests[2].body["branch"], "review");
            assert_eq!(requests[2].body["from"], "main");
            let field = json!({"merge_lineage": "off", "ann_nprobes": 1, "write_max_bytes": 4093});
            assert_eq!(requests[0].path, "/graphs/knowledge/query");
            assert_eq!(requests[0].body["settings"], field);
            assert_eq!(
                requests[1].path, "/graphs/knowledge/mutate",
                "mutations use the canonical route"
            );
            assert_eq!(requests[1].body["settings"], field);
            assert!(
                !requests[1]
                    .headers
                    .contains_key("omnigraph-if-graph-commit")
            );
            assert_eq!(requests[2].path, "/graphs/knowledge/mutate/if-graph-commit");
            assert_eq!(
                requests[2].headers["omnigraph-if-graph-commit"],
                "head-before"
            );
            assert_eq!(requests[2].body["settings"], field);
            assert_eq!(requests[3].path, "/graphs/knowledge/branches/merge");
            assert_eq!(requests[3].body["settings"], field);
            server.assert_complete();
        })
        .await;
    }

    #[test]
    fn remote_load_request_has_its_own_deadline_and_exact_input_bound() {
        let file = tempfile::NamedTempFile::new().unwrap();
        file.as_file().set_len(32 * 1024 * 1024).unwrap();
        assert_eq!(
            read_remote_load_data(file.path().to_str().unwrap())
                .unwrap()
                .len(),
            32 * 1024 * 1024
        );
        file.as_file().set_len(32 * 1024 * 1024 + 1).unwrap();
        assert!(
            read_remote_load_data(file.path().to_str().unwrap())
                .unwrap_err()
                .to_string()
                .contains("32 MiB")
        );
        let request = load_request(
            reqwest::Client::new().post("https://data.example"),
            "{}\n".into(),
        )
        .build()
        .unwrap();
        assert_eq!(
            request.headers()[reqwest::header::CONTENT_TYPE],
            "application/x-ndjson"
        );
        assert_eq!(request.body().unwrap().as_bytes(), Some(b"{}\n".as_slice()));
    }

    /// One deadline policy: the managed transport bounds each request by
    /// its kind, a self-hosted one by none, and every merge request, published
    /// or previewed by either route, is of the data kind (#1457).
    #[test]
    fn managed_request_deadline_follows_its_kind_and_every_merge_is_data_issue_1457() {
        use std::time::Duration;
        let url = || "https://data.example/graphs/knowledge/query".to_owned();
        for (http, deadline, expected) in [
            (
                GraphHttpClient::managed("https://data.example").unwrap(),
                RequestDeadline::Standard,
                Some(Duration::from_secs(30)),
            ),
            (
                GraphHttpClient::managed("https://data.example").unwrap(),
                RequestDeadline::Data,
                Some(Duration::from_secs(300)),
            ),
            (
                GraphHttpClient::new("https://data.example").unwrap(),
                RequestDeadline::Data,
                None,
            ),
            (
                GraphHttpClient::new("https://data.example").unwrap(),
                RequestDeadline::Standard,
                None,
            ),
        ] {
            let request = http
                .request_within(Method::POST, url(), deadline)
                .unwrap()
                .build()
                .unwrap();
            assert_eq!(request.timeout().copied(), expected, "{deadline:?}");
        }
        // `request` is the standard kind, and Blob delivery keeps no deadline.
        let managed = GraphHttpClient::managed("https://data.example").unwrap();
        let request = managed
            .request(Method::POST, url())
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(request.timeout().copied(), Some(Duration::from_secs(30)));
        let blob = managed.blob_delivery().unwrap();
        let request = blob
            .request_within(Method::GET, url(), RequestDeadline::Data)
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(request.timeout(), None);

        assert_eq!(MERGE_DEADLINE, RequestDeadline::Data);
        let into = Some("main".to_owned());
        for (write, expected) in [
            (
                BranchWrite::Merge {
                    source: "review".into(),
                    into: into.clone(),
                    as_commit: false,
                },
                RequestDeadline::Data,
            ),
            (
                BranchWrite::Merge {
                    source: "review".into(),
                    into: into.clone(),
                    as_commit: true,
                },
                RequestDeadline::Data,
            ),
            (
                BranchWrite::Create {
                    name: "review".into(),
                    from: None,
                },
                RequestDeadline::Standard,
            ),
            (
                BranchWrite::Delete {
                    name: "review".into(),
                },
                RequestDeadline::Standard,
            ),
        ] {
            assert_eq!(branch_write_deadline(&write), expected, "{write:?}");
        }
        for (read, expected) in [
            (
                BranchRead::MergeDryRun {
                    source: "review".into(),
                    into: into.clone(),
                },
                RequestDeadline::Data,
            ),
            (
                BranchRead::MergeBase {
                    source: "review".into(),
                    into: into.clone(),
                },
                RequestDeadline::Standard,
            ),
            (
                BranchRead::Diff {
                    sides: omnigraph_compiler::query::ast::BranchDiffSides::Branch {
                        source: "review".into(),
                        into,
                    },
                    page: Default::default(),
                },
                RequestDeadline::Standard,
            ),
        ] {
            assert_eq!(branch_read_deadline(&read), expected, "{read:?}");
        }
    }

    #[tokio::test]
    #[ignore = "nightly: waits out the real 30 s managed deadline for four merge forms"]
    async fn managed_branch_merge_outlives_the_thirty_second_deadline_issue_1457() {
        // The server answers each merge, published or previewed, through the
        // dedicated route or a GQ statement, at 30.25 s: past the standard
        // thirty seconds and well inside the data deadline every merge gets.
        // Before #1457 the CLI gave up at 30 s, so a published merge was
        // reported with unknown effects and a preview failed.
        let commit = json!({
            "graph_commit_id": "head-after", "graph_branch": "main",
            "graph_manifest_version": 7, "parent_commit_id": "head-before",
            "merged_parent_commit_id": "head-source",
            "actor_id": "principal:alice", "created_at": 12345,
            "published": true, "kind": "published", "root_commit_id": null
        });
        futures::future::join_all(
            ["route", "route-dry-run", "statement", "statement-dry-run"]
                .into_iter()
                .map(|form| {
                    let reply = match form {
                        "route" => json!({
                            "source": "review", "target": "main", "outcome": "merged",
                            "commit": commit, "actor_id": "principal:alice"
                        }),
                        "route-dry-run" => json!({
                            "source": "review", "target": "main", "outcome": "merged",
                            "commit": null, "actor_id": "principal:alice", "dry_run": true
                        }),
                        "statement" => json!({
                            "branch": "main", "query_name": "branch merge",
                            "affected_nodes": 0, "affected_edges": 0,
                            "actor_id": "principal:alice", "commit": commit,
                            "outcome": {
                                "kind": "merged", "source": "review", "target": "main",
                                "merge": "fast_forward"
                            }
                        }),
                        _ => json!({
                            "query_name": "branch merge dry run",
                            "target": {"branch": null, "snapshot": null},
                            "row_count": 1, "columns": ["source", "target", "outcome"],
                            "rows": [{"source": "review", "target": "main", "outcome": "merged"}]
                        }),
                    };
                    let server = IntentApiFixture::graph_with_response_delay(
                        vec![IntentReply::json(200, reply)],
                        std::time::Duration::from_millis(30_250),
                    );
                    let client = crate::operator_routing::test_transport_scope_sync(
                        &[&server.origin],
                        || {
                            GraphClient::managed(
                                &server.origin,
                                "knowledge",
                                crate::credential_sources::test_credential(
                                    &server.origin,
                                    "data-credential",
                                ),
                            )
                        },
                    )
                    .unwrap();
                    let commit = commit.clone();
                    // Finish synchronous client setup before join_all polls requests.
                    async move {
                        let started = std::time::Instant::now();
                        let (result, path) = match form {
                            "route" | "route-dry-run" => (
                                client
                                    .branch_merge(
                                        "review",
                                        "main",
                                        false,
                                        false,
                                        form == "route-dry-run",
                                        &[],
                                        &mut std::io::sink(),
                                    )
                                    .await
                                    .map(|output| serde_json::to_value(output).unwrap()),
                                "/graphs/knowledge/branches/merge",
                            ),
                            "statement" => (
                                client
                                    .branch_write_statement(
                                        "branch merge review into main",
                                        BranchWrite::Merge {
                                            source: "review".into(),
                                            into: Some("main".into()),
                                            as_commit: false,
                                        },
                                        &[],
                                        &mut std::io::sink(),
                                    )
                                    .await
                                    .map(|output| serde_json::to_value(output).unwrap()),
                                "/graphs/knowledge/mutate",
                            ),
                            _ => (
                                client
                                    .branch_read_statement(
                                        "branch merge review into main dry run",
                                        BranchRead::MergeDryRun {
                                            source: "review".into(),
                                            into: Some("main".into()),
                                        },
                                        &[],
                                    )
                                    .await
                                    .map(|output| serde_json::to_value(output).unwrap()),
                                "/graphs/knowledge/query",
                            ),
                        };
                        let elapsed = started.elapsed();
                        let output = result.unwrap_or_else(|error| {
                            panic!(
                                "{form} answered at 30.25 s was cut off after {elapsed:?}: {error}"
                            )
                        });
                        assert!(elapsed >= std::time::Duration::from_secs(30), "{form}");
                        match form {
                            "route" | "statement" => assert_eq!(output["commit"], commit),
                            "route-dry-run" => {
                                assert_eq!(output["dry_run"], true);
                                assert_eq!(output["commit"], Value::Null);
                            }
                            _ => assert_eq!(output["rows"][0]["outcome"], "merged"),
                        }
                        let requests = server.workflow_requests();
                        assert_eq!(requests.len(), 1, "{form} must not be retried");
                        assert_eq!(requests[0].path, path);
                        if form == "route-dry-run" {
                            assert_eq!(requests[0].body["dry_run"], true);
                        }
                        server.assert_complete();
                    }
                }),
        )
        .await;
    }

    fn content_range_headers(value: &'static str) -> reqwest::header::HeaderMap {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(CONTENT_RANGE, value.parse().unwrap());
        headers
    }

    fn server_target(endpoint: &str) -> ResolvedTarget {
        ResolvedTarget::new(
            TargetBinding::Server {
                endpoint: endpoint.into(),
                auth: crate::targets::ServerAuth::Anonymous,
                default_graph: Some("ignored".into()),
            },
            crate::targets::TargetProvenance::Inline {
                address: endpoint.into(),
            },
        )
    }
    #[tokio::test]
    async fn registry_uses_the_captured_base_without_discovery_or_graph_default() {
        let target = server_target("http://server.invalid:9/");
        let client = GraphClient::registry_from_target(
            &InvocationConfig::at(None, None),
            &target,
            &mut std::io::sink(),
        )
        .await
        .unwrap();
        assert_eq!(client.uri(), "http://server.invalid:9/");
        assert!(client.is_remote());
    }

    #[test]
    fn content_range_must_cover_the_exact_requested_or_eof_clamped_length() {
        let exact = BlobRangeRequest::new(Some(0), Some(6)).unwrap().unwrap();
        validate_content_range(&content_range_headers("bytes 0-5/100"), exact, 6).unwrap();
        assert!(
            validate_content_range(&content_range_headers("bytes 0-2/100"), exact, 3).is_err(),
            "a self-consistent but truncated 206 must not be accepted as the requested range"
        );

        let clamped = BlobRangeRequest::new(Some(98), Some(6)).unwrap().unwrap();
        validate_content_range(&content_range_headers("bytes 98-99/100"), clamped, 2).unwrap();

        let open = BlobRangeRequest::new(Some(97), None).unwrap().unwrap();
        validate_content_range(&content_range_headers("bytes 97-99/100"), open, 3).unwrap();
    }
}
