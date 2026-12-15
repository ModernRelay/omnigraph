//! Conservative evidence for one CLI invocation, and the outcome and exit its
//! failure reports. This is caller bookkeeping, never engine settlement or
//! durable operation authority.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use color_eyre::Report;
use omnigraph_api_types::{
    DispositionAction as Action, DispositionEffects as Effects, DispositionOutput, ErrorCode,
    ErrorOutput,
};
use reqwest::StatusCode;
use serde::Serialize;

use crate::cli::{
    BlobCommand, BranchCommand, Cli, Command, CommitCommand, GraphsCommand, QueriesCommand,
    SchemaCommand,
};
use crate::graph_http::ApiContractError;
use crate::helpers::{
    ContradictoryReply, MissingCredential, PreconditionFailedCli, RemoteErrorCli,
};

/// What a command can change, which decides how its failure reads.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommandKind {
    /// A data write: its own requests and opens decide whether it may have
    /// had effects.
    #[default]
    Write,
    /// A read, which changes nothing: its failure never leaves effects.
    Read,
}

/// The effect preceding the current embedded write. A claim confirms its
/// manifest version; building clone storage can leave its marker behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PriorWrite {
    StorageSetup,
    PublishedClaim,
}

#[derive(Default, Debug, Clone)]
pub(crate) struct Evidence {
    kind: CommandKind,
    dispatched: usize,
    writable_open: bool,
    prior_write: Option<PriorWrite>,
    last_request_effectful: bool,
    http_status: Option<u16>,
    retry_after: Option<String>,
}

impl Evidence {
    pub(crate) fn has_no_effects(&self) -> bool {
        self.dispatched == 0 && !self.writable_open
    }
}

tokio::task_local! {
    static COMMAND: Arc<Mutex<Evidence>>;
}

/// The kind of a command whose failure reports an outcome. Commands with
/// their own failure reports (`lint`, `queries validate`, the target and
/// credential commands, the MCP bridge, which answers each relayed request
/// itself, cluster and managed commands) and other maintenance commands report
/// none yet. The match is exhaustive, so a
/// new command declares how its failure reads.
pub(crate) fn kind(cli: &Cli) -> Option<CommandKind> {
    use CommandKind::{Read, Write};
    match &cli.command {
        // An alias invokes a stored query as a read; the server refuses a
        // mutation behind one before it runs.
        Command::Catalogue(_)
        | Command::Query(_)
        | Command::Alias(_)
        | Command::Snapshot(_)
        | Command::Export(_)
        | Command::Diff(_)
        | Command::Changes { .. }
        | Command::Access(_) => Some(Read),
        Command::Load(_) | Command::Mutate(_) => Some(Write),
        Command::Cleanup(args) if args.confirm => Some(Write),
        Command::Branch { command, .. } => Some(match command {
            // A dry run is a read of both branches; it writes nothing.
            BranchCommand::Merge { dry_run: true, .. } => Read,
            BranchCommand::Create { .. }
            | BranchCommand::Delete { .. }
            | BranchCommand::Merge { .. } => Write,
            BranchCommand::List { .. }
            | BranchCommand::Diff { .. }
            | BranchCommand::MergeBase { .. } => Read,
        }),
        Command::Commit { command, .. } => Some(match command {
            CommitCommand::Publish { .. } | CommitCommand::Drop { .. } => Write,
            CommitCommand::List { .. }
            | CommitCommand::Show { .. }
            | CommitCommand::Changes { .. } => Read,
        }),
        Command::Schema { command, .. } => match command {
            SchemaCommand::Apply { .. } => Some(Write),
            SchemaCommand::Plan { .. } | SchemaCommand::Show { .. } => Some(Read),
            SchemaCommand::UpgradeSystemColumns { .. } => None,
        },
        Command::Blob { command, .. } => Some(match command {
            BlobCommand::Put { .. } | BlobCommand::Clear { .. } => Write,
            BlobCommand::Get { .. } | BlobCommand::Stat { .. } => Read,
        }),
        Command::Queries { command, .. } => match command {
            QueriesCommand::List { .. } => Some(Read),
            QueriesCommand::Validate { .. } => None,
        },
        Command::Graphs { command, .. } => match command {
            GraphsCommand::List { .. } => Some(Read),
        },
        Command::Organization { .. }
        | Command::Init(_)
        | Command::Upgrade(_)
        | Command::Optimize(_)
        | Command::Index { .. }
        | Command::RebuildFullTextIndexes(_)
        | Command::Cleanup(_)
        | Command::Lint(_)
        | Command::Cluster { .. }
        | Command::Policy { .. }
        | Command::Embed(_)
        | Command::Login { .. }
        | Command::Logout { .. }
        | Command::Target { .. }
        | Command::Config { .. }
        | Command::Credential { .. }
        | Command::Mcp(_)
        | Command::Studio(_)
        | Command::Skill { .. }
        | Command::Version { .. } => None,
    }
}

/// Commands whose requests are observed without a classified outcome: a
/// served cluster command reports its own failures, but a refused `--as`
/// assertion still exits as the condition it is.
pub(crate) fn observed_unclassified(cli: &Cli) -> bool {
    matches!(&cli.command, Command::Cluster { .. })
}

/// Whether `error` is a refused `--as` assertion and nothing the command sent
/// before it could have had effects. The server refuses the assertion before
/// any effect whatever the method, so the refused request ran nothing.
pub(crate) fn actor_assertion_refused(error: &Report, evidence: &Evidence) -> bool {
    error
        .downcast_ref::<RemoteErrorCli>()
        .is_some_and(|remote| {
            remote.status == StatusCode::PRECONDITION_FAILED
                && remote.output.code == Some(ErrorCode::ActorMismatch)
        })
        && !evidence.writable_open
        && (evidence.dispatched == 0
            || (evidence.dispatched == 1 && evidence.last_request_effectful))
}

pub(crate) async fn observe<F: std::future::Future>(
    kind: CommandKind,
    future: F,
) -> (F::Output, Evidence) {
    let evidence = Arc::new(Mutex::new(Evidence {
        kind,
        ..Evidence::default()
    }));
    let output = COMMAND.scope(evidence.clone(), future).await;
    let evidence = evidence
        .lock()
        .expect("CLI command evidence poisoned")
        .clone();
    (output, evidence)
}

fn update(change: impl FnOnce(&mut Evidence)) {
    let _ = COMMAND.try_with(|state| {
        change(&mut state.lock().expect("CLI command evidence poisoned"));
    });
}

/// GET/HEAD discovery and scope inspection cannot change a graph. All other
/// requests in a data-write command count conservatively, even if a future
/// compound command uses a read-by-POST as a preparatory step.
pub(crate) fn dispatched(method: &reqwest::Method) {
    update(|state| {
        state.last_request_effectful =
            method != reqwest::Method::GET && method != reqwest::Method::HEAD;
        if state.last_request_effectful {
            state.dispatched += 1;
        }
        state.http_status = None;
        state.retry_after = None;
    });
}

/// A verified refusal settled the last write attempt without effects. It
/// cannot make a later request's failure look like a compound write.
pub(crate) fn settle_refused_retry() {
    update(|state| {
        debug_assert!(state.last_request_effectful && state.dispatched > 0);
        state.dispatched -= 1;
        state.last_request_effectful = false;
        state.http_status = None;
        state.retry_after = None;
    });
}

pub(crate) fn response(
    status: StatusCode,
    headers: &reqwest::header::HeaderMap,
    bearer: Option<&str>,
) {
    update(|state| {
        state.http_status = Some(status.as_u16());
        state.retry_after = retry_after(headers).map(|value| scrub_backoff(value, bearer));
    });
}

pub(crate) fn scrub_backoff(value: String, bearer: Option<&str>) -> String {
    match bearer.filter(|token| !token.is_empty()) {
        Some(token) => value.replace(token, "[redacted]"),
        None => value,
    }
}

pub(crate) fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<String> {
    let mut values = headers.get_all(reqwest::header::RETRY_AFTER).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then(|| value.to_owned())
}

/// Honor the one Retry-After hint when present, with the local backoff as
/// the minimum. Duplicate or unreadable headers cannot schedule a retry.
pub(crate) fn retry_delay(
    headers: &[reqwest::header::HeaderValue],
    backoff: Duration,
) -> Option<Duration> {
    let value = match headers {
        [] => return Some(backoff),
        [value] => value.to_str().ok()?.trim(),
        _ => return None,
    };
    let delay = if value.bytes().all(|b| b.is_ascii_digit()) {
        Duration::from_secs(value.parse().ok()?)
    } else {
        let date =
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc2822)
                .ok()?;
        (date - time::OffsetDateTime::now_utc())
            .max(time::Duration::ZERO)
            .unsigned_abs()
    };
    Some(backoff.max(delay))
}

/// A remote conditional refusal closes only its request. Earlier dispatched
/// work in the command prevents promotion to the whole-command exit 4.
pub(crate) fn single_request() -> bool {
    COMMAND
        .try_with(|state| {
            let state = state.lock().expect("CLI command evidence poisoned");
            state.dispatched == 1 && state.last_request_effectful && !state.writable_open
        })
        .unwrap_or(true)
}

/// An embedded write session opened. Only the engine write's own error
/// ([`EngineWriteError`]) can then say that nothing ran; any other later
/// error, such as one rendering a committed receipt, must not claim it.
pub(crate) fn writable_open() {
    update(|state| state.writable_open = true);
}

/// Record an effect before the next embedded write. An acknowledged claim
/// follows a completed storage open. A later storage setup can itself fail.
pub(crate) fn record_prior_write(effect: PriorWrite) {
    update(|state| state.prior_write = Some(effect));
}

/// An embedded engine write's own error. The engine refuses with a typed,
/// settled error before it publishes and marks a publication in doubt, so
/// this error carries what the write did, unlike any error after it.
#[derive(Debug)]
pub(crate) struct EngineWriteError(pub(crate) omnigraph::error::OmniError);

impl std::fmt::Display for EngineWriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for EngineWriteError {}

/// Mark an embedded engine write's result as that write's own.
pub(crate) trait EngineWrite<T> {
    fn engine_write(self) -> color_eyre::Result<T>;
}

impl<T> EngineWrite<T> for std::result::Result<T, omnigraph::error::OmniError> {
    fn engine_write(self) -> color_eyre::Result<T> {
        self.map_err(|error| EngineWriteError(error).into())
    }
}

/// The failure the CLI prints for a command: the server's error body, its
/// `disposition` reconciled with what this command's own requests show, and
/// the transport facts beside it.
#[derive(Debug, Serialize)]
pub(crate) struct Failure {
    #[serde(flatten)]
    pub(crate) output: ErrorOutput,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) retry_after: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) request_dispatched: Option<bool>,
    /// The CLI's account of a refused request that carried no credential.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) missing_credential: Option<MissingCredential>,
    #[serde(skip)]
    pub(crate) exit: i32,
    /// Whether the refusal answers a condition the caller set, which keeps
    /// its own exit while nothing took effect.
    #[serde(skip)]
    conditional: bool,
}

impl Failure {
    /// The whole command's disposition, which `classify` always sets.
    pub(crate) fn disposition(&self) -> DispositionOutput {
        self.output
            .disposition
            .expect("a classified failure carries its disposition")
    }

    /// Account for an effect the command left beside the one this failure
    /// classified, such as the cluster admission lock a direct write leaves
    /// ([`crate::admission::Admissions::settle`]): the disposition reports
    /// the stronger of the two, and its exit follows. An effect that becomes
    /// unknown asks the caller to reconcile before writing again.
    pub(crate) fn include(&mut self, left: Effects) {
        let mut disposition = self.disposition();
        let effects = stronger(disposition.effects, left);
        if effects == disposition.effects {
            return;
        }
        disposition.effects = effects;
        if effects == Effects::Unknown {
            disposition.action = Action::Reconcile;
        }
        self.output.disposition = Some(disposition);
        self.exit = exit_for(&disposition, self.conditional);
    }

    pub(crate) fn classify(error: Report, evidence: Evidence) -> Self {
        let remote = error.downcast_ref::<RemoteErrorCli>();
        let precondition = error.downcast_ref::<PreconditionFailedCli>();
        let read = evidence.kind == CommandKind::Read;
        // A reply that contradicts its request is evidence about effects,
        // and it outranks the command's kind: a read sent through a route
        // that can write (a merge dry run) is a read only when the reply
        // confirms it.
        let contradicted = error.downcast_ref::<ContradictoryReply>().is_some();
        let engine_write = error.downcast_ref::<EngineWriteError>().is_some();
        // An embedded write's own refusal, before any request, says what the
        // engine did, projected with what the request path would know.
        let embedded = evidence.dispatched == 0;
        let embedded_step = embedded && evidence.prior_write != Some(PriorWrite::StorageSetup);
        let embedded_precondition =
            precondition.is_some_and(|value| value.http_status.is_none()) && embedded_step;
        // A refusal answers the whole command when its request was the
        // command's only effectful one, or when the command is a read.
        let single = read
            || (evidence.dispatched == 1
                && evidence.last_request_effectful
                && !evidence.writable_open);
        // A refused `--as` assertion is a condition the caller set, like a
        // graph-commit precondition: nothing ran.
        let actor_mismatch = actor_assertion_refused(&error, &evidence);
        let conditional = (precondition.is_some_and(|value| value.http_status == Some(412))
            && single)
            || embedded_precondition
            || actor_mismatch;
        let admission = remote
            .filter(|remote| {
                single && !remote.output.error.trim().is_empty() && is_plain_refusal(&remote.output)
            })
            .and_then(|remote| admission_refusal(remote.status, remote.output.code.as_ref()));
        let retry = matches!(admission, Some(Action::Retry));
        let contract = error.downcast_ref::<ApiContractError>();
        let request_dispatched = contract.map(|value| value.request_dispatched);
        let http_status = remote
            .map(|value| value.status.as_u16())
            .or_else(|| contract.and_then(|value| value.http_status))
            .or_else(|| precondition.and_then(|value| value.http_status))
            .or(evidence.http_status);
        let retry_after = if let Some(remote) = remote {
            remote.retry_after.clone()
        } else if let Some(precondition) = precondition {
            precondition.retry_after.clone()
        } else {
            evidence.retry_after
        };
        let missing_credential = remote.and_then(|remote| remote.missing_credential.clone());
        // A server states the disposition of the one request it answered; that
        // is the whole command's only when that request was the command's sole
        // effectful one.
        let served = remote
            .filter(|_| single)
            .and_then(|remote| remote.output.disposition)
            .or_else(|| {
                precondition
                    .filter(|_| single)
                    .and_then(|value| value.output.disposition)
            });
        let output = if let Some(remote) = remote {
            remote.output.clone()
        } else if let Some(precondition) = precondition {
            precondition.output.clone()
        } else if let Some(contract) = contract {
            let mut output = ErrorOutput::message(contract.error.clone());
            output.code = Some(contract.code);
            output
        } else {
            match error.downcast::<EngineWriteError>() {
                Ok(EngineWriteError(engine)) => embedded_write_output(engine),
                Err(error) => match error.downcast::<omnigraph::error::OmniError>() {
                    // A read changes nothing, so its error is never an unknown
                    // outcome.
                    Ok(engine) if read => omnigraph_server::engine_read_error_output(engine),
                    Ok(engine) => omnigraph_server::engine_error_output(engine),
                    // Keep the cause chain the stderr report used to print.
                    Err(error) => crate::error_output_of(&error)
                        .unwrap_or_else(|| ErrorOutput::message(format!("{error:#}"))),
                },
            }
        };
        let served =
            served.or_else(|| output.disposition.filter(|_| engine_write && embedded_step));
        let not_started = !contradicted
            && (read
                || admission.is_some()
                || conditional
                || (evidence.dispatched == 0 && !evidence.writable_open));
        let action = if retry {
            Action::Retry
        } else if output.recovery_required.is_some()
            || output.full_text_index_rebuild_required.is_some()
            || output.full_text_index_required.is_some()
        {
            Action::Recover
        } else if let Some(action) = admission {
            action
        } else if not_started
            || output.precondition_failure.is_some()
            || output.blob_precondition_failure.is_some()
            || output.read_set_conflict.is_some()
            || output.writer_fenced.is_some()
            || output.published_dataset_version_conflict.is_some()
            || output.key_conflict.is_some()
            || output.resource_limit.is_some()
            || output.external_blob_source.is_some()
            || !output.merge_conflicts.is_empty()
            || output.diagnostic.is_some()
            || output.branch_start_refusal.is_some()
        {
            // A refusal keeps its code's action when that action is to fix
            // the request or, when nothing ran, to repeat it, as a server's
            // own disposition does; any other is read again first. An
            // embedded query refusal carries its diagnostic without a code,
            // and the same refusal served is `bad_request`: fix the query.
            let own = output
                .code
                .map(ErrorCode::action)
                .or(output.diagnostic.as_ref().map(|_| Action::Fix));
            match own {
                Some(Action::Fix) => Action::Fix,
                Some(Action::Retry) if not_started => Action::Retry,
                _ => Action::Refresh,
            }
        } else {
            Action::Reconcile
        };
        let mut disposition = served.unwrap_or(DispositionOutput {
            effects: if not_started {
                Effects::None
            } else {
                Effects::Unknown
            },
            action,
        });
        if evidence.prior_write == Some(PriorWrite::PublishedClaim)
            && disposition.effects == Effects::None
        {
            disposition.effects = Effects::Partial;
        }
        let exit = exit_for(&disposition, conditional);
        let mut output = output;
        output.disposition = Some(disposition);
        Self {
            output,
            http_status,
            retry_after,
            request_dispatched,
            missing_credential,
            exit,
            conditional,
        }
    }
}

/// The stronger of two effects: what may have happened, from nothing to
/// part of it to unknown.
pub(crate) fn stronger(a: Effects, b: Effects) -> Effects {
    let rank = |effects| match effects {
        Effects::None => 0,
        Effects::Partial => 1,
        Effects::Unknown => 2,
    };
    if rank(b) > rank(a) { b } else { a }
}

/// An embedded write's own error, rendered as the request path renders it.
/// A policy refusal precedes the write's publications, as the server's
/// authorization precedes its owned write. The engine marks every error that
/// follows an earlier publication of the same write, such as the fork a load
/// makes of a missing branch, and such an error follows that publication.
fn embedded_write_output(engine: omnigraph::error::OmniError) -> ErrorOutput {
    use omnigraph::error::{CompletionEvidence, OmniError};
    if matches!(engine, OmniError::Policy(_)) {
        omnigraph_server::engine_error_output_after(engine, false)
    } else if matches!(
        engine.completion_evidence(),
        Some(CompletionEvidence::PartlyPublished { .. })
    ) {
        omnigraph_server::engine_error_output_after(engine, true)
    } else {
        omnigraph_server::engine_error_output(engine)
    }
}

/// The exit a failure's disposition selects: busy and safe to retry (75), a
/// condition the caller set (4), effects that may exist or that an earlier
/// step left (2), or no effects (1).
fn exit_for(disposition: &DispositionOutput, conditional: bool) -> i32 {
    match (disposition.effects, disposition.action) {
        (Effects::None, Action::Retry) => crate::EXIT_RETRY,
        (Effects::None, _) if conditional => crate::EXIT_PRECONDITION_FAILED,
        (Effects::Unknown | Effects::Partial, _) => crate::EXIT_OUTCOME_UNKNOWN,
        (Effects::None, _) => 1,
    }
}

/// The typed refusals the server sends before it admits a write, each code
/// under its own status, and what each asks for. A busy actor may retry the
/// whole command; failed authentication, an unsupported contract or a refused
/// `--as` assertion needs a fixed credential or client, and a policy denial a
/// changed grant.
fn admission_refusal(status: StatusCode, code: Option<&ErrorCode>) -> Option<Action> {
    match (status, code?) {
        (StatusCode::TOO_MANY_REQUESTS, code @ ErrorCode::TooManyRequests)
        | (StatusCode::UNAUTHORIZED, code @ ErrorCode::Unauthorized)
        | (StatusCode::BAD_REQUEST, code @ ErrorCode::ApiContractMismatch)
        | (StatusCode::PRECONDITION_FAILED, code @ ErrorCode::ActorMismatch)
        | (StatusCode::FORBIDDEN, code @ (ErrorCode::Forbidden | ErrorCode::NotAdmitted)) => {
            Some(code.action())
        }
        _ => None,
    }
}

pub(crate) fn is_plain_refusal(output: &ErrorOutput) -> bool {
    output.merge_conflicts.is_empty()
        && output.published_dataset_version_conflict.is_none()
        && output.read_set_conflict.is_none()
        && output.writer_fenced.is_none()
        && output.key_conflict.is_none()
        && output.resource_limit.is_none()
        && output.blob_range.is_none()
        && output.external_blob_source.is_none()
        && output.recovery_required.is_none()
        && output.precondition_failure.is_none()
        && output.blob_precondition_failure.is_none()
        && output.change_feed_gap.is_none()
        && output.change_diff_refusal.is_none()
        && output.branch_start_refusal.is_none()
        && output.full_text_index_rebuild_required.is_none()
        && output.full_text_index_required.is_none()
        && output.diagnostic.is_none()
}

#[cfg(test)]
mod tests {
    use super::*;
    use omnigraph::error::OmniError;

    fn embedded_write() -> Evidence {
        Evidence {
            kind: CommandKind::Write,
            writable_open: true,
            ..Evidence::default()
        }
    }

    fn disposition(failure: &Failure) -> serde_json::Value {
        serde_json::to_value(failure.disposition()).unwrap()
    }

    /// An embedded load's policy refusal ran nothing, its fork included: the
    /// engine checks policy before any publication. A refusal the engine marks
    /// as following an earlier publication, as a load's refusal after its
    /// fork is, left that publication standing, and an opaque error after it
    /// may have done more.
    #[test]
    fn an_embedded_compound_write_reports_what_the_engine_did() {
        let refused = Failure::classify(
            EngineWriteError(OmniError::Policy("change denied".into())).into(),
            embedded_write(),
        );
        assert_eq!(refused.exit, 1);
        assert_eq!(refused.output.code, Some(ErrorCode::Forbidden));
        assert_eq!(
            disposition(&refused),
            serde_json::json!({"effects":"none","action":"refresh"}),
        );
        let alone = Failure::classify(
            EngineWriteError(OmniError::manifest("not valid graph NDJSON")).into(),
            embedded_write(),
        );
        assert_eq!(disposition(&alone)["effects"], "none");
        assert_eq!(alone.exit, 1);
        // A refusal says what to fix or read again; an opaque error must be
        // reconciled against the graph.
        for (after_fork, effects, action) in [
            (
                OmniError::manifest_internal("staged table commit lost"),
                "unknown",
                "reconcile",
            ),
            (
                OmniError::manifest("not valid graph NDJSON"),
                "partial",
                "fix",
            ),
            (
                OmniError::key_conflict("node:Person", "Bob"),
                "partial",
                "refresh",
            ),
            (
                OmniError::Policy("change denied".into()),
                "partial",
                "refresh",
            ),
        ] {
            let message = after_fork.to_string();
            let failure = Failure::classify(
                EngineWriteError(after_fork.after_earlier_publication()).into(),
                embedded_write(),
            );
            assert_eq!(disposition(&failure)["effects"], effects, "{message}");
            assert_eq!(disposition(&failure)["action"], action, "{message}");
            assert_eq!(failure.exit, crate::EXIT_OUTCOME_UNKNOWN, "{message}");
        }
    }

    /// An embedded write a claimed branch refused wrote nothing: it exits 1
    /// with the refusal's own code and epochs, and asks for a refresh.
    #[test]
    fn branch_claim_refusal_of_an_embedded_write_exits_1_and_asks_for_a_refresh() {
        let refused = Failure::classify(
            EngineWriteError(OmniError::manifest_writer_fenced("main", None, None, 1)).into(),
            embedded_write(),
        );
        assert_eq!(refused.exit, 1);
        assert_eq!(refused.output.code, Some(ErrorCode::WriterFenced));
        assert_eq!(
            disposition(&refused),
            serde_json::json!({"effects":"none","action":"refresh"}),
        );
        assert_eq!(
            serde_json::to_value(&refused.output.writer_fenced).unwrap(),
            serde_json::json!({"current": 1}),
        );
    }

    /// A read changes nothing, so an engine error never has unknown effects.
    #[test]
    fn an_embedded_read_error_keeps_its_own_code() {
        let failure = Failure::classify(
            OmniError::manifest_internal("historical published dataset version 1 was reclaimed")
                .into(),
            Evidence {
                kind: CommandKind::Read,
                ..Evidence::default()
            },
        );
        assert_ne!(failure.output.code, Some(ErrorCode::OutcomeUnknown));
        assert_eq!(disposition(&failure)["effects"], "none");
        assert_eq!(failure.exit, 1);
    }

    /// An embedded query refusal carries its diagnostic and no code; it asks
    /// for the `fix` the same refusal answered as `bad_request` by a server
    /// asks for, since the same source fails the same way again.
    #[test]
    fn an_embedded_query_diagnostic_asks_for_a_fix() {
        let refused = "query name { match { $p: Person } return { $p.name } }";
        for kind in [CommandKind::Read, CommandKind::Write] {
            let error = omnigraph_compiler::query::parser::parse_query(refused).unwrap_err();
            let failure = Failure::classify(
                error.into(),
                Evidence {
                    kind,
                    ..Evidence::default()
                },
            );
            assert_eq!(failure.output.code, None);
            assert_eq!(
                failure
                    .output
                    .diagnostic
                    .as_ref()
                    .map(|value| value.code.as_str()),
                Some("Q002")
            );
            assert_eq!(
                disposition(&failure),
                serde_json::json!({"effects": "none", "action": "fix"}),
            );
            assert_eq!(failure.exit, 1);
        }
    }

    /// A refusal the CLI decides itself takes its code's action, as the same
    /// code relayed from a server does: one code, one action and one exit.
    #[test]
    fn a_local_refusal_keeps_its_code_action() {
        for (code, action, exit) in [
            (ErrorCode::GraphUnavailable, "retry", crate::EXIT_RETRY),
            (ErrorCode::NotFound, "fix", 1),
            (ErrorCode::Internal, "refresh", 1),
        ] {
            let failure = Failure::classify(
                crate::helpers::CodedRefusal::report(code, "refused"),
                Evidence {
                    kind: CommandKind::Read,
                    ..Evidence::default()
                },
            );
            assert_eq!(failure.output.code, Some(code));
            assert_eq!(
                disposition(&failure),
                serde_json::json!({"effects": "none", "action": action}),
                "{code:?}"
            );
            assert_eq!(failure.exit, exit, "{code:?}");
        }
    }
}
