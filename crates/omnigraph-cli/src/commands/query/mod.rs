//! Query, mutation and operator-alias invocation.
//!
//! Input loading preserves the CLI's existing validation order. Preparation
//! classifies captured source; GraphClient remains the execution owner.
//!
//! Preparation (`prepare`) enforces the statement restrictions it recognizes
//! and forwards unrecognized source unchanged, so syntax a newer server
//! accepts still reaches it. Read presentation (`crate::presentation`) is
//! captured once and rendering never reloads configuration; the captured read
//! format also selects structured execution-error output, while mutation
//! error formatting follows explicit `--json` only.

mod args;
mod prepare;

use std::fs;
use std::io::Write;
use std::path::PathBuf;

use color_eyre::eyre::{Result, bail};
use omnigraph::db::{ReadTarget, SnapshotId};
use omnigraph_api_types::{ChangeOutput, ReadOutput};
use omnigraph_compiler::query::ast::{BranchWrite, CommitWrite, LoadStmt, LoadStmtMode};
use serde_json::Value;

use crate::client::{GraphClient, parse_set_flags};
use crate::helpers::{confirm_destructive, resolve_query_path};
use crate::input::Input;
use crate::invocation::MachineErrors;
use crate::operator::{InvocationConfig, OperatorAlias};
use crate::output::{write_change_human, write_json};
use crate::presentation::ReadPresentation;
use crate::read_format::{ReadOutputFormat, arrow_has_no_batches, write_arrow_stream};

use args::ParamsArgs;
pub(crate) use args::{AliasArgs, CatalogueArgs, MutateArgs, QueryArgs};
use prepare::{Envelope, MutationOperation, QueryInput, ReadOperation};

pub(crate) async fn run_catalogue(
    args: CatalogueArgs,
    operator: &InvocationConfig,
    machine: &mut Option<MachineErrors>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<()> {
    let target = crate::targets::ResolvedTarget::new(
        crate::targets::TargetBinding::DirectCatalogue,
        crate::targets::TargetProvenance::Explicit {
            name: "catalogue".into(),
        },
    );
    run_query(
        QueryArgs {
            name: None,
            query: args.query,
            query_string: args.query_string,
            params: ParamsArgs {
                params: None,
                params_file: None,
            },
            branch: None,
            snapshot: None,
            settings: Vec::new(),
            format: None,
            json: args.json,
        },
        GraphScope {
            operator,
            target: &target,
            graph: None,
            actor: None,
            yes: false,
        },
        // `catalogue` offers no `--format`, so no output here is Arrow.
        false,
        machine,
        stdout,
        stderr,
    )
    .await
}

/// Only the global arguments this command family consumes.
pub(crate) struct GraphScope<'a> {
    pub operator: &'a InvocationConfig,
    pub target: &'a crate::targets::ResolvedTarget,
    pub graph: Option<&'a str>,
    pub actor: Option<&'a str>,
    pub yes: bool,
}

/// `stdout_is_terminal` is the process's stdout, captured where the process
/// starts; Arrow output refuses a terminal.
pub(crate) async fn run_query(
    args: QueryArgs,
    scope: GraphScope<'_>,
    stdout_is_terminal: bool,
    machine: &mut Option<MachineErrors>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<()> {
    let QueryArgs {
        name,
        query,
        query_string,
        params,
        branch,
        snapshot,
        settings,
        format,
        json,
    } = args;
    let settings = parse_set_flags(&settings)?;
    let catalogue_defaults = crate::operator::OperatorConfig::default();
    let operator = if matches!(
        scope.target.binding,
        crate::targets::TargetBinding::DirectCatalogue
    ) {
        &catalogue_defaults
    } else {
        scope.operator.get(stderr)?
    };
    let presentation = ReadPresentation::capture(operator, format, json, None);
    *machine = presentation.machine_errors();
    presentation.refuse_terminal(stdout_is_terminal)?;
    let client =
        GraphClient::from_target(scope.operator, scope.target, scope.graph, None, stderr).await?;
    let params_json = load_params_json(&params)?;
    let has_target = branch.is_some() || snapshot.is_some();
    if has_target && matches!(client, GraphClient::Catalogue) {
        bail!(
            "`{}` has no branches or snapshots; drop --branch and --snapshot",
            omnigraph::catalogue::CATALOGUE_SCOPE
        );
    }
    let target = resolve_read_target(branch, snapshot)?;
    let source = load_source(query.as_ref(), query_string.as_deref())?;
    let envelope = Envelope {
        name: name.as_deref(),
        has_params: params_json.is_some(),
        has_target,
        has_expected_head: false,
        has_settings: !settings.is_empty(),
    };
    let operation = prepare::prepare_read(
        source
            .as_deref()
            .map_or(QueryInput::Stored, QueryInput::Supplied),
        envelope,
        client.is_remote(),
    )?;
    if presentation.format == ReadOutputFormat::Arrow {
        // Only a query the engine in this process runs has result batches
        // to write; a statement's answer is rendered JSON, so it refuses
        // before it runs. A served target was refused before credentials
        // (`planes::validate_target`).
        let read = match operation {
            ReadOperation::AdHoc(source) => {
                client
                    .engine_query(
                        has_target.then_some(target),
                        source,
                        name.as_deref(),
                        params_json.as_ref(),
                        &settings,
                    )
                    .await?
            }
            ReadOperation::ExplainLoad(source, statement) => {
                let policy = admit_explain_load(&client, &envelope, &target, &statement)?;
                client
                    .engine_explain_load(target, source, statement, policy, &settings)
                    .await?
            }
            ReadOperation::Stored(_) => {
                return Err(arrow_has_no_batches("a stored query's answer"));
            }
            ReadOperation::BranchList(_) => return Err(arrow_has_no_batches("`branch list`")),
            ReadOperation::BranchRead(_, read) => {
                return Err(arrow_has_no_batches(&format!(
                    "`{}`",
                    read.statement_name()
                )));
            }
            ReadOperation::Show(..) => return Err(arrow_has_no_batches("`show`")),
        };
        return write_arrow_stream(&read.result, stdout);
    }
    let output: ReadOutput = match operation {
        ReadOperation::AdHoc(source) => {
            client
                .query(
                    has_target.then_some(target),
                    source,
                    name.as_deref(),
                    params_json.as_ref(),
                    &settings,
                )
                .await?
        }
        ReadOperation::Stored(name) => {
            let (branch, snapshot) = match &target {
                ReadTarget::Branch(branch) => (Some(branch.clone()), None),
                ReadTarget::Snapshot(snapshot) => (None, Some(snapshot.as_str().to_string())),
            };
            client
                .invoke_named(name, false, params_json.as_ref(), branch, snapshot, None)
                .await?
        }
        ReadOperation::BranchList(source) => {
            client.branch_list_statement(source, &settings).await?
        }
        ReadOperation::BranchRead(source, statement) => {
            client
                .branch_read_statement(source, statement, &settings)
                .await?
        }
        ReadOperation::ExplainLoad(source, statement) => {
            let policy = admit_explain_load(&client, &envelope, &target, &statement)?;
            client
                .explain_load(target, source, statement, policy, &settings)
                .await?
        }
        ReadOperation::Show(source, id) => client.show_statement(source, id, &settings).await?,
    };
    presentation.write_read(&output, stdout)?;
    Ok(())
}

pub(crate) async fn run_mutate(
    args: MutateArgs,
    scope: GraphScope<'_>,

    input: &mut Input<'_>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<()> {
    let MutateArgs {
        name,
        query,
        query_string,
        params,
        branch,
        if_commit,
        settings,
        json,
    } = args;
    let settings = parse_set_flags(&settings)?;
    let client = GraphClient::from_target(
        scope.operator,
        scope.target,
        scope.graph,
        scope.actor,
        stderr,
    )
    .await?;
    let params_json = load_params_json(&params)?;
    let source = load_source(query.as_ref(), query_string.as_deref())?;
    let operation = prepare::prepare_mutation(
        source
            .as_deref()
            .map_or(QueryInput::Stored, QueryInput::Supplied),
        Envelope {
            name: name.as_deref(),
            has_params: params_json.is_some(),
            has_target: branch.is_some(),
            has_expected_head: if_commit.is_some(),
            has_settings: !settings.is_empty(),
        },
        client.is_remote(),
    )?;
    crate::scope::report_write_scope(operation.write_scope(branch.as_deref()), stderr)?;
    let output: ChangeOutput = match operation {
        MutationOperation::AdHoc { source, .. } => {
            client
                .mutate(
                    branch.as_deref(),
                    source,
                    name.as_deref(),
                    params_json.as_ref(),
                    if_commit.as_deref(),
                    &settings,
                    stderr,
                )
                .await?
        }
        MutationOperation::Stored(name) => {
            client
                .invoke_named(
                    name,
                    true,
                    params_json.as_ref(),
                    branch,
                    None,
                    if_commit.as_deref(),
                )
                .await?
        }
        MutationOperation::Branch(source, write) => {
            if let BranchWrite::Delete { .. } = &write {
                confirm_destructive(
                    "branch delete",
                    client.uri(),
                    scope.yes,
                    json,
                    input,
                    stderr,
                )?;
            }
            client
                .branch_write_statement(source, write, &settings, stderr)
                .await?
        }
        MutationOperation::Commit(source, write) => {
            if let CommitWrite::Drop { .. } = &write {
                confirm_destructive("commit drop", client.uri(), scope.yes, json, input, stderr)?;
            }
            client
                .commit_write_statement(source, write, &settings, stderr)
                .await?
        }
        MutationOperation::Load(source, statement) => {
            if statement.mode == LoadStmtMode::Overwrite {
                confirm_destructive(
                    "load csv (mode overwrite)",
                    client.uri(),
                    scope.yes,
                    json,
                    input,
                    stderr,
                )?;
            }
            // This constructs permission for an embedded source; it neither
            // opens that source nor applies a local policy to served execution.
            let policy = if client.is_remote() {
                None
            } else {
                embedded_file_source_policy(&statement.source)?
            };
            client
                .load_statement(
                    branch.as_deref(),
                    source,
                    statement,
                    policy,
                    &settings,
                    stderr,
                )
                .await?
        }
    };
    if json {
        write_json(&output, stdout)?;
    } else {
        write_change_human(&output, stdout)?;
    }
    Ok(())
}

pub(crate) async fn run_alias(
    input: &InvocationConfig,
    target: &crate::targets::ResolvedTarget,
    args: AliasArgs,
    machine: &mut Option<MachineErrors>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<()> {
    let AliasArgs {
        name,
        params,
        format,
        json,
    } = args;
    let operator_config = input.get(stderr)?;
    let operator_alias = operator_config.alias(&name)?;
    let presentation =
        ReadPresentation::capture(operator_config, format, json, operator_alias.format);
    *machine = presentation.machine_errors();
    let output = execute_operator_alias(
        input,
        target,
        &name,
        operator_alias,
        load_params_json(&params)?,
        stderr,
    )
    .await?;
    presentation.write_read(&output, stdout)?;
    Ok(())
}

fn load_source(query: Option<&PathBuf>, inline: Option<&str>) -> Result<Option<String>> {
    if let Some(inline) = inline {
        if inline.trim().is_empty() {
            bail!("--query-string must not be empty");
        }
        return Ok(Some(inline.to_string()));
    }
    let Some(query) = query else {
        return Ok(None);
    };
    Ok(Some(fs::read_to_string(resolve_query_path(
        Some(query),
        None,
    )?)?))
}

fn resolve_read_target(branch: Option<String>, snapshot: Option<String>) -> Result<ReadTarget> {
    if branch.is_some() && snapshot.is_some() {
        bail!("read target may specify branch or snapshot, not both");
    }
    Ok(if let Some(snapshot) = snapshot {
        ReadTarget::snapshot(SnapshotId::new(snapshot))
    } else {
        ReadTarget::branch(branch.unwrap_or_else(|| "main".to_string()))
    })
}

fn load_params_json(params: &ParamsArgs) -> Result<Option<Value>> {
    match (&params.params, &params.params_file) {
        (Some(inline), None) => Ok(Some(serde_json::from_str(inline)?)),
        (None, Some(path)) => Ok(Some(serde_json::from_str(&fs::read_to_string(path)?)?)),
        (None, None) => Ok(None),
        (Some(_), Some(_)) => bail!("only one of --params or --params-file may be provided"),
    }
}

async fn execute_operator_alias(
    input: &InvocationConfig,
    target: &crate::targets::ResolvedTarget,
    alias_name: &str,
    alias: &OperatorAlias,
    explicit_params: Option<Value>,
    stderr: &mut dyn Write,
) -> Result<ReadOutput> {
    let params = prepare::alias_params(alias_name, alias, explicit_params)?;
    let client =
        GraphClient::from_target(input, target, alias.graph.as_deref(), None, stderr).await?;
    client
        .invoke_named(
            &alias.query,
            false,
            (!params.is_empty()).then_some(&Value::Object(params)),
            None,
            None,
            None,
        )
        .await
}

/// What an `explain load` needs before it runs, in either output lane: the
/// catalogue scope refuses it, it takes no snapshot or other envelope beside
/// it, and on a direct target the policy that lets it probe its source.
fn admit_explain_load(
    client: &GraphClient,
    envelope: &Envelope<'_>,
    target: &ReadTarget,
    statement: &LoadStmt,
) -> Result<Option<omnigraph::ExternalBlobPolicy>> {
    if client.is_catalogue() {
        return Err(crate::client::catalogue_scope_refusal("explain load"));
    }
    prepare::refuse_statement_envelope(envelope, matches!(target, ReadTarget::Snapshot(_)))?;
    if client.is_remote() {
        Ok(None)
    } else {
        embedded_file_source_policy(&statement.source)
    }
}

/// Authorize an embedded file source's directory, without opening the source.
fn embedded_file_source_policy(source: &str) -> Result<Option<omnigraph::ExternalBlobPolicy>> {
    if !source.starts_with("file://") {
        return Ok(None);
    }
    let parent = url::Url::parse(source)
        .ok()
        .and_then(|url| url.to_file_path().ok())
        .and_then(|path| path.parent().map(std::path::Path::to_path_buf))
        .and_then(|parent| url::Url::from_directory_path(parent).ok());
    let Some(parent) = parent else {
        bail!("`load csv \"{source}\"`: a `file://` source is an absolute path to a file");
    };
    let base = omnigraph::ExternalBlobBase::new(
        &parent,
        omnigraph::ExternalBlobExecutionScope::EmbeddedOnly,
    )
    .map_err(|error| color_eyre::eyre::eyre!("`load csv \"{source}\"`: {error}"))?;
    Ok(Some(omnigraph::ExternalBlobPolicy::allow(vec![base])?))
}
