//! Graph-batch loading. Source reads and backend-specific limits stay in GraphClient.
use super::args::CliOnError;
use super::{CliLoadMode, LoadArgs, TransferScope};
use crate::client::{self, GraphClient, LoadRequestOptions};
use crate::helpers::{confirm_destructive, resolve_branch};
use crate::output::{write_json, write_load_human};
use color_eyre::eyre::Result;
use omnigraph::settings::{SettingId, SettingValue};
use std::io::Write;
use std::path::PathBuf;

/// A selected load carries its source path, never an eagerly captured payload.
pub(crate) struct LoadOperation {
    pub branch: String,
    pub from: Option<String>,
    pub data: PathBuf,
    pub mode: CliLoadMode,
    pub settings: Vec<(SettingId, SettingValue)>,
    pub options: LoadRequestOptions,
    pub json: bool,
}

pub(crate) async fn run_load(
    args: LoadArgs,
    scope: TransferScope<'_>,

    input: &mut crate::input::Input<'_>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<()> {
    let LoadArgs {
        data,
        branch,
        from,
        mode,
        settings,
        check,
        on_error,
        max_rejected,
        json,
    } = args;
    let settings = client::parse_set_flags(&settings)?;
    let skip_max = (on_error == CliOnError::Skip).then_some(max_rejected);
    if skip_max.is_some() && matches!(mode, CliLoadMode::Overwrite) {
        color_eyre::eyre::bail!(
            "--on-error skip is refused with --mode overwrite: overwrite makes each type exactly the \
             batch's rows, so a rejected record would delete the stored entity it was meant to replace"
        );
    }
    let client = GraphClient::from_target(
        scope.operator,
        scope.target,
        scope.graph,
        scope.actor,
        stderr,
    )
    .await?;
    let operation = LoadOperation {
        branch: resolve_branch(branch, None, "main"),
        from,
        data,
        mode,
        settings,
        options: LoadRequestOptions { check, skip_max },
        json,
    };
    execute_load(&client, operation, scope.yes, input, stdout, stderr).await
}

pub(crate) async fn execute_load(
    client: &GraphClient,
    operation: LoadOperation,
    yes: bool,
    input: &mut crate::input::Input<'_>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<()> {
    let LoadOperation {
        branch,
        from,
        data,
        mode,
        settings,
        options,
        json,
    } = operation;
    // A check writes nothing, so even an overwrite needs no confirmation.
    if matches!(mode, CliLoadMode::Overwrite) && !options.check {
        confirm_destructive(
            "load --mode overwrite",
            client.uri(),
            yes,
            json,
            input,
            stderr,
        )?;
    }
    let payload = client
        .load_with_options(
            &branch,
            from.as_deref(),
            &data.to_string_lossy(),
            mode,
            &settings,
            options,
            stderr,
        )
        .await?;
    if json {
        write_json(&payload, stdout)?;
    } else {
        write_load_human(client.uri(), &payload, stdout)?;
    }
    Ok(())
}
