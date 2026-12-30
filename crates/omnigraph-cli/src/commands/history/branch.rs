//! Branch reads and controls, preserving the client's policy and merge outcomes.
use super::prepare::{ChangeFilter, Pagination};
use super::{BranchCommand, HistoryScope, run_diff};
use crate::client::{self, GraphClient};
use crate::helpers::{confirm_destructive, resolve_branch};
use crate::output::{write_branch_list_human, write_json, write_merge_base_human};
use color_eyre::eyre::Result;
use omnigraph::db::{ReadTarget, SnapshotId};
use std::io::Write;

pub(crate) async fn run_branch(
    command: BranchCommand,
    scope: HistoryScope<'_>,
    input: &mut crate::input::Input<'_>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<()> {
    match command {
        BranchCommand::Create {
            from,
            from_commit,
            name,
            json,
        } => {
            let client = GraphClient::from_target(
                scope.operator,
                scope.target,
                scope.graph,
                scope.actor,
                stderr,
            )
            .await?;
            let start = match from_commit {
                Some(commit) => ReadTarget::snapshot(SnapshotId::new(commit)),
                None => ReadTarget::branch(resolve_branch(from, None, "main")),
            };
            let payload = client.branch_create(start, &name, stderr).await?;
            if json {
                write_json(&payload, stdout)?;
            } else {
                writeln!(
                    stdout,
                    "created branch {} from {} at {}",
                    payload.name, payload.from, payload.from_commit_id
                )?;
            }
        }
        BranchCommand::List { detailed, json } => {
            let client =
                GraphClient::from_target(scope.operator, scope.target, scope.graph, None, stderr)
                    .await?;
            let payload = if detailed {
                client.branch_list_detailed().await?
            } else {
                client.branch_list().await?
            };
            if json {
                write_json(&payload, stdout)?;
            } else {
                write_branch_list_human(&payload, stdout)?;
            }
        }
        BranchCommand::Delete { name, json } => {
            let client = GraphClient::from_target(
                scope.operator,
                scope.target,
                scope.graph,
                scope.actor,
                stderr,
            )
            .await?;
            confirm_destructive(
                "branch delete",
                client.uri(),
                scope.yes,
                json,
                input,
                stderr,
            )?;
            let payload = client.branch_delete(&name, stderr).await?;
            if json {
                write_json(&payload, stdout)?;
            } else {
                writeln!(stdout, "deleted branch {}", payload.name)?;
            }
        }
        BranchCommand::Merge {
            source,
            into,
            delete_branch,
            as_commit,
            dry_run,
            settings,
            json,
        } => {
            let settings = client::parse_set_flags(&settings)?;
            let client = GraphClient::from_target(
                scope.operator,
                scope.target,
                scope.graph,
                scope.actor,
                stderr,
            )
            .await?;
            let into = resolve_branch(into, None, "main");
            let payload = client
                .branch_merge(
                    &source,
                    &into,
                    delete_branch,
                    as_commit,
                    dry_run,
                    &settings,
                    stderr,
                )
                .await?;
            // Keep the successful merge receipt on stdout; optional
            // deletion has its own structured result and human warning.
            if let Some(error) = &payload.branch_delete_error_details {
                writeln!(stderr, "{}", delete_failure_warning(&payload.source, error))?;
            }
            if json {
                write_json(&payload, stdout)?;
            } else if payload.dry_run {
                writeln!(
                    stdout,
                    "dry run: merging {} into {} would be: {} (nothing was written)",
                    payload.source,
                    payload.target,
                    payload.outcome.as_str()
                )?;
            } else {
                match payload.commit.as_ref().filter(|commit| !commit.published) {
                    Some(commit) => writeln!(
                        stdout,
                        "merged {} into {} as commit {}: {}",
                        payload.source,
                        payload.target,
                        commit.graph_commit_id,
                        payload.outcome.as_str()
                    )?,
                    None => writeln!(
                        stdout,
                        "merged {} into {}: {}",
                        payload.source,
                        payload.target,
                        payload.outcome.as_str()
                    )?,
                }
                if payload.branch_deleted == Some(true) {
                    writeln!(stdout, "deleted branch {}", payload.source)?;
                }
            }
        }
        BranchCommand::Diff {
            source,
            into,
            limits,
            page_token,
            kinds,
            types,
            ops,
            json,
        } => {
            let client =
                GraphClient::from_target(scope.operator, scope.target, scope.graph, None, stderr)
                    .await?;
            let into = resolve_branch(into, None, "main");
            let sides = client::DiffSidesArg::Branch {
                source: &source,
                target: &into,
            };
            run_diff(
                &client,
                sides,
                Pagination::from_args(page_token, limits),
                ChangeFilter::from_args(kinds, types, ops),
                json,
                stdout,
            )
            .await?;
        }
        BranchCommand::MergeBase { source, into, json } => {
            let client =
                GraphClient::from_target(scope.operator, scope.target, scope.graph, None, stderr)
                    .await?;
            let into = resolve_branch(into, None, "main");
            let output = client.merge_base(&source, &into).await?;
            if json {
                write_json(&output, stdout)?;
            } else {
                write_merge_base_human(&output, stdout)?;
            }
        }
    }
    Ok(())
}

/// The warning of a merge whose source deletion failed. With `effects: partial`
/// the delete ended the branch before it failed; with `unknown` it may have.
fn delete_failure_warning(source: &str, error: &omnigraph_api_types::ErrorOutput) -> String {
    use omnigraph_api_types::DispositionEffects;
    let cause = &error.error;
    match error.disposition.map(|disposition| disposition.effects) {
        Some(DispositionEffects::Partial) => format!(
            "warning: merged, and ended branch '{source}', but its delete did not finish; \
             it is retirement pending until a `branch delete` finishes it: {cause}"
        ),
        Some(DispositionEffects::Unknown) => format!(
            "warning: merged, but the delete of branch '{source}' failed and may have ended \
             it; check `branch list` before deleting again: {cause}"
        ),
        _ => format!("warning: merged, but could not delete branch '{source}': {cause}"),
    }
}

#[cfg(test)]
mod tests {
    use super::delete_failure_warning;
    use omnigraph_api_types::{
        DispositionAction, DispositionEffects, DispositionOutput, ErrorOutput,
    };

    #[test]
    fn a_merge_whose_delete_was_fenced_after_its_tombstone_warns_that_the_branch_is_ended() {
        let warning = |effects| {
            let mut error = ErrorOutput::message("writer fenced on branch 'main'".to_string());
            error.disposition = Some(DispositionOutput {
                effects,
                action: DispositionAction::Refresh,
            });
            delete_failure_warning("feature", &error)
        };
        assert_eq!(
            warning(DispositionEffects::None),
            "warning: merged, but could not delete branch 'feature': writer fenced on branch 'main'"
        );
        assert_eq!(
            warning(DispositionEffects::Partial),
            "warning: merged, and ended branch 'feature', but its delete did not finish; \
             it is retirement pending until a `branch delete` finishes it: \
             writer fenced on branch 'main'"
        );
        assert_eq!(
            warning(DispositionEffects::Unknown),
            "warning: merged, but the delete of branch 'feature' failed and may have ended \
             it; check `branch list` before deleting again: writer fenced on branch 'main'"
        );
    }
}
