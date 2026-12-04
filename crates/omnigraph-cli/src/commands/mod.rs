//! Command-family handlers and their invocation inputs.

pub(crate) mod cluster;
pub(crate) mod control;
pub(crate) mod history;
pub(crate) mod local;
pub(crate) mod maintenance;
pub(crate) mod mcp;
pub(crate) mod query;
pub(crate) mod schema;
pub(crate) mod studio;
pub(crate) mod transfer;

pub(crate) mod targets;

fn resolve_read_target(
    branch: Option<String>,
    snapshot: Option<String>,
) -> color_eyre::Result<omnigraph::db::ReadTarget> {
    use omnigraph::db::{ReadTarget, SnapshotId};
    match (branch, snapshot) {
        (Some(_), Some(_)) => {
            color_eyre::eyre::bail!("read target may specify branch or snapshot, not both")
        }
        (_, Some(id)) => Ok(ReadTarget::snapshot(SnapshotId::new(id))),
        (branch, None) => Ok(ReadTarget::branch(
            branch.unwrap_or_else(|| "main".to_string()),
        )),
    }
}
