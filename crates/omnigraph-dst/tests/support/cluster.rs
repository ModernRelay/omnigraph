// Gated as every file of this crate's tests is: without the flag the lib compiles empty.
#![cfg(tokio_unstable)]

//! Cluster setup the test binaries of this crate share (`scenarios.rs` and
//! `integration/`), so that two tests of one takeover start from one cluster.

use omnigraph_cluster::{
    DeploymentCaller, DeploymentLookup, apply_deployment, deployment_status,
    force_unlock_storage_root,
};
use omnigraph_dst::fixtures::TEST_SCHEMA;

/// A cluster at `root` with the one graph `test`, as an operator leaves it:
/// applied, converged and unlocked.
pub async fn applied_unlocked_cluster(root: &str) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("test.pg"), TEST_SCHEMA).unwrap();
    std::fs::write(
        dir.path().join("cluster.yaml"),
        format!("version: 1\nstorage: {root}\ngraphs:\n  test:\n    schema: test.pg\n"),
    )
    .unwrap();
    let caller = DeploymentCaller::storage_owner(None);
    let applied = apply_deployment(dir.path(), None, &caller, |_, _, _| {})
        .await
        .unwrap();
    assert!(matches!(applied, DeploymentLookup::Complete { result } if result.converged));
    if let Some(id) = deployment_status(root, None, &caller)
        .await
        .unwrap()
        .lock_id
    {
        force_unlock_storage_root(root, &id).await.unwrap();
    }
}
