//! Owner checks for the cluster control files encountered across a deployment,
//! and a serving lifetime, including transient lock states.

use super::*;
use crate::state_lock::{
    StateLockAcquire, StateLockFile, acquire_state_lock, release_settled_lock,
};
use omnigraph_formats::{
    Location,
    cluster::{ledger, lock, operations},
};
use omnigraph_storage::{ObjectStorageAdapter, StorageAdapter, StorageKind};
use std::sync::Arc;

#[path = "../../../omnigraph-formats/tests/specimen/mod.rs"]
mod specimen;
use specimen::{Description, specimen};

const WRITER: &str = "a2988bcf7c3ec488bfcbd38c5619ae2d7dbdcdef";
const LEDGER_ID: &str = "01JBQZ0000000000000000ABCD";
const LOCK_ID: &str = "01JBQZ0000000000000000ABCE";

/// Match complete keys. Query and policy blobs contain external source bytes.
/// A beat or takeover claim is an existence marker with no format locator.
fn check_cluster_path(path: &str) -> Option<&'static str> {
    let parts: Vec<_> = path.split('/').collect();
    let pattern = match parts.as_slice() {
        ["__cluster", "resources", "deployment", file]
            if file
                .strip_suffix(".json")
                .is_some_and(authorization::valid_digest) =>
        {
            "__cluster/resources/deployment/<digest>.json"
        }
        [
            "__cluster",
            "resources",
            "query",
            "knowledge",
            "find_person",
            file,
        ] if file
            .strip_suffix(".gq")
            .is_some_and(authorization::valid_digest) =>
        {
            return Some("query source");
        }
        [
            "__cluster",
            "resources",
            "policy",
            "base" | "management",
            file,
        ] if file
            .strip_suffix(".yaml")
            .is_some_and(authorization::valid_digest) =>
        {
            return Some("policy source");
        }
        ["__cluster", "lease", id, file] if deployment::canonical_ulid(id) => {
            if *file == "superseded.json" {
                return Some("takeover claim");
            }
            let seq = file.strip_prefix("beat-")?.strip_suffix(".json")?;
            return (seq.len() == 20 && seq.parse::<u64>().is_ok()).then_some("lease beat");
        }
        _ => path,
    };
    omnigraph_formats::all()
        .find(|row| matches!(row.location, Location::Cluster(key) if key == pattern))
        .map(|row| row.id)
}

fn census(root: &Path) -> BTreeSet<&'static str> {
    crate::test_support::file_bytes(&root.join(CLUSTER_STATE_DIR))
        .keys()
        .map(|relative| {
            let path = format!(
                "{CLUSTER_STATE_DIR}/{}",
                relative.to_str().unwrap().replace('\\', "/")
            );
            check_cluster_path(&path)
                .unwrap_or_else(|| panic!("unclassified cluster object {path}"))
        })
        .collect()
}

#[tokio::test]
async fn apply_and_serve_classify_the_control_files_while_held_and_after_release() {
    let dir = identity_fixture();
    apply_identity_fixture(dir.path()).await;
    let (snapshot, _, owner) = admit_serving_snapshot(dir.path().to_str().unwrap())
        .await
        .unwrap()
        .into_parts();
    assert_eq!(snapshot.graphs.len(), 1);
    let mut expected = BTreeSet::from([
        "cluster.ledger",
        "cluster.lock",
        "cluster.operations",
        "cluster.deployment_bundle",
        "query source",
        "policy source",
    ]);
    assert_eq!(census(dir.path()), expected);
    owner.unwrap().release_after_settlement().await.unwrap();
    expected.remove("cluster.lock");
    assert_eq!(census(dir.path()), expected);
    for bad in [
        "__cluster/future.json",
        "__cluster/state.json/extra",
        "__cluster/resources/deployment/new.json",
        "__cluster/resources/policy/base/unknown.yaml",
        "__cluster/lease/stray/beat-00000000000000000001.json",
    ] {
        assert_eq!(check_cluster_path(bad), None, "{bad}");
    }
}

fn check_lock(body: &str, version: u32, operation: &str) {
    let varying = match version {
        lock::HELD => "lock_id, created_at, pid",
        lock::RELEASED => "lock_id, created_at, pid, release_id",
        lock::LEASED => "lock_id, created_at, pid, lease_seconds",
        _ => unreachable!(),
    };
    let original = specimen(
        lock::FORMAT.id,
        version,
        "body.json",
        body.as_bytes(),
        Description {
            writer: WRITER,
            input: if version == lock::LEASED {
                "S3 serve after clean release"
            } else {
                "S3 apply on an empty root"
            },
            expected: match version {
                lock::HELD => "Held apply lock",
                lock::RELEASED => "Released apply marker at the same key",
                _ => "Held serving lock with a lease",
            },
            varying,
        },
    );
    let original = std::str::from_utf8(&original).unwrap();
    for text in [original, body] {
        let lock = StateLockFile::parse(text).unwrap();
        assert_eq!(lock.operation(), operation);
        assert!(deployment::canonical_ulid(lock.lock_id()));
        assert!(lock.created_at().ends_with('Z'));
        assert!(lock.pid() > 0);
        assert_eq!(lock.is_released(), version == lock::RELEASED);
        assert_eq!(lock.lease_seconds().is_some(), version == lock::LEASED);
    }
    // Compare the rendered bytes as well as the decoded values. Replace only
    // the named volatile scalars, keeping keys, ordering and layout intact.
    let current = omnigraph::loader::parse_unique_json(body).unwrap();
    let saved = omnigraph::loader::parse_unique_json(original).unwrap();
    assert_eq!(current["version"], version);
    assert_eq!(current["pid"], std::process::id());
    if version == lock::LEASED {
        assert_eq!(
            current["lease_seconds"],
            crate::lease::configured_lease_seconds()
        );
    }
    let mut normalized = body.to_owned();
    for field in varying.split(", ") {
        let from = format!("\"{field}\": {}", current[field]);
        let to = format!("\"{field}\": {}", saved[field]);
        assert!(normalized.contains(&from));
        normalized = normalized.replacen(&from, &to, 1);
    }
    assert_eq!(normalized, original);
}

#[tokio::test]
async fn lock_writers_keep_the_same_key_across_release_and_restart() {
    let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
    let root = "/format-tests";
    let uri = format!("{root}/{CLUSTER_LOCK_FILE}");
    assert_eq!(check_cluster_path(CLUSTER_LOCK_FILE), Some(lock::FORMAT.id));
    for (operation, version) in [("apply", lock::HELD), ("serve", lock::LEASED)] {
        let StateLockAcquire::Acquired(mut guard) = acquire_state_lock(
            storage.clone(),
            storage.clone(),
            StorageKind::S3,
            &uri,
            operation,
        )
        .await
        .unwrap() else {
            panic!("lock was not acquired")
        };
        check_lock(&storage.read_text(&uri).await.unwrap(), version, operation);
        if let Some(dir) = guard.stop_lease().await {
            let beats = storage.list_dir(&dir).await.unwrap();
            assert!(!beats.is_empty());
            for beat in beats {
                let (_, key) = beat.split_once("__cluster/").unwrap();
                assert_eq!(
                    check_cluster_path(&format!("__cluster/{key}")),
                    Some("lease beat")
                );
            }
        }
        release_settled_lock(&storage, StorageKind::S3, &uri, guard.lock_id())
            .await
            .unwrap();
        if operation == "apply" {
            check_lock(
                &storage.read_text(&uri).await.unwrap(),
                lock::RELEASED,
                operation,
            );
        }
    }
}

#[tokio::test]
async fn first_ledger_and_empty_operation_record_match_their_writers() {
    let dir = fixture();
    let store = ClusterStore::for_config_dir(dir.path()).unwrap();
    let mut state = deployment::bootstrap_state(types::AdmissionStamp::first(LOCK_ID));
    state.ledger_id = Some(LEDGER_ID.into());
    assert!(deployment::pristine_bootstrap_state(&state));
    store
        .write_state(&state, None, &mut store.observations())
        .await
        .unwrap();
    let record = OperationRecord::new(LEDGER_ID);
    assert!(matches!(
        store.write_operations(&record, None).await.unwrap(),
        OperationWrite::Written { .. }
    ));
    for (id, version, path, expected) in [
        (
            ledger::FORMAT.id,
            ledger::STAMPED,
            CLUSTER_STATE_FILE,
            "First stamped ledger at revision 1 with no deployments",
        ),
        (
            operations::FORMAT.id,
            operations::V1,
            CLUSTER_OPERATIONS_FILE,
            "Empty operation record bound to the ledger",
        ),
    ] {
        let path = dir.path().join(path);
        let bytes = fs::read(&path).unwrap();
        let original = specimen(
            id,
            version,
            "body.json",
            &bytes,
            Description {
                writer: WRITER,
                input: "ledger_id 01JBQZ0000000000000000ABCD and initial lock_id 01JBQZ0000000000000000ABCE",
                expected,
                varying: "none",
            },
        );
        assert_eq!(bytes, original);
        fs::write(path, original).unwrap();
    }
    let saved = store
        .read_state_for(&mut store.observations(), gate::SERVE)
        .await
        .unwrap()
        .state
        .unwrap();
    assert_eq!(saved.ledger_id.as_deref(), Some(LEDGER_ID));
    assert_eq!(saved.admission_stamp, state.admission_stamp);
    assert!(deployment::pristine_bootstrap_state(&saved));
    assert_eq!(store.read_operations().await.unwrap().unwrap().0, record);
}
