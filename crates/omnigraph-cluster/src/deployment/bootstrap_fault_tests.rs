//! The in-memory backend supplies real atomic create/CAS semantics. This test
//! adapter records the actual requests and injects lost acknowledgements only
//! after the backend committed them; no production failpoint substitutes for
//! an uncertain storage response.
#[path = "bootstrap_fault_tests/admission_stamps.rs"]
mod admission_stamps;
use super::*;
use omnigraph_storage::{
    ListDirBounds, ObjectStorageAdapter, Result as StorageResult, StorageAdapter,
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::{Barrier, Notify};

const URI_PREFIX: &str = "s3://bootstrap-tests/";
const ROOT: &str = super::tests::ROOT;

#[derive(Clone, Debug)]
struct Write {
    uri: String,
    payload: String,
    expected_version: Option<String>,
    predecessor: Option<(String, String)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Point {
    LockCreate,
    StateCreate,
    StateAccepted,
    StateTerminal,
    LedgerStamp,
    OperationsStamp,
    Claim,
    Release,
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    LostResponse,
    CancelAfterCommit,
    /// The store refuses the conditional replace, which applies nothing.
    Refused,
    /// The real backend applies the conditional replace and answers without
    /// its new ETag.
    AppliedWithoutToken,
}

#[derive(Debug)]
struct Controlled {
    inner: ObjectStorageAdapter,
    allow_fixture_setup: bool,
    writes: Mutex<Vec<Write>>,
    forbidden_calls: AtomicUsize,
    fault: Mutex<Option<(Point, Fault)>>,
    stamps: Mutex<admission_stamps::StampRequests>,
    committed: Notify,
    claim_barrier: Mutex<Option<Arc<Barrier>>>,
    claim_attempts: AtomicUsize,
}

impl Controlled {
    fn new() -> Self {
        Self {
            inner: ObjectStorageAdapter::in_memory(),
            allow_fixture_setup: false,
            writes: Mutex::default(),
            forbidden_calls: AtomicUsize::new(0),
            fault: Mutex::default(),
            stamps: Mutex::default(),
            committed: Notify::new(),
            claim_barrier: Mutex::default(),
            claim_attempts: AtomicUsize::new(0),
        }
    }

    fn key<'a>(&self, uri: &'a str) -> &'a str {
        uri.strip_prefix(URI_PREFIX)
            .expect("test-only S3 namespace")
    }

    fn point(uri: &str, payload: &str, cas: bool) -> Option<Point> {
        if uri.ends_with("/__cluster/lock.json") {
            Some(
                if serde_json::from_str::<serde_json::Value>(payload).unwrap()["release_id"]
                    .is_string()
                {
                    Point::Release
                } else if cas {
                    Point::Claim
                } else {
                    Point::LockCreate
                },
            )
        } else if uri.ends_with("/__cluster/state.json") {
            if !cas {
                Some(Point::StateCreate)
            } else {
                match serde_json::from_str::<serde_json::Value>(payload).unwrap()["state_revision"]
                    .as_u64()
                {
                    Some(2) => Some(Point::StateAccepted),
                    Some(3) => Some(Point::StateTerminal),
                    _ => None,
                }
            }
        } else {
            None
        }
    }

    async fn after_commit(&self, point: Option<Point>) -> StorageResult<()> {
        let fault = {
            let mut active = self.fault.lock().unwrap();
            if active.is_some_and(|(expected, _)| Some(expected) == point) {
                active.take().map(|(_, fault)| fault)
            } else {
                None
            }
        };
        match fault {
            // The storage contract surfaces a conditional write's lost
            // answer only as `Unresolved`, at every point.
            Some(Fault::LostResponse) => Err(omnigraph_storage::StorageError::Unresolved(
                omnigraph_storage::StorageFailure::new(
                    omnigraph_storage::StorageFailureKind::Transient,
                    "injected response lost after backend commit",
                ),
            )),
            Some(Fault::CancelAfterCommit) => {
                self.committed.notify_one();
                std::future::pending::<StorageResult<()>>().await
            }
            // Both act before the write (`write_text_if_match`).
            Some(Fault::Refused | Fault::AppliedWithoutToken) | None => Ok(()),
        }
    }

    fn forbid<T>(&self, operation: &str) -> StorageResult<T> {
        self.forbidden_calls.fetch_add(1, Ordering::SeqCst);
        Err(std::io::Error::other(format!(
            "forbidden bootstrap storage operation: {operation}"
        ))
        .into())
    }

    async fn read(&self, name: &str) -> String {
        self.read_text(&format!("{ROOT}/{name}")).await.unwrap()
    }

    fn arm(&self, point: Point, fault: Fault) {
        *self.fault.lock().unwrap() = Some((point, fault));
    }

    async fn assert_no_forbidden_calls(&self) {
        // A regression to asynchronous Drop cleanup must run before asserting
        // the DELETE trap. In-memory operations otherwise need never yield.
        tokio::task::yield_now().await;
        assert_eq!(self.forbidden_calls.load(Ordering::SeqCst), 0);
    }
}

fn is_lease_key(uri: &str) -> bool {
    uri.contains("/__cluster/lease/")
}

pub(super) fn memory_adapter() -> Arc<dyn StorageAdapter> {
    let mut adapter = Controlled::new();
    adapter.allow_fixture_setup = true;
    Arc::new(adapter)
}

#[async_trait::async_trait]
impl StorageAdapter for Controlled {
    async fn read_text(&self, uri: &str) -> StorageResult<String> {
        self.inner.read_text(self.key(uri)).await
    }
    async fn read_text_if_exists(&self, uri: &str) -> StorageResult<Option<String>> {
        self.inner.read_text_if_exists(self.key(uri)).await
    }
    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<String>> {
        self.inner
            .read_text_if_exists_bounded(self.key(uri), max_bytes)
            .await
    }
    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<Vec<u8>>> {
        self.inner
            .read_bytes_if_exists_bounded(self.key(uri), max_bytes)
            .await
    }
    async fn exists(&self, uri: &str) -> StorageResult<bool> {
        self.inner.exists(self.key(uri)).await
    }
    async fn read_text_versioned(&self, uri: &str) -> StorageResult<(String, String)> {
        self.inner.read_text_versioned(self.key(uri)).await
    }
    async fn read_text_versioned_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<(String, String)>> {
        self.inner
            .read_text_versioned_if_exists_bounded(self.key(uri), max_bytes)
            .await
    }
    async fn list_dir(&self, uri: &str) -> StorageResult<Vec<String>> {
        self.inner.list_dir(self.key(uri)).await.map(|entries| {
            entries
                .into_iter()
                .map(|entry| format!("{URI_PREFIX}{entry}"))
                .collect()
        })
    }
    async fn list_dir_bounded(
        &self,
        uri: &str,
        suffix: &str,
        bounds: ListDirBounds,
    ) -> StorageResult<Vec<String>> {
        self.inner
            .list_dir_bounded(self.key(uri), suffix, bounds)
            .await
            .map(|entries| {
                entries
                    .into_iter()
                    .map(|entry| format!("{URI_PREFIX}{entry}"))
                    .collect()
            })
    }
    async fn write_text(&self, uri: &str, contents: &str) -> StorageResult<()> {
        if self.allow_fixture_setup {
            self.inner.write_text(self.key(uri), contents).await
        } else {
            self.forbid("unconditional text PUT")
        }
    }
    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> StorageResult<()> {
        if self.allow_fixture_setup {
            self.inner.write_bytes(self.key(uri), contents).await
        } else {
            self.forbid("unconditional bytes PUT")
        }
    }
    async fn rename_text(&self, _from: &str, _to: &str) -> StorageResult<()> {
        self.forbid("rename")
    }
    // The lease deletes only its owner's own heartbeats, keys no other
    // process writes; every other delete stays forbidden, so a delayed
    // delete can never reach the lock key a successor holds.
    async fn delete(&self, uri: &str) -> StorageResult<()> {
        if is_lease_key(uri) {
            self.inner.delete(self.key(uri)).await
        } else {
            self.forbid("DELETE")
        }
    }
    async fn delete_prefix(&self, uri: &str) -> StorageResult<()> {
        if is_lease_key(uri) {
            self.inner.delete_prefix(self.key(uri)).await
        } else {
            self.forbid("prefix DELETE")
        }
    }

    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> StorageResult<bool> {
        if self.holds_heartbeat(uri) {
            std::future::pending::<()>().await;
        }
        if uri.ends_with(crate::CLUSTER_OPERATIONS_FILE) {
            self.race_first_create(uri).await?;
        }
        let created = self
            .inner
            .write_text_if_absent(self.key(uri), contents)
            .await?;
        if created {
            self.writes.lock().unwrap().push(Write {
                uri: uri.into(),
                payload: contents.into(),
                expected_version: None,
                predecessor: None,
            });
            self.after_commit(Self::point(uri, contents, false)).await?;
        }
        Ok(created)
    }

    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected: &str,
    ) -> StorageResult<Option<String>> {
        let predecessor = self.inner.read_text_versioned(self.key(uri)).await?;
        let point = if uri.ends_with(CLUSTER_STATE_FILE)
            && serde_json::from_str::<serde_json::Value>(&predecessor.0).unwrap()["admission_stamp"]
                != serde_json::from_str::<serde_json::Value>(contents).unwrap()["admission_stamp"]
        {
            Some(Point::LedgerStamp)
        } else if uri.ends_with(crate::CLUSTER_OPERATIONS_FILE) {
            Some(Point::OperationsStamp)
        } else {
            Self::point(uri, contents, true)
        };
        if uri.ends_with(CLUSTER_STATE_FILE) {
            self.hold_acceptance(contents, expected).await;
        }
        self.intercept_stamp(point, uri, &predecessor.0, expected)
            .await?;
        if uri.ends_with("/__cluster/lock.json") {
            self.claim_attempts.fetch_add(1, Ordering::SeqCst);
            let barrier = self.claim_barrier.lock().unwrap().clone();
            if let Some(barrier) = barrier {
                barrier.wait().await;
            }
        }
        let before_write = {
            let mut active = self.fault.lock().unwrap();
            match *active {
                Some((armed, fault @ (Fault::Refused | Fault::AppliedWithoutToken)))
                    if Some(armed) == point =>
                {
                    *active = None;
                    Some(fault)
                }
                _ => None,
            }
        };
        match before_write {
            Some(Fault::Refused) => {
                return Err(omnigraph_storage::StorageError::Backend(
                    omnigraph_storage::StorageFailure::new(
                        omnigraph_storage::StorageFailureKind::Configuration,
                        "injected refusal of the conditional replace",
                    ),
                ));
            }
            Some(Fault::AppliedWithoutToken) => {
                self.inner.omit_write_etag(true);
                let answer = self
                    .inner
                    .write_text_if_match(self.key(uri), contents, expected)
                    .await;
                self.inner.omit_write_etag(false);
                return answer;
            }
            _ => {}
        }
        let version = self
            .inner
            .write_text_if_match(self.key(uri), contents, expected)
            .await?;
        if version.is_some() {
            assert_eq!(
                predecessor.1, expected,
                "record the real backend predecessor"
            );
            self.writes.lock().unwrap().push(Write {
                uri: uri.into(),
                payload: contents.into(),
                expected_version: Some(expected.into()),
                predecessor: Some(predecessor),
            });
            self.after_commit(point).await?;
        }
        Ok(version)
    }
}

fn fixture() -> (
    tempfile::TempDir,
    CapturedDeployment,
    ClusterStore,
    Arc<Controlled>,
) {
    let (directory, bundle, store, _) = super::tests::fixture();
    let adapter = Arc::new(Controlled::new());
    let store = store.with_bootstrap_test_adapter(adapter.clone());
    (directory, bundle, store, adapter)
}

#[tokio::test]
async fn backend_recorded_late_conditional_writes_cannot_replace_claimed_state() {
    let (_directory, bundle, store, adapter) = fixture();
    let receipt = bootstrap_in_store(&store, &bundle, &super::tests::owner())
        .await
        .unwrap();
    let bootstrap_writes = adapter.writes.lock().unwrap().clone();
    let state_writes: Vec<_> = bootstrap_writes
        .iter()
        .filter(|write| write.uri.ends_with(CLUSTER_STATE_FILE))
        .collect();
    assert_eq!(state_writes.len(), 3);
    assert!(state_writes[0].expected_version.is_none());
    assert!(
        state_writes[1..]
            .iter()
            .all(|write| write.predecessor.is_some())
    );
    let admitted = claim_in_store(&store, &receipt).await.unwrap();
    let state = adapter.read(CLUSTER_STATE_FILE).await;
    let lock = adapter.read(CLUSTER_LOCK_FILE).await;
    for write in &bootstrap_writes {
        if let Some(expected) = &write.expected_version {
            // Replay the exact old PUT, including the real predecessor token,
            // directly against the backend. There is no fresh store pre-read.
            assert!(
                adapter
                    .inner
                    .write_text_if_match(adapter.key(&write.uri), &write.payload, expected)
                    .await
                    .unwrap()
                    .is_none()
            );
        } else {
            assert!(
                !adapter
                    .inner
                    .write_text_if_absent(adapter.key(&write.uri), &write.payload)
                    .await
                    .unwrap()
            );
        }
    }
    assert_eq!(adapter.read(CLUSTER_STATE_FILE).await, state);
    assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, lock);
    drop(admitted);
    assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, lock);
    adapter.assert_no_forbidden_calls().await;
}

#[tokio::test]
async fn both_claimants_reach_cas_with_the_same_old_etag_but_only_one_wins() {
    let (_directory, bundle, store, adapter) = fixture();
    let receipt = bootstrap_in_store(&store, &bundle, &super::tests::owner())
        .await
        .unwrap();
    *adapter.claim_barrier.lock().unwrap() = Some(Arc::new(Barrier::new(2)));
    let (one, two) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            claim_in_store(&store, &receipt),
            claim_in_store(&store, &receipt)
        )
    })
    .await
    .expect("both claimants must reach their exact-version CAS");
    *adapter.claim_barrier.lock().unwrap() = None;
    assert_eq!(adapter.claim_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(usize::from(one.is_ok()) + usize::from(two.is_ok()), 1);
    let lock = adapter.read(CLUSTER_LOCK_FILE).await;
    drop((one, two));
    assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, lock);
    adapter.assert_no_forbidden_calls().await;
}

#[tokio::test]
async fn committed_bootstrap_writes_with_lost_responses_retain_exclusion() {
    for point in [
        Point::LockCreate,
        Point::StateCreate,
        Point::StateAccepted,
        Point::StateTerminal,
    ] {
        let (_directory, bundle, store, adapter) = fixture();
        adapter.arm(point, Fault::LostResponse);
        assert!(
            bootstrap_in_store(&store, &bundle, &super::tests::owner())
                .await
                .is_err()
        );
        assert!(
            adapter.fault.lock().unwrap().is_none(),
            "fault must run after a real write"
        );
        let lock = adapter.read(CLUSTER_LOCK_FILE).await;
        assert!(
            bootstrap_in_store(&store, &bundle, &super::tests::owner())
                .await
                .is_err()
        );
        assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, lock);
        adapter.assert_no_forbidden_calls().await;
    }
}

#[tokio::test]
async fn committed_claim_with_lost_response_grants_no_replay_admission() {
    let (_directory, bundle, store, adapter) = fixture();
    let receipt = bootstrap_in_store(&store, &bundle, &super::tests::owner())
        .await
        .unwrap();
    adapter.arm(Point::Claim, Fault::LostResponse);
    assert!(claim_in_store(&store, &receipt).await.is_err());
    assert!(adapter.fault.lock().unwrap().is_none());
    let lock = adapter.read(CLUSTER_LOCK_FILE).await;
    assert_ne!(
        serde_json::from_str::<serde_json::Value>(&lock).unwrap()["lock_id"],
        receipt.bootstrap_lock_id
    );
    assert!(claim_in_store(&store, &receipt).await.is_err());
    assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, lock);

    adapter.assert_no_forbidden_calls().await;

    // An ordinary admission's claim over a released lock that applied with
    // no usable answer, whether the answer was lost or the backend omitted
    // its new ETag, names the lock it announced as unconfirmed: the claim may
    // be what the root holds (the storage contract's `Unresolved`).
    for fault in [Fault::LostResponse, Fault::AppliedWithoutToken] {
        let (_directory, bundle, store, adapter) = fixture();
        let receipt = bootstrap_in_store(&store, &bundle, &super::tests::owner())
            .await
            .unwrap();
        let (_, _, owner) = claim_in_store(&store, &receipt).await.unwrap().into_parts();
        owner.unwrap().release_after_settlement().await.unwrap();
        let released = adapter.read(CLUSTER_LOCK_FILE).await;
        adapter.arm(Point::Claim, fault);
        let mut announced = None;
        let error = crate::admission::acquire_with_store_checked(
            &store,
            crate::ClusterAdmissionPurpose::GraphOperation,
            |lock_id: &str| {
                announced = Some(lock_id.to_owned());
                Ok(())
            },
            async |_, _| Ok(()),
        )
        .await
        .unwrap_err();
        assert!(adapter.fault.lock().unwrap().is_none(), "{fault:?}");
        let claimed = adapter.read(CLUSTER_LOCK_FILE).await;
        assert_ne!(claimed, released, "{fault:?}: the claim applied");
        let claimed_id = serde_json::from_str::<serde_json::Value>(&claimed).unwrap()["lock_id"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(announced.as_deref(), Some(claimed_id.as_str()), "{fault:?}");
        assert_eq!(
            error.admission_lock,
            Some(crate::AdmissionLock::Unconfirmed {
                lock_id: claimed_id
            }),
            "{fault:?}: {error:?}"
        );
        adapter.assert_no_forbidden_calls().await;
    }
}

#[tokio::test]
async fn cancellation_after_backend_commit_never_releases_or_adopts_ownership() {
    for point in [
        Point::LockCreate,
        Point::StateCreate,
        Point::StateAccepted,
        Point::StateTerminal,
        Point::Claim,
    ] {
        let (_directory, bundle, store, adapter) = fixture();
        let caller = super::tests::owner();
        let receipt = if point == Point::Claim {
            Some(bootstrap_in_store(&store, &bundle, &caller).await.unwrap())
        } else {
            None
        };
        adapter.arm(point, Fault::CancelAfterCommit);
        {
            let operation = async {
                if let Some(receipt) = &receipt {
                    claim_in_store(&store, receipt).await.map(|_| ())
                } else {
                    bootstrap_in_store(&store, &bundle, &caller)
                        .await
                        .map(|_| ())
                }
            };
            tokio::pin!(operation);
            tokio::select! {
                result = &mut operation => panic!("operation must wait after commit: {result:?}"),
                () = adapter.committed.notified() => {},
                () = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("injected storage commit was not reached"),
            }
            // Leaving the scope cancels the actual suspended storage future.
        }
        let lock = adapter.read(CLUSTER_LOCK_FILE).await;
        if let Some(receipt) = &receipt {
            assert!(claim_in_store(&store, receipt).await.is_err());
        } else {
            assert!(bootstrap_in_store(&store, &bundle, &caller).await.is_err());
        }
        assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, lock);
        adapter.assert_no_forbidden_calls().await;
    }
}

#[tokio::test]
async fn clean_release_and_concurrent_reacquisition_keep_delayed_writes_harmless() {
    use crate::admission::{ClusterAdmissionPurpose, acquire_with_store};

    let (_directory, bundle, store, adapter) = fixture();
    let receipt = bootstrap_in_store(&store, &bundle, &super::tests::owner())
        .await
        .unwrap();
    let (_, _, owner) = claim_in_store(&store, &receipt).await.unwrap().into_parts();
    let owner = owner.unwrap();
    let old_id = owner.lock_id().to_owned();
    let previous_state = adapter.read(CLUSTER_STATE_FILE).await;
    assert!(store.release_settled("not-the-owner").await.is_err());
    owner.release_after_settlement().await.unwrap();
    let released = adapter.read(CLUSTER_LOCK_FILE).await;
    let released_value: serde_json::Value = serde_json::from_str(&released).unwrap();
    assert_eq!(released_value["version"], 2);
    assert_eq!(released_value["lock_id"], old_id);
    assert!(released_value["release_id"].is_string());
    let mut observations = store.observations();
    let mut diagnostics = Vec::new();
    store
        .observe_lock(&mut observations, &mut diagnostics)
        .await;
    assert!(!observations.locked);
    assert!(observations.lock_id.is_none());
    assert!(diagnostics.is_empty());
    // A released marker must not be deleted through an old exact-ID repair.
    assert!(
        store
            .force_unlock(&old_id, &mut observations)
            .await
            .is_err()
    );
    assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, released);
    let old_writes = adapter.writes.lock().unwrap().clone();

    *adapter.claim_barrier.lock().unwrap() = Some(Arc::new(Barrier::new(2)));
    let (one, two) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(
            acquire_with_store(&store, ClusterAdmissionPurpose::Serve),
            acquire_with_store(&store, ClusterAdmissionPurpose::Serve)
        )
    })
    .await
    .expect("both ordinary claimants reach marker CAS");
    *adapter.claim_barrier.lock().unwrap() = None;
    let next = match (one, two) {
        (Ok(Some(owner)), Err(error)) | (Err(error), Ok(Some(owner))) => {
            assert_eq!(error.code, "state_lock_held");
            owner
        }
        other => panic!("exactly one successor must acquire: {other:?}"),
    };
    assert_ne!(next.lock_id(), old_id);
    next.validate_serving().unwrap();
    let state = adapter.read(CLUSTER_STATE_FILE).await;
    let mut expected: serde_json::Value = serde_json::from_str(&previous_state).unwrap();
    assert_eq!(expected["admission_stamp"]["generation"], 2);
    expected["admission_stamp"] = serde_json::json!({"lock_id": next.lock_id(), "generation": 3});
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&state).unwrap(),
        expected
    );
    let current = adapter.read(CLUSTER_LOCK_FILE).await;
    for write in old_writes {
        if let Some(expected) = write.expected_version {
            assert!(
                adapter
                    .inner
                    .write_text_if_match(adapter.key(&write.uri), &write.payload, &expected)
                    .await
                    .unwrap()
                    .is_none()
            );
        } else if is_lease_key(&write.uri) {
            // The old owner's beats left with its released lease, so a
            // delayed beat can land again, but only under the old owner's own
            // lease directory, which no successor watches.
            assert!(
                write.uri.contains(&format!("/__cluster/lease/{old_id}/")),
                "{}",
                write.uri
            );
            adapter
                .inner
                .write_text_if_absent(adapter.key(&write.uri), &write.payload)
                .await
                .unwrap();
        } else {
            assert!(
                !adapter
                    .inner
                    .write_text_if_absent(adapter.key(&write.uri), &write.payload)
                    .await
                    .unwrap()
            );
        }
    }
    assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, current);
    assert_eq!(adapter.read(CLUSTER_STATE_FILE).await, state);
    assert!(claim_in_store(&store, &receipt).await.is_err());
    drop(next);
    assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, current);
    adapter.assert_no_forbidden_calls().await;
}

/// The first direct apply on a fresh root bootstraps the ledger and releases
/// that lock before the deployment. When the release acknowledgement is lost
/// after the backend committed it, the lock is free, so the diagnostic must not
/// say it is held: it names the admission to compare with `cluster status`.
#[tokio::test]
async fn lost_bootstrap_release_acknowledgement_is_reported_unconfirmed_issue_1359() {
    let (_directory, bundle, store, adapter) = fixture();
    adapter.arm(Point::Release, Fault::LostResponse);
    let error = crate::deployment::execution::bootstrap_ledger(
        &store,
        &bundle,
        &super::tests::owner(),
        crate::store::log_lock_request,
    )
    .await
    .unwrap_err();
    assert!(adapter.fault.lock().unwrap().is_none());
    let lock: serde_json::Value =
        serde_json::from_str(&adapter.read(CLUSTER_LOCK_FILE).await).unwrap();
    assert!(lock["release_id"].is_string(), "{lock}");
    let lock_id = lock["lock_id"].as_str().unwrap();
    assert!(!error.message.contains("remains held"), "{error:?}");
    assert!(error.message.contains(lock_id), "{error:?}");
    assert!(error.message.contains("cluster status --json"), "{error:?}");
    assert!(
        error.message.contains("lost after backend commit"),
        "{error:?}"
    );
    assert_eq!(error.code, "cluster_admission_release_failed");
    assert_eq!(error.path, CLUSTER_LOCK_FILE);
    adapter.assert_no_forbidden_calls().await;
}

/// A failed release says what it left, from what storage answered. The
/// store refusing the release's conditional replace applied nothing, so the
/// root still holds the exact lock: held, never unconfirmed (a lost answer is
/// unconfirmed, `lost_release_acknowledgement_never_replays_over_the_successor`).
/// A lock replaced before the release applied is no longer held: nothing is
/// left, and nothing is to be unlocked.
#[tokio::test]
async fn release_failures_name_what_storage_left() {
    for replaced in [false, true] {
        let (_directory, bundle, store, adapter) = fixture();
        let receipt = bootstrap_in_store(&store, &bundle, &super::tests::owner())
            .await
            .unwrap();
        let (_, _, owner) = claim_in_store(&store, &receipt).await.unwrap().into_parts();
        let owner = owner.unwrap();
        let lock_id = owner.lock_id().to_owned();
        let held = adapter.read(CLUSTER_LOCK_FILE).await;
        if replaced {
            let uri = format!("{ROOT}/{CLUSTER_LOCK_FILE}");
            let (_, version) = adapter
                .inner
                .read_text_versioned(adapter.key(&uri))
                .await
                .unwrap();
            let other = held.replace(&lock_id, "01M9TVV771492PE6STAPWE4TRB");
            adapter
                .inner
                .write_text_if_match(adapter.key(&uri), &other, &version)
                .await
                .unwrap()
                .unwrap();
        } else {
            adapter.arm(Point::Release, Fault::Refused);
        }
        let error = owner.release_after_settlement().await.unwrap_err();
        if replaced {
            assert_eq!(error.code, "cluster_admission_lost", "{error:?}");
            assert_eq!(error.admission_lock, None, "{error:?}");
        } else {
            assert!(adapter.fault.lock().unwrap().is_none());
            assert_eq!(error.code, "cluster_admission_release_refused", "{error:?}");
            assert_eq!(
                error.admission_lock,
                Some(crate::AdmissionLock::Held { lock_id }),
                "{error:?}"
            );
            assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, held);
        }
        adapter.assert_no_forbidden_calls().await;
    }
}

#[tokio::test]
async fn lost_release_acknowledgement_never_replays_over_the_successor() {
    use crate::admission::{ClusterAdmissionPurpose, acquire_with_store};

    for fault in [Fault::LostResponse, Fault::CancelAfterCommit] {
        let (_directory, bundle, store, adapter) = fixture();
        let receipt = bootstrap_in_store(&store, &bundle, &super::tests::owner())
            .await
            .unwrap();
        let (_, _, owner) = claim_in_store(&store, &receipt).await.unwrap().into_parts();
        let owner = owner.unwrap();
        let old_id = owner.lock_id().to_owned();
        adapter.arm(Point::Release, fault);
        match fault {
            Fault::LostResponse => {
                let error = crate::deployment::execution::release_converged_deployment(
                    owner,
                    &receipt.deployment_id,
                )
                .await
                .unwrap_err();
                assert_eq!(error.code, "cluster_admission_release_failed");
                // The release may have landed: the lock is unconfirmed, never held.
                assert_eq!(
                    error.admission_lock,
                    Some(crate::AdmissionLock::Unconfirmed {
                        lock_id: old_id.clone()
                    })
                );
                assert!(error.message.contains(&receipt.deployment_id), "{error:?}");
                assert!(error.message.contains(&old_id), "{error:?}");
                assert!(
                    error.message.contains("lost after backend commit"),
                    "{error:?}"
                );
                assert!(error.message.contains("cluster status"), "{error:?}");
                assert!(!error.message.contains("remains held"), "{error:?}");
                assert_eq!(error.path, CLUSTER_LOCK_FILE);
            }
            Fault::CancelAfterCommit => {
                let release = owner.release_after_settlement();
                tokio::pin!(release);
                tokio::select! {
                    result = &mut release => panic!("release must wait after commit: {result:?}"),
                    () = adapter.committed.notified() => {},
                    () = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("release did not reach backend"),
                }
            }
            Fault::Refused | Fault::AppliedWithoutToken => {
                unreachable!("this test arms only lost and cancelled answers")
            }
        }
        assert!(adapter.fault.lock().unwrap().is_none());
        let release = adapter.writes.lock().unwrap().last().unwrap().clone();
        let next = acquire_with_store(&store, ClusterAdmissionPurpose::Serve)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(next.lock_id(), old_id);
        let current = adapter.read(CLUSTER_LOCK_FILE).await;
        assert!(
            adapter
                .inner
                .write_text_if_match(
                    adapter.key(&release.uri),
                    &release.payload,
                    release.expected_version.as_deref().unwrap()
                )
                .await
                .unwrap()
                .is_none()
        );
        assert!(store.release_settled(&old_id).await.is_err());
        assert_eq!(adapter.read(CLUSTER_LOCK_FILE).await, current);
        drop(next);
        adapter.assert_no_forbidden_calls().await;
    }
}
