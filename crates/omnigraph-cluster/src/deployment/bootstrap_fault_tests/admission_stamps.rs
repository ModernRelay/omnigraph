//! Drive the ordinary serving-admission path through the real CAS backend.
use super::*;
use crate::admission::acquire_with_store;
use crate::{CLUSTER_OPERATIONS_FILE, ClusterAdmission, ClusterAdmissionPurpose};

#[derive(Debug, Default)]
pub(super) struct StampRequests {
    expected: Vec<(Point, String)>,
    race: Option<(Point, usize)>,
    late: Option<(String, String)>,
    lose_before_commit: Option<Point>,
    first_create: Option<String>,
    silent_lease: Option<String>,
    capture_acceptance: bool,
    held_acceptance: Option<(String, String)>,
    late_ledger: Option<(String, String)>,
}

pub(super) fn unresolved() -> omnigraph_storage::StorageError {
    omnigraph_storage::StorageError::Unresolved(omnigraph_storage::StorageFailure::new(
        omnigraph_storage::StorageFailureKind::Transient,
        "the response was lost",
    ))
}

impl Controlled {
    pub(super) fn holds_heartbeat(&self, uri: &str) -> bool {
        is_lease_key(uri)
            && self
                .stamps
                .lock()
                .unwrap()
                .silent_lease
                .as_ref()
                .is_some_and(|id| uri.contains(&format!("/lease/{id}/beat-")))
    }
    pub(super) async fn race_first_create(&self, uri: &str) -> StorageResult<()> {
        let first = self.stamps.lock().unwrap().first_create.take();
        if let Some(first) = first {
            assert!(
                self.inner
                    .write_text_if_absent(self.key(uri), &first)
                    .await?
            );
        }
        Ok(())
    }

    pub(super) async fn hold_acceptance(&self, body: &str, etag: &str) {
        let held = {
            let mut plan = self.stamps.lock().unwrap();
            if plan.capture_acceptance
                && serde_json::from_str::<serde_json::Value>(body).unwrap()["outstanding"]
                    .is_object()
            {
                plan.capture_acceptance = false;
                plan.held_acceptance = Some((body.to_owned(), etag.to_owned()));
                true
            } else {
                false
            }
        };
        if held {
            self.committed.notify_one();
            std::future::pending::<()>().await;
        }
    }

    pub(super) async fn intercept_stamp(
        &self,
        point: Option<Point>,
        uri: &str,
        previous: &str,
        expected: &str,
    ) -> StorageResult<()> {
        let Some(point @ (Point::LedgerStamp | Point::OperationsStamp)) = point else {
            return Ok(());
        };
        let winner = {
            let mut plan = self.stamps.lock().unwrap();
            plan.expected.push((point, expected.to_owned()));
            if plan.lose_before_commit == Some(point) {
                plan.lose_before_commit = None;
                return Err(unresolved());
            }
            if point == Point::LedgerStamp && plan.late_ledger.is_some() {
                plan.late_ledger.take()
            } else if point == Point::OperationsStamp && plan.late.is_some() {
                plan.late.take()
            } else if let Some((target, n)) = &mut plan.race
                && *target == point
                && *n > 0
            {
                *n -= 1;
                Some((format!("{previous} "), expected.to_owned()))
            } else {
                None
            }
        };
        if let Some((body, version)) = winner {
            assert!(
                self.inner
                    .write_text_if_match(self.key(uri), &body, &version)
                    .await?
                    .is_some()
            );
        }
        Ok(())
    }
}

async fn serving(store: &ClusterStore) -> Result<ClusterAdmission, Diagnostic> {
    acquire_with_store(store, ClusterAdmissionPurpose::Serve)
        .await
        .map(Option::unwrap)
}

async fn initial_owner(bundle: &CapturedDeployment, store: &ClusterStore) -> ClusterAdmission {
    let receipt = bootstrap_in_store(store, bundle, &super::super::tests::owner())
        .await
        .unwrap();
    claim_in_store(store, &receipt)
        .await
        .unwrap()
        .into_parts()
        .2
        .unwrap()
}

fn add_operation(record: &mut crate::OperationRecord) -> String {
    let operation = crate::Operation::accepted(
        crate::new_operation_id(),
        "sample",
        "01K00000000000000000000003",
        crate::OperationRequest::Optimize(crate::OptimizeOptions::default()),
        "test",
        None,
    );
    let op_id = operation.operation_id.clone();
    record.active.insert(operation.scope(), operation);
    op_id
}

#[tokio::test(start_paused = true)]
async fn recovery_listing_failure_retains_its_cause_before_admission() {
    use crate::{CLUSTER_RECOVERIES_DIR, DiagnosticSeverity};
    use omnigraph_storage::{StorageFailure, StorageFailureKind};

    let (_dir, bundle, store, adapter) = fixture();
    initial_owner(&bundle, &store)
        .await
        .release_after_settlement()
        .await
        .unwrap();
    adapter.writes.lock().unwrap().clear();
    for (kind, cause) in [
        (StorageFailureKind::Transient, "list timed out"),
        (StorageFailureKind::Configuration, "list permission denied"),
    ] {
        *adapter.recovery_list_failure.lock().unwrap() = Some(StorageFailure::new(kind, cause));
        let error = crate::serve::read_snapshot_with_store(&store)
            .await
            .unwrap_err();
        let [error] = error.as_slice() else {
            panic!("expected just the listing failure: {error:?}");
        };
        assert_eq!(error.code, "recovery_sidecar_read_error");
        assert_eq!(error.path, CLUSTER_RECOVERIES_DIR);
        assert_eq!(error.severity, DiagnosticSeverity::Error);
        assert_eq!(error.storage_failure, Some(kind));
        assert!(error.message.contains(cause), "{error:?}");
        for purpose in [
            ClusterAdmissionPurpose::Serve,
            ClusterAdmissionPurpose::GraphOperation,
            ClusterAdmissionPurpose::Deployment,
        ] {
            let refusal = acquire_with_store(&store, purpose).await.unwrap_err();
            assert_eq!(&refusal, error);
        }

        let mut warnings = Vec::new();
        crate::warn_pending_recovery_sidecars(&store, &mut warnings).await;
        assert_eq!(
            warnings,
            [Diagnostic {
                severity: DiagnosticSeverity::Warning,
                ..error.clone()
            }]
        );
        assert!(adapter.writes.lock().unwrap().is_empty());
        adapter.assert_no_forbidden_calls().await;
    }
}

#[tokio::test(start_paused = true)]
async fn crash_between_control_stamps_preserves_the_winning_record_issue_1589() {
    for late_wins in [true, false] {
        let (_dir, bundle, store, adapter) = fixture();
        let a = initial_owner(&bundle, &store).await;
        let a_stamp = a.stamp().clone();
        let (mut record, etag) = a.peek_operations().await.unwrap().unwrap();
        let op_id = add_operation(&mut record);
        let late_payload = crate::operations::encode(&record).unwrap();
        drop(a);

        adapter.arm(Point::LedgerStamp, Fault::CancelAfterCommit);
        {
            let b = serving(&store);
            tokio::pin!(b);
            tokio::select! {
                result=&mut b => panic!("B must be held before its successful ledger reply: {result:?}"),
                ()=adapter.committed.notified()=> {}
            }
        }
        let intermediate = store
            .read_state(&mut store.observations())
            .await
            .unwrap()
            .state
            .unwrap();
        let b_stamp = intermediate.admission_stamp.unwrap();
        assert_eq!(b_stamp.generation, a_stamp.generation + 1);
        assert_ne!(b_stamp.lock_id, a_stamp.lock_id);
        assert_eq!(
            store
                .read_operations()
                .await
                .unwrap()
                .unwrap()
                .0
                .admission_stamp,
            Some(a_stamp)
        );

        adapter.stamps.lock().unwrap().expected.clear();
        if late_wins {
            adapter.stamps.lock().unwrap().late = Some((late_payload.clone(), etag.clone()));
        }
        let c = serving(&store).await.unwrap();
        if !late_wins {
            let uri = format!("{ROOT}/{CLUSTER_OPERATIONS_FILE}");
            assert!(
                adapter
                    .inner
                    .write_text_if_match(adapter.key(&uri), &late_payload, &etag)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let (stamped, _) = c.peek_operations().await.unwrap().unwrap();
        assert_eq!(stamped.admission_stamp.as_ref(), Some(c.stamp()));
        assert_eq!(c.stamp().generation, b_stamp.generation + 1);
        assert_eq!(
            stamped
                .operations()
                .filter(|op| op.operation_id == op_id)
                .count(),
            usize::from(late_wins)
        );
        let final_ledger = store
            .read_state(&mut store.observations())
            .await
            .unwrap()
            .state
            .unwrap();
        assert_eq!(final_ledger.admission_stamp.as_ref(), Some(c.stamp()));
        assert_eq!(final_ledger.state_revision, intermediate.state_revision);
        assert_eq!(
            serde_json::to_value(final_ledger.deployment_results).unwrap(),
            serde_json::to_value(intermediate.deployment_results).unwrap()
        );
        let attempts = adapter.stamps.lock().unwrap().expected.clone();
        assert_eq!(
            attempts
                .iter()
                .filter(|(p, _)| *p == Point::OperationsStamp)
                .count(),
            if late_wins { 2 } else { 1 }
        );
    }
}

#[tokio::test(start_paused = true)]
async fn only_definite_conflicts_retry_each_stamp_up_to_six_times_issue_1589() {
    for point in [Point::LedgerStamp, Point::OperationsStamp] {
        for conflicts in [5, 6] {
            let (_dir, bundle, store, adapter) = fixture();
            let owner = initial_owner(&bundle, &store).await;
            let original = owner.stamp().clone();
            owner.release_after_settlement().await.unwrap();
            *adapter.stamps.lock().unwrap() = StampRequests {
                race: Some((point, conflicts)),
                ..Default::default()
            };
            let outcome = serving(&store).await;
            let attempts = adapter
                .stamps
                .lock()
                .unwrap()
                .expected
                .iter()
                .filter(|(p, _)| *p == point)
                .map(|(_, version)| version.clone())
                .collect::<Vec<_>>();
            assert_eq!(attempts.len(), 6);
            assert!(attempts.windows(2).all(|w| w[0] != w[1]));
            if conflicts == 5 {
                outcome.unwrap().release_after_settlement().await.unwrap();
            } else {
                let error = outcome.unwrap_err();
                assert_eq!(error.code, "cluster_stamp_contention");
                assert!(error.message.contains("lock retained"));
                let current = store
                    .read_state(&mut store.observations())
                    .await
                    .unwrap()
                    .state
                    .unwrap()
                    .admission_stamp
                    .unwrap();
                assert_eq!(
                    current.generation,
                    original.generation + u64::from(point == Point::OperationsStamp)
                );
                let after = serving(&store).await.unwrap();
                assert!(after.stamp().generation > current.generation);
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn unknown_stamp_settles_only_on_its_own_readback_issue_1589() {
    for point in [Point::LedgerStamp, Point::OperationsStamp] {
        for landed in [false, true] {
            let (_dir, bundle, store, adapter) = fixture();
            initial_owner(&bundle, &store)
                .await
                .release_after_settlement()
                .await
                .unwrap();
            adapter.stamps.lock().unwrap().expected.clear();
            if landed {
                adapter.arm(point, Fault::LostResponse);
            } else {
                adapter.stamps.lock().unwrap().lose_before_commit = Some(point);
            }
            let outcome = serving(&store).await;
            assert_eq!(
                adapter
                    .stamps
                    .lock()
                    .unwrap()
                    .expected
                    .iter()
                    .filter(|(p, _)| *p == point)
                    .count(),
                1
            );
            if landed {
                outcome.unwrap();
            } else {
                assert_eq!(outcome.unwrap_err().code, "cluster_stamp_outcome_unknown");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn deletion_cannot_restart_its_exhausted_stamp_budget_issue_1589() {
    let (_dir, bundle, store, adapter) = fixture();
    let caller = super::super::tests::owner();
    adapter.arm(Point::StateAccepted, Fault::CancelAfterCommit);
    {
        let accepting = bootstrap_in_store(&store, &bundle, &caller);
        tokio::pin!(accepting);
        tokio::select! {
            result = &mut accepting => panic!("acceptance must be held after the write: {result:?}"),
            () = adapter.committed.notified() => {}
        }
    }
    let state = store
        .read_state(&mut store.observations())
        .await
        .unwrap()
        .state
        .unwrap();
    let id = state.outstanding_deployment_id().unwrap().to_owned();
    let original = state.admission_stamp.unwrap();
    let mut record = crate::OperationRecord::new(state.ledger_id.unwrap());
    record.admission_stamp = Some(original.clone());
    assert!(matches!(
        store.write_operations(&record, None).await.unwrap(),
        crate::OperationWrite::Written { .. }
    ));
    // The interrupted fixture left an accepted deployment, with every request
    // settled. Transfer its exact unleased bootstrap lock for recovery.
    store.release_settled(&original.lock_id).await.unwrap();
    let (owner, _) = crate::admission::acquire_with_store_checked(
        &store,
        ClusterAdmissionPurpose::Reconcile {
            deployment_id: id.clone(),
        },
        async |_, _| Ok(()),
    )
    .await
    .unwrap()
    .unwrap();
    let gate = owner.lock_operations().await;
    adapter.stamps.lock().unwrap().race = Some((Point::OperationsStamp, 6));
    for _ in 0..2 {
        let err = owner
            .stamp_operations_for_deletion(&gate, &id)
            .await
            .unwrap_err();
        assert_eq!(err.code, "cluster_stamp_contention");
        assert_eq!(
            adapter
                .stamps
                .lock()
                .unwrap()
                .expected
                .iter()
                .filter(|(p, _)| *p == Point::OperationsStamp)
                .count(),
            6
        );
    }
}

#[tokio::test(start_paused = true)]
async fn operation_create_races_a_successors_absence_check_issue_1589() {
    for (late_wins, stamped) in [(false, true), (true, true), (true, false)] {
        let (_dir, bundle, store, adapter) = fixture();
        let receipt = bootstrap_in_store(&store, &bundle, &super::super::tests::owner())
            .await
            .unwrap();
        assert!(store.read_operations().await.unwrap().is_none());
        let mut prior = crate::OperationRecord::new(&receipt.ledger_id);
        if stamped {
            prior.admission_stamp = Some(crate::types::AdmissionStamp::first(
                &receipt.bootstrap_lock_id,
            ));
        }
        let id = add_operation(&mut prior);
        let delayed = crate::operations::encode(&prior).unwrap();
        if late_wins {
            adapter.stamps.lock().unwrap().first_create = Some(delayed.clone());
        }
        let b = claim_in_store(&store, &receipt)
            .await
            .unwrap()
            .into_parts()
            .2
            .unwrap();
        if !late_wins {
            let uri = format!("{ROOT}/{CLUSTER_OPERATIONS_FILE}");
            assert!(
                !adapter
                    .inner
                    .write_text_if_absent(adapter.key(&uri), &delayed)
                    .await
                    .unwrap()
            );
        }
        if !stamped {
            // The competing create won with an unstamped operation. Preserve
            // its exact bytes and keep recorded operations unavailable.
            assert_eq!(
                b.peek_operations().await.unwrap_err().code,
                "operation_record_invalid"
            );
            assert_eq!(
                adapter
                    .read_text(&format!("{ROOT}/{CLUSTER_OPERATIONS_FILE}"))
                    .await
                    .unwrap(),
                delayed
            );
            continue;
        }
        let (record, _) = b.peek_operations().await.unwrap().unwrap();
        assert_eq!(record.admission_stamp.as_ref(), Some(b.stamp()));
        assert_eq!(
            record
                .operations()
                .filter(|op| op.operation_id == id)
                .count(),
            usize::from(late_wins)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn earlier_deployment_acceptance_must_win_before_the_ledger_stamp_issue_1589() {
    for late_wins in [true, false] {
        let (_dir, bundle, store, adapter) = fixture();
        let a = initial_owner(&bundle, &store).await;
        let authenticated = super::super::tests::owner();
        let graphs = std::collections::BTreeMap::new();
        let mut effects_started = false;
        adapter.stamps.lock().unwrap().capture_acceptance = true;
        {
            let submission = execution::execute_captured_deployment_in_store(
                &store,
                &bundle,
                None,
                &authenticated,
                &a,
                &graphs,
                |_, _, _| {},
                |_| {},
                &mut effects_started,
            );
            tokio::pin!(submission);
            tokio::select! {
                result=&mut submission => panic!("unexpected early deployment completion: {result:?}"),
                ()=adapter.committed.notified()=>{}
            }
        }
        let (body, etag) = adapter
            .stamps
            .lock()
            .unwrap()
            .held_acceptance
            .take()
            .unwrap();
        let pending: crate::types::ClusterState = serde_json::from_str(&body).unwrap();
        let id = pending.outstanding_deployment_id().unwrap();
        drop(a);
        if late_wins {
            adapter.stamps.lock().unwrap().late_ledger = Some((body, etag));
            let rejected = serving(&store).await.unwrap_err();
            assert_eq!(rejected.code, "cluster_deployment_outstanding");
            assert!(rejected.message.contains(id));
            let state = store
                .read_state(&mut store.observations())
                .await
                .unwrap()
                .state
                .unwrap();
            assert_eq!(state.outstanding_deployment_id(), Some(id));
            assert_eq!(state.admission_stamp, pending.admission_stamp);
        } else {
            let b = serving(&store).await.unwrap();
            let uri = format!("{ROOT}/{CLUSTER_STATE_FILE}");
            assert!(
                adapter
                    .inner
                    .write_text_if_match(adapter.key(&uri), &body, &etag)
                    .await
                    .unwrap()
                    .is_none()
            );
            let state = store
                .read_state(&mut store.observations())
                .await
                .unwrap()
                .state
                .unwrap();
            assert!(state.outstanding.is_none());
            assert_eq!(state.admission_stamp.as_ref(), Some(b.stamp()));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn displaced_startup_cannot_retry_its_stamp_over_its_successor_issue_1589() {
    let (_dir, bundle, store, adapter) = fixture();
    initial_owner(&bundle, &store)
        .await
        .release_after_settlement()
        .await
        .unwrap();
    let parked = Notify::new();
    let resume = Notify::new();
    let stalled = crate::admission::acquire_with_store_checked(
        &store,
        ClusterAdmissionPurpose::Serve,
        async |_, _| {
            parked.notify_one();
            resume.notified().await;
            Ok(())
        },
    );
    tokio::pin!(stalled);
    tokio::select! {
        result=&mut stalled=>panic!("stalled startup returned: {result:?}"),
        ()=parked.notified()=>{}
    }
    // The process has observed its exact lock but has sent no stamp yet.
    // Hold its future heartbeat requests while normal S3 lease takeover runs.
    let mut observed = store.observations();
    let mut diagnostics = Vec::new();
    store.observe_lock(&mut observed, &mut diagnostics).await;
    assert!(diagnostics.is_empty());
    let old = observed.lock_id.unwrap();
    adapter.stamps.lock().unwrap().silent_lease = Some(old.clone());
    let c = serving(&store).await.unwrap();
    assert_ne!(c.lock_id(), old);
    adapter.stamps.lock().unwrap().expected.clear();
    resume.notify_one();
    let result = tokio::time::timeout(std::time::Duration::from_secs(5), stalled)
        .await
        .expect("a superseded startup must retire without repeating admission");
    assert_eq!(result.unwrap_err().code, "cluster_admission_lost");
    assert_eq!(adapter.stamps.lock().unwrap().expected.len(), 1);
    let ledger = store
        .read_state(&mut store.observations())
        .await
        .unwrap()
        .state
        .unwrap();
    assert_eq!(ledger.admission_stamp.as_ref(), Some(c.stamp()));
    assert_eq!(
        c.peek_operations()
            .await
            .unwrap()
            .unwrap()
            .0
            .admission_stamp
            .as_ref(),
        Some(c.stamp())
    );
    c.release_after_settlement().await.unwrap();
}
