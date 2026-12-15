//! Transfer the ledger and operation record independently. A stamp uses the
//! version that was authorized. An unanswered PUT cannot start another PUT.

use super::*;
use crate::types::STAMPED_LEDGER_VERSION;
use crate::{CLUSTER_OPERATIONS_FILE, OperationRecord, OperationWrite};

const MAX_SUBMISSIONS: u8 = 6;

#[derive(Debug, Default)]
pub(super) struct StampBudget {
    submissions: u8,
    // Set before awaiting a PUT so cancellation has the same disposition
    // as a lost reply. Only read-back of the stamp can then admit work.
    submitted: bool,
    refusal: Option<Diagnostic>,
}

impl StampBudget {
    pub(super) fn may_release_refused_capture(&self) -> bool {
        !self.submitted && self.refusal.is_none()
    }

    /// Whether a stamp PUT was sent and no answer settled it: neither its
    /// read-back nor a refusal, which applies nothing.
    pub(super) fn unresolved(&self) -> bool {
        self.submitted && self.refusal.is_none()
    }

    fn readback_error(&self, object: &str, lock_id: &str, error: Diagnostic) -> Diagnostic {
        if self.submitted {
            Diagnostic::error(
                "cluster_stamp_outcome_unknown",
                object,
                format!(
                    "could not settle admission {lock_id}'s stamp; lock retained: {}",
                    error.message
                ),
            )
        } else {
            error
        }
    }

    fn begin(&mut self, object: &str, lock_id: &str) -> Result<(), Diagnostic> {
        if let Some(refusal) = &self.refusal {
            return Err(refusal.clone());
        }
        if self.submitted {
            return Err(Diagnostic::error(
                "cluster_stamp_outcome_unknown",
                object,
                format!("admission {lock_id} has an unsettled stamp; lock retained"),
            ));
        }
        if self.submissions >= MAX_SUBMISSIONS {
            return Err(Diagnostic::error(
                "cluster_stamp_contention",
                object,
                format!(
                    "admission {lock_id} exhausted {} stamp attempts on {object}; lock retained; inspect cluster status before obtaining a fresh admission",
                    self.submissions
                ),
            ));
        }
        self.submissions += 1;
        self.submitted = true;
        Ok(())
    }

    fn observe(
        &mut self,
        result: OperationWrite,
        object: &str,
        lock_id: &str,
    ) -> Result<bool, Diagnostic> {
        match result {
            OperationWrite::Written { .. } => {
                self.submitted = false;
                Ok(true)
            }
            OperationWrite::Conflict => {
                self.submitted = false;
                Ok(false)
            }
            OperationWrite::Refused { error } => {
                let refusal = Diagnostic::error(
                    "cluster_stamp_refused",
                    object,
                    format!("admission {lock_id} stamp refused; lock retained: {error}"),
                );
                self.refusal = Some(refusal.clone());
                Err(refusal)
            }
            // Make one fresh read. A different value cannot authorize another
            // submission: begin() will report the unresolved previous PUT.
            OperationWrite::InDoubt { .. } => Ok(false),
        }
    }
}

/// Whether a ledger read refused the ledger's version. Another build operates
/// such a root, so no other reading of the root replaces this refusal.
pub(crate) fn refused_for_version(error: &Diagnostic) -> bool {
    matches!(
        error.code.as_str(),
        "unsupported_state_version" | "ledger_upgrade_required"
    )
}

pub(crate) fn require_current_version(state: &ClusterState) -> Result<(), Diagnostic> {
    if state.version != STAMPED_LEDGER_VERSION {
        return Err(crate::deployment::refusal(
            "unsupported_state_version",
            format!(
                "cluster graph access requires a v{STAMPED_LEDGER_VERSION} ledger with recorded graph roots; this root has v{}; use a compatible build or initialize a new cluster root",
                state.version
            ),
        ));
    }
    Ok(())
}

pub(crate) fn superseded(object: &str, id: &str) -> Diagnostic {
    Diagnostic::error(
        "cluster_admission_superseded",
        object,
        format!(
            "retire admission {id}; inspect the current owner and look up submitted work by its original ID"
        ),
    )
}

pub(super) async fn check_lock(store: &ClusterStore, id: &str) -> Result<(), Diagnostic> {
    let mut observations = store.observations();
    let mut diagnostics = Vec::new();
    store
        .observe_lock(&mut observations, &mut diagnostics)
        .await;
    if let Some(error) = diagnostics.into_iter().next() {
        return Err(error);
    }
    if observations.lock_id.as_deref() != Some(id) {
        return Err(Diagnostic::error(
            "cluster_admission_lost",
            crate::CLUSTER_LOCK_FILE,
            format!(
                "admission {id} has lost its exact lock; retire its handles and inspect the current owner"
            ),
        ));
    }
    Ok(())
}

fn check_purpose(
    purpose: &ClusterAdmissionPurpose,
    state: &ClusterState,
) -> Result<(), Diagnostic> {
    let outstanding = state.outstanding_deployment_id();
    let allowed = match purpose {
        ClusterAdmissionPurpose::Reconcile { deployment_id } => {
            outstanding == Some(deployment_id.as_str())
        }
        _ => outstanding.is_none(),
    };
    if !allowed {
        let message = match (purpose, outstanding) {
            (ClusterAdmissionPurpose::Serve, Some(id)) => {
                format!("serving refused; reconcile outstanding deployment {id} by its exact ID")
            }
            _ => "only authorized reconciliation of the exact outstanding deployment is admitted"
                .into(),
        };
        return Err(Diagnostic::error(
            "cluster_deployment_outstanding",
            CLUSTER_STATE_FILE,
            message,
        ));
    }
    Ok(())
}

pub(super) async fn transfer_ledger(
    store: &ClusterStore,
    id: &str,
    purpose: &ClusterAdmissionPurpose,
    receipt_cas: Option<&str>,
    budget: &mut StampBudget,
    mut authorize: impl AsyncFnMut(&ClusterState, &str) -> Result<(), Diagnostic>,
) -> Result<(ClusterState, String), Diagnostic> {
    let mut attempted: Option<AdmissionStamp> = None;
    loop {
        let snapshot = store
            .read_state(&mut store.observations())
            .await
            .map_err(|error| budget.readback_error(CLUSTER_STATE_FILE, id, error))?;
        let mut state = snapshot.state.ok_or_else(missing_state)?;
        require_current_version(&state)?;
        let current = state
            .admission_stamp
            .as_ref()
            .expect("validated stamped ledger");
        check_lock(store, id).await?;
        let state_cas = snapshot.state_cas.expect("existing ledger CAS");
        if attempted.as_ref() == Some(current) {
            // The previous PUT landed. Its pre-stamp authorization (and any
            // deployment prepared from that snapshot) already authorizes it.
            check_purpose(purpose, &state)?;
            return Ok((state, state_cas));
        }
        if budget.submitted {
            return Err(Diagnostic::error(
                "cluster_stamp_outcome_unknown",
                CLUSTER_STATE_FILE,
                format!("could not prove admission {id}'s ledger stamp landed; lock retained"),
            ));
        }
        if receipt_cas.is_some_and(|expected| expected != state_cas) {
            return Err(crate::deployment::refusal(
                "bootstrap_state_mismatch",
                "ledger differs from the verified bootstrap receipt",
            ));
        }
        if current.lock_id == id
            || attempted
                .as_ref()
                .is_some_and(|expected| current.generation >= expected.generation)
        {
            return Err(superseded(CLUSTER_STATE_FILE, id));
        }
        check_purpose(purpose, &state)?;
        authorize(&state, &state_cas).await?;
        let generation = current.generation.checked_add(1).ok_or_else(|| {
            Diagnostic::error(
                "cluster_admission_generation_exhausted",
                CLUSTER_STATE_FILE,
                "admission generation exhausted",
            )
        })?;
        let stamp = AdmissionStamp {
            lock_id: id.to_owned(),
            generation,
        };
        attempted = Some(stamp.clone());
        state.admission_stamp = Some(stamp);
        budget.begin(CLUSTER_STATE_FILE, id)?;
        let version = snapshot
            .version_token
            .as_deref()
            .expect("existing ledger version");
        let (result, stamped_cas) = store.write_ledger_stamp(&state, version).await?;
        if budget.observe(result, CLUSTER_STATE_FILE, id)? {
            return Ok((state, stamped_cas));
        }
    }
}

pub(crate) async fn claim_bootstrap_stamp(
    store: &ClusterStore,
    guard: StateLockGuard,
    result: crate::DeploymentResult,
    receipt_cas: &str,
) -> Result<(ClusterAdmission, String), Diagnostic> {
    let (state, cas) = transfer_ledger(
        store,
        guard.lock_id(),
        &ClusterAdmissionPurpose::Serve,
        Some(receipt_cas),
        &mut StampBudget::default(),
        async |_, _| Ok(()),
    )
    .await?;
    let admission = ClusterAdmission::from_bootstrap_lock(
        store.clone(),
        guard,
        Some(result),
        state.admission_stamp.expect("transferred stamp"),
        state.ledger_id.expect("validated ledger"),
    );
    admission.stamp_for_startup().await?;
    Ok((admission, cas))
}

fn foreign(record: &OperationRecord, ledger_id: &str) -> Diagnostic {
    Diagnostic::error(
        "operation_record_foreign",
        CLUSTER_OPERATIONS_FILE,
        format!(
            "the operation record names ledger {} but this cluster's ledger is {ledger_id}; move the record aside",
            record.ledger_id
        ),
    )
}

fn existing_stamp<'a>(
    record: &'a OperationRecord,
    ledger_id: &str,
) -> Result<&'a AdmissionStamp, Diagnostic> {
    if record.ledger_id != ledger_id {
        return Err(foreign(record, ledger_id));
    }
    record.admission_stamp.as_ref().ok_or_else(|| {
        Diagnostic::error(
            "operation_record_invalid",
            CLUSTER_OPERATIONS_FILE,
            "the existing operation record has no admission stamp; inspect it with the build that wrote it",
        )
    })
}

pub(super) fn check_record(
    record: &OperationRecord,
    ledger_id: &str,
    stamp: &AdmissionStamp,
) -> Result<(), Diagnostic> {
    let current = existing_stamp(record, ledger_id)?;
    if current == stamp {
        return Ok(());
    }
    if current.generation >= stamp.generation {
        return Err(superseded(CLUSTER_OPERATIONS_FILE, &stamp.lock_id));
    }
    Err(Diagnostic::error(
        "operation_record_unstamped",
        CLUSTER_OPERATIONS_FILE,
        "this admission has not stamped the restored operation record; verify it and restart the serving owner",
    ))
}

impl ClusterAdmission {
    pub(super) async fn stamp_for_startup(&self) -> Result<(), Diagnostic> {
        let gate = self.lock_operations().await;
        self.transfer_operations(&gate, None).await.map(drop)
    }

    pub(crate) async fn stamp_operations_for_deletion(
        &self,
        gate: &OperationsLock,
        deployment_id: &str,
    ) -> Result<bool, Diagnostic> {
        self.transfer_operations(gate, Some(deployment_id)).await
    }

    async fn transfer_operations(
        &self,
        gate: &OperationsLock,
        deployment_id: Option<&str>,
    ) -> Result<bool, Diagnostic> {
        let owner = self.owner();
        debug_assert!(Arc::ptr_eq(&gate.gate, &owner.operations));
        loop {
            let original = owner.store.read_operations().await.and_then(|entry| {
                if let Some((record, _)) = &entry {
                    existing_stamp(record, &owner.ledger_id)?;
                }
                Ok(entry)
            });
            let snapshot = owner
                .store
                .read_state(&mut owner.store.observations())
                .await?;
            let state = snapshot.state.ok_or_else(missing_state)?;
            self.verify_ledger_stamp(&state)?;
            self.validate_current_lock().await?;
            if state.outstanding_deployment_id() != deployment_id {
                return Err(Diagnostic::error(
                    "cluster_deployment_outstanding",
                    CLUSTER_STATE_FILE,
                    "deployment changed before stamping the operation record",
                ));
            }
            let (mut record, version) = match original {
                Ok(Some((record, version))) => (record, Some(version)),
                Ok(None) => (OperationRecord::new(&owner.ledger_id), None),
                Err(error) => {
                    // A foreign/malformed record disables recorded operations
                    // only. An unanswered stamp still blocks dependent work.
                    let budget = owner.operation_budget.lock().expect("stamp budget");
                    if budget.submitted {
                        return Err(budget.readback_error(
                            CLUSTER_OPERATIONS_FILE,
                            self.lock_id(),
                            error,
                        ));
                    }
                    tracing::warn!(error=%error.message, "leaving unreadable or foreign operation record in place");
                    return Ok(false);
                }
            };
            let stamp = self.stamp();
            if let Some(current) = &record.admission_stamp {
                if current == stamp {
                    owner
                        .operation_budget
                        .lock()
                        .expect("stamp budget")
                        .submitted = false;
                    return Ok(true);
                }
                if current.generation >= stamp.generation {
                    return Err(superseded(CLUSTER_OPERATIONS_FILE, &stamp.lock_id));
                }
            }
            record.admission_stamp = Some(stamp.clone());
            owner
                .operation_budget
                .lock()
                .expect("stamp budget")
                .begin(CLUSTER_OPERATIONS_FILE, &stamp.lock_id)?;
            let result = owner
                .store
                .write_operations(&record, version.as_deref())
                .await?;
            if owner
                .operation_budget
                .lock()
                .expect("stamp budget")
                .observe(result, CLUSTER_OPERATIONS_FILE, &stamp.lock_id)?
            {
                return Ok(true);
            }
        }
    }
}
