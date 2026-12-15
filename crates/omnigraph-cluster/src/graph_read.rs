//! Read-only observations of cluster membership and achieved schema authority.
//!
//! This is not writer admission or a reclamation lease. Capture and validate
//! around a read-only open; subsequent reads keep the engine's snapshot rules.

use omnigraph::db::{Omnigraph, SchemaContractDigest};

use crate::admission::{admitted_graph_id, canonical_graph_uri};
use crate::store::ClusterStore;
use crate::{CLUSTER_STATE_FILE, Diagnostic};

/// One observed ledger revision paired with its exact achieved schema.
/// No lock is acquired, released or interpreted as permission to write.
#[derive(Debug)]
pub struct GraphReadAuthority {
    store: ClusterStore,
    graph_uri: String,
    state_cas: String,
    expected_contract: SchemaContractDigest,
}

impl GraphReadAuthority {
    /// Capture before opening a graph for a genuinely read-only operation.
    /// A stored-query consumer supplies the CAS of its captured query registry.
    /// A cluster read requires a recorded graph incarnation. Standalone reads use
    /// the existing read-only open.
    pub async fn capture(
        graph_uri: &str,
        expected_state_cas: Option<&str>,
    ) -> Result<Option<Self>, Diagnostic> {
        let Some(root) = crate::serve::cluster_root_for_graph_uri(graph_uri).await? else {
            return if expected_state_cas.is_some() {
                Err(revision_changed())
            } else {
                Ok(None)
            };
        };
        let store = ClusterStore::for_storage_root(&root)?;
        Self::capture_with_store(graph_uri, expected_state_cas, store).await
    }

    /// Capture read authority using the target's already-resolved provider binding.
    pub async fn capture_with_binding(
        binding: &omnigraph_storage::CapturedStorageBinding,
        expected_state_cas: Option<&str>,
    ) -> Result<Option<Self>, Diagnostic> {
        let Some(root) = crate::serve::cluster_root_for_graph_binding(binding).await? else {
            return if expected_state_cas.is_some() {
                Err(revision_changed())
            } else {
                Ok(None)
            };
        };
        let root_binding = binding.for_uri(&root).map_err(|error| {
            Diagnostic::error("storage_root_invalid", "storage", error.to_string())
        })?;
        let store = ClusterStore::for_storage_binding(&root_binding)?;
        Self::capture_with_store(binding.uri(), expected_state_cas, store).await
    }

    async fn capture_with_store(
        graph_uri: &str,
        expected_state_cas: Option<&str>,
        store: ClusterStore,
    ) -> Result<Option<Self>, Diagnostic> {
        let snapshot = store.read_state(&mut store.observations()).await?;
        let state = snapshot.state.ok_or_else(revision_changed)?;
        let state_cas = snapshot.state_cas.ok_or_else(revision_changed)?;
        if expected_state_cas.is_some_and(|expected| expected != state_cas) {
            return Err(revision_changed());
        }
        crate::admission::require_current_version(&state)?;
        if state.outstanding_deployment_id().is_some() {
            return Err(Diagnostic::error(
                "cluster_deployment_outstanding",
                CLUSTER_STATE_FILE,
                "read-only graph opening is unavailable while a deployment is outstanding; reconcile that deployment first",
            ));
        }
        let contracts = state
            .applied_revision
            .schema_contracts
            .expect("validated deployment ledger has exact achieved contracts");
        let graph_id = admitted_graph_id(
            &store.canonical_root()?,
            &state.applied_revision.graph_roots,
            graph_uri,
        )?;
        let expected_contract = contracts[&graph_id].clone();
        Ok(Some(Self {
            store,
            graph_uri: canonical_graph_uri(graph_uri)?,
            state_cas,
            expected_contract,
        }))
    }

    /// Validate the opened manifest contract against the unchanged captured
    /// ledger. This performs only bounded control reads, never a writable open.
    /// It does not fence a later deployment or promise native-I/O settlement.
    pub async fn validate_opened(&self, db: &Omnigraph) -> Result<(), Diagnostic> {
        if canonical_graph_uri(db.uri())? != self.graph_uri {
            return Err(Diagnostic::error(
                "cluster_graph_root_mismatch",
                CLUSTER_STATE_FILE,
                "opened graph differs from the captured read-only graph root",
            ));
        }
        let current = self
            .store
            .read_state(&mut self.store.observations())
            .await?;
        if current.state_cas.as_deref() != Some(self.state_cas.as_str()) {
            return Err(revision_changed());
        }
        if self.expected_contract != db.schema_contract_digest() {
            return Err(Diagnostic::error(
                "applied_schema_drift",
                CLUSTER_STATE_FILE,
                "opened graph schema differs from the cluster's achieved contract; inspect and correct the deployment before reading",
            ));
        }
        Ok(())
    }
}

impl GraphReadAuthority {
    /// The policy the captured revision binds to this graph, or `None` when
    /// it binds none: the policy a writable open installs, for a read-only
    /// handle that judges an operation it validates without effect (a load
    /// check). Refused when the revision changed since capture.
    pub async fn graph_policy(
        &self,
    ) -> Result<Option<std::sync::Arc<omnigraph_policy::PolicyEngine>>, Diagnostic> {
        let snapshot = self
            .store
            .read_state(&mut self.store.observations())
            .await?;
        if snapshot.state_cas.as_deref() != Some(self.state_cas.as_str()) {
            return Err(revision_changed());
        }
        let state = snapshot.state.ok_or_else(revision_changed)?;
        let graph = admitted_graph_id(
            &self.store.canonical_root()?,
            &state.applied_revision.graph_roots,
            &self.graph_uri,
        )?;
        crate::authorization::AppliedPolicies::load_graph(&self.store, &state, &graph).await
    }
}

fn revision_changed() -> Diagnostic {
    Diagnostic::error(
        "cluster_read_revision_changed",
        CLUSTER_STATE_FILE,
        "cluster revision changed while capturing a read-only graph; retry from a fresh cluster snapshot",
    )
}
