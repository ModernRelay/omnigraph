use std::collections::BTreeMap;

use omnigraph_storage::CapturedStorageBinding;

use super::{ClusterAdmission, ClusterAdmissionPurpose, acquire_for_graph};
use crate::{ClusterStore, Diagnostic};

/// Admissions held by one direct CLI invocation, keyed by the captured
/// provider and cluster root. A second writable open uses the same stamp.
#[derive(Default)]
pub struct DirectGraphAdmissions(BTreeMap<String, ClusterAdmission>);

impl DirectGraphAdmissions {
    /// Admit a graph under its probed cluster root and report whether this
    /// call acquired the lock. Membership is checked against the ledger before
    /// the first stamp and on reuse. The command reports custody before
    /// dispatching work under a newly acquired lock.
    pub async fn acquire(
        &mut self,
        binding: &CapturedStorageBinding,
        cluster_root: &str,
    ) -> Result<(ClusterAdmission, bool), Diagnostic> {
        let root_binding = binding.for_uri(cluster_root).map_err(|error| {
            Diagnostic::error("storage_root_invalid", "storage", error.to_string())
        })?;
        let key = root_binding.identity();
        if let Some(owner) = self.0.get(&key) {
            owner.validate_graph_uri(binding.uri()).await?;
            return Ok((owner.clone(), false));
        }
        let owner = acquire_for_graph(
            ClusterStore::for_storage_binding(&root_binding)?,
            binding.uri(),
            ClusterAdmissionPurpose::GraphOperation,
        )
        .await?;
        self.0.insert(key, owner.clone());
        Ok((owner, true))
    }
}
