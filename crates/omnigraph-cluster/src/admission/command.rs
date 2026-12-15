use std::collections::BTreeMap;

use omnigraph_storage::CapturedStorageBinding;

use super::{ClusterAdmission, ClusterAdmissionPurpose, acquire_for_graph};
use crate::{AdmissionLock, ClusterStore, Diagnostic};

/// Admissions held by one direct CLI invocation, keyed by the captured
/// provider and cluster root. A second writable open uses the same stamp.
///
/// Each admission's store carries its own tracked storage scope, as a direct
/// `cluster apply` does, and the graphs the command opens under it share that
/// scope ([`ClusterAdmission::io_scope`]), so
/// [`ClusterAdmission::release_after_settlement`] can prove the command's
/// storage settled before it hands the root to a successor. A backend with no
/// tracked scope (Azure) leaves `io_scope` empty, and its admission is kept.
///
/// An acquisition that fails after its lock request was sent can leave that
/// lock behind ([`Diagnostic::admission_lock`]); the invocation keeps it
/// beside the admissions it holds, so its end accounts for every lock it
/// left on a root.
#[derive(Default)]
pub struct DirectGraphAdmissions {
    held: BTreeMap<String, ClusterAdmission>,
    left: Vec<LeftAdmissionLock>,
    /// Test only: wraps the storage each acquisition's store reaches, so a
    /// test can inject a storage fault under the production acquisition.
    #[cfg(any(test, feature = "test-util"))]
    decorate: Option<StorageDecorator>,
}

/// Test only: a wrapper over the storage adapter an acquisition reaches.
#[cfg(any(test, feature = "test-util"))]
pub type StorageDecorator = std::sync::Arc<
    dyn Fn(
            std::sync::Arc<dyn omnigraph_storage::StorageAdapter>,
        ) -> std::sync::Arc<dyn omnigraph_storage::StorageAdapter>
        + Send
        + Sync,
>;

/// A lock a failed acquisition left on the cluster root it names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeftAdmissionLock {
    /// The cluster root, as the acquisition addressed it.
    pub root: String,
    pub lock: AdmissionLock,
}

impl DirectGraphAdmissions {
    /// Test only: admissions whose acquisitions reach their storage through
    /// `decorate`.
    #[cfg(any(test, feature = "test-util"))]
    pub fn decorating_storage(decorate: StorageDecorator) -> Self {
        Self {
            decorate: Some(decorate),
            ..Self::default()
        }
    }

    /// Admit a graph under its probed cluster root and report whether this
    /// call acquired the lock. Membership is checked against the ledger before
    /// the first stamp and on reuse. `announce` receives the canonical root
    /// and the ID of the lock a new acquisition requests, before the request
    /// that could install it; a reuse requests nothing and announces nothing.
    pub async fn acquire(
        &mut self,
        binding: &CapturedStorageBinding,
        cluster_root: &str,
        announce: impl FnOnce(&str, &str) -> std::io::Result<()>,
    ) -> Result<(ClusterAdmission, bool), Diagnostic> {
        let root_binding = binding.for_uri(cluster_root).map_err(|error| {
            Diagnostic::error("storage_root_invalid", "storage", error.to_string())
        })?;
        let key = root_binding.identity();
        if let Some(owner) = self.held.get(&key) {
            owner.validate_graph_uri(binding.uri()).await?;
            return Ok((owner.clone(), false));
        }
        let store = ClusterStore::for_storage_binding(&root_binding)?
            .with_io_scope(omnigraph_storage::StorageIoScope::new())?;
        #[cfg(any(test, feature = "test-util"))]
        let store = match &self.decorate {
            Some(decorate) => store.with_decorated_storage(decorate.as_ref()),
            None => store,
        };
        let canonical = store.canonical_root()?;
        let owner = acquire_for_graph(
            store,
            binding.uri(),
            ClusterAdmissionPurpose::GraphOperation,
            |lock_id: &str| announce(&canonical, lock_id),
        )
        .await
        .inspect_err(|error| {
            if let Some(lock) = &error.admission_lock {
                self.left.push(LeftAdmissionLock {
                    root: root_binding.uri().to_owned(),
                    lock: lock.clone(),
                });
            }
        })?;
        self.held.insert(key, owner.clone());
        Ok((owner, true))
    }

    /// What this invocation holds at its end: the admissions it acquired,
    /// each released once its storage settles or kept, and the locks its
    /// failed acquisitions left.
    pub fn into_parts(self) -> (Vec<ClusterAdmission>, Vec<LeftAdmissionLock>) {
        (self.held.into_values().collect(), self.left)
    }
}
