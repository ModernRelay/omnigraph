//! Storage faults injected under a cluster's production paths, for tests
//! ([`crate::DirectGraphAdmissions::decorating_storage`]).

/// A storage fault at a cluster's ledger stamp: the conditional replace of
/// `__cluster/state.json` an admission sends to stamp its lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LedgerStampFault {
    /// The store refuses the stamp, which applies nothing.
    Refused,
    /// No answer settles the stamp and the key does not show it, so a copy
    /// may still land: the error is
    /// [`omnigraph_storage::StorageError::Unresolved`]. (A stamp whose answer
    /// is lost after it landed settles on the admission's read-back.)
    Unresolved,
}

/// A decorator for [`crate::DirectGraphAdmissions::decorating_storage`] whose
/// adapters meet `fault` at the first ledger stamp they send, and pass every
/// other call through.
pub fn ledger_stamp_fault(fault: LedgerStampFault) -> crate::StorageDecorator {
    let fired = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    std::sync::Arc::new(move |inner| {
        std::sync::Arc::new(StampFaulting {
            inner,
            fault,
            fired: std::sync::Arc::clone(&fired),
        })
    })
}

#[derive(Debug)]
struct StampFaulting {
    inner: std::sync::Arc<dyn omnigraph_storage::StorageAdapter>,
    fault: LedgerStampFault,
    fired: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait::async_trait]
impl omnigraph_storage::StorageAdapter for StampFaulting {
    fn io_scope(&self) -> Option<omnigraph_storage::StorageIoScope> {
        self.inner.io_scope()
    }
    fn read_through_mount(&self) -> Option<omnigraph_storage::ReadThroughMount> {
        self.inner.read_through_mount()
    }
    async fn read_text(&self, uri: &str) -> omnigraph_storage::Result<String> {
        self.inner.read_text(uri).await
    }
    async fn read_text_if_exists(&self, uri: &str) -> omnigraph_storage::Result<Option<String>> {
        self.inner.read_text_if_exists(uri).await
    }
    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> omnigraph_storage::Result<Option<String>> {
        self.inner.read_text_if_exists_bounded(uri, max_bytes).await
    }
    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> omnigraph_storage::Result<Option<Vec<u8>>> {
        self.inner
            .read_bytes_if_exists_bounded(uri, max_bytes)
            .await
    }
    async fn write_text(&self, uri: &str, contents: &str) -> omnigraph_storage::Result<()> {
        self.inner.write_text(uri, contents).await
    }
    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> omnigraph_storage::Result<()> {
        self.inner.write_bytes(uri, contents).await
    }
    async fn write_text_if_absent(
        &self,
        uri: &str,
        contents: &str,
    ) -> omnigraph_storage::Result<bool> {
        self.inner.write_text_if_absent(uri, contents).await
    }
    async fn exists(&self, uri: &str) -> omnigraph_storage::Result<bool> {
        self.inner.exists(uri).await
    }
    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> omnigraph_storage::Result<()> {
        self.inner.rename_text(from_uri, to_uri).await
    }
    async fn delete(&self, uri: &str) -> omnigraph_storage::Result<()> {
        self.inner.delete(uri).await
    }
    async fn list_dir(&self, dir_uri: &str) -> omnigraph_storage::Result<Vec<String>> {
        self.inner.list_dir(dir_uri).await
    }
    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: omnigraph_storage::ListDirBounds,
    ) -> omnigraph_storage::Result<Vec<String>> {
        self.inner
            .list_dir_bounded(dir_uri, matching_suffix, bounds)
            .await
    }
    async fn read_text_versioned(&self, uri: &str) -> omnigraph_storage::Result<(String, String)> {
        self.inner.read_text_versioned(uri).await
    }
    async fn read_text_versioned_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> omnigraph_storage::Result<Option<(String, String)>> {
        self.inner
            .read_text_versioned_if_exists_bounded(uri, max_bytes)
            .await
    }
    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> omnigraph_storage::Result<Option<String>> {
        use omnigraph_storage::{StorageError, StorageFailure, StorageFailureKind};
        let stamp = uri.ends_with(crate::CLUSTER_STATE_FILE)
            && !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst);
        if !stamp {
            return self
                .inner
                .write_text_if_match(uri, contents, expected_version)
                .await;
        }
        match self.fault {
            LedgerStampFault::Refused => Err(StorageError::Backend(StorageFailure::new(
                StorageFailureKind::Configuration,
                "injected refusal of the ledger stamp",
            ))),
            LedgerStampFault::Unresolved => Err(StorageError::Unresolved(StorageFailure::new(
                StorageFailureKind::Transient,
                "injected unresolved ledger stamp",
            ))),
        }
    }
    async fn delete_prefix(&self, prefix_uri: &str) -> omnigraph_storage::Result<()> {
        self.inner.delete_prefix(prefix_uri).await
    }
}
