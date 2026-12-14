//! Compatibility facade over the shared storage implementation.
//!
//! `omnigraph-storage` owns the only local/S3/Azure implementation so lower
//! control-plane crates do not depend back on the engine. This module keeps
//! the v10 engine API intact: the public trait and constructors still return
//! [`crate::error::Result`] / [`crate::error::OmniError`].

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;

use crate::error::Result;

pub use omnigraph_storage::{
    CapturedStorageBinding, FrozenDirectory, ListDirBounds, LocalRoot, ReadThroughMount,
    StorageDestination, StorageIoScope, StorageKind, join_uri, redacted_storage_uri,
};

#[async_trait]
pub trait StorageAdapter: Debug + Send + Sync {
    fn binding(&self) -> Option<CapturedStorageBinding> {
        None
    }
    fn io_scope(&self) -> Option<StorageIoScope> {
        None
    }
    /// The mount this adapter reads through. A handle opened with such an
    /// adapter builds its Lance stores over the same mount, so a wrapper
    /// around the adapter must forward this.
    fn read_through_mount(&self) -> Option<ReadThroughMount> {
        None
    }
    async fn read_text(&self, uri: &str) -> Result<String>;
    /// Read a text object if it exists using one backend GET.
    ///
    /// Returns `Ok(None)` only when the object store reports `NotFound`.
    /// Every other transport, permission, body-read, or UTF-8 failure remains
    /// a loud error. Callers must use this instead of `exists()` followed by
    /// `read_text()` when disappearance between the probe and read is a valid
    /// concurrent outcome.
    async fn read_text_if_exists(&self, uri: &str) -> Result<Option<String>>;
    /// Read at most `max_bytes + 1` bytes and reject an oversized object
    /// before its full body can be materialized.
    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> Result<Option<String>>;
    /// Byte sibling of `read_text_if_exists_bounded` for binary artifacts
    /// (the graph-index adjacency): one GET, `None` reserved for NotFound,
    /// oversize refused before the body materializes.
    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> Result<Option<Vec<u8>>>;
    async fn write_text(&self, uri: &str, contents: &str) -> Result<()>;
    /// Byte sibling of `write_text`: one atomic-visibility PUT of a binary
    /// body.
    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> Result<()>;
    /// Write a text object only if no object exists at `uri`.
    ///
    /// Returns `Ok(true)` when this call created the object, `Ok(false)`
    /// when the object already existed, and propagates every other storage
    /// error. Callers use this to establish ownership before running
    /// best-effort cleanup on partial failure.
    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> Result<bool>;
    async fn exists(&self, uri: &str) -> Result<bool>;
    /// Move a file from `from_uri` to `to_uri`, replacing any existing file at
    /// `to_uri`. Atomic on local POSIX; on S3 implemented as copy + delete
    /// (NOT atomic — callers that depend on atomicity for crash recovery must
    /// tolerate "both source and destination exist after a crash").
    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> Result<()>;
    /// Remove a file. Returns Ok(()) if the file does not exist.
    async fn delete(&self, uri: &str) -> Result<()>;
    /// List all files (non-recursively, files only) directly under `dir_uri`.
    /// Returns full URIs (same scheme as `dir_uri`). The result is unordered.
    /// Returns Ok(empty) if the directory does not exist or is empty.
    /// Consumers must tolerate non-payload residue appearing in storage
    /// (backend staging files are filtered by the backend, but crash residue
    /// of any future producer may not be) — filter by suffix, never assume
    /// every entry is yours.
    async fn list_dir(&self, dir_uri: &str) -> Result<Vec<String>>;
    /// Stream a suffix-filtered direct-child inventory while enforcing the
    /// supplied matching-entry, irrelevant-entry, and URI-byte bounds before
    /// the complete backend prefix can accumulate in memory.
    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: ListDirBounds,
    ) -> Result<Vec<String>>;
    /// Read a text object together with its backend version token (stores
    /// with conditional-update support: the object's ETag; local: sha256 of
    /// the content). The token is opaque — valid only for
    /// `write_text_if_match` against the same adapter.
    async fn read_text_versioned(&self, uri: &str) -> Result<(String, String)>;
    /// Replace the object at `uri` only if its current version still matches
    /// `expected_version` (obtained from a prior versioned read/write on this
    /// adapter). Returns `Ok(Some(new_version))` on success and `Ok(None)`
    /// when the precondition failed (a concurrent writer won — the CAS-lost
    /// case callers must surface, never swallow). Stores with conditional
    /// updates (S3, in-memory) use a true conditional put (If-Match); the
    /// local filesystem has no such primitive (`PutMode::Update` is
    /// unimplemented upstream), so local compares content then replaces via
    /// an atomic staged write — the same single-machine semantics the
    /// callers had before this trait, safe under the callers' own lock
    /// protocol but not a cross-process barrier by itself (see the Known
    /// Gaps entry in docs/dev/invariants.md).
    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> Result<Option<String>>;
    /// Recursively delete every object under `prefix_uri`. Returns Ok(())
    /// when nothing exists there (idempotent). Local: `remove_dir_all`
    /// (directories are a local-FS concept; list+delete would leave empty
    /// directory skeletons that local existence probes report as present);
    /// object stores: list + delete (NOT atomic — callers must tolerate
    /// partial prefixes on crash, which the cluster delete protocol does by
    /// retry).
    async fn delete_prefix(&self, prefix_uri: &str) -> Result<()>;
}

/// Engine-facing wrapper over the one lower storage implementation.
#[derive(Debug)]
pub struct ObjectStorageAdapter {
    inner: omnigraph_storage::ObjectStorageAdapter,
    binding: Option<CapturedStorageBinding>,
}

impl ObjectStorageAdapter {
    /// Local-filesystem backend rooted at `/`. URIs are plain paths or
    /// `file://` URIs; relative paths are lexically absolutized against the
    /// current working directory.
    pub fn local() -> Self {
        Self {
            inner: omnigraph_storage::ObjectStorageAdapter::local(),
            binding: None,
        }
    }

    /// DST-only bottom-count listing passthrough; the contract and the
    /// why live on `omnigraph_storage::ObjectStorageAdapter::dst_list_all_keys`.
    ///
    /// # Errors
    /// When the backing store's listing fails.
    #[doc(hidden)]
    #[cfg(feature = "dst")]
    pub async fn dst_list_all_keys(&self) -> Result<Vec<String>> {
        Ok(self.inner.dst_list_all_keys().await?)
    }

    /// S3 backend scoped to the bucket named in `root_uri`. Credentials and
    /// endpoint come from the standard `AWS_*` environment variables (the
    /// same ones Lance reads for its dataset stores).
    pub fn s3_from_root_uri(root_uri: &str) -> Result<Self> {
        Ok(Self {
            inner: omnigraph_storage::ObjectStorageAdapter::s3_from_root_uri(root_uri)?,
            binding: None,
        })
    }

    /// Azure Blob backend scoped to the container named in `root_uri`.
    /// Authentication and endpoint selection come from the canonical Azure
    /// environment snapshot shared with Lance dataset I/O.
    pub fn azure_from_root_uri(root_uri: &str) -> Result<Self> {
        Ok(Self {
            inner: omnigraph_storage::ObjectStorageAdapter::azure_from_root_uri(root_uri)?,
            binding: None,
        })
    }

    /// Google Cloud Storage backend scoped to the bucket named in `root_uri`.
    /// Credentials come from the `GOOGLE_*` environment and Google's
    /// application-default chain, the same configuration Lance reads for its
    /// `gs://` datasets.
    pub fn gcs_from_root_uri(root_uri: &str) -> Result<Self> {
        Ok(Self {
            inner: omnigraph_storage::ObjectStorageAdapter::gcs_from_root_uri(root_uri)?,
            binding: None,
        })
    }

    /// In-memory backend for tests and embedded experiments. Implements the
    /// full contract including true conditional updates.
    pub fn in_memory() -> Self {
        Self {
            inner: omnigraph_storage::ObjectStorageAdapter::in_memory(),
            binding: None,
        }
    }

    /// The in-memory backend over a frozen directory mounted at `prefix`:
    /// a prepared store under DST, read through and never written.
    #[cfg(feature = "dst")]
    pub fn read_through(
        frozen: std::sync::Arc<FrozenDirectory>,
        prefix: object_store::path::Path,
    ) -> Self {
        Self {
            inner: omnigraph_storage::ObjectStorageAdapter::read_through(frozen, prefix),
            binding: None,
        }
    }
}

#[async_trait]
impl StorageAdapter for ObjectStorageAdapter {
    fn binding(&self) -> Option<CapturedStorageBinding> {
        self.binding.clone()
    }
    fn io_scope(&self) -> Option<StorageIoScope> {
        omnigraph_storage::StorageAdapter::io_scope(&self.inner)
    }
    fn read_through_mount(&self) -> Option<ReadThroughMount> {
        omnigraph_storage::StorageAdapter::read_through_mount(&self.inner)
    }
    async fn read_text(&self, uri: &str) -> Result<String> {
        Ok(omnigraph_storage::StorageAdapter::read_text(&self.inner, uri).await?)
    }

    async fn read_text_if_exists(&self, uri: &str) -> Result<Option<String>> {
        Ok(omnigraph_storage::StorageAdapter::read_text_if_exists(&self.inner, uri).await?)
    }

    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> Result<Option<String>> {
        Ok(
            omnigraph_storage::StorageAdapter::read_text_if_exists_bounded(
                &self.inner,
                uri,
                max_bytes,
            )
            .await?,
        )
    }

    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> Result<Option<Vec<u8>>> {
        Ok(
            omnigraph_storage::StorageAdapter::read_bytes_if_exists_bounded(
                &self.inner,
                uri,
                max_bytes,
            )
            .await?,
        )
    }

    async fn write_text(&self, uri: &str, contents: &str) -> Result<()> {
        Ok(omnigraph_storage::StorageAdapter::write_text(&self.inner, uri, contents).await?)
    }

    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> Result<()> {
        Ok(omnigraph_storage::StorageAdapter::write_bytes(&self.inner, uri, contents).await?)
    }

    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> Result<bool> {
        Ok(
            omnigraph_storage::StorageAdapter::write_text_if_absent(&self.inner, uri, contents)
                .await?,
        )
    }

    async fn exists(&self, uri: &str) -> Result<bool> {
        Ok(omnigraph_storage::StorageAdapter::exists(&self.inner, uri).await?)
    }

    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> Result<()> {
        Ok(omnigraph_storage::StorageAdapter::rename_text(&self.inner, from_uri, to_uri).await?)
    }

    async fn delete(&self, uri: &str) -> Result<()> {
        Ok(omnigraph_storage::StorageAdapter::delete(&self.inner, uri).await?)
    }

    async fn list_dir(&self, dir_uri: &str) -> Result<Vec<String>> {
        Ok(omnigraph_storage::StorageAdapter::list_dir(&self.inner, dir_uri).await?)
    }

    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: ListDirBounds,
    ) -> Result<Vec<String>> {
        Ok(omnigraph_storage::StorageAdapter::list_dir_bounded(
            &self.inner,
            dir_uri,
            matching_suffix,
            bounds,
        )
        .await?)
    }

    async fn read_text_versioned(&self, uri: &str) -> Result<(String, String)> {
        Ok(omnigraph_storage::StorageAdapter::read_text_versioned(&self.inner, uri).await?)
    }

    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> Result<Option<String>> {
        Ok(omnigraph_storage::StorageAdapter::write_text_if_match(
            &self.inner,
            uri,
            contents,
            expected_version,
        )
        .await?)
    }

    async fn delete_prefix(&self, prefix_uri: &str) -> Result<()> {
        Ok(omnigraph_storage::StorageAdapter::delete_prefix(&self.inner, prefix_uri).await?)
    }
}

pub fn storage_kind_for_uri(uri: &str) -> Result<StorageKind> {
    Ok(omnigraph_storage::storage_kind_for_uri(uri)?)
}

pub fn storage_for_uri(uri: &str) -> Result<Arc<dyn StorageAdapter>> {
    match storage_kind_for_uri(uri)? {
        StorageKind::Local => Ok(Arc::new(ObjectStorageAdapter::local())),
        StorageKind::S3 => Ok(Arc::new(ObjectStorageAdapter::s3_from_root_uri(uri)?)),
        StorageKind::Azure => Ok(Arc::new(ObjectStorageAdapter::azure_from_root_uri(uri)?)),
        StorageKind::Gcs => Ok(Arc::new(ObjectStorageAdapter::gcs_from_root_uri(uri)?)),
    }
}

/// Select a native adapter carrying the same explicit lifetime as its Lance clients.
pub fn storage_for_uri_scoped(uri: &str, scope: StorageIoScope) -> Result<Arc<dyn StorageAdapter>> {
    let inner = match storage_kind_for_uri(uri)? {
        StorageKind::Local => omnigraph_storage::ObjectStorageAdapter::local_scoped(scope),
        StorageKind::S3 => {
            omnigraph_storage::ObjectStorageAdapter::s3_from_root_uri_scoped(uri, scope)?
        }
        StorageKind::Azure => {
            omnigraph_storage::ObjectStorageAdapter::azure_from_root_uri_scoped(uri, scope)?
        }
        StorageKind::Gcs => {
            omnigraph_storage::ObjectStorageAdapter::gcs_from_root_uri_scoped(uri, scope)?
        }
    };
    Ok(Arc::new(ObjectStorageAdapter {
        inner,
        binding: None,
    }))
}

/// Storage for the graph root `root_uri` read through the base `base_uri`,
/// two root URIs of one backend, local directories or `s3://` prefixes of
/// one endpoint: the graph starts as the one the base holds, every write
/// lands under the root, and the base is never written. A handle opened
/// with it reads its Lance datasets through the same mount.
///
/// # Errors
/// When the two roots are not of one kind or that kind is neither local nor
/// S3, when one lies inside the other, or when the base or the root's delete
/// markers cannot be listed.
pub async fn storage_read_through(
    base_uri: &str,
    root_uri: &str,
) -> Result<Arc<dyn StorageAdapter>> {
    Ok(Arc::new(ObjectStorageAdapter {
        inner: omnigraph_storage::ObjectStorageAdapter::durable_read_through(base_uri, root_uri)
            .await?,
        binding: None,
    }))
}

/// [`storage_read_through`] whose mutations belong to the supplied owner; a
/// handle opened with it carries the scope over the mount in its Lance stores
/// too, so a clone and a scoped local root differ in the mount alone.
pub async fn storage_read_through_scoped(
    base_uri: &str,
    root_uri: &str,
    scope: StorageIoScope,
) -> Result<Arc<dyn StorageAdapter>> {
    Ok(Arc::new(ObjectStorageAdapter {
        inner: omnigraph_storage::ObjectStorageAdapter::durable_read_through_scoped(
            base_uri, root_uri, scope,
        )
        .await?,
        binding: None,
    }))
}

/// Construct control storage from the invocation's immutable provider selection.
pub fn storage_for_binding(binding: &CapturedStorageBinding) -> Result<Arc<dyn StorageAdapter>> {
    bound_storage(binding, None)
}

pub fn storage_for_binding_scoped(
    binding: &CapturedStorageBinding,
    scope: StorageIoScope,
) -> Result<Arc<dyn StorageAdapter>> {
    bound_storage(binding, Some(scope))
}

fn bound_storage(
    binding: &CapturedStorageBinding,
    scope: Option<StorageIoScope>,
) -> Result<Arc<dyn StorageAdapter>> {
    Ok(Arc::new(ObjectStorageAdapter {
        inner: binding.adapter(scope)?,
        binding: Some(binding.clone()),
    }))
}

/// Session-owned providers already carry exact native options. Do not consult
/// environment configuration while preparing a dataset on that registry.
pub fn lance_store_params_for_session(
    uri: &str,
    session: &Arc<lance::session::Session>,
) -> Result<lance::io::ObjectStoreParams> {
    if crate::lance_access::has_captured_provider(session) {
        Ok(lance::io::ObjectStoreParams::default())
    } else {
        lance_store_params_for_uri(uri)
    }
}

/// Exact Lance object-store parameters for one physical dataset URI.
///
/// Azure's public URI deliberately omits the storage account. Passing the
/// canonical, process-captured selection explicitly keeps Lance's dataset
/// client on the same account and endpoint as the control-object adapter.
/// Google Cloud Storage passes the process-captured `GOOGLE_*` options the
/// control-object client is built from, so both clients sign in and connect
/// alike. Local and S3 retain Lance's existing provider defaults.
pub fn lance_store_params_for_uri(uri: &str) -> Result<lance::io::ObjectStoreParams> {
    let mut params = lance::io::ObjectStoreParams::default();
    let options = match storage_kind_for_uri(uri)? {
        StorageKind::Azure => {
            Some(omnigraph_storage::CanonicalAzureRoot::from_env(uri)?.lance_storage_options()?)
        }
        StorageKind::Gcs => Some(omnigraph_storage::gcs_lance_storage_options()?),
        StorageKind::Local | StorageKind::S3 => None,
    };
    if let Some(options) = options {
        params.storage_options_accessor = Some(Arc::new(
            lance::io::StorageOptionsAccessor::with_static_options(options),
        ));
    }
    Ok(params)
}

pub fn normalize_root_uri(uri: &str) -> Result<String> {
    Ok(omnigraph_storage::normalize_root_uri(uri)?)
}

/// What the storage seam holds: a decorator over the adapter a handle is
/// about to use. The trait itself only asks for a wrapper. The harness's
/// decorator builds its failing adapter once and hands back the same `Arc` on
/// every call, so all handles of one universe share it.
#[cfg(feature = "dst")]
pub trait DecorateStorage: omnigraph_seams::Behavior + Send + Sync {
    fn wrap(&self, base: Arc<dyn StorageAdapter>) -> Arc<dyn StorageAdapter>;
}

/// The storage seam, consulted wherever an adapter enters a handle: init,
/// read-write open and read-only open alike, so a reopen after a crash and a
/// bystander open see the same decoration as the first handle.
#[cfg(feature = "dst")]
pub static STORAGE: omnigraph_seams::Seam<
    dyn DecorateStorage,
    omnigraph_seams::Global<dyn DecorateStorage>,
> = omnigraph_seams::Seam::new(
    "storage",
    omnigraph_seams::Op::Unreachable,
    omnigraph_seams::Global::new(),
);

/// Apply the installed storage decoration, or return `base` unchanged.
#[cfg(feature = "dst")]
pub fn decorate(base: Arc<dyn StorageAdapter>) -> Arc<dyn StorageAdapter> {
    match STORAGE.with(|decorator| decorator.wrap(Arc::clone(&base))) {
        Some(wrapped) => wrapped,
        None => base,
    }
}

/// Without the `dst` feature no decoration authority exists.
#[cfg(not(feature = "dst"))]
#[inline(always)]
pub fn decorate(base: Arc<dyn StorageAdapter>) -> Arc<dyn StorageAdapter> {
    base
}

pub fn write_queue_root_identity(normalized_root: &str) -> Result<String> {
    Ok(omnigraph_storage::write_queue_root_identity(
        normalized_root,
    )?)
}
