//! Engine storage selection, Lance session parameters and the DST decorator.

use std::sync::Arc;

use crate::error::Result;

pub use omnigraph_storage::{
    CapturedStorageBinding, FrozenDirectory, ListDirBounds, LocalRoot, ObjectStorageAdapter,
    ReadThroughMount, Result as StorageResult, StorageAdapter, StorageDestination, StorageError,
    StorageIoScope, StorageKind, join_uri, redacted_storage_uri,
};

pub fn storage_kind_for_uri(uri: &str) -> Result<StorageKind> {
    Ok(omnigraph_storage::storage_kind_for_uri(uri)?)
}

pub fn storage_for_uri(uri: &str) -> Result<Arc<dyn StorageAdapter>> {
    Ok(omnigraph_storage::storage_for_uri(uri)?)
}

/// Select a native adapter carrying the same explicit lifetime as its Lance clients.
pub fn storage_for_uri_scoped(uri: &str, scope: StorageIoScope) -> Result<Arc<dyn StorageAdapter>> {
    Ok(omnigraph_storage::storage_handle_for_uri_scoped(uri, scope)?.adapter())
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
    Ok(Arc::new(
        ObjectStorageAdapter::durable_read_through(base_uri, root_uri).await?,
    ))
}

/// [`storage_read_through`] whose mutations belong to the supplied owner; a
/// handle opened with it carries the scope over the mount in its Lance stores
/// too, so a clone and a scoped local root differ in the mount alone.
pub async fn storage_read_through_scoped(
    base_uri: &str,
    root_uri: &str,
    scope: StorageIoScope,
) -> Result<Arc<dyn StorageAdapter>> {
    Ok(
        omnigraph_storage::storage_handle_read_through_scoped(base_uri, root_uri, scope)
            .await?
            .adapter(),
    )
}

/// Construct control storage from the invocation's immutable provider selection.
pub fn storage_for_binding(binding: &CapturedStorageBinding) -> Result<Arc<dyn StorageAdapter>> {
    Ok(omnigraph_storage::storage_handle_for_binding(binding, None)?.adapter())
}

pub fn storage_for_binding_scoped(
    binding: &CapturedStorageBinding,
    scope: StorageIoScope,
) -> Result<Arc<dyn StorageAdapter>> {
    Ok(omnigraph_storage::storage_handle_for_binding(binding, Some(scope))?.adapter())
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
