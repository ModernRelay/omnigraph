//! The one place a graph's Lance object-store registry is built, and so the
//! one place local durability is decided.
//!
//! Lance does not sync local writes unless a store carries the storage option
//! `local_fsync` (<https://lance.org/guide/object_store/>, "Local filesystem
//! durability"): with it, Lance syncs data, transaction and manifest files and
//! the directories that publish them before it reports a write, deep-clone
//! copies included. A graph's acknowledgement is its `__manifest` publication
//! (`E4`), so every store a `file` root builds carries it. A provider wrapper
//! on the registry puts it there for every dataset, session and clone that
//! resolves through that registry, whatever parameters the caller built, so
//! no call site names the option.

use std::sync::Arc;

use async_trait::async_trait;
use lance::io::{ObjectStoreParams, ObjectStoreRegistry, StorageOptionsAccessor};
use lance_io::object_store::{ObjectStore, ObjectStoreProvider};
use object_store::path::Path;
use url::Url;

/// Lance's storage option that syncs local writes.
const LOCAL_FSYNC: &str = "local_fsync";

/// The schemes Lance resolves to its local file system: `file`, and the
/// `file-object-store` alias a scope or a read-through mount rewrites it to.
const LOCAL_SCHEMES: [&str; 2] = ["file", "file-object-store"];

/// A Lance registry whose local stores sync every write, with the DST seam
/// installed over it. Every registry of the engine starts here; a captured
/// destination, a scope or a read-through mount then wraps its providers.
pub(super) fn registry() -> ObjectStoreRegistry {
    let registry = ObjectStoreRegistry::default();
    for scheme in LOCAL_SCHEMES {
        let inner = registry
            .get_provider(scheme)
            .unwrap_or_else(|| panic!("Lance registry has no `{scheme}` provider to make durable"));
        registry.insert(scheme, Arc::new(DurableLocalProvider { inner }));
    }
    #[cfg(feature = "dst")]
    super::object_store_seam::hook(&registry);
    registry
}

#[derive(Debug)]
struct DurableLocalProvider {
    inner: Arc<dyn ObjectStoreProvider>,
}

#[async_trait]
impl ObjectStoreProvider for DurableLocalProvider {
    async fn new_store(
        &self,
        base_path: Url,
        params: &ObjectStoreParams,
    ) -> lance_core::Result<ObjectStore> {
        // A dynamic option provider could supply `local_fsync=false` later;
        // local stores have no credentials to refresh, so refuse it.
        if params
            .storage_options_accessor
            .as_ref()
            .is_some_and(|accessor| accessor.has_provider())
        {
            return Err(lance_core::Error::invalid_input(
                "a local store needs fixed storage options so that its writes stay durable",
            ));
        }
        let mut options = params.storage_options().cloned().unwrap_or_default();
        options.retain(|key, _| !key.eq_ignore_ascii_case(LOCAL_FSYNC));
        options.insert(LOCAL_FSYNC.into(), "true".into());
        let mut params = params.clone();
        params.storage_options_accessor = Some(Arc::new(
            StorageOptionsAccessor::with_static_options(options),
        ));
        self.inner.new_store(base_path, &params).await
    }

    fn extract_path(&self, url: &Url) -> lance_core::Result<Path> {
        self.inner.extract_path(url)
    }

    fn calculate_object_store_prefix(
        &self,
        url: &Url,
        storage_options: Option<&std::collections::HashMap<String, String>>,
    ) -> lance_core::Result<String> {
        self.inner
            .calculate_object_store_prefix(url, storage_options)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every local scheme a root can name builds a store that syncs.
    #[tokio::test]
    async fn every_local_store_of_the_registry_syncs() {
        let registry = Arc::new(registry());
        let dir = tempfile::tempdir().unwrap();
        for scheme in LOCAL_SCHEMES {
            let url = Url::parse(&format!("{scheme}://{}", dir.path().display())).unwrap();
            let provider = registry.get_provider(scheme).unwrap();
            let store = provider
                .new_store(url, &ObjectStoreParams::default())
                .await
                .unwrap();
            assert!(
                format!("{store:?}").contains("local_fsync: true"),
                "{scheme} store does not sync"
            );
        }
    }
}
