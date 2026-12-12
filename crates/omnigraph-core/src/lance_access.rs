use std::sync::{Arc, LazyLock};

use lance::dataset::{DEFAULT_INDEX_CACHE_SIZE, DEFAULT_METADATA_CACHE_SIZE};
use lance::io::ObjectStoreRegistry;
use lance::session::Session;

/// Process-wide Lance object-store registry.
///
/// Lance's registry owns the reusable client pool and keys stores by provider
/// identity plus storage parameters. The registry itself keeps weak references,
/// so sharing it does not keep unused stores alive.
static STORE_REGISTRY: LazyLock<Arc<ObjectStoreRegistry>> = LazyLock::new(|| {
    let registry = ObjectStoreRegistry::default();
    #[cfg(feature = "dst")]
    object_store_seam::hook(&registry);
    Arc::new(registry)
});

const INDEX_CACHE_BYTES_ENV: &str = "OMNIGRAPH_LANCE_INDEX_CACHE_BYTES";
const METADATA_CACHE_BYTES_ENV: &str = "OMNIGRAPH_LANCE_METADATA_CACHE_BYTES";

/// The graph-scoped data session's index and metadata capacities: each
/// variable's bytes, or the default when it is unset or not an integer. Zero is
/// a valid capacity, as on the control session.
fn data_cache_capacities(env: impl Fn(&str) -> Option<String>) -> (usize, usize) {
    let bytes = |name, default| parse_cache_bytes(name, env(name).as_deref(), default);
    (
        bytes(INDEX_CACHE_BYTES_ENV, DEFAULT_INDEX_CACHE_SIZE),
        bytes(METADATA_CACHE_BYTES_ENV, DEFAULT_METADATA_CACHE_SIZE),
    )
}

fn parse_cache_bytes(env: &str, value: Option<&str>, default: usize) -> usize {
    let Some(value) = value else {
        return default;
    };
    value.parse().unwrap_or_else(|error| {
        tracing::warn!(env, value, %error, default, "invalid env value, using default");
        default
    })
}

/// The split Lance access context for one graph handle.
///
/// Data tables use a graph-scoped cached session. Control-plane metadata uses a
/// zero-cache session. Both share the same object-store registry/client pool.
#[derive(Clone)]
pub struct LanceAccessContext {
    data_session: Arc<Session>,
    control_session: Arc<Session>,
}

impl Default for LanceAccessContext {
    fn default() -> Self {
        Self::new()
    }
}

impl LanceAccessContext {
    pub fn new() -> Self {
        Self::with_registry(Arc::clone(&STORE_REGISTRY))
    }

    /// Bind every store opened by either session to one explicit lifetime scope.
    /// The dedicated registry prevents a cached unscoped client from bypassing it.
    pub fn with_io_scope(scope: Option<omnigraph_storage::StorageIoScope>) -> Self {
        match scope {
            Some(scope) => Self::with_registry(scoped::registry(scope)),
            None => Self::new(),
        }
    }

    /// Carry the same immutable destination through native data and control IO.
    pub fn with_storage(storage: &dyn crate::storage::StorageAdapter) -> Self {
        if let Some(mount) = storage.read_through_mount() {
            return Self::with_registry(read_through::registry(mount, storage.io_scope()));
        }
        match storage.binding() {
            Some(binding) => Self::with_registry(bound::registry(binding, storage.io_scope())),
            None => Self::with_io_scope(storage.io_scope()),
        }
    }

    fn with_registry(registry: Arc<ObjectStoreRegistry>) -> Self {
        let (index_cache_bytes, metadata_cache_bytes) =
            data_cache_capacities(|name| std::env::var(name).ok());
        Self {
            data_session: Arc::new(Session::new(
                index_cache_bytes,
                metadata_cache_bytes,
                Arc::clone(&registry),
            )),
            control_session: Arc::new(Session::new(0, 0, registry)),
        }
    }

    pub fn data_session(&self) -> Arc<Session> {
        Arc::clone(&self.data_session)
    }

    pub fn control_session(&self) -> Arc<Session> {
        Arc::clone(&self.control_session)
    }
}

mod bound;
mod read_through;
mod scoped;

pub(crate) fn has_captured_provider(session: &Arc<Session>) -> bool {
    session
        .store_registry()
        .get_provider(bound::MARKER)
        .is_some()
}

/// Control-plane session for `__manifest` and other mutable-tip metadata.
///
/// Zero-capacity Lance caches still coordinate in-flight loads. Keep the session
/// local to its owner so separate handles do not wait on each other's metadata
/// loaders; their object-store clients remain process-wide. No mutable-tip
/// metadata is retained across branch recreation.
pub fn control_session() -> Arc<Session> {
    Arc::new(Session::new(0, 0, Arc::clone(&STORE_REGISTRY)))
}

/// Statement-scoped data session: caches sized to one statement's admitted
/// read-reuse allowance, on the owner's registry so a storage IO scope is
/// never bypassed. Dropped with the statement that admitted it.
pub fn statement_session(
    registry: Arc<ObjectStoreRegistry>,
    index_cache_bytes: usize,
    metadata_cache_bytes: usize,
) -> Arc<Session> {
    Arc::new(Session::new(
        index_cache_bytes,
        metadata_cache_bytes,
        registry,
    ))
}

/// Source-side store registry after external Blob policy authorization.
/// A captured graph destination, or a clone's read-through mount, must not
/// override an external input's provider: both mark their registry (`bound::MARKER`).
/// Ordinary embedded and scoped sessions retain their existing registry.
pub fn external_source_registry(session: &Arc<Session>) -> Arc<ObjectStoreRegistry> {
    if has_captured_provider(session) {
        Arc::clone(&STORE_REGISTRY)
    } else {
        session.store_registry()
    }
}

/// DST seam (Lance-realm listing): the process-wide Lance object-store
/// registry, exposed so the DST harness can list a realm's keys through the
/// same provider Lance uses. Hidden: a test seam, not public API; production
/// never calls it.
#[doc(hidden)]
#[cfg_attr(not(feature = "dst"), allow(dead_code))]
pub fn store_registry() -> Arc<ObjectStoreRegistry> {
    Arc::clone(&STORE_REGISTRY)
}

/// The Lance-realm storage seam. Lance's registry caches the stores it
/// builds, so a decoration captured at construction would miss every cached
/// store and outlive its guard. The hook below therefore wraps the
/// `shared-memory` and `file` providers once, at registry construction, with
/// a store that reads the seam on EVERY call and hands the call to whatever
/// the installed decorator returns for the base store.
#[cfg(feature = "dst")]
pub mod object_store_seam {
    use std::collections::HashMap;
    use std::fmt;
    use std::ops::Range;
    use std::sync::{Arc, LazyLock, RwLock};

    use async_trait::async_trait;
    use bytes::Bytes;
    use futures::stream::BoxStream;
    use lance::io::{ObjectStoreParams, ObjectStoreRegistry};
    use lance_io::object_store::{
        DEFAULT_CLOUD_IO_PARALLELISM, DEFAULT_DOWNLOAD_RETRY_COUNT,
        ObjectStore as LanceObjectStore, ObjectStoreProvider,
    };
    use object_store::path::Path;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    };
    use omnigraph_seams::{Behavior, Global, Op, Seam};
    use omnigraph_storage::simulated_bucket::{self, Provider};
    use omnigraph_storage::{FrozenDirectory, ReadThroughStore};
    use url::Url;

    /// A frozen directory and the key prefix it is mounted at.
    type Mount = (Arc<FrozenDirectory>, Path);

    /// The mount each `shared-memory` authority reads through to, looked up
    /// per call below the decorator.
    static READ_THROUGH: LazyLock<RwLock<HashMap<String, Mount>>> = LazyLock::new(RwLock::default);

    /// Mount `frozen` at `prefix` under every store of
    /// `shared-memory://<authority>`; dropping the guard unmounts it. One
    /// mount per authority.
    pub fn mount_read_through(
        authority: &str,
        frozen: Arc<FrozenDirectory>,
        prefix: Path,
    ) -> Result<ReadThroughMountGuard, String> {
        let mut mounts = READ_THROUGH
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if mounts.contains_key(authority) {
            return Err(format!(
                "a read-through store is already mounted under shared-memory://{authority}"
            ));
        }
        mounts.insert(authority.to_string(), (frozen, prefix));
        Ok(ReadThroughMountGuard(authority.to_string()))
    }

    /// The guard of one [`mount_read_through`].
    #[derive(Debug)]
    pub struct ReadThroughMountGuard(String);

    impl Drop for ReadThroughMountGuard {
        fn drop(&mut self) {
            READ_THROUGH
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&self.0);
        }
    }

    fn read_through_mount(authority: &str) -> Option<Mount> {
        READ_THROUGH
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(authority)
            .cloned()
    }

    /// What the seam holds: a decorator over the base store Lance built. It
    /// is asked on every call, so it must be cheap and must not capture
    /// per-call state in the base.
    pub trait DecorateObjectStore: Behavior + Send + Sync {
        fn wrap(&self, base: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore>;
    }

    /// The Lance-realm seam.
    pub static OBJECT_STORE: Seam<dyn DecorateObjectStore, Global<dyn DecorateObjectStore>> =
        Seam::new("object_store", Op::Unreachable, Global::new());

    /// The schemes whose stores route through the seam. On `file` roots Lance
    /// reads and writes data files through direct local paths that bypass the
    /// wrapped store, so that lane sees manifest and listing traffic only.
    const HOOKED_SCHEMES: [&str; 2] = ["shared-memory", "file"];

    /// Hooks the schemes above and, for each provider a simulated bucket can
    /// stand for, its scheme where Lance has a provider for it (`s3`, `gs`):
    /// the store of a simulated bucket ([`simulated_bucket`]) routes through
    /// the seam, and the store of any other bucket is Lance's, untouched.
    ///
    /// # Panics
    ///
    /// When Lance's default registry lacks a hooked scheme: the seam would
    /// otherwise be silently unhooked after a Lance upgrade.
    pub(crate) fn hook(registry: &ObjectStoreRegistry) {
        for scheme in HOOKED_SCHEMES {
            let inner = registry
                .get_provider(scheme)
                .unwrap_or_else(|| panic!("Lance registry has no `{scheme}` provider to hook"));
            registry.insert(scheme, Arc::new(HookedProvider { inner }));
        }
        for provider in [Provider::S3, Provider::Gcs] {
            if let Some(inner) = registry.get_provider(provider.scheme()) {
                registry.insert(provider.scheme(), Arc::new(HookedProvider { inner }));
            }
        }
    }

    /// Wraps the constructed store's `inner` in a [`HookedStore`].
    #[derive(Debug)]
    struct HookedProvider {
        inner: Arc<dyn ObjectStoreProvider>,
    }

    #[async_trait]
    impl ObjectStoreProvider for HookedProvider {
        async fn new_store(
            &self,
            base_path: Url,
            params: &ObjectStoreParams,
        ) -> lance_core::Result<LanceObjectStore> {
            if let Some(provider) = Provider::for_scheme(base_path.scheme()) {
                let simulated = base_path.host_str().and_then(|name| {
                    simulated_bucket::bucket(provider, name)
                        .map(|bucket| ((provider, name.to_owned()), bucket))
                });
                let Some((name, bucket)) = simulated else {
                    return self.inner.new_store(base_path, params).await;
                };
                let base: Arc<dyn ObjectStore> = bucket;
                let mut store = LanceObjectStore::new(
                    Arc::clone(&base),
                    base_path,
                    None,
                    None,
                    false,
                    true,
                    DEFAULT_CLOUD_IO_PARALLELISM,
                    DEFAULT_DOWNLOAD_RETRY_COUNT,
                    None,
                );
                store.inner = Arc::new(HookedStore {
                    base,
                    authority: None,
                    simulated: Some(name),
                });
                return Ok(store);
            }
            let authority =
                (base_path.scheme() == "shared-memory").then(|| base_path.authority().to_string());
            let mut store = self.inner.new_store(base_path, params).await?;
            store.inner = Arc::new(HookedStore {
                base: Arc::clone(&store.inner),
                authority,
                simulated: None,
            });
            Ok(store)
        }

        fn extract_path(&self, url: &Url) -> lance_core::Result<Path> {
            if url.scheme() == "shared-memory" {
                // Lance 15's shared-memory provider re-encodes the escaped URL path.
                // Decode once, as the cloud providers do, so branch tree keys match
                // the raw UTF-8 names used by Lance's native ref resolver.
                return Path::from_url_path(url.path())
                    .map_err(|error| lance_core::Error::invalid_input(error.to_string()));
            }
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

    /// Forwards every call through the seam (module doc); `authority` is the
    /// `shared-memory` authority a read-through mount is looked up by, and
    /// `simulated` the provider and bucket name a simulated bucket is looked
    /// up by.
    #[derive(Debug)]
    struct HookedStore {
        base: Arc<dyn ObjectStore>,
        authority: Option<String>,
        simulated: Option<(Provider, String)>,
    }

    impl HookedStore {
        /// The bucket that answers to the store's name now, else the one it was
        /// built over: Lance caches the store, and a later run reuses the name.
        fn named_base(&self) -> Arc<dyn ObjectStore> {
            let named = self
                .simulated
                .as_ref()
                .and_then(|(provider, name)| simulated_bucket::bucket(*provider, name));
            match named {
                Some(bucket) => bucket,
                None => Arc::clone(&self.base),
            }
        }

        fn current(&self) -> Arc<dyn ObjectStore> {
            let base: Arc<dyn ObjectStore> =
                match self.authority.as_deref().and_then(read_through_mount) {
                    Some((frozen, prefix)) => Arc::new(ReadThroughStore::new(
                        Arc::clone(&self.base),
                        frozen,
                        prefix,
                    )),
                    None => self.named_base(),
                };
            OBJECT_STORE
                .with(|decorator| decorator.wrap(Arc::clone(&base)))
                .unwrap_or(base)
        }
    }

    impl fmt::Display for HookedStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "Seamed({})", self.base)
        }
    }

    #[async_trait]
    impl ObjectStore for HookedStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.current().put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.current().put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.current().get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.current().get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.current().delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.current().list(prefix)
        }

        fn list_with_offset(
            &self,
            prefix: Option<&Path>,
            offset: &Path,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.current().list_with_offset(prefix, offset)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.current().list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.current().copy_opts(from, to, options).await
        }

        async fn rename_opts(
            &self,
            from: &Path,
            to: &Path,
            options: RenameOptions,
        ) -> object_store::Result<()> {
            self.current().rename_opts(from, to, options).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_bytes_take_an_integer_and_otherwise_the_default() {
        for (value, expected) in [
            (None, 7),
            (Some("268435456"), 268_435_456),
            (Some("0"), 0),
            (Some(""), 7),
            (Some("-1"), 7),
            (Some("256MiB"), 7),
            (Some("18446744073709551616"), 7),
        ] {
            assert_eq!(parse_cache_bytes("TEST", value, 7), expected, "{value:?}");
        }
    }

    #[test]
    fn each_cache_reads_its_own_variable() {
        let capacities = data_cache_capacities(|name| match name {
            INDEX_CACHE_BYTES_ENV => Some("1".to_string()),
            METADATA_CACHE_BYTES_ENV => Some("2".to_string()),
            _ => None,
        });
        assert_eq!(capacities, (1, 2));
        assert_eq!(
            data_cache_capacities(|_| None),
            (DEFAULT_INDEX_CACHE_SIZE, DEFAULT_METADATA_CACHE_SIZE)
        );
    }

    #[test]
    fn data_and_control_sessions_share_only_the_store_registry() {
        let first = LanceAccessContext::new();
        let second = LanceAccessContext::new();

        let first_data = first.data_session();
        let second_data = second.data_session();
        let control = first.control_session();

        assert!(!Arc::ptr_eq(&first_data, &control));
        assert!(!Arc::ptr_eq(&first_data, &second_data));
        assert!(!Arc::ptr_eq(&control, &second.control_session()));
        assert!(!Arc::ptr_eq(&control_session(), &control_session()));
        assert!(Arc::ptr_eq(
            &first_data.store_registry(),
            &control.store_registry()
        ));
        assert!(Arc::ptr_eq(
            &first_data.store_registry(),
            &second_data.store_registry()
        ));
    }
}
