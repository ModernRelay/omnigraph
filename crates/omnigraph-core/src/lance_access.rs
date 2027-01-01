use std::path::Path;
use std::sync::{Arc, LazyLock};

use lance::dataset::{DEFAULT_INDEX_CACHE_SIZE, DEFAULT_METADATA_CACHE_SIZE};
use lance::io::ObjectStoreRegistry;
use lance::session::{CacheSpec, Session, SessionCacheDiagnostics};
use lance_core::cache::{
    CacheBackend, CacheBackendDiagnostics, QuickCacheBackend, QuickCacheShardPolicy,
};

const FALLBACK_PROCESS_MEMORY_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const CGROUP_V1_UNLIMITED_THRESHOLD: u64 = 1u64 << 60;

/// Environment variable overriding the detected process memory limit (in bytes)
/// used to size the shared Lance data-plane caches.
pub const OMNIGRAPH_MEMORY_BYTES_ENV: &str = "OMNIGRAPH_MEMORY_BYTES";

/// Environment variable overriding the shared Lance data-plane index cache
/// capacity (in bytes; `0` disables caching).
pub const OMNIGRAPH_LANCE_INDEX_CACHE_BYTES_ENV: &str = "OMNIGRAPH_LANCE_INDEX_CACHE_BYTES";

/// Environment variable overriding the shared Lance data-plane metadata cache
/// capacity (in bytes; `0` disables caching).
pub const OMNIGRAPH_LANCE_METADATA_CACHE_BYTES_ENV: &str = "OMNIGRAPH_LANCE_METADATA_CACHE_BYTES";

/// Resolved byte budgets for the process-wide shared Lance data-plane caches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataCacheBudgets {
    pub process_memory_bytes: u64,
    pub index_cache_bytes: usize,
    pub metadata_cache_bytes: usize,
}

/// Constant-cost occupancy and capacity snapshot for the process-wide shared
/// Lance data-plane caches.
#[derive(Debug, Clone)]
pub struct DataCacheDiagnostics {
    pub budgets: DataCacheBudgets,
    pub index: CacheBackendDiagnostics,
    pub metadata: CacheBackendDiagnostics,
}

struct SharedDataCaches {
    budgets: DataCacheBudgets,
    index_cache: Arc<dyn CacheBackend>,
    metadata_cache: Arc<dyn CacheBackend>,
}

static SHARED_DATA_CACHES: LazyLock<SharedDataCaches> = LazyLock::new(|| {
    let budgets = resolve_data_cache_budgets();
    tracing::info!(
        process_memory_bytes = budgets.process_memory_bytes,
        index_cache_bytes = budgets.index_cache_bytes,
        metadata_cache_bytes = budgets.metadata_cache_bytes,
        "initialized shared Lance data-plane session caches"
    );
    SharedDataCaches {
        budgets,
        index_cache: Arc::new(QuickCacheBackend::with_shard_policy(
            budgets.index_cache_bytes,
            QuickCacheShardPolicy::Single,
        )),
        metadata_cache: Arc::new(QuickCacheBackend::with_shard_policy(
            budgets.metadata_cache_bytes,
            QuickCacheShardPolicy::Recommended,
        )),
    }
});

/// Configured and detected byte budgets for the shared Lance data-plane caches.
pub fn data_session_cache_budgets() -> DataCacheBudgets {
    SHARED_DATA_CACHES.budgets
}

/// Constant-cost occupancy and activity snapshot for the shared Lance
/// data-plane caches.
pub fn data_session_cache_diagnostics() -> DataCacheDiagnostics {
    let snapshot = Session::with_cache_backends(
        CacheSpec::Backend(Arc::clone(&SHARED_DATA_CACHES.index_cache)),
        CacheSpec::Backend(Arc::clone(&SHARED_DATA_CACHES.metadata_cache)),
        Arc::clone(&STORE_REGISTRY),
    )
    .cache_diagnostics();
    diagnostics_from_session(SHARED_DATA_CACHES.budgets, snapshot)
}

fn diagnostics_from_session(
    budgets: DataCacheBudgets,
    snapshot: SessionCacheDiagnostics,
) -> DataCacheDiagnostics {
    DataCacheDiagnostics {
        budgets,
        index: snapshot.index.backend,
        metadata: snapshot.metadata.backend,
    }
}

fn resolve_data_cache_budgets() -> DataCacheBudgets {
    resolve_data_cache_budgets_with(
        |name| std::env::var(name).ok(),
        |path| std::fs::read_to_string(path).ok(),
    )
}

fn resolve_data_cache_budgets_with(
    env_var: impl Fn(&str) -> Option<String>,
    read_file: impl Fn(&Path) -> Option<String>,
) -> DataCacheBudgets {
    let process_memory_bytes = detect_process_memory_bytes_with(&env_var, &read_file);
    let default_index =
        usize::try_from((process_memory_bytes / 5).min(DEFAULT_INDEX_CACHE_SIZE as u64))
            .unwrap_or(DEFAULT_INDEX_CACHE_SIZE);
    let default_metadata =
        usize::try_from((process_memory_bytes / 20).min(DEFAULT_METADATA_CACHE_SIZE as u64))
            .unwrap_or(DEFAULT_METADATA_CACHE_SIZE);

    let index_cache_bytes = parse_optional_usize_env(
        OMNIGRAPH_LANCE_INDEX_CACHE_BYTES_ENV,
        env_var(OMNIGRAPH_LANCE_INDEX_CACHE_BYTES_ENV),
    )
    .unwrap_or(default_index);
    let metadata_cache_bytes = parse_optional_usize_env(
        OMNIGRAPH_LANCE_METADATA_CACHE_BYTES_ENV,
        env_var(OMNIGRAPH_LANCE_METADATA_CACHE_BYTES_ENV),
    )
    .unwrap_or(default_metadata);

    DataCacheBudgets {
        process_memory_bytes,
        index_cache_bytes,
        metadata_cache_bytes,
    }
}

fn detect_process_memory_bytes_with(
    env_var: impl Fn(&str) -> Option<String>,
    read_file: impl Fn(&Path) -> Option<String>,
) -> u64 {
    if let Some(raw) = env_var(OMNIGRAPH_MEMORY_BYTES_ENV) {
        match raw.trim().parse::<u64>() {
            Ok(bytes) if bytes > 0 => return bytes,
            _ => tracing::warn!(
                env = OMNIGRAPH_MEMORY_BYTES_ENV,
                value = %raw,
                "ignoring invalid memory budget override; falling back to OS detection"
            ),
        }
    }

    let cgroup_v2 = read_file(Path::new("/sys/fs/cgroup/memory.max"))
        .and_then(|raw| parse_cgroup_limit(&raw, u64::MAX / 2));
    let cgroup_v1 = read_file(Path::new("/sys/fs/cgroup/memory/memory.limit_in_bytes"))
        .and_then(|raw| parse_cgroup_limit(&raw, CGROUP_V1_UNLIMITED_THRESHOLD));
    let meminfo = read_file(Path::new("/proc/meminfo")).and_then(|raw| parse_meminfo_total(&raw));

    [cgroup_v2, cgroup_v1, meminfo]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(FALLBACK_PROCESS_MEMORY_BYTES)
}

fn parse_cgroup_limit(raw: &str, unlimited_threshold: u64) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "max" {
        return None;
    }
    let bytes = trimmed.parse::<u64>().ok()?;
    (bytes > 0 && bytes < unlimited_threshold).then_some(bytes)
}

fn parse_meminfo_total(raw: &str) -> Option<u64> {
    for line in raw.lines() {
        let Some(rest) = line.strip_prefix("MemTotal:") else {
            continue;
        };
        let kb_str = rest.split_whitespace().next()?;
        let kb = kb_str.parse::<u64>().ok()?;
        return kb.checked_mul(1024).filter(|&b| b > 0);
    }
    None
}

fn parse_optional_usize_env(name: &str, value: Option<String>) -> Option<usize> {
    let raw = value?;
    match raw.trim().parse::<usize>() {
        Ok(bytes) => Some(bytes),
        Err(_) => {
            tracing::warn!(
                env = name,
                value = %raw,
                "ignoring invalid cache byte override; falling back to default"
            );
            None
        }
    }
}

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

/// The split Lance access context for one graph handle.
///
/// Data tables use a per-handle `Session` backed by one process-wide bounded
/// index and metadata cache pool so multi-graph servers do not multiply cache
/// ceilings by the number of open graphs. Control-plane metadata uses a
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
        Self {
            data_session: Arc::new(Session::with_cache_backends(
                CacheSpec::Backend(Arc::clone(&SHARED_DATA_CACHES.index_cache)),
                CacheSpec::Backend(Arc::clone(&SHARED_DATA_CACHES.metadata_cache)),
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

    #[test]
    fn detect_process_memory_prefers_env_then_cgroup_v2_v1_then_meminfo() {
        let mib = 1024 * 1024;
        // Explicit OMNIGRAPH_MEMORY_BYTES wins over cgroup/meminfo.
        let from_env = detect_process_memory_bytes_with(
            |name| (name == OMNIGRAPH_MEMORY_BYTES_ENV).then(|| (512 * mib).to_string()),
            |_| Some("2684354560\n".to_string()),
        );
        assert_eq!(from_env, 512 * mib);

        // Cgroup v2 limit smaller than MemTotal wins when env is unset.
        let from_cgroup_v2 = detect_process_memory_bytes_with(
            |_| None,
            |path| match path.to_str() {
                Some("/sys/fs/cgroup/memory.max") => Some("2684354560\n".to_string()),
                Some("/proc/meminfo") => Some("MemTotal:       32768000 kB\n".to_string()),
                _ => None,
            },
        );
        assert_eq!(from_cgroup_v2, 2684354560);

        // Cgroup v2 "max" falls through to MemTotal.
        let from_meminfo = detect_process_memory_bytes_with(
            |_| None,
            |path| match path.to_str() {
                Some("/sys/fs/cgroup/memory.max") => Some("max\n".to_string()),
                Some("/proc/meminfo") => Some("MemTotal:       1048576 kB\n".to_string()),
                _ => None,
            },
        );
        assert_eq!(from_meminfo, 1024 * mib);

        // Cgroup v1 unlimited sentinel is ignored in favor of MemTotal.
        let from_v1_sentinel = detect_process_memory_bytes_with(
            |_| None,
            |path| match path.to_str() {
                Some("/sys/fs/cgroup/memory/memory.limit_in_bytes") => {
                    Some("9223372036854771712\n".to_string())
                }
                Some("/proc/meminfo") => Some("MemTotal:       2097152 kB\n".to_string()),
                _ => None,
            },
        );
        assert_eq!(from_v1_sentinel, 2048 * mib);

        // Missing files fall back to FALLBACK_PROCESS_MEMORY_BYTES.
        let fallback = detect_process_memory_bytes_with(|_| None, |_| None);
        assert_eq!(fallback, FALLBACK_PROCESS_MEMORY_BYTES);
    }

    #[test]
    fn resolve_data_cache_budgets_scales_from_memory_and_honors_overrides() {
        let mib = 1024 * 1024;
        // 2.5 GiB container -> 512 MiB index + 128 MiB metadata.
        let container = resolve_data_cache_budgets_with(
            |_| None,
            |path| match path.to_str() {
                Some("/sys/fs/cgroup/memory.max") => Some((2560 * mib).to_string()),
                _ => None,
            },
        );
        assert_eq!(container.process_memory_bytes, 2560 * mib);
        assert_eq!(container.index_cache_bytes, 512 * mib as usize);
        assert_eq!(container.metadata_cache_bytes, 128 * mib as usize);

        // Large host is capped at Lance's per-tier defaults.
        let large_host = resolve_data_cache_budgets_with(
            |name| (name == OMNIGRAPH_MEMORY_BYTES_ENV).then(|| (64 * 1024 * mib).to_string()),
            |_| None,
        );
        assert_eq!(large_host.index_cache_bytes, DEFAULT_INDEX_CACHE_SIZE);
        assert_eq!(large_host.metadata_cache_bytes, DEFAULT_METADATA_CACHE_SIZE);

        // Explicit per-tier overrides (including 0) take precedence.
        let overridden = resolve_data_cache_budgets_with(
            |name| match name {
                OMNIGRAPH_LANCE_INDEX_CACHE_BYTES_ENV => Some("0".to_string()),
                OMNIGRAPH_LANCE_METADATA_CACHE_BYTES_ENV => Some("16777216".to_string()),
                _ => None,
            },
            |_| None,
        );
        assert_eq!(overridden.index_cache_bytes, 0);
        assert_eq!(overridden.metadata_cache_bytes, 16 * 1024 * 1024);
    }

    #[test]
    fn multiple_lance_access_contexts_share_the_same_bounded_cache_backends_issue_702() {
        let first =
            LanceAccessContext::with_io_scope(Some(omnigraph_storage::StorageIoScope::new()));
        let second =
            LanceAccessContext::with_io_scope(Some(omnigraph_storage::StorageIoScope::new()));

        let first_diag = first.data_session().cache_diagnostics();
        let second_diag = second.data_session().cache_diagnostics();
        let shared = data_session_cache_diagnostics();

        assert_eq!(first_diag.index.backend.pool_id, shared.index.pool_id);
        assert_eq!(second_diag.index.backend.pool_id, shared.index.pool_id);
        assert_eq!(first_diag.metadata.backend.pool_id, shared.metadata.pool_id);
        assert_eq!(
            second_diag.metadata.backend.pool_id,
            shared.metadata.pool_id
        );
        assert_eq!(
            shared.index.capacity_bytes,
            Some(shared.budgets.index_cache_bytes as u64)
        );
        assert_eq!(
            shared.metadata.capacity_bytes,
            Some(shared.budgets.metadata_cache_bytes as u64)
        );
    }
}
