use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::sync::Arc;

use lance::Dataset;
use lance::io::WrappingObjectStore;
use lance::session::Session;
use lance_core::deepsize::DeepSizeOf;
use lance_io::object_store::ChainedWrappingObjectStore;
use std::sync::{Mutex, MutexGuard};

use crate::error::Result;
use crate::metadata::{PinnedDataset, TableVersionMetadata};
use crate::staging::StagedTransactionIdentity;

#[derive(Debug)]
pub struct LruMap<K, V>
where
    K: Clone + Eq + Hash,
{
    entries: HashMap<K, V>,
    lru: VecDeque<K>,
    cap: usize,
}

#[allow(clippy::len_without_is_empty)]
impl<K, V> LruMap<K, V>
where
    K: Clone + Eq + Hash,
{
    pub fn new(cap: usize) -> Self {
        Self {
            entries: HashMap::new(),
            lru: VecDeque::new(),
            cap,
        }
    }

    pub fn get(&mut self, key: &K) -> Option<&V> {
        if self.entries.contains_key(key) {
            self.touch(key.clone());
            self.entries.get(key)
        } else {
            None
        }
    }

    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        if self.entries.contains_key(key) {
            self.touch(key.clone());
            self.entries.get_mut(key)
        } else {
            None
        }
    }

    pub fn insert(&mut self, key: K, value: V) {
        self.entries.insert(key.clone(), value);
        self.touch(key);
        while self.entries.len() > self.cap {
            let Some(oldest) = self.lru.pop_front() else {
                break;
            };
            self.entries.remove(&oldest);
        }
    }

    pub fn invalidate_all(&mut self) {
        self.entries.clear();
        self.lru.clear();
    }

    /// Keep only the entries whose key satisfies `keep`; recency order of the
    /// kept entries is unchanged.
    pub fn retain(&mut self, mut keep: impl FnMut(&K) -> bool) {
        self.entries.retain(|key, _| keep(key));
        let entries = &self.entries;
        self.lru.retain(|key| entries.contains_key(key));
    }

    /// Remove the least recently used entry.
    pub fn pop_oldest(&mut self) -> Option<(K, V)> {
        while let Some(oldest) = self.lru.pop_front() {
            if let Some(value) = self.entries.remove(&oldest) {
                return Some((oldest, value));
            }
        }
        None
    }

    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.entries.values()
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn contains_key(&self, key: &K) -> bool {
        self.entries.contains_key(key)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn keys_by_recency(&self) -> Vec<K> {
        self.lru.iter().cloned().collect()
    }

    pub fn touch(&mut self, key: K) {
        self.lru.retain(|existing| existing != &key);
        self.lru.push_back(key);
    }

    /// Move a held entry to the eviction front; a later `get` promotes it
    /// back. A key that is not held changes nothing.
    pub fn demote(&mut self, key: &K) {
        if !self.entries.contains_key(key) {
            return;
        }
        self.lru.retain(|existing| existing != key);
        self.lru.push_front(key.clone());
    }
}

/// Most held `Dataset` handles.
const TABLE_HANDLE_CACHE_CAP: usize = 64;

/// Most decoded manifest bytes the held handles keep alive, weighed as Lance
/// weighs a manifest (`DeepSizeOf`): a manifest lists every fragment, so a
/// count cap alone held 64 fragment lists of one hot table (issue 859).
const TABLE_HANDLE_CACHE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableHandleKey {
    pub table_path: String,
    pub table_branch: Option<String>,
    pub version: u64,
    /// The detached pin `version` resolves to; `version` alone is a
    /// per-lineage counter two branches share.
    pub staged_version: Option<u64>,
    pub e_tag: Option<String>,
}

impl TableHandleKey {
    pub fn new(
        table_path: &str,
        table_branch: Option<&str>,
        version: u64,
        staged_version: Option<u64>,
        e_tag: Option<&str>,
    ) -> Self {
        Self {
            table_path: table_path.to_string(),
            table_branch: table_branch.map(str::to_string),
            version,
            staged_version,
            e_tag: e_tag.map(str::to_string),
        }
    }
}

/// Held open-`Dataset` handles keyed by `(table_path, branch, version, pin,
/// e_tag)` — the version-keyed analogue of LanceDB's `DatasetConsistencyWrapper`
/// (`rust/lancedb/src/table/dataset.rs`). A warm read reuses a held handle with
/// zero open IO (a cheap `Dataset` clone); a miss opens once at the location with
/// the shared `Session`. Version, pin and e_tag are in the key, so a write (or a
/// delete/recreate that reuses a version number on object stores with e_tags) is
/// simply a new key. A same-branch manifest refresh clears this cache as the
/// fallback for e_tag-less table locations. Live branch reads and the pinned
/// base a writer stages on both open through it.
///
/// Retention is bounded twice: by entry count and by the decoded manifest
/// bytes the entries keep alive (`TABLE_HANDLE_CACHE_BYTES`). A writer that
/// publishes a new pin demotes the pin it staged on (`demote`): it stays held
/// while the budget has room, for a reader or a fork still at that version,
/// and is the first out under pressure, so a steadily written table's history
/// never displaces a live pin.
#[derive(Default)]
pub struct TableHandleCache {
    inner: Mutex<TableHandleCacheInner>,
}

struct TableHandleCacheInner {
    entries: LruMap<TableHandleKey, HeldHandle>,
    byte_budget: usize,
}

struct HeldHandle {
    pin: PinnedDataset,
    /// `DeepSizeOf` of the dataset's manifest, measured once on admission.
    /// The byte budget weighs this alone: derived values are not counted, so a
    /// derived type must stay small (the facts held today are O(indexes +
    /// columns)), or the budget must learn to weigh it.
    manifest_bytes: usize,
    /// State derived from this pinned version alone, one slot per type (see
    /// [`TableHandleCache::derived`]). It lives and dies with the handle, so
    /// it is exactly as fresh as the pin the key names.
    derived: DerivedSlots,
}

impl HeldHandle {
    /// A hit still has to prove the registration's transaction. The key
    /// identifies a physical manifest, not its expected transaction UUID.
    fn check_pin(&self, key: &TableHandleKey, metadata: &TableVersionMetadata) -> Result<()> {
        metadata.check_pin(metadata.pinned_version(key.version)?, &self.pin)
    }
}

/// Values computed from one pinned dataset version, one per type. Reached
/// only through the cache's lock, so it needs none of its own.
#[derive(Default)]
struct DerivedSlots(Vec<(std::any::TypeId, Arc<dyn std::any::Any + Send + Sync>)>);

impl DerivedSlots {
    fn get<T: std::any::Any + Send + Sync>(&self) -> Option<Arc<T>> {
        let id = std::any::TypeId::of::<T>();
        self.0
            .iter()
            .find(|(slot, _)| *slot == id)
            .and_then(|(_, value)| Arc::clone(value).downcast::<T>().ok())
    }

    fn set<T: std::any::Any + Send + Sync>(&mut self, value: Arc<T>) {
        let id = std::any::TypeId::of::<T>();
        if !self.0.iter().any(|(slot, _)| *slot == id) {
            self.0.push((id, value));
        }
    }
}

/// What the held handles occupy: the count and the decoded manifest bytes the
/// byte budget weighs.
#[cfg(any(test, feature = "test-util"))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HandleCacheOccupancy {
    pub handles: usize,
    pub fragments: usize,
    pub manifest_bytes: usize,
}

impl TableHandleCache {
    /// The held handles. Every critical section is synchronous (a lookup, an
    /// insert, an eviction): the lock is never held across an await, so a
    /// std mutex serves, and a contended read parks its thread for the few
    /// microseconds of the holder instead of queueing a task behind a fair
    /// async lock that hands the permit over through the scheduler.
    fn lock(&self) -> MutexGuard<'_, TableHandleCacheInner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Drop all held handles. Correctness never requires this (version-in-key);
    /// it is memory hygiene, called from the same hooks that clear the graph
    /// index cache (branch switch / refresh).
    pub async fn invalidate_all(&self) {
        let mut inner = self.lock();
        inner.entries.invalidate_all();
    }

    /// Return the dataset for `(dataset_path, branch, version, e_tag)`, reusing a
    /// held handle (0 open IO) or opening it once at `location` with the shared
    /// `session` on a miss. A `statement_wrapper` stacks over the per-query
    /// instrumentation wrapper, so instrumentation sees only its misses.
    pub async fn get_or_open(
        &self,
        dataset_path: &str,
        table_branch: Option<&str>,
        version: u64,
        metadata: &TableVersionMetadata,
        location: &str,
        session: Option<&Arc<Session>>,
        statement_wrapper: Option<Arc<crate::read_memo::RangeMemoWrapper>>,
    ) -> Result<PinnedDataset> {
        let key = TableHandleKey::new(
            dataset_path,
            table_branch,
            version,
            metadata.staged_version(),
            metadata.e_tag(),
        );
        {
            let mut inner = self.lock();
            if let Some(held) = inner.entries.get(&key) {
                held.check_pin(&key, metadata)?;
                return Ok(held.pin.clone());
            }
        }
        let memo = statement_wrapper.clone();
        let wrapper = match (statement_wrapper, crate::instrumentation::table_wrapper()) {
            (Some(statement), Some(probe)) => {
                // Native chains apply inner wrappers first; memo hits stay outside the probe.
                Some(
                    Arc::new(ChainedWrappingObjectStore::new(vec![probe, statement]))
                        as Arc<dyn WrappingObjectStore>,
                )
            }
            (Some(statement), None) => Some(statement as Arc<dyn WrappingObjectStore>),
            (None, probe) => probe,
        };
        // Miss: open without holding the lock (the open is async IO). A concurrent
        // double-miss opens twice and one wins the insert — correct (the dataset
        // at a version is immutable) and rare.
        let pin = crate::instrumentation::open_pinned_dataset(
            location, version, metadata, session, wrapper,
        )
        .await?
        .into_pin();
        if let (Some(memo), Some(session)) = (memo, session) {
            memo.register_dataset(pin.dataset(), session).await;
        }
        // O(fragments), like the decode this miss already paid.
        let manifest_bytes = pin.dataset().manifest().deep_size_of();
        let mut inner = self.lock();
        if let Some(existing) = inner.entries.get(&key) {
            existing.check_pin(&key, metadata)?;
            return Ok(existing.pin.clone());
        }
        inner.insert(
            key,
            HeldHandle {
                pin: pin.clone(),
                manifest_bytes,
                derived: DerivedSlots::default(),
            },
        );
        Ok(pin)
    }

    /// A cached statistic or index list shares the handle's pin checks.
    pub fn derived<T: std::any::Any + Send + Sync>(
        &self,
        key: &TableHandleKey,
        metadata: &TableVersionMetadata,
    ) -> Result<Option<Arc<T>>> {
        let mut inner = self.lock();
        let Some(held) = inner.entries.get(key) else {
            return Ok(None);
        };
        held.check_pin(key, metadata)?;
        Ok(held.derived.get::<T>())
    }

    /// Store `value` as the `T` derived from the pin `key` names; nothing when
    /// its handle is no longer held, or a `T` is already stored.
    pub fn set_derived<T: std::any::Any + Send + Sync>(&self, key: &TableHandleKey, value: Arc<T>) {
        let mut inner = self.lock();
        if let Some(held) = inner.entries.get_mut(key) {
            held.derived.set(value);
        }
    }

    /// Move exactly this pin, if held, to the eviction front: a writer calls
    /// it for the pin it staged on once its publication names a newer one.
    /// A reader or fork that opens the pin again promotes it back.
    pub async fn demote(&self, key: &TableHandleKey) {
        let mut inner = self.lock();
        inner.entries.demote(key);
    }

    /// The held handles' count, fragment entries and weighed manifest bytes.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn occupancy(&self) -> HandleCacheOccupancy {
        let inner = self.lock();
        inner
            .entries
            .values()
            .fold(HandleCacheOccupancy::default(), |mut total, held| {
                total.handles += 1;
                total.fragments += held.pin.dataset().manifest().fragments.len();
                total.manifest_bytes += held.manifest_bytes;
                total
            })
    }

    #[cfg(test)]
    fn with_limits(cap: usize, byte_budget: usize) -> Self {
        Self {
            inner: Mutex::new(TableHandleCacheInner {
                entries: LruMap::new(cap),
                byte_budget,
            }),
        }
    }

    /// The keys held, least recently used first.
    #[cfg(any(test, feature = "test-util"))]
    pub async fn held_keys(&self) -> Vec<TableHandleKey> {
        let inner = self.lock();
        inner.entries.keys_by_recency()
    }

    /// Hold `dataset` for the pin a writer just committed, under the key the
    /// published registration will carry, so the next open of that pin on
    /// this handle costs no request (ADR 0067: the writer holds the handle it
    /// needs; the pin is immutable, so a lost publish leaves a harmless entry).
    pub fn insert(
        &self,
        dataset_path: &str,
        table_branch: Option<&str>,
        version: u64,
        metadata: &TableVersionMetadata,
        dataset: Dataset,
        identity: StagedTransactionIdentity,
    ) -> Result<()> {
        let pin = PinnedDataset::committed(dataset, &identity.uuid);
        metadata.check_pin(metadata.pinned_version(version)?, &pin)?;
        let key = TableHandleKey::new(
            dataset_path,
            table_branch,
            version,
            metadata.staged_version(),
            metadata.e_tag(),
        );
        let manifest_bytes = pin.dataset().manifest().deep_size_of();
        let mut inner = self.lock();
        inner.insert(
            key,
            HeldHandle {
                pin,
                manifest_bytes,
                derived: DerivedSlots::default(),
            },
        );
        Ok(())
    }
}

impl TableHandleCacheInner {
    /// Admit `key`, then evict from the front (demoted pins, then the least
    /// recently used) until the held manifests fit the byte budget. The
    /// newest entry always stays.
    fn insert(&mut self, key: TableHandleKey, value: HeldHandle) {
        self.entries.insert(key, value);
        while self.entries.len() > 1
            && self
                .entries
                .values()
                .map(|held| held.manifest_bytes)
                .sum::<usize>()
                > self.byte_budget
        {
            if self.entries.pop_oldest().is_none() {
                break;
            }
        }
    }
}

impl Default for TableHandleCacheInner {
    fn default() -> Self {
        Self {
            entries: LruMap::new(TABLE_HANDLE_CACHE_CAP),
            byte_budget: TABLE_HANDLE_CACHE_BYTES,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::{WriteMode, WriteParams};

    use super::*;
    use crate::metadata::OpenedPin;

    /// One Lance table with `versions` versions; version `v` lists `v`
    /// fragments, the shape a steadily appended graph table has.
    async fn appended_table(uri: &str, versions: u64) {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        for v in 1..=versions {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from(vec![v as i32]))],
            )
            .unwrap();
            let reader = RecordBatchIterator::new(vec![Ok(batch)], schema.clone());
            let mode = if v == 1 {
                WriteMode::Create
            } else {
                WriteMode::Append
            };
            let params = WriteParams {
                mode,
                ..Default::default()
            };
            // forbidden-api-allow: test-only raw Lance fixture with many versions for the handle cache
            Dataset::write(reader, uri, Some(params)).await.unwrap();
        }
    }

    fn linear(version: u64) -> TableVersionMetadata {
        TableVersionMetadata::from_json_str(r#"{"manifest_path":"t"}"#)
            .unwrap()
            .with_last_linear_version(Some(version))
    }

    async fn open(cache: &TableHandleCache, uri: &str, version: u64) -> Dataset {
        cache
            .get_or_open("t", None, version, &linear(version), uri, None, None)
            .await
            .unwrap()
            .into_dataset()
    }

    async fn detached_append(uri: &str) -> (Dataset, String) {
        use lance::dataset::transaction::{Operation, Transaction};

        appended_table(uri, 2).await;
        let base = open(&TableHandleCache::default(), uri, 1).await;
        let mut transaction = Transaction::new(1, Operation::Append { fragments: vec![] }, None);
        // Span several local blocks while fitting in a single prefetched tail.
        transaction.transaction_properties = Some(Arc::new(HashMap::from([(
            "label".to_string(),
            "x".repeat(16 * 1024),
        )])));
        let uuid = transaction.uuid.clone();
        let staged = crate::lance_commit::commit_builder(Arc::new(base))
            .with_detached(true)
            .with_skip_auto_cleanup(true)
            .execute(transaction)
            .await
            .unwrap();
        (staged, uuid)
    }

    /// A logical counter can coincide with a foreign linear HEAD. Neither
    /// that HEAD nor a held handle can stand in for a staged transaction.
    #[tokio::test]
    async fn detached_pin_checks_version_and_transaction_on_cache_hits_and_misses() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("t");
        let uri = uri.to_str().unwrap();
        let cache = TableHandleCache::default();
        let (staged, uuid) = detached_append(uri).await;
        let version = staged.version_id();
        let pin = TableVersionMetadata::from_dataset(dir.path().to_str().unwrap(), "t", &staged)
            .unwrap()
            .with_last_linear_version(Some(1))
            .with_staged(version, uuid);
        let forged = pin.clone().with_staged(version, "foreign".to_owned());
        let staged_name = staged
            .manifest_location()
            .path
            .filename()
            .unwrap()
            .to_owned();
        assert!(
            !forged.witnesses(OpenedPin::read(staged).await.unwrap().pin()),
            "a matching ETag cannot mask a bad transaction"
        );
        for _ in 0..2 {
            let error = cache
                .get_or_open("t", None, 2, &forged, uri, None, None)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("transaction"), "{error}");
            let held = cache
                .get_or_open("t", None, 2, &pin, uri, None, None)
                .await
                .unwrap();
            assert_eq!(held.dataset().version_id(), version);
        }
        let key = TableHandleKey::new("t", None, 2, Some(version), pin.e_tag());
        cache.set_derived(&key, Arc::new(version));
        assert_eq!(
            cache.derived::<u64>(&key, &pin).unwrap().as_deref(),
            Some(&version)
        );
        assert!(cache.derived::<u64>(&key, &forged).is_err());

        // If resolution returns a different version, even an unpinned
        // retention open must refuse the fallback.
        let wrong_version = version ^ 1;
        let location = lance_table::io::commit::ManifestNamingScheme::V2
            .manifest_path(&object_store::path::Path::default(), wrong_version);
        let versions = dir.path().join("t").join("_versions");
        std::fs::copy(
            versions.join(staged_name),
            versions.join(location.filename().unwrap()),
        )
        .unwrap();
        let refused = crate::instrumentation::open_dataset_to_retain(
            uri,
            crate::instrumentation::VersionResolution::At(wrong_version),
            None,
            None,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(refused, crate::error::OmniError::HistoricalVersionReclaimed {
            published_dataset_version
        } if published_dataset_version == wrong_version),
            "{refused}"
        );

        let foreign = open(&cache, uri, 2).await;
        let identity =
            StagedTransactionIdentity::from(&foreign.read_transaction().await.unwrap().unwrap());
        let foreign = OpenedPin::read(foreign).await.unwrap().into_pin();
        assert!(!pin.witnesses(&foreign));
        assert!(
            cache
                .insert("t", None, 2, &pin, foreign.dataset().clone(), identity)
                .is_err()
        );
        assert!(
            cache
                .get_or_open("t", None, 2, &pin, uri, None, None)
                .await
                .is_ok()
        );
        // Exercise the hit check independently of admission.
        cache.lock().entries.get_mut(&key).unwrap().pin = foreign;
        assert!(
            cache
                .get_or_open("t", None, 2, &pin, uri, None, None)
                .await
                .is_err()
        );
    }

    /// A detached commit whose file has a distinct attempt id must open
    /// on a cold miss. The same check also covers warm and derived hits.
    #[tokio::test]
    async fn pin_is_verified_against_the_recorded_transaction_not_the_file_name() {
        use crate::staging::transaction_fixture::{Edit, edit};

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("t");
        let uri = uri.to_str().unwrap();
        let (staged, uuid) = detached_append(uri).await;
        let version = staged.version_id();
        let attempt = edit(&staged, Edit::FileName).await;
        let original = staged.object_store(None).await.unwrap();

        let pin = TableVersionMetadata::from_dataset(dir.path().to_str().unwrap(), "t", &staged)
            .unwrap()
            .with_last_linear_version(Some(1))
            .with_staged(version, uuid);
        let by_file_name = pin.clone().with_staged(version, attempt);
        let key = TableHandleKey::new("t", None, 2, Some(version), pin.e_tag());
        let reopened = TableHandleCache::default();
        let session = Arc::new(Session::default());
        assert!(
            reopened
                .get_or_open("t", None, 2, &by_file_name, uri, None, None)
                .await
                .is_err()
        );
        for _ in 0..2 {
            let held = reopened
                .get_or_open("t", None, 2, &pin, uri, Some(&session), None)
                .await
                .expect("the recorded transaction proves the pin whatever its file is named");
            assert_eq!(held.dataset().version_id(), version);
            assert!(pin.witnesses(&held));
            assert_eq!(
                held.dataset()
                    .object_store(None)
                    .await
                    .unwrap()
                    .block_size(),
                original.block_size(),
                "a manifest tail read must not change data reads"
            );
            assert_eq!(
                held.dataset().store_params().and_then(|p| p.block_size),
                staged.store_params().and_then(|p| p.block_size)
            );
            assert!(!by_file_name.witnesses(&held));
            let error = reopened
                .get_or_open("t", None, 2, &by_file_name, uri, None, None)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("transaction"), "{error}");
        }
        // A second physical open must still observe the manifest, but
        // need not reread the transaction already resident in Lance.
        let held = reopened
            .get_or_open("t", None, 2, &pin, uri, Some(&session), None)
            .await
            .unwrap();
        let store = held.dataset().object_store(None).await.unwrap();
        let cold = store.io_stats_snapshot().read_bytes;
        let fresh = crate::instrumentation::open_pinned_dataset(uri, 2, &pin, Some(&session), None)
            .await
            .unwrap();
        assert!(pin.witnesses(fresh.pin()));
        let warm = store.io_stats_snapshot().read_bytes - cold;
        assert!(
            warm > 0 && warm < cold,
            "manifest bytes cold {cold}, warm {warm}"
        );

        reopened.set_derived(&key, Arc::new(version));
        assert_eq!(
            reopened.derived::<u64>(&key, &pin).unwrap().as_deref(),
            Some(&version)
        );
        assert!(reopened.derived::<u64>(&key, &by_file_name).is_err());
    }

    /// Issue 859: every commit of a hot table is a new key, and each held
    /// version decodes its own fragment list, so a count cap alone held 64
    /// copies of it. The byte budget keeps the held manifests within bounds
    /// whatever the commit count, and the newest version stays held.
    #[tokio::test]
    async fn superseded_versions_fit_the_manifest_byte_budget_issue_859() {
        const VERSIONS: u64 = 80;
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("t.lance");
        let uri = uri.to_str().unwrap();
        appended_table(uri, VERSIONS).await;

        let newest_bytes = open(&TableHandleCache::default(), uri, VERSIONS)
            .await
            .manifest()
            .deep_size_of();
        let budget = 4 * newest_bytes;
        let cache = TableHandleCache::with_limits(TABLE_HANDLE_CACHE_CAP, budget);
        for version in 1..=VERSIONS {
            open(&cache, uri, version).await;
            let occupancy = cache.occupancy().await;
            assert!(
                occupancy.manifest_bytes <= budget,
                "after version {version}: {occupancy:?} exceeds the {budget}-byte budget"
            );
        }
        let held = cache.held_keys().await;
        assert_eq!(
            held.last().map(|key| key.version),
            Some(VERSIONS),
            "the newest version stays held"
        );
        assert!(
            held.len() < TABLE_HANDLE_CACHE_CAP,
            "the byte budget, not the count cap, bounded {} held versions",
            held.len()
        );
    }

    /// A manifest larger than the whole budget is still admitted alone, so
    /// the newest open is always warm.
    #[tokio::test]
    async fn newest_handle_is_admitted_over_the_byte_budget() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("t.lance");
        let uri = uri.to_str().unwrap();
        appended_table(uri, 3).await;

        let cache = TableHandleCache::with_limits(TABLE_HANDLE_CACHE_CAP, 1);
        open(&cache, uri, 2).await;
        open(&cache, uri, 3).await;
        let held = cache.held_keys().await;
        assert_eq!(held.iter().map(|key| key.version).collect::<Vec<_>>(), [3]);
    }

    /// `demote` moves exactly the named pin to the eviction front, keeps it
    /// held, and ignores a pin that is not held.
    #[tokio::test]
    async fn demote_moves_only_the_named_pin_to_the_eviction_front() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("t.lance");
        let uri = uri.to_str().unwrap();
        appended_table(uri, 3).await;

        let cache = TableHandleCache::default();
        for version in 1..=3 {
            open(&cache, uri, version).await;
        }
        cache
            .demote(&TableHandleKey::new("t", None, 3, None, None))
            .await;
        cache
            .demote(&TableHandleKey::new("t", Some("other"), 2, None, None))
            .await;
        let held = cache.held_keys().await;
        assert_eq!(
            held.iter().map(|key| key.version).collect::<Vec<_>>(),
            [3, 1, 2]
        );
        assert_eq!(cache.occupancy().await.handles, 3);
    }

    /// Under budget pressure a demoted pin goes before every live one, even
    /// the most recently opened; a hit on a demoted pin promotes it back, so
    /// the oldest live pin goes instead.
    #[tokio::test]
    async fn budget_pressure_drops_demoted_pins_before_live_ones() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("t.lance");
        let uri = uri.to_str().unwrap();
        appended_table(uri, 4).await;

        let mut all_four = 0;
        for version in 1..=4 {
            all_four += open(&TableHandleCache::default(), uri, version)
                .await
                .manifest()
                .deep_size_of();
        }
        let budget = all_four - 1;

        let cache = TableHandleCache::with_limits(TABLE_HANDLE_CACHE_CAP, budget);
        for version in 1..=3 {
            open(&cache, uri, version).await;
        }
        cache
            .demote(&TableHandleKey::new("t", None, 3, None, None))
            .await;
        open(&cache, uri, 4).await;
        let held = cache.held_keys().await;
        assert_eq!(
            held.iter().map(|key| key.version).collect::<Vec<_>>(),
            [1, 2, 4],
            "the demoted newest pin went first"
        );

        let cache = TableHandleCache::with_limits(TABLE_HANDLE_CACHE_CAP, budget);
        for version in 1..=3 {
            open(&cache, uri, version).await;
        }
        cache
            .demote(&TableHandleKey::new("t", None, 2, None, None))
            .await;
        open(&cache, uri, 2).await; // A hit on a demoted pin.
        open(&cache, uri, 4).await;
        let held = cache.held_keys().await;
        assert_eq!(
            held.iter().map(|key| key.version).collect::<Vec<_>>(),
            [3, 2, 4],
            "the promoted pin stayed; the oldest live pin went"
        );
    }

    /// A derived value belongs to one pinned version: another pin's key never
    /// reads it, and it goes with its handle when the handle is dropped.
    #[tokio::test]
    async fn derived_value_follows_its_pin_and_its_handle() {
        struct Facts(u64);
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("t.lance");
        let uri = uri.to_str().unwrap();
        appended_table(uri, 3).await;

        let cache = TableHandleCache::default();
        let key = |version| TableHandleKey::new("t", None, version, None, None);
        let facts = |version| {
            cache
                .derived::<Facts>(&key(version), &linear(version))
                .unwrap()
        };
        open(&cache, uri, 2).await;
        open(&cache, uri, 3).await;
        assert!(facts(2).is_none());

        cache.set_derived(&key(2), Arc::new(Facts(2)));
        assert_eq!(facts(2).unwrap().0, 2);
        assert!(
            facts(3).is_none(),
            "a newer pin starts with no derived value"
        );
        assert!(facts(1).is_none(), "a pin that is not held has none");
        cache.set_derived(&key(2), Arc::new(Facts(99)));
        assert_eq!(
            facts(2).unwrap().0,
            2,
            "the first stored value stays: it is a function of the pin"
        );

        cache.invalidate_all().await;
        assert!(facts(2).is_none());
        open(&cache, uri, 2).await;
        assert!(
            facts(2).is_none(),
            "a reopened handle recomputes rather than inheriting"
        );
    }
}
